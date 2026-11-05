from __future__ import annotations

import json
import sys
import tempfile
import tracemalloc
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import stream_history_merge as merge
import backfill_binance_archives as binance_archives
import backfill_okx_archives as okx_archives
import backfill_history_source_segments as source_segments
import repair_history_gaps as repair
from unittest.mock import patch


def row(timestamp: int, close: float | None = None, **extra: object) -> dict[str, object]:
    price = float(timestamp if close is None else close)
    return {
        "time": timestamp,
        "open": price,
        "high": price,
        "low": price,
        "close": price,
        "volume": 1.0,
        **extra,
    }


def write_rows(path: Path, count: int, step: int = 2) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        handle.write("[")
        for index in range(count):
            if index:
                handle.write(",")
            json.dump(row(index * step), handle, separators=(",", ":"))
        handle.write("]")


class StreamingMergeTests(unittest.TestCase):
    def test_existing_row_wins_and_candidates_are_sorted_on_disk(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            path.write_text(
                json.dumps([row(60, 10, evidence="keep"), row(180, 30)], separators=(",", ":")),
                encoding="utf-8",
            )
            with merge.candidate_store(path) as store:
                merge.stage_candidates(
                    store,
                    [row(60, 999), row(120, 20), row(180, 888)],
                    [{"start": 0, "end": 240_000}],
                )
                stats = merge.merge_history_file(path, store)
            result = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual([item["time"] for item in result], [60, 120, 180])
            self.assertEqual(result[0]["close"], 10)
            self.assertEqual(result[0]["evidence"], "keep")
            self.assertEqual(stats.existing, 2)
            self.assertEqual(stats.added, 1)
            self.assertEqual(stats.total, 3)

    def test_injected_interruption_never_replaces_original(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "history.json"
            path.write_text(json.dumps([row(60), row(180)], separators=(",", ":")), encoding="utf-8")
            original = path.read_bytes()
            with self.assertRaisesRegex(RuntimeError, "injected merge interruption"):
                with merge.candidate_store(path) as store:
                    merge.stage_candidates(
                        store,
                        [row(120)],
                        [{"start": 0, "end": 240_000}],
                    )
                    merge.merge_history_file(path, store, fault_after_rows=1)
            self.assertEqual(path.read_bytes(), original)

    def test_gap_repair_fetch_error_does_not_publish_successful_pages(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "public" / "data" / "history" / "TEST" / "1m.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps([row(60), row(180), row(300)], separators=(",", ":")), encoding="utf-8")
            original = path.read_bytes()
            frame = {
                "file": "/data/history/TEST/1m.json",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "requestedStart": "1970-01-01T00:01:00+00:00",
            }
            responses = [
                ("ok", [row(120)], None),
                ("bad", [], "transport failed"),
            ]
            with (
                patch.object(repair, "ROOT", root),
                patch.object(repair.builder, "fetch_chunk", side_effect=responses),
            ):
                report = repair.repair_frame(
                    "TEST", "1m", frame, workers=1,
                    requested_end="1970-01-01T00:05:00+00:00",
                )
            self.assertEqual(report["status"], "partial")
            self.assertEqual(report["added"], 0)
            self.assertEqual(path.read_bytes(), original)

    def test_gap_repair_audits_valid_empty_source_response(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "public" / "data" / "history" / "TEST" / "1m.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps([row(60), row(180)], separators=(",", ":")), encoding="utf-8")
            frame = {
                "file": "/data/history/TEST/1m.json",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "requestedStart": "1970-01-01T00:01:00+00:00",
            }
            with (
                patch.object(repair, "ROOT", root),
                patch.object(repair.builder, "fetch_chunk", return_value=("empty", [], None)),
            ):
                report = repair.repair_frame(
                    "TEST", "1m", frame, workers=1,
                    requested_end="1970-01-01T00:03:00+00:00",
                )
            self.assertEqual(report["status"], "complete")
            self.assertEqual(report["jobsQueried"], 1)
            self.assertEqual(report["successfulJobs"], 1)
            self.assertEqual(report["emptySuccessfulJobs"], 1)
            self.assertEqual(report["candidateRows"], 0)
            self.assertEqual(frame["coverageAudit"]["emptySuccessfulJobs"], 1)
            self.assertEqual(frame["coverageAudit"]["continuity"], "documented-source-gaps")

    def test_gap_repair_stops_dispatching_after_first_retried_error(self) -> None:
        jobs = [
            {
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "start": minute * 60_000,
                "end": minute * 60_000,
            }
            for minute in range(20)
        ]
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / "candidates.json"
            with (
                merge.candidate_store(destination) as store,
                patch.object(
                    repair.builder,
                    "fetch_chunk",
                    return_value=("bad", [], "fully retried transport failure"),
                ) as fetch_mock,
            ):
                errors, audit = repair.fetch_jobs_to_store(store, jobs, "1m", workers=1)
        self.assertTrue(errors)
        self.assertTrue(audit["abortedAfterError"])
        self.assertLessEqual(audit["jobsQueried"], 2)
        self.assertLessEqual(fetch_mock.call_count, 2)

    def test_binance_archive_fatal_error_does_not_mutate_history(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "public" / "data" / "history" / "TEST" / "1m.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps([row(60)], separators=(",", ":")), encoding="utf-8")
            original = path.read_bytes()
            frame = {
                "file": "/data/history/TEST/1m.json",
                "requestedEnd": "2024-02-01T00:00:00+00:00",
                "sourceSegments": [{
                    "source": "binance",
                    "marketSymbol": "TESTUSDT",
                    "priceFactor": 1.0,
                    "start": "2024-01-01T00:00:00+00:00",
                    "end": None,
                }],
            }
            with (
                patch.object(binance_archives, "ROOT", root),
                patch.object(binance_archives, "load_verified_archive", side_effect=RuntimeError("fatal")),
            ):
                report = binance_archives.backfill_frame(
                    "TEST", "1m", frame, workers=1,
                    now_ms=1_709_251_200_000,
                )
            self.assertEqual(report["status"], "partial")
            self.assertEqual(report["added"], 0)
            self.assertEqual(path.read_bytes(), original)

    def test_source_segment_fetch_error_does_not_mutate_history(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            path.write_text(json.dumps([row(180)], separators=(",", ":")), encoding="utf-8")
            original = path.read_bytes()
            jobs = [{
                "source": "okx",
                "marketSymbol": "TEST-USDT-SWAP",
                "priceFactor": 1.0,
                "startMs": 60_000,
                "endMs": 120_000,
                "fetchEndMs": 120_000,
            }]
            with merge.candidate_store(path) as store:
                with patch.object(source_segments.builder, "fetch_chunk", return_value=("bad", [row(60)], "fatal")):
                    errors = source_segments.fetch_jobs_to_store(store, jobs, "1m", 1)
                self.assertTrue(errors)
                self.assertEqual(store.execute("SELECT COUNT(*) FROM candidates").fetchone()[0], 0)
            self.assertEqual(path.read_bytes(), original)

    def test_okx_archive_fatal_error_does_not_mutate_history(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "public" / "data" / "history" / "TEST" / "1m.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps([row(60)], separators=(",", ":")), encoding="utf-8")
            original = path.read_bytes()
            package = okx_archives.Package(
                market_symbol="TEST-USDT-SWAP",
                inst_family="TEST-USDT",
                month="2024-01",
                filename="TEST-USDT-SWAP-candlesticks-2024-01.zip",
                url="https://example.invalid/fatal.zip",
                size_mb=1.0,
            )
            job = {
                "base": "TEST",
                "marketSymbol": package.market_symbol,
                "instFamily": package.inst_family,
                "month": package.month,
                "priceFactor": 1.0,
                "clipRanges": [{"start": 0, "end": 120_000}],
            }
            frame = {"file": "/data/history/TEST/1m.json"}
            with patch.object(okx_archives, "stage_validated_package", side_effect=RuntimeError("fatal")):
                report = okx_archives.apply_frame_packages(
                    "TEST",
                    frame,
                    [job],
                    {(package.market_symbol, package.month): package},
                    workers=1,
                    root=root,
                    cache_root=root / "cache",
                )
            self.assertEqual(report["status"], "partial")
            self.assertEqual(report["added"], 0)
            self.assertEqual(path.read_bytes(), original)

    def test_large_merge_has_bounded_python_memory(self) -> None:
        """Exercise enough rows to catch accidental whole-array materialization."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            count = 60_000
            write_rows(path, count)

            def candidates():
                for index in range(count):
                    yield row(index * 2 + 1)

            tracemalloc.start()
            try:
                with merge.candidate_store(path) as store:
                    merge.stage_candidates(
                        store,
                        candidates(),
                        [{"start": 0, "end": count * 2 * 1000}],
                    )
                    stats = merge.merge_history_file(path, store)
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()

            self.assertEqual(stats.existing, count)
            self.assertEqual(stats.added, count)
            self.assertEqual(stats.total, count * 2)
            # A list/dict holding 120k candle objects is far above this.  The
            # threshold leaves headroom for JSON decoder and unittest noise.
            self.assertLess(peak, 12 * 1024 * 1024)
            first = next(merge.iter_json_array(path))
            self.assertEqual(first["time"], 0)

    def test_large_gap_scan_has_bounded_python_memory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            write_rows(path, 120_000, step=60)
            tracemalloc.start()
            try:
                stats, ranges, audit = repair.stream_continuity_scan(
                    path,
                    60_000,
                    requested_start_ms=0,
                    requested_end_ms=(120_000 - 1) * 60_000,
                )
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.assertEqual(stats.count, 120_000)
            self.assertEqual(ranges, [])
            self.assertEqual(audit["remainingGaps"], 0)
            self.assertLess(peak, 8 * 1024 * 1024)

    def test_alias_transform_is_streaming_and_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            path.write_text(
                json.dumps([row(3600, 10.0), row(3660, 0.01)], separators=(",", ":")),
                encoding="utf-8",
            )
            transform, audit = source_segments.alias_transformer(
                "1000PEPEUSDT", [3600], [0.01]
            )
            self.assertIsNotNone(transform)
            with merge.candidate_store(path) as store:
                first = merge.merge_history_file(path, store, transform_existing=transform)
            self.assertEqual(first.transformed, 1)
            self.assertEqual(audit, {"scaled": 1, "alreadyCanonical": 1, "unresolved": 0})
            first_bytes = path.read_bytes()
            transform_again, second_audit = source_segments.alias_transformer(
                "1000PEPEUSDT", [3600], [0.01]
            )
            with merge.candidate_store(path) as store:
                second = merge.merge_history_file(path, store, transform_existing=transform_again)
            self.assertEqual(second.transformed, 0)
            self.assertEqual(second_audit, {"scaled": 0, "alreadyCanonical": 2, "unresolved": 0})
            self.assertEqual(path.read_bytes(), first_bytes)

    def test_invalid_existing_array_is_non_destructive(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            path.write_text('{"not":"an array"}', encoding="utf-8")
            original = path.read_bytes()
            with self.assertRaisesRegex(ValueError, "top-level JSON array"):
                with merge.candidate_store(path) as store:
                    merge.stage_candidates(
                        store,
                        [row(60)],
                        [{"start": 0, "end": 120_000}],
                    )
                    merge.merge_history_file(path, store)
            self.assertEqual(path.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
