from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parent))
import apply_cached_archives as combined
import backfill_okx_archives as okx


def candle(timestamp_ms: int, price: float) -> dict[str, float | int]:
    return {
        "time": timestamp_ms // 1000,
        "open": price,
        "high": price + 1,
        "low": price - 1,
        "close": price + 0.5,
        "volume": 2.0,
    }


def binance_zip(rows: list[dict[str, float | int]]) -> bytes:
    output = io.BytesIO()
    lines = ["open_time,open,high,low,close,volume"]
    for row in rows:
        lines.append(",".join([
            str(int(row["time"]) * 1000),
            str(row["open"]),
            str(row["high"]),
            str(row["low"]),
            str(row["close"]),
            str(row["volume"]),
        ]))
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("BTCUSDT-1m-2024-03.csv", "\n".join(lines) + "\n")
    return output.getvalue()


def okx_package(month: str = "2024-03") -> okx.Package:
    filename = f"BTC-USDT-SWAP-candlesticks-{month}.zip"
    return okx.Package(
        market_symbol="BTC-USDT-SWAP",
        inst_family="BTC-USDT",
        month=month,
        filename=filename,
        url=f"https://static.okx.com/archive/{filename}",
        size_mb=1.0,
    )


def okx_zip(rows: list[dict[str, float | int]], package: okx.Package) -> bytes:
    output = io.BytesIO()
    csv_rows = [okx.CSV_HEADER]
    for row in rows:
        csv_rows.append([
            package.market_symbol,
            str(row["open"]),
            str(row["high"]),
            str(row["low"]),
            str(row["close"]),
            str(row["volume"]),
            "2",
            "200",
            str(int(row["time"]) * 1000),
            "1",
        ])
    text = "\n".join(",".join(values) for values in csv_rows) + "\n"
    member = package.filename.removesuffix(".zip") + ".csv"
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, text)
    return output.getvalue()


class CombinedArchiveFixtures(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.history = self.root / "public/data/history/BTC/1m.json"
        self.history.parent.mkdir(parents=True)
        self.okx_cache = self.root / "okx-cache"
        self.manifests = self.root / "manifests"
        self.index = self.root / "public/data/history/index.json"
        self.report = self.root / "reports/combined.json"
        self.journal = self.root / "reports/.transaction.json"
        self.month_start, _ = okx.archive_month_bounds_ms("2024-03")
        self.frame = {
            "file": "/data/history/BTC/1m.json",
            "count": 1,
            "requestedStart": combined.repair.iso_ms(self.month_start),
            "requestedEnd": combined.repair.iso_ms(self.month_start + 3 * 60_000),
            "sourceSegments": [],
        }
        self.package = okx_package()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def write_okx(self, rows: list[dict[str, float | int]]) -> None:
        path = okx.cache_path(self.package, self.okx_cache)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(okx_zip(rows, self.package))

    def plan(
        self,
        *,
        binance_rows: list[dict[str, float | int]],
        okx_rows: list[dict[str, float | int]],
        boundary_ms: int,
    ) -> tuple[combined.FramePlan, bytes]:
        payload = binance_zip(binance_rows)
        self.write_okx(okx_rows)
        binance_job = {
            "source": "binance",
            "marketSymbol": "BTCUSDT",
            "priceFactor": 1.0,
            "month": "2024-03",
            "clipRanges": [{"start": self.month_start, "end": boundary_ms}],
        }
        okx_job = {
            "base": "BTC",
            "marketSymbol": self.package.market_symbol,
            "instFamily": self.package.inst_family,
            "priceFactor": 1.0,
            "month": self.package.month,
            "clipRanges": [{"start": boundary_ms, "end": self.month_start + 4 * 60_000}],
        }
        return combined.FramePlan(
            base="BTC",
            frame=self.frame,
            binance_jobs=[binance_job],
            okx_jobs=[okx_job],
            okx_packages={(self.package.market_symbol, self.package.month): self.package},
            manifest_queries=1,
        ), payload

    @staticmethod
    def available(payload: bytes):
        return {
            "status": "available",
            "payload": payload,
            "url": "https://data.binance.vision/test.zip",
        }


class CombinedApplyTests(CombinedArchiveFixtures):
    def test_two_sources_are_staged_and_merged_once_with_existing_row_wins(self) -> None:
        t0 = self.month_start
        existing = candle(t0 + 60_000, 999.0)
        self.history.write_text(json.dumps([existing]), encoding="utf-8")
        plan, payload = self.plan(
            binance_rows=[candle(t0, 100), candle(t0 + 60_000, 101)],
            okx_rows=[candle(t0 + 60_000, 201), candle(t0 + 120_000, 202)],
            boundary_ms=t0 + 120_000,
        )
        original_merge = combined.stream_merge.merge_history_file
        calls = 0

        def counted_merge(*args, **kwargs):
            nonlocal calls
            calls += 1
            return original_merge(*args, **kwargs)

        with (
            patch.object(combined.binance, "load_cached_archive_status", return_value=self.available(payload)),
            patch.object(combined.stream_merge, "merge_history_file", side_effect=counted_merge),
        ):
            prepared = combined.prepare_frame(plan, root=self.root, okx_cache_root=self.okx_cache)
        try:
            rows = json.loads(prepared.staged_history.read_text(encoding="utf-8"))
            self.assertEqual(calls, 1)
            self.assertEqual([row["time"] for row in rows], [t0 // 1000, t0 // 1000 + 60, t0 // 1000 + 120])
            self.assertEqual(rows[1]["open"], 999.0)
            self.assertEqual(prepared.report["candidateRows"], 3)
            self.assertEqual(prepared.report["addedRows"], 2)
        finally:
            prepared.staged_history.unlink(missing_ok=True)

    def test_clip_boundary_is_half_open_for_both_sources(self) -> None:
        t0 = self.month_start
        self.history.write_text("[]", encoding="utf-8")
        boundary = t0 + 120_000
        plan, payload = self.plan(
            binance_rows=[candle(t0 + 60_000, 101), candle(boundary, 102)],
            okx_rows=[candle(t0 + 60_000, 201), candle(boundary, 202)],
            boundary_ms=boundary,
        )
        with patch.object(
            combined.binance, "load_cached_archive_status", return_value=self.available(payload)
        ):
            prepared = combined.prepare_frame(plan, root=self.root, okx_cache_root=self.okx_cache)
        try:
            rows = json.loads(prepared.staged_history.read_text(encoding="utf-8"))
            self.assertEqual([row["open"] for row in rows], [101.0, 202.0])
        finally:
            prepared.staged_history.unlink(missing_ok=True)

    def test_cross_source_candidate_collision_is_fatal_and_history_untouched(self) -> None:
        t0 = self.month_start
        original = json.dumps([candle(t0, 777.0)], separators=(",", ":")).encode()
        self.history.write_bytes(original)
        plan, payload = self.plan(
            binance_rows=[candle(t0 + 60_000, 101)],
            okx_rows=[candle(t0 + 60_000, 201)],
            boundary_ms=t0 + 120_000,
        )
        plan.binance_jobs[0]["clipRanges"] = [{"start": t0, "end": t0 + 180_000}]
        plan.okx_jobs[0]["clipRanges"] = [{"start": t0, "end": t0 + 180_000}]
        with (
            patch.object(combined.binance, "load_cached_archive_status", return_value=self.available(payload)),
            self.assertRaises(combined.CandidateConflictError),
        ):
            combined.prepare_frame(plan, root=self.root, okx_cache_root=self.okx_cache)
        self.assertEqual(self.history.read_bytes(), original)
        self.assertEqual(list(self.history.parent.glob("*.combined.tmp")), [])

    def test_missing_okx_zip_is_fatal_without_history_mutation(self) -> None:
        t0 = self.month_start
        original = b"[]"
        self.history.write_bytes(original)
        plan, payload = self.plan(
            binance_rows=[candle(t0, 100)],
            okx_rows=[candle(t0 + 120_000, 202)],
            boundary_ms=t0 + 120_000,
        )
        okx.cache_path(self.package, self.okx_cache).unlink()
        with (
            patch.object(combined.binance, "load_cached_archive_status", return_value=self.available(payload)),
            self.assertRaisesRegex(combined.OfflineCacheError, "cache is missing"),
        ):
            combined.prepare_frame(plan, root=self.root, okx_cache_root=self.okx_cache)
        self.assertEqual(self.history.read_bytes(), original)

    def test_trusted_binance_unavailable_is_skipped_and_audited(self) -> None:
        self.history.write_text("[]", encoding="utf-8")
        job = {
            "source": "binance",
            "marketSymbol": "BTCUSDT",
            "priceFactor": 1.0,
            "month": "2024-03",
            "clipRanges": [{"start": self.month_start, "end": self.month_start + 60_000}],
        }
        plan = combined.FramePlan("BTC", self.frame, [job], [], {}, 0)
        negative = {
            "status": "unavailable",
            "url": "https://data.binance.vision/missing.zip",
            "checkedAt": "2026-08-12T00:00:00+00:00",
            "reason": "official 404",
        }
        with patch.object(combined.binance, "load_cached_archive_status", return_value=negative):
            prepared = combined.prepare_frame(plan, root=self.root, okx_cache_root=self.okx_cache)
        try:
            self.assertEqual(prepared.report["unavailablePackages"], 1)
            self.assertEqual(prepared.working_frame["archiveBackfill"]["archivesUnavailable"], 1)
        finally:
            prepared.staged_history.unlink(missing_ok=True)

    def test_verified_daily_fallback_is_available_and_counted_separately(self) -> None:
        self.history.write_text("[]", encoding="utf-8")
        row = candle(self.month_start, 100)
        payload = binance_zip([row])
        job = {
            "source": "binance_spot",
            "marketSymbol": "BTCUSDT",
            "priceFactor": 1.0,
            "month": "2024-03",
            "clipRanges": [{"start": self.month_start, "end": self.month_start + 60_000}],
        }
        plan = combined.FramePlan("BTC", self.frame, [job], [], {}, 0)
        status = {
            **self.available(payload),
            "archiveFallback": "official-daily-packages",
            "fallbackPolicy": combined.binance.DAILY_FALLBACK_POLICY,
            "fallbackManifest": "C:/cache/BTCUSDT-2024-03.daily-fallback.json",
            "dailyPackages": 31,
            "candleRows": 1,
        }
        with patch.object(combined.binance, "load_cached_archive_status", return_value=status):
            prepared = combined.prepare_frame(plan, root=self.root, okx_cache_root=self.okx_cache)
        try:
            self.assertEqual(prepared.report["dailyFallbackPackages"], 1)
            self.assertEqual(prepared.report["dailyFallbackDailyPackages"], 31)
            metadata = prepared.working_frame["archiveBackfill"]
            self.assertEqual(metadata["archiveFallbackPackages"], 1)
            self.assertEqual(metadata["archiveFallbackPolicy"], combined.binance.DAILY_FALLBACK_POLICY)
        finally:
            prepared.staged_history.unlink(missing_ok=True)

    def test_successful_run_checkpoints_history_index_and_report(self) -> None:
        t0 = self.month_start
        self.history.write_text("[]", encoding="utf-8")
        plan, payload = self.plan(
            binance_rows=[candle(t0, 100)],
            okx_rows=[candle(t0 + 120_000, 202)],
            boundary_ms=t0 + 120_000,
        )
        index_value = {
            "generatedAt": "before",
            "symbols": {"BTC": {"timeframes": {"1m": self.frame}}},
        }
        self.index.write_text(json.dumps(index_value), encoding="utf-8")
        with (
            patch.object(combined, "plan_frame", return_value=plan),
            patch.object(combined.binance, "load_cached_archive_status", return_value=self.available(payload)),
        ):
            summary, reports = combined.run(
                root=self.root,
                index_path=self.index,
                report_path=self.report,
                journal_path=self.journal,
                okx_cache_root=self.okx_cache,
                manifest_root=self.manifests,
            )
        published_index = json.loads(self.index.read_text(encoding="utf-8"))
        published_report = json.loads(self.report.read_text(encoding="utf-8"))
        rows = json.loads(self.history.read_text(encoding="utf-8"))
        self.assertEqual(summary["appliedFrames"], 1)
        self.assertEqual(reports[0]["mergedRows"], 2)
        self.assertEqual(published_index["symbols"]["BTC"]["timeframes"]["1m"]["count"], 2)
        self.assertEqual(published_report["summary"]["appliedFrames"], 1)
        self.assertEqual(len(rows), 2)
        self.assertFalse(self.journal.exists())

    def test_checkpoint_replace_failure_rolls_back_history_index_and_report(self) -> None:
        t0 = self.month_start
        original_history = json.dumps([candle(t0, 7)], separators=(",", ":")).encode()
        self.history.write_bytes(original_history)
        plan, payload = self.plan(
            binance_rows=[candle(t0 + 60_000, 100)],
            okx_rows=[candle(t0 + 120_000, 202)],
            boundary_ms=t0 + 120_000,
        )
        with patch.object(
            combined.binance, "load_cached_archive_status", return_value=self.available(payload)
        ):
            prepared = combined.prepare_frame(plan, root=self.root, okx_cache_root=self.okx_cache)
        original_index = b'{"generatedAt":"before"}'
        original_report = b'{"summary":"before"}'
        self.index.write_bytes(original_index)
        self.report.parent.mkdir(parents=True, exist_ok=True)
        self.report.write_bytes(original_report)
        original_replace = combined.os.replace
        injected = False

        def fail_index_checkpoint(source, destination):
            nonlocal injected
            if not injected and Path(destination) == self.index and str(source).endswith(".checkpoint.tmp"):
                injected = True
                raise OSError("injected index checkpoint failure")
            return original_replace(source, destination)

        with (
            patch.object(combined.os, "replace", side_effect=fail_index_checkpoint),
            self.assertRaisesRegex(OSError, "injected index"),
        ):
            combined.commit_checkpoint(
                prepared,
                self.index,
                {"generatedAt": "after"},
                self.report,
                {"summary": "after"},
                self.journal,
            )
        self.assertEqual(self.history.read_bytes(), original_history)
        self.assertEqual(self.index.read_bytes(), original_index)
        self.assertEqual(self.report.read_bytes(), original_report)
        self.assertFalse(self.journal.exists())

    def test_interrupted_rollback_is_reentrant_on_next_recovery(self) -> None:
        destinations = [self.history, self.index, self.report]
        originals = [b"history-before", b"index-before", b"report-before"]
        staged_paths: list[Path] = []
        backup_paths: list[Path] = []
        entries = []
        for destination, original in zip(destinations, originals):
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(b"partially-published")
            backup = destination.with_name(f".{destination.name}.test.rollback")
            backup.write_bytes(original)
            staged = destination.with_name(f".{destination.name}.test.checkpoint.tmp")
            staged.write_bytes(b"staged")
            backup_paths.append(backup)
            staged_paths.append(staged)
            entries.append({
                "destination": str(destination),
                "staged": str(staged),
                "backup": str(backup),
                "existed": True,
            })
        self.journal.parent.mkdir(parents=True, exist_ok=True)
        self.journal.write_text(json.dumps({
            "version": 1,
            "status": "prepared",
            "base": "BTC",
            "files": entries,
        }), encoding="utf-8")
        original_replace = combined.os.replace
        failed = False

        def fail_second_once(source, destination):
            nonlocal failed
            if not failed and Path(destination) == self.index and str(source).endswith(".restore.tmp"):
                failed = True
                raise PermissionError("injected Windows lock")
            return original_replace(source, destination)

        with (
            patch.object(combined.os, "replace", side_effect=fail_second_once),
            self.assertRaisesRegex(PermissionError, "Windows lock"),
        ):
            combined.recover_pending_transaction(self.journal)
        self.assertTrue(self.journal.exists())
        self.assertTrue(all(path.exists() for path in backup_paths))
        combined.recover_pending_transaction(self.journal)
        self.assertEqual([path.read_bytes() for path in destinations], originals)
        self.assertFalse(self.journal.exists())
        self.assertTrue(all(not path.exists() for path in backup_paths + staged_paths))

    def test_binance_cache_evidence_error_is_frame_fatal(self) -> None:
        self.history.write_text("[]", encoding="utf-8")
        job = {
            "source": "binance",
            "marketSymbol": "BTCUSDT",
            "priceFactor": 1.0,
            "month": "2024-03",
            "clipRanges": [{"start": self.month_start, "end": self.month_start + 60_000}],
        }
        plan = combined.FramePlan("BTC", self.frame, [job], [], {}, 0)
        with (
            patch.object(
                combined.binance,
                "load_cached_archive_status",
                side_effect=RuntimeError("conflicting positive and unavailable cache evidence"),
            ),
            self.assertRaisesRegex(RuntimeError, "conflicting positive"),
        ):
            combined.prepare_frame(plan, root=self.root, okx_cache_root=self.okx_cache)
        self.assertEqual(self.history.read_text(encoding="utf-8"), "[]")

    def test_formal_fatal_run_writes_audit_but_not_history_or_index(self) -> None:
        original_history = b"[]"
        self.history.write_bytes(original_history)
        index_value = {"generatedAt": "before", "symbols": {"BTC": {"timeframes": {"1m": self.frame}}}}
        original_index = json.dumps(index_value, separators=(",", ":")).encode()
        self.index.write_bytes(original_index)
        plan = combined.FramePlan("BTC", self.frame, [], [{
            "base": "BTC",
            "marketSymbol": self.package.market_symbol,
            "instFamily": self.package.inst_family,
            "priceFactor": 1.0,
            "month": self.package.month,
            "clipRanges": [{"start": self.month_start, "end": self.month_start + 60_000}],
        }], {(self.package.market_symbol, self.package.month): self.package}, 1)
        with patch.object(combined, "plan_frame", return_value=plan):
            summary, _ = combined.run(
                root=self.root,
                index_path=self.index,
                report_path=self.report,
                journal_path=self.journal,
                okx_cache_root=self.okx_cache,
                manifest_root=self.manifests,
            )
        self.assertEqual(summary["failedFrames"], 1)
        self.assertEqual(self.history.read_bytes(), original_history)
        self.assertEqual(self.index.read_bytes(), original_index)
        self.assertEqual(json.loads(self.report.read_text(encoding="utf-8"))["summary"]["errors"], 1)

    def test_dry_run_is_strictly_read_only(self) -> None:
        t0 = self.month_start
        self.history.write_text("[]", encoding="utf-8")
        plan, payload = self.plan(
            binance_rows=[candle(t0, 100)], okx_rows=[], boundary_ms=t0 + 120_000
        )
        # An empty OKX archive is invalid, so make this a Binance-only audit.
        plan = combined.FramePlan("BTC", self.frame, plan.binance_jobs, [], {}, 0)
        index_value = {"generatedAt": "before", "symbols": {"BTC": {"timeframes": {"1m": self.frame}}}}
        self.index.write_text(json.dumps(index_value), encoding="utf-8")
        before_index = self.index.read_bytes()
        before_history = self.history.read_bytes()
        with (
            patch.object(combined, "plan_frame", return_value=plan),
            patch.object(combined.binance, "load_cached_archive_status", return_value=self.available(payload)),
        ):
            summary, _ = combined.run(
                dry_run=True,
                root=self.root,
                index_path=self.index,
                report_path=self.report,
                journal_path=self.journal,
                okx_cache_root=self.okx_cache,
                manifest_root=self.manifests,
            )
        self.assertEqual(summary["plannedFrames"], 1)
        self.assertEqual(self.index.read_bytes(), before_index)
        self.assertEqual(self.history.read_bytes(), before_history)
        self.assertFalse(self.report.exists())
        self.assertFalse(self.journal.exists())

    def test_dry_run_uses_apply_collision_contract(self) -> None:
        t0 = self.month_start
        self.history.write_text("[]", encoding="utf-8")
        plan, payload = self.plan(
            binance_rows=[candle(t0 + 60_000, 101)],
            okx_rows=[candle(t0 + 60_000, 201)],
            boundary_ms=t0 + 120_000,
        )
        plan.binance_jobs[0]["clipRanges"] = [{"start": t0, "end": t0 + 180_000}]
        plan.okx_jobs[0]["clipRanges"] = [{"start": t0, "end": t0 + 180_000}]
        index_value = {"symbols": {"BTC": {"timeframes": {"1m": self.frame}}}}
        self.index.write_text(json.dumps(index_value), encoding="utf-8")
        with (
            patch.object(combined, "plan_frame", return_value=plan),
            patch.object(combined.binance, "load_cached_archive_status", return_value=self.available(payload)),
        ):
            summary, reports = combined.run(
                dry_run=True,
                root=self.root,
                index_path=self.index,
                report_path=self.report,
                journal_path=self.journal,
                okx_cache_root=self.okx_cache,
                manifest_root=self.manifests,
            )
        self.assertEqual(summary["appliedFrames"], 0)
        self.assertEqual(summary["failedFrames"], 1)
        self.assertIn("CandidateConflictError", reports[0]["errors"][0])
        self.assertFalse(self.report.exists())

    def test_dry_run_stream_scans_existing_history_instead_of_trusting_index_count(self) -> None:
        t0 = self.month_start
        self.history.write_text(json.dumps([candle(t0 + 60_000, 1), candle(t0, 2)]), encoding="utf-8")
        plan = combined.FramePlan("BTC", self.frame, [], [], {}, 0)
        index_value = {"symbols": {"BTC": {"timeframes": {"1m": self.frame}}}}
        self.index.write_text(json.dumps(index_value), encoding="utf-8")
        with patch.object(combined, "plan_frame", return_value=plan):
            summary, reports = combined.run(
                dry_run=True,
                root=self.root,
                index_path=self.index,
                report_path=self.report,
                journal_path=self.journal,
                okx_cache_root=self.okx_cache,
                manifest_root=self.manifests,
            )
        self.assertEqual(summary["failedFrames"], 1)
        self.assertIn("strictly increasing", reports[0]["errors"][0])


class OfflineManifestTests(CombinedArchiveFixtures):
    def test_missing_manifest_cache_is_fatal_without_network_fallback(self) -> None:
        self.frame["sourceSegments"] = [{
            "source": "okx",
            "marketSymbol": "BTC-USDT-SWAP",
            "priceFactor": 1.0,
            "start": "2024-03-01T00:00:00+00:00",
            "end": "2024-03-02T00:00:00+00:00",
        }]
        self.frame["requestedEnd"] = "2024-03-02T00:00:00+00:00"
        now_ms = int(datetime(2024, 4, 1, tzinfo=timezone.utc).timestamp() * 1000)
        with self.assertRaisesRegex(combined.OfflineCacheError, "manifest cache is missing"):
            combined.plan_frame(
                "BTC", self.frame, now_ms=now_ms, manifest_root=self.manifests
            )

    def test_overlapping_source_segments_are_rejected_before_cache_access(self) -> None:
        self.frame["sourceSegments"] = [
            {
                "source": "binance",
                "marketSymbol": "BTCUSDT",
                "priceFactor": 1.0,
                "start": "2024-03-01T00:00:00+00:00",
                "end": "2024-03-02T00:00:00+00:00",
            },
            {
                "source": "okx",
                "marketSymbol": "BTC-USDT-SWAP",
                "priceFactor": 1.0,
                "start": "2024-03-01T12:00:00+00:00",
                "end": "2024-03-03T00:00:00+00:00",
            },
        ]
        with self.assertRaisesRegex(combined.SourcePartitionError, "overlapping"):
            combined.validate_source_partition(self.frame)


if __name__ == "__main__":
    unittest.main()
