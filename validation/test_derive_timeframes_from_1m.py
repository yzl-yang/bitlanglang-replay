from __future__ import annotations

import json
import hashlib
import shutil
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import derive_timeframes_from_1m as derive
import formal_bound_plan
import repair_history_gaps as repair
import repair_source_boundary_buckets as boundary_fallback
import validate_target4_data as target4_validator


BASE = 24 * 60 * 60


def candle(timestamp: int, price: float, volume: float = 1.0) -> dict[str, int | float]:
    return {
        "time": timestamp,
        "open": price,
        "high": price + 2.0,
        "low": price - 1.0,
        "close": price + 1.0,
        "volume": volume,
    }


def write_fixture(
    root: Path,
    source_rows: list[dict[str, int | float]],
    target_rows: list[dict[str, int | float]],
    source_segments: list[dict[str, object]] | None = None,
    target_timeframe: str = "5m",
) -> Path:
    history_root = root / "history"
    symbol_root = history_root / "TEST"
    symbol_root.mkdir(parents=True)
    (symbol_root / "1m.json").write_text(
        json.dumps(source_rows, separators=(",", ":")), encoding="utf-8"
    )
    (symbol_root / f"{target_timeframe}.json").write_text(
        json.dumps(target_rows, separators=(",", ":")), encoding="utf-8"
    )
    source_frame: dict[str, object] = {
        "file": "/data/history/TEST/1m.json",
        "count": len(source_rows),
        "start": derive.utc_iso(int(source_rows[0]["time"])),
        "end": derive.utc_iso(int(source_rows[-1]["time"])),
        "requestedStart": derive.utc_iso(int(source_rows[0]["time"])),
        "requestedEnd": derive.utc_iso(int(source_rows[-1]["time"])),
        "source": "venue-a",
        "marketSymbol": "TEST-A",
        "priceFactor": 1.0,
        "sourceSegmentationVersion": 2,
        "terminalCandidate": {
            "source": "venue-a",
            "marketSymbol": "TEST-A",
            "activeAtDiscovery": True,
        },
    }
    if source_segments is not None:
        source_frame["sourceSegments"] = source_segments
    target_frame = {
        "file": f"/data/history/TEST/{target_timeframe}.json",
        "count": len(target_rows),
        "start": derive.utc_iso(int(target_rows[0]["time"])),
        "end": derive.utc_iso(int(target_rows[-1]["time"])),
        "requestedStart": derive.utc_iso(int(target_rows[0]["time"])),
        "requestedEnd": derive.utc_iso(int(target_rows[-1]["time"])),
        "source": "venue-native",
        "marketSymbol": "TEST-NATIVE",
    }
    index = {
        "version": "history-v1",
        "sourceSegmentationVersion": 2,
        "symbols": {
            "TEST": {
                "source": "binance",
                "marketSymbol": "TESTAUSDT",
                "historyEndMode": "latest-snapshot",
                "requestedStart": derive.utc_iso(int(source_rows[0]["time"])),
                "requestedEnd": derive.utc_iso(int(source_rows[-1]["time"]) + 60),
                "timeframes": {"1m": source_frame, target_timeframe: target_frame},
            }
        },
    }
    index_path = history_root / "index.json"
    index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")
    return index_path


class DeriveTimeframesFromOneMinuteTests(unittest.TestCase):
    def test_atomic_write_json_retries_winerror_five_then_succeeds(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "index.json"
            path.write_bytes(b"old-index")
            real_replace = derive.os.replace
            attempts = 0

            def replace_after_transient_lock(source: Path, destination: Path) -> None:
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    error = OSError("transient Windows sharing violation")
                    error.winerror = 5
                    raise error
                real_replace(source, destination)

            with (
                mock.patch.object(derive.os, "replace", side_effect=replace_after_transient_lock),
                mock.patch.object(derive.time, "sleep") as sleep,
            ):
                length, digest = derive.atomic_write_json(path, {"status": "new"})

            expected = derive.json_bytes({"status": "new"})
            self.assertEqual(path.read_bytes(), expected)
            self.assertEqual(length, len(expected))
            self.assertEqual(digest, derive.hashlib.sha256(expected).hexdigest())
            self.assertEqual(attempts, 2)
            sleep.assert_called_once_with(derive.ATOMIC_REPLACE_INITIAL_DELAY_SECONDS)
            self.assertEqual(list(path.parent.glob(".index.json.*.tmp")), [])

    def test_atomic_write_json_exhausts_permission_retries_and_preserves_old_file(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "index.json"
            original = b"old-index"
            path.write_bytes(original)
            with (
                mock.patch.object(derive, "ATOMIC_REPLACE_ATTEMPTS", 3),
                mock.patch.object(
                    derive.os,
                    "replace",
                    side_effect=PermissionError("persistent sharing violation"),
                ) as replace,
                mock.patch.object(derive.time, "sleep") as sleep,
            ):
                with self.assertRaises(PermissionError):
                    derive.atomic_write_json(path, {"status": "new"})

            self.assertEqual(replace.call_count, 3)
            self.assertEqual(sleep.call_count, 2)
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(list(path.parent.glob(".index.json.*.tmp")), [])

    def test_atomic_write_json_does_not_retry_other_os_errors(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "index.json"
            original = b"old-index"
            path.write_bytes(original)
            with (
                mock.patch.object(
                    derive.os,
                    "replace",
                    side_effect=OSError("non-permission replace failure"),
                ) as replace,
                mock.patch.object(derive.time, "sleep") as sleep,
            ):
                with self.assertRaises(OSError):
                    derive.atomic_write_json(path, {"status": "new"})

            replace.assert_called_once()
            sleep.assert_not_called()
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(list(path.parent.glob(".index.json.*.tmp")), [])

    def test_arb_style_first_partial_hour_is_generated_and_audited(self) -> None:
        # Listing starts at 14:02 UTC.  Every real minute through 14:59 exists,
        # so the 14:00 chart bucket is a truthful initial partial hour and
        # contains a hypothetical 14:35 trade event.
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(2, 60)]
        native = [candle(BASE - 3600, 2.0), candle(BASE, 999.0)]
        source_segments = [
            {
                "source": "venue-a",
                "marketSymbol": "TEST-A",
                "start": derive.utc_iso(BASE + 60),
                "end": None,
            }
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(
                root,
                source,
                native,
                source_segments,
                target_timeframe="1h",
            )
            report = derive.derive_dataset(
                index_path=index_path,
                history_root=index_path.parent,
                symbols={"TEST"},
                timeframes={"1h"},
            )
            rows = json.loads((index_path.parent / "TEST" / "1h.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 3600, BASE])
            partial = rows[-1]
            self.assertEqual(partial["open"], source[0]["open"])
            self.assertEqual(partial["close"], source[-1]["close"])
            self.assertEqual(partial["high"], max(row["high"] for row in source))
            self.assertLessEqual(partial["time"], BASE + 35 * 60)
            self.assertLess(BASE + 35 * 60, partial["time"] + 3600)

            frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["1h"]
            self.assertEqual(frame["derivedFrom"]["partialLeadingBuckets"], 1)
            self.assertEqual(frame["derivedFrom"]["generatedBuckets"], 1)
            leading_segment = frame["sourceSegments"][-1]
            self.assertEqual(leading_segment["bucketCoverage"], "partial-leading")
            self.assertEqual(leading_segment["actualFirstMinute"], derive.utc_iso(BASE + 2 * 60))
            self.assertEqual(report["reports"][0]["partialLeadingBuckets"], 1)

    def test_partial_leading_bucket_with_ordinary_gap_is_rejected(self) -> None:
        source = [
            candle(BASE + index * 60, 10.0 + index)
            for index in range(2, 60)
            if index != 10
        ]
        native = [candle(BASE - 3600, 2.0), candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native, target_timeframe="1h")
            report = derive.derive_dataset(
                index_path=index_path,
                history_root=index_path.parent,
                symbols={"TEST"},
                timeframes={"1h"},
            )
            rows = json.loads((index_path.parent / "TEST" / "1h.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 3600])
            self.assertEqual(report["reports"][0]["generatedBuckets"], 0)
            self.assertEqual(report["reports"][0]["partialLeadingBuckets"], 0)
            self.assertEqual(report["reports"][0]["skippedBuckets"], {"internalGap": 1})

    def test_later_partial_hour_after_an_internal_gap_is_rejected(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(60)]
        source.extend(
            candle(BASE + index * 60, 10.0 + index)
            for index in range(62, 120)
        )
        native = [
            candle(BASE - 3600, 2.0),
            candle(BASE, 999.0),
            candle(BASE + 3600, 999.0),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native, target_timeframe="1h")
            report = derive.derive_dataset(
                index_path=index_path,
                history_root=index_path.parent,
                symbols={"TEST"},
                timeframes={"1h"},
            )
            rows = json.loads((index_path.parent / "TEST" / "1h.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 3600, BASE])
            self.assertEqual(report["reports"][0]["generatedBuckets"], 1)
            self.assertEqual(report["reports"][0]["partialLeadingBuckets"], 0)
            self.assertEqual(report["reports"][0]["skippedBuckets"], {"partialBucket": 1})

    def test_unfinished_trailing_bucket_is_never_generated(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(2, 39)]
        native = [candle(BASE - 3600, 2.0), candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native, target_timeframe="1h")
            report = derive.derive_dataset(
                index_path=index_path,
                history_root=index_path.parent,
                symbols={"TEST"},
                timeframes={"1h"},
            )
            rows = json.loads((index_path.parent / "TEST" / "1h.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 3600])
            self.assertEqual(report["reports"][0]["generatedBuckets"], 0)
            self.assertEqual(report["reports"][0]["partialLeadingBuckets"], 0)
            self.assertEqual(report["reports"][0]["skippedBuckets"], {"partialBucket": 1})

    def test_proven_terminal_boundary_generates_truthful_partial_trailing_bucket(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(39)]
        native = [candle(BASE - 3600, 2.0), candle(BASE, 999.0)]
        source_segments = [{
            "source": "venue-a",
            "marketSymbol": "TEST-A",
            "priceFactor": 1.0,
            "start": derive.utc_iso(BASE),
            "end": derive.utc_iso(BASE + 39 * 60),
        }]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(
                root, source, native, source_segments, target_timeframe="1h"
            )
            index = json.loads(index_path.read_text(encoding="utf-8"))
            source_frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            snapshot_last_open = BASE + 10 * 3600 - 60
            lag = (snapshot_last_open - int(source[-1]["time"])) // 60
            source_frame["terminalBoundary"] = {
                "status": "terminal-detected",
                "source": "venue-a",
                "marketSymbol": "TEST-A",
                "requestedSnapshot": derive.utc_iso(snapshot_last_open),
                "lastRealCandle": derive.utc_iso(int(source[-1]["time"])),
                "lagCandles": lag,
                "evidenceUrl": "https://example.invalid/proven-terminal",
                "checkedAt": "2026-01-01T00:00:00+00:00",
            }
            index["symbols"]["TEST"]["requestedEnd"] = derive.utc_iso(BASE + 10 * 3600)
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")

            report = derive.derive_dataset(
                index_path=index_path,
                history_root=index_path.parent,
                symbols={"TEST"},
                timeframes={"1h"},
            )
            rows = json.loads((index_path.parent / "TEST" / "1h.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 3600, BASE])
            self.assertEqual(rows[-1]["close"], source[-1]["close"])
            frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["1h"]
            tail = frame["sourceSegments"][-1]
            self.assertEqual(tail["bucketCoverage"], "partial-trailing")
            self.assertEqual(tail["actualLastMinute"], derive.utc_iso(int(source[-1]["time"])))
            self.assertEqual(frame["derivedFrom"]["partialTrailingBuckets"], 1)
            self.assertEqual(report["reports"][0]["partialTrailingBuckets"], 1)
            self.assertEqual(
                frame["terminalBoundary"]["derivedFromLastRealCandle"],
                derive.utc_iso(int(source[-1]["time"])),
            )
            file_report = {
                "first": derive.utc_iso(BASE - 3600),
                "last": derive.utc_iso(BASE),
                "segmentCoverageMissCount": 0,
            }
            validated = target4_validator.validate_source_segments(frame, "1h", file_report, 2)
            self.assertEqual(validated["status"], "passed", validated["issues"])

    def test_current_snapshot_never_unlocks_partial_trailing_bucket(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(39)]
        native = [candle(BASE - 3600, 2.0), candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native, target_timeframe="1h")
            index = json.loads(index_path.read_text(encoding="utf-8"))
            source_frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            source_frame["terminalBoundary"] = {
                "status": "current",
                "source": "venue-a",
                "marketSymbol": "TEST-A",
                "requestedSnapshot": derive.utc_iso(int(source[-1]["time"]) + 2 * 60),
                "lastRealCandle": derive.utc_iso(int(source[-1]["time"])),
                "lagCandles": 2,
                "evidenceUrl": "https://example.invalid/current",
                "checkedAt": "2026-01-01T00:00:00+00:00",
            }
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")
            report = derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"1h"})
            rows = json.loads((index_path.parent / "TEST" / "1h.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 3600])
            self.assertEqual(report["reports"][0]["partialTrailingBuckets"], 0)
            self.assertEqual(report["reports"][0]["skippedBuckets"], {"partialBucket": 1})

    def test_terminal_1m_boundary_overrides_stale_target_requested_metadata(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        native = [candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            index = json.loads(index_path.read_text(encoding="utf-8"))
            source_frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            source_frame["terminalBoundary"] = {
                "status": "terminal-detected",
                "source": "venue-a",
                "marketSymbol": "TEST-A",
                "requestedSnapshot": derive.utc_iso(BASE + 10 * 3600 - 60),
                "lastRealCandle": derive.utc_iso(BASE + 4 * 60),
                "lagCandles": 596,
                "evidenceUrl": "https://example.invalid/one-minute-terminal",
                "checkedAt": "2026-01-01T00:00:00+00:00",
            }
            index["symbols"]["TEST"]["requestedEnd"] = derive.utc_iso(BASE + 10 * 3600)
            target = index["symbols"]["TEST"]["timeframes"]["5m"]
            target["requestedStart"] = derive.utc_iso(BASE - 24 * 60 * 60)
            target["requestedEnd"] = derive.utc_iso(BASE + 365 * 24 * 60 * 60)
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")

            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["5m"]
            self.assertEqual(frame["requestedStart"], derive.utc_iso(BASE))
            self.assertEqual(frame["requestedEnd"], derive.utc_iso(BASE))
            self.assertNotEqual(frame["requestedStart"], target["requestedStart"])
            self.assertNotEqual(frame["requestedEnd"], target["requestedEnd"])
            self.assertEqual(frame["terminalBoundary"]["lastRealCandle"], derive.utc_iso(BASE))
            self.assertNotEqual(
                frame["terminalBoundary"]["lastRealCandle"], source_frame["terminalBoundary"]["lastRealCandle"]
            )
            self.assertEqual(frame["terminalBoundary"]["requestedSnapshot"], derive.utc_iso(BASE + 9 * 3600 + 55 * 60))
            self.assertEqual(frame["terminalBoundary"]["lagCandles"], 119)
            self.assertEqual(frame["sourceSegments"][-1]["end"], derive.utc_iso(BASE + 5 * 60))

    def test_real_native_candle_can_extend_beyond_1m_requested_end(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        native = [candle(BASE, 999.0), candle(BASE + 5 * 60, 20.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["5m"]
            self.assertEqual(frame["requestedEnd"], derive.utc_iso(BASE + 5 * 60))
            rows = json.loads((index_path.parent / "TEST" / "5m.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE, BASE + 5 * 60])

    def test_derived_metadata_tracks_tail_version_candidate_and_clears_old_audit(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        native = [candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            index = json.loads(index_path.read_text(encoding="utf-8"))
            source_frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            source_frame["terminalPromotion"] = {
                "status": "retained",
                "selectionPolicy": "latest-real-candle-across-supported-exact-base-venues",
                "checkedAt": "2026-01-01T00:00:00+00:00",
                "selectedCandidate": {"source": "venue-a", "marketSymbol": "TEST-A"},
            }
            target = index["symbols"]["TEST"]["timeframes"]["5m"]
            target["coverageAudit"] = {
                "status": "complete",
                "remainingGaps": 99,
                "missingCandles": 999,
            }
            target["sourceSegmentationVersion"] = 1
            target["source"] = "stale-venue"
            target["marketSymbol"] = "STALE"
            target["priceFactor"] = 9.0
            target["terminalCandidate"] = {
                "source": "stale-venue",
                "marketSymbol": "STALE",
                "activeAtDiscovery": False,
            }
            target["terminalBoundary"] = {"status": "stale"}
            target["terminalPromotion"] = {"status": "stale-target-copy"}
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")

            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["5m"]
            tail = frame["sourceSegments"][-1]
            self.assertEqual(frame["sourceSegmentationVersion"], 2)
            self.assertEqual(frame["source"], tail["source"])
            self.assertEqual(frame["marketSymbol"], tail["marketSymbol"])
            self.assertEqual(frame["priceFactor"], tail["priceFactor"])
            self.assertEqual(frame["terminalCandidate"]["source"], tail["source"])
            self.assertEqual(frame["terminalCandidate"]["marketSymbol"], tail["marketSymbol"])
            self.assertTrue(frame["terminalCandidate"]["activeAtDiscovery"])
            self.assertNotIn("terminalBoundary", frame)
            self.assertNotIn("terminalPromotion", frame)
            self.assertEqual(
                frame["derivedFrom"]["sourceTerminalPromotion"],
                source_frame["terminalPromotion"],
            )
            self.assertNotIn("coverageAudit", frame)
            file_report = {
                "first": derive.utc_iso(BASE),
                "last": derive.utc_iso(BASE),
                "segmentCoverageMissCount": 0,
            }
            source_contract = target4_validator.validate_source_segments(
                frame, "5m", file_report, 2
            )
            self.assertEqual(source_contract["status"], "passed", source_contract["issues"])
            endpoint_contract = target4_validator.validate_endpoint_policy(
                frame,
                index["symbols"]["TEST"],
                "5m",
                file_report,
            )
            self.assertEqual(endpoint_contract["status"], "passed", endpoint_contract["issues"])
            derived_contract = target4_validator.validate_derived_source_contract(
                frame,
                index["symbols"]["TEST"],
                "5m",
            )
            self.assertEqual(derived_contract["status"], "passed", derived_contract["issues"])

            changed_symbol = json.loads(json.dumps(index["symbols"]["TEST"]))
            changed_symbol["timeframes"]["1m"]["terminalPromotion"]["checkedAt"] = (
                "2026-01-02T00:00:00+00:00"
            )
            stale_contract = target4_validator.validate_derived_source_contract(
                frame,
                changed_symbol,
                "5m",
            )
            self.assertEqual(stale_contract["status"], "failed")
            self.assertEqual(
                [item["code"] for item in stale_contract["issues"]],
                ["derived-terminal-promotion-mismatch"],
            )
            old_version_frame = json.loads(json.dumps(frame))
            old_version_frame["derivationVersion"] = 4
            old_version_contract = target4_validator.validate_derived_source_contract(
                old_version_frame,
                index["symbols"]["TEST"],
                "5m",
            )
            self.assertIn("derived-version", [item["code"] for item in old_version_contract["issues"]])

    def test_one_complete_utc_day_produces_every_supported_timeframe(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index / 1000, 0.1) for index in range(24 * 60)]
        source_frame = {
            "file": "/data/history/TEST/1m.json",
            "count": len(source),
            "start": derive.utc_iso(BASE),
            "end": derive.utc_iso(BASE + (len(source) - 1) * 60),
            "source": "venue-a",
            "marketSymbol": "TEST-A",
        }
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_path = root / "1m.json"
            source_path.write_text(json.dumps(source, separators=(",", ":")), encoding="utf-8")
            profile = derive.derive_spools(
                source_path,
                source_frame,
                list(derive.TARGET_SECONDS),
                root,
            )
            self.assertEqual(
                {name: state.sink.count for name, state in profile["states"].items()},
                {"5m": 288, "15m": 96, "1h": 24, "4h": 6, "1d": 1},
            )
            daily, _ = next(derive.iter_jsonl(root / "1d.jsonl"))
            self.assertEqual(daily["time"], BASE)
            self.assertEqual(daily["open"], source[0]["open"])
            self.assertEqual(daily["close"], source[-1]["close"])
            self.assertAlmostEqual(daily["volume"], 144.0)

    def test_ohlcv_utc_buckets_replace_overlap_and_retain_native_outside(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index, index + 0.25) for index in range(10)]
        native = [
            candle(BASE - 300, 2.0, 3.0),
            candle(BASE, 999.0, 3.0),
            candle(BASE + 300, 999.0, 3.0),
            candle(BASE + 600, 4.0, 3.0),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            report = derive.derive_dataset(
                index_path=index_path,
                history_root=index_path.parent,
                symbols={"TEST"},
                timeframes={"5m"},
            )
            self.assertEqual(report["statusCounts"], {"derived": 1})

            rows = json.loads((index_path.parent / "TEST" / "5m.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 300, BASE, BASE + 300, BASE + 600])
            first = rows[1]
            self.assertEqual(first["open"], source[0]["open"])
            self.assertEqual(first["high"], max(row["high"] for row in source[:5]))
            self.assertEqual(first["low"], min(row["low"] for row in source[:5]))
            self.assertEqual(first["close"], source[4]["close"])
            self.assertAlmostEqual(first["volume"], sum(float(row["volume"]) for row in source[:5]))
            self.assertNotEqual(first["open"], 999.0)

            frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["5m"]
            self.assertEqual(frame["derivedFrom"]["algorithm"], derive.ALGORITHM)
            self.assertEqual(frame["derivedFrom"]["mergePolicy"], derive.MERGE_POLICY)
            self.assertEqual(frame["derivedFrom"]["generatedBuckets"], 2)
            self.assertEqual(
                [segment["origin"] for segment in frame["sourceSegments"]],
                ["retained-native", "derived-1m", "retained-native"],
            )
            self.assertEqual(frame["requestedStart"], derive.utc_iso(BASE - 300))
            self.assertEqual(frame["requestedEnd"], derive.utc_iso(BASE + 600))

    def test_proven_terminal_discards_stale_native_suffix_but_keeps_prefix(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(10)]
        native = [
            candle(BASE - 300, 2.0),
            candle(BASE, 999.0),
            candle(BASE + 300, 999.0),
            candle(BASE + 600, 999.0),
            candle(BASE + 900, 999.0),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_segments = [{
                "source": "venue-a",
                "marketSymbol": "TEST-A",
                "priceFactor": 1.0,
                "start": derive.utc_iso(BASE),
                "end": derive.utc_iso(BASE + 10 * 60),
            }]
            index_path = write_fixture(root, source, native, source_segments)
            index = json.loads(index_path.read_text(encoding="utf-8"))
            source_frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            source_frame["terminalBoundary"] = {
                "status": "terminal-detected",
                "source": source_frame["source"],
                "marketSymbol": source_frame["marketSymbol"],
                "requestedSnapshot": derive.utc_iso(BASE + 3600),
                "lastRealCandle": derive.utc_iso(BASE + 9 * 60),
                "lagCandles": 51,
                "evidenceUrl": "https://example.invalid/terminal",
                "checkedAt": "2026-01-01T00:00:00+00:00",
            }
            index["symbols"]["TEST"]["requestedEnd"] = derive.utc_iso(BASE + 3660)
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")

            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            rows = json.loads((index_path.parent / "TEST" / "5m.json").read_text(encoding="utf-8"))
            self.assertEqual(
                [row["time"] for row in rows],
                [BASE - 300, BASE, BASE + 300],
            )
            frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["5m"]
            self.assertEqual(frame["requestedEnd"], derive.utc_iso(BASE + 300))
            self.assertEqual(frame["end"], derive.utc_iso(BASE + 300))
            self.assertEqual(frame["terminalBoundary"]["lastRealCandle"], derive.utc_iso(BASE + 300))

    def test_index_counts_transition_from_129_439_to_129_774(self) -> None:
        timeframes = ["1m", "5m", "15m", "1h", "4h", "1d"]
        index = {"timeframes": timeframes, "symbols": {}}
        for position in range(129):
            names = timeframes if position < 62 else ["1m"]
            index["symbols"][f"S{position:03d}"] = {
                "timeframes": {name: {} for name in names}
            }
        self.assertEqual(
            derive.refresh_index_counts(index),
            {
                "symbolCount": 129,
                "frameCount": 439,
                "timeframeCounts": {
                    "1m": 129,
                    "5m": 62,
                    "15m": 62,
                    "1h": 62,
                    "4h": 62,
                    "1d": 62,
                },
            },
        )
        for position in range(62, 129):
            index["symbols"][f"S{position:03d}"]["timeframes"].update(
                {name: {} for name in timeframes[1:]}
            )
        self.assertEqual(
            derive.refresh_index_counts(index),
            {
                "symbolCount": 129,
                "frameCount": 774,
                "timeframeCounts": {name: 129 for name in timeframes},
            },
        )

    def test_real_1m_gap_is_not_hidden_by_native_target_candle(self) -> None:
        source = [
            candle(BASE, 10.0),
            candle(BASE + 60, 11.0),
            candle(BASE + 180, 13.0),
            candle(BASE + 240, 14.0),
        ]
        native = [candle(BASE - 300, 2.0), candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            report = derive.derive_dataset(
                index_path=index_path,
                history_root=index_path.parent,
                symbols={"TEST"},
                timeframes={"5m"},
            )
            rows = json.loads((index_path.parent / "TEST" / "5m.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 300])
            frame_report = report["reports"][0]
            self.assertEqual(frame_report["generatedBuckets"], 0)
            self.assertEqual(frame_report["skippedBuckets"], {"internalGap": 1})

    def test_bucket_crossing_source_boundary_is_omitted(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        source_segments = [
            {
                "source": "venue-a",
                "marketSymbol": "TEST-A",
                "start": derive.utc_iso(BASE),
                "end": derive.utc_iso(BASE + 120),
            },
            {
                "source": "bybit",
                "marketSymbol": "TESTBUSDT",
                "start": derive.utc_iso(BASE + 120),
                "end": None,
            },
        ]
        native = [candle(BASE - 300, 2.0), candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native, source_segments)
            report = derive.derive_dataset(
                index_path=index_path,
                history_root=index_path.parent,
                symbols={"TEST"},
                timeframes={"5m"},
            )
            rows = json.loads((index_path.parent / "TEST" / "5m.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 300])
            self.assertEqual(
                report["reports"][0]["skippedBuckets"], {"sourceBoundaryOrUnmapped": 1}
            )

    def test_ordinary_repair_keeps_boundary_gap_but_verified_native_fallback_can_fill(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(15)]
        source_segments = [
            {
                "source": "binance",
                "marketSymbol": "TESTAUSDT",
                "priceFactor": 1.0,
                "start": derive.utc_iso(BASE),
                "end": derive.utc_iso(BASE + 7 * 60),
            },
            {
                "source": "bybit",
                "marketSymbol": "TESTBUSDT",
                "priceFactor": 1.0,
                "start": derive.utc_iso(BASE + 7 * 60),
                "end": None,
            },
        ]
        native = [
            candle(BASE, 999.0),
            candle(BASE + 5 * 60, 999.0),
            candle(BASE + 10 * 60, 999.0),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native, source_segments)
            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})

            index = json.loads(index_path.read_text(encoding="utf-8"))
            frame = index["symbols"]["TEST"]["timeframes"]["5m"]
            target_path = index_path.parent / "TEST" / "5m.json"
            rows = json.loads(target_path.read_text(encoding="utf-8"))
            missing_bucket = BASE + 5 * 60
            self.assertEqual([row["time"] for row in rows], [BASE, BASE + 10 * 60])

            _, missing_ranges, audit = repair.stream_continuity_scan(
                target_path,
                5 * 60 * 1000,
                BASE * 1000,
                (BASE + 10 * 60) * 1000,
            )
            self.assertEqual(audit["remainingGaps"], 1)
            self.assertEqual(len(missing_ranges), 1)
            jobs = repair.source_jobs_for_range(
                frame,
                "5m",
                missing_ranges[0][0],
                missing_ranges[0][1],
            )
            # The scanner includes the known candles on both sides in its
            # repair range. Jobs may re-query those endpoints, but the omitted
            # boundary bucket belongs to no source segment and is unreachable.
            missing_ms = missing_bucket * 1000
            self.assertTrue(jobs)
            self.assertTrue(
                all(not (int(job["start"]) <= missing_ms <= int(job["end"])) for job in jobs)
            )

            # The derivation remains conservative. A separate, auditable
            # fallback may fill exactly this bucket only with one source's
            # native 5m candle; it never aggregates the mixed 1m rows.
            discovery = boundary_fallback.discover(
                index,
                [],
                index_path.parent,
                symbols={"TEST"},
                timeframes={"5m"},
            )
            self.assertEqual(discovery["failures"], [])
            self.assertEqual(len(discovery["plans"]), 1)
            plan = discovery["plans"][0]

            def native_fetch(source: str, symbol: str, timeframe: str, start: int, end: int, factor: float):
                del factor
                row = {
                    "time": start // 1000,
                    "open": 15.0,
                    "high": 21.0,
                    "low": 14.0,
                    "close": 20.0,
                    "volume": 10.0,
                }
                url = boundary_fallback.builder.history_query_url(source, symbol, timeframe, start, end)
                raw = [[start, row["open"], row["high"], row["low"], row["close"], row["volume"]]]
                payload = raw if source == "binance" else {"retCode": 0, "retMsg": "OK", "result": {"list": raw}}
                boundary_fallback.market.write_cache_atomic(
                    boundary_fallback.market.cache_key(url), payload
                )
                return url, [row], None

            with mock.patch.object(
                boundary_fallback.market, "CACHE", root / "market-cache"
            ):
                fetched = boundary_fallback.fetch_plan(plan, native_fetch)
            self.assertEqual(fetched["status"], "filled")
            boundary_fallback.publish(
                index_path,
                index_path.parent,
                index,
                [fetched],
            )
            repaired_rows = json.loads(target_path.read_text(encoding="utf-8"))
            self.assertEqual(
                [row["time"] for row in repaired_rows],
                [BASE, missing_bucket, BASE + 10 * 60],
            )
            repaired_frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["5m"]
            self.assertEqual(
                repaired_frame["sourceBoundaryFallback"]["buckets"][0]["status"],
                "filled",
            )

    def test_rerun_resumes_byte_identically_and_dry_run_has_no_persistent_writes(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        native = [candle(BASE - 300, 2.0), candle(BASE, 999.0), candle(BASE + 300, 4.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            target_path = index_path.parent / "TEST" / "5m.json"
            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            first_index = index_path.read_bytes()
            first_target = target_path.read_bytes()

            resumed = derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            self.assertEqual(resumed["statusCounts"], {"resumed": 1})
            self.assertEqual(index_path.read_bytes(), first_index)
            self.assertEqual(target_path.read_bytes(), first_target)


class ProductionDerivationLineageTests(unittest.TestCase):
    TARGETS = ("5m", "15m", "1h", "4h", "1d")

    def _fixture(
        self, root: Path
    ) -> tuple[Path, Path, Path, Path, formal_bound_plan.AuthorizedBoundPlan]:
        history_root = root / "public/data/history"
        history_root.mkdir(parents=True)
        copied_code = root / "validation/derive_timeframes_from_1m.py"
        copied_code.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(Path(derive.__file__).resolve(), copied_code)

        symbols: dict[str, object] = {}
        for position in range(129):
            base = f"S{position:03d}"
            symbol_root = history_root / base
            symbol_root.mkdir()
            source_payload = derive.json_bytes([candle(BASE, 10.0 + position)])
            source_path = symbol_root / "1m.json"
            source_path.write_bytes(source_payload)
            source_frame: dict[str, object] = {
                "file": f"/data/history/{base}/1m.json",
                "count": 1,
                "start": derive.utc_iso(BASE),
                "end": derive.utc_iso(BASE),
                "requestedStart": derive.utc_iso(BASE),
                "requestedEnd": derive.utc_iso(BASE),
                "source": "fixture",
                "marketSymbol": f"{base}USDT",
                "priceFactor": 1.0,
                "sourceSegmentationVersion": 2,
                "sourceSegments": [{
                    "source": "fixture",
                    "marketSymbol": f"{base}USDT",
                    "priceFactor": 1.0,
                    "start": derive.utc_iso(BASE),
                    "end": derive.utc_iso(BASE + 60),
                }],
            }
            frames: dict[str, object] = {"1m": source_frame}
            if position < 62:
                for timeframe in self.TARGETS:
                    frames[timeframe] = {"file": f"/data/history/{base}/{timeframe}.json"}
            symbols[base] = {
                "source": "fixture",
                "marketSymbol": f"{base}USDT",
                "requestedStart": derive.utc_iso(BASE),
                "requestedEnd": derive.utc_iso(BASE),
                "timeframes": frames,
            }
        index = {
            "version": "history-v1",
            "sourceSegmentationVersion": 2,
            "timeframes": ["1m", *self.TARGETS],
            "symbolCount": 129,
            "frameCount": 439,
            "timeframeCounts": {
                "1m": 129,
                "5m": 62,
                "15m": 62,
                "1h": 62,
                "4h": 62,
                "1d": 62,
            },
            "symbols": symbols,
        }
        index_path = history_root / "index.json"
        index_payload = derive.json_bytes(index)
        index_path.write_bytes(index_payload)
        index_sha = hashlib.sha256(index_payload).hexdigest()

        stage_root = root / "validation/staging/fixture"
        stage_root.mkdir(parents=True)
        apply_path = root / "validation/reports/full_history_bootstrap_apply.json"
        orchestration_path = stage_root / "orchestration-plan.json"
        state_path = stage_root / "orchestration-state.json"
        bound_path = stage_root / "bound-bootstrap-plan.json"
        discovery_path = root / "validation/reports/full_history_bootstrap_plan.json"
        for path in (apply_path, orchestration_path, state_path, bound_path, discovery_path):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("{}", encoding="utf-8")
        fixed_sha = {
            "apply": "1" * 64,
            "orchestration": "2" * 64,
            "state": "3" * 64,
            "bound": "4" * 64,
            "discovery": "5" * 64,
            "toolchain": "6" * 64,
        }
        authorized = formal_bound_plan.AuthorizedBoundPlan(
            root=root,
            index_path=index_path,
            apply_report_path=apply_path,
            orchestration_path=orchestration_path,
            state_path=state_path,
            bound_plan_path=bound_path,
            discovery_plan_path=discovery_path,
            index=index,
            apply_report={},
            orchestration={},
            state={},
            bound_plan={},
            discovery_plan={},
            index_sha256=index_sha,
            apply_report_sha256=fixed_sha["apply"],
            orchestration_sha256=fixed_sha["orchestration"],
            state_sha256=fixed_sha["state"],
            bound_plan_sha256=fixed_sha["bound"],
            discovery_plan_sha256=fixed_sha["discovery"],
            toolchain_bundle_sha256=fixed_sha["toolchain"],
            stage_root=stage_root,
        )
        canonical_path = formal_bound_plan.authorization_report_path(root)
        canonical = {
            "schemaVersion": formal_bound_plan.AUTHORIZATION_REPORT_SCHEMA,
            "status": "passed",
            "published": True,
            "authorization": {
                "applyReportPath": str(apply_path),
                "applyReportSha256": fixed_sha["apply"],
                "orchestrationPath": str(orchestration_path),
                "orchestrationSha256": fixed_sha["orchestration"],
                "statePath": str(state_path),
                "stateSha256": fixed_sha["state"],
                "boundPlanPath": str(bound_path),
                "boundPlanSha256": fixed_sha["bound"],
                "discoveryPlanPath": str(discovery_path),
                "discoveryPlanSha256": fixed_sha["discovery"],
                "toolchainBundleSha256": fixed_sha["toolchain"],
            },
            "formalIndex": {
                "path": str(index_path),
                "inputSha256": "9" * 64,
                "inputByteLength": 123,
                "outputSha256": index_sha,
                "outputByteLength": len(index_payload),
                "inputCounts": {
                    "symbolCount": 129,
                    "frameCount": 439,
                    "timeframeCounts": index["timeframeCounts"],
                },
                "outputCounts": {
                    "symbolCount": 129,
                    "frameCount": 439,
                    "timeframeCounts": index["timeframeCounts"],
                },
            },
        }
        canonical_path.parent.mkdir(parents=True, exist_ok=True)
        canonical_path.write_text(
            json.dumps(canonical, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        canonical_sha = hashlib.sha256(canonical_path.read_bytes()).hexdigest()
        authorized = replace(
            authorized,
            canonical_report_path=canonical_path,
            canonical_report_sha256=canonical_sha,
            canonical_index_input_sha256="9" * 64,
            canonical_index_output_sha256=index_sha,
        )
        lineage_path = formal_bound_plan.derivation_lineage_path(root)
        return index_path, history_root, canonical_path, copied_code, authorized

    def _fake_derive_symbol(self, *, fail_after_symbols: int | None = None):
        calls = 0

        def fake(
            index: dict,
            index_path: Path,
            history_root: Path,
            symbol: str,
            timeframes: list[str],
            dry_run: bool,
            resume: bool,
            *,
            output_generation: str | None,
            defer_index_write: bool,
        ) -> list[dict]:
            nonlocal calls
            calls += 1
            if fail_after_symbols is not None and calls > fail_after_symbols:
                raise RuntimeError("injected derivation interruption")
            self.assertIsNotNone(output_generation)
            self.assertTrue(defer_index_write)
            self.assertFalse(dry_run)
            source = index["symbols"][symbol]["timeframes"]["1m"]
            source_path = derive.resolve_history_path(history_root, symbol, "1m", source)
            source_fingerprint = derive.pair_transaction.file_fingerprint(source_path)
            reports = []
            for timeframe in timeframes:
                payload = derive.json_bytes([candle(BASE, 20.0 + calls)])
                output_path = history_root / symbol / f"{timeframe}.{output_generation}.json"
                output_path.write_bytes(payload)
                digest = hashlib.sha256(payload).hexdigest()
                file_url = f"/data/history/{symbol}/{timeframe}.{output_generation}.json"
                index["symbols"][symbol]["timeframes"][timeframe] = {
                    "file": file_url,
                    "count": 1,
                    "start": derive.utc_iso(BASE),
                    "end": derive.utc_iso(BASE),
                    "outputByteLength": len(payload),
                    "outputSha256": digest,
                    "derivedFrom": {
                        "timeframe": "1m",
                        "inputByteLength": source_fingerprint["byteLength"],
                        "inputSha256": source_fingerprint["sha256"],
                    },
                }
                reports.append({
                    "symbol": symbol,
                    "timeframe": timeframe,
                    "status": "derived",
                    "file": file_url,
                    "byteLength": len(payload),
                    "sha256": digest,
                })
            return reports

        return fake

    def _publish(self, root: Path):
        index_path, history_root, canonical_path, copied_code, authorized = self._fixture(root)
        lineage_path = formal_bound_plan.derivation_lineage_path(root)
        with (
            mock.patch.object(derive, "__file__", str(copied_code)),
            mock.patch.object(
                derive.formal_bound_plan,
                "authorize_from_report",
                return_value=authorized,
            ),
            mock.patch.object(derive, "derive_symbol", side_effect=self._fake_derive_symbol()),
        ):
            result = derive.derive_dataset(
                index_path=index_path,
                history_root=history_root,
                canonical_authorization_path=canonical_path,
                lineage_path=lineage_path,
                invocation_argv=[str(copied_code), "--fixture-full-release"],
            )
        return result, index_path, history_root, canonical_path, copied_code, authorized, lineage_path

    def _authorize_derived(
        self,
        index_path: Path,
        canonical_path: Path,
        authorized: formal_bound_plan.AuthorizedBoundPlan,
        lineage_path: Path,
    ) -> formal_bound_plan.AuthorizedBoundPlan:
        current = json.loads(index_path.read_text(encoding="utf-8"))
        current_authority = replace(
            authorized,
            index=current,
            index_sha256=hashlib.sha256(index_path.read_bytes()).hexdigest(),
            canonical_report_path=None,
            canonical_report_sha256=None,
            canonical_index_input_sha256=None,
            canonical_index_output_sha256=None,
        )
        with mock.patch.object(
            formal_bound_plan,
            "authorize_bound_plan",
            return_value=current_authority,
        ):
            return formal_bound_plan.authorize_from_report(
                canonical_path,
                root=authorized.root,
                index_path=index_path,
                derivation_report_path=lineage_path,
                verify_derivation_files=True,
            )

    def test_129_439_to_129_774_receipt_replays_and_detects_every_byte_drift(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (
                result,
                index_path,
                history_root,
                canonical_path,
                _copied_code,
                authorized,
                lineage_path,
            ) = self._publish(root)
            self.assertTrue(result["lineage"]["published"])
            self.assertEqual(result["lineage"]["frameCount"], 645)
            replayed = self._authorize_derived(
                index_path, canonical_path, authorized, lineage_path
            )
            self.assertEqual(replayed.index["frameCount"], 774)
            self.assertEqual(
                replayed.index["timeframeCounts"],
                {name: 129 for name in ("1m", *self.TARGETS)},
            )

            published_index = index_path.read_bytes()
            tampered = json.loads(published_index.decode("utf-8"))
            tampered["unboundMetadata"] = True
            index_path.write_bytes(derive.json_bytes(tampered))
            with self.assertRaisesRegex(
                formal_bound_plan.BoundPlanAuthorizationError,
                "output index byte binding is stale",
            ):
                self._authorize_derived(index_path, canonical_path, authorized, lineage_path)
            index_path.write_bytes(published_index)

            index = json.loads(published_index.decode("utf-8"))
            first = index["symbols"]["S000"]["timeframes"]["5m"]
            output_path = root / "public" / str(first["file"]).lstrip("/")
            output_before = output_path.read_bytes()
            output_path.write_bytes(output_before + b" ")
            with self.assertRaisesRegex(
                formal_bound_plan.BoundPlanAuthorizationError,
                "byte metadata is stale|bytes drifted",
            ):
                self._authorize_derived(index_path, canonical_path, authorized, lineage_path)
            output_path.write_bytes(output_before)

            canonical_payload = json.loads(canonical_path.read_text(encoding="utf-8"))
            canonical_payload["unboundMutation"] = True
            canonical_path.write_text(
                json.dumps(canonical_payload, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(
                formal_bound_plan.BoundPlanAuthorizationError,
                "canonical report SHA-256 is stale",
            ):
                self._authorize_derived(index_path, canonical_path, authorized, lineage_path)

    def test_interruption_leaves_canonical_index_and_old_references_unchanged(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path, history_root, canonical_path, copied_code, authorized = self._fixture(root)
            lineage_path = formal_bound_plan.derivation_lineage_path(root)
            index_before = index_path.read_bytes()
            canonical_before = canonical_path.read_bytes()
            with (
                mock.patch.object(derive, "__file__", str(copied_code)),
                mock.patch.object(
                    derive.formal_bound_plan,
                    "authorize_from_report",
                    return_value=authorized,
                ),
                mock.patch.object(
                    derive,
                    "derive_symbol",
                    side_effect=self._fake_derive_symbol(fail_after_symbols=3),
                ),
            ):
                with self.assertRaisesRegex(RuntimeError, "injected derivation interruption"):
                    derive.derive_dataset(
                        index_path=index_path,
                        history_root=history_root,
                        canonical_authorization_path=canonical_path,
                        lineage_path=lineage_path,
                        invocation_argv=[str(copied_code), "--fixture-full-release"],
                    )
            self.assertEqual(index_path.read_bytes(), index_before)
            self.assertEqual(canonical_path.read_bytes(), canonical_before)
            self.assertFalse(lineage_path.exists())
            self.assertFalse(
                (lineage_path.parent / derive.LINEAGE_TRANSACTION_NAME).exists()
            )
            old = json.loads(index_before.decode("utf-8"))
            self.assertEqual(
                old["symbols"]["S000"]["timeframes"]["5m"]["file"],
                "/data/history/S000/5m.json",
            )
            orphans = list(history_root.glob("S*/5m.d*.json"))
            self.assertEqual(len(orphans), 3)

class DeriveTimeframesFromOneMinuteContinuationTests(unittest.TestCase):
    def test_dry_run_has_no_persistent_writes(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        native = [candle(BASE - 300, 2.0), candle(BASE, 999.0), candle(BASE + 300, 4.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            target_path = index_path.parent / "TEST" / "5m.json"
            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            first_index = index_path.read_bytes()
            first_target = target_path.read_bytes()
            planned = derive.derive_dataset(
                index_path,
                index_path.parent,
                {"TEST"},
                {"5m"},
                dry_run=True,
                resume=False,
            )
            self.assertEqual(planned["statusCounts"], {"planned": 1})
            self.assertEqual(index_path.read_bytes(), first_index)
            self.assertEqual(target_path.read_bytes(), first_target)
            self.assertEqual(list(target_path.parent.glob(".*.tmp")), [])

    def test_source_segment_metadata_change_invalidates_resume(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        native = [candle(BASE - 300, 2.0), candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})

            index = json.loads(index_path.read_text(encoding="utf-8"))
            source_frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            source_frame["sourceSegments"] = [
                {
                    "source": "venue-a",
                    "marketSymbol": "TEST-A",
                    "start": derive.utc_iso(BASE),
                    "end": derive.utc_iso(BASE + 120),
                },
                {
                    "source": "venue-b",
                    "marketSymbol": "TEST-B",
                    "start": derive.utc_iso(BASE + 120),
                    "end": None,
                },
            ]
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")

            rebuilt = derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            self.assertEqual(rebuilt["statusCounts"], {"derived": 1})
            rows = json.loads((index_path.parent / "TEST" / "5m.json").read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in rows], [BASE - 300])

    def test_terminal_promotion_change_invalidates_resume_fingerprint(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        native = [candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            index = json.loads(index_path.read_text(encoding="utf-8"))
            source_frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            source_frame["terminalPromotion"] = {"status": "retained", "checkedAt": "one"}
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")

            derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            resumed = derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            self.assertEqual(resumed["statusCounts"], {"resumed": 1})

            changed = json.loads(index_path.read_text(encoding="utf-8"))
            changed["symbols"]["TEST"]["timeframes"]["1m"]["terminalPromotion"]["checkedAt"] = "two"
            index_path.write_text(json.dumps(changed, separators=(",", ":")), encoding="utf-8")
            rebuilt = derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            self.assertEqual(rebuilt["statusCounts"], {"derived": 1})
            frame = json.loads(index_path.read_text(encoding="utf-8"))["symbols"]["TEST"]["timeframes"]["5m"]
            self.assertEqual(frame["derivedFrom"]["sourceTerminalPromotion"]["checkedAt"], "two")

    def test_invalid_source_ohlcv_aborts_before_any_persistent_write(self) -> None:
        source = [candle(BASE + index * 60, 10.0 + index) for index in range(5)]
        source[2]["high"] = 1.0
        native = [candle(BASE - 300, 2.0), candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            target_path = index_path.parent / "TEST" / "5m.json"
            first_index = index_path.read_bytes()
            first_target = target_path.read_bytes()
            with self.assertRaisesRegex(ValueError, "high is below"):
                derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            self.assertEqual(index_path.read_bytes(), first_index)
            self.assertEqual(target_path.read_bytes(), first_target)

    def test_stale_coverage_audit_aborts_before_target_write(self) -> None:
        source = [candle(BASE, 10.0), candle(BASE + 120, 12.0)]
        native = [candle(BASE - 300, 2.0), candle(BASE, 999.0)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path = write_fixture(root, source, native)
            index = json.loads(index_path.read_text(encoding="utf-8"))
            index["symbols"]["TEST"]["timeframes"]["1m"]["coverageAudit"] = {
                "remainingGaps": 0,
                "missingCandles": 0,
            }
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")
            target_path = index_path.parent / "TEST" / "5m.json"
            first_target = target_path.read_bytes()
            with self.assertRaisesRegex(ValueError, "coverageAudit remainingGaps"):
                derive.derive_dataset(index_path, index_path.parent, {"TEST"}, {"5m"})
            self.assertEqual(target_path.read_bytes(), first_target)


if __name__ == "__main__":
    unittest.main()
