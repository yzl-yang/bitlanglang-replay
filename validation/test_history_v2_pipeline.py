from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import tracemalloc
import unittest
from pathlib import Path
from unittest import mock


VALIDATION_DIR = Path(__file__).resolve().parent
if str(VALIDATION_DIR) not in sys.path:
    sys.path.insert(0, str(VALIDATION_DIR))

import build_history_v2 as history_v2  # noqa: E402
from build_history_v2 import (  # noqa: E402
    CHUNK_SIZE,
    OVERVIEW_MAX_POINTS,
    aggregate_overview,
    aggregate_overview_stream,
    build_dataset,
    json_bytes,
    scan_candle_file,
    source_frame_semantics_sha256,
)
from validate_history_v2 import validate_dataset  # noqa: E402


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def candle(time: int, value: int) -> dict[str, int | float]:
    price = value + 10
    return {
        "time": time,
        "open": price + 0.25,
        "high": price + 2.0,
        "low": price - 1.0,
        "close": price + 0.75,
        "volume": value % 11 + 0.5,
    }


class OverviewAggregationTest(unittest.TestCase):
    def test_ohlcv_aggregation_never_crosses_a_real_gap(self) -> None:
        rows = [
            candle(0, 10),
            candle(60, 11),
            candle(120, 12),
            candle(600, 20),
            candle(660, 21),
            candle(720, 22),
        ]
        overview, segment_count = aggregate_overview(rows, interval_seconds=60, max_points=4)

        self.assertEqual(segment_count, 2)
        self.assertEqual(len(overview), 4)
        self.assertEqual([(row["fromTime"], row["toTime"]) for row in overview], [(0, 0), (60, 120), (600, 600), (660, 720)])
        second = overview[1]
        self.assertEqual(second["open"], rows[1]["open"])
        self.assertEqual(second["high"], max(rows[1]["high"], rows[2]["high"]))
        self.assertEqual(second["low"], min(rows[1]["low"], rows[2]["low"]))
        self.assertEqual(second["close"], rows[2]["close"])
        self.assertEqual(second["volume"], rows[1]["volume"] + rows[2]["volume"])
        self.assertEqual(second["inputCount"], 2)
        self.assertTrue(all(not (row["fromTime"] < 600 <= row["toTime"]) for row in overview))

    def test_too_many_real_segments_soft_exceeds_without_hiding_gaps(self) -> None:
        rows = [candle(index * 120, index) for index in range(4)]
        overview, segment_count = aggregate_overview(rows, interval_seconds=60, max_points=3)
        self.assertEqual(segment_count, 4)
        self.assertEqual(len(overview), 4)
        self.assertTrue(all(row["inputCount"] == 1 for row in overview))

    def test_streaming_aggregation_is_byte_identical_to_legacy_semantics(self) -> None:
        rows = [
            candle(index * 60 + (540 if index >= 17 else 0) + (1_200 if index >= 43 else 0), index + 1)
            for index in range(79)
        ]
        expected, expected_segments = aggregate_overview(rows, interval_seconds=60, max_points=19)
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "candles.json"
            source.write_bytes(json_bytes(rows))
            scan = scan_candle_file(source, "semantic-fixture", 60)
            self.assertIsNotNone(scan.segment_lengths)
            actual, actual_segments = aggregate_overview_stream(
                source,
                60,
                scan.segment_lengths or (),
                max_points=19,
            )
        self.assertEqual(actual_segments, expected_segments)
        self.assertEqual(json_bytes(actual), json_bytes(expected))


class HistoryV2PipelineTest(unittest.TestCase):
    def test_converter_and_validator_follow_versioned_index_file_not_stale_legacy_name(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime/data/history-v2"
            symbol_root = source_root / "TEST"
            symbol_root.mkdir(parents=True)
            generation = "d111111111111-222222222222-333333333333"
            versioned_name = f"5m.{generation}.json"
            legacy_rows = [candle(0, 1)]
            versioned_rows = [candle(0, 10), candle(300, 11)]
            (symbol_root / "5m.json").write_bytes(json_bytes(legacy_rows))
            versioned_path = symbol_root / versioned_name
            versioned_path.write_bytes(json_bytes(versioned_rows))
            source_index = {
                "version": "history-v1",
                "timeframes": ["5m"],
                "symbols": {
                    "TEST": {
                        "timeframes": {
                            "5m": {
                                "file": f"/data/history/TEST/{versioned_name}",
                                "count": len(versioned_rows),
                            }
                        }
                    }
                },
            }
            (source_root / "index.json").write_bytes(json_bytes(source_index))

            built = build_dataset(source_root, output_root, public_prefix="/data/history-v2")
            self.assertEqual(built["convertedFrames"], 1)
            manifest = json.loads(
                (output_root / "TEST/5m/frame.json").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["input"]["relativeFile"], f"TEST/{versioned_name}")
            self.assertEqual(manifest["input"]["sha256"], digest(versioned_path))
            verified = validate_dataset(output_root, source_root)
            self.assertEqual(verified["status"], "ok", verified["errors"])
            self.assertEqual(verified["candles"], len(versioned_rows))

    def test_semantic_fingerprint_covers_frame_symbol_and_dataset_provenance(self) -> None:
        source_index = {
            "version": "history-v1",
            "sourceSegmentationVersion": 5,
            "generatedAt": "2026-08-12T00:00:00Z",
            "timeframes": ["1m"],
            "symbols": {
                "META": {
                    "source": "okx",
                    "marketSymbol": "META-USDT-SWAP",
                    "priceFactor": 1,
                    "status": "available",
                    "assetIdentityEra": "META-v1",
                    "timeframes": {
                        "1m": {
                            "file": "/data/history/META/1m.json",
                            "count": 2,
                            "requestedStart": "2022-01-01T00:00:00Z",
                            "requestedEnd": "2026-08-12T00:00:00Z",
                            "sourceSegments": [{"source": "okx", "start": "2022-01-01T00:00:00Z"}],
                            "terminalBoundary": None,
                            "terminalCandidate": None,
                            "coverageAudit": {"status": "complete", "remainingGaps": 0},
                        }
                    },
                }
            },
        }
        baseline = source_frame_semantics_sha256(source_index, "META", "1m")
        # Volatile generation time is deliberately not semantic.
        source_index["generatedAt"] = "2026-08-13T00:00:00Z"
        self.assertEqual(source_frame_semantics_sha256(source_index, "META", "1m"), baseline)

        mutations = [
            ("frame", "requestedEnd", "2026-08-13T00:00:00Z"),
            ("frame", "sourceSegments", [{"source": "bybit", "start": "2022-01-01T00:00:00Z"}]),
            ("frame", "terminalBoundary", {"last": "2024-01-01T00:00:00Z"}),
            ("frame", "terminalCandidate", {"source": "okx", "status": "stopped"}),
            ("frame", "coverageAudit", {"status": "complete", "remainingGaps": 1}),
            ("symbol", "priceFactor", 0.001),
            ("symbol", "status", "unavailable"),
            ("symbol", "assetIdentityEra", "META-v2"),
            ("dataset", "sourceSegmentationVersion", 6),
            ("dataset", "derivationVersion", 5),
        ]
        for scope, key, value in mutations:
            changed = json.loads(json.dumps(source_index))
            if scope == "frame":
                changed["symbols"]["META"]["timeframes"]["1m"][key] = value
            elif scope == "symbol":
                changed["symbols"]["META"][key] = value
            else:
                changed[key] = value
            self.assertNotEqual(
                source_frame_semantics_sha256(changed, "META", "1m"),
                baseline,
                f"{scope}.{key} must invalidate v2 resume",
            )

    def test_metadata_only_change_invalidates_resume_and_generation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime" / "data" / "history-v2"
            symbol_root = source_root / "META"
            symbol_root.mkdir(parents=True)
            rows = [candle(index * 60, index) for index in range(4)]
            (symbol_root / "1m.json").write_bytes(json_bytes(rows))
            source_index = {
                "version": "history-v1",
                "sourceSegmentationVersion": 5,
                "timeframes": ["1m"],
                "symbols": {
                    "META": {
                        "source": "okx",
                        "marketSymbol": "META-USDT-SWAP",
                        "priceFactor": 1,
                        "status": "available",
                        "timeframes": {
                            "1m": {
                                "file": "/data/history/META/1m.json",
                                "count": len(rows),
                                "source": "okx",
                                "marketSymbol": "META-USDT-SWAP",
                                "requestedEnd": "2026-08-12T00:00:00Z",
                                "sourceSegments": [
                                    {"source": "okx", "start": "1970-01-01T00:00:00Z"}
                                ],
                            }
                        },
                    }
                },
            }
            source_index_path = source_root / "index.json"
            source_index_path.write_text(json.dumps(source_index), encoding="utf-8")
            first = build_dataset(source_root, output_root, public_prefix="/data/history-v2")
            self.assertEqual(first["convertedFrames"], 1)
            first_index = json.loads((output_root / "index.json").read_text(encoding="utf-8"))
            first_frame = first_index["symbols"]["META"]["timeframes"]["1m"]
            first_generation = first_frame["chunks"][0]["relativeFile"].split("/chunks/")[0]

            source_index["generatedAt"] = "2026-08-13T00:00:00Z"
            source_index_path.write_text(json.dumps(source_index), encoding="utf-8")
            stale_index_report = validate_dataset(output_root, source_root)
            self.assertEqual(stale_index_report["status"], "failed")
            self.assertTrue(
                any("sourceIndexFingerprint" in error for error in stale_index_report["errors"])
            )
            refreshed_index = build_dataset(
                source_root,
                output_root,
                resume=True,
                public_prefix="/data/history-v2",
            )
            self.assertEqual(refreshed_index["resumedFrames"], 1)
            self.assertEqual(validate_dataset(output_root, source_root)["status"], "ok")

            source_index["symbols"]["META"]["priceFactor"] = 0.001
            source_index["symbols"]["META"]["timeframes"]["1m"]["requestedEnd"] = (
                "2026-08-13T00:00:00Z"
            )
            source_index_path.write_text(json.dumps(source_index), encoding="utf-8")
            rebuilt = build_dataset(
                source_root,
                output_root,
                resume=True,
                public_prefix="/data/history-v2",
            )
            self.assertEqual(rebuilt["convertedFrames"], 1)
            self.assertEqual(rebuilt["resumedFrames"], 0)
            second_index = json.loads((output_root / "index.json").read_text(encoding="utf-8"))
            second_frame = second_index["symbols"]["META"]["timeframes"]["1m"]
            second_generation = second_frame["chunks"][0]["relativeFile"].split("/chunks/")[0]
            self.assertNotEqual(first_generation, second_generation)
            self.assertEqual(second_index["symbols"]["META"]["priceFactor"], 0.001)
            self.assertEqual(validate_dataset(output_root, source_root)["status"], "ok")

    def test_new_fingerprint_uses_new_generation_and_leaves_old_chunks_recoverable(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime" / "data" / "history-v2"
            symbol_root = source_root / "GEN"
            symbol_root.mkdir(parents=True)
            source_file = symbol_root / "1m.json"
            rows = [candle(index * 60, index) for index in range(4)]
            source_file.write_bytes(json_bytes(rows))
            source_index = {
                "version": "history-v1",
                "timeframes": ["1m"],
                "symbols": {
                    "GEN": {
                        "source": "fixture",
                        "marketSymbol": "GENUSDT",
                        "timeframes": {
                            "1m": {
                                "file": "/data/history/GEN/1m.json",
                                "count": len(rows),
                                "source": "fixture",
                                "marketSymbol": "GENUSDT",
                            }
                        },
                    }
                },
            }
            (source_root / "index.json").write_text(json.dumps(source_index), encoding="utf-8")
            build_dataset(source_root, output_root, public_prefix="/data/history-v2")
            first_frame = json.loads((output_root / "index.json").read_text(encoding="utf-8"))["symbols"][
                "GEN"
            ]["timeframes"]["1m"]
            first_files = {chunk["relativeFile"] for chunk in first_frame["chunks"]}

            rows[1] = {**rows[1], "close": rows[1]["close"] + 0.125}
            source_file.write_bytes(json_bytes(rows))
            build_dataset(source_root, output_root, resume=True, public_prefix="/data/history-v2")
            second_frame = json.loads((output_root / "index.json").read_text(encoding="utf-8"))["symbols"][
                "GEN"
            ]["timeframes"]["1m"]
            second_files = {chunk["relativeFile"] for chunk in second_frame["chunks"]}

            self.assertTrue(first_files.isdisjoint(second_files))
            self.assertTrue(all((output_root / path).is_file() for path in first_files))
            self.assertTrue(all((output_root / path).is_file() for path in second_files))
            self.assertEqual(validate_dataset(output_root, source_root)["status"], "ok")

    def test_validator_rejects_a_self_consistent_but_incomplete_index(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime" / "data" / "history-v2"
            symbol_root = source_root / "FULL"
            symbol_root.mkdir(parents=True)
            (symbol_root / "1m.json").write_bytes(json_bytes([candle(0, 1), candle(60, 2)]))
            (symbol_root / "5m.json").write_bytes(json_bytes([candle(0, 1), candle(300, 2)]))
            source_index = {
                "version": "history-v1",
                "timeframes": ["1m", "5m"],
                "symbols": {
                    "FULL": {
                        "source": "fixture",
                        "marketSymbol": "FULLUSDT",
                        "timeframes": {
                            timeframe: {
                                "file": f"/data/history/FULL/{timeframe}.json",
                                "count": 2,
                                "source": "fixture",
                                "marketSymbol": "FULLUSDT",
                            }
                            for timeframe in ("1m", "5m")
                        },
                    }
                },
            }
            (source_root / "index.json").write_text(json.dumps(source_index), encoding="utf-8")
            build_dataset(source_root, output_root, public_prefix="/data/history-v2")
            index_path = output_root / "index.json"
            index = json.loads(index_path.read_text(encoding="utf-8"))
            del index["symbols"]["FULL"]["timeframes"]["5m"]
            index["frameCount"] = 1
            index["timeframes"] = ["1m"]
            index["partial"] = False
            index_path.write_text(json.dumps(index), encoding="utf-8")

            report = validate_dataset(output_root, source_root)
            self.assertEqual(report["status"], "failed")
            self.assertTrue(any("missing eligible v1 frames" in error for error in report["errors"]))

    def test_changed_source_never_publishes_frame_or_index(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime" / "data" / "history-v2"
            symbol_root = source_root / "RACE"
            symbol_root.mkdir(parents=True)
            source_file = symbol_root / "1m.json"
            source_file.write_bytes(json_bytes([candle(index * 60, index) for index in range(20)]))
            source_index = {
                "version": "history-v1",
                "timeframes": ["1m"],
                "symbols": {
                    "RACE": {
                        "source": "fixture",
                        "marketSymbol": "RACEUSDT",
                        "timeframes": {
                            "1m": {
                                "file": "/data/history/RACE/1m.json",
                                "count": 20,
                                "source": "fixture",
                                "marketSymbol": "RACEUSDT",
                            }
                        },
                    }
                },
            }
            (source_root / "index.json").write_text(json.dumps(source_index), encoding="utf-8")
            original = history_v2.aggregate_overview_stream

            def mutate_after_second_pass(*args: object, **kwargs: object):
                result = original(*args, **kwargs)
                source_file.write_bytes(source_file.read_bytes() + b" ")
                return result

            with mock.patch.object(history_v2, "aggregate_overview_stream", mutate_after_second_pass):
                with self.assertRaisesRegex(RuntimeError, "source fingerprint changed"):
                    build_dataset(source_root, output_root, public_prefix="/data/history-v2")
            self.assertFalse((output_root / "index.json").exists())
            self.assertFalse((output_root / "RACE" / "1m" / "frame.json").exists())

    def test_failed_rebuild_does_not_change_any_artifact_referenced_by_old_index(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime" / "data" / "history-v2"
            symbol_root = source_root / "SAFE"
            symbol_root.mkdir(parents=True)
            source_file = symbol_root / "1m.json"
            rows = [candle(index * 60, index) for index in range(30)]
            source_file.write_bytes(json_bytes(rows))
            source_index = {
                "version": "history-v1",
                "timeframes": ["1m"],
                "symbols": {
                    "SAFE": {
                        "source": "fixture",
                        "marketSymbol": "SAFEUSDT",
                        "timeframes": {
                            "1m": {
                                "file": "/data/history/SAFE/1m.json",
                                "count": len(rows),
                                "source": "fixture",
                                "marketSymbol": "SAFEUSDT",
                            }
                        },
                    }
                },
            }
            (source_root / "index.json").write_text(json.dumps(source_index), encoding="utf-8")
            build_dataset(source_root, output_root, public_prefix="/data/history-v2")
            old_index_bytes = (output_root / "index.json").read_bytes()
            old_frame = json.loads(old_index_bytes)["symbols"]["SAFE"]["timeframes"]["1m"]
            old_artifacts = [*old_frame["chunks"], old_frame["overview"]]
            old_bytes = {
                item["relativeFile"]: (output_root / item["relativeFile"]).read_bytes()
                for item in old_artifacts
            }

            rows[5] = {**rows[5], "close": rows[5]["close"] + 0.125}
            source_file.write_bytes(json_bytes(rows))
            original = history_v2.aggregate_overview_stream

            def mutate_after_second_pass(*args: object, **kwargs: object):
                result = original(*args, **kwargs)
                source_file.write_bytes(source_file.read_bytes() + b" ")
                return result

            with mock.patch.object(history_v2, "aggregate_overview_stream", mutate_after_second_pass):
                with self.assertRaisesRegex(RuntimeError, "source fingerprint changed"):
                    build_dataset(
                        source_root,
                        output_root,
                        resume=True,
                        public_prefix="/data/history-v2",
                    )

            self.assertEqual((output_root / "index.json").read_bytes(), old_index_bytes)
            for relative_file, expected in old_bytes.items():
                self.assertEqual((output_root / relative_file).read_bytes(), expected)

    def test_soft_limit_metadata_keeps_one_bar_per_real_segment(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime" / "data" / "history-v2"
            symbol_root = source_root / "GAPPY"
            symbol_root.mkdir(parents=True)
            rows = [candle(index * 120, index % 97) for index in range(OVERVIEW_MAX_POINTS + 1)]
            (symbol_root / "1m.json").write_bytes(json_bytes(rows))
            source_index = {
                "version": "history-v1",
                "timeframes": ["1m"],
                "symbols": {
                    "GAPPY": {
                        "source": "fixture",
                        "marketSymbol": "GAPPYUSDT",
                        "timeframes": {
                            "1m": {
                                "file": "/data/history/GAPPY/1m.json",
                                "count": len(rows),
                                "source": "fixture",
                                "marketSymbol": "GAPPYUSDT",
                            }
                        },
                    }
                },
            }
            (source_root / "index.json").write_text(json.dumps(source_index), encoding="utf-8")
            build_dataset(source_root, output_root, public_prefix="/data/history-v2")
            frame = json.loads((output_root / "index.json").read_text(encoding="utf-8"))["symbols"][
                "GAPPY"
            ]["timeframes"]["1m"]
            overview = frame["overview"]
            self.assertTrue(overview["maxPointsSoftExceeded"])
            self.assertEqual(overview["segmentCount"], OVERVIEW_MAX_POINTS + 1)
            self.assertEqual(overview["count"], OVERVIEW_MAX_POINTS + 1)
            self.assertEqual(overview["maxInputBars"], 1)
            self.assertTrue(overview["exact"])
            self.assertEqual(validate_dataset(output_root, source_root)["status"], "ok")

    def test_chunk_hash_overview_validation_and_resume_repair(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime" / "data" / "history-v2"
            symbol_root = source_root / "TEST"
            symbol_root.mkdir(parents=True)

            rows = []
            for index in range(CHUNK_SIZE + 3):
                # A ten-minute discontinuity proves the 5,000-point overview
                # keeps both continuity runs separate.
                timestamp = index * 60 + (600 if index >= 12_500 else 0)
                rows.append(candle(timestamp, index + 1))
            source_file = symbol_root / "1m.json"
            source_file.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
            source_digest = digest(source_file)
            source_index = {
                "version": "history-v1",
                "timeframes": ["1m"],
                "symbols": {
                    "TEST": {
                        "source": "fixture",
                        "marketSymbol": "TESTUSDT",
                        "requestedStart": "1970-01-01T00:00:00+00:00",
                        "requestedEnd": "1970-01-31T00:00:00+00:00",
                        "listingTime": "1970-01-01T00:00:00+00:00",
                        "timeframes": {
                            "1m": {
                                "file": "/data/history/TEST/1m.json",
                                "count": len(rows),
                                "source": "fixture",
                                "marketSymbol": "TESTUSDT",
                            }
                        },
                        "errors": [],
                    }
                },
            }
            (source_root / "index.json").write_text(json.dumps(source_index), encoding="utf-8")

            first = build_dataset(
                input_root=source_root,
                output_root=output_root,
                workers=2,
                public_prefix="/data/history-v2",
            )
            self.assertEqual(first["convertedFrames"], 1)
            self.assertEqual(first["resumedFrames"], 0)
            self.assertEqual(source_digest, digest(source_file), "v1 source must remain byte-for-byte unchanged")

            index = json.loads((output_root / "index.json").read_text(encoding="utf-8"))
            frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            self.assertEqual(frame["storageVersion"], 2)
            self.assertEqual(frame["intervalSeconds"], 60)
            self.assertEqual(frame["chunkSize"], CHUNK_SIZE)
            self.assertIsNone(frame["file"])
            self.assertEqual(frame["legacyFile"], "/data/history/TEST/1m.json")
            self.assertEqual(frame["count"], CHUNK_SIZE + 3)
            self.assertEqual([chunk["count"] for chunk in frame["chunks"]], [CHUNK_SIZE, 3])
            self.assertEqual([chunk["index"] for chunk in frame["chunks"]], [0, 1])
            self.assertLessEqual(frame["overview"]["count"], 5_000)
            self.assertEqual(frame["overview"]["segmentCount"], 2)
            self.assertEqual(frame["overview"]["sourceTimeframe"], "1m")
            self.assertEqual(frame["overview"]["aggregation"], "contiguous-ohlcv-v1")
            self.assertTrue(all(chunk["file"].startswith("/data/history-v2/") for chunk in frame["chunks"]))

            verified = validate_dataset(output_root=output_root, source_root=source_root)
            self.assertEqual(verified["status"], "ok", verified["errors"])
            self.assertEqual(verified["candles"], len(rows))
            self.assertEqual(verified["chunks"], 2)

            resumed = build_dataset(
                input_root=source_root,
                output_root=output_root,
                workers=1,
                resume=True,
                public_prefix="/data/history-v2",
            )
            self.assertEqual(resumed["convertedFrames"], 0)
            self.assertEqual(resumed["resumedFrames"], 1)

            manifest_path = output_root / "TEST" / "1m" / "frame.json"
            legacy_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            legacy_manifest["frame"].pop("storageVersion")
            manifest_path.write_text(json.dumps(legacy_manifest), encoding="utf-8")
            rebuilt_contract = build_dataset(
                input_root=source_root,
                output_root=output_root,
                workers=1,
                resume=True,
                public_prefix="/data/history-v2",
            )
            self.assertEqual(rebuilt_contract["convertedFrames"], 1)
            self.assertEqual(rebuilt_contract["resumedFrames"], 0)

            first_chunk = output_root / frame["chunks"][0]["relativeFile"]
            first_chunk.write_bytes(first_chunk.read_bytes() + b"\n")
            tampered = validate_dataset(output_root=output_root, source_root=source_root)
            self.assertEqual(tampered["status"], "failed")
            self.assertTrue(any("sha256 mismatch" in error for error in tampered["errors"]))

            repaired = build_dataset(
                input_root=source_root,
                output_root=output_root,
                workers=1,
                resume=True,
                public_prefix="/data/history-v2",
            )
            self.assertEqual(repaired["convertedFrames"], 1)
            self.assertEqual(repaired["resumedFrames"], 0)
            self.assertEqual(validate_dataset(output_root, source_root)["status"], "ok")
            self.assertEqual(source_digest, digest(source_file), "repair must not mutate v1 source")

    def test_large_conversion_has_a_bounded_peak_memory_footprint(self) -> None:
        row_count = 250_000
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_root = root / "history"
            output_root = root / "runtime" / "data" / "history-v2"
            symbol_root = source_root / "LARGE"
            symbol_root.mkdir(parents=True)
            source_file = symbol_root / "1m.json"
            with source_file.open("w", encoding="utf-8", newline="") as handle:
                handle.write("[")
                for index in range(row_count):
                    if index:
                        handle.write(",")
                    handle.write(json.dumps(candle(index * 60, index % 97), separators=(",", ":")))
                handle.write("]")
            source_index = {
                "version": "history-v1",
                "timeframes": ["1m"],
                "symbols": {
                    "LARGE": {
                        "source": "fixture",
                        "marketSymbol": "LARGEUSDT",
                        "timeframes": {
                            "1m": {
                                "file": "/data/history/LARGE/1m.json",
                                "count": row_count,
                                "source": "fixture",
                                "marketSymbol": "LARGEUSDT",
                            }
                        },
                    }
                },
            }
            (source_root / "index.json").write_text(json.dumps(source_index), encoding="utf-8")

            tracemalloc.start()
            try:
                report = build_dataset(
                    input_root=source_root,
                    output_root=output_root,
                    workers=1,
                    public_prefix="/data/history-v2",
                )
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()

            self.assertEqual(report["convertedFrames"], 1)
            frame = json.loads((output_root / "index.json").read_text(encoding="utf-8"))["symbols"][
                "LARGE"
            ]["timeframes"]["1m"]
            self.assertEqual(frame["count"], row_count)
            self.assertEqual(len(frame["chunks"]), 10)
            self.assertLess(
                peak,
                24 * 1024 * 1024,
                f"streaming conversion peaked at {peak / 1024 / 1024:.1f} MiB",
            )

            tracemalloc.start()
            try:
                validation_report = validate_dataset(output_root, source_root)
                _, validation_peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.assertEqual(validation_report["status"], "ok", validation_report["errors"])
            self.assertLess(
                validation_peak,
                32 * 1024 * 1024,
                f"streaming validation peaked at {validation_peak / 1024 / 1024:.1f} MiB",
            )


if __name__ == "__main__":
    unittest.main()
