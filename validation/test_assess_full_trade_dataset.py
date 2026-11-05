from __future__ import annotations

import copy
import hashlib
import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock


sys.path.insert(0, str(Path(__file__).resolve().parent))
import assess_full_trade_dataset as assessor
import build_full_history_classification as classification_builder
import full_history_contract as contract


ZERO = 1_704_067_200


def iso(value: int) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


class FullTradeAssessmentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.public = self.root / "public"
        self.trades_path = self.root / "src/data/trades-all.json"
        self.index_path = self.public / "data/history/index.json"
        self.plan_path = self.root / "validation/reports/full_history_bootstrap_plan.json"
        self.output_path = self.root / "staging/trades-all.assessed.json"
        self.manifest_path = self.root / "staging/trades-all.assessed.manifest.json"
        self._write_fixture()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    @staticmethod
    def trade(
        row_id: int = 1,
        *,
        base: str = "AAA",
        entry: str | None = "2024-01-01 08:00:01",
        exit: str | None = "2024-01-01 08:00:59",
        entry_price: float = 1,
        exit_price: float = 1,
        duration: float | None = 1,
        curated_id: int | None = None,
        market: str = "unavailable",
    ) -> dict:
        relationship = {
            "trade_id": row_id,
            "canonical_key": f"full:{row_id}",
            "relationship": "ordinary_neighbor",
            "chain_number": None,
            "chain_position": None,
            "entry_label": "多",
            "exit_label": "平",
            "paired_trade_id": row_id,
            "click_target_id": row_id,
            "market_status": market,
            "candle_relationship": "available" if market == "available" else None,
        }
        return {
            "canonicalKey": f"full:{row_id}",
            "id": row_id,
            "sourceRowId": row_id,
            "sourceSheetRow": row_id + 2,
            "chronologicalIndex": row_id - 1,
            "curated5PctId": curated_id,
            "symbol": f"{base}-USDT-SWAP",
            "baseSymbol": base,
            "side": "多",
            "leverage": 10,
            "entryPrice": entry_price,
            "exitPrice": exit_price,
            "leveragedReturn": 0.1,
            "pnlUsdt": 100,
            "feeUsd": -1,
            "turnoverUsd": 1000,
            "maxPositionQuantity": 100,
            "maxPositionValueUsd": 1000,
            "maxMarginUsd": 100,
            "entryTime": entry,
            "exitTime": exit,
            "rawEntryTime": entry,
            "rawExitTime": exit,
            "durationMinutes": duration,
            "actualMove": 0.01,
            "qualityFlags": ["negative_duration"] if duration is not None and duration < 0 else [],
            "duplicateCompositeSourceRowIds": [],
            "note": None,
            "referenceMonth": "2024/1",
            "marketStatus": market,
            "marketSource": None,
            "marketSymbol": None,
            "dataScopeStatus": "not_assessed",
            "marketStatusReason": "full_dataset_history_not_assessed",
            "screenTag": "波动大于5%" if curated_id is not None else "全部交割单",
            "relationship": relationship,
            "curatedRelationship": copy.deepcopy(relationship) if curated_id is not None else None,
        }

    def bundle(self, trades: list[dict]) -> dict:
        curated = sum(trade.get("curated5PctId") is not None for trade in trades)
        return {
            "version": contract.TRADES_VERSION,
            "tradeCount": len(trades),
            "curated5PctCount": curated,
            "source": {"workbook": "fixture.xlsx"},
            "datasetManifest": {
                "schemaVersion": contract.TRADES_VERSION,
                "tradeCount": len(trades),
                "curated5PctCount": curated,
                "canonicalKeyRule": "full:<sourceRowId>",
            },
            "trades": trades,
        }

    def _write_frames(self, bases: list[str], *, omit: tuple[str, str, int] | None = None) -> dict:
        symbols = {}
        for base in bases:
            frames = {}
            for timeframe in contract.TIMEFRAMES:
                interval = assessor.candle_validator.INTERVAL_MS[timeframe] // 1000
                bucket = ZERO - ZERO % interval
                rows = [{"time": bucket, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0}]
                if omit == (base, timeframe, bucket):
                    rows = []
                path = self.public / "data/history" / base / f"{timeframe}.json"
                write_json(path, rows)
                frame = {
                    "file": f"/data/history/{base}/{timeframe}.json",
                    "count": len(rows),
                    "start": iso(bucket) if rows else None,
                    "end": iso(bucket) if rows else None,
                    "requestedStart": iso(bucket),
                    "requestedEnd": iso(bucket),
                    "source": "fixture",
                    "marketSymbol": f"{base}USDT",
                    "priceFactor": 1,
                    "sourceSegments": [{
                        "source": "fixture",
                        "marketSymbol": f"{base}USDT",
                        "priceFactor": 1,
                        "start": iso(bucket),
                        "end": iso(bucket + interval),
                    }],
                    "coverageAudit": {
                        "status": "complete",
                        "remainingGaps": 0,
                        "missingCandles": 0,
                        "leading": None,
                        "trailing": None,
                    },
                }
                frames[timeframe] = frame
            symbols[base] = {"timeframes": frames}
        return symbols

    def _write_fixture(self, trades: list[dict] | None = None) -> None:
        trades = trades or [self.trade(curated_id=1, market="unavailable")]
        payload = self.bundle(trades)
        write_json(self.trades_path, payload)
        bases = sorted({trade["baseSymbol"] for trade in trades})
        symbols = self._write_frames(bases)
        actions = []
        for base in bases:
            one_minute = symbols[base]["timeframes"]["1m"]
            one_path = self.public / one_minute["file"].lstrip("/")
            actions.append({
                "baseSymbol": base,
                "kind": "create_1m",
                "status": "ready",
                "stagedHistorySha256": contract.sha256_file(one_path),
                "sourceSegments": copy.deepcopy(one_minute["sourceSegments"]),
                "frameTemplate": {
                    field: copy.deepcopy(one_minute[field])
                    for field in ("file", "requestedStart", "requestedEnd", "sourceSegments")
                },
            })
        plan = {
            "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": contract.sha256_file(self.trades_path)},
            "scope": {
                "allWorkbookBases": len(bases),
                "targetBases": bases,
                "targetBaseCount": len(bases),
            },
            "actions": actions,
        }
        write_json(self.plan_path, plan)
        plan_sha = contract.sha256_file(self.plan_path)
        for action in actions:
            frame = symbols[action["baseSymbol"]]["timeframes"]["1m"]
            path = self.public / frame["file"].lstrip("/")
            frame["bootstrapApply"] = {
                "planSha256": plan_sha,
                "stagedHistorySha256": contract.sha256_file(path),
                "stagedHistoryByteLength": path.stat().st_size,
            }
        write_json(self.index_path, {
            "version": "history-v1",
            "timeframes": list(contract.TIMEFRAMES),
            "symbolCount": len(symbols),
            "frameCount": len(symbols) * len(contract.TIMEFRAMES),
            "symbols": symbols,
        })

    def assess(self, **kwargs: object) -> dict:
        return assessor.assess_from_paths(
            trades_path=self.trades_path,
            index_path=self.index_path,
            plan_path=self.plan_path,
            public_root=self.public,
            evidence_root=self.root,
            expected_trade_count=len(assessor.read_json(self.trades_path)["trades"]),
            **kwargs,
        )

    def test_pass_updates_only_assessment_fields_and_classification_consumes_candidate(self) -> None:
        source = assessor.read_json(self.trades_path)
        result = self.assess()
        self.assertEqual(result["status"], "passed", result["errors"])
        candidate = result["candidate"]
        self.assertEqual(candidate["trades"][0]["marketStatus"], "available")
        self.assertEqual(candidate["trades"][0]["dataScopeStatus"], "full_history_validated")
        self.assertEqual(result["curatedRegression"]["before"], {"unavailable": 1})
        self.assertEqual(result["curatedRegression"]["after"], {"available": 1})
        self.assertEqual(result["curatedRegression"]["membershipCount"], 1)
        self.assertEqual(
            assessor._non_assessment_fingerprint(source["trades"][0]),
            assessor._non_assessment_fingerprint(candidate["trades"][0]),
        )
        self.assertTrue(assessor.write_outputs_if_passed(result, self.output_path, self.manifest_path))
        assessed_sha = contract.sha256_file(self.output_path)
        classification = classification_builder.build_from_paths(
            trades_path=self.output_path,
            index_path=self.index_path,
            plan_path=self.plan_path,
            public_root=self.public,
            evidence_root=self.root,
            expected_trade_count=1,
            expected_trades_sha256=assessed_sha,
        )
        self.assertEqual(classification["status"], "passed", classification["errors"])
        self.assertEqual(
            classification["artifact"]["inputs"]["sourceTradesSha256"],
            contract.sha256_file(self.trades_path),
        )
        self.assertEqual(
            classification["artifact"]["inputs"]["assessmentManifestSha256"],
            contract.sha256_file(self.manifest_path),
        )

    def test_classification_rejects_missing_or_tampered_assessment_pair(self) -> None:
        result = self.assess()
        self.assertTrue(assessor.write_outputs_if_passed(result, self.output_path, self.manifest_path))
        self.manifest_path.unlink()
        missing = classification_builder.build_from_paths(
            trades_path=self.output_path,
            index_path=self.index_path,
            plan_path=self.plan_path,
            public_root=self.public,
            evidence_root=self.root,
            expected_trade_count=1,
        )
        self.assertEqual(missing["status"], "failed")
        self.assertTrue(any("assessment manifest is missing" in error for error in missing["errors"]))

        self.assertTrue(assessor.write_outputs_if_passed(result, self.output_path, self.manifest_path))
        candidate = assessor.read_json(self.output_path)
        candidate["trades"][0]["pnlUsdt"] = 999999
        write_json(self.output_path, candidate)
        tampered = classification_builder.build_from_paths(
            trades_path=self.output_path,
            index_path=self.index_path,
            plan_path=self.plan_path,
            public_root=self.public,
            evidence_root=self.root,
            expected_trade_count=1,
        )
        self.assertEqual(tampered["status"], "failed")
        self.assertTrue(any("exact assessed trade bytes" in error for error in tampered["errors"]))

    def test_downstream_cli_defaults_point_only_to_assessed_candidate(self) -> None:
        import validate_full_trade_events as event_validator
        import validate_history_surface as surface_validator

        expected = assessor.DEFAULT_OUTPUT
        self.assertEqual(classification_builder.DEFAULT_TRADES, expected)
        self.assertEqual(event_validator.DEFAULT_TRADES, expected)
        self.assertEqual(surface_validator.DEFAULT_TRADES, expected)
        self.assertNotEqual(expected, assessor.DEFAULT_TRADES)

    def test_missing_candle_fails_and_publishes_nothing(self) -> None:
        # Keep the frame itself strictly valid with one documented interior
        # gap, but remove the exact 5m event bucket. Documentation is not a
        # waiver for a required trade event.
        interval = 300
        rows = [
            {"time": ZERO - interval, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
            {"time": ZERO + interval, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
        ]
        frame_path = self.public / "data/history/AAA/5m.json"
        write_json(frame_path, rows)
        index = assessor.read_json(self.index_path)
        frame = index["symbols"]["AAA"]["timeframes"]["5m"]
        frame.update(
            count=2,
            start=iso(ZERO - interval),
            end=iso(ZERO + interval),
            requestedStart=iso(ZERO - interval),
            requestedEnd=iso(ZERO + interval),
            sourceSegments=[{
                "source": "fixture",
                "marketSymbol": "AAAUSDT",
                "priceFactor": 1,
                "start": iso(ZERO - interval),
                "end": iso(ZERO + 2 * interval),
            }],
            coverageAudit={
                "status": "complete",
                "remainingGaps": 1,
                "missingCandles": 1,
                "leading": None,
                "trailing": None,
            },
        )
        write_json(self.index_path, index)
        result = self.assess()
        self.assertEqual(result["status"], "failed")
        self.assertIsNone(result["candidate"])
        self.assertEqual(result["eventStatusCounts"]["missing_candle"], 2)
        self.assertFalse(assessor.write_outputs_if_passed(result, self.output_path, self.manifest_path))
        self.assertFalse(self.output_path.exists())
        self.assertFalse(self.manifest_path.exists())

    def test_output_manifest_pair_rolls_back_if_second_replace_fails(self) -> None:
        result = self.assess()
        self.assertEqual(result["status"], "passed", result["errors"])
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self.output_path.write_bytes(b"old-output")
        self.manifest_path.write_bytes(b"old-manifest")
        real_replace = assessor.pair_transaction._replace
        failed_once = False

        def fail_manifest_publish(source: object, destination: object) -> None:
            nonlocal failed_once
            source_path = Path(source)
            destination_path = Path(destination)
            if (
                not failed_once
                and destination_path.resolve() == self.output_path.resolve()
                and source_path.name.endswith(".pair-new")
            ):
                failed_once = True
                raise OSError("injected manifest publish failure")
            real_replace(source, destination)

        with mock.patch.object(assessor.pair_transaction, "_replace", side_effect=fail_manifest_publish):
            with self.assertRaisesRegex(OSError, "injected"):
                assessor.write_outputs_if_passed(result, self.output_path, self.manifest_path)
        self.assertEqual(self.output_path.read_bytes(), b"old-output")
        self.assertEqual(self.manifest_path.read_bytes(), b"old-manifest")
        self.assertFalse(self.output_path.with_name(f".{self.output_path.name}.assessment-backup").exists())
        self.assertFalse(self.manifest_path.with_name(f".{self.manifest_path.name}.assessment-backup").exists())

    def test_output_pair_keeps_old_manifest_if_manifest_backup_fails(self) -> None:
        result = self.assess()
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self.output_path.write_bytes(b"old-output")
        self.manifest_path.write_bytes(b"old-manifest")
        real_copy = assessor.pair_transaction._copy_exact

        def fail_old_manifest_backup(
            source: Path,
            destination: Path,
            staging: Path,
            expected: dict,
        ) -> None:
            if Path(source).resolve() == self.manifest_path.resolve():
                raise OSError("injected manifest backup failure")
            real_copy(source, destination, staging, expected)

        with mock.patch.object(assessor.pair_transaction, "_copy_exact", side_effect=fail_old_manifest_backup):
            with self.assertRaisesRegex(OSError, "injected"):
                assessor.write_outputs_if_passed(result, self.output_path, self.manifest_path)
        self.assertEqual(self.output_path.read_bytes(), b"old-output")
        self.assertEqual(self.manifest_path.read_bytes(), b"old-manifest")

    def test_unexpected_invalid_time_is_rejected(self) -> None:
        self._write_fixture([self.trade(entry=None)])
        result = self.assess()
        self.assertEqual(result["status"], "failed")
        self.assertTrue(any("unexpected invalid event time" in error for error in result["errors"]))

    def test_full_3513_invalid_exit_is_preserved_unavailable(self) -> None:
        source = self.trade(3513, base="BNT", exit=None, duration=None)
        source["rawExitTime"] = "2023-10-00 27:00"
        source["qualityFlags"] = ["missing:exitTime", "invalid_exit_time"]
        self._write_fixture([source])
        result = self.assess()
        self.assertEqual(result["status"], "passed", result["errors"])
        trade = result["candidate"]["trades"][0]
        self.assertEqual(trade["marketStatus"], "unavailable")
        self.assertEqual(trade["marketStatusReason"], "invalid_exit_time_preserved_full_3513")
        self.assertEqual(result["eventStatusCounts"]["invalid_time_preserved"], 6)

    def test_negative_duration_keeps_both_events_drawable(self) -> None:
        self._write_fixture([self.trade(duration=-1, entry="2024-01-01 08:00:59", exit="2024-01-01 08:00:01")])
        result = self.assess()
        self.assertEqual(result["status"], "passed", result["errors"])
        self.assertEqual(result["candidate"]["trades"][0]["marketStatus"], "available")
        self.assertEqual(result["negativeDurationCanonicalKeys"], ["full:1"])

    def test_zero_price_skips_only_unit_check(self) -> None:
        self._write_fixture([self.trade(base="AIDOGE", entry_price=0, exit_price=0)])
        result = self.assess()
        self.assertEqual(result["status"], "passed", result["errors"])
        self.assertEqual(result["candidate"]["trades"][0]["marketStatus"], "available")
        self.assertEqual(result["zeroPriceCanonicalKeys"], ["full:1"])
        entry = result["trades"]["full:1"]["events"]["entry"]
        self.assertTrue(all(item["status"] == "exact" for item in entry["timeframes"].values()))
        self.assertTrue(all(item["priceUnitCheck"] == "skipped_known_aidoge_zero_price" for item in entry["timeframes"].values()))

    def test_unknown_zero_price_is_not_allowed_to_bypass_unit_validation(self) -> None:
        self._write_fixture([self.trade(base="AAA", entry_price=0, exit_price=0)])
        result = self.assess()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["eventStatusCounts"], {"invalid_trade_price": 12})
        self.assertTrue(any("required event checks failed" in error for error in result["errors"]))

    def test_stale_index_plan_and_source_hashes_fail_closed(self) -> None:
        for argument in ("expected_source_sha256", "expected_index_sha256", "expected_plan_sha256"):
            result = self.assess(**{argument: "f" * 64})
            self.assertEqual(result["status"], "failed")
            self.assertTrue(any("stale" in error for error in result["errors"]))

    def test_mutated_financial_field_is_detected(self) -> None:
        # Inject a malicious financial mutation immediately before the
        # allow-list integrity comparison.
        original_integrity = assessor._candidate_integrity_errors

        def malicious_integrity(source: dict, candidate: dict) -> list[str]:
            candidate["trades"][0]["pnlUsdt"] = 999999
            return original_integrity(source, candidate)

        assessor._candidate_integrity_errors = malicious_integrity
        try:
            result = self.assess()
        finally:
            assessor._candidate_integrity_errors = original_integrity
        self.assertEqual(result["status"], "failed")
        self.assertTrue(any("financial field changed" in error for error in result["errors"]))

    def test_curated_144_6_fixture_regression_mapping_is_preserved(self) -> None:
        trades = []
        for row_id in range(1, 151):
            market = "available" if row_id <= 144 else "unavailable"
            trades.append(self.trade(row_id, curated_id=row_id, market=market))
        self._write_fixture(trades)
        result = self.assess()
        self.assertEqual(result["status"], "passed", result["errors"])
        self.assertEqual(result["curatedRegression"]["membershipCount"], 150)
        self.assertEqual(result["curatedRegression"]["before"], {"available": 144, "unavailable": 6})
        self.assertEqual(result["curatedRegression"]["after"], {"available": 150})
        self.assertEqual(len(result["curatedRegression"]["changes"]), 6)
        candidate = result["candidate"]
        self.assertEqual(
            [(t["curated5PctId"], t["canonicalKey"]) for t in candidate["trades"]],
            [(row_id, f"full:{row_id}") for row_id in range(1, 151)],
        )


if __name__ == "__main__":
    unittest.main()
