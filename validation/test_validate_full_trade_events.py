from __future__ import annotations

import json
import copy
import hashlib
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))
import full_history_contract as contract
import validate_full_trade_events as validator


ZERO = 1_704_067_200


def iso(value: int) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def trade(
    row_id: int = 1,
    base: str = "AAA",
    *,
    market_status: str = "available",
    scope: str = "full_history_validated",
    entry_price: float = 1,
    exit_price: float = 1,
    duration: float | None = 1,
) -> dict:
    return {
        "canonicalKey": f"full:{row_id}",
        "sourceRowId": row_id,
        "baseSymbol": base,
        "entryTime": "2024-01-01 08:00:01",
        "exitTime": "2024-01-01 08:00:59",
        "rawEntryTime": "2024-01-01 08:00:01",
        "rawExitTime": "2024-01-01 08:00:59",
        "entryPrice": entry_price,
        "exitPrice": exit_price,
        "durationMinutes": duration,
        "dataScopeStatus": scope,
        "marketStatus": market_status,
    }


class FullTradeEventValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.public = Path(self.temp.name) / "public"
        self.evidence_root = Path(self.temp.name)
        self.trades_sha = "1" * 64
        self.index_sha = "2" * 64
        self.plan_sha = "3" * 64
        self.classification_sha = "4" * 64

    def tearDown(self) -> None:
        self.temp.cleanup()

    def evidence(self) -> list[dict]:
        url = "https://example.test/no-market"
        key = hashlib.sha256(url.encode()).hexdigest()
        raw = b"{}"
        path = self.evidence_root / "validation" / "market_cache" / "http" / f"{key}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        return [{
            "reason": "source has no matching candle",
            "source": "fixture",
            "canonicalUrl": url,
            "rawCacheEvidence": {
                "canonicalUrl": url,
                "cacheKey": key,
                "cachePath": f"validation/market_cache/http/{key}.json",
                "rawByteLength": len(raw),
                "rawSha256": hashlib.sha256(raw).hexdigest(),
            },
        }]

    def classification(self, base: str = "AAA", status: str = "drawable", evidence: list[dict] | None = None) -> dict:
        return {
            "version": contract.CLASSIFICATION_VERSION,
            "inputs": {
                "tradesSha256": self.trades_sha,
                "indexSha256": self.index_sha,
                "bootstrapPlanSha256": self.plan_sha,
            },
            "symbols": {
                base: {
                    "status": status,
                    "evidence": evidence if evidence is not None else (self.evidence() if status == "unavailable" else []),
                    **({"historyContractSha256": "0" * 64} if status == "drawable" else {}),
                }
            },
        }

    def validate(
        self,
        trades_payload: dict,
        classification: dict,
        index: dict,
        public: Path,
        *,
        binding_overrides: dict | None = None,
    ) -> dict:
        payload = copy.deepcopy(trades_payload)
        rows = payload.get("trades", [])
        payload.update(
            version=contract.TRADES_VERSION,
            tradeCount=len(rows),
            datasetManifest={
                "schemaVersion": contract.TRADES_VERSION,
                "tradeCount": len(rows),
                "canonicalKeyRule": "full:<sourceRowId>",
            },
        )
        classification = copy.deepcopy(classification)
        classification["inputs"] = {
            "tradesSha256": self.trades_sha,
            "indexSha256": self.index_sha,
            "bootstrapPlanSha256": self.plan_sha,
        }
        classification["inputs"].update(binding_overrides or {})
        for base, record in classification.get("symbols", {}).items():
            if record.get("status") == "drawable" and base in index.get("symbols", {}):
                record["historyContractSha256"] = contract.history_contract_sha256(index["symbols"][base])
        plan = {
            "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": self.trades_sha},
            "scope": {
                "allWorkbookBases": len({str(row.get("baseSymbol") or "").upper() for row in rows}),
                "targetBases": [str(rows[0].get("baseSymbol") or "AAA").upper()],
            },
            "actions": [{
                "baseSymbol": str(rows[0].get("baseSymbol") or "AAA").upper(),
                "status": "ready" if classification["symbols"][str(rows[0].get("baseSymbol") or "AAA").upper()]["status"] == "drawable" else "unresolved",
            }],
        }
        return validator.validate_full_trade_events(
            payload,
            classification,
            index,
            public,
            bootstrap_plan=plan,
            trades_sha256=self.trades_sha,
            index_sha256=self.index_sha,
            bootstrap_plan_sha256=self.plan_sha,
            classification_sha256=self.classification_sha,
            expected_trade_count=len(rows),
            evidence_root=self.evidence_root,
        )

    def write_frame(self, timeframe: str, candles: list[dict] | None = None, base: str = "AAA") -> dict:
        root = self.public / "data" / "history" / base
        root.mkdir(parents=True, exist_ok=True)
        rows = candles if candles is not None else [{"time": ZERO, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0}]
        path = root / f"{timeframe}.json"
        path.write_text(json.dumps(rows), encoding="utf-8")
        return {
            "file": f"/data/history/{base}/{timeframe}.json",
            "count": len(rows),
            "start": iso(rows[0]["time"]),
            "end": iso(rows[-1]["time"]),
            "source": "fixture",
            "marketSymbol": f"{base}USDT",
            "priceFactor": 1,
        }

    def drawable_index(self, base: str = "AAA") -> dict:
        return {
            "version": "history-v1",
            "timeframes": list(contract.TIMEFRAMES),
            "symbols": {
                base: {
                    "timeframes": {
                        timeframe: self.write_frame(timeframe, base=base)
                        for timeframe in contract.TIMEFRAMES
                    }
                }
            },
        }

    @staticmethod
    def unavailable_index() -> dict:
        return {"version": "history-v1", "timeframes": list(contract.TIMEFRAMES), "symbols": {}}

    def test_all_twelve_canonical_events_pass_when_exact(self) -> None:
        report = self.validate(
            {"trades": [trade()]}, self.classification(), self.drawable_index(), self.public
        )
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["expectedEventCount"], 12)
        self.assertEqual(report["eventStatusCounts"], {"exact": 12})
        keys = {
            event["eventKey"]
            for frame in report["trades"][0]["timeframes"].values()
            for event in frame.values()
        }
        self.assertIn("full:1:entry:1m", keys)
        self.assertEqual(len(keys), 12)

    def test_not_assessed_is_a_hard_failure_even_with_exact_candles(self) -> None:
        report = self.validate(
            {"trades": [trade(scope="not_assessed")]}, self.classification(), self.drawable_index(), self.public
        )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["notAssessedTradeCount"], 1)

    def test_unrecognized_assessment_scope_is_a_hard_failure(self) -> None:
        report = self.validate(
            {"trades": [trade(scope="made_up_validated_state")]},
            self.classification(),
            self.drawable_index(),
            self.public,
        )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["notAssessedTradeCount"], 1)

    def test_full_gate_rejects_a_one_trade_subset(self) -> None:
        payload = {
            "version": contract.TRADES_VERSION,
            "tradeCount": 1,
            "datasetManifest": {
                "schemaVersion": contract.TRADES_VERSION,
                "tradeCount": 1,
                "canonicalKeyRule": "full:<sourceRowId>",
            },
            "trades": [trade()],
        }
        classification = self.classification()
        plan = {
            "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": self.trades_sha},
            "scope": {"allWorkbookBases": 1, "targetBases": ["AAA"]},
            "actions": [{"baseSymbol": "AAA", "status": "ready"}],
        }
        report = validator.validate_full_trade_events(
            payload,
            classification,
            self.drawable_index(),
            self.public,
            bootstrap_plan=plan,
            trades_sha256=self.trades_sha,
            index_sha256=self.index_sha,
            bootstrap_plan_sha256=self.plan_sha,
            classification_sha256=self.classification_sha,
            evidence_root=self.evidence_root,
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("exactly 4808" in error for error in report["errors"]))

    def test_classification_index_hash_mismatch_is_rejected(self) -> None:
        report = self.validate(
            {"trades": [trade()]},
            self.classification(),
            self.drawable_index(),
            self.public,
            binding_overrides={"indexSha256": "9" * 64},
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("classification indexSha256" in error for error in report["errors"]))

    def test_price_unit_mismatch_is_rejected(self) -> None:
        report = self.validate(
            {"trades": [trade(entry_price=100, exit_price=100)]}, self.classification(), self.drawable_index(), self.public
        )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["eventStatusCounts"], {"price_unit_error": 12})

    def test_duplicate_candle_turns_affected_events_into_frame_error(self) -> None:
        index = self.drawable_index()
        duplicate = [
            {"time": ZERO, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
            {"time": ZERO, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
        ]
        index["symbols"]["AAA"]["timeframes"]["1m"] = self.write_frame("1m", duplicate)
        report = self.validate(
            {"trades": [trade()]}, self.classification(), index, self.public
        )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["eventStatusCounts"]["frame_error"], 2)
        one_minute = next(frame for frame in report["frames"] if frame["timeframe"] == "1m")
        self.assertEqual(one_minute["fileValidation"]["duplicateCount"], 1)

    def test_strict_order_ohlcv_count_and_endpoint_failures_are_frame_errors(self) -> None:
        valid = {"time": ZERO, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0}
        cases = {
            "out_of_order": [
                [{**valid, "time": ZERO + 60}, valid],
                None,
            ],
            "invalid_ohlcv": [
                [{**valid, "open": 2, "high": 1, "close": 2}],
                None,
            ],
            "count_mismatch": [[valid], "count"],
            "endpoint_mismatch": [[valid], "endpoint"],
        }
        for label, (rows, mutation) in cases.items():
            with self.subTest(label=label):
                index = self.drawable_index()
                frame = self.write_frame("1m", rows)
                if mutation == "count":
                    frame["count"] = 2
                elif mutation == "endpoint":
                    frame["start"] = iso(ZERO - 60)
                index["symbols"]["AAA"]["timeframes"]["1m"] = frame
                report = self.validate(
                    {"trades": [trade()]}, self.classification(), index, self.public
                )
                self.assertEqual(report["status"], "failed")
                self.assertEqual(report["eventStatusCounts"]["frame_error"], 2)

    def test_documented_frame_gap_still_rejects_an_event_inside_that_gap(self) -> None:
        index = self.drawable_index()
        rows = [
            {"time": ZERO, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
            {"time": ZERO + 120, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
        ]
        frame = self.write_frame("1m", rows)
        frame["coverageAudit"] = {"status": "complete", "remainingGaps": 1, "missingCandles": 1}
        index["symbols"]["AAA"]["timeframes"]["1m"] = frame
        source = trade()
        source["exitTime"] = "2024-01-01 08:01:00"
        report = self.validate(
            {"trades": [source]}, self.classification(), index, self.public
        )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["eventStatusCounts"]["gap"], 1)
        self.assertEqual(report["eventStatusCounts"]["exact"], 11)

    def test_evidenced_unavailable_base_is_accepted_without_an_index_placeholder(self) -> None:
        unavailable = trade(base="BBB", market_status="unavailable", scope="full_history_unavailable")
        report = self.validate(
            {"trades": [unavailable]},
            self.classification("BBB", "unavailable"),
            self.unavailable_index(),
            self.public,
        )
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["eventStatusCounts"], {"unavailable": 12})
        self.assertIn("BBB", report["unavailableEvidence"]["bases"])

    def test_drawable_base_can_have_an_evidenced_trade_event_exception(self) -> None:
        classification = self.classification()
        classification["unavailableEvents"] = {
            "full:1:exit": {
                "timeframes": list(contract.TIMEFRAMES),
                "sourceRowId": 1,
                "baseSymbol": "AAA",
                "side": "exit",
                "eventTime": "2030-01-01 08:00:00",
                "evidence": self.evidence(),
            }
        }
        source = trade(market_status="unavailable")
        source["exitTime"] = "2030-01-01 08:00:00"
        source["rawExitTime"] = source["exitTime"]
        report = self.validate(
            {"trades": [source]}, classification, self.drawable_index(), self.public
        )
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["eventStatusCounts"], {"exact": 6, "unavailable": 6})
        self.assertIn("full:1:exit", report["unavailableEvidence"]["events"])

    def test_event_exception_only_exempts_its_named_event_and_timeframe(self) -> None:
        classification = self.classification()
        classification["unavailableEvents"] = {
            "full:1:exit": {
                "timeframes": ["1m"],
                "sourceRowId": 1,
                "baseSymbol": "AAA",
                "side": "exit",
                "eventTime": "2024-01-01 08:01:00",
                "evidence": self.evidence(),
            }
        }
        index = self.drawable_index()
        source = trade(market_status="unavailable")
        source["exitTime"] = "2024-01-01 08:01:00"
        source["rawExitTime"] = source["exitTime"]
        report = self.validate(
            {"trades": [source]},
            classification,
            index,
            self.public,
        )
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["eventStatusCounts"], {"exact": 11, "unavailable": 1})
        self.assertEqual(report["trades"][0]["timeframes"]["1m"]["entry"]["status"], "exact")
        self.assertEqual(report["trades"][0]["timeframes"]["1m"]["exit"]["status"], "unavailable")
        self.assertEqual(report["trades"][0]["timeframes"]["5m"]["exit"]["status"], "exact")

    def test_stale_event_exception_is_a_hard_failure(self) -> None:
        classification = self.classification()
        classification["unavailableEvents"] = {
            "full:999:exit": {
                "timeframes": list(contract.TIMEFRAMES),
                "sourceRowId": 999,
                "baseSymbol": "AAA",
                "side": "exit",
                "eventTime": "2024-01-01 08:00:59",
                "evidence": self.evidence(),
            }
        }
        report = self.validate(
            {"trades": [trade()]}, classification, self.drawable_index(), self.public
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("does not bind" in error or "stale" in error for error in report["errors"]))

    def test_event_exception_time_fingerprint_cannot_be_reused(self) -> None:
        classification = self.classification()
        classification["unavailableEvents"] = {
            "full:1:exit": {
                "timeframes": list(contract.TIMEFRAMES),
                "sourceRowId": 1,
                "baseSymbol": "AAA",
                "side": "exit",
                "eventTime": "2024-01-01 08:00:59",
                "evidence": self.evidence(),
            }
        }
        source = trade(market_status="unavailable")
        source["exitTime"] = "2030-01-01 08:00:00"
        source["rawExitTime"] = source["exitTime"]
        report = self.validate(
            {"trades": [source]}, classification, self.drawable_index(), self.public
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("fingerprint" in error for error in report["errors"]))

    def test_event_exception_is_stale_when_exact_candle_now_exists(self) -> None:
        classification = self.classification()
        classification["unavailableEvents"] = {
            "full:1:exit": {
                "timeframes": list(contract.TIMEFRAMES),
                "sourceRowId": 1,
                "baseSymbol": "AAA",
                "side": "exit",
                "eventTime": "2024-01-01 08:00:59",
                "evidence": self.evidence(),
            }
        }
        report = self.validate(
            {"trades": [trade(market_status="unavailable")]},
            classification,
            self.drawable_index(),
            self.public,
        )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["eventStatusCounts"], {"exact": 12})
        self.assertTrue(any("stale" in error for error in report["errors"]))

    def test_unavailable_without_evidence_is_rejected(self) -> None:
        unavailable = trade(base="BBB", market_status="unavailable", scope="full_history_unavailable")
        report = self.validate(
            {"trades": [unavailable]},
            self.classification("BBB", "unavailable", []),
            self.unavailable_index(),
            self.public,
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("no explicit evidence" in error for error in report["errors"]))

    def test_free_form_evidence_cannot_mark_a_base_unavailable(self) -> None:
        unavailable = trade(base="BBB", market_status="unavailable", scope="full_history_unavailable")
        report = self.validate(
            {"trades": [unavailable]},
            self.classification("BBB", "unavailable", [{"reason": "trust me"}]),
            self.unavailable_index(),
            self.public,
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("no explicit evidence" in error for error in report["errors"]))

    def test_evidence_cache_bytes_are_rehashed(self) -> None:
        evidence = self.evidence()
        cache_path = self.evidence_root / evidence[0]["rawCacheEvidence"]["cachePath"]
        cache_path.write_bytes(b'{"tampered":true}')
        unavailable = trade(base="BBB", market_status="unavailable", scope="full_history_unavailable")
        report = self.validate(
            {"trades": [unavailable]},
            self.classification("BBB", "unavailable", evidence),
            self.unavailable_index(),
            self.public,
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("no explicit evidence" in error for error in report["errors"]))

    def test_duplicate_canonical_trade_identity_is_rejected(self) -> None:
        report = self.validate(
            {"trades": [trade(), trade()]},
            self.classification(),
            self.drawable_index(),
            self.public,
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("duplicate canonicalKey" in error for error in report["errors"]))

    def test_full_3513_invalid_exit_is_preserved_and_accepted(self) -> None:
        source = trade(3513, "BNT", market_status="unavailable", scope="full_history_unavailable", duration=None)
        source["exitTime"] = None
        source["rawExitTime"] = "2023-10-00 27:00"
        report = self.validate(
            {"trades": [source]},
            self.classification("BNT", "unavailable"),
            self.unavailable_index(),
            self.public,
        )
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["eventStatusCounts"], {"invalid_time": 6, "unavailable": 6})
        self.assertEqual(report["acceptedEventCount"], 12)

    def test_negative_duration_does_not_reverse_or_drop_events(self) -> None:
        source = trade(duration=-1)
        source["entryTime"] = "2024-01-01 08:00:59"
        source["exitTime"] = "2024-01-01 08:00:01"
        report = self.validate(
            {"trades": [source]}, self.classification(), self.drawable_index(), self.public
        )
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["negativeDurationTradeCount"], 1)
        self.assertEqual(report["eventStatusCounts"], {"exact": 12})

    def test_zero_trade_prices_skip_only_unit_check_not_time_candles(self) -> None:
        source = trade(base="AIDOGE", entry_price=0, exit_price=0)
        report = self.validate(
            {"trades": [source]}, self.classification("AIDOGE"), self.drawable_index("AIDOGE"), self.public
        )
        self.assertEqual(report["status"], "passed", report["errors"])
        self.assertEqual(report["eventStatusCounts"], {"exact": 12})
        event = report["trades"][0]["timeframes"]["1m"]["entry"]
        self.assertEqual(event["priceUnitCheck"], "skipped_known_aidoge_zero_price")

    def test_unknown_zero_trade_price_is_rejected(self) -> None:
        source = trade(entry_price=0, exit_price=0)
        report = self.validate(
            {"trades": [source]}, self.classification(), self.drawable_index(), self.public
        )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["eventStatusCounts"], {"price_unit_error": 12})

    def test_missing_timeframe_cannot_be_hidden_by_an_index_partial_flag(self) -> None:
        index = self.drawable_index()
        del index["symbols"]["AAA"]["timeframes"]["1d"]
        index["partial"] = False
        report = self.validate(
            {"trades": [trade()]}, self.classification(), index, self.public
        )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["eventStatusCounts"]["frame_error"], 2)


if __name__ == "__main__":
    unittest.main()
