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
import validate_history_surface as validator


def iso(value: int) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


class HistorySurfaceValidationTests(unittest.TestCase):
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
            "reason": "source has no matching market",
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

    def classification(self, unavailable_evidence: list[dict] | None = None) -> dict:
        return {
            "version": contract.CLASSIFICATION_VERSION,
            "inputs": {
                "tradesSha256": self.trades_sha,
                "indexSha256": self.index_sha,
                "bootstrapPlanSha256": self.plan_sha,
            },
            "symbols": {
                "AAA": {"status": "drawable", "evidence": [], "historyContractSha256": "0" * 64},
                "BBB": {
                    "status": "unavailable",
                    "evidence": unavailable_evidence if unavailable_evidence is not None else self.evidence(),
                },
            },
        }

    def write_symbol(self, base: str = "AAA") -> dict:
        root = self.public / "data" / "history" / base
        root.mkdir(parents=True, exist_ok=True)
        timestamp = 1_704_067_200
        frames = {}
        for timeframe in contract.TIMEFRAMES:
            path = root / f"{timeframe}.json"
            path.write_text(
                json.dumps([{"time": timestamp, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0}]),
                encoding="utf-8",
            )
            frames[timeframe] = {
                "file": f"/data/history/{base}/{timeframe}.json",
                "count": 1,
                "start": iso(timestamp),
                "end": iso(timestamp),
                "source": "fixture",
                "marketSymbol": f"{base}USDT",
                "priceFactor": 1,
                "requestedStart": iso(timestamp),
                "requestedEnd": iso(timestamp),
                "sourceSegments": [{
                    "source": "fixture",
                    "marketSymbol": f"{base}USDT",
                    "priceFactor": 1,
                    "start": iso(timestamp),
                    "end": iso(timestamp + validator.candle_validator.INTERVAL_MS[timeframe] // 1000),
                }],
                "coverageAudit": {
                    "status": "complete",
                    "remainingGaps": 0,
                    "missingCandles": 0,
                    "leading": None,
                    "trailing": None,
                },
            }
        return {"timeframes": frames}

    def index(self) -> dict:
        return {
            "version": "history-v1",
            "timeframes": list(contract.TIMEFRAMES),
            "symbolCount": 1,
            "partial": False,
            "symbols": {"AAA": self.write_symbol()},
        }

    def trades_payload(self) -> dict:
        return {
            "version": contract.TRADES_VERSION,
            "tradeCount": 2,
            "datasetManifest": {
                "schemaVersion": contract.TRADES_VERSION,
                "tradeCount": 2,
                "canonicalKeyRule": "full:<sourceRowId>",
            },
            "trades": [
                {"canonicalKey": "full:1", "sourceRowId": 1, "baseSymbol": "AAA", "dataScopeStatus": "full_history_validated"},
                {"canonicalKey": "full:2", "sourceRowId": 2, "baseSymbol": "BBB", "dataScopeStatus": "full_history_unavailable"},
            ],
        }

    def validate(
        self,
        classification: dict,
        index: dict,
        plan: dict | None = None,
        *,
        binding_overrides: dict | None = None,
    ) -> dict:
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
        if plan is None:
            frame = index.get("symbols", {}).get("AAA", {}).get("timeframes", {}).get("1m", {})
            plan = {
                "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
                "inputs": {"tradesSha256": self.trades_sha},
                "scope": {"allWorkbookBases": 2, "targetBases": ["AAA"]},
                "actions": [{
                    "baseSymbol": "AAA",
                    "status": "ready",
                    "frameTemplate": {
                        "requestedStart": frame.get("requestedStart"),
                        "requestedEnd": frame.get("requestedEnd"),
                        "sourceSegments": frame.get("sourceSegments"),
                    },
                }],
            }
        return validator.validate_history_surface(
            classification,
            index,
            self.public,
            self.trades_payload(),
            bootstrap_plan=plan,
            trades_sha256=self.trades_sha,
            index_sha256=self.index_sha,
            bootstrap_plan_sha256=self.plan_sha,
            classification_sha256=self.classification_sha,
            expected_trade_count=2,
            evidence_root=self.evidence_root,
        )

    def test_complete_drawable_surface_passes_with_evidenced_unavailable_base(self) -> None:
        report = self.validate(self.classification(), self.index())
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["validFrameCount"], 6)
        self.assertEqual(report["drawableSymbolCount"], 1)
        self.assertEqual(report["unavailableSymbolCount"], 1)

    def test_partial_false_cannot_hide_a_missing_timeframe(self) -> None:
        index = self.index()
        del index["symbols"]["AAA"]["timeframes"]["1d"]
        index["partial"] = False
        report = self.validate(self.classification(), index)
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("missing timeframes: 1d" in error for error in report["errors"]))

    def test_index_must_equal_the_drawable_set(self) -> None:
        index = self.index()
        index["symbols"]["BBB"] = self.write_symbol("BBB")
        index["symbolCount"] = 2
        report = self.validate(self.classification(), index)
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["extraIndexedSymbols"], ["BBB"])

    def test_unavailable_base_requires_explicit_evidence(self) -> None:
        report = self.validate(self.classification([]), self.index())
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("no explicit evidence" in error for error in report["errors"]))

    def test_classification_must_cover_every_trade_dataset_base(self) -> None:
        classification = self.classification()
        del classification["symbols"]["BBB"]
        report = self.validate(classification, self.index())
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("missing dataset bases: BBB" in error for error in report["errors"]))

    def test_deep_candle_failure_fails_the_surface(self) -> None:
        index = self.index()
        path = self.public / "data" / "history" / "AAA" / "1m.json"
        path.write_text(
            json.dumps([{"time": 1_704_067_200, "open": 2, "high": 1, "low": 1, "close": 2, "volume": 0}]),
            encoding="utf-8",
        )
        report = self.validate(self.classification(), index)
        self.assertEqual(report["status"], "failed")
        one_minute = next(frame for frame in report["frames"] if frame["timeframe"] == "1m")
        self.assertEqual(one_minute["fileValidation"]["invalidCandleCount"], 1)

    def test_self_consistent_one_candle_slice_cannot_shorten_bootstrap_plan(self) -> None:
        index = self.index()
        frame = index["symbols"]["AAA"]["timeframes"]["1m"]
        planned_segments = copy.deepcopy(frame["sourceSegments"])
        planned_segments[0]["start"] = iso(1_704_067_200 - 86_400)
        plan = {
            "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": self.trades_sha},
            "scope": {"allWorkbookBases": 2, "targetBases": ["AAA"]},
            "actions": [{
                "baseSymbol": "AAA",
                "status": "ready",
                "frameTemplate": {
                    "requestedStart": iso(1_704_067_200 - 86_400),
                    "requestedEnd": frame["requestedEnd"],
                    "sourceSegments": planned_segments,
                },
            }],
        }
        report = self.validate(self.classification(), index, plan)
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("SHA-bound bootstrap plan" in error for error in report["errors"]))

    def test_malformed_source_segments_are_rejected(self) -> None:
        index = self.index()
        index["symbols"]["AAA"]["timeframes"]["5m"]["sourceSegments"] = []
        report = self.validate(self.classification(), index)
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("sourceSegments are missing or malformed" in error for error in report["errors"]))

    def test_classification_cannot_bind_a_different_index(self) -> None:
        report = self.validate(
            self.classification(),
            self.index(),
            binding_overrides={"indexSha256": "9" * 64},
        )
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("classification indexSha256" in error for error in report["errors"]))

    def test_undocumented_leading_shortfall_is_rejected(self) -> None:
        index = self.index()
        frame = index["symbols"]["AAA"]["timeframes"]["5m"]
        frame["requestedStart"] = iso(1_704_067_200 - 300)
        report = self.validate(self.classification(), index)
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("leading history shortfall" in error for error in report["errors"]))


if __name__ == "__main__":
    unittest.main()
