from __future__ import annotations

import copy
import hashlib
import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_full_history_classification as builder
import full_history_contract as contract


ZERO = 1_704_067_200


def iso(value: int) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


class FullHistoryClassificationBuildTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.public = self.root / "public"
        self.trades_path = self.root / "src/data/trades-all.json"
        self.index_path = self.public / "data/history/index.json"
        self.plan_path = self.root / "validation/reports/full_history_bootstrap_plan.json"
        self.output_path = self.root / "validation/reports/full_history_classification.json"
        self._write_complete_fixture()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    @staticmethod
    def trade(*, base: str = "AAA", scope: str = "full_history_validated") -> dict:
        return {
            "canonicalKey": "full:1",
            "sourceRowId": 1,
            "baseSymbol": base,
            "entryTime": "2024-01-01 08:00:01",
            "exitTime": "2024-01-01 08:00:59",
            "rawEntryTime": "2024-01-01 08:00:01",
            "rawExitTime": "2024-01-01 08:00:59",
            "entryPrice": 1,
            "exitPrice": 1,
            "durationMinutes": 1,
            "dataScopeStatus": scope,
            "marketStatus": "available" if scope == "full_history_validated" else "unavailable",
        }

    def trade_bundle(self, *, base: str = "AAA", scope: str = "full_history_validated") -> dict:
        return {
            "version": contract.TRADES_VERSION,
            "tradeCount": 1,
            "datasetManifest": {
                "schemaVersion": contract.TRADES_VERSION,
                "tradeCount": 1,
                "canonicalKeyRule": "full:<sourceRowId>",
            },
            "trades": [self.trade(base=base, scope=scope)],
        }

    def _write_frames(self, base: str = "AAA") -> dict[str, dict]:
        frames: dict[str, dict] = {}
        one_minute_sha = ""
        one_minute_size = 0
        for timeframe in contract.TIMEFRAMES:
            rows = [{"time": ZERO, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0}]
            path = self.public / "data" / "history" / base / f"{timeframe}.json"
            write_json(path, rows)
            interval = builder.surface_validator.candle_validator.INTERVAL_MS[timeframe] // 1000
            frame = {
                "file": f"/data/history/{base}/{timeframe}.json",
                "count": 1,
                "start": iso(ZERO),
                "end": iso(ZERO),
                "requestedStart": iso(ZERO),
                "requestedEnd": iso(ZERO),
                "source": "binance",
                "marketSymbol": f"{base}USDT",
                "priceFactor": 1,
                "sourceSegments": [{
                    "source": "binance",
                    "marketSymbol": f"{base}USDT",
                    "priceFactor": 1,
                    "start": iso(ZERO),
                    "end": iso(ZERO + interval),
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
            if timeframe == "1m":
                one_minute_sha = contract.sha256_file(path)
                one_minute_size = path.stat().st_size
        frames["1m"]["_fixtureSha256"] = one_minute_sha
        frames["1m"]["_fixtureByteLength"] = one_minute_size
        return frames

    def _write_complete_fixture(self, *, base: str = "AAA", trade_bundle: dict | None = None) -> None:
        write_json(self.trades_path, trade_bundle or self.trade_bundle(base=base))
        frames = self._write_frames(base)
        staged_sha = frames["1m"].pop("_fixtureSha256")
        staged_size = frames["1m"].pop("_fixtureByteLength")
        action = {
            "baseSymbol": base,
            "kind": "create_1m",
            "status": "ready",
            "stagedHistorySha256": staged_sha,
            "sourceSegments": copy.deepcopy(frames["1m"]["sourceSegments"]),
            "frameTemplate": {
                field: copy.deepcopy(frames["1m"][field])
                for field in ("file", "requestedStart", "requestedEnd", "sourceSegments")
            },
        }
        plan = {
            "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": contract.sha256_file(self.trades_path)},
            "scope": {"allWorkbookBases": 1, "targetBases": [base], "targetBaseCount": 1},
            "actions": [action],
        }
        write_json(self.plan_path, plan)
        plan_sha = contract.sha256_file(self.plan_path)
        frames["1m"]["bootstrapApply"] = {
            "planSha256": plan_sha,
            "stagedHistorySha256": staged_sha,
            "stagedHistoryByteLength": staged_size,
        }
        index = {
            "version": "history-v1",
            "timeframes": list(contract.TIMEFRAMES),
            "symbolCount": 1,
            "frameCount": 6,
            "symbols": {base: {"timeframes": frames}},
        }
        write_json(self.index_path, index)

    def build(self, **kwargs: object) -> dict:
        return builder.build_from_paths(
            trades_path=self.trades_path,
            index_path=self.index_path,
            plan_path=self.plan_path,
            public_root=self.public,
            evidence_root=self.root,
            expected_trade_count=1,
            **kwargs,
        )

    def test_complete_expansion_builds_and_publishes_strict_artifact(self) -> None:
        result = self.build()
        self.assertEqual(result["status"], "passed", result["errors"])
        artifact = result["artifact"]
        self.assertEqual(artifact["status"], "complete")
        self.assertEqual(artifact["symbols"]["AAA"]["status"], "drawable")
        self.assertTrue(contract.SHA256.fullmatch(artifact["symbols"]["AAA"]["historyContractSha256"]))
        self.assertTrue(builder.write_artifact_if_complete(result, self.output_path))
        written = json.loads(self.output_path.read_text(encoding="utf-8"))
        self.assertEqual(written["inputs"]["indexSha256"], contract.sha256_file(self.index_path))
        self.assertEqual(written["inputs"]["bootstrapPlanSha256"], contract.sha256_file(self.plan_path))

    def test_missing_timeframe_fails_without_creating_output(self) -> None:
        index = builder.read_json(self.index_path)
        del index["symbols"]["AAA"]["timeframes"]["1d"]
        index["frameCount"] = 5
        write_json(self.index_path, index)
        result = self.build()
        self.assertEqual(result["status"], "failed")
        self.assertIsNone(result["artifact"])
        self.assertFalse(builder.write_artifact_if_complete(result, self.output_path))
        self.assertFalse(self.output_path.exists())
        self.assertTrue(any("exact six-period" in error for error in result["errors"]))

    def test_arbitrary_unavailable_dict_is_rejected(self) -> None:
        write_json(self.trades_path, self.trade_bundle(scope="full_history_unavailable"))
        plan = {
            "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": contract.sha256_file(self.trades_path)},
            "scope": {"allWorkbookBases": 1, "targetBases": ["AAA"], "targetBaseCount": 1},
            "actions": [{
                "baseSymbol": "AAA",
                "kind": "create_1m",
                "status": "unresolved",
                "blockedReason": "no_source",
                "unavailableEvidence": [{"reason": "trust me"}],
                "candidateEvidence": [],
            }],
        }
        write_json(self.plan_path, plan)
        write_json(
            self.index_path,
            {"version": "history-v1", "timeframes": list(contract.TIMEFRAMES), "symbolCount": 0, "frameCount": 0, "symbols": {}},
        )
        result = self.build()
        self.assertEqual(result["status"], "failed")
        self.assertIsNone(result["artifact"])
        self.assertTrue(any("no permitted terminal-unavailability reason" in error for error in result["errors"]))

    def test_strict_replayable_raw_cache_evidence_can_classify_unavailable(self) -> None:
        write_json(self.trades_path, self.trade_bundle(scope="full_history_unavailable"))
        canonical_url = "https://example.test/market/AAAUSDT"
        cache_key = hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()
        cache_path = self.root / "validation" / "market_cache" / "http" / f"{cache_key}.json"
        write_json(cache_path, {"code": "NO_MARKET", "data": []})
        raw_evidence = {
            "canonicalUrl": canonical_url,
            "cacheKey": cache_key,
            "cachePath": f"validation/market_cache/http/{cache_key}.json",
            "rawSha256": contract.sha256_file(cache_path),
            "rawByteLength": cache_path.stat().st_size,
        }
        plan = {
            "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": contract.sha256_file(self.trades_path)},
            "scope": {"allWorkbookBases": 1, "targetBases": ["AAA"], "targetBaseCount": 1},
            "actions": [{
                "baseSymbol": "AAA",
                "kind": "create_1m",
                "status": "unresolved",
                "blockedReason": "no_market_on_supported_sources",
                "candidateEvidence": [{
                    "source": "fixture-exchange",
                    "canonicalUrl": canonical_url,
                    "rawCacheEvidence": raw_evidence,
                }],
            }],
        }
        write_json(self.plan_path, plan)
        write_json(
            self.index_path,
            {"version": "history-v1", "timeframes": list(contract.TIMEFRAMES), "symbolCount": 0, "frameCount": 0, "symbols": {}},
        )

        result = self.build()
        self.assertEqual(result["status"], "passed", result["errors"])
        artifact = result["artifact"]
        self.assertEqual(artifact["symbols"]["AAA"]["status"], "unavailable")
        self.assertTrue(contract.explicit_evidence(artifact["symbols"]["AAA"]["evidence"], self.root))
        self.assertEqual(artifact["unavailableEvents"], {})

        plan["actions"][0]["blockedReason"] = "large_api_pagination_forbidden"
        write_json(self.plan_path, plan)
        operational_failure = self.build()
        self.assertEqual(operational_failure["status"], "failed")
        self.assertIsNone(operational_failure["artifact"])
        self.assertTrue(any("no permitted terminal-unavailability reason" in error for error in operational_failure["errors"]))

    def test_known_invalid_full_3513_exit_does_not_make_bnt_unavailable(self) -> None:
        invalid_event_trade = self.trade(base="BNT")
        invalid_event_trade.update({
            "canonicalKey": "full:3513",
            "sourceRowId": 3513,
            "exitTime": None,
            "rawExitTime": "2023-10-00 27:00",
            "durationMinutes": None,
        })
        bundle = self.trade_bundle(base="BNT")
        bundle["trades"] = [invalid_event_trade]
        self._write_complete_fixture(base="BNT", trade_bundle=bundle)

        result = self.build()
        self.assertEqual(result["status"], "passed", result["errors"])
        artifact = result["artifact"]
        self.assertEqual(artifact["symbols"]["BNT"]["status"], "drawable")
        self.assertEqual(artifact["unavailableEvents"], {})

    def test_stale_plan_and_expected_index_hashes_are_rejected(self) -> None:
        plan = builder.read_json(self.plan_path)
        plan["note"] = "drift after apply"
        write_json(self.plan_path, plan)
        stale_plan = self.build()
        self.assertEqual(stale_plan["status"], "failed")
        self.assertTrue(any("current bootstrap plan SHA-256" in error for error in stale_plan["errors"]))

        self._write_complete_fixture()
        stale_index = self.build(expected_index_sha256="f" * 64)
        self.assertEqual(stale_index["status"], "failed")
        self.assertTrue(any("stale index SHA-256" in error for error in stale_index["errors"]))


if __name__ == "__main__":
    unittest.main()
