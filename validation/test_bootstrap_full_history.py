from __future__ import annotations

import copy
import hashlib
import io
import json
import tempfile
import unittest
import zipfile
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import asset_identity
import bootstrap_full_history as bootstrap
import build_symbol_history as builder


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def binance_month_zip(symbol: str, month: str, timestamps_ms: list[int]) -> bytes:
    rows = ["open_time,open,high,low,close,volume"]
    rows.extend(f"{value},1,2,1,1.5,3" for value in timestamps_ms)
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(f"{symbol}-1m-{month}.csv", "\n".join(rows) + "\n")
    return output.getvalue()


def publish_binance_month(root: Path, month: str, payload: bytes) -> str:
    source, symbol = "binance_spot", "CVCUSDT"
    path = root / source / symbol / "1m" / f"{month}.zip"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    url = bootstrap.binance_archive.archive_url(source, symbol, "1m", month)
    value = hashlib.sha256(payload).hexdigest()
    write_json(
        path.with_name(f"{path.name}.sha256.json"),
        bootstrap.binance_archive.checksum_sidecar(url, value),
    )
    return value


class AliasAndIdentityTests(unittest.TestCase):
    def test_explicit_alias_registry_has_required_factors(self) -> None:
        expected = {
            "1000FLOKI": ("FLOKI", 0.001),
            "1000LUNC": ("LUNC", 0.001),
            "1000SATS": ("SATS", 0.001),
            "10000SATS": ("SATS", 0.0001),
            "1000PEPE": ("PEPE", 0.001),
            "1000SHIB": ("SHIB", 0.001),
        }
        for alias, (base, factor) in expected.items():
            record = asset_identity.alias_for_market_base(alias)
            self.assertEqual(record["baseSymbol"], base)
            self.assertEqual(record["priceFactor"], factor)
            self.assertEqual(
                builder.price_factor_for_symbol(f"{alias}USDT"), factor
            )

    def test_numeric_prefix_is_never_inferred(self) -> None:
        symbols = {
            (row["source"], row["marketSymbol"])
            for row in bootstrap.candidate_symbols("DOGE")
        }
        self.assertIn(("binance", "DOGEUSDT"), symbols)
        self.assertNotIn(("binance", "1000DOGEUSDT"), symbols)
        self.assertIsNone(
            asset_identity.candidate_price_factor("DOGE", "1000DOGEUSDT")
        )

    def test_asset_identity_guards_are_symmetric(self) -> None:
        for left, right in (("LUNC", "LUNA"), ("USTC", "UST"), ("BSV", "BCH")):
            self.assertTrue(asset_identity.forbidden_market_base(left, f"{right}USDT"))
            self.assertTrue(asset_identity.forbidden_market_base(right, f"{left}USDT"))
            self.assertIsNone(asset_identity.candidate_price_factor(left, f"{right}USDT"))


class CandleEvidenceTests(unittest.TestCase):
    def test_strict_normalized_ohlcv_validation(self) -> None:
        valid = {"time": 60, "open": 2, "high": 3, "low": 1, "close": 2.5, "volume": 4}
        bootstrap.validate_normalized_candle(valid)
        with self.assertRaises(ValueError):
            bootstrap.validate_normalized_candle({**valid, "high": 2, "close": 2.5})
        with self.assertRaises(ValueError):
            bootstrap.validate_normalized_candle({**valid, "time": 61})

    def test_average_price_is_diagnostic_only(self) -> None:
        proof = {
            "normalizedCandle": {"low": 1.0, "high": 2.0},
        }
        diagnostic = bootstrap.price_diagnostic(proof, 100.0)
        self.assertEqual(diagnostic["status"], "outside")
        self.assertFalse(diagnostic["usedAsEligibilityGate"])

    def test_archive_research_preserves_service_boundary_and_terminal(self) -> None:
        record = {
            "resolution": "resolved_with_source_boundary",
            "source": "okx_archive",
            "marketSymbol": "STARL-USDT-SWAP",
            "priceFactor": 1.0,
            "firstPublishedCandle": {"ts": 60_000, "ohlcv": [1, 2, 1, 1.5, 3]},
            "eventCandle": {"ts": 120_000, "ohlcv": [1, 2, 1, 1.5, 3]},
            "lastPublishedCandle": {"ts": 180_000, "ohlcv": [1, 2, 1, 1.5, 0]},
            "eventArchiveUrl": "https://static.okx.com/STARL.zip",
            "sourceBoundary": "official archive service begins after original listing",
        }
        event = bootstrap.EventPoint(1, "entry", "1970-01-01 08:02:00", 120_000, 1.5)
        candidate = bootstrap.research_candidate(
            "STARL", record, event, 240_000, {"sha256": "evidence"}
        )
        self.assertEqual(
            candidate["firstReal"]["startBoundary"],
            "verified-official-archive-service-boundary",
        )
        self.assertTrue(candidate["eligibleTerminal"])
        self.assertEqual(candidate["endpoint"]["terminalBoundary"], "1970-01-01T00:03:00+00:00")

    def test_large_non_archive_plan_is_fail_closed_by_explicit_limit(self) -> None:
        retrieval = bootstrap.estimated_retrieval([{
            "source": "bybit_spot",
            "marketSymbol": "USTCUSDT",
            "start": "2022-05-29T04:00:00+00:00",
            "end": "2026-08-12T12:40:00+00:00",
        }], 1786538340000)
        self.assertGreater(
            retrieval["apiPageUpperBoundForNonArchiveSegments"],
            bootstrap.MAX_BOUNDED_API_PAGES,
        )

    def test_okx_api_estimate_uses_real_300_row_page_size(self) -> None:
        retrieval = bootstrap.estimated_retrieval([{
            "source": "okx_spot",
            "marketSymbol": "TEST-USDT",
            "start": "2026-07-31T16:00:00+00:00",
            "end": "2026-08-01T08:40:00+00:00",
        }], 1786538340000)
        self.assertEqual(retrieval["apiPageUpperBoundForNonArchiveSegments"], 4)

    def test_binance_frozen_month_is_daily_archive_not_rest_pages(self) -> None:
        endpoint = bootstrap.parse_iso_ms("2026-08-12T12:39:00+00:00")
        self.assertIsNotNone(endpoint)
        retrieval = bootstrap.estimated_retrieval([{
            "source": "binance_spot",
            "marketSymbol": "FLOKIUSDT",
            "start": "2026-07-01T00:00:00+00:00",
            "end": "2026-08-12T12:40:00+00:00",
        }], endpoint)
        self.assertEqual(retrieval["apiPageUpperBoundForNonArchiveSegments"], 0)
        self.assertEqual(retrieval["dailyArchivePackageUpperBound"], 12)
        self.assertEqual(
            retrieval["dailyArchivePackages"][0]["date"], "2026-08-01"
        )
        self.assertEqual(
            retrieval["dailyArchivePackages"][-1]["date"], "2026-08-12"
        )


class DocumentedSourceGapTests(unittest.TestCase):
    def test_gap_boundaries_are_derived_from_strict_adjacent_packages(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            previous = binance_month_zip("CVCUSDT", "2022-12", [60_000, 120_000])
            following = binance_month_zip("CVCUSDT", "2023-05", [600_000, 660_000])
            digests = {
                "2022-12": publish_binance_month(root, "2022-12", previous),
                "2023-05": publish_binance_month(root, "2023-05", following),
            }
            gap = bootstrap.derive_cvc_documented_source_gap(
                root, adjacent_sha256=digests
            )
            self.assertEqual(gap["start"], "1970-01-01T00:03:00+00:00")
            self.assertEqual(gap["end"], "1970-01-01T00:10:00+00:00")
            self.assertEqual(
                gap["boundaryEvidence"]["previous"]["sha256"], digests["2022-12"]
            )
            self.assertEqual(
                gap["boundaryEvidence"]["following"]["sha256"], digests["2023-05"]
            )
            self.assertEqual(
                [item["month"] for item in gap["unavailableMonthlyPackages"]],
                ["2023-01", "2023-02", "2023-03", "2023-04"],
            )

    def test_adjacent_package_sha_drift_is_fatal(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            previous = binance_month_zip("CVCUSDT", "2022-12", [60_000])
            following = binance_month_zip("CVCUSDT", "2023-05", [600_000])
            digests = {
                "2022-12": publish_binance_month(root, "2022-12", previous),
                "2023-05": publish_binance_month(root, "2023-05", following),
            }
            digests["2022-12"] = "0" * 64
            with self.assertRaisesRegex(ValueError, "SHA-256 drifted"):
                bootstrap.derive_cvc_documented_source_gap(
                    root, adjacent_sha256=digests
                )

    def test_stage_accepts_only_the_exact_documented_gap(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            rows = [
                {"time": value, "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 3}
                for value in (60, 120, 600, 660)
            ]
            write_json(path, rows)
            gap = {"start": "1970-01-01T00:03:00+00:00", "end": "1970-01-01T00:10:00+00:00"}
            scan = bootstrap.scan_staged_history(
                path, set(), 60_000, 660_000, [gap]
            )
            self.assertEqual(scan.gaps, 1)
            self.assertEqual(scan.missing_minutes, 7)
            with self.assertRaisesRegex(bootstrap.ApplyPlanError, "gap contract mismatch"):
                bootstrap.scan_staged_history(
                    path,
                    set(),
                    60_000,
                    660_000,
                    [{**gap, "start": "1970-01-01T00:04:00+00:00"}],
                )

    def test_required_trade_event_inside_documented_gap_is_forbidden(self) -> None:
        plan = json.loads(bootstrap.PLAN_PATH.read_text(encoding="utf-8"))
        action = copy.deepcopy(next(
            item for item in plan["actions"] if item["baseSymbol"] == "CVC"
        ))
        action["requiredEventMinutes"].append("2023-01-15T00:00:00+00:00")
        with self.assertRaisesRegex(ValueError, "contains a required event"):
            bootstrap.validate_documented_source_gaps(action)


class SourceCoverageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.report_path = self.root / "unresolved_source_research.json"
        self.report = json.loads(
            bootstrap.SOURCE_COVERAGE_RESEARCH_PATH.read_text(encoding="utf-8")
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def write_report(self, payload: dict) -> str:
        write_json(self.report_path, payload)
        return digest(self.report_path)

    def load_with_rehashed_policy(self, payload: dict):
        expected = self.write_report(payload)
        with patch.object(bootstrap, "SOURCE_COVERAGE_RESEARCH_SHA256", expected):
            return bootstrap.load_source_coverage_research(self.report_path)

    def test_report_sha_drift_fails_closed(self) -> None:
        self.write_report(self.report)
        with patch.object(bootstrap, "SOURCE_COVERAGE_RESEARCH_SHA256", "0" * 64):
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                bootstrap.load_source_coverage_research(self.report_path)

    def test_rehashed_identity_or_factor_tampering_still_fails(self) -> None:
        malicious = copy.deepcopy(self.report)
        malicious["symbols"]["SATS"]["recommendedSegments"][0]["priceFactor"] = 0.001
        with self.assertRaisesRegex(ValueError, "contract, factor or boundary"):
            self.load_with_rehashed_policy(malicious)

    def test_rehashed_missing_okx_spot_months_still_fails(self) -> None:
        malicious = copy.deepcopy(self.report)
        del malicious["symbols"]["BSV"]["archiveMonths"]["okxSpot"]
        with self.assertRaisesRegex(ValueError, "OKX SPOT archive months"):
            self.load_with_rehashed_policy(malicious)

    def test_sats_stays_bounded_kline_api_until_aggregation_exists(self) -> None:
        symbols, _ = self.load_with_rehashed_policy(self.report)
        endpoint = bootstrap.parse_iso_ms("2026-08-12T12:39:00+00:00")
        segments = bootstrap.coverage_segments(
            "SATS", symbols["SATS"], endpoint, None
        )
        self.assertEqual(segments[0]["source"], "bybit")
        self.assertNotEqual(segments[0]["source"], "bybit_public_trades")
        retrieval = bootstrap.estimated_retrieval(segments, endpoint)
        self.assertEqual(retrieval["apiPageUpperBoundForNonArchiveSegments"], 38)

    def test_generic_cost_path_never_advances_earliest_start(self) -> None:
        history = {
            "source": "okx_spot",
            "marketSymbol": "CSPR-USDT",
            "priceFactor": 1.0,
            "firstReal": {"firstRealCandle": "2021-05-11T11:00:00+00:00"},
            "eligibleTail": True,
            "endpoint": {},
        }
        bybit_tail = {
            "source": "bybit_spot",
            "marketSymbol": "CSPRUSDT",
            "priceFactor": 1.0,
            "firstReal": {"firstRealCandle": None},
            "eligibleTail": True,
            "endpoint": {},
        }
        endpoint = bootstrap.parse_iso_ms("2026-08-12T12:39:00+00:00")
        segments, tail = bootstrap.cost_optimized_segments(
            history, history, [history, bybit_tail], endpoint
        )
        self.assertEqual(segments[0]["start"], "2021-05-11T11:00:00+00:00")
        self.assertEqual(tail["source"], "okx_spot")
        self.assertEqual([item["source"] for item in segments], ["okx_spot"])

    def test_history_selection_prioritizes_okx_over_earlier_binance(self) -> None:
        binance = {
            "source": "binance",
            "marketSymbol": "BTCUSDT",
            "priceFactor": 1.0,
            "eligibleHistory": True,
            "eligibleTail": True,
            "firstReal": {"firstRealCandle": "2017-08-17T00:00:00+00:00"},
        }
        okx = {
            "source": "okx",
            "marketSymbol": "BTC-USDT-SWAP",
            "priceFactor": 1.0,
            "eligibleHistory": True,
            "eligibleTail": True,
            "firstReal": {"firstRealCandle": "2022-06-01T00:00:00+00:00"},
        }
        history, tail = bootstrap.select_contracts([binance, okx])
        self.assertEqual(history["source"], "okx")
        self.assertEqual(tail["source"], "okx")

    def _coverage_plan(self, base: str) -> dict:
        endpoint_text = (
            "2026-06-15T09:00:00+00:00"
            if base == "TON"
            else "2026-08-12T12:39:00+00:00"
        )
        endpoint = bootstrap.parse_iso_ms(endpoint_text)
        segments = bootstrap._expected_coverage_segments(
            bootstrap.SOURCE_COVERAGE_POLICIES[base]
        )
        retrieval = bootstrap.estimated_retrieval(segments, endpoint)
        forced_terminal = endpoint_text if base == "TON" else None
        return {
            "schemaVersion": bootstrap.PLAN_SCHEMA,
            "inputs": {"historySnapshotEndpoint": "2026-08-12T12:39:00+00:00"},
            "scope": {"targetBaseCount": 1},
            "policies": {
                "sourceCoverageApiPageBudgetCurrentPipeline": bootstrap.MAX_SOURCE_COVERAGE_API_PAGES,
                "sourceCoverageApiPageBudgetAfterSatsAggregation": bootstrap.SOURCE_COVERAGE_API_PAGES_AFTER_SATS_AGGREGATION,
                "okxSpotLegacyAuxVolumePolicy": bootstrap.OKX_SPOT_LEGACY_AUX_VOLUME_POLICY,
                "documentedSourceGapPolicy": bootstrap.DOCUMENTED_SOURCE_GAP_POLICY,
            },
            "actions": [{
                "baseSymbol": base,
                "kind": "create_1m" if base != "TON" else "extend_1m_prefix",
                "status": "ready",
                "sourceSegments": segments,
                "requiredEventMinutes": [segments[0]["start"]],
                "estimatedRetrieval": retrieval,
                "forcedTerminalBoundary": forced_terminal,
                "sourceCoveragePolicy": {
                    "classification": bootstrap.SOURCE_COVERAGE_POLICIES[base]["classification"],
                    "pipelineDecision": bootstrap.SOURCE_COVERAGE_POLICIES[base].get("pipelineDecision"),
                    "apiPageLimit": (
                        bootstrap.MAX_EXCEPTIONAL_API_PAGES
                        if base == "WOO"
                        else bootstrap.MAX_BOUNDED_API_PAGES
                    ),
                    "okxSpotLegacyAuxVolumePolicyRequired": any(
                        segment["source"] == "okx_spot" for segment in segments
                    ),
                },
                "frameTemplate": {
                    "requestedStart": segments[0]["start"],
                    "requestedEnd": endpoint_text,
                },
                "stagedHistoryFile": None,
                "stagedHistorySha256": None,
            }],
        }

    def test_reviewed_woo_52_page_single_range_is_authorized(self) -> None:
        checks = bootstrap.validate_discovery_plan(self._coverage_plan("WOO"))
        self.assertTrue(checks["exceptionalApiRangesExplicitlyBounded"])

    def test_cost_path_cannot_move_before_reviewed_start(self) -> None:
        plan = self._coverage_plan("BSV")
        action = plan["actions"][0]
        action["sourceSegments"][0]["start"] = "2019-12-01T00:00:00+00:00"
        action["frameTemplate"]["requestedStart"] = "2019-12-01T00:00:00+00:00"
        with self.assertRaisesRegex(ValueError, "reviewed source coverage"):
            bootstrap.validate_discovery_plan(plan)

    def test_cost_path_cannot_cross_forced_terminal(self) -> None:
        plan = self._coverage_plan("TON")
        action = plan["actions"][0]
        action["sourceSegments"][-1]["end"] = "2026-06-15T09:02:00+00:00"
        action["frameTemplate"]["requestedEnd"] = "2026-06-15T09:01:00+00:00"
        with self.assertRaisesRegex(ValueError, "reviewed source coverage"):
            bootstrap.validate_discovery_plan(plan)


class BootstrapTransactionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.trades_path = self.root / "src/data/trades-all.json"
        self.index_path = self.root / "public/data/history/index.json"
        self.report_path = self.root / "validation/reports/apply.json"
        self.journal_path = self.root / "validation/reports/.transaction.json"
        self.plan_path = self.root / "validation/reports/plan.json"
        self.exact_evidence_path = (
            self.root / "validation/reports/okx_legacy_duplicate_evidence.json"
        )
        write_json(self.trades_path, {"trades": []})
        write_json(
            self.exact_evidence_path,
            bootstrap.okx_exact_policy.canonical_evidence_manifest(),
        )
        write_json(self.index_path, {
            "generatedAt": "old",
            "historySnapshotAt": "1970-01-01T00:04:00+00:00",
            "timeframes": ["1m"],
            "symbols": {},
        })

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def patched(self):
        return patch.multiple(
            bootstrap,
            ROOT=self.root,
            TRADES_PATH=self.trades_path,
            INDEX_PATH=self.index_path,
            JOURNAL_PATH=self.journal_path,
        )

    def plan(self, staged: Path | None = None) -> dict:
        staged_sha = digest(staged) if staged else None
        segment = {
            "source": "binance",
            "marketSymbol": "ACEUSDT",
            "priceFactor": 1.0,
            "start": "1970-01-01T00:01:00+00:00",
            "end": "1970-01-01T00:04:00+00:00",
            "archivePreferred": True,
        }
        return {
            "schemaVersion": bootstrap.PLAN_SCHEMA,
            "inputs": {
                "tradesSha256": digest(self.trades_path),
                "indexSha256": digest(self.index_path),
                "historySnapshotAt": "1970-01-01T00:04:00+00:00",
                "historySnapshotEndpoint": "1970-01-01T00:03:00+00:00",
                "okxExactDuplicateEvidence": {
                    "status": "available",
                    "path": "validation/reports/okx_legacy_duplicate_evidence.json",
                    "sha256": digest(self.exact_evidence_path),
                    "bundleSha256": bootstrap.okx_exact_policy.evidence_bundle_sha256(),
                    "schemaVersion": bootstrap.okx_exact_policy.EVIDENCE_SCHEMA,
                    "policySha256": bootstrap.okx_exact_policy.policy_sha256(),
                    "scope": "three-exact-reviewed-okx-spot-2021-05-packages-with-rest-replay",
                },
            },
            "policies": {
                "okxSpotLegacyAuxVolumePolicy": bootstrap.OKX_SPOT_LEGACY_AUX_VOLUME_POLICY,
            },
            "actions": [{
                "baseSymbol": "ACE",
                "kind": "create_1m",
                "status": "ready",
                "sourceSegments": [segment],
                "requiredEventMinutes": ["1970-01-01T00:02:00+00:00"],
                "frameTemplate": {
                    "file": "/data/history/ACE/1m.json",
                    "source": "binance",
                    "marketSymbol": "ACEUSDT",
                    "priceFactor": 1.0,
                    "requestedStart": segment["start"],
                    "requestedEnd": "1970-01-01T00:03:00+00:00",
                    "sourceSegments": [segment],
                },
                "stagedHistoryFile": str(staged) if staged else None,
                "stagedHistorySha256": staged_sha,
            }],
        }

    def test_prepare_staging_creates_isolated_index_and_empty_1m(self) -> None:
        write_json(self.plan_path, self.plan())
        staging = self.root / "validation/staging/run"
        with self.patched():
            manifest = bootstrap.prepare_staging(self.plan_path, staging)
        self.assertEqual(manifest["symbols"], ["ACE"])
        self.assertEqual((staging / "public/data/history/ACE/1m.json").read_text(), "[]")
        formal = json.loads(self.index_path.read_text())
        self.assertEqual(formal["symbols"], {})
        staged_index = json.loads((staging / "public/data/history/index.json").read_text())
        self.assertEqual(staged_index["symbols"]["ACE"]["timeframes"]["1m"]["count"], 0)

    def test_prepare_staging_stops_on_source_coverage_report_drift(self) -> None:
        coverage_path = self.root / "validation/reports/unresolved_source_research.json"
        write_json(coverage_path, {"schemaVersion": "tampered"})
        plan = self.plan()
        plan["inputs"]["sourceCoverageResearch"] = {
            "status": "available",
            "sha256": "0" * 64,
        }
        write_json(self.plan_path, plan)
        staging = self.root / "validation/staging/research-drift"
        with (
            self.patched(),
            patch.object(bootstrap, "SOURCE_COVERAGE_RESEARCH_PATH", coverage_path),
            patch.object(bootstrap, "SOURCE_COVERAGE_RESEARCH_SHA256", "0" * 64),
            self.assertRaisesRegex(bootstrap.ApplyPlanError, "source coverage research drifted"),
        ):
            bootstrap.prepare_staging(self.plan_path, staging)
        self.assertFalse(staging.exists())

    def test_prepare_staging_carries_prefix_frame_instead_of_skipping_it(self) -> None:
        formal_history = self.root / "public/data/history/TON/1m.json"
        rows = [{"time": 180, "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 3}]
        write_json(formal_history, rows)
        index = json.loads(self.index_path.read_text())
        index["symbols"]["TON"] = {
            "timeframes": {"1m": {
                "file": "/data/history/TON/1m.json",
                "count": 1,
                "start": "1970-01-01T00:03:00+00:00",
                "end": "1970-01-01T00:03:00+00:00",
            }},
        }
        write_json(self.index_path, index)
        plan = self.plan()
        plan["inputs"]["indexSha256"] = digest(self.index_path)
        action = plan["actions"][0]
        action["baseSymbol"] = "TON"
        action["kind"] = "extend_1m_prefix"
        action["frameTemplate"]["file"] = "/data/history/TON/1m.json"
        action["frameTemplate"]["marketSymbol"] = "TONUSDT"
        write_json(self.plan_path, plan)
        staging = self.root / "validation/staging/prefix"
        with self.patched():
            manifest = bootstrap.prepare_staging(self.plan_path, staging)
        self.assertIn("TON", manifest["symbols"])
        self.assertIn("existing-prefix-base", manifest["stagingModes"]["TON"])
        self.assertEqual(
            json.loads((staging / "public/data/history/TON/1m.json").read_text()), rows
        )
        staged_index = json.loads((staging / "public/data/history/index.json").read_text())
        self.assertEqual(staged_index["symbols"]["TON"]["timeframes"]["1m"]["count"], 1)

    def test_prepare_staging_clips_ton_prefix_and_positive_and_zero_terminal_tail(self) -> None:
        formal_history = self.root / "public/data/history/TON/1m.json"
        def second(iso: str) -> int:
            value = bootstrap.parse_iso_ms(iso)
            assert value is not None
            return value // 1000

        rows = [
            {"time": second("2026-06-15T08:58:00+00:00"), "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 3},
            {"time": second("2026-06-15T08:59:00+00:00"), "open": 2, "high": 3, "low": 2, "close": 2.5, "volume": 4},
            {"time": second("2026-06-15T09:00:00+00:00"), "open": 3, "high": 4, "low": 3, "close": 3.5, "volume": 5},
            # The first inherited positive-volume minute after TON's reviewed terminal.
            {"time": second("2026-06-15T09:01:00+00:00"), "open": 4, "high": 5, "low": 4, "close": 4.5, "volume": 7},
            # A later inherited zero-volume flat tail minute must be clipped too.
            {"time": second("2026-06-23T09:01:00+00:00"), "open": 4.5, "high": 4.5, "low": 4.5, "close": 4.5, "volume": 0},
        ]
        write_json(formal_history, rows)
        formal_bytes = formal_history.read_bytes()
        index = json.loads(self.index_path.read_text())
        index["symbols"]["TON"] = {
            "timeframes": {"1m": {
                "file": "/data/history/TON/1m.json",
                "count": len(rows),
                "start": "2026-06-15T08:58:00+00:00",
                "end": "2026-06-23T09:01:00+00:00",
            }},
        }
        write_json(self.index_path, index)
        plan = self.plan()
        action = plan["actions"][0]
        action.update({
            "baseSymbol": "TON",
            "kind": "extend_1m_prefix",
            "requiredEventMinutes": ["2026-06-15T09:00:00+00:00"],
        })
        segment = {
            **action["sourceSegments"][0],
            "marketSymbol": "TONUSDT",
            "start": "2026-06-15T08:59:00+00:00",
        }
        action["sourceSegments"] = [segment]
        action["frameTemplate"].update({
            "file": "/data/history/TON/1m.json",
            "marketSymbol": "TONUSDT",
            "requestedStart": "2026-06-15T08:59:00+00:00",
            "requestedEnd": "2026-06-15T09:00:00+00:00",
            "sourceSegments": [segment],
        })
        plan["inputs"]["indexSha256"] = digest(self.index_path)
        write_json(self.plan_path, plan)
        staging = self.root / "validation/staging/ton-terminal-clip"
        with self.patched():
            manifest = bootstrap.prepare_staging(self.plan_path, staging)

        staged_history = staging / "public/data/history/TON/1m.json"
        self.assertEqual(json.loads(staged_history.read_text()), rows[1:3])
        self.assertEqual(formal_history.read_bytes(), formal_bytes)
        self.assertFalse(staged_history.samefile(formal_history))
        self.assertEqual(
            manifest["stagingModes"]["TON"],
            "stream-clipped-existing-prefix-base",
        )
        frame = json.loads(
            (staging / "public/data/history/index.json").read_text()
        )["symbols"]["TON"]["timeframes"]["1m"]
        self.assertEqual(frame["count"], 2)
        self.assertEqual(frame["start"], "2026-06-15T08:59:00+00:00")
        self.assertEqual(frame["end"], "2026-06-15T09:00:00+00:00")

    def test_prepare_staging_preserves_all_live_prefix_rows_within_snapshot(self) -> None:
        formal_history = self.root / "public/data/history/TON/1m.json"
        rows = [
            {"time": minute * 60, "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 3}
            for minute in (1, 2, 3)
        ]
        write_json(formal_history, rows)
        index = json.loads(self.index_path.read_text())
        index["symbols"]["TON"] = {
            "timeframes": {"1m": {
                "file": "/data/history/TON/1m.json",
                "count": 3,
                "start": "1970-01-01T00:01:00+00:00",
                "end": "1970-01-01T00:03:00+00:00",
            }},
        }
        write_json(self.index_path, index)
        plan = self.plan()
        plan["inputs"]["indexSha256"] = digest(self.index_path)
        action = plan["actions"][0]
        action["baseSymbol"] = "TON"
        action["kind"] = "extend_1m_prefix"
        action["frameTemplate"]["file"] = "/data/history/TON/1m.json"
        action["frameTemplate"]["marketSymbol"] = "TONUSDT"
        write_json(self.plan_path, plan)
        staging = self.root / "validation/staging/live-prefix"
        with self.patched():
            bootstrap.prepare_staging(self.plan_path, staging)

        self.assertEqual(
            json.loads((staging / "public/data/history/TON/1m.json").read_text()),
            rows,
        )
        frame = json.loads(
            (staging / "public/data/history/index.json").read_text()
        )["symbols"]["TON"]["timeframes"]["1m"]
        self.assertEqual(
            (frame["count"], frame["start"], frame["end"]),
            (3, "1970-01-01T00:01:00+00:00", "1970-01-01T00:03:00+00:00"),
        )

    def test_apply_publishes_complete_sha_bound_1m_and_index(self) -> None:
        staged = self.root / "stage/ACE/1m.json"
        rows = [
            {"time": minute * 60, "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 3}
            for minute in (1, 2, 3)
        ]
        write_json(staged, rows)
        write_json(self.plan_path, self.plan(staged))
        with self.patched():
            report = bootstrap.apply_plan(self.plan_path, self.report_path)
        self.assertEqual(report["appliedFrames"], 1)
        index = json.loads(self.index_path.read_text())
        frame = index["symbols"]["ACE"]["timeframes"]["1m"]
        self.assertEqual(frame["count"], 3)
        self.assertEqual(frame["coverageAudit"]["status"], "complete")
        self.assertEqual(
            json.loads((self.root / "public/data/history/ACE/1m.json").read_text()), rows
        )
        self.assertFalse(self.journal_path.exists())

    def test_apply_stops_on_index_drift_without_history_write(self) -> None:
        staged = self.root / "stage/ACE/1m.json"
        write_json(staged, [
            {"time": minute * 60, "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 3}
            for minute in (1, 2, 3)
        ])
        write_json(self.plan_path, self.plan(staged))
        index = json.loads(self.index_path.read_text())
        index["generatedAt"] = "drift"
        write_json(self.index_path, index)
        with self.patched(), self.assertRaisesRegex(bootstrap.ApplyPlanError, "index drifted"):
            bootstrap.apply_plan(self.plan_path, self.report_path)
        self.assertFalse((self.root / "public/data/history/ACE/1m.json").exists())

    def test_apply_rejects_gap_before_any_mutation(self) -> None:
        staged = self.root / "stage/ACE/1m.json"
        write_json(staged, [
            {"time": minute * 60, "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 3}
            for minute in (1, 3)
        ])
        write_json(self.plan_path, self.plan(staged))
        before = self.index_path.read_bytes()
        with self.patched(), self.assertRaises(bootstrap.ApplyPlanError):
            bootstrap.apply_plan(self.plan_path, self.report_path)
        self.assertEqual(self.index_path.read_bytes(), before)
        self.assertFalse((self.root / "public/data/history/ACE/1m.json").exists())


if __name__ == "__main__":
    unittest.main()
