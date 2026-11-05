from __future__ import annotations

import json
import io
import hashlib
import http.client
import sys
import tempfile
import unittest
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_symbol_history as builder
import backfill_binance_archives as archives
import backfill_history_source_segments as segments
import finalize_history_terminals as terminals
import repair_history_gaps as repair
import validate_target4_data as validator


def candle(time_value: int, price: float = 1.0) -> dict[str, float | int]:
    return {
        "time": time_value,
        "open": price,
        "high": price * 1.1,
        "low": price * 0.9,
        "close": price,
        "volume": 10.0,
    }


class HistoryBuilderTests(unittest.TestCase):
    def test_okx_bounded_history_url_expands_open_boundaries(self) -> None:
        start = 1_704_067_200_000
        end = start + 299 * 60_000
        url = builder.history_query_url("okx", "BTC-USDT-SWAP", "1m", start, end)
        query = parse_qs(urlsplit(url).query)
        self.assertEqual(builder.OKX_USABLE_PAGE_SIZE, 300)
        self.assertEqual(query["before"], [str(start - 1)])
        self.assertEqual(query["after"], [str(end + 1)])
        self.assertEqual(query["limit"], ["300"])

    def test_thousand_contract_prices_are_normalized(self) -> None:
        row = {
            "timestamp": 60_000,
            "open": 10.0,
            "high": 12.0,
            "low": 9.0,
            "close": 11.0,
            "volume": 25.0,
        }
        result = builder.make_candle("binance", row, 0.001)
        self.assertIsNotNone(result)
        self.assertEqual(result["open"], 0.01)
        self.assertEqual(result["high"], 0.012)
        self.assertEqual(result["volume"], 25.0)

    def test_event_probe_requires_exact_containing_minute(self) -> None:
        event = 1_680_000_035_000
        expected_open = event - event % 60_000
        contract = {"source": "binance", "marketSymbol": "ARBUSDT", "priceFactor": 1.0}
        exact = candle(expected_open // 1000)
        with patch.object(builder, "fetch_chunk", return_value=("probe", [exact], None)):
            self.assertIsNotNone(builder.probe_event_candle(contract, event))
        adjacent = candle(expected_open // 1000 + 60)
        with patch.object(builder, "fetch_chunk", return_value=("probe", [adjacent], None)):
            self.assertIsNone(builder.probe_event_candle(contract, event))

    def test_recent_alternate_cannot_replace_earlier_canonical_history(self) -> None:
        contract = {"source": "okx", "marketSymbol": "UMA-USDT-SWAP", "priceFactor": 1.0}
        alternate = {
            "source": "binance",
            "marketSymbol": "UMAUSDT",
            "priceFactor": 1.0,
            "sourceSelection": "alternate-event-probed",
        }
        bounds = {"start": "2024-01-20 10:00:00", "end": "2024-01-21 02:00:00"}
        listings = {
            ("okx", "UMA-USDT-SWAP"): 1_599_210_000_000,
            ("binance", "UMAUSDT"): 1_683_590_400_000,
        }
        with (
            patch.object(builder, "get_listing_ms", side_effect=lambda source, symbol, cache: listings[(source, symbol)]),
            patch.object(builder, "fetch_chunk", return_value=("probe", [candle(1_599_213_600)], None)),
            patch.object(builder, "write_json"),
        ):
            result = builder.build_symbol(
                "UMA", contract, bounds, {}, ("1m",), 1, {"UMA": alternate}, None, 0,
            )
        self.assertEqual(result["timeframes"]["1m"]["source"], "okx")

    def test_binance_spot_listing_parser_does_not_use_bybit_shape(self) -> None:
        payload = {"symbols": [{"symbol": "TESTUSDT", "onboardDate": 123_000}]}
        self.assertEqual(builder.parse_listing_ms("binance_spot", "TESTUSDT", payload), 123_000)


class SourceSegmentTests(unittest.TestCase):
    def test_okx_jobs_cover_non_overlapping_300_bar_closed_ranges(self) -> None:
        minute = 60_000
        jobs = segments.jobs_for_segment(
            {"source": "okx", "marketSymbol": "BTC-USDT-SWAP", "priceFactor": 1.0},
            "1m",
            minute,
            minute + 600 * minute,
        )
        self.assertEqual(len(jobs), 3)
        self.assertEqual((jobs[0]["endMs"] - jobs[0]["startMs"]) // minute + 1, 300)
        self.assertEqual((jobs[1]["endMs"] - jobs[1]["startMs"]) // minute + 1, 300)
        self.assertEqual((jobs[2]["endMs"] - jobs[2]["startMs"]) // minute + 1, 1)
        for previous, following in zip(jobs, jobs[1:]):
            self.assertEqual(previous["endMs"] + minute, following["startMs"])

    def test_existing_middle_source_is_preserved_between_fast_prefix_and_tail(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "UMA-USDT-SWAP", "priceFactor": 1.0}
        existing = {"source": "bybit", "marketSymbol": "UMAUSDT", "priceFactor": 1.0}
        fast = {"source": "binance_spot", "marketSymbol": "UMAUSDT", "priceFactor": 1.0}
        planned = segments.plan_source_segments(
            canonical,
            0,
            existing,
            300_000,
            600_000,
            60_000,
            fast,
            120_000,
            fast,
            120_000,
        )
        self.assertEqual([item["source"] for item in planned], ["okx", "bybit", "binance_spot"])
        self.assertEqual(repair.parse_iso_ms(planned[0]["end"]), 300_000)
        self.assertEqual(repair.parse_iso_ms(planned[1]["end"]), 660_000)
        self.assertIsNone(planned[-1]["end"])

    def test_empty_arb_frame_bootstraps_at_real_fast_start(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "ARB-USDT-SWAP", "priceFactor": 1.0}
        fast = {"source": "binance_spot", "marketSymbol": "ARBUSDT", "priceFactor": 1.0}
        planned = segments.plan_source_segments(
            canonical, 100_000, None, None, None, 60_000,
            fast, 200_000, fast, 200_000,
        )
        self.assertEqual([item["source"] for item in planned], ["okx", "binance_spot"])
        self.assertEqual(repair.parse_iso_ms(planned[0]["end"]), 200_000)

    def test_inactive_early_futures_is_prefix_but_active_later_spot_is_tail(self) -> None:
        futures = {
            "source": "binance",
            "marketSymbol": "TESTUSDT",
            "priceFactor": 1.0,
            "historyCandidate": True,
            "activeAtDiscovery": False,
        }
        spot = {
            "source": "binance_spot",
            "marketSymbol": "TESTUSDT",
            "priceFactor": 1.0,
            "historyCandidate": True,
            "activeAtDiscovery": True,
        }
        first_cache = {
            ("binance", "TESTUSDT"): 100_000,
            ("binance_spot", "TESTUSDT"): 200_000,
        }
        history, history_start, tail, tail_start = segments.choose_history_and_active_tail_contracts(
            "TEST", None, None, {"TEST": spot}, {"TEST": futures}, first_cache
        )
        self.assertEqual(history["source"], "binance")
        self.assertEqual(history_start, 100_000)
        self.assertEqual(tail["source"], "binance_spot")
        self.assertEqual(tail_start, 200_000)

        canonical = {"source": "okx", "marketSymbol": "TEST-USDT-SWAP", "priceFactor": 1.0}
        planned = segments.plan_source_segments(
            canonical, 0, None, None, None, 60_000,
            history, history_start, tail, tail_start,
        )
        self.assertEqual([item["source"] for item in planned], ["okx", "binance_spot"])
        self.assertEqual(repair.parse_iso_ms(planned[0]["end"]), 200_000)
        self.assertIsNone(planned[-1]["end"])

    def test_older_plans_are_replanned_to_v6_without_overlap_or_gap(self) -> None:
        self.assertEqual(segments.SEGMENTATION_VERSION, 6)
        self.assertTrue(segments.needs_segment_replan({
            "sourceSegmentationVersion": 1,
            "sourceSegments": [{"source": "okx"}],
        }))
        self.assertTrue(segments.needs_segment_replan({
            "sourceSegmentationVersion": 2,
            "sourceSegments": [{"source": "okx"}],
        }))
        self.assertTrue(segments.needs_segment_replan({
            "sourceSegmentationVersion": 3,
            "sourceSegments": [{"source": "okx"}],
        }))
        self.assertTrue(segments.needs_segment_replan({
            "sourceSegmentationVersion": 4,
            "sourceSegments": [{"source": "okx"}],
        }))
        self.assertTrue(segments.needs_segment_replan({
            "sourceSegmentationVersion": 5,
            "sourceSegments": [{"source": "okx"}],
        }))
        self.assertFalse(segments.needs_segment_replan({
            "sourceSegmentationVersion": 6,
            "sourceSegments": [{"source": "okx"}],
        }))
        canonical = {"source": "okx", "marketSymbol": "TEST-USDT-SWAP", "priceFactor": 1.0}
        inactive = {"source": "binance", "marketSymbol": "TESTUSDT", "priceFactor": 1.0}
        active = {"source": "binance_spot", "marketSymbol": "TESTUSDT", "priceFactor": 1.0}
        v1 = [
            {**canonical, "start": repair.iso_ms(0), "end": repair.iso_ms(100_000)},
            {**inactive, "start": repair.iso_ms(100_000), "end": None},
        ]
        planned = segments.plan_source_segments(
            canonical, 0, inactive, 150_000, 300_000, 60_000,
            inactive, 100_000, active, 200_000, v1,
        )
        self.assertEqual([item["source"] for item in planned], ["okx", "binance", "binance_spot"])
        for previous, following in zip(planned, planned[1:]):
            self.assertEqual(repair.parse_iso_ms(previous["end"]), repair.parse_iso_ms(following["start"]))
        for item in planned[:-1]:
            self.assertLess(repair.parse_iso_ms(item["start"]), repair.parse_iso_ms(item["end"]))
        self.assertIsNone(planned[-1]["end"])

    def test_old_alternate_frame_requires_value_rebuild_before_v6_relabel(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "BTC-USDT-SWAP", "priceFactor": 1.0}
        old_frame = {
            "sourceSegmentationVersion": 5,
            "sourceSegments": [{
                "source": "binance",
                "marketSymbol": "BTCUSDT",
                "priceFactor": 1.0,
                "start": repair.iso_ms(0),
                "end": None,
            }],
        }
        reason = segments.source_policy_rebuild_reason(
            old_frame,
            canonical,
            old_frame["sourceSegments"],
        )
        self.assertIsNotNone(reason)
        self.assertIn("rebuild candle values", str(reason))
        self.assertIn("BTC-USDT-SWAP", str(reason))

    def test_v6_verified_fallback_frame_does_not_require_metadata_only_rebuild(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "BTC-USDT-SWAP", "priceFactor": 1.0}
        segments_v6 = [
            {**canonical, "start": repair.iso_ms(0), "end": repair.iso_ms(100_000)},
            {
                "source": "binance",
                "marketSymbol": "BTCUSDT",
                "priceFactor": 1.0,
                "start": repair.iso_ms(100_000),
                "end": None,
            },
        ]
        self.assertIsNone(segments.source_policy_rebuild_reason(
            {"sourceSegmentationVersion": segments.SEGMENTATION_VERSION},
            canonical,
            segments_v6,
        ))

    def test_fast_real_history_before_canonical_moves_requested_start_to_fast(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "EARLY-USDT-SWAP", "priceFactor": 1.0}
        fast = {"source": "binance", "marketSymbol": "EARLYUSDT", "priceFactor": 1.0}
        planned = segments.plan_source_segments(
            canonical,
            200_000,
            None,
            None,
            None,
            60_000,
            fast,
            100_000,
            None,
            None,
        )
        self.assertEqual([item["source"] for item in planned], ["binance", "okx"])
        self.assertEqual(repair.parse_iso_ms(planned[0]["start"]), 100_000)
        self.assertEqual(repair.parse_iso_ms(planned[0]["end"]), 200_000)
        self.assertIsNone(planned[1]["end"])

    def test_canonical_before_fast_remains_the_earliest_boundary(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "LATE-USDT-SWAP", "priceFactor": 1.0}
        fast = {"source": "binance", "marketSymbol": "LATEUSDT", "priceFactor": 1.0}
        planned = segments.plan_source_segments(
            canonical,
            100_000,
            None,
            None,
            None,
            60_000,
            fast,
            200_000,
            None,
            None,
        )
        self.assertEqual([item["source"] for item in planned], ["okx"])
        self.assertEqual(repair.parse_iso_ms(planned[0]["start"]), 100_000)
        self.assertIsNone(planned[0]["end"])

    def test_active_tail_role_does_not_invent_an_earlier_history_boundary(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "TAIL-USDT-SWAP", "priceFactor": 1.0}
        history = {"source": "binance", "marketSymbol": "TAILUSDT", "priceFactor": 1.0}
        active = {"source": "binance_spot", "marketSymbol": "TAILUSDT", "priceFactor": 1.0}
        planned = segments.plan_source_segments(
            canonical,
            100_000,
            None,
            None,
            None,
            60_000,
            history,
            150_000,
            active,
            50_000,
        )
        self.assertEqual(repair.parse_iso_ms(planned[0]["start"]), 100_000)
        self.assertEqual(planned[-1]["source"], "binance_spot")

    def test_preserved_middle_stays_continuous_when_fast_predates_canonical(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "MID-USDT-SWAP", "priceFactor": 1.0}
        fast = {"source": "binance", "marketSymbol": "MIDUSDT", "priceFactor": 1.0}
        middle = {"source": "bybit", "marketSymbol": "MIDUSDT", "priceFactor": 1.0}
        active = {"source": "binance_spot", "marketSymbol": "MIDUSDT", "priceFactor": 1.0}
        preserved = [
            {**canonical, "start": repair.iso_ms(200_000), "end": repair.iso_ms(300_000)},
            {**middle, "start": repair.iso_ms(300_000), "end": None},
        ]
        planned = segments.plan_source_segments(
            canonical, 200_000, middle, 300_000, 500_000, 60_000,
            fast, 100_000, active, 400_000, preserved,
        )
        self.assertEqual([item["source"] for item in planned], ["binance", "okx", "bybit", "binance_spot"])
        for previous, following in zip(planned, planned[1:]):
            self.assertEqual(repair.parse_iso_ms(previous["end"]), repair.parse_iso_ms(following["start"]))
        self.assertEqual(repair.parse_iso_ms(planned[0]["start"]), 100_000)
        self.assertIsNone(planned[-1]["end"])

    def test_icp_style_early_fast_covers_prefix_without_okx_api_pages(self) -> None:
        canonical = {"source": "okx", "marketSymbol": "ICP-USDT-SWAP", "priceFactor": 1.0}
        fast = {"source": "binance_spot", "marketSymbol": "ICPUSDT", "priceFactor": 1.0}
        existing = {"source": "binance", "marketSymbol": "ICPUSDT", "priceFactor": 1.0}
        active = {"source": "binance_spot", "marketSymbol": "ICPUSDT", "priceFactor": 1.0}
        planned = segments.plan_source_segments(
            canonical,
            300_000,
            existing,
            900_000,
            1_200_000,
            60_000,
            fast,
            100_000,
            active,
            100_000,
        )
        self.assertEqual([item["source"] for item in planned], ["binance_spot", "okx", "binance", "binance_spot"])
        self.assertEqual(repair.parse_iso_ms(planned[0]["start"]), 100_000)
        self.assertEqual(repair.parse_iso_ms(planned[0]["end"]), 300_000)
        for previous, following in zip(planned, planned[1:]):
            self.assertEqual(repair.parse_iso_ms(previous["end"]), repair.parse_iso_ms(following["start"]))
        prefix = segments.prefix_jobs(planned, "1m", 100_000, 840_000)
        api_jobs, deferred = segments.defer_archive_jobs(prefix, "1m")
        self.assertGreater(len(api_jobs), 0)
        self.assertGreater(len(deferred), 0)
        self.assertIn("okx", {job["source"] for job in prefix})

    def test_alias_normalization_scales_only_proven_raw_rows(self) -> None:
        rows = [candle(3_600, 10.0), candle(3_660, 0.01)]
        frame = {"marketSymbol": "1000PEPEUSDT"}
        reference = [candle(3_600, 0.01)]
        audit = segments.normalize_alias_rows(rows, frame, reference)
        self.assertAlmostEqual(float(rows[0]["close"]), 0.01)
        self.assertAlmostEqual(float(rows[1]["close"]), 0.01)
        self.assertEqual(audit, {"scaled": 1, "alreadyCanonical": 1, "unresolved": 0})
        second_audit = segments.normalize_alias_rows(rows, frame, reference)
        self.assertAlmostEqual(float(rows[0]["close"]), 0.01)
        self.assertEqual(second_audit, {"scaled": 0, "alreadyCanonical": 2, "unresolved": 0})

    def test_alias_normalization_unresolved_rows_block_frame_publication(self) -> None:
        start_ms = 3_600_000
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            history = root / "public" / "data" / "history" / "TEST"
            history.mkdir(parents=True)
            one_minute = history / "1m.json"
            original = json.dumps([candle(start_ms // 1000, 1_000_000.0)], separators=(",", ":"))
            one_minute.write_text(original, encoding="utf-8")
            (history / "1h.json").write_text(
                json.dumps([candle(start_ms // 1000, 0.01)], separators=(",", ":")),
                encoding="utf-8",
            )
            segment = {
                "source": "binance",
                "marketSymbol": "1000PEPEUSDT",
                "priceFactor": 0.001,
                "start": repair.iso_ms(start_ms),
                "end": None,
            }
            frame = {
                "file": "/data/history/TEST/1m.json",
                "count": 1,
                "start": repair.iso_ms(start_ms),
                "end": repair.iso_ms(start_ms),
                "requestedStart": repair.iso_ms(start_ms),
                "requestedEnd": repair.iso_ms(start_ms),
                "source": "binance",
                "marketSymbol": "1000PEPEUSDT",
                "priceFactor": 0.001,
                "sourceSegmentationVersion": segments.SEGMENTATION_VERSION,
                "sourceSegments": [segment],
            }
            record = {
                "source": "binance",
                "marketSymbol": "1000PEPEUSDT",
                "priceFactor": 0.001,
                "listingTime": repair.iso_ms(start_ms),
                "requestedEnd": repair.iso_ms(start_ms),
                "timeframes": {
                    "1m": frame,
                    "1h": {
                        "source": "binance",
                        "marketSymbol": "1000PEPEUSDT",
                        "start": repair.iso_ms(start_ms),
                    },
                },
            }
            with (
                patch.object(segments, "ROOT", root),
                patch.object(segments, "first_actual_candle_ms", return_value=start_ms),
            ):
                report = segments.migrate_frame(
                    "TEST", record, "1m", {}, {}, {}, 1, False, {},
                )
            self.assertEqual(report["status"], "normalization-unresolved")
            self.assertEqual(report["normalization"]["unresolved"], 1)
            self.assertEqual(one_minute.read_text(encoding="utf-8"), original)
            self.assertNotIn("segmentedBackfill", frame)

    def test_luna_never_inherits_lunc_history_contract(self) -> None:
        payload = {
            "symbols": [
                {"status": "TRADING", "quoteAsset": "USDT", "baseAsset": "LUNC", "symbol": "LUNCUSDT"},
                {"status": "BREAK", "quoteAsset": "USDT", "baseAsset": "LUNA", "symbol": "LUNAUSDT"},
            ]
        }
        with patch.object(segments.market, "get_json", return_value=payload):
            contracts = segments.binance_spot_contracts({})
        self.assertEqual(contracts["LUNA"]["marketSymbol"], "LUNAUSDT")
        self.assertFalse(contracts["LUNA"]["activeAtDiscovery"])
        self.assertNotEqual(contracts["LUNA"]["marketSymbol"], contracts["LUNC"]["marketSymbol"])
        self.assertEqual(segments.market.symbol_candidates("LUNA-USDT-SWAP", "okx"), ["LUNA-USDT-SWAP"])

    def test_luna_identity_era_rejects_prefork_same_ticker_history(self) -> None:
        cutoff = segments.asset_identity_not_before_ms("LUNA")
        self.assertIsNotNone(cutoff)
        old_luna = {
            "source": "binance_spot",
            "marketSymbol": "LUNAUSDT",
            "priceFactor": 1.0,
            "historyCandidate": True,
            "activeAtDiscovery": False,
        }
        lunc = {
            "source": "binance_spot",
            "marketSymbol": "LUNCUSDT",
            "priceFactor": 1.0,
            "historyCandidate": True,
            "activeAtDiscovery": True,
        }
        new_luna = {
            "source": "okx",
            "marketSymbol": "LUNA-USDT-SWAP",
            "priceFactor": 1.0,
            "historyCandidate": True,
            "activeAtDiscovery": True,
            "listingTimeMs": cutoff,
        }
        first_cache = {
            ("binance_spot", "LUNAUSDT"): cutoff - 365 * 86_400_000,
            ("binance_spot", "LUNCUSDT"): cutoff - 365 * 86_400_000,
            ("okx", "LUNA-USDT-SWAP"): cutoff + 13 * 3_600_000 + 56 * 60_000,
        }
        history, history_start, tail, tail_start = segments.choose_history_and_active_tail_contracts(
            "LUNA",
            None,
            None,
            {"LUNA": old_luna, "LUNC": lunc},
            {},
            first_cache,
            {"LUNA": [new_luna], "LUNC": [lunc]},
            new_luna,
        )
        self.assertEqual(history["source"], "okx")
        self.assertEqual(history_start, first_cache[("okx", "LUNA-USDT-SWAP")])
        self.assertEqual(tail["marketSymbol"], "LUNA-USDT-SWAP")
        self.assertEqual(tail_start, history_start)
        planned = segments.plan_source_segments(
            new_luna,
            tail_start,
            None,
            None,
            None,
            60_000,
            history,
            history_start,
            tail,
            tail_start,
        )
        self.assertEqual([item["marketSymbol"] for item in planned], ["LUNA-USDT-SWAP"])
        self.assertGreaterEqual(repair.parse_iso_ms(planned[0]["start"]), cutoff)

    def test_unconfigured_same_symbol_history_remains_eligible(self) -> None:
        self.assertTrue(segments.candidate_belongs_to_asset_era("TEST", 0))

    def test_live_okx_existing_contract_is_retained_as_tail(self) -> None:
        existing = {"source": "okx", "marketSymbol": "CORE-USDT-SWAP", "priceFactor": 1.0}
        okx = {
            "source": "okx",
            "marketSymbol": "CORE-USDT-SWAP",
            "priceFactor": 1.0,
            "activeAtDiscovery": True,
            "listingTimeMs": 50_000,
        }
        with patch.object(segments, "first_actual_candle_ms", return_value=60_000):
            history, history_start, tail, tail_start = segments.choose_history_and_active_tail_contracts(
                "CORE", existing, 120_000, {}, {}, {}, {"CORE": [okx]}
            )
        self.assertEqual(history, existing | {"activeAtDiscovery": True, "listingTimeMs": 50_000})
        self.assertEqual(history_start, 60_000)
        self.assertEqual(tail["source"], "okx")
        self.assertEqual(tail_start, 60_000)

    def test_stopped_existing_contract_can_switch_to_live_bybit_same_base(self) -> None:
        existing = {"source": "okx", "marketSymbol": "WAVES-USDT-SWAP", "priceFactor": 1.0}
        bybit = {
            "source": "bybit",
            "marketSymbol": "WAVESUSDT",
            "priceFactor": 1.0,
            "activeAtDiscovery": True,
            "listingTimeMs": 100_000,
        }
        with patch.object(segments, "first_actual_candle_ms", return_value=120_000):
            _, _, tail, tail_start = segments.choose_history_and_active_tail_contracts(
                "WAVES", existing, 60_000, {}, {}, {}, {"WAVES": [bybit]}
            )
        self.assertEqual(tail["source"], "bybit")
        self.assertEqual(tail["marketSymbol"], "WAVESUSDT")
        self.assertEqual(tail_start, 120_000)

    def test_live_canonical_okx_is_preferred_over_existing_alternate_tail(self) -> None:
        existing = {
            "source": "binance",
            "marketSymbol": "ZETAUSDT",
            "priceFactor": 1.0,
            "activeAtDiscovery": True,
        }
        canonical = {"source": "okx", "marketSymbol": "ZETA-USDT-SWAP", "priceFactor": 1.0}
        okx = {
            **canonical,
            "activeAtDiscovery": True,
            "listingTimeMs": 50_000,
        }
        first_cache = {("binance", "ZETAUSDT"): 100_000, ("okx", "ZETA-USDT-SWAP"): 60_000}
        _, _, tail, tail_start = segments.choose_history_and_active_tail_contracts(
            "ZETA",
            existing,
            120_000,
            {},
            {"ZETA": existing},
            first_cache,
            {"ZETA": [okx]},
            canonical,
        )
        self.assertEqual(tail["source"], "okx")
        self.assertEqual(tail["marketSymbol"], "ZETA-USDT-SWAP")
        self.assertEqual(tail_start, 60_000)

    def test_binance_wins_over_earlier_bybit_under_source_priority(self) -> None:
        binance = {
            "source": "binance",
            "marketSymbol": "TESTUSDT",
            "priceFactor": 1.0,
            "activeAtDiscovery": True,
        }
        bybit = {
            "source": "bybit",
            "marketSymbol": "TESTUSDT",
            "priceFactor": 1.0,
            "activeAtDiscovery": True,
            "listingTimeMs": 40_000,
        }
        first_cache = {("binance", "TESTUSDT"): 120_000, ("bybit", "TESTUSDT"): 60_000}
        history, history_start, _, _ = segments.choose_history_and_active_tail_contracts(
            "TEST", None, None, {}, {"TEST": binance}, first_cache, {"TEST": [bybit]}
        )
        self.assertEqual(history["source"], "binance")
        self.assertEqual(history_start, 120_000)

    def test_okx_and_bybit_first_boundaries_require_real_candles(self) -> None:
        okx = {
            "source": "okx",
            "marketSymbol": "CORE-USDT-SWAP",
            "priceFactor": 1.0,
            "listingTimeMs": 60_000,
        }
        bybit = {
            "source": "bybit",
            "marketSymbol": "WAVESUSDT",
            "priceFactor": 1.0,
            "listingTimeMs": 120_000,
        }
        responses = {
            "CORE-USDT-SWAP": [candle(180)],
            "WAVESUSDT": [candle(240)],
        }
        with patch.object(
            segments.builder,
            "fetch_chunk",
            side_effect=lambda source, symbol, timeframe, start, end, factor: (
                "probe",
                responses[symbol],
                None,
            ),
        ):
            cache = {}
            self.assertEqual(segments.first_actual_candle_ms(okx, cache), 180_000)
            self.assertEqual(segments.first_actual_candle_ms(bybit, cache), 240_000)

    def test_live_contract_discovery_is_exact_asset_and_preserves_quote_factor(self) -> None:
        okx_url = "https://www.okx.com/api/v5/public/instruments?instType=SWAP"
        bybit_url = "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000"
        spot_url = "https://api.bybit.com/v5/market/instruments-info?category=spot&limit=1000"
        cache = {
            okx_url: {
                "code": "0",
                "data": [
                    {"instType": "SWAP", "settleCcy": "USDT", "state": "live", "instId": "LUNA-USDT-SWAP", "listTime": "1000"},
                    {"instType": "SWAP", "settleCcy": "USDT", "state": "live", "instId": "LUNC-USDT-SWAP", "listTime": "1000"},
                    {"instType": "SWAP", "settleCcy": "USDT", "state": "live", "instId": "CORE-USDT-SWAP", "listTime": "1000"},
                ],
            },
            bybit_url: {
                "retCode": 0,
                "result": {
                    "category": "linear",
                    "list": [
                        {"quoteCoin": "USDT", "status": "Trading", "contractType": "LinearPerpetual", "baseCoin": "WAVES", "symbol": "WAVESUSDT", "launchTime": "2000"},
                        {"quoteCoin": "USDT", "status": "Trading", "contractType": "LinearPerpetual", "baseCoin": "1000PEPE", "symbol": "1000PEPEUSDT", "launchTime": "2000"},
                    ],
                },
            },
            spot_url: {"retCode": 0, "result": {"category": "spot", "list": []}},
        }
        contracts = segments.live_tail_contracts(cache)
        self.assertEqual(contracts["LUNA"][0]["marketSymbol"], "LUNA-USDT-SWAP")
        self.assertEqual(contracts["LUNC"][0]["marketSymbol"], "LUNC-USDT-SWAP")
        self.assertNotEqual(contracts["LUNA"][0]["marketSymbol"], contracts["LUNC"][0]["marketSymbol"])
        self.assertEqual(contracts["WAVES"][0]["source"], "bybit")
        pepe = next(item for item in contracts["PEPE"] if item["source"] == "bybit")
        self.assertEqual(pepe["priceFactor"], 0.001)

    def test_gap_repair_splits_jobs_at_source_boundary(self) -> None:
        frame = {
            "sourceSegments": [
                {"source": "okx", "marketSymbol": "T-USDT-SWAP", "priceFactor": 1.0, "start": repair.iso_ms(0), "end": repair.iso_ms(180_000)},
                {"source": "binance_spot", "marketSymbol": "TUSDT", "priceFactor": 1.0, "start": repair.iso_ms(180_000), "end": None},
            ]
        }
        jobs = repair.source_jobs_for_range(frame, "1m", 60_000, 300_000)
        self.assertEqual([job["source"] for job in jobs], ["okx", "binance_spot"])
        self.assertLess(int(jobs[0]["end"]), 180_000)
        self.assertEqual(int(jobs[1]["start"]), 180_000)

    def test_official_archive_ranges_are_deferred_from_api_prefix(self) -> None:
        cutoff = segments.OKX_ARCHIVE_START_MS
        jobs = [
            {"source": "binance_spot", "startMs": 0, "endMs": 60_000, "fetchEndMs": 60_000},
            {"source": "okx", "startMs": cutoff - 60_000, "endMs": cutoff + 60_000, "fetchEndMs": cutoff + 60_000},
            {"source": "bybit", "startMs": 0, "endMs": 60_000, "fetchEndMs": 60_000},
        ]
        api, deferred = segments.defer_archive_jobs(jobs, "1m")
        self.assertEqual([job["source"] for job in api], ["okx", "bybit"])
        self.assertEqual(int(api[0]["endMs"]), cutoff - 60_000)
        self.assertEqual({job["source"] for job in deferred}, {"binance_spot", "okx"})

    def test_cache_stats_hash_exact_planned_urls_without_network(self) -> None:
        jobs = [
            {
                "source": "okx",
                "marketSymbol": "UMA-USDT-SWAP",
                "priceFactor": 1.0,
                "startMs": 0,
                "endMs": 60_000,
                "fetchEndMs": 120_000,
            },
            {
                "source": "bybit",
                "marketSymbol": "UMAUSDT",
                "priceFactor": 1.0,
                "startMs": 120_000,
                "endMs": 180_000,
                "fetchEndMs": 180_000,
            },
        ]
        url = builder.history_query_url("okx", "UMA-USDT-SWAP", "1m", 0, 120_000)
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            (cache_root / f"{hashlib.sha256(url.encode('utf-8')).hexdigest()}.json").write_text(
                "{}", encoding="utf-8"
            )
            with patch.object(segments.market, "CACHE", cache_root):
                stats = segments.cache_stats_for_jobs(jobs, "1m")
        self.assertEqual(stats, {"cacheHits": 1, "networkMisses": 1})


class BinanceArchiveTests(unittest.TestCase):
    @staticmethod
    def make_zip(csv_text: str) -> bytes:
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("TEST-1m.csv", csv_text)
        return output.getvalue()

    @staticmethod
    def response(read_value: bytes | BaseException) -> object:
        class Response:
            def __enter__(self) -> "Response":
                return self

            def __exit__(self, *args: object) -> bool:
                return False

            def read(self) -> bytes:
                if isinstance(read_value, BaseException):
                    raise read_value
                return read_value

        return Response()

    def test_incomplete_read_retries_then_returns_only_complete_payload(self) -> None:
        partial = http.client.IncompleteRead(b"half", 8)
        with (
            patch.object(
                archives.urllib.request,
                "urlopen",
                side_effect=[self.response(partial), self.response(b"complete")],
            ) as opened,
            patch.object(archives.time, "sleep"),
        ):
            self.assertEqual(archives.request_bytes("https://data.binance.vision/test"), b"complete")
        self.assertEqual(opened.call_count, 2)

    def test_persistent_incomplete_read_is_wrapped_and_never_cached(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            partial_responses = [
                self.response(http.client.IncompleteRead(b"half", 8))
                for _ in range(3)
            ]
            with (
                patch.object(archives, "CACHE_ROOT", cache_root),
                patch.object(archives.urllib.request, "urlopen", side_effect=partial_responses) as opened,
                patch.object(archives.time, "sleep"),
                self.assertRaisesRegex(RuntimeError, "after retries"),
            ):
                archives.load_verified_archive("binance", "TESTUSDT", "1m", "2024-01")
            self.assertEqual(opened.call_count, 3)
            self.assertEqual(list(cache_root.rglob("*")), [])

    def test_archive_parser_handles_header_and_microsecond_timestamp(self) -> None:
        payload = self.make_zip(
            "open_time,open,high,low,close,volume\n"
            "1680000000000000,10,12,9,11,25\n"
        )
        parsed = archives.parse_archive(payload, 0.001)
        self.assertEqual(parsed[0]["time"], 1_680_000_000)
        self.assertEqual(parsed[0]["open"], 0.01)
        self.assertEqual(parsed[0]["volume"], 25.0)

    def test_archive_parser_rejects_invalid_time_and_ohlcv_rows(self) -> None:
        invalid_payloads = {
            "sub-millisecond timestamp": "1680000000000001,10,12,9,11,25\n",
            "wrong timeframe alignment": "1680000060000,10,12,9,11,25\n",
            "non-finite value": "1680000000000,10,nan,9,11,25\n",
            "non-positive price": "1680000000000,0,12,9,11,25\n",
            "negative volume": "1680000000000,10,12,9,11,-1\n",
            "invalid OHLC bounds": "1680000000000,10,9,8,11,25\n",
            "duplicate timestamp": (
                "1680000000000,10,12,9,11,25\n"
                "1680000000000,10,12,9,11,25\n"
            ),
        }
        for label, csv_text in invalid_payloads.items():
            with self.subTest(label=label), self.assertRaises(ValueError):
                archives.parse_archive(
                    self.make_zip(csv_text),
                    timeframe="5m" if label == "wrong timeframe alignment" else "1m",
                )

    def test_archive_unavailable_is_nonfatal_and_recorded(self) -> None:
        january = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        march = int(datetime(2024, 3, 1, tzinfo=timezone.utc).timestamp() * 1000)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "public" / "data" / "history" / "TEST" / "1m.json"
            path.parent.mkdir(parents=True)
            path.write_text(
                json.dumps([candle(january // 1000)], separators=(",", ":")),
                encoding="utf-8",
            )
            original = path.read_bytes()
            frame = {
                "file": "/data/history/TEST/1m.json",
                "requestedEnd": repair.iso_ms(march),
                "sourceSegments": [{
                    "source": "binance",
                    "marketSymbol": "TESTUSDT",
                    "priceFactor": 1.0,
                    "start": repair.iso_ms(january),
                    "end": repair.iso_ms(march),
                }],
            }
            with (
                patch.object(archives, "ROOT", root),
                patch.object(
                    archives,
                    "load_verified_archive",
                    side_effect=archives.ArchiveUnavailable("404 archive unavailable"),
                ),
            ):
                report = archives.backfill_frame(
                    "TEST", "1m", frame, workers=1, now_ms=march,
                )
            self.assertEqual(path.read_bytes(), original)
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["archivesUnavailable"], 2)
        self.assertEqual(report["errors"], [])

    def test_cli_fatal_report_exits_nonzero_without_index_publish(self) -> None:
        frame = {
            "requestedEnd": "2024-02-01T00:00:00+00:00",
            "sourceSegments": [],
        }
        index = {"symbols": {"TEST": {"timeframes": {"1m": frame}}}}
        writes: list[Path] = []

        def capture_write(path: Path, value: object) -> None:
            writes.append(path)

        with (
            patch.object(sys, "argv", ["backfill_binance_archives.py", "--timeframes", "1m"]),
            patch.object(archives, "read_json", return_value=index),
            patch.object(
                archives,
                "backfill_frame",
                return_value={
                    "base": "TEST",
                    "timeframe": "1m",
                    "status": "partial",
                    "archivesRequested": 1,
                    "archivesUnavailable": 0,
                    "added": 0,
                    "errors": [{"error": "fatal"}],
                },
            ),
            patch.object(archives, "write_json_atomic", side_effect=capture_write),
            patch("builtins.print"),
            self.assertRaises(SystemExit) as raised,
        ):
            archives.main()
        self.assertEqual(raised.exception.code, 1)
        self.assertNotIn(archives.INDEX_PATH, writes)
        self.assertIn(archives.REPORT_PATH, writes)

    def test_full_archive_months_excludes_current_partial_month(self) -> None:
        start = int(datetime(2024, 1, 15, tzinfo=timezone.utc).timestamp() * 1000)
        end = int(datetime(2024, 3, 20, tzinfo=timezone.utc).timestamp() * 1000)
        now = int(datetime(2024, 3, 21, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(archives.full_archive_months(start, end, now), ["2024-01", "2024-02"])

    def test_half_open_segment_end_does_not_plan_or_stage_next_month_boundary(self) -> None:
        january = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        february = int(datetime(2024, 2, 1, tzinfo=timezone.utc).timestamp() * 1000)
        march = int(datetime(2024, 3, 1, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(archives.full_archive_months(january, february, march), ["2024-01"])
        frame = {
            "requestedEnd": repair.iso_ms(march),
            "sourceSegments": [{
                "source": "binance_spot",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "start": repair.iso_ms(january),
                "end": repair.iso_ms(february),
            }],
        }
        jobs = archives.archive_jobs(frame, march)
        self.assertEqual([job["month"] for job in jobs], ["2024-01"])

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            with repair.stream_merge.candidate_store(path) as candidates:
                repair.stream_merge.stage_candidates(
                    candidates,
                    [candle((february - 60_000) // 1000), candle(february // 1000)],
                    [{"start": january, "end": february}],
                )
                times = [row[0] for row in candidates.execute("SELECT time FROM candidates ORDER BY time")]
        self.assertEqual(times, [(february - 60_000) // 1000])

    def test_repeated_source_month_combines_disjoint_clip_ranges(self) -> None:
        frame = {
            "timeframe": "1m",
            "requestedEnd": repair.iso_ms(int(datetime(2024, 2, 1, tzinfo=timezone.utc).timestamp() * 1000)),
            "sourceSegments": [
                {"source": "binance_spot", "marketSymbol": "TUSDT", "priceFactor": 1.0, "start": "2024-01-01T00:00:00+00:00", "end": "2024-01-10T00:00:00+00:00"},
                {"source": "okx", "marketSymbol": "T-USDT-SWAP", "priceFactor": 1.0, "start": "2024-01-10T00:00:00+00:00", "end": "2024-01-20T00:00:00+00:00"},
                {"source": "binance_spot", "marketSymbol": "TUSDT", "priceFactor": 1.0, "start": "2024-01-20T00:00:00+00:00", "end": None},
            ],
        }
        jobs = archives.archive_jobs(frame, int(datetime(2024, 3, 1, tzinfo=timezone.utc).timestamp() * 1000))
        january = next(job for job in jobs if job["month"] == "2024-01")
        self.assertEqual(len(january["clipRanges"]), 2)

    def test_open_tail_archive_clip_includes_requested_final_candle(self) -> None:
        requested = int(datetime(2024, 1, 31, 23, 59, tzinfo=timezone.utc).timestamp() * 1000)
        frame = {
            "timeframe": "1m",
            "requestedEnd": repair.iso_ms(requested),
            "sourceSegments": [{
                "source": "binance_spot",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "start": "2024-01-01T00:00:00+00:00",
                "end": None,
            }],
        }
        jobs = archives.archive_jobs(
            frame,
            int(datetime(2024, 3, 1, tzinfo=timezone.utc).timestamp() * 1000),
        )
        self.assertEqual([job["month"] for job in jobs], ["2024-01"])
        self.assertEqual(jobs[0]["clipRanges"], [{
            "start": int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000),
            "end": requested + 60_000,
        }])

    def test_terminal_evidence_bounds_open_archive_tail(self) -> None:
        january = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        terminal = int(datetime(2024, 2, 15, 12, 34, tzinfo=timezone.utc).timestamp() * 1000)
        snapshot = int(datetime(2026, 8, 1, tzinfo=timezone.utc).timestamp() * 1000)
        frame = {
            "timeframe": "1m",
            "requestedEnd": repair.iso_ms(snapshot),
            "sourceSegments": [{
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "start": repair.iso_ms(january),
                "end": None,
            }],
            "terminalBoundary": {
                "status": "terminal-detected",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "lastRealCandle": repair.iso_ms(terminal),
            },
        }
        jobs = archives.archive_jobs(frame, snapshot + 86_400_000)
        self.assertEqual(jobs[-1]["month"], "2024-02")
        self.assertEqual(jobs[-1]["clipRanges"], [{
            "start": january,
            "end": terminal + 60_000,
        }])


class TerminalFinalizationTests(unittest.TestCase):
    def test_stopped_market_converges_requested_end_to_proven_last_candle(self) -> None:
        frame = {
            "source": "binance_spot",
            "marketSymbol": "TESTUSDT",
            "requestedEnd": repair.iso_ms(600_000),
            "terminalCandidate": {
                "source": "binance_spot",
                "marketSymbol": "TESTUSDT",
                "activeAtDiscovery": False,
            },
            "sourceSegments": [
                {"source": "binance_spot", "marketSymbol": "TESTUSDT", "priceFactor": 1.0, "start": repair.iso_ms(0), "end": None}
            ],
        }
        evidence = {"status": "found", "url": "probe", "error": None, "lastCandleMs": 300_000}
        with patch.object(terminals, "probe_last_candle", return_value=evidence):
            report = terminals.finalize_frame("TEST", "1m", frame, True)
        self.assertEqual(report["status"], "terminal-detected")
        self.assertEqual(repair.parse_iso_ms(frame["requestedEnd"]), 300_000)
        self.assertEqual(repair.parse_iso_ms(frame["sourceSegments"][-1]["end"]), 360_000)


class GapRepairTests(unittest.TestCase):
    def test_continuity_audit_records_internal_leading_and_trailing(self) -> None:
        audit = repair.continuity_audit(
            [120_000, 180_000, 300_000],
            60_000,
            requested_start_ms=60_000,
            requested_end_ms=360_000,
        )
        self.assertEqual(audit["remainingGaps"], 1)
        self.assertEqual(audit["missingCandles"], 1)
        self.assertEqual(audit["leading"]["missingCandles"], 1)
        self.assertEqual(audit["trailing"]["missingCandles"], 1)

    def test_atomic_json_write_leaves_parseable_target(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            repair.write_json_atomic(path, [candle(60)])
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))[0]["time"], 60)
            self.assertEqual(list(path.parent.glob(f".{path.name}.*.tmp")), [])

    def test_repair_clips_endpoint_rows_to_requested_gap(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            temporary_root = Path(directory)
            target = temporary_root / "public" / "data" / "history" / "TEST" / "1m.json"
            target.parent.mkdir(parents=True)
            target.write_text(json.dumps([candle(60), candle(180)]), encoding="utf-8")
            frame = {
                "file": "/data/history/TEST/1m.json",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "requestedStart": "1970-01-01T00:01:00+00:00",
            }
            returned = [candle(0), candle(120), candle(240)]
            with (
                patch.object(repair, "ROOT", temporary_root),
                patch.object(builder, "fetch_chunk", return_value=("probe", returned, None)),
            ):
                report = repair.repair_frame(
                    "TEST",
                    "1m",
                    frame,
                    workers=1,
                    requested_end="1970-01-01T00:03:00+00:00",
                )
            saved = json.loads(target.read_text(encoding="utf-8"))
            self.assertEqual([row["time"] for row in saved], [60, 120, 180])
            self.assertEqual(report["status"], "complete")
            self.assertEqual(report["remainingGaps"], 0)


class TargetFourValidatorTests(unittest.TestCase):
    @staticmethod
    def frame_contract(
        *,
        requested_start: str = "1970-01-01T00:01:00+00:00",
        requested_end: str = "1970-01-01T00:03:00+00:00",
        market_symbol: str = "TESTUSDT",
        price_factor: float = 1.0,
    ) -> dict:
        return {
            "file": "/data/history/TEST/1m.json",
            "count": 3,
            "start": "1970-01-01T00:01:00+00:00",
            "end": "1970-01-01T00:03:00+00:00",
            "requestedStart": requested_start,
            "requestedEnd": requested_end,
            "source": "binance_spot",
            "marketSymbol": market_symbol,
            "priceFactor": price_factor,
            "sourceSegmentationVersion": 2,
            "sourceSegments": [
                {
                    "source": "binance_spot",
                    "marketSymbol": market_symbol,
                    "priceFactor": price_factor,
                    "start": "1970-01-01T00:01:00+00:00",
                    "end": None,
                }
            ],
            "terminalCandidate": {
                "source": "binance_spot",
                "marketSymbol": market_symbol,
                "activeAtDiscovery": True,
            },
            "coverageAudit": {
                "status": "complete",
                "remainingGaps": 0,
                "missingCandles": 0,
                "gapSamples": [],
                "leading": None,
                "trailing": None,
                "continuity": "continuous",
            },
        }

    def test_stream_parser_handles_items_across_small_chunks(self) -> None:
        rows = [candle(60), candle(120)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "tiny-chunks.json"
            path.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
            parsed = list(validator.iter_json_array(path, chunk_size=11))
        self.assertEqual(parsed, rows)

    def test_stream_validator_detects_gap_and_count_mismatch(self) -> None:
        start = 1_680_000_000
        rows = [candle(start), candle(start + 120)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "1m.json"
            path.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
            report, matched = validator.validate_candle_file(path, "1m", 3, {start})
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["gapCount"], 1)
        self.assertEqual(report["missingCandles"], 1)
        self.assertEqual(report["actualCount"], 2)
        self.assertIn(start, matched)

    def test_stream_validator_rejects_candle_outside_source_segments(self) -> None:
        start = 1_680_000_000
        rows = [candle(start), candle(start + 60)]
        source_segments = [
            {
                "source": "binance_spot",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "start": validator.iso_seconds(start + 60),
                "end": None,
            }
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "1m.json"
            path.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
            report, _ = validator.validate_candle_file(
                path,
                "1m",
                2,
                set(),
                {"status": "complete", "remainingGaps": 0, "missingCandles": 0},
                source_segments,
            )
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["segmentCoverageMissCount"], 1)

    def test_stream_validator_accepts_only_exactly_documented_source_gap(self) -> None:
        start = 1_680_000_000
        rows = [candle(start), candle(start + 120)]
        audit = {"status": "complete", "remainingGaps": 1, "missingCandles": 1}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "1m.json"
            path.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
            report, _ = validator.validate_candle_file(path, "1m", 2, set(), audit)
        self.assertEqual(report["status"], "passed")
        self.assertTrue(report["gapsDocumented"])

    def test_stream_validator_scans_every_adjacent_candle_for_price_unit_jumps(self) -> None:
        start = 1_680_000_000
        rows = [candle(start, 0.01), candle(start + 60, 10.0)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "1m.json"
            path.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
            report, _ = validator.validate_candle_file(path, "1m", 2, set())
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["adjacentPriceUnitAnomalyCount"], 1)
        self.assertIn("adjacent-price-unit-anomaly", {item["kind"] for item in report["samples"]})

    def test_source_contract_rejects_unresolved_normalization_audit(self) -> None:
        frame = self.frame_contract()
        frame["segmentedBackfill"] = {
            "status": "complete",
            "normalization": {"scaled": 10, "alreadyCanonical": 20, "unresolved": 1},
        }
        report = {
            "first": "1970-01-01T00:01:00+00:00",
            "last": "1970-01-01T00:03:00+00:00",
            "segmentCoverageMissCount": 0,
        }
        validation = validator.validate_source_segments(frame, "1m", report, 2)
        self.assertEqual(validation["status"], "failed")
        self.assertIn("alias-normalization-unresolved", {item["code"] for item in validation["issues"]})

    def test_coverage_contract_requires_exact_boundary_audit(self) -> None:
        frame = self.frame_contract(requested_start="1970-01-01T00:00:00+00:00")
        report = {
            "first": "1970-01-01T00:01:00+00:00",
            "last": "1970-01-01T00:03:00+00:00",
            "gapCount": 0,
            "missingCandles": 0,
            "observedGapSamples": [],
        }
        validation = validator.validate_coverage_contract(frame, "1m", report)
        self.assertEqual(validation["status"], "failed")
        self.assertIn("coverage-audit-leading", {item["code"] for item in validation["issues"]})

        frame["coverageAudit"]["leading"] = {
            "expectedAtOrBefore": "1970-01-01T00:00:00+00:00",
            "actualFirst": "1970-01-01T00:01:00+00:00",
            "missingCandles": 1,
        }
        frame["coverageAudit"]["continuity"] = "documented-source-gaps"
        validation = validator.validate_coverage_contract(frame, "1m", report)
        self.assertEqual(validation["status"], "passed")

    def test_coverage_contract_accepts_explicit_v13_derived_proof(self) -> None:
        frame = {
            "count": 3,
            "sourceSelection": "derived-1m-overlap-native-outside",
            "derivedFrom": {
                "inputInternalGaps": 0,
                "inputMissingMinutes": 0,
                "generatedBuckets": 3,
            },
            "segmentedBackfill": {"status": "complete"},
        }
        report = {"gapCount": 0, "missingCandles": 0}
        validation = validator.validate_coverage_contract(frame, "5m", report)
        self.assertEqual(validation["status"], "passed")
        self.assertEqual(validation["mode"], "derived-coverage-proof")

        frame["derivedFrom"]["generatedBuckets"] = 2
        rejected = validator.validate_coverage_contract(frame, "5m", report)
        self.assertEqual(rejected["status"], "failed")
        self.assertIn("coverage-audit-incomplete", {item["code"] for item in rejected["issues"]})

    def test_source_segments_reject_overlap_and_alias_unit_error(self) -> None:
        frame = self.frame_contract(market_symbol="1000PEPEUSDT", price_factor=1.0)
        frame["sourceSegments"].append(
            {
                "source": "bybit",
                "marketSymbol": "1000PEPEUSDT",
                "priceFactor": 1.0,
                "start": "1970-01-01T00:02:00+00:00",
                "end": None,
            }
        )
        report = {
            "first": "1970-01-01T00:01:00+00:00",
            "last": "1970-01-01T00:03:00+00:00",
            "segmentCoverageMissCount": 0,
        }
        validation = validator.validate_source_segments(frame, "1m", report, 2)
        codes = {item["code"] for item in validation["issues"]}
        self.assertEqual(validation["status"], "failed")
        self.assertIn("frame-price-factor", codes)
        self.assertIn("source-segment-price-factor", codes)
        self.assertIn("source-segments-open-middle", codes)

    def test_luna_asset_identity_validator_rejects_prefork_and_lunc(self) -> None:
        not_before = "2022-05-28T00:00:00+00:00"
        frame = {
            "requestedStart": not_before,
            "marketSymbol": "LUNA-USDT-SWAP",
            "assetIdentityEra": validator.asset_identity.metadata("LUNA"),
            "sourceSegments": [{
                "source": "okx",
                "marketSymbol": "LUNA-USDT-SWAP",
                "priceFactor": 1.0,
                "start": not_before,
                "end": None,
            }],
        }
        report = {"first": "2022-05-28T13:56:00+00:00"}
        self.assertEqual(
            validator.validate_asset_identity_era("LUNA", frame, report)["status"],
            "passed",
        )

        frame["requestedStart"] = "2020-08-21T00:00:00+00:00"
        frame["sourceSegments"][0]["start"] = "2020-08-21T00:00:00+00:00"
        frame["sourceSegments"][0]["marketSymbol"] = "LUNCUSDT"
        rejected = validator.validate_asset_identity_era(
            "LUNA", frame, {"first": "2020-08-21T00:00:00+00:00"}
        )
        codes = {item["code"] for item in rejected["issues"]}
        self.assertEqual(rejected["status"], "failed")
        self.assertIn("asset-identity-era-boundary", codes)
        self.assertIn("asset-identity-era-segment", codes)
        self.assertIn("asset-identity-forbidden-market", codes)

    def test_identity_rule_without_era_boundary_keeps_only_forbidden_guard(self) -> None:
        frame = {
            "requestedStart": "2020-01-01T00:00:00+00:00",
            "marketSymbol": "BCH-USDT-SWAP",
            "assetIdentityEra": validator.asset_identity.metadata("BCH"),
            "sourceSegments": [{
                "source": "binance",
                "marketSymbol": "BCHUSDT",
                "priceFactor": 1.0,
                "start": "2020-01-01T00:00:00+00:00",
                "end": None,
            }],
        }
        accepted = validator.validate_asset_identity_era(
            "BCH", frame, {"first": "2020-01-01T00:00:00+00:00"}
        )
        self.assertEqual(accepted["status"], "passed")

        frame["marketSymbol"] = "BSVUSDT"
        rejected = validator.validate_asset_identity_era(
            "BCH", frame, {"first": "2020-01-01T00:00:00+00:00"}
        )
        self.assertEqual(rejected["status"], "failed")
        self.assertIn(
            "asset-identity-forbidden-market",
            {item["code"] for item in rejected["issues"]},
        )

    def test_endpoint_policy_accepts_current_and_proven_terminal(self) -> None:
        frame = self.frame_contract()
        symbol = {"historyEndMode": "latest-snapshot", "requestedEnd": "1970-01-01T00:04:00+00:00"}
        report = {"last": "1970-01-01T00:03:00+00:00"}
        current = validator.validate_endpoint_policy(frame, symbol, "1m", report)
        self.assertEqual(current["status"], "passed")
        self.assertEqual(current["classification"], "latest-snapshot")

        frame["requestedEnd"] = "1970-01-01T00:00:00+00:00"
        frame["end"] = "1970-01-01T00:00:00+00:00"
        frame["sourceSegments"][-1]["end"] = "1970-01-01T00:01:00+00:00"
        frame["terminalBoundary"] = {
            "status": "terminal-detected",
            "source": "binance_spot",
            "marketSymbol": "TESTUSDT",
            "requestedSnapshot": "1970-01-01T00:03:00+00:00",
            "lastRealCandle": "1970-01-01T00:00:00+00:00",
            "lagCandles": 3,
            "evidenceUrl": "https://example.invalid/evidence",
            "checkedAt": "2026-01-01T00:00:00+00:00",
        }
        terminal_symbol = {"historyEndMode": "latest-snapshot", "requestedEnd": "1970-01-01T00:04:00+00:00"}
        terminal_report = {"last": "1970-01-01T00:00:00+00:00"}
        rejected = validator.validate_endpoint_policy(frame, terminal_symbol, "1m", terminal_report)
        self.assertEqual(rejected["status"], "failed")
        self.assertIn("terminal-lag", {item["code"] for item in rejected["issues"]})

        frame["terminalBoundary"]["requestedSnapshot"] = "1970-01-01T00:03:00+00:00"
        frame["terminalBoundary"]["lastRealCandle"] = "1969-12-31T23:59:00+00:00"
        frame["terminalBoundary"]["lagCandles"] = 4
        frame["requestedEnd"] = "1969-12-31T23:59:00+00:00"
        frame["sourceSegments"][-1]["end"] = "1970-01-01T00:00:00+00:00"
        terminal_report["last"] = "1969-12-31T23:59:00+00:00"
        accepted = validator.validate_endpoint_policy(frame, terminal_symbol, "1m", terminal_report)
        self.assertEqual(accepted["status"], "passed")

    def test_current_endpoint_allows_only_evidenced_one_to_three_bar_publication_delay(self) -> None:
        frame = self.frame_contract()
        frame["terminalBoundary"] = {
            "status": "current",
            "source": "binance_spot",
            "marketSymbol": "TESTUSDT",
            "requestedSnapshot": "1970-01-01T00:03:00+00:00",
            "lastRealCandle": "1970-01-01T00:01:00+00:00",
            "lagCandles": 2,
            "evidenceUrl": "https://example.invalid/evidence",
            "checkedAt": "2026-01-01T00:00:00+00:00",
        }
        symbol = {"historyEndMode": "latest-snapshot", "requestedEnd": "1970-01-01T00:04:00+00:00"}
        delayed = validator.validate_endpoint_policy(
            frame,
            symbol,
            "1m",
            {"last": "1970-01-01T00:01:00+00:00"},
        )
        self.assertEqual(delayed["status"], "passed")

        frame["terminalBoundary"].update(
            lastRealCandle="1969-12-31T23:59:00+00:00",
            lagCandles=4,
        )
        too_stale = validator.validate_endpoint_policy(
            frame,
            symbol,
            "1m",
            {"last": "1969-12-31T23:59:00+00:00"},
        )
        self.assertEqual(too_stale["status"], "failed")
        codes = {item["code"] for item in too_stale["issues"]}
        self.assertIn("snapshot-evidence-lag", codes)
        self.assertIn("snapshot-actual-end", codes)

    def test_stream_validator_rejects_truncated_json(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broken.json"
            path.write_text('[{"time":60', encoding="utf-8")
            report, _ = validator.validate_candle_file(path, "1m", 1, set())
        self.assertEqual(report["status"], "failed")
        self.assertIn("parseError", report)


if __name__ == "__main__":
    unittest.main()
