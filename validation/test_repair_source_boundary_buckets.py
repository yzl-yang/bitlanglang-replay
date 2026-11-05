from __future__ import annotations

import copy
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import repair_source_boundary_buckets as fallback
import validate_target4_data as target4


BASE = 86_400


def candle(timestamp: int, price: float, volume: float = 1.0) -> dict[str, int | float]:
    return {
        "time": timestamp,
        "open": price,
        "high": price + 2.0,
        "low": price - 1.0,
        "close": price + 1.0,
        "volume": volume,
    }


def workbook_time(timestamp: int) -> str:
    value = datetime.fromtimestamp(timestamp, timezone.utc) + timedelta(hours=8)
    return value.replace(tzinfo=None).isoformat(sep=" ")


def trade(
    trade_id: int,
    entry: int,
    exit_: int,
    *,
    entry_price: float = 16.0,
    exit_price: float = 17.0,
    market_source: str = "wrong-trade-source",
) -> dict[str, object]:
    return {
        "id": trade_id,
        "baseSymbol": "TEST",
        "entryTime": workbook_time(entry),
        "exitTime": workbook_time(exit_),
        "entryPrice": entry_price,
        "exitPrice": exit_price,
        "marketStatus": "available",
        "marketSource": market_source,
        "marketSymbol": "WRONGUSDT",
    }


def write_boundary_fixture(
    root: Path,
    trades: list[dict[str, object]],
    *,
    target_rows: list[dict[str, int | float]] | None = None,
) -> tuple[Path, Path, Path]:
    history_root = root / "history"
    symbol_root = history_root / "TEST"
    symbol_root.mkdir(parents=True)
    source_rows = [candle(BASE + index * 60, 10.0 + index) for index in range(15)]
    rows = target_rows or [candle(BASE, 10.0), candle(BASE + 600, 20.0)]
    source_path = symbol_root / "1m.json"
    target_path = symbol_root / "5m.json"
    source_path.write_text(json.dumps(source_rows, separators=(",", ":")), encoding="utf-8")
    target_path.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
    source_frame = {
        "file": "/data/history/TEST/1m.json",
        "count": len(source_rows),
        "start": fallback.utc_iso(BASE),
        "end": fallback.utc_iso(BASE + 14 * 60),
        "requestedStart": fallback.utc_iso(BASE),
        "requestedEnd": fallback.utc_iso(BASE + 14 * 60),
        "source": "bybit",
        "marketSymbol": "TESTBUSDT",
        "priceFactor": 1.0,
        "sourceSegmentationVersion": 5,
        "sourceSegments": [
            {
                "origin": "archive",
                "source": "binance",
                "marketSymbol": "TESTAUSDT",
                "priceFactor": 1.0,
                "start": fallback.utc_iso(BASE),
                "end": fallback.utc_iso(BASE + 7 * 60),
            },
            {
                "origin": "api",
                "source": "bybit",
                "marketSymbol": "TESTBUSDT",
                "priceFactor": 1.0,
                "start": fallback.utc_iso(BASE + 7 * 60),
                "end": None,
            },
        ],
    }
    target_frame = {
        "file": "/data/history/TEST/5m.json",
        "count": len(rows),
        "start": fallback.utc_iso(int(rows[0]["time"])),
        "end": fallback.utc_iso(int(rows[-1]["time"])),
        "requestedStart": fallback.utc_iso(BASE),
        "requestedEnd": fallback.utc_iso(BASE + 600),
        "source": "bybit",
        "marketSymbol": "TESTBUSDT",
        "priceFactor": 1.0,
        "sourceSegmentationVersion": 5,
        "sourceSegments": [
            {
                "origin": "derived-1m",
                "sourceTimeframe": "1m",
                "source": "binance",
                "marketSymbol": "TESTAUSDT",
                "priceFactor": 1.0,
                "start": fallback.utc_iso(BASE),
                "end": fallback.utc_iso(BASE + 300),
            },
            {
                "origin": "derived-1m",
                "sourceTimeframe": "1m",
                "source": "bybit",
                "marketSymbol": "TESTBUSDT",
                "priceFactor": 1.0,
                "start": fallback.utc_iso(BASE + 600),
                "end": fallback.utc_iso(BASE + 900),
            },
        ],
        "coverageAudit": {
            "status": "complete",
            "remainingGaps": 1,
            "missingCandles": 1,
            "gapSamples": [],
            "leading": None,
            "trailing": None,
            "continuity": "documented-source-gaps",
        },
        "derivationVersion": 5,
        "derivedFrom": {
            "timeframe": "1m",
            "algorithm": "utc-complete-or-proven-edge-partial-1m-ohlcv-v5",
            "mergePolicy": "derived-replaces-1m-envelope-native-retained-outside-v1",
            "skippedBuckets": {"sourceBoundaryOrUnmapped": 1},
        },
    }
    index = {
        "version": "history-v1",
        "sourceSegmentationVersion": 5,
        "symbols": {
            "TEST": {
                "source": "bybit",
                "marketSymbol": "TESTBUSDT",
                "requestedStart": fallback.utc_iso(BASE),
                "requestedEnd": fallback.utc_iso(BASE + 900),
                "historyEndMode": "latest-snapshot",
                "timeframes": {"1m": source_frame, "5m": target_frame},
            }
        },
    }
    index_path = history_root / "index.json"
    index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")
    mvp_path = root / "mvp.json"
    mvp_path.write_text(json.dumps({"trades": trades}, separators=(",", ":")), encoding="utf-8")
    return index_path, history_root, mvp_path


def native_payload(source: str, row: dict[str, int | float]) -> object:
    raw = [[
        int(row["time"]) * 1000,
        row["open"], row["high"], row["low"], row["close"], row["volume"],
    ]]
    if source == "binance":
        return raw
    if source == "bybit":
        return {"retCode": 0, "retMsg": "OK", "result": {"list": raw}}
    raise AssertionError(f"unsupported test source {source}")


def cached_fetch_for(row_for_source):
    def fetch(
        source: str,
        symbol: str,
        timeframe: str,
        start_ms: int,
        end_ms: int,
        factor: float,
    ):
        row = row_for_source(source, start_ms // 1000)
        url = fallback.builder.history_query_url(source, symbol, timeframe, start_ms, end_ms)
        payload = native_payload(source, row) if row is not None else (
            [] if source == "binance" else {"retCode": 0, "retMsg": "OK", "result": {"list": []}}
        )
        fallback.market.write_cache_atomic(fallback.market.cache_key(url), payload)
        return url, ([] if row is None else [row]), None
    return fetch


def transaction_target(
    target: Path,
    stage: Path,
    backup: Path,
    original: bytes,
    staged: bytes,
) -> dict[str, object]:
    return {
        "target": str(target),
        "stage": str(stage),
        "backup": str(backup),
        "originalByteLength": len(original),
        "originalSha256": fallback.sha256_bytes(original),
        "stageByteLength": len(staged),
        "stageSha256": fallback.sha256_bytes(staged),
    }


def successful_fetch(
    source: str,
    symbol: str,
    timeframe: str,
    start_ms: int,
    end_ms: int,
    factor: float,
) -> tuple[str, list[dict[str, int | float]], None]:
    del factor
    bucket = start_ms // 1000
    row = {
        "time": bucket,
        "open": 15.0,
        "high": 21.0,
        "low": 14.0,
        "close": 20.0,
        "volume": 10.0,
    }
    url = fallback.builder.history_query_url(source, symbol, timeframe, start_ms, end_ms)
    fallback.market.write_cache_atomic(fallback.market.cache_key(url), native_payload(source, row))
    return url, [row], None


class SourceBoundaryFallbackTests(unittest.TestCase):
    def setUp(self) -> None:
        self._cache_temporary = tempfile.TemporaryDirectory()
        self._cache_patch = mock.patch.object(
            fallback.market,
            "CACHE",
            Path(self._cache_temporary.name) / "market-cache",
        )
        self._cache_patch.start()

    def tearDown(self) -> None:
        self._cache_patch.stop()
        self._cache_temporary.cleanup()

    def test_discovery_deduplicates_event_bucket_and_uses_event_minute_provenance(self) -> None:
        events = [
            trade(1, BASE + 6 * 60, BASE + 6 * 60, market_source="not-real"),
            trade(2, BASE + 6 * 60, BASE + 6 * 60, market_source="also-not-real"),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            report = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="scan",
                timeframes={"5m"},
            )
            self.assertEqual(report["status"], "scan-complete")
            self.assertEqual(report["plannedBuckets"], 1)
            self.assertEqual(report["requiredEventBuckets"], 1)

            index = fallback.read_json(index_path)
            discovery = fallback.discover(index, events, history_root, timeframes={"5m"})
            plan = discovery["plans"][0]
            self.assertEqual(len(plan["events"]), 4)
            self.assertEqual(
                [(item.source, item.market_symbol) for item in plan["contracts"]],
                [("binance", "TESTAUSDT")],
            )

    def test_existing_normal_event_bucket_is_not_misreported_as_missing_boundary(self) -> None:
        events = [trade(1, BASE + 60, BASE + 2 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(
                Path(temporary), events
            )
            discovery = fallback.discover(
                fallback.read_json(index_path),
                events,
                history_root,
                timeframes={"5m"},
            )
            self.assertEqual(discovery["failures"], [])
            self.assertEqual(len(discovery["plans"]), 1)
            self.assertFalse(discovery["plans"][0]["requiredEventBucket"])
            self.assertEqual(discovery["plans"][0]["timeSeconds"], BASE + 300)

            report = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="scan",
                timeframes={"5m"},
            )
            self.assertEqual(report["status"], "scan-complete")
            self.assertEqual(report["discoveryFailures"], [])
            self.assertEqual(report["plannedBuckets"], 1)
            self.assertEqual(report["requiredEventBuckets"], 0)

    def test_same_bucket_events_from_two_sources_reject_ambiguous_native_candles(self) -> None:
        # Only the Binance candle is near the workbook average.  Price
        # proximity must not choose between two different strict venue candles.
        events = [trade(1, BASE + 6 * 60, BASE + 8 * 60, entry_price=14.5, exit_price=14.5)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, _ = write_boundary_fixture(Path(temporary), events)
            discovery = fallback.discover(
                fallback.read_json(index_path), events, history_root, timeframes={"5m"}
            )
            plan = discovery["plans"][0]
            self.assertEqual({item.source for item in plan["contracts"]}, {"binance", "bybit"})

            conflicting_fetch = cached_fetch_for(
                lambda source, timestamp: {
                    "time": timestamp,
                    "open": 15.0 if source == "binance" else 17.0,
                    "high": 18.0 if source == "binance" else 21.0,
                    "low": 14.0 if source == "binance" else 16.0,
                    "close": 17.0 if source == "binance" else 20.0,
                    "volume": 10.0,
                }
            )
            result = fallback.fetch_plan(plan, conflicting_fetch)
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["error"], "ambiguous-event-provenance-native-candles")
            attempts = result["record"]["attempts"]
            self.assertTrue(attempts[0]["nearAllEventPrices"])
            self.assertFalse(attempts[1]["nearAllEventPrices"])

    def test_required_multi_source_empty_or_failed_candidate_is_hard_failure(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 8 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, _ = write_boundary_fixture(Path(temporary), events)
            plan = fallback.discover(
                fallback.read_json(index_path), events, history_root, timeframes={"5m"}
            )["plans"][0]
            valid_row = lambda source, timestamp: {
                "time": timestamp,
                "open": 15.0 if source == "binance" else 17.0,
                "high": 21.0,
                "low": 14.0 if source == "binance" else 16.0,
                "close": 20.0,
                "volume": 10.0,
            }

            one_empty = fallback.fetch_plan(
                plan,
                cached_fetch_for(
                    lambda source, timestamp: None
                    if source == "bybit"
                    else valid_row(source, timestamp)
                ),
            )
            self.assertEqual(one_empty["status"], "failed")
            self.assertEqual(one_empty["error"], "mixed-empty-and-native-candidate-set")

            cached_valid = cached_fetch_for(valid_row)

            def one_failed(source, symbol, timeframe, start, end, factor):
                if source == "bybit":
                    return (
                        fallback.builder.history_query_url(
                            source, symbol, timeframe, start, end
                        ),
                        [],
                        "network exhausted",
                    )
                return cached_valid(source, symbol, timeframe, start, end, factor)

            failed = fallback.fetch_plan(plan, one_failed)
            self.assertEqual(failed["status"], "failed")
            self.assertEqual(failed["error"], "fetch-error")

    def test_identical_native_candles_make_multi_source_event_choice_deterministic(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 8 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, _ = write_boundary_fixture(Path(temporary), events)
            plan = fallback.discover(
                fallback.read_json(index_path), events, history_root, timeframes={"5m"}
            )["plans"][0]

            identical_fetch = cached_fetch_for(
                lambda source, timestamp: {
                    "time": timestamp, "open": 15.0, "high": 21.0,
                    "low": 14.0, "close": 20.0, "volume": 10.0,
                }
            )
            result = fallback.fetch_plan(plan, identical_fetch)
            self.assertEqual(result["status"], "filled")
            self.assertEqual(result["record"]["source"], "binance")

    def test_single_source_far_average_price_fills_and_diagnostics_remain_audited(self) -> None:
        # A 30% distance mirrors the real RSR statement anomaly: aggregate
        # entry/exit averages are not point prices at the recorded minute.
        events = [
            trade(
                23,
                BASE + 6 * 60,
                BASE + 6 * 60,
                entry_price=30.0,
                exit_price=30.0,
            )
        ]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(
                Path(temporary), events
            )
            applied = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=successful_fetch,
            )
            self.assertEqual(applied["status"], "complete")
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            record = frame["sourceBoundaryFallback"]["buckets"][0]
            attempt = record["attempts"][0]
            self.assertEqual(record["status"], "filled")
            self.assertFalse(attempt["coversAllEventPrices"])
            self.assertFalse(attempt["nearAllEventPrices"])
            self.assertTrue(
                abs(float(attempt["maxEventPriceDistance"]) - 0.3) < 1e-12
            )

            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json",
                frames["1m"],
                {"5m": [record]},
            )
            rows = fallback.read_json(history_root / "TEST" / "5m.json")
            expected = target4.expected_events(events)[("TEST", "5m")]
            valid = target4.validate_source_boundary_fallback(
                frame, "5m", {BASE + 300: rows[1]}, proofs, expected
            )
            self.assertEqual(valid["status"], "passed", valid["issues"])

            forged = json.loads(json.dumps(frame))
            forged_attempt = forged["sourceBoundaryFallback"]["buckets"][0][
                "attempts"
            ][0]
            forged_attempt["maxEventPriceDistance"] = 0.0
            rejected = target4.validate_source_boundary_fallback(
                forged, "5m", {BASE + 300: rows[1]}, proofs, expected
            )
            self.assertIn(
                "fallback-attempt-event-price-distance",
                {item["code"] for item in rejected["issues"]},
            )

    def test_filled_validator_cannot_hide_a_conflicting_candidate_as_failed(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 8 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            identical_fetch = cached_fetch_for(
                lambda source, timestamp: {
                    "time": timestamp,
                    "open": 15.0,
                    "high": 21.0,
                    "low": 14.0,
                    "close": 20.0,
                    "volume": 10.0,
                }
            )
            applied = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=identical_fetch,
            )
            self.assertEqual(applied["status"], "complete")
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            records = frame["sourceBoundaryFallback"]["buckets"]
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json", frames["1m"], {"5m": records}
            )
            rows = fallback.read_json(history_root / "TEST" / "5m.json")
            expected = target4.expected_events(events)[("TEST", "5m")]

            forged = json.loads(json.dumps(frame))
            second = forged["sourceBoundaryFallback"]["buckets"][0]["attempts"][1]
            second.update(status="failed", error="forged conflict skip", failureCode="fetch-error")
            bad = target4.validate_source_boundary_fallback(
                forged, "5m", {BASE + 300: rows[1]}, proofs, expected
            )
            self.assertIn(
                "fallback-filled-incomplete-attempt-set",
                {item["code"] for item in bad["issues"]},
            )

    def test_validator_rejects_different_native_hashes_across_event_provenances(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 8 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            identical_fetch = cached_fetch_for(
                lambda source, timestamp: {
                    "time": timestamp,
                    "open": 15.0,
                    "high": 21.0,
                    "low": 14.0,
                    "close": 20.0,
                    "volume": 10.0,
                }
            )
            applied = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=identical_fetch,
            )
            self.assertEqual(applied["status"], "complete")
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            record = frame["sourceBoundaryFallback"]["buckets"][0]
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json", frames["1m"], {"5m": [record]}
            )
            rows = fallback.read_json(history_root / "TEST" / "5m.json")
            expected = target4.expected_events(events)[("TEST", "5m")]

            forged = json.loads(json.dumps(frame))
            forged_record = forged["sourceBoundaryFallback"]["buckets"][0]
            second = forged_record["attempts"][1]
            second_contract = fallback.Contract(
                str(second["source"]),
                str(second["marketSymbol"]),
                float(second["priceFactor"]),
            )
            different = {
                "time": BASE + 300,
                "open": 17.0,
                "high": 21.0,
                "low": 16.0,
                "close": 20.0,
                "volume": 10.0,
            }
            second_url = fallback.canonical_native_url(
                second_contract, "5m", BASE + 300
            )
            fallback.market.write_cache_atomic(
                fallback.market.cache_key(second_url),
                native_payload(second_contract.source, different),
            )
            evidence, replayed = fallback.replay_raw_cache(
                second_contract, "5m", BASE + 300
            )
            second["rawCacheEvidence"] = evidence
            second["candleSha256"] = fallback.candle_sha256(replayed[0])
            forged_record["rawCacheEvidenceSet"][1] = evidence

            rejected = target4.validate_source_boundary_fallback(
                forged, "5m", {BASE + 300: rows[1]}, proofs, expected
            )
            self.assertIn(
                "fallback-ambiguous-event-sources",
                {item["code"] for item in rejected["issues"]},
            )

    def test_optional_candidate_order_is_a_strict_empty_only_prefix(self) -> None:
        valid_rows = {
            "binance": {
                "time": BASE + 300,
                "open": 15,
                "high": 18,
                "low": 14,
                "close": 17,
                "volume": 10,
            },
            "bybit": {
                "time": BASE + 300,
                "open": 17,
                "high": 21,
                "low": 16,
                "close": 20,
                "volume": 10,
            },
        }
        failed_rows = {
            "binance": {
                "time": BASE + 300,
                "open": 16,
                "high": 18,
                "low": 14,
                "close": 17,
                "volume": 10,
            },
            "bybit": {
                "time": BASE + 300,
                "open": 17,
                "high": 21,
                "low": 16,
                "close": 20,
                "volume": 1,
            },
        }
        scenarios = {
            "valid-first": (
                lambda source: valid_rows[source],
                "filled",
                ["binance"],
                ["accepted"],
            ),
            "failed-first": (
                lambda source: failed_rows["binance"] if source == "binance" else valid_rows[source],
                "documented-unresolved",
                ["binance"],
                ["failed"],
            ),
            "empty-first-valid-second": (
                lambda source: None if source == "binance" else valid_rows[source],
                "filled",
                ["binance", "bybit"],
                ["empty", "accepted"],
            ),
            "empty-first-failed-second": (
                lambda source: None if source == "binance" else failed_rows[source],
                "documented-unresolved",
                ["binance", "bybit"],
                ["empty", "failed"],
            ),
            "all-empty": (
                lambda source: None,
                "documented-unavailable",
                ["binance", "bybit"],
                ["empty", "empty"],
            ),
        }

        for name, (row_for_source, expected_status, expected_calls, expected_attempts) in scenarios.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                index_path, history_root, mvp_path = write_boundary_fixture(
                    Path(temporary), []
                )
                calls = []

                def tracked_row(source, timestamp):
                    del timestamp
                    calls.append(source)
                    row = row_for_source(source)
                    return None if row is None else dict(row)

                applied = fallback.execute(
                    index_path=index_path,
                    history_root=history_root,
                    mvp_path=mvp_path,
                    mode="apply",
                    timeframes={"5m"},
                    fetcher=cached_fetch_for(tracked_row),
                )
                self.assertEqual(applied["status"], "complete")
                index = fallback.read_json(index_path)
                frames = index["symbols"]["TEST"]["timeframes"]
                frame = frames["5m"]
                record = frame["sourceBoundaryFallback"]["buckets"][0]
                self.assertEqual(record["status"], expected_status)
                self.assertEqual(calls, expected_calls)
                self.assertEqual(
                    [attempt["status"] for attempt in record["attempts"]],
                    expected_attempts,
                )
                proofs = fallback.audit_recorded_buckets(
                    history_root / "TEST" / "1m.json",
                    frames["1m"],
                    {"5m": [record]},
                )
                matched = {}
                if expected_status == "filled":
                    inserted = next(
                        row
                        for row in fallback.read_json(history_root / "TEST" / "5m.json")
                        if int(row["time"]) == BASE + 300
                    )
                    matched[BASE + 300] = inserted
                validated = target4.validate_source_boundary_fallback(
                    frame, "5m", matched, proofs, []
                )
                self.assertEqual(
                    validated["status"], "passed", validated["issues"]
                )

    def test_optional_exact_okx_instrument_unavailable_falls_through_with_receipt(self) -> None:
        """A retired OKX instrument may fall through only with its exact code."""

        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, _mvp_path = write_boundary_fixture(Path(temporary), [])
            plan = fallback.discover(
                fallback.read_json(index_path), [], history_root, timeframes={"5m"}
            )["plans"][0]

            def retired_then_valid(
                source: str,
                symbol: str,
                timeframe: str,
                start_ms: int,
                end_ms: int,
                factor: float,
            ):
                url = fallback.builder.history_query_url(
                    source, symbol, timeframe, start_ms, end_ms
                )
                if source == "binance":
                    return (
                        url,
                        [],
                        "invalid candle payload: OKX candle request failed: code='51001' "
                        'msg="Instrument ID, Instrument ID code, or Spread ID doesn\'t exist."',
                    )
                row = {
                    "time": start_ms // 1000,
                    "open": 15.0,
                    "high": 21.0,
                    "low": 14.0,
                    "close": 20.0,
                    "volume": 10.0,
                }
                fallback.market.write_cache_atomic(
                    fallback.market.cache_key(url), native_payload(source, row)
                )
                return url, [row], None

            result = fallback.fetch_plan(plan, retired_then_valid)
            self.assertEqual(result["status"], "filled")
            self.assertEqual(
                [attempt["status"] for attempt in result["record"]["attempts"]],
                ["failed", "accepted"],
            )
            self.assertEqual(
                result["record"]["attempts"][0]["failureCode"], "fetch-error"
            )
            self.assertIn("51001", result["record"]["attempts"][0]["error"])

    def test_legacy_optional_post_selection_attempts_migrate_metadata_only(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(
                Path(temporary), []
            )
            initial_index = fallback.read_json(index_path)
            original_plan = fallback.discover(
                initial_index, [], history_root, timeframes={"5m"}
            )["plans"][0]
            first_fetch = cached_fetch_for(
                lambda source, timestamp: {
                    "time": timestamp,
                    "open": 15,
                    "high": 18,
                    "low": 14,
                    "close": 17,
                    "volume": 10,
                }
            )
            applied = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=first_fetch,
            )
            self.assertEqual(applied["status"], "complete")

            index = fallback.read_json(index_path)
            frame = index["symbols"]["TEST"]["timeframes"]["5m"]
            record = frame["sourceBoundaryFallback"]["buckets"][0]
            second_contract = original_plan["contracts"][1]
            second_row = {
                "time": BASE + 300,
                "open": 17,
                "high": 21,
                "low": 16,
                "close": 20,
                "volume": 10,
            }
            second_url = fallback.canonical_native_url(
                second_contract, "5m", BASE + 300
            )
            fallback.market.write_cache_atomic(
                fallback.market.cache_key(second_url),
                native_payload(second_contract.source, second_row),
            )
            second_attempt, second_candle, second_error = fallback._strict_native_response(
                second_contract,
                "5m",
                BASE + 300,
                original_plan["audit"],
                (second_url, [second_row], None),
            )
            self.assertIsNone(second_error)
            self.assertIsNotNone(second_candle)
            self.assertEqual(second_attempt["status"], "valid")
            record["attempts"].append(second_attempt)
            record["evidenceUrls"].append(second_attempt["evidenceUrl"])
            record["rawCacheEvidenceSet"].append(second_attempt["rawCacheEvidence"])
            original_attempts = json.loads(json.dumps(record["attempts"]))
            fallback.atomic_write(index_path, index)

            history_path = history_root / "TEST" / "5m.json"
            history_before = history_path.read_bytes()
            index_before = index_path.read_bytes()
            scan = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="scan",
                timeframes={"5m"},
            )
            self.assertEqual(scan["status"], "scan-complete")
            self.assertEqual(scan["metadataMigrationCandidates"], 1)
            dry_run = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="fetch-dry-run",
                timeframes={"5m"},
            )
            self.assertEqual(dry_run["status"], "verified-dry-run")
            self.assertEqual(dry_run["metadataMigrationBuckets"], 1)
            self.assertEqual(index_path.read_bytes(), index_before)
            self.assertEqual(history_path.read_bytes(), history_before)

            migrated = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
            )
            self.assertEqual(migrated["status"], "complete")
            self.assertEqual(migrated["metadataMigrationBuckets"], 1)
            self.assertEqual(history_path.read_bytes(), history_before)
            migrated_index = fallback.read_json(index_path)
            frames = migrated_index["symbols"]["TEST"]["timeframes"]
            migrated_frame = frames["5m"]
            migrated_record = migrated_frame["sourceBoundaryFallback"]["buckets"][0]
            self.assertEqual(migrated_record["attempts"], original_attempts)
            self.assertEqual(
                migrated_record["evidenceUrls"],
                [attempt["evidenceUrl"] for attempt in original_attempts],
            )
            self.assertEqual(
                migrated_record["rawCacheEvidenceSet"],
                [attempt["rawCacheEvidence"] for attempt in original_attempts],
            )
            self.assertEqual(
                migrated_record["selectionPolicy"],
                fallback.LEGACY_OPTIONAL_ATTEMPT_POLICY,
            )
            migration = migrated_record["policyMigration"]
            self.assertEqual(migration["version"], 1)
            self.assertEqual(migration["attemptCount"], 2)
            self.assertEqual(migration["fromPolicy"], fallback.OPTIONAL_SELECTION_POLICY)
            self.assertEqual(migration["toPolicy"], fallback.LEGACY_OPTIONAL_ATTEMPT_POLICY)
            self.assertEqual(
                migration["attemptsSha256"],
                fallback.sha256_bytes(fallback.json_bytes(original_attempts)),
            )
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json",
                frames["1m"],
                {"5m": [migrated_record]},
            )
            inserted = next(
                row
                for row in fallback.read_json(history_path)
                if int(row["time"]) == BASE + 300
            )
            validated = target4.validate_source_boundary_fallback(
                migrated_frame, "5m", {BASE + 300: inserted}, proofs, []
            )
            self.assertEqual(validated["status"], "passed", validated["issues"])

            forged = json.loads(json.dumps(migrated_frame))
            forged["sourceBoundaryFallback"]["buckets"][0]["policyMigration"][
                "attemptCount"
            ] = 1
            rejected = target4.validate_source_boundary_fallback(
                forged, "5m", {BASE + 300: inserted}, proofs, []
            )
            self.assertIn(
                "fallback-policy-migration",
                {item["code"] for item in rejected["issues"]},
            )
            forged_hash = json.loads(json.dumps(migrated_frame))
            forged_hash["sourceBoundaryFallback"]["buckets"][0][
                "policyMigration"
            ]["attemptsSha256"] = "0" * 64
            rejected = target4.validate_source_boundary_fallback(
                forged_hash, "5m", {BASE + 300: inserted}, proofs, []
            )
            self.assertIn(
                "fallback-policy-migration",
                {item["code"] for item in rejected["issues"]},
            )
            forged_attempt = json.loads(json.dumps(migrated_frame))
            forged_attempt["sourceBoundaryFallback"]["buckets"][0]["attempts"][1][
                "unverifiedDiagnostic"
            ] = True
            rejected = target4.validate_source_boundary_fallback(
                forged_attempt, "5m", {BASE + 300: inserted}, proofs, []
            )
            rejected_codes = {item["code"] for item in rejected["issues"]}
            self.assertIn("fallback-attempt-strict-object", rejected_codes)
            self.assertIn("fallback-policy-migration", rejected_codes)
            forged_migration_field = json.loads(json.dumps(migrated_frame))
            forged_migration_field["sourceBoundaryFallback"]["buckets"][0][
                "policyMigration"
            ]["unknownField"] = True
            rejected = target4.validate_source_boundary_fallback(
                forged_migration_field, "5m", {BASE + 300: inserted}, proofs, []
            )
            self.assertIn(
                "fallback-policy-migration",
                {item["code"] for item in rejected["issues"]},
            )

    def test_legacy_optional_metadata_migration_rejects_unsafe_first_attempt(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(
                Path(temporary), []
            )
            original_plan = fallback.discover(
                fallback.read_json(index_path), [], history_root, timeframes={"5m"}
            )["plans"][0]
            fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=cached_fetch_for(
                    lambda source, timestamp: {
                        "time": timestamp,
                        "open": 15,
                        "high": 18,
                        "low": 14,
                        "close": 17,
                        "volume": 10,
                    }
                ),
            )
            index = fallback.read_json(index_path)
            frame = index["symbols"]["TEST"]["timeframes"]["5m"]
            record = frame["sourceBoundaryFallback"]["buckets"][0]
            second_contract = original_plan["contracts"][1]
            second_row = {
                "time": BASE + 300,
                "open": 17,
                "high": 21,
                "low": 16,
                "close": 20,
                "volume": 10,
            }
            second_url = fallback.canonical_native_url(second_contract, "5m", BASE + 300)
            fallback.market.write_cache_atomic(
                fallback.market.cache_key(second_url),
                native_payload(second_contract.source, second_row),
            )
            second_attempt, _, error = fallback._strict_native_response(
                second_contract,
                "5m",
                BASE + 300,
                original_plan["audit"],
                (second_url, [second_row], None),
            )
            self.assertIsNone(error)
            record["attempts"].append(second_attempt)
            record["evidenceUrls"].append(second_attempt["evidenceUrl"])
            record["rawCacheEvidenceSet"].append(second_attempt["rawCacheEvidence"])
            fallback.atomic_write(index_path, index)
            migration_plan = fallback.discover(
                fallback.read_json(index_path), [], history_root, timeframes={"5m"}
            )["metadataMigrations"][0]
            unsafe_cases = []
            first_status = copy.deepcopy(migration_plan)
            first_status["record"]["attempts"][0]["status"] = "valid"
            unsafe_cases.append(first_status)
            second_accepted = copy.deepcopy(migration_plan)
            second_accepted["record"]["attempts"][1]["status"] = "accepted"
            unsafe_cases.append(second_accepted)
            wrong_segment = copy.deepcopy(migration_plan)
            exact_segment = next(
                segment
                for segment in wrong_segment["sourceSegments"]
                if segment.get("origin") == fallback.FALLBACK_ORIGIN
            )
            exact_segment["source"] = "bybit"
            exact_segment["marketSymbol"] = "TESTBUSDT"
            unsafe_cases.append(wrong_segment)
            for unsafe in unsafe_cases:
                self.assertEqual(
                    fallback.migrate_optional_filled_metadata(unsafe)["status"],
                    "failed",
                )
            record["candleSha256"] = "0" * 64
            fallback.atomic_write(index_path, index)
            before = index_path.read_bytes()
            rejected = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="fetch-dry-run",
                timeframes={"5m"},
            )
            self.assertEqual(rejected["status"], "failed")
            self.assertEqual(rejected["failedBuckets"], 1)
            self.assertIn("published candle", rejected["failures"][0]["error"])
            self.assertEqual(index_path.read_bytes(), before)

    def test_documented_unresolved_strict_failures_replay_without_frame_issues(self) -> None:
        valid_rows = {
            "binance": {
                "time": BASE + 300,
                "open": 15,
                "high": 18,
                "low": 14,
                "close": 17,
                "volume": 10,
            },
            "bybit": {
                "time": BASE + 300,
                "open": 17,
                "high": 21,
                "low": 16,
                "close": 20,
                "volume": 10,
            },
        }
        failed_rows = {
            "same-source-price-coverage": (
                "binance",
                {
                    "time": BASE + 300,
                    "open": 15,
                    "high": 17,
                    "low": 14,
                    "close": 17,
                    "volume": 10,
                },
            ),
            "same-source-open-mismatch": (
                "binance",
                {
                    "time": BASE + 300,
                    "open": 16,
                    "high": 18,
                    "low": 14,
                    "close": 17,
                    "volume": 10,
                },
            ),
            "same-source-volume-coverage": (
                "binance",
                {
                    "time": BASE + 300,
                    "open": 15,
                    "high": 18,
                    "low": 14,
                    "close": 17,
                    "volume": 1,
                },
            ),
        }

        for failure_code, (failed_source, failed_row) in failed_rows.items():
            with self.subTest(failure_code=failure_code), tempfile.TemporaryDirectory() as temporary:
                index_path, history_root, mvp_path = write_boundary_fixture(
                    Path(temporary), []
                )

                def row_for_source(source, timestamp):
                    del timestamp
                    return dict(
                        failed_row if source == failed_source else valid_rows[source]
                    )

                applied = fallback.execute(
                    index_path=index_path,
                    history_root=history_root,
                    mvp_path=mvp_path,
                    mode="apply",
                    timeframes={"5m"},
                    fetcher=cached_fetch_for(row_for_source),
                )
                self.assertEqual(applied["status"], "complete")
                self.assertEqual(applied["documentedUnresolvedBuckets"], 1)
                index = fallback.read_json(index_path)
                frames = index["symbols"]["TEST"]["timeframes"]
                frame = frames["5m"]
                record = frame["sourceBoundaryFallback"]["buckets"][0]
                failed_attempt = next(
                    attempt
                    for attempt in record["attempts"]
                    if attempt.get("status") == "failed"
                )
                self.assertEqual(failed_attempt["failureCode"], failure_code)
                proofs = fallback.audit_recorded_buckets(
                    history_root / "TEST" / "1m.json",
                    frames["1m"],
                    {"5m": [record]},
                )
                result = target4.validate_source_boundary_fallback(
                    frame, "5m", {}, proofs, []
                )
                self.assertEqual(result["status"], "passed", result["issues"])

                wrong_code = json.loads(json.dumps(frame))
                forged_failed = next(
                    attempt
                    for attempt in wrong_code["sourceBoundaryFallback"]["buckets"][0]["attempts"]
                    if attempt.get("status") == "failed"
                )
                forged_failed["failureCode"] = "forged-failure-code"
                rejected = target4.validate_source_boundary_fallback(
                    wrong_code, "5m", {}, proofs, []
                )
                self.assertIn(
                    "fallback-attempt-strict-failure-code",
                    {item["code"] for item in rejected["issues"]},
                )

                wrong_error = json.loads(json.dumps(frame))
                forged_failed = next(
                    attempt
                    for attempt in wrong_error["sourceBoundaryFallback"]["buckets"][0]["attempts"]
                    if attempt.get("status") == "failed"
                )
                forged_failed["error"] += " (forged)"
                rejected = target4.validate_source_boundary_fallback(
                    wrong_error, "5m", {}, proofs, []
                )
                self.assertIn(
                    "fallback-attempt-strict-error",
                    {item["code"] for item in rejected["issues"]},
                )

                unknown_field = json.loads(json.dumps(frame))
                forged_failed = next(
                    attempt
                    for attempt in unknown_field["sourceBoundaryFallback"]["buckets"][0]["attempts"]
                    if attempt.get("status") == "failed"
                )
                forged_failed["unverifiedDiagnostic"] = True
                rejected = target4.validate_source_boundary_fallback(
                    unknown_field, "5m", {}, proofs, []
                )
                self.assertIn(
                    "fallback-attempt-strict-object",
                    {item["code"] for item in rejected["issues"]},
                )

    def test_documented_unresolved_rejects_changed_cache_diagnostics_and_candidates(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(
                Path(temporary), []
            )
            rows_by_source = {
                "binance": {
                    "time": BASE + 300,
                    "open": 16,
                    "high": 18,
                    "low": 14,
                    "close": 17,
                    "volume": 10,
                },
                "bybit": {
                    "time": BASE + 300,
                    "open": 17,
                    "high": 21,
                    "low": 16,
                    "close": 20,
                    "volume": 10,
                },
            }
            applied = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=cached_fetch_for(
                    lambda source, timestamp: dict(rows_by_source[source])
                ),
            )
            self.assertEqual(applied["status"], "complete")
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            record = frame["sourceBoundaryFallback"]["buckets"][0]
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json",
                frames["1m"],
                {"5m": [record]},
            )

            diagnostic = json.loads(json.dumps(frame))
            failed_attempt = next(
                attempt
                for attempt in diagnostic["sourceBoundaryFallback"]["buckets"][0]["attempts"]
                if attempt.get("status") == "failed"
            )
            failed_attempt["unitRatioToObserved1m"] = 123.0
            rejected = target4.validate_source_boundary_fallback(
                diagnostic, "5m", {}, proofs, []
            )
            self.assertIn(
                "fallback-attempt-strict-unit-ratio",
                {item["code"] for item in rejected["issues"]},
            )

            missing = json.loads(json.dumps(frame))
            missing_record = missing["sourceBoundaryFallback"]["buckets"][0]
            missing_record["candidateContracts"].pop()
            missing_record["attempts"].pop()
            missing_record["evidenceUrls"].pop()
            missing_record["rawCacheEvidenceSet"].pop()
            rejected = target4.validate_source_boundary_fallback(
                missing, "5m", {}, proofs, []
            )
            self.assertIn(
                "fallback-candidate-proof-order",
                {item["code"] for item in rejected["issues"]},
            )

            cache_passes = json.loads(json.dumps(frame))
            cache_record = cache_passes["sourceBoundaryFallback"]["buckets"][0]
            failed_index = next(
                index
                for index, attempt in enumerate(cache_record["attempts"])
                if attempt.get("status") == "failed"
            )
            failed_attempt = cache_record["attempts"][failed_index]
            contract = fallback.Contract(
                str(failed_attempt["source"]),
                str(failed_attempt["marketSymbol"]),
                float(failed_attempt["priceFactor"]),
            )
            now_valid = {
                "time": BASE + 300,
                "open": 15,
                "high": 18,
                "low": 14,
                "close": 17,
                "volume": 10,
            }
            url = fallback.canonical_native_url(contract, "5m", BASE + 300)
            fallback.market.write_cache_atomic(
                fallback.market.cache_key(url),
                native_payload(contract.source, now_valid),
            )
            evidence, _ = fallback.replay_raw_cache(contract, "5m", BASE + 300)
            failed_attempt["rawCacheEvidence"] = evidence
            cache_record["rawCacheEvidenceSet"][failed_index] = evidence
            rejected = target4.validate_source_boundary_fallback(
                cache_passes, "5m", {}, proofs, []
            )
            self.assertIn(
                "fallback-attempt-strict-status",
                {item["code"] for item in rejected["issues"]},
            )

    def test_strict_fetch_rejects_bad_timestamp_row_count_unit_and_transport(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, _ = write_boundary_fixture(Path(temporary), events)
            plan = fallback.discover(
                fallback.read_json(index_path), events, history_root, timeframes={"5m"}
            )["plans"][0]
            bucket = int(plan["timeSeconds"])
            def raw_case(rows, error=None):
                def fetch(source, symbol, timeframe, start, end, factor):
                    del factor
                    url = fallback.builder.history_query_url(source, symbol, timeframe, start, end)
                    if error is None:
                        payload = [] if not rows else [
                            [row["time"] * 1000, row["open"], row["high"], row["low"], row["close"], row["volume"]]
                            for row in rows
                        ]
                        fallback.market.write_cache_atomic(fallback.market.cache_key(url), payload)
                    return url, rows, error
                return fetch

            cases = [
                ("raw-cache-evidence-invalid", raw_case([candle(bucket + 300, 15.0)])),
                ("raw-cache-evidence-invalid", raw_case([candle(bucket, 15.0), candle(bucket + 300, 16.0)])),
                ("same-source-price-coverage", raw_case([candle(bucket, 15_000.0)])),
                ("fetch-error", raw_case([], "network exhausted")),
            ]
            for expected, fetcher in cases:
                with self.subTest(expected=expected):
                    result = fallback.fetch_plan(plan, fetcher)
                    self.assertEqual(result["status"], "failed")
                    self.assertEqual(result["error"], expected)

    def test_fetch_dry_run_fills_verified_plan_without_mutating_files(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            target_path = history_root / "TEST" / "5m.json"
            original_index = index_path.read_bytes()
            original_target = target_path.read_bytes()
            report = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="fetch-dry-run",
                timeframes={"5m"},
                fetcher=successful_fetch,
            )
            self.assertEqual(report["status"], "verified-dry-run")
            self.assertEqual(report["filledBuckets"], 1)
            self.assertEqual(index_path.read_bytes(), original_index)
            self.assertEqual(target_path.read_bytes(), original_target)
            self.assertEqual(list(target_path.parent.glob("*.stage")), [])

    def test_apply_inserts_one_native_candle_segment_and_metadata(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            report = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=successful_fetch,
            )
            self.assertEqual(report["status"], "complete")
            rows = fallback.read_json(history_root / "TEST" / "5m.json")
            self.assertEqual([row["time"] for row in rows], [BASE, BASE + 300, BASE + 600])
            frame = fallback.read_json(index_path)["symbols"]["TEST"]["timeframes"]["5m"]
            metadata = frame["sourceBoundaryFallback"]
            self.assertEqual(metadata["version"], fallback.FALLBACK_VERSION)
            self.assertEqual(metadata["filledBuckets"], 1)
            record = metadata["buckets"][0]
            self.assertEqual(record["status"], "filled")
            self.assertEqual(record["source"], "binance")
            self.assertTrue(record["evidenceUrl"].startswith("https://"))
            self.assertEqual(len(record["candleSha256"]), 64)
            inserted = [
                item for item in frame["sourceSegments"] if item.get("origin") == fallback.FALLBACK_ORIGIN
            ]
            self.assertEqual(len(inserted), 1)
            self.assertEqual(inserted[0]["start"], fallback.utc_iso(BASE + 300))
            self.assertEqual(frame["coverageAudit"]["remainingGaps"], 0)
            self.assertEqual(frame["coverageAudit"]["continuity"], "continuous")

    def test_optional_successful_empty_responses_are_documented_without_candle(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), [])
            target_path = history_root / "TEST" / "5m.json"
            original_target = target_path.read_bytes()

            empty_fetch = cached_fetch_for(lambda source, timestamp: None)

            report = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=empty_fetch,
            )
            self.assertEqual(report["status"], "complete")
            self.assertEqual(report["documentedUnavailableBuckets"], 1)
            self.assertEqual(target_path.read_bytes(), original_target)
            frame = fallback.read_json(index_path)["symbols"]["TEST"]["timeframes"]["5m"]
            record = frame["sourceBoundaryFallback"]["buckets"][0]
            self.assertEqual(record["status"], "documented-unavailable")
            self.assertFalse(record["requiredEventBucket"])
            self.assertTrue(all(item["status"] == "empty" for item in record["attempts"]))

    def test_failed_fetch_and_transaction_interruption_leave_originals_byte_identical(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            target_path = history_root / "TEST" / "5m.json"
            original_index = index_path.read_bytes()
            original_target = target_path.read_bytes()

            failed = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=lambda source, symbol, timeframe, start, end, factor: (
                    fallback.builder.history_query_url(source, symbol, timeframe, start, end),
                    [],
                    "network failed",
                ),
            )
            self.assertEqual(failed["status"], "failed")
            self.assertEqual(index_path.read_bytes(), original_index)
            self.assertEqual(target_path.read_bytes(), original_target)

            with self.assertRaisesRegex(RuntimeError, "injected fallback transaction interruption"):
                fallback.execute(
                    index_path=index_path,
                    history_root=history_root,
                    mvp_path=mvp_path,
                    mode="apply",
                    timeframes={"5m"},
                    fetcher=successful_fetch,
                    fault_after_targets=1,
                )
            self.assertEqual(index_path.read_bytes(), original_index)
            self.assertEqual(target_path.read_bytes(), original_target)
            self.assertEqual(
                list(index_path.parent.glob("*.source-boundary-fallback.transaction.json")), []
            )

    def test_listing_first_day_partial_event_is_eligible_for_native_daily_candle(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            history_root = root / "history"
            symbol_root = history_root / "TEST"
            symbol_root.mkdir(parents=True)
            first = BASE + 9 * 3600
            source_rows = [candle(first + index * 60, 10.0) for index in range(15 * 60)]
            (symbol_root / "1m.json").write_text(json.dumps(source_rows, separators=(",", ":")), encoding="utf-8")
            (symbol_root / "1d.json").write_text(json.dumps([candle(BASE + 86_400, 12.0)], separators=(",", ":")), encoding="utf-8")
            source_frame = {
                "file": "/data/history/TEST/1m.json",
                "count": len(source_rows),
                "start": fallback.utc_iso(first),
                "end": fallback.utc_iso(int(source_rows[-1]["time"])),
                "requestedStart": fallback.utc_iso(first),
                "requestedEnd": fallback.utc_iso(int(source_rows[-1]["time"])),
                "source": "binance",
                "marketSymbol": "TESTAUSDT",
                "priceFactor": 1.0,
                "sourceSegmentationVersion": 5,
                "sourceSegments": [{
                    "source": "binance", "marketSymbol": "TESTAUSDT", "priceFactor": 1.0,
                    "start": fallback.utc_iso(first), "end": None,
                }],
            }
            target_frame = {
                "file": "/data/history/TEST/1d.json",
                "count": 1,
                "start": fallback.utc_iso(BASE + 86_400),
                "end": fallback.utc_iso(BASE + 86_400),
                "requestedStart": fallback.utc_iso(BASE),
                "requestedEnd": fallback.utc_iso(BASE + 86_400),
                "source": "binance", "marketSymbol": "TESTAUSDT", "priceFactor": 1.0,
                "sourceSegmentationVersion": 5,
                "sourceSegments": [{
                    "origin": "derived-1m", "sourceTimeframe": "1m", "source": "binance",
                    "marketSymbol": "TESTAUSDT", "priceFactor": 1.0,
                    "start": fallback.utc_iso(BASE + 86_400), "end": fallback.utc_iso(BASE + 2 * 86_400),
                }],
                "derivationVersion": 5,
                "derivedFrom": {
                    "timeframe": "1m",
                    "algorithm": "utc-complete-or-proven-edge-partial-1m-ohlcv-v5",
                    "mergePolicy": "derived-replaces-1m-envelope-native-retained-outside-v1",
                    "skippedBuckets": {"partialBucket": 1},
                },
            }
            index = {
                "sourceSegmentationVersion": 5,
                "symbols": {"TEST": {"timeframes": {"1m": source_frame, "1d": target_frame}}},
            }
            index_path = history_root / "index.json"
            index_path.write_text(json.dumps(index, separators=(",", ":")), encoding="utf-8")
            events = [trade(1, first + 60, first + 120, entry_price=10.0, exit_price=10.0)]
            discovery = fallback.discover(index, events, history_root, timeframes={"1d"})
            self.assertEqual(discovery["failures"], [])
            self.assertEqual(len(discovery["plans"]), 1)
            self.assertEqual(discovery["plans"][0]["reason"], "listing-first-day-partial")

            partial = {
                "time": BASE,
                "open": source_rows[0]["open"],
                "high": max(float(row["high"]) for row in source_rows),
                "low": min(float(row["low"]) for row in source_rows),
                "close": source_rows[-1]["close"],
                "volume": sum(float(row["volume"]) for row in source_rows),
            }
            (symbol_root / "1d.json").write_text(
                json.dumps(
                    [partial, candle(BASE + 86_400, 12.0)],
                    separators=(",", ":"),
                ),
                encoding="utf-8",
            )
            target_frame.update(
                count=2,
                start=fallback.utc_iso(BASE),
                sourceSelection="derived-1m-overlap-native-outside",
            )
            target_frame["sourceSegments"].insert(
                0,
                {
                    "origin": "derived-1m",
                    "sourceTimeframe": "1m",
                    "source": "binance",
                    "marketSymbol": "TESTAUSDT",
                    "priceFactor": 1.0,
                    "start": fallback.utc_iso(BASE),
                    "end": fallback.utc_iso(BASE + 86_400),
                    "bucketCoverage": "partial-leading",
                    "actualFirstMinute": fallback.utc_iso(first),
                },
            )
            target_frame["derivedFrom"].update(
                inputStart=fallback.utc_iso(first),
                partialLeadingBuckets=1,
            )
            existing = fallback.discover(index, events, history_root, timeframes={"1d"})
            self.assertEqual(existing["failures"], [])
            self.assertEqual(existing["plans"], [])
            self.assertEqual(
                existing["existingVerified"][0]["status"],
                "existing-derived-partial-leading",
            )

            corrupt = json.loads(json.dumps(index))
            corrupt_segment = corrupt["symbols"]["TEST"]["timeframes"]["1d"]["sourceSegments"][0]
            corrupt_segment["actualFirstMinute"] = fallback.utc_iso(first + 60)
            rejected = fallback.discover(
                corrupt, events, history_root, timeframes={"1d"}
            )
            self.assertIn(
                "untracked-preexisting-eligible-candle",
                {failure.get("error") for failure in rejected["failures"]},
            )

    def test_validator_proof_rescans_actual_source_boundary(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, _ = write_boundary_fixture(Path(temporary), [])
            index = fallback.read_json(index_path)
            source_frame = index["symbols"]["TEST"]["timeframes"]["1m"]
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json",
                source_frame,
                {"5m": [{"time": fallback.utc_iso(BASE + 300)}]},
            )
            proof = proofs[("5m", BASE + 300)]
            self.assertTrue(proof["present"])
            self.assertTrue(proof["sourceBoundaryOrUnmapped"])
            self.assertEqual({item["source"] for item in proof["contracts"]}, {"binance", "bybit"})

            complete_set = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json",
                source_frame,
                {"5m": [{"time": fallback.utc_iso(BASE)}]},
            )
            self.assertIn(("5m", BASE), complete_set)
            self.assertIn(("5m", BASE + 300), complete_set)
            self.assertTrue(complete_set[("5m", BASE + 300)]["sourceBoundaryOrUnmapped"])

    def test_target4_validator_accepts_only_hash_segment_and_1m_provenance_backed_record(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            applied = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=successful_fetch,
            )
            self.assertEqual(applied["status"], "complete")
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            records = frame["sourceBoundaryFallback"]["buckets"]
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json", frames["1m"], {"5m": records}
            )
            added = fallback.read_json(history_root / "TEST" / "5m.json")[1]
            expected = target4.expected_events(events)[("TEST", "5m")]
            result = target4.validate_source_boundary_fallback(
                frame,
                "5m",
                {BASE + 300: added},
                proofs,
                expected,
            )
            self.assertEqual(result["status"], "passed", result["issues"])

            corrupt = json.loads(json.dumps(frame))
            corrupt["sourceBoundaryFallback"]["buckets"][0]["candleSha256"] = "0" * 64
            bad = target4.validate_source_boundary_fallback(
                corrupt, "5m", {BASE + 300: added}, proofs, expected
            )
            self.assertIn("fallback-candle-hash", {item["code"] for item in bad["issues"]})

            wrong_source = json.loads(json.dumps(frame))
            wrong_source["sourceBoundaryFallback"]["buckets"][0]["source"] = "trade-market-source"
            bad = target4.validate_source_boundary_fallback(
                wrong_source, "5m", {BASE + 300: added}, proofs, expected
            )
            self.assertIn("fallback-selected-contract", {item["code"] for item in bad["issues"]})

            wrong_location = json.loads(json.dumps(frame))
            wrong_location["sourceBoundaryFallback"]["buckets"][0]["time"] = fallback.utc_iso(BASE)
            bad = target4.validate_source_boundary_fallback(
                wrong_location, "5m", {BASE: fallback.read_json(history_root / "TEST" / "5m.json")[0]}, proofs, []
            )
            self.assertIn("fallback-proof-missing", {item["code"] for item in bad["issues"]})

            extra_segment = json.loads(json.dumps(frame))
            extra_segment["sourceSegments"].append({
                "origin": fallback.FALLBACK_ORIGIN,
                "sourceTimeframe": "5m",
                "source": "bybit",
                "marketSymbol": "TESTBUSDT",
                "priceFactor": 1.0,
                "start": fallback.utc_iso(BASE + 900),
                "end": fallback.utc_iso(BASE + 1200),
            })
            bad = target4.validate_source_boundary_fallback(
                extra_segment, "5m", {BASE + 300: added}, proofs, expected
            )
            self.assertIn("fallback-segment-record-set", {item["code"] for item in bad["issues"]})

    def test_target4_validator_accepts_proven_optional_unavailable_but_not_required(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), [])

            empty_fetch = cached_fetch_for(lambda source, timestamp: None)

            fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=empty_fetch,
            )
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            records = frame["sourceBoundaryFallback"]["buckets"]
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json", frames["1m"], {"5m": records}
            )
            result = target4.validate_source_boundary_fallback(frame, "5m", {}, proofs, [])
            self.assertEqual(result["status"], "passed", result["issues"])

            empty_attempt = records[0]["attempts"][0]
            empty_contract = fallback.Contract(
                str(empty_attempt["source"]),
                str(empty_attempt["marketSymbol"]),
                float(empty_attempt["priceFactor"]),
            )
            empty_url = fallback.canonical_native_url(empty_contract, "5m", BASE + 300)
            fallback.market.write_cache_atomic(
                fallback.market.cache_key(empty_url),
                native_payload(
                    empty_contract.source,
                    {
                        "time": BASE + 300,
                        "open": 15,
                        "high": 21,
                        "low": 14,
                        "close": 20,
                        "volume": 10,
                    },
                ),
            )
            changed_empty = target4.validate_source_boundary_fallback(frame, "5m", {}, proofs, [])
            self.assertIn(
                "fallback-attempt-raw-cache",
                {item["code"] for item in changed_empty["issues"]},
            )

            corrupt = json.loads(json.dumps(frame))
            record = corrupt["sourceBoundaryFallback"]["buckets"][0]
            record["requiredEventBucket"] = True
            record["events"] = [{
                "tradeId": 1,
                "event": "entry",
                "eventTime": workbook_time(BASE + 6 * 60),
                "expectedEventMinute": fallback.utc_iso(BASE + 6 * 60),
                "price": 16.0,
                "provenance": {"source": "binance", "marketSymbol": "TESTAUSDT", "priceFactor": 1.0},
            }]
            record["eventIds"] = [1]
            bad = target4.validate_source_boundary_fallback(corrupt, "5m", {}, proofs, [])
            self.assertIn("fallback-required-unavailable", {item["code"] for item in bad["issues"]})

    def test_arbitrary_https_without_canonical_cache_is_rejected(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, _ = write_boundary_fixture(Path(temporary), events)
            plan = fallback.discover(
                fallback.read_json(index_path), events, history_root, timeframes={"5m"}
            )["plans"][0]
            result = fallback.fetch_plan(
                plan,
                lambda *args: ("https://example.test/fabricated", [candle(BASE + 300, 15.0)], None),
            )
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["error"], "non-canonical-evidence-url")

            contract = plan["contracts"][0]
            canonical = fallback.canonical_native_url(contract, "5m", BASE + 300)
            result = fallback.fetch_plan(
                plan,
                lambda *args: (canonical, [candle(BASE + 300, 15.0)], None),
            )
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["error"], "raw-cache-evidence-invalid")

    def test_wrong_venue_envelope_and_raw_cache_tampering_are_rejected(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            plan = fallback.discover(
                fallback.read_json(index_path), events, history_root, timeframes={"5m"}
            )["plans"][0]

            def wrong_envelope(source, symbol, timeframe, start, end, factor):
                del factor
                url = fallback.builder.history_query_url(source, symbol, timeframe, start, end)
                fallback.market.write_cache_atomic(
                    fallback.market.cache_key(url),
                    {"retCode": 0, "retMsg": "OK", "result": {"list": []}},
                )
                return url, [], None

            result = fallback.fetch_plan(plan, wrong_envelope)
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["error"], "raw-cache-evidence-invalid")

            applied = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=successful_fetch,
            )
            self.assertEqual(applied["status"], "complete")
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            record = frame["sourceBoundaryFallback"]["buckets"][0]
            cache_path = fallback.market.cache_key(record["rawCacheEvidence"]["canonicalUrl"])
            cache_path.write_bytes(b"[]")
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json",
                frames["1m"],
                {"5m": [record]},
            )
            rows = fallback.read_json(history_root / "TEST" / "5m.json")
            result = target4.validate_source_boundary_fallback(
                frame,
                "5m",
                {BASE + 300: rows[1]},
                proofs,
                target4.expected_events(events)[("TEST", "5m")],
            )
            self.assertIn("fallback-attempt-raw-cache", {item["code"] for item in result["issues"]})

    def test_optional_transport_failure_is_audited_without_blocking_apply(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), [])
            target_path = history_root / "TEST" / "5m.json"
            original = target_path.read_bytes()
            report = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=lambda source, symbol, timeframe, start, end, factor: (
                    fallback.builder.history_query_url(source, symbol, timeframe, start, end),
                    [],
                    "network exhausted",
                ),
            )
            self.assertEqual(report["status"], "complete")
            self.assertEqual(report["documentedUnresolvedBuckets"], 1)
            self.assertEqual(target_path.read_bytes(), original)
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            record = frame["sourceBoundaryFallback"]["buckets"][0]
            self.assertEqual(record["status"], "documented-unresolved")
            self.assertEqual(record["unresolvedReason"], "fetch-error")
            self.assertEqual(len(record["attempts"]), 1)
            self.assertNotIn("rawCacheEvidence", record["attempts"][0])
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json",
                frames["1m"],
                {"5m": [record]},
            )
            validated = target4.validate_source_boundary_fallback(
                frame, "5m", {}, proofs, []
            )
            self.assertEqual(validated["status"], "passed", validated["issues"])

            forged = json.loads(json.dumps(frame))
            forged["sourceBoundaryFallback"]["buckets"][0]["attempts"][0][
                "unitRatioToObserved1m"
            ] = 1.0
            rejected = target4.validate_source_boundary_fallback(
                forged, "5m", {}, proofs, []
            )
            self.assertIn(
                "fallback-unresolved-transport-object",
                {item["code"] for item in rejected["issues"]},
            )

            contract = fallback.Contract(
                str(record["attempts"][0]["source"]),
                str(record["attempts"][0]["marketSymbol"]),
                float(record["attempts"][0]["priceFactor"]),
            )
            url = fallback.canonical_native_url(contract, "5m", BASE + 300)
            fallback.market.write_cache_atomic(
                fallback.market.cache_key(url),
                native_payload(
                    contract.source,
                    {
                        "time": BASE + 300,
                        "open": 15,
                        "high": 18,
                        "low": 14,
                        "close": 17,
                        "volume": 10,
                    },
                ),
            )
            contradicted = target4.validate_source_boundary_fallback(
                frame, "5m", {}, proofs, []
            )
            self.assertIn(
                "fallback-unresolved-transport-cache-present",
                {item["code"] for item in contradicted["issues"]},
            )

            recovered = fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=successful_fetch,
            )
            self.assertEqual(recovered["status"], "complete")
            self.assertEqual(recovered["filledBuckets"], 1)
            frame = fallback.read_json(index_path)["symbols"]["TEST"]["timeframes"]["5m"]
            self.assertEqual(frame["sourceBoundaryFallback"]["documentedUnresolvedBuckets"], 0)
            self.assertEqual(frame["sourceBoundaryFallback"]["buckets"][0]["status"], "filled")

    def test_recovery_aborts_before_fresh_discovery_and_stale_lock_is_reclaimed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            index_path, history_root, mvp_path = write_boundary_fixture(root, [])
            target = history_root / "TEST" / "5m.json"
            backup = target.with_name(f".{target.name}.interrupted.fallback.bak")
            stage = target.with_name(f".{target.name}.fallback.interrupted.stage")
            original = target.read_bytes()
            staged = b"[]"
            target.replace(backup)
            target.write_bytes(b"[{}]")
            stage.write_bytes(staged)
            journal = index_path.with_name(f".{index_path.name}.source-boundary-fallback.transaction.json")
            fallback.atomic_write(journal, {
                "version": 1,
                "transactionId": "interrupted",
                "status": "committing",
                "targets": [transaction_target(target, stage, backup, original, staged)],
            })
            with self.assertRaisesRegex(RuntimeError, "recovered an interrupted"):
                fallback.execute(
                    index_path=index_path,
                    history_root=history_root,
                    mvp_path=mvp_path,
                    mode="scan",
                    timeframes={"5m"},
                    fetcher=successful_fetch,
                )
            self.assertEqual(target.read_bytes(), original)
            self.assertFalse(journal.exists())
            self.assertFalse(fallback.recover_transaction(journal))

            lock = index_path.with_name(f".{index_path.name}.source-boundary-fallback.lock")
            lock.write_text(json.dumps({
                "version": 1,
                "pid": 2_147_483_647,
                "createdEpoch": 0,
            }), encoding="utf-8")
            with fallback.index_writer_lock(index_path):
                self.assertTrue(lock.exists())
            self.assertFalse(lock.exists())

            with fallback.index_writer_lock(index_path):
                with self.assertRaisesRegex(RuntimeError, "another history index writer"):
                    with fallback.index_writer_lock(index_path):
                        self.fail("a live writer lock must never be stolen")

    def test_same_source_ohlcv_coverage_rejects_bad_high_open_close_and_volume(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, _ = write_boundary_fixture(Path(temporary), events)
            plan = fallback.discover(
                fallback.read_json(index_path), events, history_root, timeframes={"5m"}
            )["plans"][0]
            # Binance owns minute 5 and 6 in this bucket: observed high reaches
            # 18 and observed volume is 2. Each violation must be rejected.
            cases = [
                ({"time": BASE + 300, "open": 15, "high": 17, "low": 14, "close": 16, "volume": 10}, "same-source-price-coverage"),
                ({"time": BASE + 300, "open": 16, "high": 21, "low": 14, "close": 20, "volume": 10}, "same-source-open-mismatch"),
                ({"time": BASE + 300, "open": 15, "high": 21, "low": 14, "close": 20, "volume": 1}, "same-source-volume-coverage"),
            ]
            for row, expected in cases:
                with self.subTest(expected=expected):
                    result = fallback.fetch_plan(
                        plan,
                        cached_fetch_for(lambda source, timestamp, row=row: dict(row)),
                    )
                    self.assertEqual(result["status"], "failed")
                    self.assertEqual(result["error"], expected)

            close_events = [trade(2, BASE + 8 * 60, BASE + 8 * 60)]
            close_plan = fallback.discover(
                fallback.read_json(index_path), close_events, history_root, timeframes={"5m"}
            )["plans"][0]
            close_result = fallback.fetch_plan(
                close_plan,
                cached_fetch_for(
                    lambda source, timestamp: {
                        "time": timestamp,
                        "open": 17,
                        "high": 21,
                        "low": 16,
                        "close": 19,
                        "volume": 10,
                    }
                ),
            )
            self.assertEqual(close_result["status"], "failed")
            self.assertEqual(close_result["error"], "same-source-close-mismatch")

    def test_raw_cache_replay_applies_thousand_token_price_factor(self) -> None:
        contract = fallback.Contract("binance", "1000PEPEUSDT", 0.001)
        bucket = BASE
        url = fallback.canonical_native_url(contract, "5m", bucket)
        fallback.market.write_cache_atomic(
            fallback.market.cache_key(url),
            [[bucket * 1000, 1000, 1200, 900, 1100, 50]],
        )
        evidence, rows = fallback.replay_raw_cache(contract, "5m", bucket)
        self.assertEqual(evidence["canonicalUrl"], url)
        self.assertEqual(rows[0]["open"], 1.0)
        self.assertEqual(rows[0]["high"], 1.2)
        self.assertEqual(rows[0]["low"], 0.9)
        self.assertEqual(rows[0]["close"], 1.1)
        with self.assertRaisesRegex(ValueError, "price factor"):
            fallback.replay_raw_cache(
                fallback.Contract("binance", "1000PEPEUSDT", 1.0),
                "5m",
                bucket,
            )

    def test_okx_spot_contract_uses_okx_endpoint_without_losing_provenance(self) -> None:
        contract = fallback.Contract("okx_spot", "TEST-USDT", 1.0)
        bucket = BASE
        observed_candle = candle(bucket, 10.0, volume=2.0)
        audit = fallback.BucketAudit.begin("5m", bucket, observed_candle, contract)
        plan = {
            "base": "TEST",
            "timeframe": "5m",
            "timeSeconds": bucket,
            "time": fallback.utc_iso(bucket),
            "targetPath": "TEST/5m.json",
            "reason": "test-boundary",
            "events": [],
            "contracts": [contract],
            "audit": audit,
        }
        calls: list[str] = []

        def fetch(source, symbol, timeframe, start_ms, end_ms, factor):
            calls.append(source)
            self.assertEqual(source, "okx")
            self.assertEqual(symbol, "TEST-USDT")
            url = fallback.builder.history_query_url(
                source, symbol, timeframe, start_ms, end_ms
            )
            payload = {
                "code": "0",
                "msg": "",
                "data": [[
                    bucket * 1000,
                    observed_candle["open"], observed_candle["high"],
                    observed_candle["low"], observed_candle["close"],
                    observed_candle["volume"],
                ]],
            }
            fallback.market.write_cache_atomic(fallback.market.cache_key(url), payload)
            return url, [observed_candle], None

        result = fallback.fetch_plan(plan, fetch)
        self.assertEqual(result["status"], "filled")
        self.assertEqual(calls, ["okx"])
        self.assertEqual(result["record"]["source"], "okx_spot")
        self.assertEqual(result["record"]["marketSymbol"], "TEST-USDT")

    def test_committed_recovery_rolls_forward_and_cleans_backup(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "target.json"
            backup = root / ".target.json.committed.fallback.bak"
            stage = root / ".target.json.fallback.committed.stage"
            journal = root / "journal.json"
            target.write_bytes(b"new")
            backup.write_bytes(b"old")
            stage.write_bytes(b"new")
            second = root / "second.json"
            second_backup = root / ".second.json.committed.fallback.bak"
            second_stage = root / ".second.json.fallback.committed.stage"
            second_backup.write_bytes(b"old-two")
            second_stage.write_bytes(b"new-two")
            fallback.atomic_write(journal, {
                "version": 1,
                "transactionId": "committed",
                "status": "committed",
                "targets": [
                    transaction_target(target, stage, backup, b"old", b"new"),
                    transaction_target(second, second_stage, second_backup, b"old-two", b"new-two"),
                ],
            })
            self.assertTrue(fallback.recover_transaction(journal))
            self.assertEqual(target.read_bytes(), b"new")
            self.assertEqual(second.read_bytes(), b"new-two")
            self.assertFalse(backup.exists())
            self.assertFalse(stage.exists())
            self.assertFalse(second_backup.exists())
            self.assertFalse(second_stage.exists())
            self.assertFalse(journal.exists())

    def test_atomic_write_retries_one_transient_windows_sharing_violation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            target = Path(temporary) / "atomic.json"
            real_replace = os.replace
            calls = 0

            def flaky_replace(source, destination):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise PermissionError("simulated Windows sharing violation")
                return real_replace(source, destination)

            with mock.patch.object(fallback.derive.os, "replace", side_effect=flaky_replace), mock.patch.object(
                fallback.derive.time, "sleep"
            ):
                fallback.atomic_write(target, {"ok": True})
            self.assertGreaterEqual(calls, 2)
            self.assertEqual(fallback.read_json(target), {"ok": True})

    def test_recovery_rejects_escaped_paths_and_corrupt_backups_without_touching_them(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            outer = Path(temporary)
            root = outer / "history"
            root.mkdir()
            outside = outer / "outside.json"
            outside.write_bytes(b"outside")
            stage = outer / ".outside.json.fallback.escape.stage"
            backup = outer / ".outside.json.escape.fallback.bak"
            stage.write_bytes(b"staged")
            backup.write_bytes(b"outside")
            journal = root / "journal.json"
            fallback.atomic_write(
                journal,
                {
                    "version": 1,
                    "transactionId": "escape",
                    "status": "committed",
                    "targets": [
                        transaction_target(outside, stage, backup, b"outside", b"staged")
                    ],
                },
            )
            with self.assertRaisesRegex(ValueError, "escapes history root"):
                fallback.recover_transaction(journal)
            self.assertEqual(outside.read_bytes(), b"outside")
            self.assertTrue(journal.exists())

            journal.unlink()
            target = root / "target.json"
            target.write_bytes(b"new")
            stage = root / ".target.json.fallback.corrupt.stage"
            backup = root / ".target.json.corrupt.fallback.bak"
            stage.write_bytes(b"new")
            backup.write_bytes(b"corrupt-old")
            fallback.atomic_write(
                journal,
                {
                    "version": 1,
                    "transactionId": "corrupt",
                    "status": "committing",
                    "targets": [
                        transaction_target(target, stage, backup, b"old", b"new")
                    ],
                },
            )
            with self.assertRaisesRegex(RuntimeError, "backup has unexpected bytes"):
                fallback.recover_transaction(journal)
            self.assertEqual(target.read_bytes(), b"new")
            self.assertEqual(backup.read_bytes(), b"corrupt-old")
            self.assertTrue(journal.exists())

    def test_validator_rejects_tampered_event_minute_candidate_and_cache_identity(self) -> None:
        events = [trade(1, BASE + 6 * 60, BASE + 6 * 60)]
        with tempfile.TemporaryDirectory() as temporary:
            index_path, history_root, mvp_path = write_boundary_fixture(Path(temporary), events)
            fallback.execute(
                index_path=index_path,
                history_root=history_root,
                mvp_path=mvp_path,
                mode="apply",
                timeframes={"5m"},
                fetcher=successful_fetch,
            )
            index = fallback.read_json(index_path)
            frames = index["symbols"]["TEST"]["timeframes"]
            frame = frames["5m"]
            records = frame["sourceBoundaryFallback"]["buckets"]
            proofs = fallback.audit_recorded_buckets(
                history_root / "TEST" / "1m.json", frames["1m"], {"5m": records}
            )
            rows = fallback.read_json(history_root / "TEST" / "5m.json")
            matched = {BASE + 300: rows[1]}
            expected = target4.expected_events(events)[("TEST", "5m")]

            changes = []
            minute = json.loads(json.dumps(frame))
            minute["sourceBoundaryFallback"]["buckets"][0]["events"][0]["expectedEventMinute"] = fallback.utc_iso(BASE + 7 * 60)
            changes.append((minute, "fallback-events-mismatch"))
            candidate = json.loads(json.dumps(frame))
            candidate["sourceBoundaryFallback"]["buckets"][0]["candidateContracts"].append({
                "source": "bybit", "marketSymbol": "THIRDUSDT", "priceFactor": 1.0,
            })
            changes.append((candidate, "fallback-candidate-proof-order"))
            cache = json.loads(json.dumps(frame))
            cache["sourceBoundaryFallback"]["buckets"][0]["attempts"][0]["rawCacheEvidence"]["cacheKey"] = "0" * 64
            changes.append((cache, "fallback-attempt-raw-cache"))
            urls = json.loads(json.dumps(frame))
            urls["sourceBoundaryFallback"]["buckets"][0]["evidenceUrls"] = []
            changes.append((urls, "fallback-record-evidence-urls"))
            raw_set = json.loads(json.dumps(frame))
            raw_set["sourceBoundaryFallback"]["buckets"][0]["rawCacheEvidenceSet"] = []
            changes.append((raw_set, "fallback-record-raw-evidence-set"))
            query = json.loads(json.dumps(frame))
            query["sourceBoundaryFallback"]["buckets"][0]["attempts"][0]["evidenceUrl"] += "&extra=1"
            changes.append((query, "fallback-attempt-evidence"))
            event_hash = json.loads(json.dumps(frame))
            event_hash["sourceBoundaryFallback"]["buckets"][0]["eventSetSha256"] = "0" * 64
            changes.append((event_hash, "fallback-event-set-hash"))
            selection = json.loads(json.dumps(frame))
            selection["sourceBoundaryFallback"]["buckets"][0]["selectionPolicy"] = "prefer-nearest-average-price"
            changes.append((selection, "fallback-selection-policy"))
            far_price = json.loads(json.dumps(frame))
            far_record = far_price["sourceBoundaryFallback"]["buckets"][0]
            for event in far_record["events"]:
                event["price"] = 100.0
            far_record["eventSetSha256"] = fallback.event_set_sha256(far_record["events"])
            far_expected = json.loads(json.dumps(expected))
            for event in far_expected:
                event["price"] = 100.0
            far_result = target4.validate_source_boundary_fallback(
                far_price, "5m", matched, proofs, far_expected
            )
            far_codes = {item["code"] for item in far_result["issues"]}
            self.assertIn("fallback-attempt-event-price-near", far_codes)
            self.assertIn("fallback-attempt-event-price-distance", far_codes)
            for corrupt, expected_code in changes:
                with self.subTest(expected=expected_code):
                    result = target4.validate_source_boundary_fallback(
                        corrupt, "5m", matched, proofs, expected
                    )
                    self.assertIn(expected_code, {item["code"] for item in result["issues"]})


if __name__ == "__main__":
    unittest.main()
