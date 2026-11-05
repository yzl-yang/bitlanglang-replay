from __future__ import annotations

import json
import urllib.error
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import validate_market as market
import build_symbol_history as builder
import repair_history_gaps as repair


def row(timestamp: int = 60_000) -> list[str]:
    return [str(timestamp), "1", "2", "0.5", "1.5", "10"]


class FakeResponse:
    def __init__(self, payload) -> None:
        self.body = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        return None

    def read(self) -> bytes:
        return self.body


class StrictMarketPayloadTests(unittest.TestCase):
    def test_http_200_exchange_error_envelopes_are_rejected(self) -> None:
        cases = [
            ("okx", {"code": "51000", "msg": "bad request", "data": []}),
            ("bybit", {"retCode": 10001, "retMsg": "bad request", "result": {"list": []}}),
            ("binance", {"code": -1121, "msg": "Invalid symbol."}),
        ]
        for source, payload in cases:
            with self.subTest(source=source):
                with self.assertRaises(market.MarketPayloadError):
                    market.parse_candles(source, payload)

    def test_any_malformed_or_non_finite_row_rejects_the_whole_payload(self) -> None:
        cases = [
            ("okx", {"code": "0", "data": [row(), ["120000", "bad", "2", "0.5", "1.5", "10"]]}),
            ("bybit", {"retCode": 0, "result": {"list": [["60000", "1", "NaN", "0.5", "1.5", "10"]]}}),
            ("binance", [["60000", "1", "2"]]),
        ]
        for source, payload in cases:
            with self.subTest(source=source):
                with self.assertRaises(market.MarketPayloadError):
                    market.parse_candles(source, payload)

    def test_valid_success_envelopes_may_contain_no_rows(self) -> None:
        self.assertEqual(market.parse_candles("okx", {"code": "0", "data": []}), [])
        self.assertEqual(market.parse_candles("bybit", {"retCode": 0, "result": {"list": []}}), [])
        self.assertEqual(market.parse_candles("binance_spot", []), [])

    def test_http_200_error_payload_is_never_cached(self) -> None:
        url = "https://www.okx.com/api/v5/market/history-candles?instId=BAD-USDT-SWAP"
        payload = {"code": "51000", "msg": "bad request", "data": []}
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(market, "CACHE", Path(directory)),
                patch.object(market.urllib.request, "urlopen", return_value=FakeResponse(payload)),
                patch.object(market.time, "sleep"),
            ):
                with self.assertRaisesRegex(RuntimeError, "invalid candle payload"):
                    market.get_json(url)
                self.assertFalse(market.cache_key(url).exists())

    def test_business_payload_error_is_not_retried(self) -> None:
        url = "https://www.okx.com/api/v5/market/history-candles?instId=BAD-USDT-SWAP"
        payload = {"code": "51000", "msg": "bad request", "data": []}
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(market, "CACHE", Path(directory)),
                patch.object(
                    market.urllib.request,
                    "urlopen",
                    return_value=FakeResponse(payload),
                ) as fetch,
                patch.object(market.time, "sleep") as sleep,
            ):
                with self.assertRaisesRegex(RuntimeError, "invalid candle payload"):
                    market.get_json(url)
                fetch.assert_called_once()
                sleep.assert_not_called()
                self.assertFalse(market.cache_key(url).exists())

    def test_transport_eof_retries_exactly_then_caches_success(self) -> None:
        url = "https://www.okx.com/api/v5/market/history-candles?instId=TEST-USDT-SWAP"
        good = {"code": "0", "msg": "", "data": [row()]}
        transient = urllib.error.URLError("SSL: UNEXPECTED_EOF_WHILE_READING")
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(market, "CACHE", Path(directory)),
                patch.object(
                    market.urllib.request,
                    "urlopen",
                    side_effect=[transient] * (market.REQUEST_MAX_ATTEMPTS - 1)
                    + [FakeResponse(good)],
                ) as fetch,
                patch.object(market.time, "sleep") as sleep,
            ):
                result = market.get_json(url)
                self.assertEqual(result, good)
                self.assertEqual(fetch.call_count, market.REQUEST_MAX_ATTEMPTS)
                self.assertEqual(sleep.call_count, market.REQUEST_MAX_ATTEMPTS - 1)
                self.assertEqual(market.read_json(market.cache_key(url)), good)

    def test_attempt_observer_runs_durably_before_every_socket_attempt(self) -> None:
        url = "https://www.okx.com/api/v5/market/history-candles?instId=TEST-USDT-SWAP"
        good = {"code": "0", "msg": "", "data": [row()]}
        transient = urllib.error.URLError("SSL: UNEXPECTED_EOF_WHILE_READING")
        observed: list[int] = []
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(market, "CACHE", Path(directory)),
                patch.object(
                    market.urllib.request,
                    "urlopen",
                    side_effect=[transient, FakeResponse(good)],
                ) as fetch,
                patch.object(market.time, "sleep"),
            ):
                self.assertEqual(
                    market.get_json(url, attempt_observer=observed.append), good
                )
        self.assertEqual(observed, [1, 2])
        self.assertEqual(fetch.call_count, 2)

    def test_attempt_observer_can_stop_before_socket_open(self) -> None:
        url = "https://www.okx.com/api/v5/market/history-candles?instId=TEST-USDT-SWAP"
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(market, "CACHE", Path(directory)),
                patch.object(market.urllib.request, "urlopen") as fetch,
            ):
                with self.assertRaisesRegex(RuntimeError, "budget stop"):
                    market.get_json(
                        url,
                        attempt_observer=lambda _number: (_ for _ in ()).throw(
                            RuntimeError("budget stop")
                        ),
                    )
        fetch.assert_not_called()

    def test_transport_failure_stops_after_bounded_attempt_count(self) -> None:
        url = "https://www.okx.com/api/v5/market/history-candles?instId=TEST-USDT-SWAP"
        transient = urllib.error.URLError("SSL: UNEXPECTED_EOF_WHILE_READING")
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(market, "CACHE", Path(directory)),
                patch.object(
                    market.urllib.request, "urlopen", side_effect=transient
                ) as fetch,
                patch.object(market.time, "sleep") as sleep,
            ):
                with self.assertRaisesRegex(
                    RuntimeError,
                    rf"failed after {market.REQUEST_MAX_ATTEMPTS} attempts",
                ):
                    market.get_json(url)
                self.assertEqual(fetch.call_count, market.REQUEST_MAX_ATTEMPTS)
                self.assertEqual(sleep.call_count, market.REQUEST_MAX_ATTEMPTS - 1)
                self.assertFalse(market.cache_key(url).exists())

    def test_http_429_honours_retry_after_with_capped_exponential_backoff(self) -> None:
        url = "https://www.okx.com/api/v5/market/history-candles?instId=TEST-USDT-SWAP"
        error = urllib.error.HTTPError(
            url,
            429,
            "Too Many Requests",
            {"Retry-After": "999"},
            None,
        )
        good = {"code": "0", "msg": "", "data": [row()]}
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(market, "CACHE", Path(directory)),
                patch.object(
                    market.urllib.request,
                    "urlopen",
                    side_effect=[error, FakeResponse(good)],
                ) as fetch,
                patch.object(market.time, "sleep") as sleep,
            ):
                self.assertEqual(market.get_json(url), good)
            self.assertEqual(fetch.call_count, 2)
            sleep.assert_called_once_with(market.RETRY_DELAY_CAP_SECONDS)

    def test_semantically_bad_cache_is_removed_and_refetched(self) -> None:
        url = "https://api.bybit.com/v5/market/kline?category=linear&symbol=TESTUSDT"
        bad = {"retCode": 10001, "retMsg": "bad request", "result": {"list": []}}
        good = {"retCode": 0, "retMsg": "OK", "result": {"list": [row()]}}
        with tempfile.TemporaryDirectory() as directory, patch.object(market, "CACHE", Path(directory)):
            cache_path = market.cache_key(url)
            market.write_cache_atomic(cache_path, bad)
            with (
                patch.object(market.urllib.request, "urlopen", return_value=FakeResponse(good)) as fetch,
                patch.object(market.time, "sleep"),
            ):
                result = market.get_json(url)
            self.assertEqual(result, good)
            self.assertEqual(market.read_json(cache_path), good)
            fetch.assert_called_once()

    def test_repair_does_not_publish_or_mark_complete_after_payload_error(self) -> None:
        existing = [
            {"time": 60, "open": 1, "high": 2, "low": 0.5, "close": 1.5, "volume": 10},
            {"time": 180, "open": 1, "high": 2, "low": 0.5, "close": 1.5, "volume": 10},
        ]
        error_payload = {"code": "51000", "msg": "bad request", "data": []}
        with tempfile.TemporaryDirectory() as directory:
            temporary_root = Path(directory)
            history = temporary_root / "public" / "data" / "history" / "TEST" / "1m.json"
            history.parent.mkdir(parents=True)
            original_bytes = json.dumps(existing).encode("utf-8")
            history.write_bytes(original_bytes)
            frame = {
                "file": "/data/history/TEST/1m.json",
                "source": "okx",
                "marketSymbol": "TEST-USDT-SWAP",
                "priceFactor": 1.0,
                "requestedStart": repair.iso_ms(60_000),
                "sourceSegments": [{
                    "source": "okx",
                    "marketSymbol": "TEST-USDT-SWAP",
                    "priceFactor": 1.0,
                    "start": repair.iso_ms(60_000),
                    "end": None,
                }],
            }
            with (
                patch.object(repair, "ROOT", temporary_root),
                patch.object(builder.market, "get_json", return_value=error_payload),
            ):
                report = repair.repair_frame(
                    "TEST", "1m", frame, workers=1, requested_end=repair.iso_ms(180_000)
                )
            self.assertEqual(report["status"], "partial")
            self.assertEqual(frame["coverageAudit"]["status"], "partial")
            self.assertTrue(report["errors"])
            self.assertEqual(history.read_bytes(), original_bytes)


if __name__ == "__main__":
    unittest.main()
