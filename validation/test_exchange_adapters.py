from __future__ import annotations

import unittest

from exchange_adapters import (
    SOURCE_ORDER,
    AdapterPayloadError,
    history_url,
    parse_candles,
)


class ExchangeAdapterTests(unittest.TestCase):
    def test_source_order_is_okx_first_and_is_not_limited_to_three_venues(self) -> None:
        self.assertEqual(SOURCE_ORDER[:3], ("okx", "okx_spot", "binance"))
        self.assertIn("gate", SOURCE_ORDER)
        self.assertIn("bitget", SOURCE_ORDER)
        self.assertIn("kucoin", SOURCE_ORDER)
        self.assertIn("mexc", SOURCE_ORDER)

    def test_okx_range_uses_open_boundary_expansion(self) -> None:
        url = history_url("okx", "BTC-USDT-SWAP", "1m", 1_000, 60_999)
        self.assertIn("before=999", url)
        self.assertIn("after=61000", url)
        self.assertIn("limit=300", url)

    def test_gate_range_does_not_send_forbidden_limit_with_from_to(self) -> None:
        url = history_url("gate", "BTC_USDT", "1m", 60_000, 120_000)
        self.assertIn("from=60", url)
        self.assertIn("to=119", url)
        self.assertNotIn("limit=", url)

    def test_okx_rows_are_normalized_and_sorted(self) -> None:
        payload = {
            "code": "0",
            "data": [
                ["120000", "2", "3", "1", "2.5", "10"],
                ["60000", "1", "2", "0.5", "1.5", "8"],
            ],
        }
        rows = parse_candles("okx", payload)
        self.assertEqual([row["timestamp"] for row in rows], [60_000, 120_000])
        self.assertEqual(rows[0]["low"], 0.5)

    def test_gate_rows_use_documented_column_order(self) -> None:
        rows = parse_candles("gate", [[60, "8", "1.5", "2", "0.5", "1"]])
        self.assertEqual(rows[0]["timestamp"], 60_000)
        self.assertEqual(rows[0]["open"], 1.0)
        self.assertEqual(rows[0]["close"], 1.5)
        self.assertEqual(rows[0]["volume"], 8.0)

    def test_bad_exchange_error_does_not_become_empty_success(self) -> None:
        with self.assertRaises(AdapterPayloadError):
            parse_candles("okx", {"code": "51001", "data": []})


if __name__ == "__main__":
    unittest.main()
