from __future__ import annotations

import copy
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import finalize_history_terminals as terminals
import repair_history_gaps as repair


def okx_payload(timestamp_ms: int, *, confirm: str = "1") -> dict:
    return {
        "code": "0",
        "msg": "",
        "data": [[str(timestamp_ms), "1", "2", "0.5", "1.5", "10", "10", "10", confirm]],
    }


def bybit_payload(timestamp_ms: int, symbol: str, *, category: str = "linear") -> dict:
    return {
        "retCode": 0,
        "retMsg": "OK",
        "result": {
            "category": category,
            "symbol": symbol,
            "list": [[str(timestamp_ms), "1", "2", "0.5", "1.5", "10", "15"]],
        },
    }


def frame(source: str, symbol: str, requested_end_ms: int = 600_000) -> dict:
    return {
        "source": source,
        "marketSymbol": symbol,
        "requestedEnd": repair.iso_ms(requested_end_ms),
        "terminalCandidate": {
            "source": source,
            "marketSymbol": symbol,
            "activeAtDiscovery": True,
        },
        "sourceSegments": [
            {
                "source": source,
                "marketSymbol": symbol,
                "priceFactor": 1.0,
                "start": repair.iso_ms(0),
                "end": None,
            }
        ],
        "coverageAudit": {"status": "complete"},
    }


class TerminalVenueTests(unittest.TestCase):
    def test_okx_live_response_is_current_and_does_not_shorten(self) -> None:
        value = frame("okx", "CORE-USDT-SWAP")
        with patch.object(terminals.market, "get_json", return_value=okx_payload(540_000)):
            report = terminals.finalize_frame("CORE", "1m", value, True)
        self.assertEqual(report["status"], "current")
        self.assertEqual(repair.parse_iso_ms(value["requestedEnd"]), 600_000)
        self.assertIsNone(value["sourceSegments"][-1]["end"])
        self.assertEqual(value["terminalBoundary"]["source"], "okx")
        self.assertNotIn("coverageAudit", value)

    def test_bybit_live_response_is_current(self) -> None:
        value = frame("bybit", "WAVESUSDT")
        with patch.object(terminals.market, "get_json", return_value=bybit_payload(480_000, "WAVESUSDT")):
            report = terminals.finalize_frame("WAVES", "1m", value, False)
        self.assertEqual(report["status"], "current")
        self.assertEqual(report["lagCandles"], 2)

    def test_bybit_terminal_response_converges_to_proven_last_candle(self) -> None:
        value = frame("bybit", "CELUSDT")
        with patch.object(terminals.market, "get_json", return_value=bybit_payload(300_000, "CELUSDT")):
            report = terminals.finalize_frame("CEL", "1m", value, True)
        self.assertEqual(report["status"], "terminal-detected")
        self.assertEqual(repair.parse_iso_ms(value["requestedEnd"]), 300_000)
        self.assertEqual(repair.parse_iso_ms(value["sourceSegments"][-1]["end"]), 360_000)
        self.assertEqual(value["terminalBoundary"]["lastRealCandle"], repair.iso_ms(300_000))

    def test_bybit_empty_recent_window_searches_back_to_exchange_proof(self) -> None:
        empty = {
            "retCode": 0,
            "retMsg": "OK",
            "result": {"category": "linear", "symbol": "FITFIUSDT", "list": []},
        }
        last_ms = 20_000_040_000
        with patch.object(
            terminals.market,
            "get_json",
            side_effect=[empty, empty, bybit_payload(last_ms, "FITFIUSDT")],
        ):
            evidence = terminals.probe_last_candle(
                "bybit", "FITFIUSDT", "1m", 40_000_020_000, lower_bound_ms=0
            )
        self.assertEqual(evidence["status"], "found")
        self.assertEqual(evidence["lastCandleMs"], last_ms)
        self.assertEqual(len(evidence["queryUrls"]), 3)
        self.assertIn("start=", evidence["url"])

    def test_bybit_spot_envelope_is_strictly_supported(self) -> None:
        payload = bybit_payload(540_000, "TESTUSDT", category="spot")
        with patch.object(terminals.market, "get_json", return_value=payload):
            evidence = terminals.probe_last_candle("bybit_spot", "TESTUSDT", "1m", 600_000)
        self.assertEqual(evidence["status"], "found")
        self.assertEqual(evidence["lastCandleMs"], 540_000)

    def test_malformed_or_mismatched_response_never_mutates_frame(self) -> None:
        value = frame("bybit", "FITFIUSDT")
        original = copy.deepcopy(value)
        malformed = bybit_payload(300_000, "WRONGUSDT")
        with patch.object(terminals.market, "get_json", return_value=malformed):
            report = terminals.finalize_frame("FITFI", "1m", value, True)
        self.assertEqual(report["status"], "probe-error")
        self.assertIn("symbol mismatch", report["evidence"]["error"])
        self.assertEqual(value, original)

    def test_unconfirmed_okx_row_is_not_terminal_evidence(self) -> None:
        value = frame("okx", "ZETA-USDT-SWAP")
        original = copy.deepcopy(value)
        with patch.object(terminals.market, "get_json", return_value=okx_payload(300_000, confirm="0")):
            report = terminals.finalize_frame("ZETA", "1m", value, True)
        self.assertEqual(report["status"], "probe-empty")
        self.assertEqual(value, original)


if __name__ == "__main__":
    unittest.main()
