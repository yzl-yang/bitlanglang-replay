from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))
import validate_target4_data as validator


class Target4CuratedScopeTests(unittest.TestCase):
    @staticmethod
    def trades() -> list[dict]:
        rows = [
            {"id": index + 1, "baseSymbol": f"S{index:02d}", "marketStatus": "available"}
            for index in range(62)
        ]
        rows.append({"id": 1000, "baseSymbol": "NOHISTORY", "marketStatus": "unavailable"})
        return rows

    def test_extra_expanded_symbols_do_not_enter_curated_scope(self) -> None:
        symbols = {f"S{index:02d}": {} for index in range(62)}
        symbols.update({"EXTRA_A": {}, "EXTRA_B": {}})

        scope = validator.curated_history_symbol_scope(self.trades(), {"symbols": symbols})

        self.assertEqual(len(scope["required"]), 62)
        self.assertEqual(scope["missing"], ())
        self.assertEqual(scope["extra"], ("EXTRA_A", "EXTRA_B"))
        self.assertNotIn("NOHISTORY", scope["required"])
        self.assertEqual(
            validator.curated_history_report_counts(scope, symbols),
            {
                "historySymbolCount": 62,
                "expandedHistorySymbolCount": 64,
                "extraHistorySymbolCount": 2,
            },
        )

    def test_missing_curated_symbol_is_not_hidden_by_extra_symbols(self) -> None:
        symbols = {f"S{index:02d}": {} for index in range(61)}
        symbols["EXTRA_A"] = {}

        scope = validator.curated_history_symbol_scope(self.trades(), {"symbols": symbols})

        self.assertEqual(scope["missing"], ("S61",))
        self.assertEqual(scope["extra"], ("EXTRA_A",))

    def test_derived_source_segment_hole_documents_high_timeframe_gap(self) -> None:
        rows = [
            {"time": 0, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
            {"time": 600, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
        ]
        segments = [
            {
                "origin": "derived-1m",
                "sourceTimeframe": "1m",
                "start": "1970-01-01T00:00:00+00:00",
                "end": "1970-01-01T00:05:00+00:00",
            },
            {
                "origin": "derived-1m",
                "sourceTimeframe": "1m",
                "start": "1970-01-01T00:10:00+00:00",
                "end": "1970-01-01T00:15:00+00:00",
            },
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "derived.json"
            path.write_text(json.dumps(rows), encoding="utf-8")
            report, _ = validator.validate_candle_file(
                path,
                "5m",
                2,
                set(),
                None,
                segments,
            )
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["gapCount"], 1)
        self.assertTrue(report["gapsDocumented"])

    def test_derived_segment_overlap_does_not_authorize_unknown_gap(self) -> None:
        rows = [
            {"time": 0, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
            {"time": 600, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
        ]
        segments = [
            {
                "origin": "derived-1m",
                "sourceTimeframe": "1m",
                "start": "1970-01-01T00:00:00+00:00",
                "end": "1970-01-01T00:15:00+00:00",
            }
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "derived.json"
            path.write_text(json.dumps(rows), encoding="utf-8")
            report, _ = validator.validate_candle_file(
                path,
                "5m",
                2,
                set(),
                None,
                segments,
            )
        self.assertEqual(report["status"], "failed")
        self.assertFalse(report["gapsDocumented"])

    def test_fast_json_path_matches_streaming_validation(self) -> None:
        rows = [
            {"time": 0, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
            {"time": 300, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0},
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fast.json"
            path.write_text(json.dumps(rows), encoding="utf-8")
            streamed, streamed_events = validator.validate_candle_file(
                path, "5m", 2, set()
            )
            accelerated, accelerated_events = validator.validate_candle_file(
                path, "5m", 2, set(), fast_json=True
            )
        self.assertEqual(accelerated, streamed)
        self.assertEqual(accelerated_events, streamed_events)


if __name__ == "__main__":
    unittest.main()
