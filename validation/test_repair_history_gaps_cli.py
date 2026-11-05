from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import repair_history_gaps as repair


class RepairHistoryGapsCliGateTests(unittest.TestCase):
    @staticmethod
    def frame(coverage_status: str = "complete", continuity: str = "continuous") -> dict:
        return {
            "file": "/data/history/TEST/1m.json",
            "source": "binance_spot",
            "marketSymbol": "TESTUSDT",
            "requestedEnd": "2024-01-01T00:00:00+00:00",
            "coverageAudit": {
                "status": coverage_status,
                "continuity": continuity,
            },
        }

    def run_main_with_report(self, frame: dict, report: dict) -> tuple[int, dict, dict]:
        with tempfile.TemporaryDirectory() as directory:
            index_path = Path(directory) / "index.json"
            index_path.write_text(
                json.dumps({
                    "symbols": {
                        "TEST": {
                            "timeframes": {"1m": frame},
                            "errors": [],
                        }
                    }
                }),
                encoding="utf-8",
            )
            stdout = io.StringIO()
            with (
                patch.object(repair, "INDEX_PATH", index_path),
                patch.object(repair, "repair_frame", return_value=report),
                contextlib.redirect_stdout(stdout),
            ):
                exit_code = repair.main(["--symbols", "TEST", "--timeframes", "1m"])
            output = json.loads(stdout.getvalue())
            saved = json.loads(index_path.read_text(encoding="utf-8"))
        return exit_code, output, saved

    def test_complete_documented_source_gap_passes(self) -> None:
        frame = self.frame("complete", "documented-source-gaps")
        report = {"base": "TEST", "timeframe": "1m", "status": "complete", "errors": []}
        exit_code, output, saved = self.run_main_with_report(frame, report)
        self.assertEqual(exit_code, 0)
        self.assertEqual(output["status"], "complete")
        self.assertEqual(output["failedFrames"], 0)
        self.assertEqual(saved["symbols"]["TEST"]["errors"], [])

    def test_each_independent_failure_signal_forces_nonzero_exit(self) -> None:
        cases = (
            (
                "frame error",
                self.frame("complete"),
                {
                    "base": "TEST",
                    "timeframe": "1m",
                    "status": "complete",
                    "errors": [{"timeframe": "1m", "error": "transport failed"}],
                },
                "frame-errors",
            ),
            (
                "coverage audit partial",
                self.frame("partial"),
                {"base": "TEST", "timeframe": "1m", "status": "complete", "errors": []},
                "coverage-audit-not-complete",
            ),
            (
                "report partial",
                self.frame("complete"),
                {"base": "TEST", "timeframe": "1m", "status": "partial", "errors": []},
                "report-not-complete",
            ),
        )
        for label, frame, report, expected_reason in cases:
            with self.subTest(label=label):
                exit_code, output, saved = self.run_main_with_report(frame, report)
                self.assertEqual(exit_code, 1)
                self.assertEqual(output["status"], "partial")
                self.assertEqual(output["failedFrames"], 1)
                self.assertIn(expected_reason, output["gateFailures"][0]["reasons"])
                self.assertTrue(saved["symbols"]["TEST"]["errors"])

    def test_unknown_requested_symbol_fails_closed(self) -> None:
        frame = self.frame()
        report = {"base": "TEST", "timeframe": "1m", "status": "complete", "errors": []}
        with tempfile.TemporaryDirectory() as directory:
            index_path = Path(directory) / "index.json"
            index_path.write_text(
                json.dumps({"symbols": {"TEST": {"timeframes": {"1m": frame}, "errors": []}}}),
                encoding="utf-8",
            )
            stdout = io.StringIO()
            with (
                patch.object(repair, "INDEX_PATH", index_path),
                patch.object(repair, "repair_frame", return_value=report) as repair_mock,
                contextlib.redirect_stdout(stdout),
            ):
                exit_code = repair.main(["--symbols", "UNKNOWN", "--timeframes", "1m"])
            output = json.loads(stdout.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(output["gateFailures"][0]["reasons"], ["no-frames-selected"])
        repair_mock.assert_not_called()

    def test_workers_above_public_api_bound_are_rejected_before_index_read(self) -> None:
        stderr = io.StringIO()
        with (
            patch.object(repair, "read_json") as read_mock,
            contextlib.redirect_stderr(stderr),
            self.assertRaises(SystemExit) as raised,
        ):
            repair.main(["--timeframes", "1m", "--workers", "3"])
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("invalid choice", stderr.getvalue())
        read_mock.assert_not_called()

    def test_first_failed_frame_stops_before_later_symbols(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            index_path = Path(directory) / "index.json"
            frame_a = self.frame("complete")
            frame_b = self.frame("complete")
            index_path.write_text(
                json.dumps({
                    "symbols": {
                        "A": {"timeframes": {"1m": frame_a}, "errors": []},
                        "B": {"timeframes": {"1m": frame_b}, "errors": []},
                    }
                }),
                encoding="utf-8",
            )
            failed = {
                "base": "A",
                "timeframe": "1m",
                "status": "partial",
                "errors": [{"timeframe": "1m", "error": "transport failed"}],
            }
            stdout = io.StringIO()
            with (
                patch.object(repair, "INDEX_PATH", index_path),
                patch.object(repair, "repair_frame", return_value=failed) as repair_mock,
                contextlib.redirect_stdout(stdout),
            ):
                exit_code = repair.main(["--timeframes", "1m"])
            output = json.loads(stdout.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertTrue(output["stoppedEarly"])
        self.assertEqual(output["frames"], 1)
        repair_mock.assert_called_once()


if __name__ == "__main__":
    unittest.main()
