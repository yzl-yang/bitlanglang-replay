from __future__ import annotations

import copy
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import promote_terminal_sources as promote
import repair_history_gaps as repair
import finalize_history_terminals as terminals
import validate_target4_data as target4


def base_frame() -> dict:
    return {
        "source": "bybit",
        "marketSymbol": "GFTUSDT",
        "priceFactor": 1.0,
        "requestedStart": repair.iso_ms(100_000),
        "requestedEnd": repair.iso_ms(1_000_000),
        "end": repair.iso_ms(400_000),
        "terminalCandidate": {
            "source": "bybit",
            "marketSymbol": "GFTUSDT",
            "activeAtDiscovery": False,
        },
        "sourceSegments": [
            {
                "source": "bybit",
                "marketSymbol": "GFTUSDT",
                "priceFactor": 1.0,
                "start": repair.iso_ms(100_000),
                "end": None,
            }
        ],
        "coverageAudit": {"status": "complete"},
    }


def found(source: str, symbol: str, last_ms: int) -> dict:
    return {
        "source": source,
        "marketSymbol": symbol,
        "priceFactor": 1.0,
        "status": "found",
        "lastRealCandle": repair.iso_ms(last_ms),
        "lastRealMs": last_ms,
        "evidenceUrl": f"https://example.test/{source}/{symbol}/last",
        "evidenceUrls": None,
        "error": None,
    }


class TerminalPromotionTests(unittest.TestCase):
    def test_real_backup_fixture_preserves_fitfi_and_gft_existing_rows(self) -> None:
        backup_path = (
            Path(__file__).resolve().parents[1]
            / "public"
            / "data"
            / "history"
            / "index.terminal-promotion-backup-20260812T131327Z.json"
        )
        self.assertTrue(backup_path.is_file(), "required pre-promotion recovery fixture is missing")
        backup = json.loads(backup_path.read_text(encoding="utf-8"))
        cases = {
            "FITFI": {
                "selected": {"source": "bybit_spot", "marketSymbol": "FITFIUSDT", "priceFactor": 1.0},
                "first": "2022-04-26T10:02:00+00:00",
                "last": "2026-04-14T07:54:00+00:00",
                "expectedSources": ["bybit_spot", "bybit", "bybit_spot"],
                "expectedSwitch": "2023-11-26T12:14:00+00:00",
            },
            "GFT": {
                "selected": {"source": "binance_spot", "marketSymbol": "GFTUSDT", "priceFactor": 1.0},
                "first": "2023-09-22T08:00:00+00:00",
                "last": "2024-12-03T07:59:00+00:00",
                "expectedSources": ["bybit", "binance_spot"],
                "expectedSwitch": "2023-09-24T16:05:00+00:00",
            },
        }
        for base, expected in cases.items():
            with self.subTest(base=base):
                frame = backup["symbols"][base]["timeframes"]["1m"]
                actual_end = repair.parse_iso_ms(frame["end"])
                planned = promote.plan_segments(
                    frame["sourceSegments"],
                    expected["selected"],
                    repair.parse_iso_ms(expected["first"]),
                    repair.parse_iso_ms(expected["last"]),
                    False,
                    actual_end,
                )
                self.assertEqual([item["source"] for item in planned], expected["expectedSources"])
                prior = next(item for item in planned if item["source"] == "bybit")
                self.assertEqual(prior["start"], frame["sourceSegments"][0]["start"])
                self.assertEqual(prior["end"], expected["expectedSwitch"])
                self.assertEqual(planned[-1]["start"], expected["expectedSwitch"])

    def test_later_venue_wins_and_old_source_is_preserved_until_first_bar(self) -> None:
        frame = base_frame()
        rows = [
            found("bybit", "GFTUSDT", 400_000),
            found("binance_spot", "GFTUSDT", 700_000),
        ]
        with (
            patch.object(promote, "candidate_contracts", return_value=[{}, {}]),
            patch.object(promote, "audit_last_candidate", side_effect=rows),
            patch.object(
                promote,
                "probe_first_candle",
                return_value={
                    "status": "found",
                    "firstCandleMs": 300_000,
                    "url": "https://example.test/first",
                    "queryUrls": ["https://example.test/first"],
                },
            ),
        ):
            report = promote.audit_frame("GFT", frame, "2026-08-12T00:00:00+00:00")
        self.assertEqual(report["status"], "promoted")
        self.assertEqual(report["selectedCandidate"]["source"], "binance_spot")
        self.assertEqual(repair.parse_iso_ms(report["plannedSegments"][0]["end"]), 460_000)
        self.assertEqual(repair.parse_iso_ms(report["plannedSegments"][1]["start"]), 460_000)
        self.assertEqual(repair.parse_iso_ms(report["plannedSegments"][1]["end"]), 760_000)
        promote.apply_audit(frame, report)
        self.assertEqual(target4.validate_terminal_promotion(frame)["status"], "passed")
        damaged = copy.deepcopy(frame)
        damaged["sourceSegments"][0]["end"] = repair.iso_ms(300_000)
        damaged_report = target4.validate_terminal_promotion(damaged)
        self.assertEqual(damaged_report["status"], "failed")
        self.assertIn(
            "terminal-promotion-existing-row-provenance",
            {item["code"] for item in damaged_report["issues"]},
        )

    def test_current_probe_keeps_promoted_tail_open(self) -> None:
        segments = promote.plan_segments(
            base_frame()["sourceSegments"],
            {"source": "binance_spot", "marketSymbol": "GFTUSDT", "priceFactor": 1.0},
            first_ms=50_000,
            last_ms=960_000,
            current=True,
            actual_local_end_ms=400_000,
        )
        self.assertEqual(len(segments), 3)
        self.assertEqual(segments[0]["source"], "binance_spot")
        self.assertEqual(repair.parse_iso_ms(segments[0]["start"]), 50_000)
        self.assertEqual(segments[1]["source"], "bybit")
        self.assertEqual(repair.parse_iso_ms(segments[1]["end"]), 460_000)
        self.assertEqual(segments[2]["source"], "binance_spot")
        self.assertEqual(repair.parse_iso_ms(segments[2]["start"]), 460_000)
        self.assertIsNone(segments[2]["end"])

    def test_same_terminal_source_extends_missing_prefix_to_first_actual(self) -> None:
        segments = promote.plan_segments(
            [
                {
                    "source": "bybit_spot",
                    "marketSymbol": "CELUSDT",
                    "priceFactor": 1.0,
                    "start": repair.iso_ms(500_000),
                    "end": None,
                }
            ],
            {"source": "bybit_spot", "marketSymbol": "CELUSDT", "priceFactor": 1.0},
            first_ms=100_000,
            last_ms=900_000,
            current=False,
        )
        self.assertEqual(len(segments), 1)
        self.assertEqual(repair.parse_iso_ms(segments[0]["start"]), 100_000)
        self.assertEqual(repair.parse_iso_ms(segments[0]["end"]), 960_000)

    def test_existing_earlier_source_is_preserved_without_start_regression(self) -> None:
        segments = promote.plan_segments(
            [
                {
                    "source": "binance_spot",
                    "marketSymbol": "PERPUSDT",
                    "priceFactor": 1.0,
                    "start": repair.iso_ms(100_000),
                    "end": repair.iso_ms(400_000),
                },
                {
                    "source": "bybit",
                    "marketSymbol": "PERPUSDT",
                    "priceFactor": 1.0,
                    "start": repair.iso_ms(400_000),
                    "end": None,
                },
            ],
            {"source": "binance", "marketSymbol": "PERPUSDT", "priceFactor": 1.0},
            first_ms=300_000,
            last_ms=900_000,
            current=True,
            actual_local_end_ms=600_000,
        )
        self.assertEqual(repair.parse_iso_ms(segments[0]["start"]), 100_000)
        self.assertEqual(segments[0]["source"], "binance_spot")
        self.assertEqual(repair.parse_iso_ms(segments[-1]["start"]), 660_000)
        self.assertEqual(segments[-1]["source"], "binance")

    def test_incomplete_cross_venue_probe_cannot_select(self) -> None:
        frame = base_frame()
        rows = [
            found("bybit", "GFTUSDT", 400_000),
            {
                "source": "binance_spot",
                "marketSymbol": "GFTUSDT",
                "priceFactor": 1.0,
                "status": "error",
                "lastRealMs": None,
                "error": "TLS failure",
            },
        ]
        with (
            patch.object(promote, "candidate_contracts", return_value=[{}, {}]),
            patch.object(promote, "audit_last_candidate", side_effect=rows),
        ):
            report = promote.audit_frame("GFT", frame, "2026-08-12T00:00:00+00:00")
        self.assertEqual(report["status"], "audit-incomplete")
        self.assertNotIn("plannedSegments", report)

    def test_audit_and_apply_extend_requested_start_with_proven_prefix(self) -> None:
        frame = base_frame()
        frame["source"] = "bybit_spot"
        frame["marketSymbol"] = "GFTUSDT"
        frame["terminalCandidate"].update(
            {"source": "bybit_spot", "marketSymbol": "GFTUSDT"}
        )
        frame["sourceSegments"][0].update(
            {"source": "bybit_spot", "marketSymbol": "GFTUSDT"}
        )
        row = found("bybit_spot", "GFTUSDT", 700_000)
        with (
            patch.object(promote, "candidate_contracts", return_value=[{}]),
            patch.object(promote, "audit_last_candidate", return_value=row),
            patch.object(
                promote,
                "probe_first_candle",
                return_value={
                    "status": "found",
                    "firstCandleMs": 50_000,
                    "url": "https://example.test/first",
                    "queryUrls": ["https://example.test/first"],
                },
            ),
        ):
            report = promote.audit_frame("GFT", frame, "2026-08-12T00:00:00+00:00")
        self.assertEqual(repair.parse_iso_ms(report["plannedRequestedStart"]), 50_000)
        self.assertTrue(report["terminalPromotion"]["prefixExtended"])
        self.assertEqual(
            repair.parse_iso_ms(report["plannedSegments"][0]["start"]), 50_000
        )
        promote.apply_audit(frame, report)
        self.assertEqual(repair.parse_iso_ms(frame["requestedStart"]), 50_000)
        self.assertEqual(target4.validate_terminal_promotion(frame)["status"], "passed")

    def test_apply_records_reversible_promotion_contract(self) -> None:
        frame = base_frame()
        report = {
            "plannedRequestedStart": repair.iso_ms(100_000),
            "selectedCandidate": {
                "source": "binance_spot",
                "marketSymbol": "GFTUSDT",
                "priceFactor": 1.0,
                "firstActualCandle": repair.iso_ms(300_000),
                "lastRealCandle": repair.iso_ms(720_000),
            },
            "plannedSegments": [
                {
                    "source": "bybit",
                    "marketSymbol": "GFTUSDT",
                    "priceFactor": 1.0,
                    "start": repair.iso_ms(100_000),
                    "end": repair.iso_ms(300_000),
                },
                {
                    "source": "binance_spot",
                    "marketSymbol": "GFTUSDT",
                    "priceFactor": 1.0,
                    "start": repair.iso_ms(300_000),
                    "end": repair.iso_ms(780_000),
                },
            ],
            "terminalPromotion": {"status": "promoted"},
            "terminalBoundary": {
                "status": "terminal-detected",
                "source": "binance_spot",
                "marketSymbol": "GFTUSDT",
            },
        }
        promote.apply_audit(frame, report)
        self.assertEqual(frame["source"], "binance_spot")
        self.assertEqual(repair.parse_iso_ms(frame["requestedEnd"]), 720_000)
        self.assertNotIn("coverageAudit", frame)
        self.assertEqual(frame["terminalCandidate"]["selection"], "terminal-promotion")

    def test_finalizer_reprobes_promoted_tail_and_converges_to_same_last_bar(self) -> None:
        frame = base_frame()
        report = {
            "plannedRequestedStart": repair.iso_ms(100_000),
            "selectedCandidate": {
                "source": "binance_spot",
                "marketSymbol": "GFTUSDT",
                "priceFactor": 1.0,
                "firstActualCandle": repair.iso_ms(300_000),
                "lastRealCandle": repair.iso_ms(720_000),
            },
            "plannedSegments": [
                {
                    "source": "binance_spot",
                    "marketSymbol": "GFTUSDT",
                    "priceFactor": 1.0,
                    "start": repair.iso_ms(100_000),
                    "end": repair.iso_ms(780_000),
                }
            ],
            "terminalPromotion": {"status": "promoted"},
            "terminalBoundary": {
                "status": "terminal-detected",
                "source": "binance_spot",
                "marketSymbol": "GFTUSDT",
            },
        }
        promote.apply_audit(frame, report)
        # The previous snapshot is intentionally retained by the finalizer,
        # even though promotion already closed requestedEnd to the terminal.
        frame["terminalBoundary"].update(
            {
                "requestedSnapshot": repair.iso_ms(1_200_000),
                "lastRealCandle": repair.iso_ms(720_000),
            }
        )
        row = [720_000, "1", "2", "0.5", "1.5", "10"]
        with patch.object(terminals.market, "get_json", return_value=[row]):
            final = terminals.finalize_frame("GFT", "1m", frame, True)
        self.assertEqual(final["status"], "terminal-detected")
        self.assertEqual(repair.parse_iso_ms(frame["requestedEnd"]), 720_000)
        self.assertEqual(repair.parse_iso_ms(frame["sourceSegments"][-1]["end"]), 780_000)
        self.assertEqual(frame["terminalBoundary"]["source"], "binance_spot")

    def test_validator_rejects_non_latest_published_promotion(self) -> None:
        frame = base_frame()
        frame.update(
            {
                "source": "bybit",
                "marketSymbol": "GFTUSDT",
                "terminalBoundary": {"source": "bybit", "marketSymbol": "GFTUSDT"},
                "terminalPromotion": {
                    "status": "retained",
                    "selectionPolicy": "latest-real-candle-across-supported-exact-base-venues",
                    "requestedSnapshot": repair.iso_ms(1_000_000),
                    "checkedAt": "2026-08-12T00:00:00+00:00",
                    "selectedCandidate": {
                        "source": "bybit",
                        "marketSymbol": "GFTUSDT",
                        "firstActualCandle": repair.iso_ms(100_000),
                        "lastRealCandle": repair.iso_ms(400_000),
                        "lastEvidenceUrl": "https://example.test/last",
                        "firstEvidenceUrl": "https://example.test/first",
                    },
                    "candidateEvidence": [
                        {
                            "source": "bybit",
                            "marketSymbol": "GFTUSDT",
                            "status": "found",
                            "lastRealCandle": repair.iso_ms(400_000),
                            "evidenceUrl": "https://example.test/a",
                        },
                        {
                            "source": "binance_spot",
                            "marketSymbol": "GFTUSDT",
                            "status": "found",
                            "lastRealCandle": repair.iso_ms(700_000),
                            "evidenceUrl": "https://example.test/b",
                        },
                    ],
                },
            }
        )
        report = target4.validate_terminal_promotion(frame)
        self.assertEqual(report["status"], "failed")
        self.assertIn("terminal-promotion-not-latest", {row["code"] for row in report["issues"]})


if __name__ == "__main__":
    unittest.main()
