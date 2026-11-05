from __future__ import annotations

import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import full_trade_event_coverage as coverage


def utc(value: str) -> int:
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp())


def trade(row_id: int, base: str, entry: str | None, exit_time: str | None, duration: float | None = 1) -> dict:
    return {
        "canonicalKey": f"full:{row_id}",
        "sourceRowId": row_id,
        "curated5PctId": row_id if row_id == 1 else None,
        "baseSymbol": base,
        "entryTime": entry,
        "exitTime": exit_time,
        "rawEntryTime": entry,
        "rawExitTime": exit_time if exit_time is not None else "bad source time",
        "durationMinutes": duration,
    }


class FullTradeEventCoverageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.public = self.root / "public"
        (self.public / "data" / "history" / "AAA").mkdir(parents=True)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def write_frame(self, timeframe: str, times: list[int]) -> dict:
        path = self.public / "data" / "history" / "AAA" / f"{timeframe}.json"
        path.write_text(json.dumps([{"time": value, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0} for value in times]), encoding="utf-8")
        return {"file": f"/data/history/AAA/{timeframe}.json", "count": len(times)}

    def index(self, times_by_frame: dict[str, list[int]]) -> dict:
        return {
            "version": "test",
            "symbols": {
                "AAA": {
                    "timeframes": {
                        timeframe: self.write_frame(timeframe, times_by_frame[timeframe])
                        for timeframe in coverage.TIMEFRAMES
                    }
                }
            },
        }

    def test_distinguishes_exact_gap_range_symbol_and_invalid_time(self) -> None:
        zero = utc("2024-01-01T00:00:00")
        frames = {timeframe: [zero, zero + coverage.INTERVAL_SECONDS[timeframe] * 2] for timeframe in coverage.TIMEFRAMES}
        bundle = {
            "version": "test",
            "trades": [
                trade(1, "AAA", "2024-01-01 08:00:00", "2024-01-01 08:01:00"),
                trade(2, "AAA", "2023-12-31 07:00:00", None),
                trade(3, "BBB", "2024-01-01 08:00:00", "2024-01-01 08:01:00"),
            ],
        }
        report = coverage.build_coverage_report(bundle, self.index(frames), self.public, chunk_size=257)
        rows = {item["canonicalKey"]: item for item in report["trades"]}
        self.assertEqual(rows["full:1"]["timeframes"]["1m"]["entry"]["status"], "exact")
        self.assertEqual(rows["full:1"]["timeframes"]["1m"]["exit"]["status"], "gap")
        self.assertEqual(rows["full:2"]["timeframes"]["1m"]["entry"]["status"], "out_of_range")
        self.assertEqual(rows["full:2"]["timeframes"]["1m"]["exit"]["status"], "invalid_time")
        self.assertEqual(rows["full:3"]["timeframes"]["1m"]["entry"]["status"], "missing_symbol")
        self.assertEqual(report["inputs"]["missingDatasetBaseCount"], 1)

    def test_scans_each_frame_once_even_for_duplicate_event_buckets(self) -> None:
        zero = utc("2024-01-01T00:00:00")
        frames = {timeframe: [zero] for timeframe in coverage.TIMEFRAMES}
        calls: dict[str, int] = {}

        def scanner(path: Path, wanted: set[int], chunk_size: int) -> dict:
            calls[path.name] = calls.get(path.name, 0) + 1
            return coverage.scan_frame_times(path, wanted, chunk_size)

        bundle = {
            "version": "test",
            "trades": [
                trade(1, "AAA", "2024-01-01 08:00:01", "2024-01-01 08:00:59"),
                trade(2, "AAA", "2024-01-01 08:00:02", "2024-01-01 08:00:58"),
            ],
        }
        report = coverage.build_coverage_report(bundle, self.index(frames), self.public, scanner=scanner)
        self.assertEqual(calls, {f"{timeframe}.json": 1 for timeframe in coverage.TIMEFRAMES})
        self.assertEqual(report["summary"]["frameScanCount"], len(coverage.TIMEFRAMES))
        self.assertEqual(report["summary"]["eventStatusCounts"], {"exact": 24})

    def test_negative_duration_is_independent_from_event_coverage(self) -> None:
        zero = utc("2024-01-01T00:00:00")
        frames = {timeframe: [zero] for timeframe in coverage.TIMEFRAMES}
        bundle = {
            "version": "test",
            "trades": [trade(7, "AAA", "2024-01-01 08:00:59", "2024-01-01 08:00:01", -1)],
        }
        report = coverage.build_coverage_report(bundle, self.index(frames), self.public)
        row = report["trades"][0]
        self.assertEqual(row["durationAssessment"]["status"], "negative")
        self.assertTrue(row["durationAssessment"]["eventsAssessedIndependently"])
        self.assertEqual(row["status"], "exact")
        self.assertEqual(report["summary"]["negativeDurationTradeCount"], 1)

    def test_count_mismatch_is_a_frame_error_not_a_gap(self) -> None:
        zero = utc("2024-01-01T00:00:00")
        frames = {timeframe: [zero, zero + coverage.INTERVAL_SECONDS[timeframe] * 2] for timeframe in coverage.TIMEFRAMES}
        index = self.index(frames)
        index["symbols"]["AAA"]["timeframes"]["1m"]["count"] = 99
        bundle = {"version": "test", "trades": [trade(1, "AAA", "2024-01-01 08:00:00", "2024-01-01 08:01:00")]}
        report = coverage.build_coverage_report(bundle, index, self.public)
        event = report["trades"][0]["timeframes"]["1m"]["exit"]
        self.assertEqual(event["status"], "frame_error")

    def test_stream_scanner_does_not_repeat_tokens_from_overlap(self) -> None:
        times = [1_700_000_000 + index * 60 for index in range(50)]
        path = self.public / "data" / "history" / "AAA" / "overlap.json"
        path.write_text(
            json.dumps([{"time": value, "open": 1, "high": 1, "low": 1, "close": 1} for value in times], separators=(",", ":")),
            encoding="utf-8",
        )
        result = coverage.scan_frame_times(path, {times[0], times[-1]}, chunk_size=257)
        self.assertEqual(result["count"], len(times))
        self.assertEqual(result["first"], times[0])
        self.assertEqual(result["last"], times[-1])
        self.assertEqual(result["found"], {times[0], times[-1]})

    def test_stream_scanner_waits_for_delimiter_when_digits_are_split(self) -> None:
        path = self.public / "data" / "history" / "AAA" / "split-digits.json"
        prefix = b'[{"time":'
        timestamp = b"1700000000"
        payload = prefix + timestamp + b',"open":1}]'
        path.write_bytes(payload)
        # The first block ends inside the timestamp.  It must not emit the
        # truncated prefix as a separate candle time.
        chunk_size = len(prefix) + 5
        self.assertEqual(list(coverage.iter_candle_times(path, chunk_size)), [1_700_000_000])

    def test_rejects_paths_outside_public_root(self) -> None:
        self.assertIsNone(coverage.resolve_public_file(self.public, "/outside/history.json"))
        self.assertIsNone(coverage.resolve_public_file(self.public, "/data/../../secret.json"))


if __name__ == "__main__":
    unittest.main()
