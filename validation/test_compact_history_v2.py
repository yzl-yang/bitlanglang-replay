import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from compact_history_v2 import compact_index
from verify_history_v2_compaction import verify


def write_json(path: Path, value: object) -> bytes:
    payload = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return payload


class CompactHistoryV2Tests(unittest.TestCase):
    def test_merges_adjacent_arrays_and_preserves_rows_and_overview(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            original = root / "original"
            compact = root / "compact"
            rows = [
                {"time": index, "open": index + 0.1, "high": index + 0.2, "low": index, "close": index + 0.15, "volume": index + 1}
                for index in range(6)
            ]
            source_chunks = []
            for index, chunk_rows in enumerate((rows[:3], rows[3:])):
                relative = f"BTC/1m/generations/source/chunks/{index:06d}.json"
                payload = write_json(original / relative, chunk_rows)
                source_chunks.append(
                    {
                        "index": index,
                        "file": f"/data/history-v2/{relative}",
                        "relativeFile": relative,
                        "count": len(chunk_rows),
                        "start": f"1970-01-01T00:00:0{chunk_rows[0]['time']}+00:00",
                        "end": f"1970-01-01T00:00:0{chunk_rows[-1]['time']}+00:00",
                        "byteLength": len(payload),
                        "sha256": hashlib.sha256(payload).hexdigest(),
                    }
                )
            overview_relative = "BTC/1m/generations/source/overview.json"
            overview_payload = write_json(original / overview_relative, [{"time": 0, "inputCount": 6}])
            overview = {
                "file": f"/data/history-v2/{overview_relative}",
                "relativeFile": overview_relative,
                "count": 1,
                "exact": False,
                "sourceTimeframe": "1m",
                "aggregation": "contiguous-ohlcv-v1",
                "maxInputBars": 6,
                "start": "1970-01-01T00:00:00Z",
                "end": "1970-01-01T00:00:00Z",
                "byteLength": len(overview_payload),
                "sha256": hashlib.sha256(overview_payload).hexdigest(),
            }
            frame = {
                "storageVersion": 2,
                "intervalSeconds": 60,
                "count": len(rows),
                "start": "1970-01-01T00:00:00+00:00",
                "end": "1970-01-01T00:00:05+00:00",
                "file": None,
                "chunks": source_chunks,
                "overview": overview,
            }
            write_json(
                original / "index.json",
                {
                    "version": "history-v2",
                    "chunkSize": 3,
                    "timeframes": ["1m"],
                    "symbols": {"BTC": {"timeframes": {"1m": frame}}},
                },
            )

            summary = compact_index(original, compact, chunk_size=4)
            self.assertEqual(summary["oldChunks"], 2)
            self.assertEqual(summary["newChunks"], 2)
            output_index = json.loads((compact / "index.json").read_text(encoding="utf-8"))
            output_frame = output_index["symbols"]["BTC"]["timeframes"]["1m"]
            self.assertEqual([chunk["count"] for chunk in output_frame["chunks"]], [4, 2])
            self.assertEqual(
                [row for chunk in output_frame["chunks"] for row in json.loads((compact / chunk["relativeFile"]).read_text(encoding="utf-8"))],
                rows,
            )
            self.assertEqual(
                (compact / output_frame["overview"]["relativeFile"]).read_bytes(),
                overview_payload,
            )
            report = verify(original, compact)
            self.assertEqual(report["status"], "ok", report)


if __name__ == "__main__":
    unittest.main()
