from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import unittest

from prune_history_v2_generations import prune


class PruneHistoryV2Tests(unittest.TestCase):
    def test_only_unreferenced_generation_is_removed_after_apply(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            keep = root / "BTC" / "1m" / "generations" / "keep"
            stale = root / "BTC" / "1m" / "generations" / "stale"
            keep.mkdir(parents=True)
            stale.mkdir(parents=True)
            (keep / "chunk-00000.json").write_text("[]", encoding="utf-8")
            (stale / "chunk-00000.json").write_text("[1]", encoding="utf-8")
            legacy_chunks = root / "BTC" / "1m" / "chunks"
            legacy_chunks.mkdir()
            (legacy_chunks / "old.json").write_text("[2]", encoding="utf-8")
            legacy_overview = root / "BTC" / "1m" / "overview.json"
            legacy_overview.write_text("[3]", encoding="utf-8")
            (root / "index.json").write_text(
                json.dumps({
                    "version": "history-v2",
                    "partial": False,
                    "sourceIndexFingerprint": {"sha256": "fixture"},
                    "symbols": {
                        "BTC": {
                            "timeframes": {
                                "1m": {
                                    "chunks": [{"relativeFile": "BTC/1m/generations/keep/chunk-00000.json"}],
                                    "overview": {"relativeFile": "BTC/1m/generations/keep/overview.json"},
                                }
                            }
                        }
                    }
                }),
                encoding="utf-8",
            )
            dry = prune(root)
            self.assertFalse(dry["applied"])
            self.assertEqual(dry["staleGenerations"], 1)
            self.assertEqual(len(dry["legacyArtifacts"]), 2)
            self.assertGreater(dry["legacyBytes"], 0)
            self.assertTrue(stale.is_dir())
            applied = prune(root, True)
            self.assertEqual(applied["staleGenerations"], 1)
            self.assertTrue(keep.is_dir())
            self.assertFalse(stale.exists())
            self.assertTrue(legacy_chunks.exists())
            self.assertTrue(legacy_overview.exists())
            legacy_applied = prune(root, True, True)
            self.assertTrue(legacy_applied["includeLegacy"])
            self.assertFalse(legacy_chunks.exists())
            self.assertFalse(legacy_overview.exists())

    def test_generation_newer_than_index_is_deferred(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "BTC" / "1m" / "generations").mkdir(parents=True)
            (root / "index.json").write_text(json.dumps({"symbols": {}}), encoding="utf-8")
            in_progress = root / "BTC" / "1m" / "generations" / "in-progress"
            in_progress.mkdir()
            chunk = in_progress / "chunk.json"
            chunk.write_text("[]", encoding="utf-8")
            index_mtime = (root / "index.json").stat().st_mtime_ns
            os.utime(chunk, ns=(index_mtime + 1_000_000, index_mtime + 1_000_000))

            report = prune(root, True)
            self.assertEqual(report["staleGenerations"], 0)
            self.assertEqual(report["deferredNewerThanIndex"], ["BTC/1m/generations/in-progress"])
            self.assertTrue(in_progress.exists())

    def test_malformed_reference_aborts_without_deleting(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            candidate = root / "BTC" / "1m" / "generations" / "candidate"
            candidate.mkdir(parents=True)
            (candidate / "chunk.json").write_text("[]", encoding="utf-8")
            (root / "index.json").write_text(
                json.dumps(
                    {
                        "symbols": {
                            "BTC": {
                                "timeframes": {
                                    "1m": {
                                        "chunks": [{"relativeFile": "../escape.json"}],
                                        "overview": {"relativeFile": "BTC/1m/overview.json"},
                                    }
                                }
                            }
                        }
                    }
                ),
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "unsafe artifact"):
                prune(root, True)
            self.assertTrue(candidate.exists())

    def test_include_legacy_requires_complete_fingerprinted_generation_index(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            legacy = root / "BTC" / "1m" / "chunks"
            legacy.mkdir(parents=True)
            (legacy / "old.json").write_text("[]", encoding="utf-8")
            (root / "index.json").write_text(
                json.dumps(
                    {
                        "version": "history-v2",
                        "partial": True,
                        "symbols": {
                            "BTC": {
                                "timeframes": {
                                    "1m": {
                                        "chunks": [],
                                        "overview": {"relativeFile": "BTC/1m/overview.json"},
                                    }
                                }
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "complete history-v2 index"):
                prune(root, True, True)
            self.assertTrue(legacy.exists())


if __name__ == "__main__":
    unittest.main()
