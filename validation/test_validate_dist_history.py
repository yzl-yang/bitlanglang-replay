from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest import mock

import validate_dist_history as validator


class ValidateDistHistoryTests(unittest.TestCase):
    def fixture(self, root: Path) -> tuple[Path, Path, str]:
        runtime = root / "public-runtime" / "data" / "history-v2"
        dist = root / "dist" / "data" / "history-v2"
        relative = "BTC/1m/generations/fingerprint/chunks/000000.json"
        payload = b'[{"time":0}]'
        artifact = runtime / relative
        artifact.parent.mkdir(parents=True)
        artifact.write_bytes(payload)
        overview_relative = "BTC/1m/generations/fingerprint/overview.json"
        overview = runtime / overview_relative
        overview.write_bytes(payload)
        frame_manifest = runtime / "BTC" / "1m" / "frame.json"
        frame_manifest.write_text("{}", encoding="utf-8")
        metadata = {
            "relativeFile": relative,
            "byteLength": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }
        overview_metadata = {
            "relativeFile": overview_relative,
            "byteLength": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }
        (runtime / "index.json").write_text(
            json.dumps(
                {
                    "symbols": {
                        "BTC": {
                            "timeframes": {
                                "1m": {"chunks": [metadata], "overview": overview_metadata}
                            }
                        }
                    }
                },
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        shutil.copytree(runtime, dist)
        (dist / "BTC" / "1m" / "frame.json").unlink()
        return runtime, dist, relative

    def run_validator(self, root: Path, runtime: Path, dist: Path) -> int:
        (root / "validation" / "reports").mkdir(parents=True)
        with (
            mock.patch.object(validator, "ROOT", root),
            mock.patch.object(validator, "RUNTIME", runtime),
            mock.patch.object(validator, "DIST", dist),
        ):
            return validator.main()

    def test_exact_runtime_tree_passes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime, dist, _ = self.fixture(root)
            self.assertEqual(self.run_validator(root, runtime, dist), 0)

    def test_unreferenced_manifest_difference_and_extra_file_fail(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime, dist, _ = self.fixture(root)
            (dist / "BTC" / "1m" / "frame.json").write_text('{"changed":true}', encoding="utf-8")
            extra = dist / "data" / "history" / "forbidden.json"
            extra.parent.mkdir(parents=True)
            extra.write_text("[]", encoding="utf-8")
            self.assertEqual(self.run_validator(root, runtime, dist), 1)

    def test_runtime_and_dist_cannot_agree_on_bytes_that_violate_index_hash(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime, dist, relative = self.fixture(root)
            (runtime / relative).write_text("[]", encoding="utf-8")
            (dist / relative).write_text("[]", encoding="utf-8")
            self.assertEqual(self.run_validator(root, runtime, dist), 1)

    def test_delivery_root_rejects_packaged_v1_history(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime, dist, _ = self.fixture(root)
            legacy = root / "dist" / "data" / "history" / "index.json"
            legacy.parent.mkdir(parents=True)
            legacy.write_text("{}", encoding="utf-8")
            self.assertEqual(self.run_validator(root, runtime, dist), 1)
            report = json.loads(
                (root / "validation" / "reports" / "target4_dist_validation.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(report["legacyV1Roots"], ["data/history"])


if __name__ == "__main__":
    unittest.main()
