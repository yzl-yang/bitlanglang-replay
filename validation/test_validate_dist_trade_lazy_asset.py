from __future__ import annotations

import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parent))
import validate_dist_trade_lazy_asset as validator


class DistTradeLazyAssetValidationTests(unittest.TestCase):
    asset_name = "trades-all.assessed-AbC123xy.json"

    def source_payload(self) -> dict:
        return {
            "version": validator.EXPECTED_VERSION,
            "tradeCount": validator.EXPECTED_TRADE_COUNT,
            "curated5PctCount": validator.EXPECTED_CURATED_COUNT,
            "datasetManifest": {
                "assessment": {"schemaVersion": "full-trade-assessment-v1"},
            },
            "trades": [
                {
                    "canonicalKey": f"full:{row_id}",
                    "sourceRowId": row_id,
                    "curated5PctId": row_id if row_id <= validator.EXPECTED_CURATED_COUNT else None,
                    "dataScopeStatus": "full_history_validated",
                }
                for row_id in range(1, validator.EXPECTED_TRADE_COUNT + 1)
            ],
        }

    def fixture(self, root: Path, *, manifest: str | None = None) -> tuple[Path, Path, Path]:
        source = root / "src/data/trades-all.assessed.json"
        dist = root / "dist"
        assets = dist / "assets"
        source.parent.mkdir(parents=True)
        assets.mkdir(parents=True)
        source.write_text(
            json.dumps(self.source_payload(), ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        emitted = assets / self.asset_name
        shutil.copyfile(source, emitted)
        (assets / "index-AbC123xy.js").write_text(
            # The schema literal is a legitimate response validator; unlike a
            # serialized version:... payload field it is not embedded data.
            f'const schema="trades-all-v1";export const u=new URL("./{self.asset_name}",import.meta.url).href;',
            encoding="utf-8",
        )
        (assets / "index-AbC123xy.css").write_text("body{color:#fff}", encoding="utf-8")
        (dist / "index.html").write_text(
            '<!doctype html><html><head><link rel="stylesheet" href="/assets/index-AbC123xy.css"></head>'
            '<body><script type="module" src="/assets/index-AbC123xy.js"></script></body></html>',
            encoding="utf-8",
        )
        if manifest is not None:
            manifest_path = dist / manifest
            manifest_path.parent.mkdir(parents=True, exist_ok=True)
            manifest_path.write_text(
                json.dumps(
                    {
                        "index.html": {
                            "file": "assets/index-AbC123xy.js",
                            "src": "index.html",
                            "isEntry": True,
                            "css": ["assets/index-AbC123xy.css"],
                            "assets": [f"assets/{self.asset_name}"],
                        },
                        "src/data/trades-all.assessed.json": {
                            "file": f"assets/{self.asset_name}",
                            "src": "src/data/trades-all.assessed.json",
                        },
                    },
                    separators=(",", ":"),
                ),
                encoding="utf-8",
            )
        return source, dist, emitted

    def validate(self, source: Path, dist: Path) -> dict:
        return validator.validate_dist_trade_asset(source, dist)

    def assert_failed_with(self, report: dict, text: str) -> None:
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any(text in error for error in report["errors"]), report["errors"])

    def test_exact_lazy_asset_and_index_relationship_pass_without_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source, dist, emitted = self.fixture(Path(temporary))
            report = self.validate(source, dist)
            self.assertEqual(report["status"], "passed", report["errors"])
            self.assertFalse(report["manifestPresent"])
            self.assertEqual(report["emittedAsset"]["file"], f"assets/{self.asset_name}")
            self.assertEqual(report["source"]["sha256"], report["emittedAsset"]["sha256"])
            self.assertEqual(report["emittedAsset"]["byteLength"], emitted.stat().st_size)
            self.assertEqual(report["emittedAsset"]["entryReferrers"], ["assets/index-AbC123xy.js"])

    def test_standard_and_root_vite_manifest_shapes_pass(self) -> None:
        for manifest in (".vite/manifest.json", "manifest.json"):
            with self.subTest(manifest=manifest), tempfile.TemporaryDirectory() as temporary:
                source, dist, _ = self.fixture(Path(temporary), manifest=manifest)
                report = self.validate(source, dist)
                self.assertEqual(report["status"], "passed", report["errors"])
                self.assertTrue(report["manifestPresent"])

    def test_duplicate_unhashed_or_byte_drifted_assets_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source, dist, emitted = self.fixture(Path(temporary))
            emitted.write_bytes(emitted.read_bytes() + b"\n")
            report = self.validate(source, dist)
            self.assert_failed_with(report, "bytes/SHA-256 differ")

            shutil.copyfile(source, dist / "assets/trades-all.json")
            duplicate = self.validate(source, dist)
            self.assert_failed_with(duplicate, "exactly one hashed")

            (dist / "assets/trades-all.json").unlink()
            shutil.copyfile(source, dist / "assets/innocent-looking-data.json")
            renamed_duplicate = self.validate(source, dist)
            self.assert_failed_with(renamed_duplicate, "exactly one byte-identical")

    def test_raw_or_unassessed_source_cannot_make_the_dist_gate_green(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source, dist, _ = self.fixture(Path(temporary))
            payload = json.loads(source.read_text(encoding="utf-8"))
            payload["datasetManifest"].pop("assessment")
            payload["trades"][0]["dataScopeStatus"] = "not_assessed"
            source.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
            shutil.copyfile(source, dist / "assets" / self.asset_name)
            report = self.validate(source, dist)
            self.assert_failed_with(report, "no full-trade assessment binding")
            self.assertTrue(any("is not assessed" in error for error in report["errors"]), report["errors"])

    def test_unreferenced_or_eagerly_preloaded_asset_fails(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source, dist, _ = self.fixture(Path(temporary))
            entry = dist / "assets/index-AbC123xy.js"
            entry.write_text("export const ok=true", encoding="utf-8")
            self.assert_failed_with(self.validate(source, dist), "no entry-reachable JavaScript references")

            entry.write_text(f'new URL("./{self.asset_name}",import.meta.url)', encoding="utf-8")
            index = dist / "index.html"
            index.write_text(
                index.read_text(encoding="utf-8").replace(
                    "</head>",
                    f'<link rel="preload" as="fetch" href="/assets/{self.asset_name}"></head>',
                ),
                encoding="utf-8",
            )
            self.assert_failed_with(self.validate(source, dist), "directly references or preloads")

    def test_embedded_payload_marker_and_oversize_entry_fail(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source, dist, _ = self.fixture(Path(temporary))
            entry = dist / "assets/index-AbC123xy.js"
            entry.write_text(
                f'const x={{version:"trades-all-v1",tradeCount:4808,trades:[]}};new URL("./{self.asset_name}",import.meta.url)',
                encoding="utf-8",
            )
            self.assert_failed_with(self.validate(source, dist), "embeds a full-trade payload marker")

            entry.write_bytes(
                f'new URL("./{self.asset_name}",import.meta.url);'.encode("utf-8")
                + b"x" * validator.MAIN_JS_MAX_BYTES
            )
            self.assert_failed_with(self.validate(source, dist), "not below 1 MiB")

    def test_entire_json_or_large_trade_fragment_embedded_in_code_fails(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source, dist, _ = self.fixture(Path(temporary))
            entry = dist / "assets/index-AbC123xy.js"
            entry.write_bytes(source.read_bytes())
            entire = self.validate(source, dist)
            self.assert_failed_with(entire, "embeds a full-trade payload marker")

            entry.write_text(
                f'const rows=[{{canonicalKey:"full:1"}},{{canonicalKey:"full:4808"}}];new URL("./{self.asset_name}",import.meta.url)',
                encoding="utf-8",
            )
            fragment = self.validate(source, dist)
            self.assert_failed_with(fragment, "embeds a full-trade payload marker")

            entry.write_text(
                "const rows=["
                + ",".join(f'{{canonicalKey:"full:{row_id}"}}' for row_id in range(1, 40))
                + f'];new URL("./{self.asset_name}",import.meta.url)',
                encoding="utf-8",
            )
            large_fragment = self.validate(source, dist)
            self.assert_failed_with(large_fragment, "too many canonical full-trade keys")

    def test_manifest_entry_mismatch_and_path_escape_fail(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source, dist, _ = self.fixture(Path(temporary), manifest=".vite/manifest.json")
            manifest_path = dist / ".vite/manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["index.html"]["isEntry"] = False
            manifest["index.html"]["assets"] = ["../outside.json"]
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            report = self.validate(source, dist)
            self.assert_failed_with(report, "no isEntry")
            self.assertTrue(any("escapes" in error for error in report["errors"]), report["errors"])

    def test_encoded_index_path_escape_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source, dist, _ = self.fixture(Path(temporary))
            (dist / "index.html").write_text(
                '<script type="module" src="/%2e%2e/outside.js"></script>',
                encoding="utf-8",
            )
            self.assert_failed_with(self.validate(source, dist), "escapes")


if __name__ == "__main__":
    unittest.main()
