from __future__ import annotations

import hashlib
import sys
import tempfile
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))
import formal_bound_plan as formal  # noqa: E402
import orchestrate_full_history_stage as orchestrator  # noqa: E402


TON_BUILDER = "validation/build_v9_ton_business_unavailable_evidence.py"


class FormalV9ToolchainBindingTests(unittest.TestCase):
    def _binding(self, root: Path, paths: tuple[str, ...]) -> dict[str, object]:
        files: list[dict[str, object]] = []
        for position, relative in enumerate(paths):
            source = root / relative
            source.parent.mkdir(parents=True, exist_ok=True)
            payload = f"formal-v9-tool-{position}:{relative}\n".encode("utf-8")
            source.write_bytes(payload)
            files.append(
                {
                    "path": relative,
                    "byteLength": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                }
            )
        return {
            "schemaVersion": formal.TOOLCHAIN_SCHEMA,
            "files": files,
            "bundleSha256": formal._toolchain_bundle_sha(files),
        }

    def test_formal_v9_allowlist_exactly_matches_orchestrator(self) -> None:
        self.assertEqual(
            formal.V9_TOOLCHAIN_SOURCE_PATHS,
            orchestrator.TOOLCHAIN_SOURCE_PATHS,
        )
        self.assertIn(TON_BUILDER, formal.V9_TOOLCHAIN_SOURCE_PATHS)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binding = self._binding(root, formal.V9_TOOLCHAIN_SOURCE_PATHS)
            state = {"toolchainBundleSha256": binding["bundleSha256"]}
            self.assertEqual(
                formal._verify_toolchain(
                    root,
                    {"toolchain": binding},
                    state,
                    source_paths=formal.V9_TOOLCHAIN_SOURCE_PATHS,
                ),
                binding["bundleSha256"],
            )

    def test_formal_rejects_v9_binding_missing_ton_builder(self) -> None:
        missing = tuple(
            path
            for path in formal.V9_TOOLCHAIN_SOURCE_PATHS
            if path != TON_BUILDER
        )
        self.assertEqual(len(missing) + 1, len(formal.V9_TOOLCHAIN_SOURCE_PATHS))
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binding = self._binding(root, missing)
            state = {"toolchainBundleSha256": binding["bundleSha256"]}
            with self.assertRaisesRegex(
                formal.BoundPlanAuthorizationError,
                "toolchain allow-list drifted",
            ):
                formal._verify_toolchain(
                    root,
                    {"toolchain": binding},
                    state,
                    source_paths=formal.V9_TOOLCHAIN_SOURCE_PATHS,
                )


if __name__ == "__main__":
    unittest.main()
