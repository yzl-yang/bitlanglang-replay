"""Verify that the production build contains the exact validated v2 assets."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / "public-runtime" / "data" / "history-v2"
DIST = ROOT / "dist" / "data" / "history-v2"
DEPLOYMENT_ONLY_EXCLUDED_NAMES = {"frame.json"}


def digest(path: Path) -> tuple[int, str]:
    sha = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            size += len(block)
            sha.update(block)
    return size, sha.hexdigest()


def inventory(root: Path) -> dict[str, Path]:
    return {
        path.relative_to(root).as_posix(): path
        for path in root.rglob("*")
        if path.is_file()
    }


def safe_relative(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("artifact lacks relativeFile")
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError(f"unsafe artifact relativeFile: {value!r}")
    return relative.as_posix()


def main() -> int:
    errors: list[str] = []
    legacy_v1_roots = [
        ROOT / "dist" / "data" / "history",
        ROOT / "dist" / "data" / "history-v1",
    ]
    present_legacy_v1_roots = [path for path in legacy_v1_roots if path.exists()]
    if present_legacy_v1_roots:
        errors.append(
            "dist contains forbidden legacy v1 history roots: "
            + ", ".join(str(path.relative_to(ROOT / "dist")).replace("\\", "/") for path in present_legacy_v1_roots)
        )
    runtime_index = RUNTIME / "index.json"
    dist_index = DIST / "index.json"
    if not runtime_index.is_file() or not dist_index.is_file():
        errors.append("runtime or dist index is missing")
        index = {"symbols": {}}
    else:
        if runtime_index.read_bytes() != dist_index.read_bytes():
            errors.append("dist index differs from validated runtime index")
        try:
            index = json.loads(runtime_index.read_text(encoding="utf-8"))
            if not isinstance(index, dict):
                raise ValueError("runtime index is not a JSON object")
        except (OSError, ValueError, json.JSONDecodeError) as error:
            errors.append(f"runtime index is invalid: {error}")
            index = {"symbols": {}}

    runtime_files = inventory(RUNTIME) if RUNTIME.is_dir() else {}
    deployable_runtime_files = {
        relative: path
        for relative, path in runtime_files.items()
        if path.name not in DEPLOYMENT_ONLY_EXCLUDED_NAMES
    }
    dist_files = inventory(DIST) if DIST.is_dir() else {}
    missing_from_dist = sorted(set(deployable_runtime_files).difference(dist_files))
    extra_in_dist = sorted(set(dist_files).difference(deployable_runtime_files))
    if missing_from_dist:
        errors.append(
            f"dist is missing {len(missing_from_dist)} runtime files: "
            + ", ".join(missing_from_dist[:10])
        )
    if extra_in_dist:
        errors.append(
            f"dist contains {len(extra_in_dist)} files absent from runtime: "
            + ", ".join(extra_in_dist[:10])
        )

    runtime_digests: dict[str, tuple[int, str]] = {}
    dist_digests: dict[str, tuple[int, str]] = {}
    checked_files = 0
    checked_bytes = 0
    tree_mismatches = 0
    for relative in sorted(set(deployable_runtime_files).intersection(dist_files)):
        runtime_digest = digest(deployable_runtime_files[relative])
        dist_digest = digest(dist_files[relative])
        runtime_digests[relative] = runtime_digest
        dist_digests[relative] = dist_digest
        checked_files += 1
        checked_bytes += runtime_digest[0]
        if runtime_digest != dist_digest:
            tree_mismatches += 1
            if tree_mismatches <= 20:
                errors.append(f"runtime/dist byte mismatch: {relative}")
    if tree_mismatches > 20:
        errors.append(f"runtime/dist has {tree_mismatches - 20} additional mismatched files")

    checked_artifacts = 0
    checked_artifact_bytes = 0
    for symbol, symbol_record in index.get("symbols", {}).items():
        for timeframe, frame in symbol_record.get("timeframes", {}).items():
            artifacts = [*frame.get("chunks", []), frame.get("overview", {})]
            for artifact in artifacts:
                try:
                    relative = safe_relative(artifact.get("relativeFile") if isinstance(artifact, dict) else None)
                except ValueError as error:
                    errors.append(f"{symbol}/{timeframe}: {error}")
                    continue
                runtime_digest = runtime_digests.get(relative)
                dist_digest = dist_digests.get(relative)
                if runtime_digest is None:
                    errors.append(f"{symbol}/{timeframe}: runtime artifact missing: {relative}")
                    continue
                if dist_digest is None:
                    errors.append(f"{symbol}/{timeframe}: dist artifact missing: {relative}")
                    continue
                size, sha = runtime_digest
                if size != artifact.get("byteLength") or sha != artifact.get("sha256"):
                    errors.append(f"{symbol}/{timeframe}: runtime artifact metadata hash mismatch: {relative}")
                if dist_digest != runtime_digest:
                    errors.append(f"{symbol}/{timeframe}: dist artifact differs from runtime: {relative}")
                checked_artifacts += 1
                checked_artifact_bytes += size

    report = {
        "status": "ok" if not errors else "failed",
        "files": checked_files,
        "runtimeFiles": len(runtime_files),
        "excludedRuntimeFiles": len(runtime_files) - len(deployable_runtime_files),
        "artifacts": checked_artifacts,
        "bytes": checked_bytes,
        "artifactBytes": checked_artifact_bytes,
        "missingFiles": len(missing_from_dist),
        "extraFiles": len(extra_in_dist),
        "treeMismatches": tree_mismatches,
        "legacyV1Roots": [
            str(path.relative_to(ROOT / "dist")).replace("\\", "/")
            for path in present_legacy_v1_roots
        ],
        "errorCount": len(errors),
        "errors": errors,
    }
    output = ROOT / "validation" / "reports" / "target4_dist_validation.json"
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
