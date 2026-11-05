"""Prune only unreferenced history-v2 generation directories.

The v2 builder intentionally leaves older content-addressed generations in
place so an interrupted build can never invalidate the currently published
index.  After the new index has passed deep validation this helper can remove
directories that the published index does not reference.  It is dry-run by
default and never removes frame manifests or the global index.  Legacy direct
``chunks/`` and ``overview.json`` artifacts are reported but require the
additional explicit ``--include-legacy`` flag before removal.  Generations and
legacy artifacts newer than the published index are deferred because they may
belong to an in-progress or interrupted build.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_V2_ROOT = ROOT / "public-runtime" / "data" / "history-v2"


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def referenced_artifacts(index: dict[str, Any]) -> set[Path]:
    result: set[Path] = set()
    symbols = index.get("symbols")
    if not isinstance(symbols, dict):
        raise ValueError("history-v2 index has no symbols object")
    for symbol_name, symbol in symbols.items():
        if not isinstance(symbol, dict) or not isinstance(symbol.get("timeframes"), dict):
            raise ValueError(f"invalid symbol record in history-v2 index: {symbol_name!r}")
        for timeframe, frame in symbol["timeframes"].items():
            if not isinstance(frame, dict) or not isinstance(frame.get("chunks"), list):
                raise ValueError(f"invalid frame in history-v2 index: {symbol_name}/{timeframe}")
            artifacts = [*frame["chunks"], frame.get("overview")]
            for artifact in artifacts:
                relative = artifact.get("relativeFile") if isinstance(artifact, dict) else None
                if not isinstance(relative, str) or not relative:
                    raise ValueError(f"artifact has no relativeFile: {symbol_name}/{timeframe}")
                path = Path(relative)
                if path.is_absolute() or ".." in path.parts:
                    raise ValueError(f"unsafe artifact relativeFile: {relative!r}")
                result.add(path)
    return result


def referenced_generation_roots(artifacts: set[Path]) -> set[Path]:
    result: set[Path] = set()
    for artifact in artifacts:
        parts = artifact.parts
        try:
            marker = parts.index("generations")
        except ValueError:
            continue
        if marker != 2 or marker + 2 >= len(parts):
            raise ValueError(f"invalid generation artifact path: {artifact.as_posix()}")
        result.add(Path(*parts[: marker + 2]))
    return result


def generation_directories(root: Path) -> list[Path]:
    return sorted(
        child
        for generations in root.glob("*/*/generations")
        if generations.is_dir()
        for child in generations.iterdir()
        if child.is_dir()
    )


def safe_relative(path: Path, root: Path) -> Path:
    resolved_root = root.resolve()
    resolved = path.resolve()
    relative = resolved.relative_to(resolved_root)
    if "generations" not in relative.parts or len(relative.parts) != 4:
        raise ValueError(f"refusing unexpected generation path: {path}")
    return relative


def safe_legacy_relative(path: Path, root: Path) -> Path:
    resolved_root = root.resolve()
    resolved = path.resolve()
    relative = resolved.relative_to(resolved_root)
    if len(relative.parts) != 3 or relative.name not in {"chunks", "overview.json"}:
        raise ValueError(f"refusing unexpected legacy artifact: {path}")
    return relative


def tree_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def latest_tree_mtime_ns(path: Path) -> int:
    if path.is_file():
        return path.stat().st_mtime_ns
    return max(
        [path.stat().st_mtime_ns]
        + [item.stat().st_mtime_ns for item in path.rglob("*") if item.is_file()]
    )


def prune(root: Path, apply: bool = False, include_legacy: bool = False) -> dict[str, Any]:
    root = root.resolve()
    index_path = root / "index.json"
    index_bytes = index_path.read_bytes()
    index = json.loads(index_bytes.decode("utf-8"))
    index_mtime_ns = index_path.stat().st_mtime_ns
    artifacts = referenced_artifacts(index)
    referenced = referenced_generation_roots(artifacts)
    existing = generation_directories(root)
    stale: list[Path] = []
    deferred: list[Path] = []
    stale_bytes = 0
    for directory in existing:
        relative = safe_relative(directory, root)
        if relative in referenced:
            continue
        latest_mtime_ns = latest_tree_mtime_ns(directory)
        if latest_mtime_ns > index_mtime_ns:
            deferred.append(directory)
            continue
        stale.append(directory)
        stale_bytes += tree_bytes(directory)

    legacy: list[Path] = []
    deferred_legacy: list[Path] = []
    legacy_bytes = 0
    for frame_root in sorted(path for path in root.glob("*/*") if path.is_dir()):
        candidates = (frame_root / "chunks", frame_root / "overview.json")
        for candidate in candidates:
            if not candidate.exists():
                continue
            relative = safe_legacy_relative(candidate, root)
            if candidate.is_dir():
                if any(
                    artifact.parts[: len(relative.parts)] == relative.parts
                    for artifact in artifacts
                ):
                    continue
            elif relative in artifacts:
                continue
            if latest_tree_mtime_ns(candidate) > index_mtime_ns:
                deferred_legacy.append(candidate)
                continue
            legacy.append(candidate)
            legacy_bytes += tree_bytes(candidate)

    if index_path.read_bytes() != index_bytes:
        raise RuntimeError("history-v2 index changed during pruning scan; nothing was removed")
    if include_legacy:
        if (
            index.get("version") != "history-v2"
            or index.get("partial") is not False
            or not isinstance(index.get("sourceIndexFingerprint"), dict)
        ):
            raise ValueError(
                "--include-legacy requires a complete history-v2 index with a v1 source fingerprint"
            )
        if any("generations" not in artifact.parts for artifact in artifacts):
            raise ValueError("--include-legacy requires every published artifact to use a generation path")
    if apply:
        for directory in stale:
            if index_path.read_bytes() != index_bytes:
                raise RuntimeError("history-v2 index changed during pruning; remaining generations were retained")
            # Re-resolve immediately before each destructive operation.
            safe_relative(directory, root)
            shutil.rmtree(directory)
        if include_legacy:
            for path in legacy:
                if index_path.read_bytes() != index_bytes:
                    raise RuntimeError(
                        "history-v2 index changed during pruning; remaining legacy artifacts were retained"
                    )
                safe_legacy_relative(path, root)
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink()
    return {
        "applied": apply,
        "includeLegacy": include_legacy,
        "referencedGenerations": len(referenced),
        "existingGenerations": len(existing),
        "staleGenerations": len(stale),
        "staleBytes": stale_bytes,
        "stale": [str(path.relative_to(root)).replace("\\", "/") for path in stale],
        "deferredNewerThanIndex": [
            str(path.relative_to(root)).replace("\\", "/") for path in deferred
        ],
        "legacyArtifacts": [str(path.relative_to(root)).replace("\\", "/") for path in legacy],
        "legacyBytes": legacy_bytes,
        "deferredLegacyNewerThanIndex": [
            str(path.relative_to(root)).replace("\\", "/") for path in deferred_legacy
        ],
        "totalRemovableBytes": stale_bytes + (legacy_bytes if include_legacy else 0),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=DEFAULT_V2_ROOT)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument(
        "--include-legacy",
        action="store_true",
        help="also remove unreferenced direct chunks/overview artifacts after a validated full v2 build",
    )
    args = parser.parse_args()
    print(json.dumps(prune(args.root, args.apply, args.include_legacy), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
