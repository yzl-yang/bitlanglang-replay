"""Compact validated history-v2 chunks without changing candle values.

The existing runtime already stores plain JSON arrays of Candle objects. This
tool only concatenates adjacent arrays into larger arrays, rewrites the index
metadata, and copies each existing overview byte-for-byte. It never downloads,
derives, rounds, interpolates, or deletes source history.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


DEFAULT_CHUNK_SIZE = 150_000
FORMAT_VERSION = "history-v2"
PUBLIC_PREFIX = "/data/history-v2"


def json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(json_bytes(value))


def sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            size += len(block)
            digest.update(block)
    return size, digest.hexdigest()


def utc_iso(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def safe_artifact_path(root: Path, relative: str) -> Path:
    path = (root / Path(relative)).resolve()
    try:
        path.relative_to(root.resolve())
    except ValueError as error:
        raise ValueError(f"artifact escapes root: {relative}") from error
    return path


def generation_name(symbol: str, timeframe: str, frame: dict[str, Any], chunk_size: int) -> str:
    identity = {
        "symbol": symbol,
        "timeframe": timeframe,
        "chunkSize": chunk_size,
        "sourceChunks": [item.get("sha256") for item in frame.get("chunks", [])],
        "sourceOverview": (frame.get("overview") or {}).get("sha256"),
    }
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"compact-{chunk_size}-{hashlib.sha256(encoded).hexdigest()[:32]}"


def artifact_metadata(
    output_root: Path,
    relative: str,
    index: int,
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    path = safe_artifact_path(output_root, relative)
    byte_length, digest = sha256_file(path)
    return {
        "index": index,
        "file": f"{PUBLIC_PREFIX}/{relative}",
        "relativeFile": relative,
        "count": len(rows),
        "start": utc_iso(int(rows[0]["time"])),
        "end": utc_iso(int(rows[-1]["time"])),
        "byteLength": byte_length,
        "sha256": digest,
    }


def compact_frame(
    source_root: Path,
    output_root: Path,
    symbol: str,
    timeframe: str,
    source_frame: dict[str, Any],
    chunk_size: int,
) -> dict[str, Any]:
    source_chunks = sorted(source_frame.get("chunks", []), key=lambda item: int(item["index"]))
    if not source_chunks:
        return copy.deepcopy(source_frame)

    generation = generation_name(symbol, timeframe, source_frame, chunk_size)
    output_frame_root = output_root / symbol / timeframe
    output_generation_root = output_frame_root / "generations" / generation
    output_chunks_root = output_generation_root / "chunks"
    output_chunks_root.mkdir(parents=True, exist_ok=True)

    compact_chunks: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    last_time: int | None = None
    total_rows = 0
    chunk_index = 0

    def publish(rows: list[dict[str, Any]]) -> None:
        nonlocal chunk_index
        relative = (
            f"{symbol}/{timeframe}/generations/{generation}/chunks/{chunk_index:06d}.json"
        )
        path = safe_artifact_path(output_root, relative)
        path.write_bytes(json_bytes(rows))
        compact_chunks.append(artifact_metadata(output_root, relative, chunk_index, rows))
        chunk_index += 1

    for source_chunk in source_chunks:
        relative = source_chunk["relativeFile"]
        source_path = safe_artifact_path(source_root, relative)
        rows = read_json(source_path)
        if not isinstance(rows, list) or len(rows) != int(source_chunk["count"]):
            raise ValueError(
                f"{symbol}/{timeframe} source chunk {source_chunk['index']} count mismatch"
            )
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("time"), (int, float)):
                raise ValueError(f"{symbol}/{timeframe} contains an invalid candle row")
            current_time = int(row["time"])
            if last_time is not None and current_time <= last_time:
                raise ValueError(f"{symbol}/{timeframe} candle order is not strictly increasing")
            last_time = current_time
        pending.extend(rows)
        total_rows += len(rows)
        while len(pending) >= chunk_size:
            publish(pending[:chunk_size])
            del pending[:chunk_size]

    if pending:
        publish(pending)
    if total_rows != int(source_frame["count"]):
        raise ValueError(
            f"{symbol}/{timeframe} total count mismatch: {total_rows} != {source_frame['count']}"
        )

    overview = source_frame.get("overview")
    compact_overview = None
    if isinstance(overview, dict) and overview.get("relativeFile"):
        overview_relative = f"{symbol}/{timeframe}/generations/{generation}/overview.json"
        source_overview = safe_artifact_path(source_root, overview["relativeFile"])
        output_overview = safe_artifact_path(output_root, overview_relative)
        output_overview.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source_overview, output_overview)
        compact_overview = copy.deepcopy(overview)
        compact_overview["file"] = f"{PUBLIC_PREFIX}/{overview_relative}"
        compact_overview["relativeFile"] = overview_relative
        compact_overview["byteLength"], compact_overview["sha256"] = sha256_file(output_overview)

    compact_frame_data = copy.deepcopy(source_frame)
    compact_frame_data.update(
        {
            "storageVersion": 2,
            "chunkSize": chunk_size,
            "file": None,
            "chunks": compact_chunks,
            "overview": compact_overview,
        }
    )

    source_manifest_path = source_root / symbol / timeframe / "frame.json"
    if source_manifest_path.is_file():
        manifest = read_json(source_manifest_path)
        manifest["formatVersion"] = FORMAT_VERSION
        manifest["chunkSize"] = chunk_size
        manifest["frame"] = compact_frame_data
        write_json(output_frame_root / "frame.json", manifest)

    return compact_frame_data


def compact_index(
    source_root: Path,
    output_root: Path,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    force: bool = False,
) -> dict[str, int]:
    source_root = source_root.resolve()
    output_root = output_root.resolve()
    if output_root.exists():
        if not force:
            raise FileExistsError(f"output already exists: {output_root}")
        shutil.rmtree(output_root)
    output_root.mkdir(parents=True)

    source_index = read_json(source_root / "index.json")
    output_index = copy.deepcopy(source_index)
    output_index["chunkSize"] = chunk_size
    output_index["compactedFrom"] = {
        "formatVersion": FORMAT_VERSION,
        "chunkSize": source_index.get("chunkSize"),
        "sourceIndexSha256": hashlib.sha256((source_root / "index.json").read_bytes()).hexdigest(),
    }
    output_index["generatedAt"] = datetime.now(timezone.utc).isoformat()

    frames = 0
    old_chunks = 0
    new_chunks = 0
    for symbol, symbol_record in source_index.get("symbols", {}).items():
        timeframes = symbol_record.get("timeframes", {})
        for timeframe, source_frame in timeframes.items():
            if not isinstance(source_frame, dict):
                continue
            if source_frame.get("chunks"):
                compacted = compact_frame(
                    source_root,
                    output_root,
                    symbol,
                    timeframe,
                    source_frame,
                    chunk_size,
                )
                output_index["symbols"][symbol]["timeframes"][timeframe] = compacted
                frames += 1
                old_chunks += len(source_frame.get("chunks", []))
                new_chunks += len(compacted.get("chunks", []))
            else:
                source_manifest = source_root / symbol / timeframe / "frame.json"
                if source_manifest.is_file():
                    destination = output_root / symbol / timeframe / "frame.json"
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(source_manifest, destination)

    write_json(output_root / "index.json", output_index)
    file_count = sum(1 for path in output_root.rglob("*") if path.is_file())
    return {
        "frames": frames,
        "oldChunks": old_chunks,
        "newChunks": new_chunks,
        "files": file_count,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    if args.chunk_size <= 0:
        parser.error("--chunk-size must be positive")
    summary = compact_index(args.source_root, args.output_root, args.chunk_size, args.force)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
