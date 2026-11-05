"""Compare a compact history-v2 tree with its original validated tree.

The compactor already walks every source candle and checks source counts and
strict time ordering while it writes the new tree. This verifier adds a
post-write contract: every frame keeps its coverage/count metadata, every
overview keeps its validated hash, every new chunk range is contiguous in the
published sequence, and deterministic rows from several symbols/timeframes
are byte-for-byte equal after JSON decoding.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def digest(path: Path) -> str:
    sha = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            sha.update(block)
    return sha.hexdigest()


def artifact(root: Path, metadata: dict[str, Any]) -> Path:
    relative = metadata.get("relativeFile")
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
        raise ValueError(f"invalid relativeFile: {relative!r}")
    path = (root / relative).resolve()
    path.relative_to(root.resolve())
    return path


def frame_keys(index: dict[str, Any]) -> set[tuple[str, str]]:
    return {
        (symbol, timeframe)
        for symbol, record in index.get("symbols", {}).items()
        for timeframe in record.get("timeframes", {})
    }


def sample_positions(count: int, chunk_size: int) -> list[int]:
    if count <= 0:
        return []
    candidates = {
        0,
        1,
        count // 3,
        count // 2,
        (count * 2) // 3,
        max(0, count - 2),
        count - 1,
    }
    for boundary in (chunk_size - 1, chunk_size, chunk_size * 2 - 1, chunk_size * 2):
        if 0 <= boundary < count:
            candidates.add(boundary)
    return sorted(candidates)


def row_at(root: Path, frame: dict[str, Any], position: int) -> dict[str, Any]:
    offset = 0
    for chunk in frame.get("chunks", []):
        count = int(chunk["count"])
        if position < offset + count:
            rows = read_json(artifact(root, chunk))
            return rows[position - offset]
        offset += count
    raise IndexError(f"row position {position} is outside frame count {frame.get('count')}")


def verify(original_root: Path, compact_root: Path) -> dict[str, Any]:
    original_root = original_root.resolve()
    compact_root = compact_root.resolve()
    original_index = read_json(original_root / "index.json")
    compact_index = read_json(compact_root / "index.json")
    errors: list[str] = []

    original_keys = frame_keys(original_index)
    compact_keys = frame_keys(compact_index)
    if original_keys != compact_keys:
        missing = sorted(original_keys - compact_keys)
        extra = sorted(compact_keys - original_keys)
        if missing:
            errors.append(f"missing frames: {missing[:10]}")
        if extra:
            errors.append(f"extra frames: {extra[:10]}")

    frame_count = 0
    overview_count = 0
    new_chunk_count = 0
    sampled_rows = 0
    sample_cases: list[tuple[str, str]] = []
    preferred = [("BTC", "1m"), ("ETH", "5m"), ("LUNA", "4h"), ("PEPE", "1d")]
    for candidate in preferred:
        if candidate in original_keys and candidate in compact_keys:
            sample_cases.append(candidate)
    if len(sample_cases) < 4:
        sample_cases.extend(sorted(original_keys - set(sample_cases))[: 4 - len(sample_cases)])

    for symbol, timeframe in sorted(original_keys & compact_keys):
        old_frame = original_index["symbols"][symbol]["timeframes"][timeframe]
        new_frame = compact_index["symbols"][symbol]["timeframes"][timeframe]
        frame_count += 1
        for field in ("count", "start", "end", "intervalSeconds", "marketSymbol", "priceFactor", "gapCount"):
            if old_frame.get(field) != new_frame.get(field):
                errors.append(f"{symbol}/{timeframe}: frame field changed: {field}")
        old_count = int(old_frame.get("count", 0))
        new_chunks = new_frame.get("chunks", [])
        new_chunk_count += len(new_chunks)
        if sum(int(chunk.get("count", 0)) for chunk in new_chunks) != old_count:
            errors.append(f"{symbol}/{timeframe}: compact chunk counts do not sum to frame count")
        if [int(chunk.get("index", -1)) for chunk in new_chunks] != list(range(len(new_chunks))):
            errors.append(f"{symbol}/{timeframe}: compact chunk indexes are not contiguous")
        if new_chunks and (new_chunks[0].get("start") != old_frame.get("start") or new_chunks[-1].get("end") != old_frame.get("end")):
            errors.append(f"{symbol}/{timeframe}: compact chunk envelope changed")

        old_overview = old_frame.get("overview") or {}
        new_overview = new_frame.get("overview") or {}
        if old_overview.get("sha256") != new_overview.get("sha256"):
            errors.append(f"{symbol}/{timeframe}: overview hash changed")
        if old_overview:
            overview_count += 1
            try:
                new_overview_path = artifact(compact_root, new_overview)
                if not new_overview_path.is_file() or digest(new_overview_path) != new_overview.get("sha256"):
                    errors.append(f"{symbol}/{timeframe}: compact overview hash does not match its file")
            except (OSError, ValueError) as error:
                errors.append(f"{symbol}/{timeframe}: compact overview missing: {error}")

        if (symbol, timeframe) in sample_cases:
            for position in sample_positions(old_count, int(compact_index.get("chunkSize", 150_000))):
                try:
                    old_row = row_at(original_root, old_frame, position)
                    new_row = row_at(compact_root, new_frame, position)
                except (OSError, ValueError, IndexError, KeyError, TypeError) as error:
                    errors.append(f"{symbol}/{timeframe}: unable to sample row {position}: {error}")
                    continue
                sampled_rows += 1
                if old_row != new_row:
                    errors.append(f"{symbol}/{timeframe}: row {position} changed")

    return {
        "status": "ok" if not errors else "failed",
        "frames": frame_count,
        "overviews": overview_count,
        "newChunks": new_chunk_count,
        "sampleCases": [f"{symbol}/{timeframe}" for symbol, timeframe in sample_cases],
        "sampledRows": sampled_rows,
        "errorCount": len(errors),
        "errors": errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-root", type=Path, required=True)
    parser.add_argument("--compact-root", type=Path, required=True)
    args = parser.parse_args()
    try:
        report = verify(args.original_root, args.compact_root)
    except Exception as error:  # noqa: BLE001 - expose one clear validation envelope.
        report = {"status": "failed", "errorCount": 1, "errors": [str(error)]}
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
