"""Deep self-check for generated history-v2 chunks, manifests, and overviews.

The validator recomputes every selected overview from the immutable v1 source,
checks artifact byte lengths and SHA-256 digests, compares chunk payloads with
the exact source slices, and proves chunk ordering/non-overlap and frame counts.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

try:
    from . import full_history_contract as history_contract
    from .build_history_v2 import (
        CHUNK_SIZE,
        FORMAT_VERSION,
        OVERVIEW_MAX_POINTS,
        SEMANTIC_METADATA_VERSION,
        TIMEFRAME_SECONDS,
        aggregate_overview_stream,
        iter_json_array,
        iter_one_bar_per_segment,
        normalize_names,
        normalize_timeframes,
        read_json,
        scan_candle_file,
        sha256_file,
        source_frame_semantics_sha256,
        utc_iso,
    )
except ImportError:  # Running as ``python validation/validate_history_v2.py``.
    import full_history_contract as history_contract  # type: ignore[no-redef]
    from build_history_v2 import (  # type: ignore[no-redef]
        CHUNK_SIZE,
        FORMAT_VERSION,
        OVERVIEW_MAX_POINTS,
        SEMANTIC_METADATA_VERSION,
        TIMEFRAME_SECONDS,
        aggregate_overview_stream,
        iter_json_array,
        iter_one_bar_per_segment,
        normalize_names,
        normalize_timeframes,
        read_json,
        scan_candle_file,
        sha256_file,
        source_frame_semantics_sha256,
        utc_iso,
    )


def artifact_path(output_root: Path, metadata: dict[str, Any]) -> Path:
    relative = metadata.get("relativeFile")
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        raise ValueError("artifact has no safe relativeFile")
    path = (output_root / relative).resolve()
    try:
        path.relative_to(output_root.resolve())
    except ValueError as error:
        raise ValueError(f"artifact escapes output root: {relative}") from error
    return path


def verify_artifact_file(
    output_root: Path,
    metadata: dict[str, Any],
    label: str,
    errors: list[str],
    public_prefix: str,
) -> Path | None:
    """Verify one published artifact without loading its JSON payload."""

    try:
        path = artifact_path(output_root, metadata)
        relative = metadata["relativeFile"]
        expected_url = f"{public_prefix.rstrip('/')}/{relative}"
        if metadata.get("file") != expected_url:
            errors.append(f"{label}: public file URL mismatch")
        if not path.is_file():
            errors.append(f"{label}: missing artifact {path}")
            return None
        byte_length, digest = sha256_file(path)
        if byte_length != metadata.get("byteLength"):
            errors.append(f"{label}: byteLength mismatch ({byte_length} != {metadata.get('byteLength')})")
        if digest != metadata.get("sha256"):
            errors.append(f"{label}: sha256 mismatch")
        return path
    except (KeyError, OSError, TypeError, ValueError) as error:
        errors.append(f"{label}: {error}")
        return None


def check_artifact(
    output_root: Path,
    metadata: dict[str, Any],
    expected_rows: Sequence[dict[str, Any]],
    label: str,
    errors: list[str],
    public_prefix: str,
) -> list[dict[str, Any]] | None:
    try:
        path = verify_artifact_file(output_root, metadata, label, errors, public_prefix)
        if path is None:
            return None
        rows = read_json(path)
        if not isinstance(rows, list):
            errors.append(f"{label}: artifact payload is not an array")
            return None
        if len(rows) != metadata.get("count"):
            errors.append(f"{label}: metadata count mismatch ({len(rows)} != {metadata.get('count')})")
        if rows != list(expected_rows):
            errors.append(f"{label}: payload differs from exact recomputation/source slice")
        if rows:
            if metadata.get("start") != utc_iso(int(rows[0]["time"])):
                errors.append(f"{label}: start metadata mismatch")
            if metadata.get("end") != utc_iso(int(rows[-1]["time"])):
                errors.append(f"{label}: end metadata mismatch")
        return rows
    except (KeyError, OSError, TypeError, ValueError, json.JSONDecodeError) as error:
        errors.append(f"{label}: {error}")
        return None


def iter_chunk_rows(
    output_root: Path,
    chunks: Sequence[dict[str, Any]],
    label: str,
    errors: list[str],
    public_prefix: str,
    stats: list[dict[str, int]],
) -> Iterator[dict[str, Any]]:
    """Yield all v2 chunk rows in order while retaining only per-chunk stats."""

    for chunk_index, metadata in enumerate(chunks):
        path = verify_artifact_file(
            output_root,
            metadata,
            f"{label} chunk {chunk_index}",
            errors,
            public_prefix,
        )
        if path is None:
            raise ValueError(f"{label} chunk {chunk_index}: artifact is unavailable")
        count = 0
        start: int | None = None
        end: int | None = None
        for row in iter_json_array(path):
            if not isinstance(row, dict) or isinstance(row.get("time"), bool) or not isinstance(row.get("time"), int):
                raise ValueError(f"{label} chunk {chunk_index}: invalid candle object at row {count}")
            timestamp = int(row["time"])
            if start is None:
                start = timestamp
            end = timestamp
            count += 1
            yield row
        if count == 0 or start is None or end is None:
            raise ValueError(f"{label} chunk {chunk_index}: empty artifact")
        if metadata.get("count") != count:
            errors.append(
                f"{label} chunk {chunk_index}: metadata count mismatch ({count} != {metadata.get('count')})"
            )
        if metadata.get("start") != utc_iso(start):
            errors.append(f"{label} chunk {chunk_index}: start metadata mismatch")
        if metadata.get("end") != utc_iso(end):
            errors.append(f"{label} chunk {chunk_index}: end metadata mismatch")
        stats.append({"count": count, "start": start, "end": end})


def check_streamed_overview(
    output_root: Path,
    metadata: dict[str, Any],
    expected_rows: Iterator[dict[str, Any]],
    label: str,
    errors: list[str],
    public_prefix: str,
) -> tuple[int, int, bool]:
    """Compare a potentially soft-exceeded overview in bounded memory."""

    path = verify_artifact_file(output_root, metadata, label, errors, public_prefix)
    if path is None:
        return 0, 0, False
    actual_rows = iter(iter_json_array(path))
    expected_rows = iter(expected_rows)
    count = 0
    start: int | None = None
    end: int | None = None
    max_input_bars = 0
    exact = True
    mismatch_reported = False
    while True:
        try:
            expected = next(expected_rows)
            expected_done = False
        except StopIteration:
            expected = None
            expected_done = True
        try:
            actual = next(actual_rows)
            actual_done = False
        except StopIteration:
            actual = None
            actual_done = True
        if expected_done and actual_done:
            break
        if expected_done != actual_done:
            errors.append(f"{label}: payload row count differs from exact recomputation")
            break
        assert expected is not None and actual is not None
        if actual != expected and not mismatch_reported:
            errors.append(f"{label}: payload differs from exact recomputation")
            mismatch_reported = True
        timestamp = int(expected["time"])
        if start is None:
            start = timestamp
        end = timestamp
        input_count = int(expected["inputCount"])
        max_input_bars = max(max_input_bars, input_count)
        exact = exact and input_count == 1
        count += 1
    if metadata.get("count") != count:
        errors.append(f"{label}: metadata count mismatch ({count} != {metadata.get('count')})")
    if start is not None and metadata.get("start") != utc_iso(start):
        errors.append(f"{label}: start metadata mismatch")
    if end is not None and metadata.get("end") != utc_iso(end):
        errors.append(f"{label}: end metadata mismatch")
    return count, max_input_bars, exact


def validate_frame(
    output_root: Path,
    source_root: Path,
    source_index: dict[str, Any],
    symbol: str,
    timeframe: str,
    frame: dict[str, Any],
    errors: list[str],
    public_prefix: str,
) -> dict[str, int]:
    label = f"{symbol}/{timeframe}"
    source_frame = source_index.get("symbols", {}).get(symbol, {}).get("timeframes", {}).get(timeframe, {})
    source_path = history_contract.resolve_indexed_history_file(
        source_root,
        symbol,
        timeframe,
        source_frame.get("file") if isinstance(source_frame, dict) else None,
    )
    if source_path is None:
        errors.append(f"{label}: indexed v1 source is missing, unsafe, or non-canonical")
        return {"candles": 0, "chunks": 0, "overview": 0}
    source_relative = source_path.relative_to(source_root.resolve()).as_posix()
    chunks = frame.get("chunks")
    if not isinstance(chunks, list) or not chunks or not all(isinstance(item, dict) for item in chunks):
        errors.append(f"{label}: chunks metadata missing or invalid")
        return {"candles": 0, "chunks": 0, "overview": 0}
    for index, metadata in enumerate(chunks):
        if metadata.get("index") != index:
            errors.append(f"{label} chunk {index}: non-sequential chunk index {metadata.get('index')}")

    chunk_stats: list[dict[str, int]] = []
    chunk_rows = iter(iter_chunk_rows(output_root, chunks, label, errors, public_prefix, chunk_stats))
    source_position = 0

    def compare_source_row(source_row: dict[str, Any]) -> None:
        nonlocal source_position
        try:
            chunk_row = next(chunk_rows)
        except StopIteration as error:
            raise ValueError(f"{label}: chunks end before source row {source_position}") from error
        if chunk_row != source_row:
            raise ValueError(f"{label}: chunk payload differs from source at row {source_position}")
        source_position += 1

    try:
        scan = scan_candle_file(
            source_path,
            f"{label} source",
            TIMEFRAME_SECONDS[timeframe],
            compare_source_row,
        )
        try:
            next(chunk_rows)
        except StopIteration:
            pass
        else:
            raise ValueError(f"{label}: chunks contain rows after the source ends")
    except (OSError, TypeError, ValueError, json.JSONDecodeError) as error:
        errors.append(f"{label}: source/chunk streaming validation failed: {error}")
        return {"candles": 0, "chunks": len(chunks), "overview": 0}

    expected_chunk_count = (scan.count + CHUNK_SIZE - 1) // CHUNK_SIZE
    if len(chunks) != expected_chunk_count:
        errors.append(f"{label}: chunk count mismatch ({len(chunks)} != {expected_chunk_count})")
    if len(chunk_stats) != len(chunks):
        errors.append(f"{label}: not every chunk was completely verified")
    checked_chunk_rows = sum(item["count"] for item in chunk_stats)
    if checked_chunk_rows != scan.count:
        errors.append(f"{label}: verified chunk rows mismatch ({checked_chunk_rows} != {scan.count})")
    for index, item in enumerate(chunk_stats):
        expected_count = min(CHUNK_SIZE, scan.count - index * CHUNK_SIZE)
        if item["count"] != expected_count:
            errors.append(f"{label} chunk {index}: fixed chunk size mismatch")
        if index and item["start"] <= chunk_stats[index - 1]["end"]:
            errors.append(f"{label} chunk {index}: overlaps or reorders its predecessor")

    if frame.get("storageVersion") != 2:
        errors.append(f"{label}: storageVersion mismatch")
    if frame.get("intervalSeconds") != TIMEFRAME_SECONDS[timeframe]:
        errors.append(f"{label}: intervalSeconds mismatch")
    if frame.get("chunkSize") != CHUNK_SIZE:
        errors.append(f"{label}: chunkSize mismatch")
    if frame.get("file") is not None:
        errors.append(f"{label}: frame.file must be null so consumers cannot load the legacy monolith")
    if frame.get("count") != scan.count:
        errors.append(f"{label}: frame count mismatch ({frame.get('count')} != {scan.count})")
    if frame.get("start") != utc_iso(scan.start):
        errors.append(f"{label}: frame start mismatch")
    if frame.get("end") != utc_iso(scan.end):
        errors.append(f"{label}: frame end mismatch")
    if frame.get("gapCount") != scan.gap_count:
        errors.append(f"{label}: frame gapCount mismatch")

    overview_metadata = frame.get("overview")
    if not isinstance(overview_metadata, dict):
        errors.append(f"{label}: overview metadata missing")
        checked_overview = 0
        expected_max_input = 0
        expected_exact = False
    else:
        try:
            if scan.segment_lengths is None:
                checked_overview, expected_max_input, expected_exact = check_streamed_overview(
                    output_root,
                    overview_metadata,
                    iter_one_bar_per_segment(source_path, f"{label} source", TIMEFRAME_SECONDS[timeframe]),
                    f"{label} overview",
                    errors,
                    public_prefix,
                )
            else:
                expected_overview, recomputed_segments = aggregate_overview_stream(
                    source_path,
                    TIMEFRAME_SECONDS[timeframe],
                    scan.segment_lengths,
                )
                if recomputed_segments != scan.segment_count:
                    errors.append(f"{label}: overview continuity layout changed between passes")
                rows = check_artifact(
                    output_root,
                    overview_metadata,
                    expected_overview,
                    f"{label} overview",
                    errors,
                    public_prefix,
                )
                checked_overview = len(rows or [])
                expected_max_input = max(int(row["inputCount"]) for row in expected_overview)
                expected_exact = all(int(row["inputCount"]) == 1 for row in expected_overview)
        except (OSError, TypeError, ValueError, json.JSONDecodeError) as error:
            errors.append(f"{label}: overview recomputation failed: {error}")
            checked_overview = 0
            expected_max_input = 0
            expected_exact = False
        if overview_metadata.get("maxPoints") != OVERVIEW_MAX_POINTS:
            errors.append(f"{label}: overview maxPoints mismatch")
        soft_exceeded = scan.segment_count > OVERVIEW_MAX_POINTS
        declared_soft_exceeded = overview_metadata.get("maxPointsSoftExceeded", False)
        if declared_soft_exceeded is not soft_exceeded:
            errors.append(
                f"{label}: overview maxPointsSoftExceeded mismatch "
                f"({declared_soft_exceeded!r} != {soft_exceeded!r})"
            )
        if soft_exceeded and checked_overview != scan.segment_count:
            errors.append(f"{label}: soft-limit overview must retain exactly one point per real segment")
        if overview_metadata.get("maxInputBars") != expected_max_input:
            errors.append(f"{label}: overview maxInputBars mismatch")
        if overview_metadata.get("exact") is not expected_exact:
            errors.append(f"{label}: overview exact mismatch")
        if overview_metadata.get("sourceTimeframe") != timeframe:
            errors.append(f"{label}: overview sourceTimeframe mismatch")
        if overview_metadata.get("aggregation") != "contiguous-ohlcv-v1":
            errors.append(f"{label}: overview aggregation mismatch")
        if overview_metadata.get("segmentCount") != scan.segment_count:
            errors.append(f"{label}: overview segmentCount mismatch")

    expected_frame = {
        key: value
        for key, value in source_frame.items()
        if key not in {"file", "files", "chunks", "overview"}
    }
    expected_frame.update(
        {
            "storageVersion": 2,
            "intervalSeconds": TIMEFRAME_SECONDS[timeframe],
            "chunkSize": CHUNK_SIZE,
            "file": None,
            "legacyFile": source_frame.get("file"),
            "count": scan.count,
            "start": utc_iso(scan.start),
            "end": utc_iso(scan.end),
            "gapCount": scan.gap_count,
            "chunks": chunks,
            "overview": overview_metadata,
        }
    )
    if frame != expected_frame:
        errors.append(f"{label}: v2 frame does not exactly preserve v1 metadata plus generated storage fields")

    manifest_path = output_root / symbol / timeframe / "frame.json"
    try:
        manifest = read_json(manifest_path)
        source_size, source_sha = sha256_file(source_path)
        expected_input = {
            "relativeFile": source_relative,
            "byteLength": source_size,
            "sha256": source_sha,
            "semanticMetadataVersion": SEMANTIC_METADATA_VERSION,
            "semanticMetadataSha256": source_frame_semantics_sha256(
                source_index,
                symbol,
                timeframe,
            ),
        }
        if manifest.get("formatVersion") != FORMAT_VERSION:
            errors.append(f"{label}: frame manifest version mismatch")
        if manifest.get("chunkSize") != CHUNK_SIZE:
            errors.append(f"{label}: frame manifest chunkSize mismatch")
        if manifest.get("overviewMaxPoints") != OVERVIEW_MAX_POINTS:
            errors.append(f"{label}: frame manifest overviewMaxPoints mismatch")
        if manifest.get("publicPrefix") != public_prefix:
            errors.append(f"{label}: frame manifest publicPrefix mismatch")
        if manifest.get("input") != expected_input:
            errors.append(f"{label}: frame manifest input fingerprint mismatch")
        if manifest.get("frame") != frame:
            errors.append(f"{label}: frame manifest differs from index frame")
    except (OSError, TypeError, ValueError, json.JSONDecodeError) as error:
        errors.append(f"{label}: invalid frame manifest: {error}")

    return {"candles": scan.count, "chunks": len(chunks), "overview": checked_overview}


def validate_dataset(
    output_root: Path,
    source_root: Path,
    index_path: Path | None = None,
    symbols: set[str] | None = None,
    timeframes: set[str] | None = None,
) -> dict[str, Any]:
    output_root = output_root.resolve()
    source_root = source_root.resolve()
    index_path = (index_path or output_root / "index.json").resolve()
    index = read_json(index_path)
    source_index_path = source_root / "index.json"
    source_index_size, source_index_sha = sha256_file(source_index_path)
    source_index = read_json(source_index_path)
    errors: list[str] = []
    if not isinstance(index, dict) or not isinstance(source_index, dict):
        raise ValueError("v1 and v2 indexes must be JSON objects")
    if index.get("version") != FORMAT_VERSION:
        errors.append(f"index version is {index.get('version')!r}, expected {FORMAT_VERSION!r}")
    if index.get("chunkSize") != CHUNK_SIZE:
        errors.append(f"index chunkSize is {index.get('chunkSize')!r}, expected {CHUNK_SIZE}")
    if index.get("overviewMaxPoints") != OVERVIEW_MAX_POINTS:
        errors.append(
            f"index overviewMaxPoints is {index.get('overviewMaxPoints')!r}, expected {OVERVIEW_MAX_POINTS}"
        )

    public_prefix = index.get("publicPrefix")
    if not isinstance(public_prefix, str) or not public_prefix.startswith("/") or public_prefix.endswith("/"):
        errors.append("index publicPrefix must be a non-trailing-slash absolute URL path")
        public_prefix = "/data/history-v2"
    if index.get("sourceVersion") != source_index.get("version"):
        errors.append("index sourceVersion differs from v1 index version")
    if index.get("sourceIndex") != "/data/history/index.json":
        errors.append("index sourceIndex contract mismatch")
    expected_source_fingerprint = {
        "relativeFile": "index.json",
        "byteLength": source_index_size,
        "sha256": source_index_sha,
    }
    if index.get("sourceIndexFingerprint") != expected_source_fingerprint:
        errors.append("index sourceIndexFingerprint differs from the exact v1 index bytes")

    source_symbols = source_index.get("symbols", {})
    indexed_symbols = index.get("symbols", {})
    if not isinstance(source_symbols, dict) or not isinstance(indexed_symbols, dict):
        raise ValueError("v1 and v2 symbols fields must be objects")
    expected_frames: set[tuple[str, str]] = set()
    for symbol, symbol_record in source_symbols.items():
        if not isinstance(symbol_record, dict):
            errors.append(f"v1 symbol {symbol}: metadata is not an object")
            continue
        source_timeframes = symbol_record.get("timeframes", {})
        if not isinstance(source_timeframes, dict):
            errors.append(f"v1 symbol {symbol}: timeframes is not an object")
            continue
        for timeframe, source_frame in source_timeframes.items():
            if (
                timeframe in TIMEFRAME_SECONDS
                and isinstance(source_frame, dict)
                and source_frame.get("file")
                and int(source_frame.get("count", 0)) > 0
            ):
                expected_frames.add((symbol, timeframe))

    indexed_frames: set[tuple[str, str]] = set()
    for symbol, symbol_record in indexed_symbols.items():
        if not isinstance(symbol_record, dict):
            errors.append(f"v2 symbol {symbol}: metadata is not an object")
            continue
        indexed_timeframes = symbol_record.get("timeframes", {})
        if not isinstance(indexed_timeframes, dict):
            errors.append(f"v2 symbol {symbol}: timeframes is not an object")
            continue
        indexed_frames.update((symbol, timeframe) for timeframe in indexed_timeframes)

    missing_frames = sorted(expected_frames.difference(indexed_frames))
    extra_frames = sorted(indexed_frames.difference(expected_frames))
    if missing_frames:
        errors.append("v2 index is missing eligible v1 frames: " + ", ".join(f"{s}/{t}" for s, t in missing_frames))
    if extra_frames:
        errors.append("v2 index contains frames absent from eligible v1 data: " + ", ".join(f"{s}/{t}" for s, t in extra_frames))

    expected_symbol_names = {symbol for symbol, _ in expected_frames}
    if set(indexed_symbols) != expected_symbol_names:
        errors.append("v2 symbol set differs from symbols with eligible v1 frames")
    if index.get("symbolCount") != len(indexed_symbols) or index.get("symbolCount") != len(expected_symbol_names):
        errors.append("index symbolCount mismatch")
    if index.get("frameCount") != len(indexed_frames) or index.get("frameCount") != len(expected_frames):
        errors.append("index frameCount mismatch")
    if index.get("partial") is not False:
        errors.append("index partial must be false for final delivery")

    source_order = list(source_index.get("timeframes", TIMEFRAME_SECONDS))
    present_timeframes = {timeframe for _, timeframe in expected_frames}
    expected_timeframes = [timeframe for timeframe in source_order if timeframe in present_timeframes]
    expected_timeframes.extend(sorted(present_timeframes.difference(expected_timeframes)))
    if index.get("timeframes") != expected_timeframes:
        errors.append("index timeframe list/order differs from eligible v1 frames")

    for symbol in sorted(expected_symbol_names.intersection(indexed_symbols)):
        expected_symbol_metadata = {
            key: value for key, value in source_symbols[symbol].items() if key != "timeframes"
        }
        actual_symbol_metadata = {
            key: value for key, value in indexed_symbols[symbol].items() if key != "timeframes"
        }
        if actual_symbol_metadata != expected_symbol_metadata:
            errors.append(f"{symbol}: v2 symbol metadata differs from v1")

    totals = {"frames": 0, "candles": 0, "chunks": 0, "overview": 0}
    found_symbols: set[str] = set()
    found_timeframes: set[str] = set()
    for symbol, symbol_frame in indexed_symbols.items():
        if symbols is not None and symbol.upper() not in symbols:
            continue
        found_symbols.add(symbol.upper())
        for timeframe, frame in symbol_frame.get("timeframes", {}).items():
            if timeframes is not None and timeframe not in timeframes:
                continue
            found_timeframes.add(timeframe)
            if timeframe not in TIMEFRAME_SECONDS:
                errors.append(f"{symbol}/{timeframe}: unsupported timeframe")
                continue
            result = validate_frame(
                output_root,
                source_root,
                source_index,
                symbol,
                timeframe,
                frame,
                errors,
                public_prefix,
            )
            totals["frames"] += 1
            for key in ("candles", "chunks", "overview"):
                totals[key] += result[key]

    if symbols is not None:
        missing = sorted(symbols.difference(found_symbols))
        if missing:
            errors.append(f"selected symbols absent from v2 index: {', '.join(missing)}")
    if timeframes is not None:
        missing = sorted(timeframes.difference(found_timeframes))
        if missing:
            errors.append(f"selected timeframes absent from v2 index: {', '.join(missing)}")
    if totals["frames"] == 0:
        errors.append("no history-v2 frames matched the validation selection")

    final_source_index_size, final_source_index_sha = sha256_file(source_index_path)
    if (final_source_index_size, final_source_index_sha) != (source_index_size, source_index_sha):
        errors.append("v1 index changed during v2 validation")

    return {
        "status": "ok" if not errors else "failed",
        "index": str(index_path),
        "sourceIndexSha256": source_index_sha,
        "expectedSymbols": len(expected_symbol_names),
        "expectedFrames": len(expected_frames),
        "indexedFrames": len(indexed_frames),
        **totals,
        "errorCount": len(errors),
        "errors": errors,
    }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("public-runtime/data/history-v2"))
    parser.add_argument("--source-root", type=Path, default=Path("public/data/history"))
    parser.add_argument("--index", type=Path)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("validation/reports/history_v2_validation.json"),
        help="write the machine-readable validation report to this path",
    )
    parser.add_argument("--symbols", nargs="+", help="space- or comma-separated base symbols")
    parser.add_argument("--timeframes", nargs="+", help="space- or comma-separated timeframes")
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        report = validate_dataset(
            output_root=args.root,
            source_root=args.source_root,
            index_path=args.index,
            symbols=normalize_names(args.symbols),
            timeframes=normalize_timeframes(args.timeframes),
        )
    except Exception as error:  # noqa: BLE001 - one clear CLI failure envelope.
        report = {"status": "failed", "errorCount": 1, "errors": [str(error)]}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
