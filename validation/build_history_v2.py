"""Convert immutable history-v1 candle files into resumable history-v2 assets.

The converter never mutates ``public/data/history``.  Every source frame is
split into fixed 150,000-candle chunks and receives a chart overview targeting
at most 5,000 strictly aggregated bars.  Overview aggregation is performed
inside contiguous runs only, so a real gap is never hidden inside a synthetic
bar.  If the source itself contains more than 5,000 continuity runs, the limit
is explicitly marked as soft-exceeded and one bar per run is retained.

Each frame has its own atomically-written ``frame.json`` checkpoint.  A later
``--resume`` run verifies the input fingerprint and every generated artifact
before reusing it.  The public index is replaced atomically only after all
selected frames have completed successfully.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import math
import os
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO, Callable, Iterable, Iterator, Sequence

try:
    from .stream_history_merge import iter_json_array
    from . import full_history_contract as history_contract
except ImportError:  # Running as ``python validation/build_history_v2.py``.
    from stream_history_merge import iter_json_array  # type: ignore[no-redef]
    import full_history_contract as history_contract  # type: ignore[no-redef]


# 150k keeps individual 1m assets around the low tens of MB while reducing
# deployment file count by roughly 4x versus the original 25k layout.
CHUNK_SIZE = 150_000
OVERVIEW_MAX_POINTS = 5_000
FORMAT_VERSION = "history-v2"
SEMANTIC_METADATA_VERSION = 1
TIMEFRAME_SECONDS = {
    "1m": 60,
    "5m": 5 * 60,
    "15m": 15 * 60,
    "1h": 60 * 60,
    "4h": 4 * 60 * 60,
    "1d": 24 * 60 * 60,
}
REQUIRED_FIELDS = ("time", "open", "high", "low", "close", "volume")


def utc_iso(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def canonical_json_bytes(value: Any) -> bytes:
    """Serialize semantic metadata independently of dictionary insertion order."""

    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
        allow_nan=False,
    ).encode("utf-8")


def source_frame_semantics(
    source_index: dict[str, Any],
    symbol: str,
    timeframe: str,
) -> dict[str, Any]:
    """Return every source-index field that can change one v2 frame's meaning.

    Candle bytes alone do not describe provenance, units, requested boundaries,
    terminal evidence, or source eras.  The complete timeframe frame and the
    complete symbol-level metadata are therefore included.  Dataset-level
    semantic fields are included too, excluding only structural counters/order
    and the volatile generation timestamp.
    """

    source_symbol = source_index.get("symbols", {}).get(symbol)
    if not isinstance(source_symbol, dict):
        raise ValueError(f"source index has no symbol metadata for {symbol}")
    source_frame = source_symbol.get("timeframes", {}).get(timeframe)
    if not isinstance(source_frame, dict):
        raise ValueError(f"source index has no frame metadata for {symbol}/{timeframe}")
    dataset_metadata = {
        key: value
        for key, value in source_index.items()
        if key not in {"symbols", "timeframes", "generatedAt", "symbolCount", "frameCount"}
    }
    symbol_metadata = {key: value for key, value in source_symbol.items() if key != "timeframes"}
    return {
        "version": SEMANTIC_METADATA_VERSION,
        "dataset": dataset_metadata,
        "symbol": symbol_metadata,
        "frame": source_frame,
    }


def source_frame_semantics_sha256(
    source_index: dict[str, Any],
    symbol: str,
    timeframe: str,
) -> str:
    return hashlib.sha256(canonical_json_bytes(source_frame_semantics(source_index, symbol, timeframe))).hexdigest()


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    """Write *payload* beside the destination and atomically replace it."""

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("xb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


def atomic_write_json(path: Path, value: Any) -> bytes:
    payload = json_bytes(value)
    atomic_write_bytes(path, payload)
    return payload


def sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            size += len(block)
            digest.update(block)
    return size, digest.hexdigest()


def read_json(path: Path) -> Any:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def normalize_names(values: Sequence[str] | None) -> set[str] | None:
    if not values:
        return None
    result = {item.strip().upper() for value in values for item in value.split(",") if item.strip()}
    return result or None


def normalize_timeframes(values: Sequence[str] | None) -> set[str] | None:
    if not values:
        return None
    result = {item.strip() for value in values for item in value.split(",") if item.strip()}
    unknown = result.difference(TIMEFRAME_SECONDS)
    if unknown:
        raise ValueError(f"unsupported timeframes: {', '.join(sorted(unknown))}")
    return result or None


def _validated_candle(
    candle: Any,
    index: int,
    label: str,
    *,
    interval_seconds: int | None = None,
) -> tuple[dict[str, Any], int]:
    """Validate one source row without retaining any surrounding rows."""

    if not isinstance(candle, dict):
        raise ValueError(f"{label}: candle {index} is not an object")
    missing = [field for field in REQUIRED_FIELDS if field not in candle]
    if missing:
        raise ValueError(f"{label}: candle {index} missing {', '.join(missing)}")
    timestamp_value = candle["time"]
    number_values = [candle[field] for field in REQUIRED_FIELDS[1:]]
    if (
        isinstance(timestamp_value, bool)
        or not isinstance(timestamp_value, int)
        or any(isinstance(value, bool) or not isinstance(value, (int, float)) for value in number_values)
    ):
        raise ValueError(f"{label}: candle {index} contains a non-numeric value")

    timestamp = timestamp_value
    open_value, high_value, low_value, close_value, volume_value = (
        float(value) for value in number_values
    )
    if not all(
        math.isfinite(value)
        for value in (open_value, high_value, low_value, close_value, volume_value)
    ):
        raise ValueError(f"{label}: candle {index} contains an invalid numeric value")
    if (
        min(open_value, high_value, low_value, close_value) <= 0
        or volume_value < 0
        or low_value > min(open_value, close_value)
        or high_value < max(open_value, close_value)
        or high_value < low_value
    ):
        raise ValueError(f"{label}: candle {index} violates OHLCV invariants")
    if interval_seconds is not None and timestamp % interval_seconds:
        raise ValueError(f"{label}: candle {index} is not aligned to the {interval_seconds}s interval")
    return candle, timestamp


def validate_candles(candles: Any, label: str) -> list[dict[str, Any]]:
    """Compatibility validator for small fixtures and the v2 deep checker.

    Conversion itself uses :func:`scan_candle_file`; this list-based helper is
    retained so existing validation callers keep the same public contract.
    """

    if not isinstance(candles, list) or not candles:
        raise ValueError(f"{label}: expected a non-empty candle array")

    previous: int | None = None
    for index, value in enumerate(candles):
        _, timestamp = _validated_candle(value, index, label)
        if previous is not None and timestamp <= previous:
            raise ValueError(f"{label}: candle times are not strictly increasing at index {index}")
        previous = timestamp
    return candles


@dataclass(frozen=True)
class CandleScan:
    count: int
    start: int
    end: int
    segment_count: int
    segment_lengths: tuple[int, ...] | None

    @property
    def gap_count(self) -> int:
        return self.segment_count - 1


class StreamingChunkWriter:
    """Atomically write fixed-size JSON-array chunks one candle at a time."""

    def __init__(
        self,
        output_root: Path,
        relative_root: str,
        public_prefix: str,
        chunk_size: int = CHUNK_SIZE,
    ) -> None:
        self.output_root = output_root
        self.relative_root = relative_root.rstrip("/")
        self.public_prefix = public_prefix.rstrip("/")
        self.chunk_size = chunk_size
        self.artifacts: list[dict[str, Any]] = []
        self._handle: BinaryIO | None = None
        self._temporary: Path | None = None
        self._destination: Path | None = None
        self._digest: Any = None
        self._byte_length = 0
        self._count = 0
        self._start: int | None = None
        self._end: int | None = None

    def _write(self, payload: bytes) -> None:
        assert self._handle is not None and self._digest is not None
        self._handle.write(payload)
        self._digest.update(payload)
        self._byte_length += len(payload)

    def _open_chunk(self) -> None:
        index = len(self.artifacts)
        relative_file = f"{self.relative_root}/chunks/{index:06d}.json"
        destination = self.output_root / relative_file
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = destination.with_name(
            f".{destination.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
        )
        self._handle = temporary.open("xb")
        self._temporary = temporary
        self._destination = destination
        self._digest = hashlib.sha256()
        self._byte_length = 0
        self._count = 0
        self._start = None
        self._end = None
        self._write(b"[")

    def add(self, candle: dict[str, Any]) -> None:
        if self._handle is None:
            self._open_chunk()
        if self._count:
            self._write(b",")
        self._write(json_bytes(candle))
        timestamp = int(candle["time"])
        if self._start is None:
            self._start = timestamp
        self._end = timestamp
        self._count += 1
        if self._count == self.chunk_size:
            self._finalize_chunk()

    def _finalize_chunk(self) -> None:
        assert self._handle is not None
        assert self._temporary is not None and self._destination is not None
        assert self._digest is not None and self._start is not None and self._end is not None
        self._write(b"]")
        self._handle.flush()
        os.fsync(self._handle.fileno())
        self._handle.close()
        self._handle = None
        os.replace(self._temporary, self._destination)
        relative_file = self._destination.relative_to(self.output_root).as_posix()
        self.artifacts.append(
            {
                "index": len(self.artifacts),
                "file": f"{self.public_prefix}/{relative_file}",
                "relativeFile": relative_file,
                "count": self._count,
                "start": utc_iso(self._start),
                "end": utc_iso(self._end),
                "byteLength": self._byte_length,
                "sha256": self._digest.hexdigest(),
            }
        )
        self._temporary = None
        self._destination = None
        self._digest = None

    def finish(self) -> list[dict[str, Any]]:
        if self._handle is not None:
            self._finalize_chunk()
        return list(self.artifacts)

    def abort(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None
        if self._temporary is not None:
            self._temporary.unlink(missing_ok=True)
        self._temporary = None
        self._destination = None
        self._digest = None


class AtomicJsonArrayStream:
    """Write one arbitrary JSON array atomically without accumulating rows."""

    def __init__(self, destination: Path) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        self.destination = destination
        self.temporary = destination.with_name(
            f".{destination.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
        )
        self.handle: BinaryIO | None = self.temporary.open("xb")
        self.digest = hashlib.sha256()
        self.byte_length = 0
        self.count = 0
        self.start: int | None = None
        self.end: int | None = None
        self._write(b"[")

    def _write(self, payload: bytes) -> None:
        assert self.handle is not None
        self.handle.write(payload)
        self.digest.update(payload)
        self.byte_length += len(payload)

    def add(self, value: dict[str, Any]) -> None:
        if self.count:
            self._write(b",")
        self._write(json_bytes(value))
        timestamp = int(value["time"])
        if self.start is None:
            self.start = timestamp
        self.end = timestamp
        self.count += 1

    def finish(self) -> dict[str, Any]:
        if self.handle is None:
            raise RuntimeError("array writer is already closed")
        if not self.count or self.start is None or self.end is None:
            raise ValueError("cannot publish an empty overview array")
        self._write(b"]")
        self.handle.flush()
        os.fsync(self.handle.fileno())
        self.handle.close()
        self.handle = None
        os.replace(self.temporary, self.destination)
        return {
            "count": self.count,
            "start": self.start,
            "end": self.end,
            "byteLength": self.byte_length,
            "sha256": self.digest.hexdigest(),
        }

    def abort(self) -> None:
        if self.handle is not None:
            self.handle.close()
            self.handle = None
        self.temporary.unlink(missing_ok=True)


def scan_candle_file(
    path: Path,
    label: str,
    interval_seconds: int,
    row_consumer: Callable[[dict[str, Any]], None] | None = None,
    *,
    retained_segment_limit: int = OVERVIEW_MAX_POINTS,
) -> CandleScan:
    """Validate and summarize one array in a bounded-memory streaming pass."""

    if interval_seconds < 1:
        raise ValueError("interval_seconds must be positive")
    if retained_segment_limit < 1:
        raise ValueError("retained_segment_limit must be positive")
    count = 0
    start: int | None = None
    end: int | None = None
    previous: int | None = None
    segment_count = 0
    segment_lengths: list[int] | None = []
    for index, value in enumerate(iter_json_array(path)):
        candle, timestamp = _validated_candle(
            value,
            index,
            label,
            interval_seconds=interval_seconds,
        )
        if previous is not None and timestamp <= previous:
            raise ValueError(f"{label}: candle times are not strictly increasing at index {index}")
        if previous is None or timestamp - previous != interval_seconds:
            segment_count += 1
            if segment_lengths is not None:
                if segment_count <= retained_segment_limit:
                    segment_lengths.append(1)
                else:
                    # Once one point per real segment would exceed the normal
                    # overview budget, a second pass aggregates each segment
                    # dynamically.  Do not retain an unbounded Python list.
                    segment_lengths = None
        else:
            if segment_lengths is not None:
                segment_lengths[-1] += 1
        if row_consumer is not None:
            row_consumer(candle)
        if start is None:
            start = timestamp
        end = timestamp
        previous = timestamp
        count += 1
    if count == 0 or start is None or end is None:
        raise ValueError(f"{label}: expected a non-empty candle array")
    return CandleScan(
        count,
        start,
        end,
        segment_count,
        None if segment_lengths is None else tuple(segment_lengths),
    )


def contiguous_segments(candles: Sequence[dict[str, Any]], interval_seconds: int) -> list[Sequence[dict[str, Any]]]:
    """Split candles whenever the next opening is not exactly one interval away."""

    if not candles:
        return []
    starts = [0]
    for index in range(1, len(candles)):
        if int(candles[index]["time"]) - int(candles[index - 1]["time"]) != interval_seconds:
            starts.append(index)
    starts.append(len(candles))
    return [candles[starts[index] : starts[index + 1]] for index in range(len(starts) - 1)]


def allocate_overview_points(segment_lengths: Sequence[int], max_points: int) -> list[int]:
    """Allocate overview points without ever combining distinct segments.

    One output point per real continuity segment is the irreducible minimum.
    When that minimum itself exceeds ``max_points``, the limit becomes a
    documented soft limit and every segment still receives one point.  Losing
    a segment or merging across a gap would make the chart materially false.
    """

    if max_points < 1:
        raise ValueError("max_points must be positive")
    if not segment_lengths:
        return []
    if any(length < 1 for length in segment_lengths):
        raise ValueError("segments must be non-empty")
    if len(segment_lengths) > max_points:
        return [1] * len(segment_lengths)

    total = sum(segment_lengths)
    if total <= max_points:
        return list(segment_lengths)

    allocation = [1] * len(segment_lengths)
    capacity = [length - 1 for length in segment_lengths]
    remaining = min(max_points - len(segment_lengths), sum(capacity))
    total_capacity = sum(capacity)
    if remaining == 0 or total_capacity == 0:
        return allocation

    exact = [remaining * value / total_capacity for value in capacity]
    floors = [min(capacity[index], math.floor(value)) for index, value in enumerate(exact)]
    allocation = [allocation[index] + floors[index] for index in range(len(allocation))]
    left = remaining - sum(floors)
    order = sorted(
        range(len(segment_lengths)),
        key=lambda index: (exact[index] - floors[index], capacity[index], -index),
        reverse=True,
    )
    for index in order:
        if left == 0:
            break
        if allocation[index] < segment_lengths[index]:
            allocation[index] += 1
            left -= 1
    if left:
        raise AssertionError("overview allocation did not consume its point budget")
    return allocation


def aggregate_group(group: Sequence[dict[str, Any]]) -> dict[str, int | float]:
    first = group[0]
    last = group[-1]
    return {
        "time": int(first["time"]),
        "open": first["open"],
        "high": max(candle["high"] for candle in group),
        "low": min(candle["low"] for candle in group),
        "close": last["close"],
        "volume": math.fsum(float(candle["volume"]) for candle in group),
        "fromTime": int(first["time"]),
        "toTime": int(last["time"]),
        "inputCount": len(group),
    }


def aggregate_overview(
    candles: Sequence[dict[str, Any]], interval_seconds: int, max_points: int = OVERVIEW_MAX_POINTS
) -> tuple[list[dict[str, int | float]], int]:
    """Return strict OHLCV aggregation and the number of continuity segments."""

    segments = contiguous_segments(candles, interval_seconds)
    allocations = allocate_overview_points([len(segment) for segment in segments], max_points)
    overview: list[dict[str, int | float]] = []
    for segment, point_count in zip(segments, allocations):
        length = len(segment)
        for point in range(point_count):
            start = point * length // point_count
            end = (point + 1) * length // point_count
            overview.append(aggregate_group(segment[start:end]))
    return overview, len(segments)


def _aggregate_stream_group(
    take_row: Callable[[], dict[str, Any]],
    count: int,
) -> dict[str, int | float]:
    """Aggregate exactly *count* rows while ``math.fsum`` consumes lazily."""

    if count < 1:
        raise ValueError("overview groups must be non-empty")
    first: dict[str, Any] | None = None
    last: dict[str, Any] | None = None
    high: int | float | None = None
    low: int | float | None = None

    def volumes() -> Iterator[float]:
        nonlocal first, last, high, low
        for _ in range(count):
            row = take_row()
            if first is None:
                first = row
                high = row["high"]
                low = row["low"]
            else:
                if row["high"] > high:  # type: ignore[operator]
                    high = row["high"]
                if row["low"] < low:  # type: ignore[operator]
                    low = row["low"]
            last = row
            yield float(row["volume"])

    volume = math.fsum(volumes())
    assert first is not None and last is not None and high is not None and low is not None
    return {
        "time": int(first["time"]),
        "open": first["open"],
        "high": high,
        "low": low,
        "close": last["close"],
        "volume": volume,
        "fromTime": int(first["time"]),
        "toTime": int(last["time"]),
        "inputCount": count,
    }


def aggregate_overview_stream(
    path: Path,
    interval_seconds: int,
    segment_lengths: Sequence[int],
    max_points: int = OVERVIEW_MAX_POINTS,
) -> tuple[list[dict[str, int | float]], int]:
    """Two-pass companion to :func:`aggregate_overview` with identical rows.

    ``segment_lengths`` comes from the validation/chunk pass.  Only the final
    overview (normally at most 5,000 rows) is retained.
    """

    allocations = allocate_overview_points(segment_lengths, max_points)
    source = iter(iter_json_array(path))
    previous: int | None = None
    total_consumed = 0
    overview: list[dict[str, int | float]] = []

    for segment_index, (length, point_count) in enumerate(zip(segment_lengths, allocations)):
        segment_position = 0

        def take_segment_row() -> dict[str, Any]:
            nonlocal previous, total_consumed, segment_position
            try:
                value = next(source)
            except StopIteration as error:
                raise ValueError("source ended during streaming overview aggregation") from error
            if not isinstance(value, dict):
                raise ValueError("source changed after its validation pass")
            timestamp = int(value["time"])
            if previous is not None:
                delta = timestamp - previous
                if segment_position == 0:
                    if delta == interval_seconds:
                        raise ValueError("source continuity layout changed after its validation pass")
                elif delta != interval_seconds:
                    raise ValueError("source continuity layout changed after its validation pass")
            previous = timestamp
            total_consumed += 1
            segment_position += 1
            return value

        for point in range(point_count):
            group_start = point * length // point_count
            group_end = (point + 1) * length // point_count
            overview.append(_aggregate_stream_group(take_segment_row, group_end - group_start))
        if segment_position != length:
            raise AssertionError(f"segment {segment_index} allocation consumed the wrong row count")

    try:
        next(source)
    except StopIteration:
        pass
    else:
        raise ValueError("source gained rows after its validation pass")
    if total_consumed != sum(segment_lengths):
        raise AssertionError("streaming overview did not consume the validated row count")
    return overview, len(segment_lengths)


def iter_one_bar_per_segment(
    path: Path,
    label: str,
    interval_seconds: int,
) -> Iterator[dict[str, int | float]]:
    """Yield one aggregate bar per segment for the soft-limit edge case."""

    source = iter(enumerate(iter_json_array(path)))
    pending: tuple[int, dict[str, Any], int] | None = None
    previous_global: int | None = None
    while True:
        if pending is None:
            try:
                index, value = next(source)
            except StopIteration:
                return
            first, timestamp = _validated_candle(
                value,
                index,
                label,
                interval_seconds=interval_seconds,
            )
        else:
            index, first, timestamp = pending
            pending = None
        if previous_global is not None and timestamp <= previous_global:
            raise ValueError(f"{label}: candle times are not strictly increasing at index {index}")

        last = first
        high: int | float = first["high"]
        low: int | float = first["low"]
        input_count = 0
        segment_previous = timestamp

        def volumes() -> Iterator[float]:
            nonlocal pending, last, high, low, input_count, segment_previous, previous_global
            input_count = 1
            previous_global = timestamp
            yield float(first["volume"])
            for next_index, next_value in source:
                row, next_time = _validated_candle(
                    next_value,
                    next_index,
                    label,
                    interval_seconds=interval_seconds,
                )
                if next_time <= segment_previous:
                    raise ValueError(
                        f"{label}: candle times are not strictly increasing at index {next_index}"
                    )
                if next_time - segment_previous != interval_seconds:
                    pending = (next_index, row, next_time)
                    return
                last = row
                if row["high"] > high:
                    high = row["high"]
                if row["low"] < low:
                    low = row["low"]
                input_count += 1
                segment_previous = next_time
                previous_global = next_time
                yield float(row["volume"])

        volume = math.fsum(volumes())
        yield {
            "time": int(first["time"]),
            "open": first["open"],
            "high": high,
            "low": low,
            "close": last["close"],
            "volume": volume,
            "fromTime": int(first["time"]),
            "toTime": int(last["time"]),
            "inputCount": input_count,
        }


def derive_public_prefix(output_root: Path) -> str:
    resolved = output_root.resolve()
    parts = resolved.parts
    public_indexes = [
        index for index, part in enumerate(parts) if part.lower() in {"public", "public-runtime"}
    ]
    if public_indexes:
        relative = Path(*parts[public_indexes[-1] + 1 :]).as_posix()
        return f"/{relative}".rstrip("/")
    return f"/{resolved.name}"


def artifact_metadata(
    payload: bytes,
    file_url: str,
    relative_file: str,
    count: int,
    start: int,
    end: int,
    **extra: Any,
) -> dict[str, Any]:
    return {
        "file": file_url,
        "relativeFile": relative_file,
        "count": count,
        "start": utc_iso(start),
        "end": utc_iso(end),
        "byteLength": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        **extra,
    }


def artifact_is_valid(root: Path, metadata: dict[str, Any]) -> bool:
    relative = metadata.get("relativeFile")
    if not isinstance(relative, str):
        return False
    path = root / Path(relative)
    if not path.is_file() or path.stat().st_size != metadata.get("byteLength"):
        return False
    _, digest = sha256_file(path)
    return digest == metadata.get("sha256")


def resumable_frame(
    manifest_path: Path,
    output_root: Path,
    input_fingerprint: dict[str, Any],
    public_prefix: str,
    timeframe: str,
) -> dict[str, Any] | None:
    if not manifest_path.is_file():
        return None
    try:
        manifest = read_json(manifest_path)
        if (
            manifest.get("formatVersion") != FORMAT_VERSION
            or manifest.get("chunkSize") != CHUNK_SIZE
            or manifest.get("overviewMaxPoints") != OVERVIEW_MAX_POINTS
            or manifest.get("publicPrefix") != public_prefix
            or manifest.get("input") != input_fingerprint
        ):
            return None
        frame = manifest["frame"]
        overview = frame.get("overview", {})
        if (
            frame.get("storageVersion") != 2
            or frame.get("intervalSeconds") != TIMEFRAME_SECONDS[timeframe]
            or frame.get("chunkSize") != CHUNK_SIZE
            or overview.get("sourceTimeframe") != timeframe
            or overview.get("aggregation") != "contiguous-ohlcv-v1"
            or not isinstance(overview.get("exact"), bool)
            or not isinstance(overview.get("maxPointsSoftExceeded"), bool)
            or frame.get("gapCount") != overview.get("segmentCount", 0) - 1
        ):
            return None
        artifacts = [*frame["chunks"], frame["overview"]]
        if not all(artifact_is_valid(output_root, artifact) for artifact in artifacts):
            return None
        return frame
    except (KeyError, OSError, TypeError, ValueError, json.JSONDecodeError):
        return None


def convert_frame(job: dict[str, Any]) -> dict[str, Any]:
    input_root = Path(job["inputRoot"])
    output_root = Path(job["outputRoot"])
    symbol = job["symbol"]
    timeframe = job["timeframe"]
    old_frame = job["oldFrame"]
    input_path = history_contract.resolve_indexed_history_file(
        input_root, symbol, timeframe, old_frame.get("file")
    )
    if input_path is None:
        raise FileNotFoundError(
            f"{symbol}/{timeframe}: indexed source file is missing, unsafe, or non-canonical"
        )
    input_relative = input_path.relative_to(input_root.resolve()).as_posix()

    source_stat = input_path.stat()
    byte_length, source_sha = sha256_file(input_path)
    semantic_metadata_sha = str(job["semanticMetadataSha256"])
    fingerprint_stat = input_path.stat()
    if (source_stat.st_size, source_stat.st_mtime_ns) != (
        fingerprint_stat.st_size,
        fingerprint_stat.st_mtime_ns,
    ):
        raise RuntimeError(f"{symbol}/{timeframe}: source changed while it was fingerprinted")
    input_fingerprint = {
        "relativeFile": input_relative,
        "byteLength": byte_length,
        "sha256": source_sha,
        "semanticMetadataVersion": SEMANTIC_METADATA_VERSION,
        "semanticMetadataSha256": semantic_metadata_sha,
    }
    frame_root = output_root / symbol / timeframe
    manifest_path = frame_root / "frame.json"
    public_prefix = job["publicPrefix"]
    if job["resume"]:
        resumed = resumable_frame(manifest_path, output_root, input_fingerprint, public_prefix, timeframe)
        if resumed is not None:
            return {
                "symbol": symbol,
                "timeframe": timeframe,
                "frame": resumed,
                "status": "resumed",
                "_input": input_fingerprint,
                "_sourceStat": (fingerprint_stat.st_size, fingerprint_stat.st_mtime_ns),
                "_inputPath": str(input_path),
            }

    label = f"{symbol}/{timeframe}"
    interval_seconds = TIMEFRAME_SECONDS[timeframe]
    # Fingerprint-specific paths ensure an interrupted rebuild can never
    # overwrite chunks still referenced by the currently published index.
    generation_relative = (
        f"{symbol}/{timeframe}/generations/{source_sha}-{semantic_metadata_sha}"
    )
    chunk_writer = StreamingChunkWriter(output_root, generation_relative, public_prefix)
    try:
        scan = scan_candle_file(
            input_path,
            label,
            interval_seconds,
            chunk_writer.add,
        )
        chunks = chunk_writer.finish()
    except BaseException:
        chunk_writer.abort()
        raise

    scanned_stat = input_path.stat()
    if (fingerprint_stat.st_size, fingerprint_stat.st_mtime_ns) != (
        scanned_stat.st_size,
        scanned_stat.st_mtime_ns,
    ):
        raise RuntimeError(f"{label}: source changed during validation/chunking; no frame was published")
    if sum(chunk["count"] for chunk in chunks) != scan.count:
        raise AssertionError(f"{label}: chunk writer count differs from streaming scan")

    overview_relative = f"{generation_relative}/overview.json"
    overview_path = output_root / overview_relative
    soft_exceeded = scan.segment_count > OVERVIEW_MAX_POINTS
    if not soft_exceeded:
        assert scan.segment_lengths is not None
        overview_rows, segment_count = aggregate_overview_stream(
            input_path,
            interval_seconds,
            scan.segment_lengths,
        )
        overview_payload = atomic_write_json(overview_path, overview_rows)
        overview = artifact_metadata(
            overview_payload,
            f"{public_prefix}/{overview_relative}",
            overview_relative,
            len(overview_rows),
            int(overview_rows[0]["time"]),
            int(overview_rows[-1]["time"]),
            maxPoints=OVERVIEW_MAX_POINTS,
            maxPointsSoftExceeded=False,
            maxInputBars=max(int(row["inputCount"]) for row in overview_rows),
            segmentCount=segment_count,
            exact=all(int(row["inputCount"]) == 1 for row in overview_rows),
            sourceTimeframe=timeframe,
            aggregation="contiguous-ohlcv-v1",
        )
    else:
        # If there are more real segments than the point budget, 5,000 bars
        # cannot represent every segment without either dropping history or
        # hiding a gap.  Keep one bar per segment and disclose the soft excess.
        overview_writer = AtomicJsonArrayStream(overview_path)
        max_input_bars = 0
        exact = True
        try:
            for row in iter_one_bar_per_segment(input_path, label, interval_seconds):
                overview_writer.add(row)
                input_count = int(row["inputCount"])
                max_input_bars = max(max_input_bars, input_count)
                exact = exact and input_count == 1
            overview_result = overview_writer.finish()
        except BaseException:
            overview_writer.abort()
            raise
        if overview_result["count"] != scan.segment_count:
            raise ValueError(f"{label}: source continuity layout changed between streaming passes")
        overview = {
            "file": f"{public_prefix}/{overview_relative}",
            "relativeFile": overview_relative,
            "count": overview_result["count"],
            "start": utc_iso(int(overview_result["start"])),
            "end": utc_iso(int(overview_result["end"])),
            "byteLength": overview_result["byteLength"],
            "sha256": overview_result["sha256"],
            "maxPoints": OVERVIEW_MAX_POINTS,
            "maxPointsSoftExceeded": True,
            "maxInputBars": max_input_bars,
            "segmentCount": scan.segment_count,
            "exact": exact,
            "sourceTimeframe": timeframe,
            "aggregation": "contiguous-ohlcv-v1",
        }

    # A content fingerprint is repeated after both streaming passes.  Stat
    # checks bracket the hash so a writer cannot race the publication step.
    before_final_fingerprint = input_path.stat()
    final_byte_length, final_sha = sha256_file(input_path)
    final_stat = input_path.stat()
    if (
        (before_final_fingerprint.st_size, before_final_fingerprint.st_mtime_ns)
        != (final_stat.st_size, final_stat.st_mtime_ns)
        or final_byte_length != byte_length
        or final_sha != source_sha
    ):
        raise RuntimeError(f"{label}: source fingerprint changed during conversion; no frame was published")

    frame = {key: value for key, value in old_frame.items() if key not in {"file", "files", "chunks", "overview"}}
    frame.update(
        {
            "storageVersion": 2,
            "intervalSeconds": TIMEFRAME_SECONDS[timeframe],
            "chunkSize": CHUNK_SIZE,
            "file": None,
            "legacyFile": old_frame.get("file"),
            "count": scan.count,
            "start": utc_iso(scan.start),
            "end": utc_iso(scan.end),
            "gapCount": scan.gap_count,
            "chunks": chunks,
            "overview": overview,
        }
    )
    manifest = {
        "formatVersion": FORMAT_VERSION,
        "chunkSize": CHUNK_SIZE,
        "overviewMaxPoints": OVERVIEW_MAX_POINTS,
        "publicPrefix": public_prefix,
        "input": input_fingerprint,
        "frame": frame,
    }
    publication_stat = input_path.stat()
    if (publication_stat.st_size, publication_stat.st_mtime_ns) != (
        final_stat.st_size,
        final_stat.st_mtime_ns,
    ):
        raise RuntimeError(f"{label}: source changed before frame publication; no frame was published")
    atomic_write_json(manifest_path, manifest)
    return {
        "symbol": symbol,
        "timeframe": timeframe,
        "frame": frame,
        "status": "converted",
        "_input": input_fingerprint,
        "_sourceStat": (publication_stat.st_size, publication_stat.st_mtime_ns),
        "_inputPath": str(input_path),
    }


def selected_jobs(
    source_index: dict[str, Any],
    input_root: Path,
    output_root: Path,
    public_prefix: str,
    symbols: set[str] | None,
    timeframes: set[str] | None,
    resume: bool,
) -> list[dict[str, Any]]:
    jobs = []
    source_symbols = source_index.get("symbols", {})
    missing_symbols = sorted((symbols or set()).difference(name.upper() for name in source_symbols))
    if missing_symbols:
        raise ValueError(f"symbols not found in source index: {', '.join(missing_symbols)}")

    for symbol, symbol_frame in source_symbols.items():
        if symbols is not None and symbol.upper() not in symbols:
            continue
        if symbol in {".", ".."} or Path(symbol).name != symbol or "/" in symbol or "\\" in symbol:
            raise ValueError(f"unsafe symbol path component in source index: {symbol!r}")
        for timeframe, frame in symbol_frame.get("timeframes", {}).items():
            if timeframes is not None and timeframe not in timeframes:
                continue
            if timeframe not in TIMEFRAME_SECONDS or not frame.get("file") or int(frame.get("count", 0)) <= 0:
                continue
            jobs.append(
                {
                    "inputRoot": str(input_root),
                    "outputRoot": str(output_root),
                    "publicPrefix": public_prefix,
                    "symbol": symbol,
                    "timeframe": timeframe,
                    "oldFrame": frame,
                    "semanticMetadataSha256": source_frame_semantics_sha256(
                        source_index,
                        symbol,
                        timeframe,
                    ),
                    "resume": resume,
                }
            )
    return jobs


def build_dataset(
    input_root: Path,
    output_root: Path,
    symbols: set[str] | None = None,
    timeframes: set[str] | None = None,
    workers: int = 1,
    resume: bool = False,
    public_prefix: str | None = None,
) -> dict[str, Any]:
    if workers < 1:
        raise ValueError("workers must be at least 1")
    input_root = input_root.resolve()
    output_root = output_root.resolve()
    if (
        input_root == output_root
        or input_root in output_root.parents
        or output_root in input_root.parents
    ):
        raise ValueError("input-root and output-root must not overlap; the v1 source is read-only")
    source_index_path = input_root / "index.json"
    source_index_size, source_index_sha = sha256_file(source_index_path)
    source_index = read_json(source_index_path)
    public_prefix = (public_prefix or derive_public_prefix(output_root)).rstrip("/")
    jobs = selected_jobs(source_index, input_root, output_root, public_prefix, symbols, timeframes, resume)
    if not jobs:
        raise ValueError("no source history frames matched the selection")

    previous_index_path = output_root / "index.json"
    result_symbols: dict[str, Any] = {}
    if resume and previous_index_path.is_file():
        previous_index = read_json(previous_index_path)
        reusable_index = (
            previous_index.get("version") == FORMAT_VERSION
            and previous_index.get("chunkSize") == CHUNK_SIZE
            and previous_index.get("overviewMaxPoints") == OVERVIEW_MAX_POINTS
            and previous_index.get("publicPrefix") == public_prefix
        )
        if reusable_index:
            for symbol, symbol_frame in previous_index.get("symbols", {}).items():
                source_symbol = source_index.get("symbols", {}).get(symbol)
                if not source_symbol:
                    continue
                valid_timeframes = source_symbol.get("timeframes", {})
                retained = {
                    timeframe: frame
                    for timeframe, frame in symbol_frame.get("timeframes", {}).items()
                    if (
                        timeframe in TIMEFRAME_SECONDS
                        and timeframe in valid_timeframes
                        and valid_timeframes[timeframe].get("file")
                        and int(valid_timeframes[timeframe].get("count", 0)) > 0
                    )
                }
                if retained:
                    result_symbols[symbol] = {
                        key: value for key, value in source_symbol.items() if key != "timeframes"
                    }
                    result_symbols[symbol]["timeframes"] = retained

    results: list[dict[str, Any]] = []
    failures: list[str] = []
    if workers == 1:
        for job in jobs:
            try:
                results.append(convert_frame(job))
            except Exception as error:  # noqa: BLE001 - retain all checkpoints, then fail the batch.
                failures.append(f"{job['symbol']}/{job['timeframe']}: {error}")
    else:
        with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as executor:
            future_jobs = {executor.submit(convert_frame, job): job for job in jobs}
            for future in concurrent.futures.as_completed(future_jobs):
                job = future_jobs[future]
                try:
                    results.append(future.result())
                except Exception as error:  # noqa: BLE001 - surface every frame that failed.
                    failures.append(f"{job['symbol']}/{job['timeframe']}: {error}")
    if failures:
        raise RuntimeError("history-v2 conversion failed; frame checkpoints were retained:\n" + "\n".join(failures))

    # Final publication barrier: workers may finish at different times.  Hash
    # every selected source again (not merely its stat) so even a same-size,
    # timestamp-preserving replacement cannot reach the public dataset index.
    changed_sources: list[str] = []
    for result in results:
        source_path = Path(result["_inputPath"])
        actual_length, actual_sha = sha256_file(source_path)
        expected = result["_input"]
        if actual_length != expected["byteLength"] or actual_sha != expected["sha256"]:
            changed_sources.append(f"{result['symbol']}/{result['timeframe']}")
    if changed_sources:
        raise RuntimeError(
            "history-v2 source changed before index publication; existing index was retained: "
            + ", ".join(changed_sources)
        )

    final_source_index_size, final_source_index_sha = sha256_file(source_index_path)
    if final_source_index_size != source_index_size or final_source_index_sha != source_index_sha:
        raise RuntimeError("history-v2 source index changed during conversion; existing index was retained")

    source_symbols = source_index["symbols"]
    refreshed_symbols: set[str] = set()
    for result in results:
        symbol = result["symbol"]
        if symbol not in refreshed_symbols:
            retained = result_symbols.get(symbol, {}).get("timeframes", {})
            result_symbols[symbol] = {
                key: value for key, value in source_symbols[symbol].items() if key != "timeframes"
            }
            result_symbols[symbol]["timeframes"] = retained
            refreshed_symbols.add(symbol)
        result_symbols[symbol].setdefault("timeframes", {})[result["timeframe"]] = result["frame"]

    source_order = list(source_index.get("timeframes", TIMEFRAME_SECONDS))
    present_timeframes = {
        timeframe
        for symbol in result_symbols.values()
        for timeframe in symbol.get("timeframes", {})
    }
    ordered_timeframes = [timeframe for timeframe in source_order if timeframe in present_timeframes]
    ordered_timeframes.extend(sorted(present_timeframes.difference(ordered_timeframes)))
    source_frame_count = sum(
        1
        for symbol in source_symbols.values()
        for timeframe, frame in symbol.get("timeframes", {}).items()
        if (
            timeframe in TIMEFRAME_SECONDS
            and frame.get("file")
            and int(frame.get("count", 0)) > 0
        )
    )
    output_frame_count = sum(len(symbol.get("timeframes", {})) for symbol in result_symbols.values())
    output_index = {
        "version": FORMAT_VERSION,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "sourceVersion": source_index.get("version"),
        "sourceIndex": "/data/history/index.json",
        "sourceIndexFingerprint": {
            "relativeFile": "index.json",
            "byteLength": source_index_size,
            "sha256": source_index_sha,
        },
        "publicPrefix": public_prefix,
        "chunkSize": CHUNK_SIZE,
        "overviewMaxPoints": OVERVIEW_MAX_POINTS,
        "symbolCount": len(result_symbols),
        "frameCount": output_frame_count,
        "partial": output_frame_count != source_frame_count,
        "timeframes": ordered_timeframes,
        "symbols": result_symbols,
    }
    atomic_write_json(previous_index_path, output_index)
    return {
        "index": str(previous_index_path),
        "sourceIndexSha256": source_index_sha,
        "sourceFrames": source_frame_count,
        "selectedFrames": len(results),
        "convertedFrames": sum(result["status"] == "converted" for result in results),
        "resumedFrames": sum(result["status"] == "resumed" for result in results),
        "outputFrames": output_frame_count,
        "symbols": len(result_symbols),
        "partial": output_index["partial"],
    }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-root", type=Path, default=Path("public/data/history"))
    parser.add_argument("--output-root", type=Path, default=Path("public-runtime/data/history-v2"))
    parser.add_argument("--symbols", nargs="+", help="space- or comma-separated base symbols")
    parser.add_argument("--timeframes", nargs="+", help="space- or comma-separated timeframes")
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--public-prefix", help="override public URL prefix (normally inferred)")
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        report = build_dataset(
            input_root=args.input_root,
            output_root=args.output_root,
            symbols=normalize_names(args.symbols),
            timeframes=normalize_timeframes(args.timeframes),
            workers=args.workers,
            resume=args.resume,
            public_prefix=args.public_prefix,
        )
    except Exception as error:  # noqa: BLE001 - CLI returns one concise failure boundary.
        print(json.dumps({"status": "failed", "error": str(error)}, ensure_ascii=False), file=sys.stderr)
        return 1
    print(json.dumps({"status": "ok", **report}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
