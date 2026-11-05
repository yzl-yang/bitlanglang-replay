"""Derive exact higher-timeframe candles from validated history-v1 1m data.

The merge policy is deliberately conservative:

* UTC-aligned target buckets are emitted only when every required 1m candle is
  present, valid and belongs to one source segment. The market's first bucket
  may be a documented ``partial-leading`` bucket. The final bucket may be a
  documented ``partial-trailing`` bucket only when strict terminal evidence
  proves the exact final real 1m candle; a live snapshot never gets this
  exception.
* Inside the temporal envelope covered by the 1m file, derived buckets replace
  native higher-timeframe rows.  A missing/incomplete/cross-source bucket stays
  missing; an existing native row is never used to conceal the problem.
* Native higher-timeframe rows strictly outside the 1m envelope are retained.

The source 1m file is never modified.  The production command writes every
target to a versioned, initially unreferenced file and publishes the final
129/774 index together with a SHA-complete lineage receipt only once.  A crash
therefore leaves either the old canonical index or one recoverable final pair;
partial generation files are never referenced by an index or receipt.
"""

from __future__ import annotations

import argparse
import bisect
import copy
import hashlib
import json
import math
import os
import sys
import tempfile
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

import formal_bound_plan
import recoverable_pair_transaction as pair_transaction


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INDEX = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_CANONICAL_AUTHORIZATION = formal_bound_plan.authorization_report_path(ROOT)
DEFAULT_LINEAGE = formal_bound_plan.derivation_lineage_path(ROOT)
LINEAGE_TRANSACTION_NAME = ".history-derivation-lineage.transaction.json"

SOURCE_TIMEFRAME = "1m"
SOURCE_INTERVAL_SECONDS = 60
TARGET_SECONDS = {
    "5m": 5 * 60,
    "15m": 15 * 60,
    "1h": 60 * 60,
    "4h": 4 * 60 * 60,
    "1d": 24 * 60 * 60,
}
ALGORITHM = "utc-complete-or-proven-edge-partial-1m-ohlcv-v5"
MERGE_POLICY = "derived-replaces-1m-envelope-native-retained-outside-v1"
DERIVATION_VERSION = 5
REQUIRED_FIELDS = ("time", "open", "high", "low", "close", "volume")
ATOMIC_REPLACE_ATTEMPTS = 8
ATOMIC_REPLACE_INITIAL_DELAY_SECONDS = 0.01
ATOMIC_REPLACE_MAX_DELAY_SECONDS = 0.08


def utc_iso(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def parse_iso_seconds(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp())


def json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def replace_atomic_with_retry(temporary: Path, path: Path) -> None:
    """Publish a fully synced temporary file despite transient Windows sharing locks."""

    delay = ATOMIC_REPLACE_INITIAL_DELAY_SECONDS
    for attempt in range(1, ATOMIC_REPLACE_ATTEMPTS + 1):
        try:
            os.replace(temporary, path)
            return
        except OSError as error:
            permission_denied = (
                isinstance(error, PermissionError)
                or getattr(error, "winerror", None) == 5
            )
            if not permission_denied or attempt == ATOMIC_REPLACE_ATTEMPTS:
                raise
            time.sleep(delay)
            delay = min(delay * 2, ATOMIC_REPLACE_MAX_DELAY_SECONDS)


def atomic_write_json(path: Path, value: Any) -> tuple[int, str]:
    payload = json_bytes(value)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("xb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        replace_atomic_with_retry(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return len(payload), hashlib.sha256(payload).hexdigest()


def sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            length += len(block)
            digest.update(block)
    return length, digest.hexdigest()


def source_metadata_sha256(
    frame: dict[str, Any], symbol_record: dict[str, Any] | None = None
) -> str:
    """Fingerprint provenance fields that can change bucket eligibility."""

    relevant = {
        key: frame.get(key)
        for key in (
            "file",
            "count",
            "start",
            "end",
            "requestedStart",
            "requestedEnd",
            "source",
            "marketSymbol",
            "priceFactor",
            "sourceSegments",
            "sourceSegmentationVersion",
            "terminalCandidate",
            "terminalBoundary",
            "terminalPromotion",
            "assetIdentityEra",
            "coverageAudit",
        )
    }
    if symbol_record is not None:
        relevant["symbolRequestedEnd"] = symbol_record.get("requestedEnd")
        relevant["historyEndMode"] = symbol_record.get("historyEndMode")
    return hashlib.sha256(json_bytes(relevant)).hexdigest()


def read_json(path: Path) -> Any:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def iter_json_array(path: Path, chunk_size: int = 256 * 1024) -> Iterator[Any]:
    """Incrementally decode a JSON array without loading a multi-GB file.

    Keep the read window deliberately small: the rebuild runs alongside the
    local preview and other desktop workloads, and a smaller parser buffer
    prevents a large 1m source from creating an avoidable memory spike.
    """

    decoder = json.JSONDecoder()
    buffer = ""
    position = 0
    started = False
    ended = False

    with path.open("r", encoding="utf-8") as handle:
        eof = False
        while not eof:
            chunk = handle.read(chunk_size)
            eof = chunk == ""
            buffer = buffer[position:] + chunk
            position = 0

            while True:
                while position < len(buffer) and buffer[position].isspace():
                    position += 1
                if not started:
                    if position >= len(buffer):
                        break
                    if buffer[position] != "[":
                        raise ValueError(f"{path}: expected a JSON array")
                    started = True
                    position += 1
                    continue
                while position < len(buffer) and (buffer[position].isspace() or buffer[position] == ","):
                    position += 1
                if position >= len(buffer):
                    break
                if buffer[position] == "]":
                    ended = True
                    position += 1
                    break
                try:
                    value, end = decoder.raw_decode(buffer, position)
                except json.JSONDecodeError:
                    if eof:
                        raise ValueError(f"{path}: truncated or invalid JSON array") from None
                    break
                yield value
                position = end
            if ended:
                if buffer[position:].strip():
                    raise ValueError(f"{path}: trailing content after JSON array")
                if handle.read().strip():
                    raise ValueError(f"{path}: trailing content after JSON array")
                return
        if not ended:
            raise ValueError(f"{path}: unterminated JSON array")


def validate_candle(row: Any, label: str) -> dict[str, int | float]:
    if not isinstance(row, dict):
        raise ValueError(f"{label}: candle is not an object")
    missing = [name for name in REQUIRED_FIELDS if name not in row]
    if missing:
        raise ValueError(f"{label}: candle missing {', '.join(missing)}")
    timestamp = row["time"]
    if isinstance(timestamp, bool) or not isinstance(timestamp, int):
        raise ValueError(f"{label}: time must be an integer number of UTC epoch seconds")
    values: dict[str, float] = {}
    for name in REQUIRED_FIELDS[1:]:
        value = row[name]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            raise ValueError(f"{label}: {name} must be a finite number")
        values[name] = float(value)
    if values["open"] <= 0 or values["high"] <= 0 or values["low"] <= 0 or values["close"] <= 0:
        raise ValueError(f"{label}: OHLC prices must be positive")
    if values["volume"] < 0:
        raise ValueError(f"{label}: volume must be non-negative")
    if values["high"] < max(values["open"], values["low"], values["close"]):
        raise ValueError(f"{label}: high is below another OHLC value")
    if values["low"] > min(values["open"], values["high"], values["close"]):
        raise ValueError(f"{label}: low is above another OHLC value")
    return {"time": timestamp, **values}


def normalize_values(values: Sequence[str] | None, allowed: set[str] | None = None) -> set[str] | None:
    if not values:
        return None
    normalized = {item.strip() for value in values for item in value.split(",") if item.strip()}
    if allowed is not None:
        unknown = normalized.difference(allowed)
        if unknown:
            raise ValueError(f"unsupported values: {', '.join(sorted(unknown))}")
    return normalized or None


def source_record(frame: dict[str, Any], *, origin: str, source_timeframe: str) -> dict[str, Any]:
    return {
        "origin": origin,
        "sourceTimeframe": source_timeframe,
        "source": str(frame.get("source") or "unknown"),
        "marketSymbol": str(frame.get("marketSymbol") or "unknown"),
        "priceFactor": float(frame.get("priceFactor", 1.0)),
    }


def provenance_key(value: dict[str, Any]) -> tuple[Any, ...]:
    return (
        value.get("origin"),
        value.get("sourceTimeframe"),
        value.get("source"),
        value.get("marketSymbol"),
        float(value.get("priceFactor", 1.0)),
        value.get("bucketCoverage", "complete"),
        value.get("actualFirstMinute"),
        value.get("actualLastMinute"),
    )


@dataclass(frozen=True)
class SourceInterval:
    start: int | None
    end: int | None
    record: dict[str, Any]


class SourceResolver:
    """Resolve a candle open to exactly one non-overlapping source segment."""

    def __init__(self, frame: dict[str, Any], *, origin: str, source_timeframe: str) -> None:
        raw_segments = frame.get("sourceSegments")
        intervals: list[SourceInterval] = []
        if isinstance(raw_segments, list) and raw_segments:
            for index, raw in enumerate(raw_segments):
                if not isinstance(raw, dict):
                    raise ValueError(f"sourceSegments[{index}] is not an object")
                start = parse_iso_seconds(raw.get("start"))
                end = parse_iso_seconds(raw.get("end"))
                if start is not None and end is not None and end <= start:
                    raise ValueError(f"sourceSegments[{index}] has an empty or reversed interval")
                merged = {**frame, **raw}
                intervals.append(
                    SourceInterval(start, end, source_record(merged, origin=origin, source_timeframe=source_timeframe))
                )
            intervals.sort(key=lambda item: float("-inf") if item.start is None else item.start)
            previous_end: int | None = None
            for index, interval in enumerate(intervals):
                if index and previous_end is None:
                    raise ValueError("an open-ended source segment cannot precede another segment")
                if index and interval.start is None:
                    raise ValueError("only the first source segment may have an open start")
                if index and previous_end is not None and interval.start is not None and interval.start < previous_end:
                    raise ValueError("source segments overlap")
                previous_end = interval.end
        else:
            intervals.append(SourceInterval(None, None, source_record(frame, origin=origin, source_timeframe=source_timeframe)))
        self.intervals = intervals
        self.starts = [-(2**63) if item.start is None else item.start for item in intervals]

    def resolve(self, timestamp: int) -> dict[str, Any] | None:
        position = bisect.bisect_right(self.starts, timestamp) - 1
        if position < 0:
            return None
        interval = self.intervals[position]
        if interval.start is not None and timestamp < interval.start:
            return None
        if interval.end is not None and timestamp >= interval.end:
            return None
        return interval.record


def proven_terminal_last(source_frame: dict[str, Any]) -> int | None:
    """Return the exact terminal 1m open only under the full evidence contract."""

    boundary = source_frame.get("terminalBoundary")
    if not isinstance(boundary, dict) or boundary.get("status") != "terminal-detected":
        return None
    last = parse_iso_seconds(boundary.get("lastRealCandle"))
    requested_snapshot = parse_iso_seconds(boundary.get("requestedSnapshot"))
    checked_at = parse_iso_seconds(boundary.get("checkedAt"))
    frame_end = parse_iso_seconds(source_frame.get("end"))
    requested_end = parse_iso_seconds(source_frame.get("requestedEnd"))
    if (
        last is None
        or requested_snapshot is None
        or checked_at is None
        or frame_end != last
        or requested_end != last
        or requested_snapshot < last
        or (requested_snapshot - last) % SOURCE_INTERVAL_SECONDS
        or not str(boundary.get("evidenceUrl") or "").startswith("https://")
        or str(boundary.get("source") or "") != str(source_frame.get("source") or "")
        or str(boundary.get("marketSymbol") or "") != str(source_frame.get("marketSymbol") or "")
    ):
        return None
    lag = (requested_snapshot - last) // SOURCE_INTERVAL_SECONDS
    try:
        recorded_lag = int(boundary.get("lagCandles"))
    except (TypeError, ValueError, OverflowError):
        return None
    if lag <= 3 or recorded_lag != lag:
        return None
    segments = source_frame.get("sourceSegments")
    if not isinstance(segments, list) or not segments or not isinstance(segments[-1], dict):
        return None
    tail = segments[-1]
    if (
        str(tail.get("source") or "") != str(source_frame.get("source") or "")
        or str(tail.get("marketSymbol") or "") != str(source_frame.get("marketSymbol") or "")
        or parse_iso_seconds(tail.get("end")) != last + SOURCE_INTERVAL_SECONDS
    ):
        return None
    return int(last)


@dataclass
class Bucket:
    start: int
    first_time: int
    last_time: int
    previous_time: int
    open: float
    high: float
    low: float
    close: float
    volumes: list[float] = field(default_factory=list)
    count: int = 0
    continuous: bool = True
    provenance: dict[str, Any] | None = None
    source_consistent: bool = True

    @classmethod
    def begin(cls, start: int, candle: dict[str, int | float], provenance: dict[str, Any] | None) -> "Bucket":
        timestamp = int(candle["time"])
        return cls(
            start=start,
            first_time=timestamp,
            last_time=timestamp,
            previous_time=timestamp,
            open=float(candle["open"]),
            high=float(candle["high"]),
            low=float(candle["low"]),
            close=float(candle["close"]),
            volumes=[float(candle["volume"])],
            count=1,
            provenance=provenance,
            source_consistent=provenance is not None,
        )

    def add(self, candle: dict[str, int | float], provenance: dict[str, Any] | None) -> None:
        timestamp = int(candle["time"])
        if timestamp != self.previous_time + SOURCE_INTERVAL_SECONDS:
            self.continuous = False
        if provenance is None or self.provenance is None or provenance_key(provenance) != provenance_key(self.provenance):
            self.source_consistent = False
        self.previous_time = timestamp
        self.last_time = timestamp
        self.high = max(self.high, float(candle["high"]))
        self.low = min(self.low, float(candle["low"]))
        self.close = float(candle["close"])
        self.volumes.append(float(candle["volume"]))
        self.count += 1


class JsonlSink:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.handle = path.open("w", encoding="utf-8", newline="\n")
        self.count = 0
        self.partial_leading_count = 0
        self.partial_trailing_count = 0

    def write(self, candle: dict[str, int | float], provenance: dict[str, Any]) -> None:
        self.handle.write(json.dumps({"candle": candle, "provenance": provenance}, ensure_ascii=False, separators=(",", ":"), allow_nan=False))
        self.handle.write("\n")
        self.count += 1
        coverage = provenance.get("bucketCoverage")
        if coverage in {"partial-leading", "partial-leading-trailing"}:
            self.partial_leading_count += 1
        if coverage in {"partial-trailing", "partial-leading-trailing"}:
            self.partial_trailing_count += 1

    def close(self) -> None:
        if not self.handle.closed:
            self.handle.flush()
            os.fsync(self.handle.fileno())
            self.handle.close()


@dataclass
class DerivationState:
    timeframe: str
    interval_seconds: int
    sink: JsonlSink
    bucket: Bucket | None = None
    skipped: Counter[str] = field(default_factory=Counter)
    first_source_time: int | None = None
    terminal_last_time: int | None = None

    @property
    def required_minutes(self) -> int:
        return self.interval_seconds // SOURCE_INTERVAL_SECONDS

    def consume(self, candle: dict[str, int | float], provenance: dict[str, Any] | None) -> None:
        timestamp = int(candle["time"])
        if self.first_source_time is None:
            self.first_source_time = timestamp
        bucket_start = timestamp - timestamp % self.interval_seconds
        if self.bucket is None or self.bucket.start != bucket_start:
            self.finalize()
            self.bucket = Bucket.begin(bucket_start, candle, provenance)
        else:
            self.bucket.add(candle, provenance)

    def finalize(self) -> None:
        bucket = self.bucket
        self.bucket = None
        if bucket is None:
            return
        expected_last = bucket.start + self.interval_seconds - SOURCE_INTERVAL_SECONDS
        if not bucket.source_consistent:
            self.skipped["sourceBoundaryOrUnmapped"] += 1
            return
        if not bucket.continuous:
            self.skipped["internalGap"] += 1
            return
        is_complete = (
            bucket.first_time == bucket.start
            and bucket.last_time == expected_last
            and bucket.count == self.required_minutes
        )
        has_partial_leading_edge = (
            self.first_source_time is not None
            and bucket.first_time == self.first_source_time
            and bucket.first_time > bucket.start
        )
        is_partial_leading = (
            has_partial_leading_edge
            and bucket.last_time == expected_last
            and bucket.count
            == (expected_last - bucket.first_time) // SOURCE_INTERVAL_SECONDS + 1
        )
        is_partial_trailing = (
            self.terminal_last_time is not None
            and bucket.last_time == self.terminal_last_time
            and bucket.last_time < expected_last
            and bucket.first_time in {bucket.start, self.first_source_time}
            and bucket.count
            == (bucket.last_time - bucket.first_time) // SOURCE_INTERVAL_SECONDS + 1
        )
        if not is_complete and not is_partial_leading and not is_partial_trailing:
            self.skipped["partialBucket"] += 1
            return
        assert bucket.provenance is not None
        provenance = dict(bucket.provenance)
        if has_partial_leading_edge and is_partial_trailing:
            provenance.update(
                {
                    "bucketCoverage": "partial-leading-trailing",
                    "actualFirstMinute": utc_iso(bucket.first_time),
                    "actualLastMinute": utc_iso(bucket.last_time),
                }
            )
        elif is_partial_leading:
            provenance.update(
                {
                    "bucketCoverage": "partial-leading",
                    "actualFirstMinute": utc_iso(bucket.first_time),
                }
            )
        elif is_partial_trailing:
            provenance.update(
                {
                    "bucketCoverage": "partial-trailing",
                    "actualLastMinute": utc_iso(bucket.last_time),
                }
            )
        self.sink.write(
            {
                "time": bucket.start,
                "open": bucket.open,
                "high": bucket.high,
                "low": bucket.low,
                "close": bucket.close,
                "volume": math.fsum(bucket.volumes),
            },
            provenance,
        )


def derive_spools(
    source_path: Path,
    source_frame: dict[str, Any],
    timeframes: Sequence[str],
    temporary_root: Path,
) -> dict[str, Any]:
    resolver = SourceResolver(source_frame, origin="derived-1m", source_timeframe=SOURCE_TIMEFRAME)
    terminal_last_time = proven_terminal_last(source_frame)
    states = {
        timeframe: DerivationState(
            timeframe,
            TARGET_SECONDS[timeframe],
            JsonlSink(temporary_root / f"{timeframe}.jsonl"),
            terminal_last_time=terminal_last_time,
        )
        for timeframe in timeframes
    }
    first: int | None = None
    last: int | None = None
    previous: int | None = None
    count = 0
    gap_count = 0
    missing_minutes = 0
    try:
        for index, raw in enumerate(iter_json_array(source_path)):
            candle = validate_candle(raw, f"{source_path} row {index}")
            timestamp = int(candle["time"])
            if timestamp % SOURCE_INTERVAL_SECONDS:
                raise ValueError(f"{source_path} row {index}: 1m candle is not minute-aligned")
            if previous is not None and timestamp <= previous:
                raise ValueError(f"{source_path} row {index}: candle times are not strictly increasing")
            if previous is not None and timestamp > previous + SOURCE_INTERVAL_SECONDS:
                gap_count += 1
                missing_minutes += (timestamp - previous) // SOURCE_INTERVAL_SECONDS - 1
            previous = timestamp
            first = timestamp if first is None else first
            last = timestamp
            count += 1
            provenance = resolver.resolve(timestamp)
            for state in states.values():
                state.consume(candle, provenance)
        if not count:
            raise ValueError(f"{source_path}: source 1m candle array is empty")
        for state in states.values():
            state.finalize()
    finally:
        for state in states.values():
            state.sink.close()
    assert first is not None and last is not None
    indexed_count = source_frame.get("count")
    if indexed_count is not None and int(indexed_count) != count:
        raise ValueError(f"{source_path}: index count {indexed_count} does not match parsed count {count}")
    indexed_start = parse_iso_seconds(source_frame.get("start"))
    indexed_end = parse_iso_seconds(source_frame.get("end"))
    if indexed_start is not None and indexed_start != first:
        raise ValueError(f"{source_path}: index start does not match first candle")
    if indexed_end is not None and indexed_end != last:
        raise ValueError(f"{source_path}: index end does not match last candle")
    audit = source_frame.get("coverageAudit")
    if isinstance(audit, dict):
        audited_gaps = audit.get("remainingGaps")
        audited_missing = audit.get("missingCandles")
        if audited_gaps is not None and int(audited_gaps) != gap_count:
            raise ValueError(
                f"{source_path}: coverageAudit remainingGaps {audited_gaps} does not match parsed {gap_count}"
            )
        if audited_missing is not None and int(audited_missing) != missing_minutes:
            raise ValueError(
                f"{source_path}: coverageAudit missingCandles {audited_missing} does not match parsed {missing_minutes}"
            )
    return {
        "count": count,
        "start": first,
        "end": last,
        "internalGaps": gap_count,
        "missingMinutes": missing_minutes,
        "states": states,
    }


def iter_jsonl(path: Path) -> Iterator[tuple[dict[str, int | float], dict[str, Any]]]:
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            value = json.loads(line)
            candle = validate_candle(value.get("candle"), f"{path} line {line_number}")
            provenance = value.get("provenance")
            if not isinstance(provenance, dict):
                raise ValueError(f"{path} line {line_number}: missing provenance")
            yield candle, provenance


def iter_native_rows(
    path: Path | None,
    frame: dict[str, Any],
    timeframe: str,
    envelope_start: int,
    envelope_end: int,
    *,
    retain_after_envelope: bool = True,
) -> Iterator[tuple[dict[str, int | float], dict[str, Any]]]:
    if path is None or not path.is_file():
        return
    resolver = SourceResolver(frame, origin="retained-native", source_timeframe=timeframe)
    previous: int | None = None
    interval = TARGET_SECONDS[timeframe]
    for index, raw in enumerate(iter_json_array(path)):
        candle = validate_candle(raw, f"{path} row {index}")
        timestamp = int(candle["time"])
        if timestamp % interval:
            raise ValueError(f"{path} row {index}: {timeframe} candle is not UTC-bucket aligned")
        if previous is not None and timestamp <= previous:
            raise ValueError(f"{path} row {index}: candle times are not strictly increasing")
        previous = timestamp
        if envelope_start <= timestamp <= envelope_end:
            continue
        # A strictly proven terminal 1m boundary is authoritative for the
        # market tail.  Old native higher-period rows after that envelope may
        # belong to a stale/reused contract and must not be resurrected by the
        # normal outside-envelope preservation rule.  Prefix rows before the
        # 1m coverage start remain eligible.
        if not retain_after_envelope and timestamp > envelope_end:
            continue
        provenance = resolver.resolve(timestamp) or source_record(
            frame, origin="retained-native", source_timeframe=timeframe
        )
        yield candle, provenance


def merge_sorted_rows(
    native: Iterable[tuple[dict[str, int | float], dict[str, Any]]],
    derived: Iterable[tuple[dict[str, int | float], dict[str, Any]]],
) -> Iterator[tuple[dict[str, int | float], dict[str, Any]]]:
    native_iterator = iter(native)
    derived_iterator = iter(derived)
    left = next(native_iterator, None)
    right = next(derived_iterator, None)
    while left is not None or right is not None:
        if right is None or (left is not None and int(left[0]["time"]) < int(right[0]["time"])):
            yield left  # type: ignore[misc]
            left = next(native_iterator, None)
        elif left is None or int(right[0]["time"]) < int(left[0]["time"]):
            yield right
            right = next(derived_iterator, None)
        else:
            # Derived data wins an unexpected duplicate at the overlap edge.
            yield right
            left = next(native_iterator, None)
            right = next(derived_iterator, None)


class SegmentBuilder:
    def __init__(self, interval_seconds: int) -> None:
        self.interval_seconds = interval_seconds
        self.items: list[dict[str, Any]] = []
        self.previous_time: int | None = None

    def add(self, timestamp: int, provenance: dict[str, Any]) -> None:
        normalized = {
            "origin": str(provenance.get("origin")),
            "sourceTimeframe": str(provenance.get("sourceTimeframe")),
            "source": str(provenance.get("source")),
            "marketSymbol": str(provenance.get("marketSymbol")),
            "priceFactor": float(provenance.get("priceFactor", 1.0)),
            "start": utc_iso(timestamp),
            "end": utc_iso(timestamp + self.interval_seconds),
        }
        coverage = provenance.get("bucketCoverage")
        if coverage in {"partial-leading", "partial-trailing", "partial-leading-trailing"}:
            normalized["bucketCoverage"] = str(coverage)
            if coverage in {"partial-leading", "partial-leading-trailing"}:
                normalized["actualFirstMinute"] = str(provenance["actualFirstMinute"])
            if coverage in {"partial-trailing", "partial-leading-trailing"}:
                normalized["actualLastMinute"] = str(provenance["actualLastMinute"])
        if (
            self.items
            and self.previous_time is not None
            and timestamp == self.previous_time + self.interval_seconds
            and provenance_key(self.items[-1]) == provenance_key(normalized)
        ):
            self.items[-1]["end"] = normalized["end"]
        else:
            self.items.append(normalized)
        self.previous_time = timestamp


def write_merged_array(
    output_path: Path,
    rows: Iterable[tuple[dict[str, int | float], dict[str, Any]]],
    interval_seconds: int,
    dry_run: bool,
) -> dict[str, Any]:
    segment_builder = SegmentBuilder(interval_seconds)
    digest = hashlib.sha256()
    count = 0
    first: int | None = None
    last: int | None = None
    previous: int | None = None
    byte_length = 0
    temporary: Path | None = None
    handle = None
    if not dry_run:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = output_path.with_name(f".{output_path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
        handle = temporary.open("xb")

    def emit(payload: bytes) -> None:
        nonlocal byte_length
        digest.update(payload)
        byte_length += len(payload)
        if handle is not None:
            handle.write(payload)

    try:
        emit(b"[")
        for candle, provenance in rows:
            timestamp = int(candle["time"])
            if previous is not None and timestamp <= previous:
                raise ValueError("merged candle times are not strictly increasing")
            previous = timestamp
            first = timestamp if first is None else first
            last = timestamp
            payload = json_bytes(candle)
            emit((b"," if count else b"") + payload)
            segment_builder.add(timestamp, provenance)
            count += 1
        emit(b"]")
        if count == 0:
            raise ValueError(f"{output_path}: conservative merge produced no candles")
        if handle is not None:
            handle.flush()
            os.fsync(handle.fileno())
            handle.close()
            handle = None
            assert temporary is not None
            os.replace(temporary, output_path)
    finally:
        if handle is not None:
            handle.close()
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    assert first is not None and last is not None
    return {
        "count": count,
        "start": first,
        "end": last,
        "byteLength": byte_length,
        "sha256": digest.hexdigest(),
        "sourceSegments": segment_builder.items,
    }


def resolve_history_path(history_root: Path, symbol: str, timeframe: str, frame: dict[str, Any]) -> Path:
    file_value = frame.get("file")
    if isinstance(file_value, str):
        marker = "/data/history/"
        normalized = file_value.replace("\\", "/")
        if marker in normalized:
            relative = normalized.split(marker, 1)[1]
            candidate = (history_root / Path(relative)).resolve()
            root = history_root.resolve()
            if candidate == root or root not in candidate.parents:
                raise ValueError(f"unsafe history file path: {file_value}")
            return candidate
    return history_root / symbol / f"{timeframe}.json"


def merge_requested_boundary(values: Sequence[Any], *, choose_min: bool) -> str | None:
    parsed = [value for item in values if (value := parse_iso_seconds(item)) is not None]
    if not parsed:
        return None
    return utc_iso(min(parsed) if choose_min else max(parsed))


def matching_tail_metadata(
    tail: dict[str, Any],
    key: str,
    old_frame: dict[str, Any],
    source_frame: dict[str, Any],
) -> dict[str, Any] | None:
    """Return metadata backed by the same venue contract as the actual tail."""

    frames = (
        (source_frame, old_frame)
        if tail.get("origin") == "derived-1m"
        else (old_frame, source_frame)
    )
    expected_source = str(tail.get("source") or "")
    expected_symbol = str(tail.get("marketSymbol") or "")
    for candidate_frame in frames:
        value = candidate_frame.get(key)
        if not isinstance(value, dict):
            continue
        if (
            str(value.get("source") or candidate_frame.get("source") or "")
            == expected_source
            and str(value.get("marketSymbol") or candidate_frame.get("marketSymbol") or "")
            == expected_symbol
        ):
            return dict(value)
    return None


def requested_target_end(
    symbol_record: dict[str, Any], source_frame: dict[str, Any], interval_seconds: int
) -> int | None:
    """Convert the stored latest snapshot (or 1m requested end) to a target open."""

    symbol_snapshot = parse_iso_seconds(symbol_record.get("requestedEnd"))
    if symbol_snapshot is not None:
        return symbol_snapshot // interval_seconds * interval_seconds - interval_seconds
    source_requested = parse_iso_seconds(source_frame.get("requestedEnd"))
    if source_requested is None:
        return None
    # A 1m requestedEnd is the last completed minute open. Advancing one
    # minute reconstructs its snapshot boundary before target-period flooring.
    boundary = source_requested + SOURCE_INTERVAL_SECONDS
    return boundary // interval_seconds * interval_seconds - interval_seconds


def requested_target_start(source_frame: dict[str, Any], interval_seconds: int) -> int | None:
    source_requested = parse_iso_seconds(source_frame.get("requestedStart"))
    if source_requested is None:
        return None
    return source_requested // interval_seconds * interval_seconds


def converted_terminal_metadata(
    old_frame: dict[str, Any],
    source_frame: dict[str, Any],
    tail: dict[str, Any],
    actual_last: int,
    target_snapshot: int | None,
    interval_seconds: int,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Build target-period endpoint evidence without reusing a 1m lastReal."""

    tail_source = str(tail["source"])
    tail_symbol = str(tail["marketSymbol"])
    tail_factor = float(tail.get("priceFactor", 1.0))
    candidate = matching_tail_metadata(tail, "terminalCandidate", old_frame, source_frame)
    if candidate is None:
        candidate = {}
    candidate.update(
        {
            "source": tail_source,
            "marketSymbol": tail_symbol,
            "priceFactor": tail_factor,
        }
    )

    evidence = matching_tail_metadata(tail, "terminalBoundary", old_frame, source_frame)
    if evidence is None or target_snapshot is None or target_snapshot < actual_last:
        return candidate, None
    status = evidence.get("status")
    lag = (target_snapshot - actual_last) // interval_seconds
    if target_snapshot - actual_last != lag * interval_seconds:
        return candidate, None
    if status == "terminal-detected" and lag <= 3:
        return candidate, None
    if status == "current" and not 0 <= lag <= 3:
        return candidate, None
    if status not in {"terminal-detected", "current"}:
        return candidate, None

    boundary = dict(evidence)
    boundary.update(
        {
            "status": status,
            "source": tail_source,
            "marketSymbol": tail_symbol,
            "requestedSnapshot": utc_iso(target_snapshot),
            "lastRealCandle": utc_iso(actual_last),
            "lagCandles": lag,
            "derivedFromTimeframe": SOURCE_TIMEFRAME,
            "derivedFromLastRealCandle": evidence.get("lastRealCandle"),
        }
    )
    return candidate, boundary


def resumable_frame(
    frame: dict[str, Any],
    output_path: Path,
    source_sha256: str,
    source_metadata_sha: str,
    source_segmentation_version: int,
    timeframe: str,
) -> bool:
    derived = frame.get("derivedFrom")
    if not isinstance(derived, dict):
        return False
    if (
        derived.get("timeframe") != SOURCE_TIMEFRAME
        or derived.get("inputSha256") != source_sha256
        or derived.get("sourceMetadataSha256") != source_metadata_sha
        or derived.get("algorithm") != ALGORITHM
        or derived.get("mergePolicy") != MERGE_POLICY
        or frame.get("derivationVersion") != DERIVATION_VERSION
        or frame.get("sourceSegmentationVersion") != source_segmentation_version
        or frame.get("coverageAudit") is not None
        or not output_path.is_file()
    ):
        return False
    segments = frame.get("sourceSegments")
    if not isinstance(segments, list) or not segments or not isinstance(segments[-1], dict):
        return False
    tail = segments[-1]
    try:
        frame_factor = float(frame.get("priceFactor"))
        tail_factor = float(tail.get("priceFactor"))
    except (TypeError, ValueError, OverflowError):
        return False
    if (
        str(frame.get("source") or "") != str(tail.get("source") or "")
        or str(frame.get("marketSymbol") or "") != str(tail.get("marketSymbol") or "")
        or frame_factor != tail_factor
    ):
        return False
    size, digest = sha256_file(output_path)
    return size == frame.get("outputByteLength") and digest == frame.get("outputSha256")


def build_frame_metadata(
    old_frame: dict[str, Any],
    source_frame: dict[str, Any],
    symbol_record: dict[str, Any],
    source_segmentation_version: int,
    source_path: Path,
    source_size: int,
    source_sha256: str,
    source_metadata_sha: str,
    source_profile: dict[str, Any],
    timeframe: str,
    state: DerivationState,
    merged: dict[str, Any],
    file_url: str,
) -> dict[str, Any]:
    interval = TARGET_SECONDS[timeframe]
    envelope_start = source_profile["start"] - source_profile["start"] % interval
    envelope_end = source_profile["end"] - source_profile["end"] % interval
    requested_start_value = requested_target_start(source_frame, interval)
    requested_start = utc_iso(min(requested_start_value, merged["start"])) if requested_start_value is not None else utc_iso(merged["start"])
    target_snapshot = requested_target_end(symbol_record, source_frame, interval)
    tail = merged["sourceSegments"][-1]
    terminal_candidate, terminal_boundary = converted_terminal_metadata(
        old_frame,
        source_frame,
        tail,
        merged["end"],
        target_snapshot,
        interval,
    )
    if terminal_boundary is not None and terminal_boundary.get("status") == "terminal-detected":
        requested_end_value = merged["end"]
    else:
        requested_end_value = max(
            value for value in (target_snapshot, merged["end"]) if value is not None
        )
    requested_end = utc_iso(requested_end_value)
    now = datetime.now(timezone.utc).isoformat()
    source_terminal_promotion = source_frame.get("terminalPromotion")
    derived_from = {
        "timeframe": SOURCE_TIMEFRAME,
        "file": source_frame.get("file"),
        "inputPath": source_path.name,
        "inputByteLength": source_size,
        "inputSha256": source_sha256,
        "sourceMetadataSha256": source_metadata_sha,
        "inputCount": source_profile["count"],
        "inputStart": utc_iso(source_profile["start"]),
        "inputEnd": utc_iso(source_profile["end"]),
        "inputInternalGaps": source_profile["internalGaps"],
        "inputMissingMinutes": source_profile["missingMinutes"],
        "coverageEnvelopeStart": utc_iso(envelope_start),
        "coverageEnvelopeEndExclusive": utc_iso(envelope_end + interval),
        "algorithm": ALGORITHM,
        "mergePolicy": MERGE_POLICY,
        "requestedBoundaryPolicy": (
            "1m requested boundaries are authoritative; extend only to an actually retained native candle"
        ),
        "bucketRule": (
            "UTC aligned; complete continuous 1m rows; one source segment; "
            "the initial listing bucket may begin at the first real 1m candle; "
            "the final bucket may end at a strictly proven terminal 1m candle"
        ),
        "generatedBuckets": state.sink.count,
        "partialLeadingBuckets": state.sink.partial_leading_count,
        "partialTrailingBuckets": state.sink.partial_trailing_count,
        "skippedBuckets": dict(state.skipped),
    }
    if isinstance(source_terminal_promotion, dict):
        # A 1m terminal promotion describes minute-level venue discovery and
        # prefix preservation.  It must not be reinterpreted as target-period
        # top-level evidence.  Keep an exact, read-only provenance copy instead
        # so the final validator can tie every derived frame back to the
        # authoritative 1m audit.
        derived_from["sourceTerminalPromotion"] = copy.deepcopy(source_terminal_promotion)

    frame = dict(old_frame)
    frame.update(
        {
            "file": file_url,
            "count": merged["count"],
            "start": utc_iso(merged["start"]),
            "end": utc_iso(merged["end"]),
            "requestedStart": requested_start,
            "requestedEnd": requested_end,
            "sourceSelection": "derived-1m-overlap-native-outside",
            "sourceSegments": merged["sourceSegments"],
            "sourceSegmentationVersion": source_segmentation_version,
            "source": str(tail["source"]),
            "marketSymbol": str(tail["marketSymbol"]),
            "priceFactor": float(tail.get("priceFactor", 1.0)),
            "terminalCandidate": terminal_candidate,
            "derivationVersion": DERIVATION_VERSION,
            "derivedFrom": derived_from,
            "outputByteLength": merged["byteLength"],
            "outputSha256": merged["sha256"],
            "generatedAt": now,
        }
    )
    if terminal_boundary is not None:
        frame["terminalBoundary"] = terminal_boundary
    else:
        frame.pop("terminalBoundary", None)
    if isinstance(source_frame.get("assetIdentityEra"), dict):
        frame["assetIdentityEra"] = dict(source_frame["assetIdentityEra"])
    else:
        frame.pop("assetIdentityEra", None)
    # A minute-level promotion cannot be copied into target-period top-level
    # metadata: its exact prefix and segment boundaries are 1m-specific.
    frame.pop("terminalPromotion", None)
    # The old target audit describes a different candle set. The canonical
    # repair pass recomputes it after every target frame has been derived.
    frame.pop("coverageAudit", None)
    return frame


def derive_symbol(
    index: dict[str, Any],
    index_path: Path,
    history_root: Path,
    symbol: str,
    timeframes: Sequence[str],
    dry_run: bool,
    resume: bool,
    *,
    output_generation: str | None = None,
    defer_index_write: bool = False,
) -> list[dict[str, Any]]:
    symbol_frame = index["symbols"][symbol]
    source_frame = symbol_frame.get("timeframes", {}).get(SOURCE_TIMEFRAME)
    if not isinstance(source_frame, dict) or not source_frame.get("file"):
        raise ValueError(f"{symbol}: missing indexed 1m source frame")
    source_segmentation_version = index.get("sourceSegmentationVersion")
    if (
        isinstance(source_segmentation_version, bool)
        or not isinstance(source_segmentation_version, int)
        or source_segmentation_version < 1
    ):
        raise ValueError("history index has no positive sourceSegmentationVersion")
    source_path = resolve_history_path(history_root, symbol, SOURCE_TIMEFRAME, source_frame)
    if not source_path.is_file():
        raise FileNotFoundError(f"{symbol}: missing 1m source file {source_path}")
    before = source_path.stat()
    source_size, source_sha256 = sha256_file(source_path)
    source_metadata_sha = source_metadata_sha256(source_frame, symbol_frame)
    fingerprinted = source_path.stat()
    if (before.st_size, before.st_mtime_ns) != (fingerprinted.st_size, fingerprinted.st_mtime_ns):
        raise RuntimeError(f"{symbol}: 1m source changed while fingerprinting")

    with tempfile.TemporaryDirectory(prefix=f"derive-{symbol}-") as temporary:
        temporary_root = Path(temporary)
        source_profile = derive_spools(source_path, source_frame, timeframes, temporary_root)
        after = source_path.stat()
        if (fingerprinted.st_size, fingerprinted.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise RuntimeError(f"{symbol}: 1m source changed while deriving")

        reports: list[dict[str, Any]] = []
        for timeframe in timeframes:
            old_frame = symbol_frame.setdefault("timeframes", {}).get(timeframe, {})
            if not isinstance(old_frame, dict):
                old_frame = {}
            native_path = resolve_history_path(history_root, symbol, timeframe, old_frame)
            if output_generation is not None:
                output_path = history_root / symbol / f"{timeframe}.{output_generation}.json"
                file_url = f"/data/history/{symbol}/{timeframe}.{output_generation}.json"
            else:
                output_path = native_path
                file_url = str(old_frame.get("file") or f"/data/history/{symbol}/{timeframe}.json")
            if output_generation is None and resume and resumable_frame(
                old_frame,
                output_path,
                source_sha256,
                source_metadata_sha,
                source_segmentation_version,
                timeframe,
            ):
                reports.append({"symbol": symbol, "timeframe": timeframe, "status": "resumed"})
                continue

            interval = TARGET_SECONDS[timeframe]
            envelope_start = source_profile["start"] - source_profile["start"] % interval
            envelope_end = source_profile["end"] - source_profile["end"] % interval
            terminal_last = proven_terminal_last(source_frame)
            native = iter_native_rows(
                native_path if native_path.is_file() else None,
                old_frame,
                timeframe,
                envelope_start,
                envelope_end,
                retain_after_envelope=terminal_last is None,
            )
            derived = iter_jsonl(temporary_root / f"{timeframe}.jsonl")
            merged = write_merged_array(
                output_path,
                merge_sorted_rows(native, derived),
                interval,
                dry_run,
            )
            new_frame = build_frame_metadata(
                old_frame,
                source_frame,
                symbol_frame,
                source_segmentation_version,
                source_path,
                source_size,
                source_sha256,
                source_metadata_sha,
                source_profile,
                timeframe,
                source_profile["states"][timeframe],
                merged,
                file_url,
            )
            if not dry_run:
                symbol_frame["timeframes"][timeframe] = new_frame
                index["symbols"][symbol] = symbol_frame
                index["derivedTimeframesVersion"] = DERIVATION_VERSION
                index["generatedAt"] = datetime.now(timezone.utc).isoformat()
                refresh_index_counts(index)
                if not defer_index_write:
                    atomic_write_json(index_path, index)
            reports.append(
                {
                    "symbol": symbol,
                    "timeframe": timeframe,
                    "status": "planned" if dry_run else "derived",
                    "count": merged["count"],
                    "generatedBuckets": source_profile["states"][timeframe].sink.count,
                    "partialLeadingBuckets": source_profile["states"][timeframe].sink.partial_leading_count,
                    "partialTrailingBuckets": source_profile["states"][timeframe].sink.partial_trailing_count,
                    "skippedBuckets": dict(source_profile["states"][timeframe].skipped),
                    "start": utc_iso(merged["start"]),
                    "end": utc_iso(merged["end"]),
                    "file": file_url,
                    "byteLength": merged["byteLength"],
                    "sha256": merged["sha256"],
                }
            )
        return reports


def refresh_index_counts(index: dict[str, Any]) -> dict[str, Any]:
    """Derive v1 cardinalities from the actual symbol/timeframe map."""

    symbols = index.get("symbols")
    if not isinstance(symbols, dict):
        raise ValueError("history index symbols is not an object")
    timeframe_counts: Counter[str] = Counter()
    frame_count = 0
    for symbol, record in symbols.items():
        if not isinstance(record, dict):
            raise ValueError(f"{symbol}: symbol record is not an object")
        frames = record.get("timeframes")
        if not isinstance(frames, dict):
            raise ValueError(f"{symbol}: timeframes is not an object")
        for timeframe, frame in frames.items():
            if not isinstance(timeframe, str) or not isinstance(frame, dict):
                raise ValueError(f"{symbol}: malformed timeframe record")
            timeframe_counts[timeframe] += 1
            frame_count += 1
    declared = index.get("timeframes")
    order = [str(value) for value in declared] if isinstance(declared, list) else []
    extras = sorted(set(timeframe_counts).difference(order))
    counts = {name: timeframe_counts.get(name, 0) for name in [*order, *extras]}
    index["symbolCount"] = len(symbols)
    index["frameCount"] = frame_count
    index["timeframeCounts"] = counts
    return {
        "symbolCount": len(symbols),
        "frameCount": frame_count,
        "timeframeCounts": counts,
    }


def _project_root_for_index(index_path: Path, history_root: Path) -> Path:
    if len(index_path.parents) < 4:
        raise ValueError("production index path is too shallow")
    root = index_path.parents[3]
    if index_path != root / "public" / "data" / "history" / "index.json" or history_root != index_path.parent:
        raise ValueError("lineage publication requires the fixed project history index/root")
    return root


def _lineage_transaction_path(lineage_path: Path) -> Path:
    return lineage_path.parent / LINEAGE_TRANSACTION_NAME


def _frame_lineage_records(index: dict[str, Any], history_root: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    source_fingerprints: dict[Path, dict[str, Any]] = {}
    for base in sorted(index["symbols"]):
        symbol = index["symbols"][base]
        source = symbol["timeframes"][SOURCE_TIMEFRAME]
        source_path = resolve_history_path(history_root, base, SOURCE_TIMEFRAME, source)
        for timeframe in TARGET_SECONDS:
            frame = symbol["timeframes"][timeframe]
            derived = frame.get("derivedFrom")
            if not isinstance(derived, dict):
                raise ValueError(f"{base}/{timeframe}: missing derivedFrom lineage")
            path = resolve_history_path(history_root, base, timeframe, frame)
            if not path.is_file():
                raise FileNotFoundError(f"{base}/{timeframe}: versioned derived output is missing")
            record = {
                "baseSymbol": base,
                "timeframe": timeframe,
                "file": frame.get("file"),
                "path": str(path.resolve()),
                "byteLength": frame.get("outputByteLength"),
                "sha256": frame.get("outputSha256"),
                "input1m": {
                    "file": source.get("file"),
                    "path": str(source_path.resolve()),
                    "byteLength": derived.get("inputByteLength"),
                    "sha256": derived.get("inputSha256"),
                },
            }
            output_fingerprint = pair_transaction.file_fingerprint(path)
            if output_fingerprint != {
                "byteLength": record["byteLength"],
                "sha256": record["sha256"],
            }:
                raise RuntimeError(f"{base}/{timeframe}: versioned output bytes changed before receipt")
            source_fingerprint = source_fingerprints.get(source_path)
            if source_fingerprint is None:
                source_fingerprint = pair_transaction.file_fingerprint(source_path)
                source_fingerprints[source_path] = source_fingerprint
            if source_fingerprint != {
                "byteLength": record["input1m"]["byteLength"],
                "sha256": record["input1m"]["sha256"],
            }:
                raise RuntimeError(f"{base}: 1m input bytes changed before receipt")
            records.append(record)
    if len(records) != 645:
        raise ValueError(f"derivation lineage expected 645 frames, got {len(records)}")
    return records


def derive_dataset(
    index_path: Path = DEFAULT_INDEX,
    history_root: Path | None = None,
    symbols: set[str] | None = None,
    timeframes: set[str] | None = None,
    dry_run: bool = False,
    resume: bool = True,
    *,
    canonical_authorization_path: Path | None = None,
    lineage_path: Path | None = None,
    invocation_argv: Sequence[str] | None = None,
    verify_existing_lineage_files: bool = True,
) -> dict[str, Any]:
    index_path = index_path.resolve()
    history_root = (history_root or index_path.parent).resolve()
    production = lineage_path is not None
    project_root: Path | None = None
    authorized: formal_bound_plan.AuthorizedBoundPlan | None = None
    source_index_bytes: bytes | None = None
    generation: str | None = None
    initial_code_fingerprint: tuple[int, str] | None = None
    if production:
        project_root = _project_root_for_index(index_path, history_root)
        lineage_path = lineage_path.resolve()
        expected_lineage = formal_bound_plan.derivation_lineage_path(project_root).resolve()
        if lineage_path != expected_lineage:
            raise ValueError("derivation lineage must use the fixed project report path")
        pair_transaction.ensure_confined_parent(
            project_root, lineage_path, "history derivation lineage receipt"
        )
        pair_transaction.recover_pair(
            root=project_root,
            journal_path=_lineage_transaction_path(lineage_path),
            first_path=lineage_path,
            second_path=index_path,
        )
        canonical_authorization_path = (
            canonical_authorization_path or formal_bound_plan.authorization_report_path(project_root)
        )
        try:
            authorized = formal_bound_plan.authorize_from_report(
                canonical_authorization_path,
                root=project_root,
                index_path=index_path,
                verify_staged_files=False,
            )
        except formal_bound_plan.BoundPlanAuthorizationError:
            if not lineage_path.is_file():
                raise
            completed = formal_bound_plan.authorize_from_report(
                canonical_authorization_path,
                root=project_root,
                index_path=index_path,
                verify_staged_files=False,
                derivation_report_path=lineage_path,
                verify_derivation_files=verify_existing_lineage_files,
            )
            return {
                "status": "ok",
                "dryRun": dry_run,
                "symbols": 129,
                "frames": 645,
                "statusCounts": {"resumed": 645},
                "indexCounts": {
                    "symbolCount": completed.index.get("symbolCount"),
                    "frameCount": completed.index.get("frameCount"),
                    "timeframeCounts": completed.index.get("timeframeCounts"),
                },
                "lineage": {
                    "path": str(completed.derivation_report_path),
                    "sha256": completed.derivation_report_sha256,
                    "published": True,
                },
                "reports": [],
            }
        source_index_bytes = index_path.read_bytes()
        source_index_fingerprint = pair_transaction.file_fingerprint(index_path)
        if (
            len(source_index_bytes) != source_index_fingerprint["byteLength"]
            or hashlib.sha256(source_index_bytes).hexdigest() != source_index_fingerprint["sha256"]
            or source_index_fingerprint["sha256"] != authorized.canonical_index_output_sha256
        ):
            raise RuntimeError("canonical index changed after authorization")
        code_size, code_sha = sha256_file(Path(__file__).resolve())
        initial_code_fingerprint = (code_size, code_sha)
        generation = f"d{authorized.index_sha256[:12]}-{code_sha[:12]}-{uuid.uuid4().hex[:12]}"

    if production:
        assert source_index_bytes is not None
        try:
            index = json.loads(source_index_bytes.decode("utf-8"))
        except (UnicodeError, json.JSONDecodeError) as error:
            raise ValueError(f"{index_path}: invalid canonical history-v1 index: {error}") from error
    else:
        index = read_json(index_path)
    if not isinstance(index, dict) or not isinstance(index.get("symbols"), dict):
        raise ValueError(f"{index_path}: invalid history-v1 index")
    version = str(index.get("version") or "")
    if version and version != "history-v1":
        raise ValueError(f"{index_path}: expected history-v1, got {version}")

    selected_timeframes = sorted(timeframes or set(TARGET_SECONDS), key=lambda value: TARGET_SECONDS[value])
    unknown_timeframes = set(selected_timeframes).difference(TARGET_SECONDS)
    if unknown_timeframes:
        raise ValueError(f"unsupported timeframes: {', '.join(sorted(unknown_timeframes))}")
    known_symbols = set(index["symbols"])
    selected_symbols = sorted(symbols or known_symbols)
    missing_symbols = set(selected_symbols).difference(known_symbols)
    if missing_symbols:
        raise ValueError(f"symbols not found in index: {', '.join(sorted(missing_symbols))}")
    if production:
        if len(known_symbols) != 129 or set(selected_symbols) != known_symbols:
            raise ValueError("lineage publication requires all 129 symbols")
        if set(selected_timeframes) != set(TARGET_SECONDS):
            raise ValueError("lineage publication requires all five derived timeframes")
        before_counts = {
            "symbolCount": index.get("symbolCount"),
            "frameCount": index.get("frameCount"),
            "timeframeCounts": index.get("timeframeCounts"),
        }
        expected_before = {
            "symbolCount": 129,
            "frameCount": 439,
            "timeframeCounts": {"1m": 129, "5m": 62, "15m": 62, "1h": 62, "4h": 62, "1d": 62},
        }
        if before_counts != expected_before:
            raise ValueError(f"lineage derivation must start at the 129/439 canonical boundary: {before_counts}")

    reports: list[dict[str, Any]] = []
    for symbol in selected_symbols:
        reports.extend(
            derive_symbol(
                index,
                index_path,
                history_root,
                symbol,
                selected_timeframes,
                dry_run,
                resume,
                output_generation=generation,
                defer_index_write=production,
            )
        )
    declared_counts = {
        "symbolCount": index.get("symbolCount"),
        "frameCount": index.get("frameCount"),
        "timeframeCounts": index.get("timeframeCounts"),
    }
    index_counts = refresh_index_counts(index)
    if not dry_run and not production and declared_counts != index_counts:
        index["generatedAt"] = datetime.now(timezone.utc).isoformat()
        atomic_write_json(index_path, index)
    statuses = Counter(str(item["status"]) for item in reports)
    result = {
        "status": "ok",
        "dryRun": dry_run,
        "symbols": len(selected_symbols),
        "frames": len(reports),
        "statusCounts": dict(statuses),
        "indexCounts": index_counts,
        "reports": reports,
    }
    if not production or dry_run:
        result["lineage"] = {"published": False, "path": str(lineage_path) if lineage_path else None}
        return result

    assert project_root is not None and lineage_path is not None and authorized is not None
    assert source_index_bytes is not None and generation is not None
    expected_after = {
        "symbolCount": 129,
        "frameCount": 774,
        "timeframeCounts": {name: 129 for name in ("1m", "5m", "15m", "1h", "4h", "1d")},
    }
    if index_counts != expected_after or len(reports) != 645 or statuses != {"derived": 645}:
        raise RuntimeError(
            f"derivation did not complete the exact 129/774 publication barrier: {index_counts}, {dict(statuses)}"
        )
    code_path = Path(__file__).resolve()
    code_size, code_sha = sha256_file(code_path)
    if (code_size, code_sha) != initial_code_fingerprint:
        raise RuntimeError("derivation code changed while the 645-frame lineage was built")
    index["derivationLineage"] = {
        "schemaVersion": formal_bound_plan.DERIVATION_LINEAGE_SCHEMA,
        "generationId": generation,
        "canonicalAuthorizationSha256": authorized.canonical_report_sha256,
        "canonicalOutputIndexSha256": authorized.canonical_index_output_sha256,
        "codeSha256": code_sha,
    }
    index["generatedAt"] = datetime.now(timezone.utc).isoformat()
    index_payload = json_bytes(index)
    index_sha = hashlib.sha256(index_payload).hexdigest()
    frame_records = _frame_lineage_records(index, history_root)
    lineage = {
        "schemaVersion": formal_bound_plan.DERIVATION_LINEAGE_SCHEMA,
        "status": "passed",
        "published": True,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "canonicalAuthorization": {
            "path": str(authorized.canonical_report_path),
            "sha256": authorized.canonical_report_sha256,
            "outputIndexSha256": authorized.canonical_index_output_sha256,
            "outputIndexByteLength": len(source_index_bytes),
        },
        "derivation": {
            "generationId": generation,
            "code": {"path": str(code_path), "byteLength": code_size, "sha256": code_sha},
            "argv": list(invocation_argv or [str(code_path), "--full-release"]),
            "sourceIndex": {
                "path": str(index_path),
                "byteLength": len(source_index_bytes),
                "sha256": hashlib.sha256(source_index_bytes).hexdigest(),
            },
            "outputIndex": {
                "path": str(index_path),
                "byteLength": len(index_payload),
                "sha256": index_sha,
                "counts": expected_after,
            },
            "frames": frame_records,
        },
    }
    lineage_payload = (
        json.dumps(lineage, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    ).encode("utf-8")
    # Close the canonical-index validation-to-commit race.  Versioned outputs
    # may remain after failure, but neither this index nor a lineage receipt is
    # published unless the original canonical bytes are still current.
    if index_path.read_bytes() != source_index_bytes:
        raise RuntimeError("canonical index changed before final lineage publication")
    canonical_report_fingerprint = pair_transaction.file_fingerprint(
        authorized.canonical_report_path
    )
    if canonical_report_fingerprint["sha256"] != authorized.canonical_report_sha256:
        raise RuntimeError("canonical authorization receipt changed before lineage publication")
    pair_transaction.publish_pair(
        root=project_root,
        journal_path=_lineage_transaction_path(lineage_path),
        first_path=lineage_path,
        first_payload=lineage_payload,
        second_path=index_path,
        second_payload=index_payload,
        transaction_name="history-derivation-lineage-publication",
        second_expected_current={
            "byteLength": len(source_index_bytes),
            "sha256": authorized.canonical_index_output_sha256,
        },
    )
    result["lineage"] = {
        "published": True,
        "path": str(lineage_path),
        "sha256": hashlib.sha256(lineage_payload).hexdigest(),
        "generationId": generation,
        "canonicalInputIndexSha256": authorized.canonical_index_output_sha256,
        "outputIndexSha256": index_sha,
        "frameCount": 645,
    }
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--history-root", type=Path)
    parser.add_argument(
        "--canonical-authorization",
        type=Path,
        default=DEFAULT_CANONICAL_AUTHORIZATION,
        help="fixed canonical 129/439 authorization receipt",
    )
    parser.add_argument(
        "--lineage",
        type=Path,
        default=DEFAULT_LINEAGE,
        help="fixed final 129/774 derivation lineage receipt",
    )
    parser.add_argument("--symbols", nargs="*", help="optional symbols; comma-separated values are accepted")
    parser.add_argument(
        "--timeframes",
        nargs="*",
        default=list(TARGET_SECONDS),
        help="subset of 5m,15m,1h,4h,1d; comma-separated values are accepted",
    )
    parser.add_argument("--dry-run", action="store_true", help="fully validate and plan without writing files or index")
    parser.add_argument("--force", action="store_true", help="rewrite matching derived frames instead of resuming them")
    args = parser.parse_args()

    symbols = normalize_values(args.symbols)
    timeframes = normalize_values(args.timeframes, set(TARGET_SECONDS))
    result = derive_dataset(
        index_path=args.index,
        history_root=args.history_root,
        symbols={value.upper() for value in symbols} if symbols else None,
        timeframes=timeframes,
        dry_run=args.dry_run,
        resume=not args.force,
        canonical_authorization_path=args.canonical_authorization,
        lineage_path=args.lineage,
        invocation_argv=[str(Path(__file__).resolve()), *sys.argv[1:]],
    )
    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))


if __name__ == "__main__":
    main()
