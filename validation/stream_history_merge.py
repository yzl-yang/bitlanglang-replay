"""Memory-bounded, atomic merging for large candle JSON arrays.

Archive backfills can add millions of candles to history files that are
already hundreds of megabytes.  This module deliberately keeps neither side
in memory: archive candidates are staged in a temporary SQLite table and the
existing JSON array is decoded incrementally while a sorted SQLite cursor is
merged into an atomic replacement file.
"""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator


JSON_CHUNK_SIZE = 64 * 1024
SQLITE_BATCH_SIZE = 512


@dataclass(frozen=True)
class MergeStats:
    existing: int
    added: int
    total: int
    first_time: int | None
    last_time: int | None
    replaced: bool
    transformed: int = 0


@dataclass(frozen=True)
class HistoryStats:
    count: int
    first_time: int | None
    last_time: int | None


def iter_json_array(path: Path, chunk_size: int = JSON_CHUNK_SIZE) -> Iterator[Any]:
    """Yield values from a top-level JSON array without loading the file.

    ``json.JSONDecoder.raw_decode`` is used only on a bounded text buffer.  The
    buffer grows beyond ``chunk_size`` solely when one individual JSON value is
    larger than a chunk, which candle objects are not.
    """
    decoder = json.JSONDecoder()
    with path.open("r", encoding="utf-8", newline="") as handle:
        buffer = ""
        offset = 0
        eof = False

        def refill() -> bool:
            nonlocal buffer, offset, eof
            if eof:
                return False
            if offset:
                buffer = buffer[offset:]
                offset = 0
            chunk = handle.read(chunk_size)
            if chunk:
                buffer += chunk
                return True
            eof = True
            return False

        refill()
        while True:
            while offset < len(buffer) and buffer[offset].isspace():
                offset += 1
            if offset < len(buffer):
                break
            if not refill():
                raise ValueError(f"{path} is empty; expected a JSON array")
        if buffer[offset] != "[":
            raise ValueError(f"{path} does not contain a top-level JSON array")
        offset += 1
        expect_value = True

        while True:
            while True:
                while offset < len(buffer) and buffer[offset].isspace():
                    offset += 1
                if offset < len(buffer) or not refill():
                    break
            if offset >= len(buffer):
                raise ValueError(f"{path} contains an unterminated JSON array")

            marker = buffer[offset]
            if marker == "]":
                offset += 1
                break
            if not expect_value:
                if marker != ",":
                    raise ValueError(f"{path} has invalid JSON array punctuation")
                offset += 1
                expect_value = True
                continue

            while True:
                try:
                    value, end = decoder.raw_decode(buffer, offset)
                    break
                except json.JSONDecodeError as error:
                    if refill():
                        continue
                    raise ValueError(f"{path} contains invalid JSON: {error}") from error
            offset = end
            expect_value = False
            yield value

        while True:
            while offset < len(buffer) and buffer[offset].isspace():
                offset += 1
            if offset < len(buffer):
                raise ValueError(f"{path} has trailing content after the JSON array")
            if not refill():
                break


def candle_timestamp(row: Any, label: str) -> int:
    if not isinstance(row, dict) or "time" not in row:
        raise ValueError(f"{label} row is not a candle object")
    try:
        return int(row["time"])
    except (TypeError, ValueError) as error:
        raise ValueError(f"{label} row has an invalid timestamp") from error


def scan_history_file(path: Path) -> HistoryStats:
    """Validate chronological order and return boundaries in constant memory."""
    if not path.exists():
        return HistoryStats(count=0, first_time=None, last_time=None)
    count = 0
    first_time: int | None = None
    last_time: int | None = None
    for row in iter_json_array(path):
        timestamp = candle_timestamp(row, "existing history")
        if last_time is not None and timestamp <= last_time:
            raise ValueError("existing history timestamps are not strictly increasing")
        if first_time is None:
            first_time = timestamp
        last_time = timestamp
        count += 1
    return HistoryStats(count=count, first_time=first_time, last_time=last_time)


@contextmanager
def candidate_store(destination: Path) -> Iterator[sqlite3.Connection]:
    """Create a disk-backed candidate table beside the destination.

    Keeping the database in the destination directory makes cleanup and free
    space behavior predictable.  It is always removed, including on download,
    validation, merge, or injected-test failures.
    """
    destination.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(
        dir=destination.parent,
        prefix=f".{destination.name}.candidates.",
        suffix=".sqlite3",
    )
    os.close(descriptor)
    database_path = Path(name)
    connection: sqlite3.Connection | None = None
    try:
        connection = sqlite3.connect(database_path)
        connection.execute("PRAGMA journal_mode=DELETE")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA temp_store=FILE")
        connection.execute("PRAGMA cache_size=-4096")
        connection.execute(
            "CREATE TABLE candidates ("
            "time INTEGER PRIMARY KEY, payload TEXT NOT NULL"
            ") WITHOUT ROWID"
        )
        yield connection
    finally:
        if connection is not None:
            connection.close()
        database_path.unlink(missing_ok=True)
        Path(f"{database_path}-journal").unlink(missing_ok=True)
        Path(f"{database_path}-wal").unlink(missing_ok=True)
        Path(f"{database_path}-shm").unlink(missing_ok=True)


def stage_candidates(
    connection: sqlite3.Connection,
    rows: Iterable[dict[str, Any]],
    clip_ranges: Iterable[dict[str, int]],
    *,
    end_inclusive: bool = False,
) -> int:
    """Stage clipped rows, preserving the first archive row per timestamp."""
    clips = [
        (int(item["start"]), int(item["end"]))
        for item in clip_ranges
        if int(item["end"]) >= int(item["start"])
    ]
    batch: list[tuple[int, str]] = []
    before = int(connection.execute("SELECT COUNT(*) FROM candidates").fetchone()[0])
    previous: int | None = None
    try:
        for row in rows:
            timestamp = candle_timestamp(row, "archive")
            if previous is not None and timestamp <= previous:
                raise ValueError("archive timestamps are not strictly increasing")
            previous = timestamp
            timestamp_ms = timestamp * 1000
            if not any(
                start <= timestamp_ms <= end if end_inclusive else start <= timestamp_ms < end
                for start, end in clips
            ):
                continue
            batch.append((timestamp, json.dumps(row, ensure_ascii=False, separators=(",", ":"))))
            if len(batch) < SQLITE_BATCH_SIZE:
                continue
            connection.executemany(
                "INSERT OR IGNORE INTO candidates(time, payload) VALUES (?, ?)",
                batch,
            )
            batch.clear()
        if batch:
            connection.executemany(
                "INSERT OR IGNORE INTO candidates(time, payload) VALUES (?, ?)",
                batch,
            )
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    after = int(connection.execute("SELECT COUNT(*) FROM candidates").fetchone()[0])
    return after - before


def _candidate_rows(connection: sqlite3.Connection) -> Iterator[tuple[int, str]]:
    cursor = connection.execute("SELECT time, payload FROM candidates ORDER BY time")
    for timestamp, payload in cursor:
        yield int(timestamp), str(payload)


def merge_history_file(
    path: Path,
    connection: sqlite3.Connection,
    *,
    fault_after_rows: int | None = None,
    transform_existing: Callable[[dict[str, Any]], tuple[dict[str, Any], bool]] | None = None,
) -> MergeStats:
    """Atomically merge staged candidates into ``path`` with existing rows winning.

    ``fault_after_rows`` exists solely for deterministic interruption tests.
    The replacement is never published until parsing, ordering validation,
    serialization, flushing, and ``fsync`` have all completed.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".merge.tmp",
    )
    temporary = Path(temporary_name)
    existing_count = 0
    added = 0
    total = 0
    first_time: int | None = None
    last_time: int | None = None
    previous_existing: int | None = None
    transformed = 0

    candidates = iter(_candidate_rows(connection))
    candidate = next(candidates, None)

    def existing_rows() -> Iterator[Any]:
        if not path.exists():
            return
        yield from iter_json_array(path)

    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            handle.write("[")
            first_output = True

            def write_payload(timestamp: int, payload: str, is_existing: bool) -> None:
                nonlocal first_output, total, added, first_time, last_time
                if last_time is not None and timestamp <= last_time:
                    raise ValueError("merged history timestamps are not strictly increasing")
                if not first_output:
                    handle.write(",")
                handle.write(payload)
                first_output = False
                total += 1
                if not is_existing:
                    added += 1
                if first_time is None:
                    first_time = timestamp
                last_time = timestamp
                if fault_after_rows is not None and total >= fault_after_rows:
                    raise RuntimeError("injected merge interruption")

            for row in existing_rows():
                existing_time = candle_timestamp(row, "existing history")
                if previous_existing is not None and existing_time <= previous_existing:
                    raise ValueError("existing history timestamps are not strictly increasing")
                previous_existing = existing_time
                existing_count += 1
                while candidate is not None and candidate[0] < existing_time:
                    write_payload(candidate[0], candidate[1], False)
                    candidate = next(candidates, None)
                if transform_existing is not None:
                    transformed_row, changed = transform_existing(dict(row))
                    transformed_time = candle_timestamp(transformed_row, "transformed history")
                    if transformed_time != existing_time:
                        raise ValueError("existing-row transform changed candle timestamp")
                    row = transformed_row
                    transformed += int(changed)
                payload = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
                write_payload(existing_time, payload, True)
                if candidate is not None and candidate[0] == existing_time:
                    candidate = next(candidates, None)

            while candidate is not None:
                write_payload(candidate[0], candidate[1], False)
                candidate = next(candidates, None)

            handle.write("]")
            handle.flush()
            os.fsync(handle.fileno())

        replaced = added > 0 or transformed > 0 or not path.exists()
        if replaced:
            os.replace(temporary, path)
        else:
            temporary.unlink(missing_ok=True)
        return MergeStats(
            existing=existing_count,
            added=added,
            total=total,
            first_time=first_time,
            last_time=last_time,
            replaced=replaced,
            transformed=transformed,
        )
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
