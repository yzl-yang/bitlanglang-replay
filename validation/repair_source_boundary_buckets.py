"""Repair higher-timeframe buckets intentionally omitted at 1m source boundaries.

The v5 derivation contract is deliberately conservative: a UTC target bucket
that contains minute candles from more than one recorded source is omitted.  It
must stay omitted by the derivation itself because aggregating those minutes
would fabricate a mixed-venue OHLCV candle.  This tool is the narrowly scoped
second stage.  It asks *one of the actual 1m provenance contracts* for one
native target-period candle and publishes it only when the response is exact,
strictly valid, unit-compatible, and auditable.

Safety properties:

* scanning is streaming and derives candidates from the indexed 1m
  ``sourceSegments`` (never from a trade's ``marketSource``);
* ordinary source-boundary buckets and the proven first-listing daily bucket
  are the only eligible locations;
* one native candle is accepted; minute candles from two venues are never
  combined;
* existing target candles win;
* all required trade-event buckets must resolve before any publication;
* successful empty responses may document an optional non-event gap, while a
  transport, payload, timestamp, unit, or ambiguity failure publishes nothing;
* history files and the index are staged first and committed with a recoverable
  journal.  The CLI is scan-only unless ``--fetch-dry-run`` or ``--apply`` is
  explicitly supplied.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import sys
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Sequence
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import build_symbol_history as builder  # noqa: E402
import derive_timeframes_from_1m as derive  # noqa: E402
import repair_history_gaps as gap_repair  # noqa: E402
import stream_history_merge as stream_merge  # noqa: E402
import validate_market as market  # noqa: E402


DEFAULT_INDEX = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_HISTORY_ROOT = DEFAULT_INDEX.parent
DEFAULT_MVP = ROOT / "src" / "data" / "mvp-data.json"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "source_boundary_fallback.json"
TARGET_TIMEFRAMES = ("5m", "15m", "1h", "4h", "1d")
INTERVAL_SECONDS = dict(derive.TARGET_SECONDS)
FALLBACK_VERSION = 1
FALLBACK_POLICY = "strict-native-event-provenance-identical-multisource-v2"
FALLBACK_ORIGIN = "verified-boundary-fallback"
EVENT_SELECTION_POLICY = (
    "single event provenance, or identical strict native candles across every provenance"
)
OPTIONAL_SELECTION_POLICY = (
    "actual 1m provenance owning bucket open/first minute; fall through only on proven empty"
)
OPTIONAL_POLICY_MIGRATION_VERSION = 1
LEGACY_OPTIONAL_ATTEMPT_POLICY = (
    "all optional provenance candidates queried after first strict native candle-v1"
)
EVENT_NEAR_RELATIVE = 0.02
UNIT_RATIO_LIMIT = 50.0
# Boundary fallback must use the same venue order as history construction.
# Native-candle fallback is still allowed only after the indexed 1m segment
# proves the higher-priority source has no candle for that bucket.
SOURCE_PRIORITY = dict(builder.SOURCE_PRIORITY)
LOCK_STALE_SECONDS = 6 * 60 * 60


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def utc_iso(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def parse_iso_seconds(value: Any) -> int | None:
    parsed = derive.parse_iso_seconds(value)
    return int(parsed) if parsed is not None else None


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def candle_sha256(candle: dict[str, Any]) -> str:
    normalized = derive.validate_candle(candle, "fallback candle")
    return sha256_bytes(
        json.dumps(
            normalized,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
            allow_nan=False,
        ).encode("utf-8")
    )


def sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
            length += len(chunk)
    return length, digest.hexdigest()


def atomic_write(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(json_bytes(value))
            handle.flush()
            os.fsync(handle.fileno())
        derive.replace_atomic_with_retry(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _pid_is_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        process_query_limited_information = 0x1000
        handle = ctypes.windll.kernel32.OpenProcess(  # type: ignore[attr-defined]
            process_query_limited_information,
            False,
            pid,
        )
        if not handle:
            return False
        ctypes.windll.kernel32.CloseHandle(handle)  # type: ignore[attr-defined]
        return True
    try:
        os.kill(pid, 0)
    except PermissionError:
        return True
    except OSError:
        return False
    return True


@contextmanager
def index_writer_lock(index_path: Path) -> Iterator[Path]:
    """Acquire one exact writer lock, reclaiming only a proven stale owner."""

    lock_path = index_path.with_name(f".{index_path.name}.source-boundary-fallback.lock")
    while True:
        try:
            descriptor = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            break
        except FileExistsError as error:
            try:
                value = read_json(lock_path)
                pid = int(value.get("pid")) if isinstance(value, dict) else -1
                created = float(value.get("createdEpoch")) if isinstance(value, dict) else math.nan
            except (OSError, UnicodeError, ValueError, TypeError, json.JSONDecodeError):
                pid = -1
                created = math.nan
            age = time.time() - created if math.isfinite(created) else -1
            if age >= LOCK_STALE_SECONDS and not _pid_is_alive(pid):
                try:
                    lock_path.unlink()
                except FileNotFoundError:
                    continue
                continue
            raise RuntimeError(f"another history index writer holds {lock_path}") from error
    try:
        payload = json_bytes(
            {"version": 1, "pid": os.getpid(), "createdEpoch": time.time()}
        )
        os.write(descriptor, payload)
        os.fsync(descriptor)
        yield lock_path
    finally:
        os.close(descriptor)
        lock_path.unlink(missing_ok=True)


def resolve_history_path(history_root: Path, base: str, timeframe: str, frame: dict[str, Any]) -> Path:
    value = frame.get("file")
    marker = "/data/history/"
    if isinstance(value, str):
        normalized = value.replace("\\", "/")
        if marker in normalized:
            relative = normalized.split(marker, 1)[1]
            candidate = (history_root / relative).resolve()
            resolved_root = history_root.resolve()
            if candidate != resolved_root and resolved_root in candidate.parents:
                return candidate
            raise ValueError(f"unsafe history path: {value}")
    return history_root / base / f"{timeframe}.json"


@dataclass(frozen=True, order=True)
class Contract:
    source: str
    market_symbol: str
    price_factor: float

    @classmethod
    def from_provenance(cls, value: dict[str, Any] | None) -> "Contract | None":
        if not isinstance(value, dict):
            return None
        source = str(value.get("source") or "")
        symbol = str(value.get("marketSymbol") or "")
        try:
            factor = float(value.get("priceFactor", 1.0))
        except (TypeError, ValueError, OverflowError):
            return None
        if not source or not symbol or not math.isfinite(factor) or factor <= 0:
            return None
        return cls(source, symbol, factor)

    def as_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "marketSymbol": self.market_symbol,
            "priceFactor": self.price_factor,
        }


def contract_sort_key(contract: Contract) -> tuple[int, str, str, float]:
    return (
        SOURCE_PRIORITY.get(contract.source, 99),
        contract.source,
        contract.market_symbol,
        contract.price_factor,
    )


@dataclass
class ContractObserved:
    first_time: int
    last_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    count: int = 0

    @classmethod
    def begin(cls, candle: dict[str, int | float]) -> "ContractObserved":
        timestamp = int(candle["time"])
        return cls(
            first_time=timestamp,
            last_time=timestamp,
            open=float(candle["open"]),
            high=float(candle["high"]),
            low=float(candle["low"]),
            close=float(candle["close"]),
            volume=float(candle["volume"]),
            count=1,
        )

    def add(self, candle: dict[str, int | float]) -> None:
        self.last_time = int(candle["time"])
        self.high = max(self.high, float(candle["high"]))
        self.low = min(self.low, float(candle["low"]))
        self.close = float(candle["close"])
        self.volume = math.fsum((self.volume, float(candle["volume"])))
        self.count += 1

    def as_dict(self, bucket_start: int, interval: int) -> dict[str, Any]:
        return {
            "firstMinute": utc_iso(self.first_time),
            "lastMinute": utc_iso(self.last_time),
            "minuteCount": self.count,
            "ownsBucketOpen": self.first_time == bucket_start,
            "ownsBucketClose": self.last_time == bucket_start + interval - 60,
            "observedOpen": self.open,
            "observedHigh": self.high,
            "observedLow": self.low,
            "observedClose": self.close,
            "observedVolume": self.volume,
        }


@dataclass
class BucketAudit:
    timeframe: str
    start: int
    first_time: int
    last_time: int
    previous_time: int
    count: int = 0
    continuous: bool = True
    source_consistent: bool = True
    first_contract: Contract | None = None
    provenance_counts: Counter[Contract] = field(default_factory=Counter)
    observed_by_contract: dict[Contract, ContractObserved] = field(default_factory=dict)
    unmapped_minutes: int = 0
    low: float = math.inf
    high: float = -math.inf

    @classmethod
    def begin(
        cls,
        timeframe: str,
        start: int,
        candle: dict[str, int | float],
        contract: Contract | None,
    ) -> "BucketAudit":
        timestamp = int(candle["time"])
        audit = cls(
            timeframe=timeframe,
            start=start,
            first_time=timestamp,
            last_time=timestamp,
            previous_time=timestamp,
        )
        audit.add(candle, contract, first=True)
        return audit

    def add(
        self,
        candle: dict[str, int | float],
        contract: Contract | None,
        *,
        first: bool = False,
    ) -> None:
        timestamp = int(candle["time"])
        if not first and timestamp != self.previous_time + 60:
            self.continuous = False
        if first:
            self.first_contract = contract
            self.source_consistent = contract is not None
        elif contract is None or self.first_contract is None or contract != self.first_contract:
            self.source_consistent = False
        if contract is None:
            self.unmapped_minutes += 1
        else:
            self.provenance_counts[contract] += 1
            observed = self.observed_by_contract.get(contract)
            if observed is None:
                self.observed_by_contract[contract] = ContractObserved.begin(candle)
            else:
                observed.add(candle)
        self.previous_time = timestamp
        self.last_time = timestamp
        self.count += 1
        self.low = min(self.low, float(candle["low"]))
        self.high = max(self.high, float(candle["high"]))

    def as_evidence(self) -> dict[str, Any]:
        interval = INTERVAL_SECONDS[self.timeframe]
        return {
            "timeframe": self.timeframe,
            "bucketStart": utc_iso(self.start),
            "bucketEndExclusive": utc_iso(self.start + interval),
            "firstMinute": utc_iso(self.first_time),
            "lastMinute": utc_iso(self.last_time),
            "minuteCount": self.count,
            "expectedMinuteCount": interval // 60,
            "continuous": self.continuous,
            "sourceBoundaryOrUnmapped": not self.source_consistent,
            "unmappedMinutes": self.unmapped_minutes,
            "firstContract": self.first_contract.as_dict() if self.first_contract else None,
            "contracts": [
                {
                    **contract.as_dict(),
                    **self.observed_by_contract[contract].as_dict(self.start, interval),
                }
                for contract, count in sorted(
                    self.provenance_counts.items(),
                    key=lambda item: (-item[1], contract_sort_key(item[0])),
                )
            ],
            "observedLow": self.low,
            "observedHigh": self.high,
        }


def expected_events(trades: Sequence[dict[str, Any]]) -> dict[tuple[str, str, int], list[dict[str, Any]]]:
    result: dict[tuple[str, str, int], list[dict[str, Any]]] = defaultdict(list)
    for trade in trades:
        if trade.get("marketStatus") == "unavailable":
            continue
        base = str(trade.get("baseSymbol") or "").upper()
        if not base:
            continue
        for event_name, time_field, price_field in (
            ("entry", "entryTime", "entryPrice"),
            ("exit", "exitTime", "exitPrice"),
        ):
            timestamp_ms = builder.event_ms(str(trade[time_field]))
            minute = timestamp_ms // 60_000 * 60
            for timeframe in TARGET_TIMEFRAMES:
                interval = INTERVAL_SECONDS[timeframe]
                bucket = minute - minute % interval
                result[(base, timeframe, bucket)].append(
                    {
                        "tradeId": int(trade["id"]),
                        "event": event_name,
                        "eventTime": str(trade[time_field]),
                        "expectedEventMinute": utc_iso(minute),
                        "expectedEventMinuteSeconds": minute,
                        "price": float(trade[price_field]),
                        "minutePresent": False,
                        "provenance": None,
                    }
                )
    return result


def _finalize_audit(
    audit: BucketAudit | None,
    stored: dict[str, dict[int, BucketAudit]],
    wanted: dict[str, set[int]],
) -> None:
    if audit is None:
        return
    if not audit.source_consistent or audit.start in wanted.get(audit.timeframe, set()):
        stored[audit.timeframe][audit.start] = audit


def scan_source_buckets(
    source_path: Path,
    source_frame: dict[str, Any],
    timeframes: Iterable[str],
    *,
    events_by_bucket: dict[tuple[str, int], list[dict[str, Any]]] | None = None,
    wanted_buckets: dict[str, set[int]] | None = None,
) -> tuple[dict[str, dict[int, BucketAudit]], dict[str, Any]]:
    """Stream one 1m file once and reproduce v5's source-boundary decision."""

    selected = tuple(sorted(set(timeframes), key=lambda item: INTERVAL_SECONDS[item]))
    wanted = {timeframe: set(values) for timeframe, values in (wanted_buckets or {}).items()}
    for timeframe, bucket in (events_by_bucket or {}):
        wanted.setdefault(timeframe, set()).add(bucket)
    stored: dict[str, dict[int, BucketAudit]] = {timeframe: {} for timeframe in selected}
    active: dict[str, BucketAudit | None] = {timeframe: None for timeframe in selected}
    resolver = derive.SourceResolver(source_frame, origin="indexed-1m", source_timeframe="1m")
    minute_events: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for rows in (events_by_bucket or {}).values():
        for event in rows:
            minute_events[int(event["expectedEventMinuteSeconds"])].append(event)

    first: int | None = None
    last: int | None = None
    previous: int | None = None
    count = 0
    for row_index, raw in enumerate(derive.iter_json_array(source_path)):
        candle = derive.validate_candle(raw, f"{source_path} row {row_index}")
        timestamp = int(candle["time"])
        if timestamp % 60:
            raise ValueError(f"{source_path} row {row_index}: 1m candle is not minute aligned")
        if previous is not None and timestamp <= previous:
            raise ValueError(f"{source_path}: 1m candle times are not strictly increasing")
        previous = timestamp
        first = timestamp if first is None else first
        last = timestamp
        count += 1
        provenance = resolver.resolve(timestamp)
        contract = Contract.from_provenance(provenance)
        for event in minute_events.get(timestamp, []):
            event["minutePresent"] = True
            event["provenance"] = contract.as_dict() if contract else None
        for timeframe in selected:
            interval = INTERVAL_SECONDS[timeframe]
            bucket_start = timestamp - timestamp % interval
            current = active[timeframe]
            if current is None or current.start != bucket_start:
                _finalize_audit(current, stored, wanted)
                current = BucketAudit.begin(timeframe, bucket_start, candle, contract)
                active[timeframe] = current
            else:
                current.add(candle, contract)
    for timeframe in selected:
        _finalize_audit(active[timeframe], stored, wanted)
    if first is None or last is None:
        raise ValueError(f"{source_path}: 1m candle file is empty")
    indexed_count = int(source_frame.get("count") or 0)
    if indexed_count and indexed_count != count:
        raise ValueError(f"{source_path}: index count {indexed_count} != streamed count {count}")
    return stored, {"count": count, "first": first, "last": last}


def audit_recorded_buckets(
    source_path: Path,
    source_frame: dict[str, Any],
    records_by_timeframe: dict[str, Sequence[dict[str, Any]]],
) -> dict[tuple[str, int], dict[str, Any]]:
    """Return independent 1m proofs for validator-recorded fallback buckets."""

    wanted: dict[str, set[int]] = defaultdict(set)
    proof_events: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for timeframe, records in records_by_timeframe.items():
        for record in records:
            timestamp = parse_iso_seconds(record.get("time"))
            if timestamp is not None:
                wanted[timeframe].add(timestamp)
                events = record.get("events") if isinstance(record, dict) else None
                if isinstance(events, list):
                    for event in events:
                        minute = parse_iso_seconds(event.get("expectedEventMinute")) if isinstance(event, dict) else None
                        if minute is None:
                            continue
                        proof_events[(timeframe, timestamp)].append(
                            {
                                "tradeId": event.get("tradeId"),
                                "event": event.get("event"),
                                "expectedEventMinute": utc_iso(minute),
                                "expectedEventMinuteSeconds": minute,
                                "minutePresent": False,
                                "provenance": None,
                            }
                        )
    selected = [timeframe for timeframe in wanted if timeframe in TARGET_TIMEFRAMES]
    if not selected:
        return {}
    stored, stats = scan_source_buckets(
        source_path,
        source_frame,
        selected,
        events_by_bucket=proof_events,
        wanted_buckets=wanted,
    )
    result: dict[tuple[str, int], dict[str, Any]] = {}
    for timeframe in selected:
        # Return every independently observed boundary, not only metadata's
        # claimed locations.  This lets the validator prove set equality and
        # prevents a forged record subset with the same aggregate count.
        proof_times = set(wanted.get(timeframe, set()))
        proof_times.update(
            timestamp
            for timestamp, audit in stored.get(timeframe, {}).items()
            if not audit.source_consistent
        )
        for timestamp in sorted(proof_times):
            audit = stored.get(timeframe, {}).get(timestamp)
            if audit is None:
                result[(timeframe, timestamp)] = {
                    "present": False,
                    "sourceBoundaryOrUnmapped": False,
                    "listingFirstDayPartial": False,
                }
                continue
            evidence = audit.as_evidence()
            evidence.update(
                {
                    "present": True,
                    "listingFirstDayPartial": bool(
                        timeframe == "1d"
                        and proven_listing_first_day(source_frame, int(stats["first"]), timestamp)
                    ),
                    "events": [
                        {
                            "tradeId": event.get("tradeId"),
                            "event": event.get("event"),
                            "expectedEventMinute": event.get("expectedEventMinute"),
                            "minutePresent": event.get("minutePresent") is True,
                            "provenance": copy.deepcopy(event.get("provenance")),
                        }
                        for event in proof_events.get((timeframe, timestamp), [])
                    ],
                }
            )
            result[(timeframe, timestamp)] = evidence
    return result


def find_existing_candles(
    path: Path, wanted: set[int]
) -> dict[int, dict[str, int | float]]:
    if not wanted:
        return {}
    if not path.is_file():
        raise ValueError(f"missing target history file: {path}")
    found: dict[int, dict[str, int | float]] = {}
    previous: int | None = None
    maximum = max(wanted)
    for index, raw in enumerate(derive.iter_json_array(path)):
        candle = derive.validate_candle(raw, f"{path} row {index}")
        timestamp = int(candle["time"])
        if previous is not None and timestamp <= previous:
            raise ValueError(f"{path}: target candle times are not strictly increasing")
        previous = timestamp
        if timestamp in wanted:
            found[timestamp] = candle
        if timestamp > maximum and set(found) == wanted:
            break
    return found


def find_existing_times(path: Path, wanted: set[int]) -> set[int]:
    return set(find_existing_candles(path, wanted))


def proven_listing_first_day(
    source_frame: dict[str, Any], source_first: int, bucket: int
) -> bool:
    """Require the partial day to be the exact proven indexed listing edge."""

    if not (bucket == source_first - source_first % 86_400 and source_first > bucket):
        return False
    if (
        parse_iso_seconds(source_frame.get("requestedStart")) != source_first
        or parse_iso_seconds(source_frame.get("start")) != source_first
    ):
        return False
    segments = source_frame.get("sourceSegments")
    if not isinstance(segments, list) or not segments:
        return False
    containing = []
    for segment in segments:
        if not isinstance(segment, dict):
            continue
        start = parse_iso_seconds(segment.get("start"))
        end = parse_iso_seconds(segment.get("end")) if segment.get("end") is not None else None
        if start is not None and start <= source_first and (end is None or source_first < end):
            containing.append(segment)
    if len(containing) != 1:
        return False
    era = source_frame.get("assetIdentityEra")
    if isinstance(era, dict) and era.get("notBefore") is not None:
        not_before = parse_iso_seconds(era.get("notBefore"))
        if not_before is None or source_first < not_before:
            return False
    return True


def proven_existing_derived_partial(
    frame: dict[str, Any],
    timeframe: str,
    bucket: int,
    audit: BucketAudit,
) -> bool:
    """Recognize a v5-derived listing partial already present in history.

    This is deliberately narrower than merely finding a candle at the target
    timestamp.  The independently streamed 1m bucket must itself satisfy the
    partial-leading rule, and one exact derived-1m source segment plus the v5
    derivation metadata must bind that candle to the same source contract and
    first real minute.  Source-boundary candles never qualify here.
    """

    interval = INTERVAL_SECONDS.get(timeframe)
    if interval is None or not audit.source_consistent or audit.first_contract is None:
        return False
    if not (
        audit.start == bucket
        and audit.continuous
        and audit.first_time > bucket
        and audit.last_time == bucket + interval - 60
        and audit.count == (audit.last_time - audit.first_time) // 60 + 1
    ):
        return False
    derived = frame.get("derivedFrom")
    if not isinstance(derived, dict):
        return False
    try:
        partial_count = int(derived.get("partialLeadingBuckets"))
    except (TypeError, ValueError, OverflowError):
        return False
    if (
        frame.get("derivationVersion") != derive.DERIVATION_VERSION
        or frame.get("sourceSelection") != "derived-1m-overlap-native-outside"
        or derived.get("timeframe") != "1m"
        or derived.get("algorithm") != derive.ALGORITHM
        or derived.get("mergePolicy") != derive.MERGE_POLICY
        or partial_count < 1
        or parse_iso_seconds(derived.get("inputStart")) != audit.first_time
    ):
        return False
    matching: list[dict[str, Any]] = []
    segments = frame.get("sourceSegments")
    if not isinstance(segments, list):
        return False
    for segment in segments:
        if not isinstance(segment, dict):
            continue
        if (
            parse_iso_seconds(segment.get("start")) == bucket
            and parse_iso_seconds(segment.get("end")) == bucket + interval
        ):
            matching.append(segment)
    if len(matching) != 1:
        return False
    segment = matching[0]
    return (
        segment.get("origin") == "derived-1m"
        and segment.get("sourceTimeframe") == "1m"
        and segment.get("bucketCoverage") == "partial-leading"
        and parse_iso_seconds(segment.get("actualFirstMinute")) == audit.first_time
        and Contract.from_provenance(segment) == audit.first_contract
    )


def _existing_records(frame: dict[str, Any]) -> dict[int, dict[str, Any]]:
    metadata = frame.get("sourceBoundaryFallback")
    if not isinstance(metadata, dict) or metadata.get("version") != FALLBACK_VERSION:
        return {}
    records = metadata.get("buckets")
    if not isinstance(records, list):
        return {}
    result: dict[int, dict[str, Any]] = {}
    for record in records:
        timestamp = parse_iso_seconds(record.get("time")) if isinstance(record, dict) else None
        if timestamp is not None:
            result[timestamp] = copy.deepcopy(record)
    return result


def _candidate_contracts(audit: BucketAudit, events: Sequence[dict[str, Any]]) -> list[Contract]:
    if events:
        contracts = {
            contract
            for event in events
            if (contract := Contract.from_provenance(event.get("provenance"))) is not None
        }
        return sorted(contracts, key=contract_sort_key)
    ordered: list[Contract] = []
    if audit.first_contract is not None:
        ordered.append(audit.first_contract)
    remainder = sorted(
        (contract for contract in audit.provenance_counts if contract not in ordered),
        key=lambda contract: (-audit.provenance_counts[contract], contract_sort_key(contract)),
    )
    return ordered + remainder


def proof_candidate_contracts(
    proof: dict[str, Any], required: bool
) -> list[Contract]:
    if required:
        return sorted(
            {
                contract
                for event in (proof.get("events") if isinstance(proof.get("events"), list) else [])
                for contract in [Contract.from_provenance(event.get("provenance")) if isinstance(event, dict) else None]
                if contract is not None
            },
            key=contract_sort_key,
        )
    contracts: list[Contract] = []
    first = Contract.from_provenance(proof.get("firstContract"))
    if first is not None:
        contracts.append(first)
    for value in (proof.get("contracts") if isinstance(proof.get("contracts"), list) else []):
        contract = Contract.from_provenance(value)
        if contract is not None and contract not in contracts:
            contracts.append(contract)
    return contracts


def discover(
    index: dict[str, Any],
    trades: Sequence[dict[str, Any]],
    history_root: Path,
    *,
    symbols: set[str] | None = None,
    timeframes: set[str] | None = None,
) -> dict[str, Any]:
    """Discover every omitted v5 boundary bucket and required event bucket."""

    selected_timeframes = set(timeframes or TARGET_TIMEFRAMES)
    unknown = selected_timeframes.difference(TARGET_TIMEFRAMES)
    if unknown:
        raise ValueError(f"unsupported target timeframes: {', '.join(sorted(unknown))}")
    all_events = expected_events(trades)
    plans: list[dict[str, Any]] = []
    metadata_migrations: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    existing_verified: list[dict[str, Any]] = []
    frame_summaries: list[dict[str, Any]] = []

    for base, symbol_record in sorted(index.get("symbols", {}).items()):
        if symbols is not None and base not in symbols:
            continue
        frames = symbol_record.get("timeframes")
        if not isinstance(frames, dict) or not isinstance(frames.get("1m"), dict):
            failures.append({"base": base, "error": "missing-indexed-1m-frame"})
            continue
        source_frame = frames["1m"]
        source_path = resolve_history_path(history_root, base, "1m", source_frame)
        events_by_bucket = {
            (timeframe, bucket): rows
            for (event_base, timeframe, bucket), rows in all_events.items()
            if event_base == base and timeframe in selected_timeframes
        }
        try:
            scanned, source_stats = scan_source_buckets(
                source_path,
                source_frame,
                selected_timeframes,
                events_by_bucket=events_by_bucket,
            )
        except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
            failures.append({"base": base, "error": f"1m-scan-failed: {error}"})
            continue

        for timeframe in sorted(selected_timeframes, key=lambda item: INTERVAL_SECONDS[item]):
            frame = frames.get(timeframe)
            if not isinstance(frame, dict):
                failures.append({"base": base, "timeframe": timeframe, "error": "missing-target-frame"})
                continue
            boundary_audits = {
                timestamp: audit
                for timestamp, audit in scanned.get(timeframe, {}).items()
                if not audit.source_consistent
            }
            derived = frame.get("derivedFrom") if isinstance(frame.get("derivedFrom"), dict) else {}
            skipped = derived.get("skippedBuckets") if isinstance(derived.get("skippedBuckets"), dict) else {}
            try:
                expected_boundaries = int(skipped.get("sourceBoundaryOrUnmapped", 0))
            except (TypeError, ValueError, OverflowError):
                expected_boundaries = -1
            if expected_boundaries != len(boundary_audits):
                failures.append(
                    {
                        "base": base,
                        "timeframe": timeframe,
                        "error": "boundary-count-does-not-match-v5-derivation",
                        "derivedSkipped": expected_boundaries,
                        "scanned": len(boundary_audits),
                    }
                )

            candidates = dict(boundary_audits)
            for (event_timeframe, bucket), rows in events_by_bucket.items():
                if event_timeframe != timeframe or bucket in candidates:
                    continue
                audit = scanned.get(timeframe, {}).get(bucket)
                if (
                    audit is not None
                    and timeframe == "1d"
                    and proven_listing_first_day(source_frame, int(source_stats["first"]), bucket)
                ):
                    candidates[bucket] = audit

            target_path = resolve_history_path(history_root, base, timeframe, frame)
            # The target scan serves two independent questions: which eligible
            # boundary buckets still need fallback, and whether ordinary event
            # buckets already have their expected native/derived candle.  The
            # latter are normally outside ``candidates`` and must therefore be
            # requested explicitly; otherwise every healthy ordinary event is
            # falsely reported as a missing ineligible bucket.
            event_buckets = {
                bucket
                for (event_timeframe, bucket) in events_by_bucket
                if event_timeframe == timeframe
            }
            wanted = set(candidates).union(event_buckets)
            try:
                present_candles = find_existing_candles(target_path, wanted)
                present = set(present_candles)
            except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
                failures.append({"base": base, "timeframe": timeframe, "error": f"target-scan-failed: {error}"})
                continue
            old_records = _existing_records(frame)
            for bucket in sorted(candidates):
                audit = candidates[bucket]
                events = events_by_bucket.get((timeframe, bucket), [])
                reason = (
                    "source-boundary"
                    if not audit.source_consistent
                    else "listing-first-day-partial"
                )
                if bucket in present:
                    old = old_records.get(bucket)
                    if isinstance(old, dict) and old.get("status") == "filled":
                        old_attempts = old.get("attempts")
                        if (
                            not events
                            and isinstance(old_attempts, list)
                            and len(old_attempts) > 1
                            and old.get("selectionPolicy") == OPTIONAL_SELECTION_POLICY
                            and old.get("policyMigration") is None
                        ):
                            metadata_migrations.append(
                                {
                                    "base": base,
                                    "timeframe": timeframe,
                                    "timeSeconds": bucket,
                                    "time": utc_iso(bucket),
                                    "requiredEventBucket": False,
                                    "record": copy.deepcopy(old),
                                    "candle": copy.deepcopy(present_candles[bucket]),
                                    "audit": audit,
                                    "sourceSegments": copy.deepcopy(
                                        frame.get("sourceSegments") or []
                                    ),
                                }
                            )
                        elif (
                            events
                            or not isinstance(old_attempts, list)
                            or len(old_attempts) <= 1
                            or (
                                old.get("selectionPolicy")
                                == LEGACY_OPTIONAL_ATTEMPT_POLICY
                                and isinstance(old.get("policyMigration"), dict)
                            )
                        ):
                            existing_verified.append(
                                {"base": base, "timeframe": timeframe, "time": utc_iso(bucket)}
                            )
                        else:
                            failures.append(
                                {
                                    "base": base,
                                    "timeframe": timeframe,
                                    "time": utc_iso(bucket),
                                    "error": "unsupported-preexisting-optional-filled-policy",
                                }
                            )
                    elif (
                        reason == "listing-first-day-partial"
                        and proven_existing_derived_partial(frame, timeframe, bucket, audit)
                    ):
                        existing_verified.append(
                            {
                                "base": base,
                                "timeframe": timeframe,
                                "time": utc_iso(bucket),
                                "status": "existing-derived-partial-leading",
                            }
                        )
                    else:
                        failures.append(
                            {
                                "base": base,
                                "timeframe": timeframe,
                                "time": utc_iso(bucket),
                                "error": "untracked-preexisting-eligible-candle",
                            }
                        )
                    continue
                old = old_records.get(bucket)
                if (
                    not events
                    and isinstance(old, dict)
                    and old.get("status") == "documented-unavailable"
                    and old.get("requiredEventBucket") is False
                ):
                    existing_verified.append(
                        {
                            "base": base,
                            "timeframe": timeframe,
                            "time": utc_iso(bucket),
                            "status": old.get("status"),
                        }
                    )
                    continue
                # A transport/payload/ambiguity failure is useful audit
                # history, not permanent proof of venue unavailability.  A
                # later invocation must retry it and replace the unresolved
                # record if strict native evidence has become available.
                missing_event_minutes = [
                    event for event in events if event.get("minutePresent") is not True or event.get("provenance") is None
                ]
                if missing_event_minutes:
                    failures.append(
                        {
                            "base": base,
                            "timeframe": timeframe,
                            "time": utc_iso(bucket),
                            "error": "required-event-minute-missing-or-unmapped",
                            "events": [
                                {"tradeId": item["tradeId"], "event": item["event"]}
                                for item in missing_event_minutes
                            ],
                        }
                    )
                    continue
                contracts = _candidate_contracts(audit, events)
                if not contracts:
                    failures.append(
                        {
                            "base": base,
                            "timeframe": timeframe,
                            "time": utc_iso(bucket),
                            "error": "no-actual-1m-provenance-contract",
                        }
                    )
                    continue
                plans.append(
                    {
                        "base": base,
                        "timeframe": timeframe,
                        "timeSeconds": bucket,
                        "time": utc_iso(bucket),
                        "targetPath": target_path,
                        "requiredEventBucket": bool(events),
                        "reason": reason,
                        "events": copy.deepcopy(events),
                        "contracts": contracts,
                        "audit": audit,
                    }
                )

            # An event missing outside the only two eligible classes is a hard
            # contract failure; the fallback must not silently broaden itself.
            for (event_timeframe, bucket), rows in events_by_bucket.items():
                if event_timeframe != timeframe or bucket in present or bucket in candidates:
                    continue
                failures.append(
                    {
                        "base": base,
                        "timeframe": timeframe,
                        "time": utc_iso(bucket),
                        "error": "missing-event-bucket-is-not-an-eligible-boundary",
                        "events": sorted({int(item["tradeId"]) for item in rows}),
                    }
                )
            frame_summaries.append(
                {
                    "base": base,
                    "timeframe": timeframe,
                    "derivedBoundaryBuckets": expected_boundaries,
                    "scannedBoundaryBuckets": len(boundary_audits),
                    "eligibleBuckets": len(candidates),
                    "alreadyVerified": sum(1 for item in existing_verified if item["base"] == base and item["timeframe"] == timeframe),
                    "metadataMigrations": sum(
                        1
                        for item in metadata_migrations
                        if item["base"] == base and item["timeframe"] == timeframe
                    ),
                    "planned": sum(1 for item in plans if item["base"] == base and item["timeframe"] == timeframe),
                }
            )

    return {
        "plans": plans,
        "metadataMigrations": metadata_migrations,
        "failures": failures,
        "existingVerified": existing_verified,
        "frameSummaries": frame_summaries,
    }


def _price_distance(price: float, low: float, high: float) -> float:
    if low <= price <= high:
        return 0.0
    boundary = low if price < low else high
    return abs(price - boundary) / price if price > 0 else math.inf


def _optional_business_unavailable(attempt: dict[str, Any]) -> bool:
    """Allow an explicitly retired venue to fall through for optional buckets.

    A source-boundary bucket with no event is allowed to try the next proven
    contract when the first venue returned the exact exchange business error
    used for a retired/absent instrument (OKX 51001).  This is deliberately
    narrower than a generic fetch failure: transport, malformed payload and
    unknown business errors remain fail-closed.  The failed attempt stays in
    the durable record, so the fallback decision is replayable rather than
    silently treating the venue as an empty response.
    """

    if attempt.get("failureCode") != "fetch-error":
        return False
    error = str(attempt.get("error") or "")
    return "51001" in error and "Instrument ID" in error


def event_set_sha256(events: Sequence[dict[str, Any]]) -> str:
    """Hash authoritative trade fields plus actual minute provenance."""

    normalized = sorted(
        (
            {
                "tradeId": int(event["tradeId"]),
                "event": str(event["event"]),
                "eventTime": str(event["eventTime"]),
                "expectedEventMinute": str(event["expectedEventMinute"]),
                "price": float(event["price"]),
                "provenance": copy.deepcopy(event.get("provenance")),
            }
            for event in events
        ),
        key=lambda item: (
            item["tradeId"],
            item["event"],
            item["eventTime"],
            item["expectedEventMinute"],
            item["price"],
            json.dumps(item["provenance"], sort_keys=True, separators=(",", ":")),
        ),
    )
    return sha256_bytes(
        json.dumps(
            normalized,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    )


def policy_migration_audit(
    *, attempts: Sequence[dict[str, Any]]
) -> dict[str, Any]:
    core = {
        "version": OPTIONAL_POLICY_MIGRATION_VERSION,
        "fromPolicy": OPTIONAL_SELECTION_POLICY,
        "toPolicy": LEGACY_OPTIONAL_ATTEMPT_POLICY,
        "attemptCount": len(attempts),
        "attemptsSha256": sha256_bytes(json_bytes(attempts)),
    }
    return {**core, "migrationSha256": sha256_bytes(json_bytes(core))}


def canonical_native_url(contract: Contract, timeframe: str, bucket: int) -> str:
    endpoint_source = "okx" if contract.source == "okx_spot" else contract.source
    if timeframe not in TARGET_TIMEFRAMES or endpoint_source not in market.INTERVALS[timeframe]:
        raise ValueError("unsupported fallback source/timeframe contract")
    return builder.history_query_url(
        endpoint_source,
        contract.market_symbol,
        timeframe,
        bucket * 1000,
        bucket * 1000,
    )


def _cache_path_identity(path: Path) -> str:
    resolved = path.resolve()
    try:
        return resolved.relative_to(ROOT.resolve()).as_posix()
    except ValueError:
        return resolved.as_posix()


def replay_raw_cache(
    contract: Contract,
    timeframe: str,
    bucket: int,
    recorded: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], list[dict[str, int | float]]]:
    """Strictly replay the exact persisted JSON cache bytes for one request."""

    expected_factor = builder.price_factor_for_symbol(contract.market_symbol)
    if not math.isclose(contract.price_factor, expected_factor, rel_tol=0, abs_tol=1e-15):
        raise ValueError("fallback contract price factor does not match market symbol")
    url = canonical_native_url(contract, timeframe, bucket)
    key = hashlib.sha256(url.encode("utf-8")).hexdigest()
    path = market.cache_key(url)
    if path.name != f"{key}.json":
        raise ValueError("market cache key path does not match canonical URL")
    raw = path.read_bytes()
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"fallback raw cache is not strict UTF-8 JSON: {error}") from error
    market.validate_candle_payload_for_url(url, payload)
    endpoint_source = "okx" if contract.source == "okx_spot" else contract.source
    parsed = market.parse_candles(endpoint_source, payload)
    if len(parsed) > 1:
        raise ValueError(f"fallback raw cache must expose zero or one row, got {len(parsed)}")
    candles: list[dict[str, int | float]] = []
    for row in parsed:
        if int(row["timestamp"]) != bucket * 1000:
            raise ValueError("fallback raw cache row timestamp differs from exact requested bucket")
        candle = builder.make_candle(endpoint_source, row, contract.price_factor)
        if candle is None:
            raise ValueError("fallback raw cache row failed canonical candle normalization")
        candles.append(derive.validate_candle(candle, "fallback raw-cache candle"))
    evidence = {
        "canonicalUrl": url,
        "cacheKey": key,
        "cachePath": _cache_path_identity(path),
        "rawByteLength": len(raw),
        "rawSha256": sha256_bytes(raw),
    }
    if recorded is not None and recorded != evidence:
        raise ValueError("recorded raw-cache evidence differs from canonical cache bytes")
    return evidence, candles


def _strict_native_response(
    contract: Contract,
    timeframe: str,
    bucket: int,
    audit: BucketAudit,
    response: tuple[str, list[dict[str, Any]], str | None],
) -> tuple[dict[str, Any], dict[str, int | float] | None, str | None]:
    url, rows, error = response
    try:
        canonical_url = canonical_native_url(contract, timeframe, bucket)
    except ValueError as error_value:
        return {**contract.as_dict(), "status": "failed", "error": str(error_value)}, None, "unsupported-contract"
    attempt: dict[str, Any] = {
        **contract.as_dict(),
        "evidenceUrl": canonical_url,
        "status": "failed" if error else "pending",
    }
    if url != canonical_url:
        attempt.update(status="failed", error="fetch response URL differs from canonical native request")
        return attempt, None, "non-canonical-evidence-url"
    if error:
        attempt["error"] = str(error)
        return attempt, None, "fetch-error"
    try:
        raw_evidence, cached_rows = replay_raw_cache(contract, timeframe, bucket)
    except (OSError, UnicodeError, ValueError, market.MarketPayloadError) as error_value:
        attempt.update(status="failed", error=str(error_value))
        return attempt, None, "raw-cache-evidence-invalid"
    attempt["rawCacheEvidence"] = raw_evidence
    if not isinstance(rows, list):
        attempt.update(status="failed", error="fetcher returned a non-list normalized payload")
        return attempt, None, "payload-shape"
    try:
        normalized_rows = [derive.validate_candle(row, "fetcher normalized row") for row in rows]
    except ValueError as error_value:
        attempt.update(status="failed", error=str(error_value))
        return attempt, None, "invalid-ohlcv"
    if normalized_rows != cached_rows:
        attempt.update(status="failed", error="fetcher normalized rows differ from strict raw-cache replay")
        return attempt, None, "normalized-cache-mismatch"
    if not cached_rows:
        attempt["status"] = "empty"
        return attempt, None, None
    candle = cached_rows[0]
    if int(candle["time"]) != bucket or bucket % INTERVAL_SECONDS[timeframe]:
        attempt.update(
            status="failed",
            error=f"native candle timestamp {candle['time']} does not equal requested bucket {bucket}",
        )
        return attempt, None, "wrong-timestamp"
    expected_factor = builder.price_factor_for_symbol(contract.market_symbol)
    if not math.isclose(contract.price_factor, expected_factor, rel_tol=0, abs_tol=1e-15):
        attempt.update(status="failed", error="contract price factor does not match market symbol")
        return attempt, None, "invalid-price-factor"
    observed = audit.observed_by_contract.get(contract)
    if observed is None:
        attempt.update(status="failed", error="native contract has no observed 1m rows in the target bucket")
        return attempt, None, "contract-has-no-observed-minutes"
    if float(candle["low"]) > observed.low or float(candle["high"]) < observed.high:
        attempt.update(status="failed", error="native candle does not cover all observed same-source 1m prices")
        return attempt, None, "same-source-price-coverage"
    if observed.first_time == bucket and not math.isclose(float(candle["open"]), observed.open, rel_tol=1e-12, abs_tol=1e-15):
        attempt.update(status="failed", error="native candle open differs from same-source bucket-open minute")
        return attempt, None, "same-source-open-mismatch"
    if observed.last_time == bucket + INTERVAL_SECONDS[timeframe] - 60 and not math.isclose(float(candle["close"]), observed.close, rel_tol=1e-12, abs_tol=1e-15):
        attempt.update(status="failed", error="native candle close differs from same-source bucket-close minute")
        return attempt, None, "same-source-close-mismatch"
    if float(candle["volume"]) + 1e-12 < observed.volume:
        attempt.update(status="failed", error="native candle volume is below observed same-source minute volume")
        return attempt, None, "same-source-volume-coverage"
    observed_mid = (observed.low + observed.high) / 2
    native_mid = (float(candle["low"]) + float(candle["high"])) / 2
    if observed_mid <= 0 or native_mid <= 0:
        attempt.update(status="failed", error="non-positive price comparison")
        return attempt, None, "invalid-price-unit"
    ratio = max(observed_mid, native_mid) / min(observed_mid, native_mid)
    attempt["unitRatioToObserved1m"] = ratio
    if ratio >= UNIT_RATIO_LIMIT:
        attempt.update(status="failed", error="native candle price unit is incompatible with indexed 1m evidence")
        return attempt, None, "price-unit-mismatch"
    digest = candle_sha256(candle)
    attempt.update(status="valid", candleSha256=digest)
    return attempt, candle, None


def fetch_plan(
    plan: dict[str, Any],
    fetcher: Callable[..., tuple[str, list[dict[str, Any]], str | None]] = builder.fetch_chunk,
) -> dict[str, Any]:
    """Fetch and safely choose one native candle for a discovered bucket."""

    timeframe = str(plan["timeframe"])
    bucket = int(plan["timeSeconds"])
    events = list(plan["events"])
    contracts: list[Contract] = list(plan["contracts"])
    audit: BucketAudit = plan["audit"]
    attempts: list[dict[str, Any]] = []
    valid: list[tuple[Contract, dict[str, int | float], dict[str, Any]]] = []
    fatal: str | None = None
    selected: tuple[Contract, dict[str, int | float], dict[str, Any]] | None = None

    # A required bucket with events owned by different 1m sources must query
    # every event provenance. Optional buckets use the source owning the UTC
    # bucket open (or first real minute) and only fall through after a proven
    # successful empty response.
    for contract in contracts:
        try:
            # ``okx_spot`` is the provenance/source identity used by the
            # history contract, while the shared market builder exposes one
            # OKX candle endpoint/interval table.  Normalize only at this
            # endpoint boundary; all receipts, URLs, and selected contracts
            # continue to retain the original ``okx_spot`` owner.
            endpoint_source = "okx" if contract.source == "okx_spot" else contract.source
            response = fetcher(
                endpoint_source,
                contract.market_symbol,
                timeframe,
                bucket * 1000,
                bucket * 1000,
                contract.price_factor,
            )
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            response = (
                builder.history_query_url(
                    contract.source,
                    contract.market_symbol,
                    timeframe,
                    bucket * 1000,
                    bucket * 1000,
                ),
                [],
                str(error),
            )
        attempt, candle, response_error = _strict_native_response(
            contract, timeframe, bucket, audit, response
        )
        if response_error is not None:
            attempt["failureCode"] = response_error
        attempts.append(attempt)
        if response_error is not None:
            if not events and _optional_business_unavailable(attempt):
                # The venue is explicitly unavailable for this instrument;
                # retain the failed receipt and continue to the next actual
                # 1m provenance contract.  Do not apply this rule to required
                # event buckets, where mixed venue provenance is ambiguous.
                continue
            fatal = fatal or response_error
            if not events:
                # Optional provenance order is authoritative. A failure cannot
                # fall through to a lower-priority venue unless it is the
                # exact, reviewed instrument-unavailable business error above;
                # only a strict empty response or that narrow disposition
                # permits trying the next candidate.
                break
            continue
        if candle is not None:
            valid.append((contract, candle, attempt))
            if not events:
                selected = (contract, candle, attempt)
                break

    # Required event buckets query every actual event provenance, so a mixed
    # native/empty set is incomplete and fails all-or-none. Optional buckets
    # instead follow the ordered prefix policy implemented above.
    if events and valid and any(attempt.get("status") == "empty" for attempt in attempts):
        fatal = fatal or "mixed-empty-and-native-candidate-set"

    if fatal is None and valid and events:
        # Workbook entry/exit prices are aggregate fill averages. They are
        # useful diagnostics, but are not point-in-time market observations
        # and therefore cannot qualify or rank a native venue candle.
        prices = [float(item["price"]) for item in events]
        for _contract, candle, attempt in valid:
            distances = [
                _price_distance(price, float(candle["low"]), float(candle["high"]))
                for price in prices
            ]
            attempt["coversAllEventPrices"] = all(
                distance == 0 for distance in distances
            )
            attempt["nearAllEventPrices"] = all(
                distance <= EVENT_NEAR_RELATIVE for distance in distances
            )
            attempt["maxEventPriceDistance"] = max(distances, default=0.0)

        # One actual event-minute provenance has one authoritative native
        # venue. With multiple provenances there is no safe venue choice
        # unless every strict native response normalizes to the same candle.
        if len(valid) == 1:
            selected = valid[0]
        else:
            hashes = {str(item[2]["candleSha256"]) for item in valid}
            if len(hashes) == 1:
                selected = min(valid, key=lambda value: contract_sort_key(value[0]))
            else:
                fatal = "ambiguous-event-provenance-native-candles"

    event_records = []
    for event in events:
        event_records.append(
            {
                "tradeId": int(event["tradeId"]),
                "event": str(event["event"]),
                "eventTime": str(event["eventTime"]),
                "expectedEventMinute": str(event["expectedEventMinute"]),
                "price": float(event["price"]),
                "provenance": copy.deepcopy(event.get("provenance")),
            }
        )
    base_record = {
        **contracts[0].as_dict(),
        "time": utc_iso(bucket),
        "timeframe": timeframe,
        "reason": plan["reason"],
        "requiredEventBucket": bool(events),
        "eventIds": sorted({int(event["tradeId"]) for event in events}),
        "events": event_records,
        "eventSetSha256": event_set_sha256(event_records),
        "candidateContracts": [contract.as_dict() for contract in contracts],
        "selectionPolicy": (
            EVENT_SELECTION_POLICY if events else OPTIONAL_SELECTION_POLICY
        ),
        "derivationEvidence": audit.as_evidence(),
        "attempts": attempts,
        "evidenceUrls": [
            str(attempt["evidenceUrl"])
            for attempt in attempts
            if isinstance(attempt.get("evidenceUrl"), str)
        ],
        "rawCacheEvidenceSet": [
            copy.deepcopy(attempt["rawCacheEvidence"])
            for attempt in attempts
            if isinstance(attempt.get("rawCacheEvidence"), dict)
        ],
    }
    if fatal is not None:
        if not events:
            return {
                "status": "documented-unresolved",
                "base": plan["base"],
                "timeframe": timeframe,
                "time": utc_iso(bucket),
                "requiredEventBucket": False,
                "record": {
                    **base_record,
                    "status": "documented-unresolved",
                    "unresolvedReason": fatal,
                },
            }
        return {
            "status": "failed",
            "base": plan["base"],
            "timeframe": timeframe,
            "time": utc_iso(bucket),
            "requiredEventBucket": bool(events),
            "error": fatal,
            "record": base_record,
        }
    if selected is None:
        if events:
            return {
                "status": "failed",
                "base": plan["base"],
                "timeframe": timeframe,
                "time": utc_iso(bucket),
                "requiredEventBucket": True,
                "error": "required-event-bucket-has-no-native-candle",
                "record": base_record,
            }
        if not attempts or any(item.get("status") != "empty" for item in attempts):
            return {
                "status": "failed",
                "base": plan["base"],
                "timeframe": timeframe,
                "time": utc_iso(bucket),
                "requiredEventBucket": False,
                "error": "optional-bucket-not-proven-empty",
                "record": base_record,
            }
        return {
            "status": "documented-unavailable",
            "base": plan["base"],
            "timeframe": timeframe,
            "time": utc_iso(bucket),
            "requiredEventBucket": False,
            "record": {**base_record, "status": "documented-unavailable"},
        }

    contract, candle, accepted_attempt = selected
    accepted_attempt["status"] = "accepted"
    record = {
        **base_record,
        "status": "filled",
        **contract.as_dict(),
        "evidenceUrl": accepted_attempt["evidenceUrl"],
        "rawCacheEvidence": copy.deepcopy(accepted_attempt["rawCacheEvidence"]),
        "candleSha256": accepted_attempt["candleSha256"],
    }
    return {
        "status": "filled",
        "base": plan["base"],
        "timeframe": timeframe,
        "time": utc_iso(bucket),
        "requiredEventBucket": bool(events),
        "record": record,
        "candle": candle,
    }


def migrate_optional_filled_metadata(plan: dict[str, Any]) -> dict[str, Any]:
    """Label and fully retain strict legacy post-selection provenance probes."""

    base = str(plan["base"])
    timeframe = str(plan["timeframe"])
    bucket = int(plan["timeSeconds"])
    record = copy.deepcopy(plan["record"])
    candle = derive.validate_candle(plan["candle"], "optional metadata migration candle")
    audit: BucketAudit = plan["audit"]
    attempts = record.get("attempts")

    def failed(error: str) -> dict[str, Any]:
        return {
            "status": "failed",
            "base": base,
            "timeframe": timeframe,
            "time": utc_iso(bucket),
            "requiredEventBucket": False,
            "error": f"optional-metadata-migration: {error}",
        }

    if (
        record.get("status") != "filled"
        or record.get("requiredEventBucket") is not False
        or record.get("events") not in (None, [])
        or record.get("policyMigration") is not None
        or not isinstance(attempts, list)
        or len(attempts) <= 1
    ):
        return failed("record is not one unmigrated legacy optional fill")
    expected_contracts = _candidate_contracts(audit, [])
    if record.get("candidateContracts") != [item.as_dict() for item in expected_contracts]:
        return failed("candidate contracts differ from actual ordered 1m provenance")
    if len(attempts) != len(expected_contracts):
        return failed("legacy attempts do not exactly cover the provenance candidates")
    if any(
        Contract.from_provenance(attempt) != expected_contracts[index]
        for index, attempt in enumerate(attempts)
        if isinstance(attempt, dict)
    ) or any(not isinstance(attempt, dict) for attempt in attempts):
        return failed("legacy attempts differ from candidate order")

    accepted_positions = [
        index for index, attempt in enumerate(attempts) if attempt.get("status") == "accepted"
    ]
    if accepted_positions != [0]:
        return failed("legacy attempts lack one unique accepted first candidate")
    first = attempts[0]
    first_contract = expected_contracts[0]
    if Contract.from_provenance(record) != first_contract:
        return failed("selected record contract differs from the first provenance")
    if record.get("selectionPolicy") != OPTIONAL_SELECTION_POLICY:
        return failed("record selection policy is not the optional ordered policy")

    expected_urls = [attempt.get("evidenceUrl") for attempt in attempts]
    expected_raw = [attempt.get("rawCacheEvidence") for attempt in attempts]
    if record.get("evidenceUrls") != expected_urls or record.get("rawCacheEvidenceSet") != expected_raw:
        return failed("legacy aggregate evidence sets differ from their attempts")
    strict_candles: list[dict[str, int | float]] = []
    for index, (contract, recorded_attempt) in enumerate(zip(expected_contracts, attempts)):
        try:
            canonical_url = canonical_native_url(contract, timeframe, bucket)
            raw_evidence, native_rows = replay_raw_cache(
                contract,
                timeframe,
                bucket,
                recorded_attempt.get("rawCacheEvidence"),
            )
        except (OSError, UnicodeError, ValueError, market.MarketPayloadError) as error:
            return failed(f"candidate {index} raw-cache replay failed: {error}")
        strict_attempt, strict_candle, strict_error = _strict_native_response(
            contract,
            timeframe,
            bucket,
            audit,
            (canonical_url, native_rows, None),
        )
        if strict_error is not None or strict_candle is None:
            return failed(f"candidate {index} is not strict-valid: {strict_error}")
        strict_attempt["status"] = "accepted" if index == 0 else "valid"
        if recorded_attempt != strict_attempt or recorded_attempt.get("rawCacheEvidence") != raw_evidence:
            return failed(f"candidate {index} differs from strict canonical replay")
        strict_candles.append(strict_candle)
    strict_candle = strict_candles[0]
    expected_hash = candle_sha256(strict_candle)
    if (
        candle_sha256(candle) != expected_hash
        or record.get("candleSha256") != expected_hash
        or record.get("evidenceUrl") != first.get("evidenceUrl")
        or record.get("rawCacheEvidence") != first.get("rawCacheEvidence")
    ):
        return failed("published candle or record evidence differs from first accepted attempt")

    interval = INTERVAL_SECONDS[timeframe]
    exact_segments = [
        segment
        for segment in plan.get("sourceSegments", [])
        if isinstance(segment, dict)
        and segment.get("origin") == FALLBACK_ORIGIN
        and parse_iso_seconds(segment.get("start")) == bucket
        and parse_iso_seconds(segment.get("end")) == bucket + interval
    ]
    if len(exact_segments) != 1 or Contract.from_provenance(exact_segments[0]) != first_contract:
        return failed("published fallback segment does not exactly bind the first contract")

    migrated = copy.deepcopy(record)
    migrated["selectionPolicy"] = LEGACY_OPTIONAL_ATTEMPT_POLICY
    migrated["policyMigration"] = policy_migration_audit(
        attempts=attempts,
    )
    return {
        "status": "metadata-migrated",
        "base": base,
        "timeframe": timeframe,
        "time": utc_iso(bucket),
        "requiredEventBucket": False,
        "record": migrated,
    }


def _segment_bounds(segment: dict[str, Any]) -> tuple[int, int | None]:
    start = parse_iso_seconds(segment.get("start"))
    end = parse_iso_seconds(segment.get("end")) if segment.get("end") is not None else None
    if start is None or (end is not None and end <= start):
        raise ValueError("invalid source segment bounds")
    return start, end


def add_fallback_segments(
    segments: Sequence[dict[str, Any]],
    records: Sequence[dict[str, Any]],
    timeframe: str,
) -> list[dict[str, Any]]:
    """Insert exact non-overlapping one-bucket provenance segments."""

    interval = INTERVAL_SECONDS[timeframe]
    result = [copy.deepcopy(item) for item in segments]
    for record in sorted(records, key=lambda item: parse_iso_seconds(item.get("time")) or -1):
        if record.get("status") != "filled":
            continue
        start = parse_iso_seconds(record.get("time"))
        if start is None:
            raise ValueError("fallback record has no valid time")
        end = start + interval
        replacement: list[dict[str, Any]] = []
        for segment in result:
            old_start, old_end = _segment_bounds(segment)
            effective_end = old_end if old_end is not None else 2**63 - 1
            if effective_end <= start or old_start >= end:
                replacement.append(segment)
                continue
            if old_start < start:
                left = copy.deepcopy(segment)
                left["end"] = utc_iso(start)
                replacement.append(left)
            if effective_end > end:
                right = copy.deepcopy(segment)
                right["start"] = utc_iso(end)
                replacement.append(right)
        inserted = {
                "origin": FALLBACK_ORIGIN,
                "sourceTimeframe": timeframe,
                "source": record["source"],
                "marketSymbol": record["marketSymbol"],
                "priceFactor": float(record["priceFactor"]),
                "start": utc_iso(start),
                "end": utc_iso(end),
        }
        if record.get("reason") == "listing-first-day-partial":
            first_minute = record.get("derivationEvidence", {}).get("firstMinute")
            if parse_iso_seconds(first_minute) is None:
                raise ValueError("listing fallback has no proven actual first minute")
            inserted.update(
                bucketCoverage="partial-leading",
                actualFirstMinute=first_minute,
            )
        replacement.append(inserted)
        result = sorted(replacement, key=lambda item: _segment_bounds(item)[0])
    for previous, following in zip(result, result[1:]):
        _, previous_end = _segment_bounds(previous)
        following_start, _ = _segment_bounds(following)
        if previous_end is None or following_start < previous_end:
            raise ValueError("fallback segment insertion produced overlapping source segments")
    return result


@dataclass(frozen=True)
class StageStats:
    path: Path
    count: int
    first: int
    last: int
    byte_length: int
    sha256: str
    added: int


def stage_merged_history(
    path: Path,
    additions: dict[int, dict[str, Any]],
) -> StageStats:
    """Stream an existing history file plus sorted candidates to a stage file."""

    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.fallback.",
        suffix=".stage",
    )
    stage = Path(temporary_name)
    digest = hashlib.sha256()
    byte_length = 0
    count = 0
    added = 0
    first: int | None = None
    last: int | None = None
    previous_existing: int | None = None
    candidate_iter = iter(sorted(additions.items()))
    candidate = next(candidate_iter, None)

    def emit(handle: Any, payload: bytes) -> None:
        nonlocal byte_length
        handle.write(payload)
        digest.update(payload)
        byte_length += len(payload)

    try:
        with os.fdopen(descriptor, "wb") as handle:
            emit(handle, b"[")

            def write_row(timestamp: int, row: dict[str, Any], is_added: bool) -> None:
                nonlocal count, added, first, last
                if last is not None and timestamp <= last:
                    raise ValueError("staged fallback history is not strictly increasing")
                payload = json_bytes(row)
                emit(handle, (b"," if count else b"") + payload)
                count += 1
                added += int(is_added)
                first = timestamp if first is None else first
                last = timestamp

            for row_index, raw in enumerate(stream_merge.iter_json_array(path)):
                row = derive.validate_candle(raw, f"{path} row {row_index}")
                timestamp = int(row["time"])
                if previous_existing is not None and timestamp <= previous_existing:
                    raise ValueError("existing target history is not strictly increasing")
                previous_existing = timestamp
                while candidate is not None and candidate[0] < timestamp:
                    write_row(candidate[0], derive.validate_candle(candidate[1], "fallback addition"), True)
                    candidate = next(candidate_iter, None)
                write_row(timestamp, row, False)
                if candidate is not None and candidate[0] == timestamp:
                    candidate = next(candidate_iter, None)  # Existing wins.
            while candidate is not None:
                write_row(candidate[0], derive.validate_candle(candidate[1], "fallback addition"), True)
                candidate = next(candidate_iter, None)
            emit(handle, b"]")
            handle.flush()
            os.fsync(handle.fileno())
        if first is None or last is None:
            raise ValueError("staged fallback history is empty")
        return StageStats(stage, count, first, last, byte_length, digest.hexdigest(), added)
    except BaseException:
        stage.unlink(missing_ok=True)
        raise


def _metadata(records: Sequence[dict[str, Any]]) -> dict[str, Any]:
    ordered = sorted(records, key=lambda item: parse_iso_seconds(item.get("time")) or -1)
    return {
        "version": FALLBACK_VERSION,
        "policy": FALLBACK_POLICY,
        "bucketCount": len(ordered),
        "filledBuckets": sum(item.get("status") == "filled" for item in ordered),
        "requiredEventBuckets": sum(bool(item.get("requiredEventBucket")) for item in ordered),
        "documentedUnavailableBuckets": sum(item.get("status") == "documented-unavailable" for item in ordered),
        "documentedUnresolvedBuckets": sum(item.get("status") == "documented-unresolved" for item in ordered),
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "buckets": ordered,
    }


def _coverage_for(path: Path, frame: dict[str, Any], timeframe: str, metadata: dict[str, Any]) -> dict[str, Any]:
    interval_ms = INTERVAL_SECONDS[timeframe] * 1000
    requested_start = gap_repair.parse_iso_ms(frame.get("requestedStart"))
    requested_end = gap_repair.parse_iso_ms(frame.get("requestedEnd"))
    _, _, audit = gap_repair.stream_continuity_scan(path, interval_ms, requested_start, requested_end)
    return {
        **audit,
        "status": "complete",
        "continuity": (
            "continuous"
            if audit["remainingGaps"] == 0 and audit["leading"] is None and audit["trailing"] is None
            else "documented-source-gaps"
        ),
        "sourceBoundaryFallbackVersion": FALLBACK_VERSION,
        "verifiedFallbackBuckets": int(metadata["filledBuckets"]),
        "documentedUnavailableBoundaryBuckets": int(metadata["documentedUnavailableBuckets"]),
        "documentedUnresolvedBoundaryBuckets": int(metadata["documentedUnresolvedBuckets"]),
    }


def _valid_sha256(value: Any) -> bool:
    digest = str(value or "")
    return len(digest) == 64 and all(character in "0123456789abcdef" for character in digest)


def _validated_transaction_targets(
    journal_path: Path,
    raw_targets: Any,
) -> list[dict[str, Any]]:
    """Validate the recovery manifest before touching any referenced path."""

    if not isinstance(raw_targets, list) or not raw_targets:
        raise ValueError(f"invalid fallback transaction targets: {journal_path}")
    root = journal_path.parent.resolve()
    result: list[dict[str, Any]] = []
    seen_targets: set[Path] = set()
    seen_auxiliary: set[Path] = set()
    for position, raw in enumerate(raw_targets):
        if not isinstance(raw, dict):
            raise ValueError(f"invalid fallback transaction target {position}: {journal_path}")
        try:
            target = Path(str(raw["target"])).resolve()
            stage = Path(str(raw["stage"])).resolve()
            backup = Path(str(raw["backup"])).resolve()
            original_length = int(raw["originalByteLength"])
            stage_length = int(raw["stageByteLength"])
        except (KeyError, TypeError, ValueError, OverflowError) as error:
            raise ValueError(
                f"invalid fallback transaction target fields at {position}: {journal_path}"
            ) from error
        if target == root or root not in target.parents:
            raise ValueError(f"fallback transaction target escapes history root: {target}")
        if stage.parent != target.parent or backup.parent != target.parent:
            raise ValueError(f"fallback transaction auxiliary path escapes target directory: {target}")
        if not (
            stage.name.startswith(f".{target.name}.fallback.")
            and stage.name.endswith(".stage")
            and backup.name.startswith(f".{target.name}.")
            and backup.name.endswith(".fallback.bak")
        ):
            raise ValueError(f"fallback transaction auxiliary path has invalid identity: {target}")
        if target in seen_targets or stage in seen_auxiliary or backup in seen_auxiliary:
            raise ValueError(f"fallback transaction contains duplicate paths: {target}")
        if target in {stage, backup} or stage == backup:
            raise ValueError(f"fallback transaction aliases target/stage/backup: {target}")
        if original_length < 0 or stage_length < 0:
            raise ValueError(f"fallback transaction contains a negative byte length: {target}")
        if not _valid_sha256(raw.get("originalSha256")) or not _valid_sha256(raw.get("stageSha256")):
            raise ValueError(f"fallback transaction contains an invalid digest: {target}")
        seen_targets.add(target)
        seen_auxiliary.update((stage, backup))
        result.append(
            {
                **raw,
                "target": target,
                "stage": stage,
                "backup": backup,
                "originalByteLength": original_length,
                "stageByteLength": stage_length,
                "originalSha256": str(raw["originalSha256"]),
                "stageSha256": str(raw["stageSha256"]),
            }
        )
    return result


def _file_matches(path: Path, byte_length: int, digest: str) -> bool:
    return path.is_file() and sha256_file(path) == (byte_length, digest)


def recover_transaction(journal_path: Path) -> bool:
    """Reentrantly roll back pre-commit state or roll committed state forward."""

    if not journal_path.is_file():
        return False
    journal = read_json(journal_path)
    status = journal.get("status") if isinstance(journal, dict) else None
    if (
        not isinstance(journal, dict)
        or journal.get("version") != 1
        or not isinstance(journal.get("transactionId"), str)
        or not journal.get("transactionId")
        or status not in {"prepared", "committing", "committed"}
    ):
        raise ValueError(f"invalid fallback transaction journal: {journal_path}")
    targets = _validated_transaction_targets(journal_path, journal.get("targets"))
    if status == "committed":
        for item in targets:
            target = item["target"]
            stage = item["stage"]
            target_matches = _file_matches(
                target, item["stageByteLength"], item["stageSha256"]
            )
            if not target_matches and _file_matches(
                stage, item["stageByteLength"], item["stageSha256"]
            ):
                derive.replace_atomic_with_retry(stage, target)
                target_matches = _file_matches(
                    target, item["stageByteLength"], item["stageSha256"]
                )
            if not target_matches:
                raise RuntimeError(f"committed fallback target cannot be rolled forward: {target}")
        for item in targets:
            stage = item["stage"]
            backup = item["backup"]
            if stage.exists() and not _file_matches(
                stage, item["stageByteLength"], item["stageSha256"]
            ):
                raise RuntimeError(f"committed fallback stage has unexpected bytes: {stage}")
            if backup.exists() and not _file_matches(
                backup, item["originalByteLength"], item["originalSha256"]
            ):
                raise RuntimeError(f"committed fallback backup has unexpected bytes: {backup}")
            stage.unlink(missing_ok=True)
            backup.unlink(missing_ok=True)
    else:
        for item in reversed(targets):
            target = item["target"]
            backup = item["backup"]
            stage = item["stage"]
            if backup.exists():
                if not _file_matches(
                    backup, item["originalByteLength"], item["originalSha256"]
                ):
                    raise RuntimeError(f"fallback rollback backup has unexpected bytes: {backup}")
                derive.replace_atomic_with_retry(backup, target)
            elif not _file_matches(
                target, item["originalByteLength"], item["originalSha256"]
            ):
                raise RuntimeError(f"fallback rollback has neither original target nor backup: {target}")
            if not _file_matches(
                target, item["originalByteLength"], item["originalSha256"]
            ):
                raise RuntimeError(f"fallback rollback did not restore original target: {target}")
        for item in targets:
            stage = item["stage"]
            if stage.exists() and not _file_matches(
                stage, item["stageByteLength"], item["stageSha256"]
            ):
                raise RuntimeError(f"fallback rollback stage has unexpected bytes: {stage}")
            stage.unlink(missing_ok=True)
            item["backup"].unlink(missing_ok=True)
    journal_path.unlink(missing_ok=True)
    return True


def commit_transaction(
    replacements: Sequence[tuple[Path, Path]],
    journal_path: Path,
    *,
    fault_after_targets: int | None = None,
) -> None:
    """Commit staged files as one recoverable transaction with rollback."""

    if journal_path.exists():
        recover_transaction(journal_path)
    transaction_id = uuid.uuid4().hex
    targets: list[dict[str, Any]] = []
    for target, stage in replacements:
        original_length, original_sha = sha256_file(target)
        stage_length, stage_sha = sha256_file(stage)
        targets.append(
            {
                "target": str(target.resolve()),
                "stage": str(stage.resolve()),
                "backup": str(target.with_name(f".{target.name}.{transaction_id}.fallback.bak").resolve()),
                "originalByteLength": original_length,
                "originalSha256": original_sha,
                "stageByteLength": stage_length,
                "stageSha256": stage_sha,
            }
        )
    atomic_write(
        journal_path,
        {"version": 1, "transactionId": transaction_id, "status": "prepared", "targets": targets},
    )
    try:
        committing = {"version": 1, "transactionId": transaction_id, "status": "committing", "targets": targets}
        atomic_write(journal_path, committing)
        for position, item in enumerate(targets, start=1):
            target = Path(item["target"])
            stage = Path(item["stage"])
            backup = Path(item["backup"])
            if not target.is_file() or not stage.is_file():
                raise FileNotFoundError(f"transaction target or stage missing: {target}")
            derive.replace_atomic_with_retry(target, backup)
            derive.replace_atomic_with_retry(stage, target)
            if fault_after_targets is not None and position >= fault_after_targets:
                raise RuntimeError("injected fallback transaction interruption")
    except BaseException:
        for item in reversed(targets):
            target = Path(item["target"])
            backup = Path(item["backup"])
            stage = Path(item["stage"])
            if backup.exists():
                derive.replace_atomic_with_retry(backup, target)
            stage.unlink(missing_ok=True)
        journal_path.unlink(missing_ok=True)
        raise
    atomic_write(
        journal_path,
        {"version": 1, "transactionId": transaction_id, "status": "committed", "targets": targets},
    )
    for item in targets:
        Path(item["backup"]).unlink(missing_ok=True)
        Path(item["stage"]).unlink(missing_ok=True)
    journal_path.unlink(missing_ok=True)


def _publish_locked(
    index_path: Path,
    history_root: Path,
    index: dict[str, Any],
    fetch_results: Sequence[dict[str, Any]],
    *,
    fault_after_targets: int | None = None,
) -> dict[str, Any]:
    """Stage every changed frame and atomically publish files plus index."""

    updated = copy.deepcopy(index)
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for result in fetch_results:
        grouped[(str(result["base"]), str(result["timeframe"]))].append(result)
    replacements: list[tuple[Path, Path]] = []
    stages: list[Path] = []
    frame_reports: list[dict[str, Any]] = []
    try:
        for (base, timeframe), results in sorted(grouped.items()):
            frame = updated["symbols"][base]["timeframes"][timeframe]
            path = resolve_history_path(history_root, base, timeframe, frame)
            old_records = _existing_records(frame)
            records = dict(old_records)
            additions: dict[int, dict[str, Any]] = {}
            for result in results:
                record = copy.deepcopy(result["record"])
                timestamp = parse_iso_seconds(record.get("time"))
                if timestamp is None:
                    raise ValueError("fetch result has no valid bucket timestamp")
                records[timestamp] = record
                if result["status"] == "filled":
                    additions[timestamp] = copy.deepcopy(result["candle"])
            metadata = _metadata(list(records.values()))
            frame["sourceBoundaryFallback"] = metadata
            frame["sourceSelection"] = "derived-1m-with-verified-native-boundary-fallback"
            frame["sourceSegments"] = add_fallback_segments(
                frame.get("sourceSegments") or [],
                [result["record"] for result in results if result["status"] == "filled"],
                timeframe,
            )
            if additions:
                stats = stage_merged_history(path, additions)
                stages.append(stats.path)
                replacements.append((path, stats.path))
                audit_path = stats.path
                frame.update(
                    count=stats.count,
                    start=utc_iso(stats.first),
                    end=utc_iso(stats.last),
                    outputByteLength=stats.byte_length,
                    outputSha256=stats.sha256,
                )
                added = stats.added
            else:
                audit_path = path
                length, digest = sha256_file(path)
                stats_existing = stream_merge.scan_history_file(path)
                if stats_existing.first_time is None or stats_existing.last_time is None:
                    raise ValueError(f"empty target history: {path}")
                frame.update(
                    count=stats_existing.count,
                    start=utc_iso(stats_existing.first_time),
                    end=utc_iso(stats_existing.last_time),
                    outputByteLength=length,
                    outputSha256=digest,
                )
                added = 0
            frame["coverageAudit"] = _coverage_for(audit_path, frame, timeframe, metadata)
            tail = frame["sourceSegments"][-1]
            # Interior fallback buckets cannot redefine endpoint ownership.
            frame["source"] = tail["source"]
            frame["marketSymbol"] = tail["marketSymbol"]
            frame["priceFactor"] = float(tail["priceFactor"])
            frame_reports.append(
                {
                    "base": base,
                    "timeframe": timeframe,
                    "added": added,
                    "records": len(records),
                    "documentedUnavailable": metadata["documentedUnavailableBuckets"],
                    "documentedUnresolved": metadata["documentedUnresolvedBuckets"],
                }
            )

        updated["generatedAt"] = datetime.now(timezone.utc).isoformat()
        descriptor, index_stage_name = tempfile.mkstemp(
            dir=index_path.parent,
            prefix=f".{index_path.name}.fallback.",
            suffix=".stage",
        )
        index_stage = Path(index_stage_name)
        stages.append(index_stage)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(json_bytes(updated))
            handle.flush()
            os.fsync(handle.fileno())
        replacements.append((index_path, index_stage))
        journal = index_path.with_name(f".{index_path.name}.source-boundary-fallback.transaction.json")
        commit_transaction(replacements, journal, fault_after_targets=fault_after_targets)
        return {"frames": frame_reports, "index": updated}
    except BaseException:
        for stage in stages:
            stage.unlink(missing_ok=True)
        raise


def publish(
    index_path: Path,
    history_root: Path,
    index: dict[str, Any],
    fetch_results: Sequence[dict[str, Any]],
    *,
    fault_after_targets: int | None = None,
    expected_index_sha256: str | None = None,
) -> dict[str, Any]:
    """Serialize the sole index writer and reject a stale discovery snapshot."""

    with index_writer_lock(index_path):
        journal = index_path.with_name(f".{index_path.name}.source-boundary-fallback.transaction.json")
        if recover_transaction(journal):
            raise RuntimeError("recovered an interrupted fallback transaction; rerun from fresh discovery")
        if expected_index_sha256 is not None:
            _, current_sha = sha256_file(index_path)
            if current_sha != expected_index_sha256:
                raise RuntimeError("history index changed after fallback discovery; refusing stale publish")
        return _publish_locked(
            index_path,
            history_root,
            index,
            fetch_results,
            fault_after_targets=fault_after_targets,
        )


def execute(
    *,
    index_path: Path = DEFAULT_INDEX,
    history_root: Path = DEFAULT_HISTORY_ROOT,
    mvp_path: Path = DEFAULT_MVP,
    mode: str = "scan",
    symbols: set[str] | None = None,
    timeframes: set[str] | None = None,
    fetcher: Callable[..., tuple[str, list[dict[str, Any]], str | None]] = builder.fetch_chunk,
    fault_after_targets: int | None = None,
) -> dict[str, Any]:
    if mode not in {"scan", "fetch-dry-run", "apply"}:
        raise ValueError(f"unsupported mode: {mode}")
    # Discovery must never observe the half-published view left by an abruptly
    # terminated writer.  This applies to scan and fetch-dry-run too: recovery
    # is performed under the sole-writer lock and the invocation then aborts so
    # the caller must take a fresh snapshot on its next run.
    with index_writer_lock(index_path):
        journal = index_path.with_name(
            f".{index_path.name}.source-boundary-fallback.transaction.json"
        )
        if recover_transaction(journal):
            raise RuntimeError(
                "recovered an interrupted fallback transaction before discovery; rerun required"
            )
    _, index_sha256 = sha256_file(index_path)
    index = read_json(index_path)
    mvp = read_json(mvp_path)
    trades = mvp.get("trades") if isinstance(mvp, dict) else None
    if not isinstance(trades, list):
        raise ValueError("MVP data has no trades array")
    discovery = discover(
        index,
        trades,
        history_root,
        symbols=symbols,
        timeframes=timeframes,
    )
    report: dict[str, Any] = {
        "version": FALLBACK_VERSION,
        "policy": FALLBACK_POLICY,
        "mode": mode,
        "status": "scan-complete",
        "plannedBuckets": len(discovery["plans"]),
        "requiredEventBuckets": sum(bool(item["requiredEventBucket"]) for item in discovery["plans"]),
        "optionalBoundaryBuckets": sum(not bool(item["requiredEventBucket"]) for item in discovery["plans"]),
        "metadataMigrationCandidates": len(discovery["metadataMigrations"]),
        "alreadyVerifiedBuckets": len(discovery["existingVerified"]),
        "discoveryFailures": discovery["failures"],
        "frameSummaries": discovery["frameSummaries"],
    }
    if discovery["failures"]:
        report["status"] = "failed"
        return report
    if mode == "scan":
        return report
    if not discovery["plans"] and not discovery["metadataMigrations"]:
        report["status"] = "verified-dry-run" if mode == "fetch-dry-run" else "complete"
        report.update(
            filledBuckets=0,
            documentedUnavailableBuckets=0,
            documentedUnresolvedBuckets=0,
            metadataMigrationBuckets=0,
            failedBuckets=0,
            failures=[],
        )
        if mode == "apply":
            report["publication"] = []
        return report

    results = [fetch_plan(plan, fetcher) for plan in discovery["plans"]]
    results.extend(
        migrate_optional_filled_metadata(plan)
        for plan in discovery["metadataMigrations"]
    )
    failed = [item for item in results if item["status"] == "failed"]
    report.update(
        filledBuckets=sum(item["status"] == "filled" for item in results),
        documentedUnavailableBuckets=sum(item["status"] == "documented-unavailable" for item in results),
        documentedUnresolvedBuckets=sum(item["status"] == "documented-unresolved" for item in results),
        metadataMigrationBuckets=sum(item["status"] == "metadata-migrated" for item in results),
        failedBuckets=len(failed),
        failures=[
            {
                "base": item["base"],
                "timeframe": item["timeframe"],
                "time": item["time"],
                "requiredEventBucket": item["requiredEventBucket"],
                "error": item["error"],
            }
            for item in failed
        ],
    )
    if failed:
        report["status"] = "failed"
        return report
    report["status"] = "verified-dry-run" if mode == "fetch-dry-run" else "ready-to-publish"
    if mode == "apply":
        publication = publish(
            index_path,
            history_root,
            index,
            results,
            fault_after_targets=fault_after_targets,
            expected_index_sha256=index_sha256,
        )
        report["publication"] = publication["frames"]
        report["status"] = "complete"
    return report


def _split_values(values: Sequence[str] | None, allowed: set[str] | None = None) -> set[str] | None:
    if not values:
        return None
    result = {item.strip().upper() if allowed is None else item.strip() for value in values for item in value.split(",") if item.strip()}
    if allowed is not None:
        unknown = result.difference(allowed)
        if unknown:
            raise ValueError(f"unsupported values: {', '.join(sorted(unknown))}")
    return result or None


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--history-root", type=Path, default=DEFAULT_HISTORY_ROOT)
    parser.add_argument("--mvp", type=Path, default=DEFAULT_MVP)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--symbols", action="append")
    parser.add_argument("--timeframes", action="append")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--fetch-dry-run", action="store_true")
    mode.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    selected_mode = "apply" if args.apply else "fetch-dry-run" if args.fetch_dry_run else "scan"
    try:
        report = execute(
            index_path=args.index,
            history_root=args.history_root,
            mvp_path=args.mvp,
            mode=selected_mode,
            symbols=_split_values(args.symbols),
            timeframes=_split_values(args.timeframes, set(TARGET_TIMEFRAMES)),
        )
    except (OSError, UnicodeError, ValueError, RuntimeError, json.JSONDecodeError) as error:
        report = {
            "version": FALLBACK_VERSION,
            "policy": FALLBACK_POLICY,
            "mode": selected_mode,
            "status": "failed",
            "fatalError": str(error),
        }
    atomic_write(args.report, report)
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["status"] in {"scan-complete", "verified-dry-run", "complete"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
