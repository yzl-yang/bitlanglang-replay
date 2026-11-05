"""Audit every full-workbook trade event against the current local history.

The audit is deliberately read-only with respect to the trade bundle and
history index.  Each referenced candle frame is streamed at most once, while
all trades sharing an event bucket reuse that single scan.  Results distinguish
an absent symbol, a real frame-range miss, an invalid workbook time and an
in-range candle gap.  Reversed/negative-duration trades are flagged separately
and their entry and exit events are still assessed independently.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TRADES = ROOT / "src" / "data" / "trades-all.json"
DEFAULT_INDEX = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_PUBLIC_ROOT = ROOT / "public"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "full_trade_event_coverage.json"

TIMEFRAMES: tuple[str, ...] = ("1m", "5m", "15m", "1h", "4h", "1d")
INTERVAL_SECONDS = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "1h": 3_600,
    "4h": 14_400,
    "1d": 86_400,
}
EVENT_STATUS_PRIORITY = {
    "exact": 0,
    "gap": 1,
    "out_of_range": 2,
    "missing_symbol": 3,
    "invalid_time": 4,
    "frame_error": 5,
}
# Requiring the JSON delimiter is important for streamed reads: without it a
# block ending halfway through a timestamp (for example ``1700000|000``) can
# be accepted as a shorter, valid-looking value and counted again on the next
# block.
TIME_TOKEN = re.compile(rb'"time"\s*:\s*(-?\d+)(?=\s*[,}])')


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def sha256(path: Path, block_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(block_size):
            digest.update(block)
    return digest.hexdigest().upper()


def iso_seconds(value: int | None) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def parse_event_seconds(value: Any) -> int | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace(" ", "T"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone(timedelta(hours=8)))
    return int(parsed.astimezone(timezone.utc).timestamp())


def resolve_public_file(public_root: Path, value: Any) -> Path | None:
    if not isinstance(value, str) or not value.strip():
        return None
    normalized = value.replace("\\", "/")
    if normalized.startswith("/data/"):
        candidate = public_root / normalized.lstrip("/")
    elif normalized.startswith("data/"):
        candidate = public_root / normalized
    else:
        return None
    root = public_root.resolve()
    resolved = candidate.resolve()
    try:
        resolved.relative_to(root)
    except ValueError:
        return None
    return resolved


def iter_candle_times(path: Path, chunk_size: int = 8 * 1024 * 1024) -> Iterable[int]:
    """Yield candle timestamps without materializing a multi-gigabyte array.

    History files are top-level arrays of candle objects.  The small overlap
    handles a time token split across reads; matches wholly inside the overlap
    were already emitted and are skipped on the following read.
    """

    overlap = b""
    overlap_size = 128
    absolute_read = 0
    last_emitted_start = -1
    with path.open("rb") as handle:
        while block := handle.read(chunk_size):
            data = overlap + block
            data_start = absolute_read - len(overlap)
            for match in TIME_TOKEN.finditer(data):
                absolute_start = data_start + match.start()
                # A complete token inside the retained overlap was already
                # emitted.  A token that was incomplete in the previous block
                # was not, and therefore has a later absolute start than the
                # most recently emitted token.
                if absolute_start > last_emitted_start:
                    yield int(match.group(1))
                    last_emitted_start = absolute_start
            absolute_read += len(block)
            overlap = data[-overlap_size:]


def scan_frame_times(path: Path, wanted: set[int], chunk_size: int) -> dict[str, Any]:
    first: int | None = None
    last: int | None = None
    count = 0
    found: set[int] = set()
    for timestamp in iter_candle_times(path, chunk_size):
        count += 1
        if first is None:
            first = timestamp
        last = timestamp
        if timestamp in wanted:
            found.add(timestamp)
    return {"first": first, "last": last, "count": count, "found": found}


def combined_status(events: Iterable[dict[str, Any]]) -> str:
    statuses = [str(event.get("status") or "frame_error") for event in events]
    if statuses and all(status == "exact" for status in statuses):
        return "exact"
    return max(statuses or ["frame_error"], key=lambda status: EVENT_STATUS_PRIORITY.get(status, 99))


def _event_result(event_name: str, value: Any, raw_value: Any, timeframe: str) -> dict[str, Any]:
    timestamp = parse_event_seconds(value)
    result: dict[str, Any] = {
        "event": event_name,
        "eventTime": value,
        "rawEventTime": raw_value,
        "status": "pending",
        "expectedCandle": None,
    }
    if timestamp is None:
        result.update(status="invalid_time", reason="event time is absent or cannot be parsed")
        return result
    interval = INTERVAL_SECONDS[timeframe]
    expected = timestamp - timestamp % interval
    result["expectedCandle"] = iso_seconds(expected)
    result["_expectedSeconds"] = expected
    return result


def _set_pending(events: Iterable[dict[str, Any]], status: str, reason: str, **extra: Any) -> None:
    for event in events:
        if event.get("status") == "pending":
            event.update(status=status, reason=reason, **extra)


def _counter_dict(counter: Counter[str]) -> dict[str, int]:
    return {key: counter[key] for key in sorted(counter)}


def build_coverage_report(
    trades_bundle: dict[str, Any],
    history_index: dict[str, Any],
    public_root: Path,
    *,
    chunk_size: int = 8 * 1024 * 1024,
    scanner: Callable[[Path, set[int], int], dict[str, Any]] = scan_frame_times,
) -> dict[str, Any]:
    trades = trades_bundle.get("trades")
    symbols = history_index.get("symbols")
    if not isinstance(trades, list):
        raise ValueError("trade bundle has no trades array")
    if not isinstance(symbols, dict):
        raise ValueError("history index has no symbols object")

    trade_reports: list[dict[str, Any]] = []
    requests: dict[tuple[str, str], dict[int, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    dataset_bases: Counter[str] = Counter()
    missing_symbol_bases: Counter[str] = Counter()
    invalid_time_trades: list[dict[str, Any]] = []
    negative_duration_trades: list[dict[str, Any]] = []

    for trade in trades:
        if not isinstance(trade, dict):
            raise ValueError("trade bundle contains a non-object trade")
        base = str(trade.get("baseSymbol") or "").upper()
        dataset_bases[base] += 1
        duration = trade.get("durationMinutes")
        negative_duration = isinstance(duration, (int, float)) and not isinstance(duration, bool) and duration < 0
        report = {
            "canonicalKey": trade.get("canonicalKey"),
            "sourceRowId": trade.get("sourceRowId"),
            "curated5PctId": trade.get("curated5PctId"),
            "baseSymbol": base,
            "entryTime": trade.get("entryTime"),
            "exitTime": trade.get("exitTime"),
            "durationAssessment": {
                "status": "negative" if negative_duration else "non_negative_or_unavailable",
                "durationMinutes": duration,
                "eventsAssessedIndependently": True,
            },
            "timeframes": {},
        }
        if negative_duration:
            negative_duration_trades.append(
                {"canonicalKey": trade.get("canonicalKey"), "sourceRowId": trade.get("sourceRowId"), "durationMinutes": duration}
            )
        invalid_events: set[str] = set()
        for timeframe in TIMEFRAMES:
            entry = _event_result("entry", trade.get("entryTime"), trade.get("rawEntryTime"), timeframe)
            exit_event = _event_result("exit", trade.get("exitTime"), trade.get("rawExitTime"), timeframe)
            frame_report = {"status": "pending", "entry": entry, "exit": exit_event}
            report["timeframes"][timeframe] = frame_report
            for event in (entry, exit_event):
                if event["status"] == "invalid_time":
                    invalid_events.add(str(event["event"]))
                    continue
                if base not in symbols:
                    event.update(status="missing_symbol", reason="base symbol is absent from the current history index")
                    continue
                requests[(base, timeframe)][int(event["_expectedSeconds"])].append(event)
        if base not in symbols:
            missing_symbol_bases[base] += 1
        if invalid_events:
            invalid_time_trades.append(
                {
                    "canonicalKey": trade.get("canonicalKey"),
                    "sourceRowId": trade.get("sourceRowId"),
                    "events": sorted(invalid_events),
                    "rawEntryTime": trade.get("rawEntryTime"),
                    "rawExitTime": trade.get("rawExitTime"),
                }
            )
        trade_reports.append(report)

    frame_diagnostics: list[dict[str, Any]] = []
    for (base, timeframe), by_timestamp in sorted(requests.items()):
        symbol_record = symbols.get(base)
        frames = symbol_record.get("timeframes") if isinstance(symbol_record, dict) else None
        frame = frames.get(timeframe) if isinstance(frames, dict) else None
        pending_events = [event for values in by_timestamp.values() for event in values]
        if not isinstance(frame, dict):
            _set_pending(pending_events, "out_of_range", "indexed symbol has no usable timeframe frame", rangeDirection="unavailable_frame")
            frame_diagnostics.append({"baseSymbol": base, "timeframe": timeframe, "status": "unavailable_frame", "scanCount": 0})
            continue
        path = resolve_public_file(public_root, frame.get("file"))
        if path is None or not path.exists():
            _set_pending(pending_events, "frame_error", "history frame path is unsafe or missing")
            frame_diagnostics.append({"baseSymbol": base, "timeframe": timeframe, "status": "frame_error", "scanCount": 0, "file": frame.get("file")})
            continue
        wanted = set(by_timestamp)
        try:
            scanned = scanner(path, wanted, chunk_size)
            first = scanned.get("first")
            last = scanned.get("last")
            actual_count = int(scanned.get("count") or 0)
            found = set(scanned.get("found") or set())
        except (OSError, ValueError, TypeError, OverflowError) as error:
            _set_pending(pending_events, "frame_error", f"history frame scan failed: {error}")
            frame_diagnostics.append({"baseSymbol": base, "timeframe": timeframe, "status": "frame_error", "scanCount": 1, "file": frame.get("file"), "error": str(error)})
            continue
        manifest_count = int(frame.get("count") or 0)
        count_matches = actual_count == manifest_count
        diagnostic = {
            "baseSymbol": base,
            "timeframe": timeframe,
            "status": "scanned" if count_matches else "count_mismatch",
            "scanCount": 1,
            "file": frame.get("file"),
            "manifestCount": manifest_count,
            "actualCount": actual_count,
            "countMatches": count_matches,
            "first": iso_seconds(first),
            "last": iso_seconds(last),
            "requestedUniqueEventBuckets": len(wanted),
            "exactUniqueEventBuckets": len(found),
        }
        frame_diagnostics.append(diagnostic)
        for timestamp, events in by_timestamp.items():
            if timestamp in found:
                _set_pending(events, "exact", "exact UTC-aligned candle exists")
            elif not count_matches:
                _set_pending(events, "frame_error", "frame timestamp count differs from its index manifest")
            elif first is None or last is None:
                _set_pending(events, "out_of_range", "history frame is empty", rangeDirection="empty_frame")
            elif timestamp < first:
                _set_pending(events, "out_of_range", "event bucket predates the first real candle", rangeDirection="before", frameFirst=iso_seconds(first), frameLast=iso_seconds(last))
            elif timestamp > last:
                _set_pending(events, "out_of_range", "event bucket follows the last real candle", rangeDirection="after", frameFirst=iso_seconds(first), frameLast=iso_seconds(last))
            else:
                _set_pending(events, "gap", "event bucket lies inside the frame envelope but its exact candle is absent", frameFirst=iso_seconds(first), frameLast=iso_seconds(last))

    total_event_status = Counter()
    per_timeframe: dict[str, dict[str, Any]] = {}
    dataset_summary: dict[str, dict[str, Any]] = {
        "all": {"tradeCount": len(trade_reports), "fullyExactTradeCount": 0, "tradeTimeframeStatusCounts": Counter()},
        "curated5Pct": {"tradeCount": 0, "fullyExactTradeCount": 0, "tradeTimeframeStatusCounts": Counter()},
    }
    range_extensions: dict[tuple[str, str, str], list[int]] = defaultdict(list)
    gaps: dict[tuple[str, str], list[int]] = defaultdict(list)
    frame_errors: dict[tuple[str, str], int] = Counter()

    for trade in trade_reports:
        all_exact = True
        curated = trade.get("curated5PctId") is not None
        if curated:
            dataset_summary["curated5Pct"]["tradeCount"] += 1
        for timeframe, frame in trade["timeframes"].items():
            for event_name in ("entry", "exit"):
                event = frame[event_name]
                event.pop("_expectedSeconds", None)
                total_event_status[str(event["status"])] += 1
                expected_text = event.get("expectedCandle")
                expected = parse_event_seconds(expected_text) if isinstance(expected_text, str) else None
                if event["status"] == "out_of_range" and expected is not None:
                    range_extensions[(trade["baseSymbol"], timeframe, str(event.get("rangeDirection") or "unknown"))].append(expected)
                elif event["status"] == "gap" and expected is not None:
                    gaps[(trade["baseSymbol"], timeframe)].append(expected)
                elif event["status"] == "frame_error":
                    frame_errors[(trade["baseSymbol"], timeframe)] += 1
            frame["status"] = combined_status((frame["entry"], frame["exit"]))
            dataset_summary["all"]["tradeTimeframeStatusCounts"][frame["status"]] += 1
            if curated:
                dataset_summary["curated5Pct"]["tradeTimeframeStatusCounts"][frame["status"]] += 1
            all_exact = all_exact and frame["status"] == "exact"
        trade["status"] = "exact" if all_exact else combined_status(
            {"status": frame["status"]} for frame in trade["timeframes"].values()
        )
        if all_exact:
            dataset_summary["all"]["fullyExactTradeCount"] += 1
            if curated:
                dataset_summary["curated5Pct"]["fullyExactTradeCount"] += 1

    for timeframe in TIMEFRAMES:
        event_counts = Counter()
        trade_counts = Counter()
        for trade in trade_reports:
            frame = trade["timeframes"][timeframe]
            event_counts.update([frame["entry"]["status"], frame["exit"]["status"]])
            trade_counts.update([frame["status"]])
        per_timeframe[timeframe] = {
            "eventStatusCounts": _counter_dict(event_counts),
            "tradeStatusCounts": _counter_dict(trade_counts),
        }

    missing_recommendations = [
        {"baseSymbol": base, "tradeCount": count, "eventChecksAcrossTimeframes": count * len(TIMEFRAMES) * 2}
        for base, count in sorted(missing_symbol_bases.items(), key=lambda item: (-item[1], item[0]))
    ]
    range_recommendations = []
    for (base, timeframe, direction), timestamps in sorted(range_extensions.items()):
        range_recommendations.append(
            {
                "baseSymbol": base,
                "timeframe": timeframe,
                "direction": direction,
                "eventCount": len(timestamps),
                "uniqueBucketCount": len(set(timestamps)),
                "earliest": iso_seconds(min(timestamps)),
                "latest": iso_seconds(max(timestamps)),
            }
        )
    gap_recommendations = []
    for (base, timeframe), timestamps in sorted(gaps.items()):
        unique = sorted(set(timestamps))
        gap_recommendations.append(
            {
                "baseSymbol": base,
                "timeframe": timeframe,
                "eventCount": len(timestamps),
                "uniqueBucketCount": len(unique),
                "samples": [iso_seconds(value) for value in unique[:10]],
            }
        )

    for value in dataset_summary.values():
        value["tradeTimeframeStatusCounts"] = _counter_dict(value["tradeTimeframeStatusCounts"])
        value["fullyExactRate"] = value["fullyExactTradeCount"] / value["tradeCount"] if value["tradeCount"] else 0.0

    return {
        "version": "full-trade-event-coverage-v1",
        "method": {
            "eventTimezone": "Asia/Shanghai (UTC+8 workbook timestamps)",
            "bucketRule": "floor each event to its UTC-aligned timeframe bucket",
            "exactRule": "the expected bucket timestamp must exist in the current local candle frame",
            "scanRule": "each requested base/timeframe frame is streamed at most once; shared event buckets reuse the result",
            "negativeDurationRule": "flag separately and assess entry/exit independently",
        },
        "inputs": {
            "tradeBundleVersion": trades_bundle.get("version"),
            "historyIndexVersion": history_index.get("version"),
            "tradeCount": len(trades),
            "datasetBaseCount": len(dataset_bases),
            "indexedBaseCount": len(symbols),
            "indexedDatasetBaseCount": len(set(dataset_bases) & set(symbols)),
            "missingDatasetBaseCount": len(set(dataset_bases) - set(symbols)),
        },
        "summary": {
            "eventChecks": len(trade_reports) * len(TIMEFRAMES) * 2,
            "eventStatusCounts": _counter_dict(total_event_status),
            "perTimeframe": per_timeframe,
            "datasets": dataset_summary,
            "negativeDurationTradeCount": len(negative_duration_trades),
            "invalidTimeTradeCount": len(invalid_time_trades),
            "missingSymbolTradeCount": sum(missing_symbol_bases.values()),
            "frameScanCount": sum(int(item.get("scanCount") or 0) for item in frame_diagnostics),
            "frameErrorEventCount": sum(frame_errors.values()),
        },
        "recommendations": {
            "missingSymbols": missing_recommendations,
            "rangeExtensions": range_recommendations,
            "eventGaps": gap_recommendations,
            "invalidTimes": invalid_time_trades,
            "negativeDurations": negative_duration_trades,
            "frameErrors": [
                {"baseSymbol": base, "timeframe": timeframe, "eventCount": count}
                for (base, timeframe), count in sorted(frame_errors.items())
            ],
        },
        "frameDiagnostics": frame_diagnostics,
        "trades": trade_reports,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", type=Path, default=DEFAULT_TRADES)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--public-root", type=Path, default=DEFAULT_PUBLIC_ROOT)
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--chunk-size", type=int, default=8 * 1024 * 1024)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.chunk_size < 256:
        raise SystemExit("--chunk-size must be at least 256 bytes")
    report = build_coverage_report(
        read_json(args.trades),
        read_json(args.index),
        args.public_root,
        chunk_size=args.chunk_size,
    )
    report["inputs"].update(
        {
            "tradeBundle": str(args.trades.resolve()),
            "tradeBundleSha256": sha256(args.trades),
            "historyIndex": str(args.index.resolve()),
            "historyIndexSha256": sha256(args.index),
        }
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"output": str(args.output), **report["inputs"], **report["summary"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
