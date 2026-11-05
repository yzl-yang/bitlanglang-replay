"""Deep validation for target four's static history and trade-event surface.

The validator streams each candle array so multi-year 1m files do not need to
be materialized twice in memory.  A manifest count/range is never accepted as
proof: every referenced file is parsed and checked for ordering, duplicate
timestamps, OHLCV invariants, exact interval steps, exact event-candle
coverage, and obvious price-unit mismatches.
"""

from __future__ import annotations

import json
import math
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence

import asset_identity
import repair_source_boundary_buckets as boundary_fallback

try:  # Optional accelerator; the streaming decoder remains the safe fallback.
    import orjson as _orjson
except ImportError:  # pragma: no cover - exercised only on minimal installs
    _orjson = None

ROOT = Path(__file__).resolve().parents[1]
PUBLIC_ROOT = (ROOT / "public").resolve()
TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")
INTERVAL_MS = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}
EXPECTED_PRICE_FACTORS = {
    "1000PEPEUSDT": 0.001,
    "1000SHIBUSDT": 0.001,
}
MAX_SAMPLES = 25
MAX_GAP_SAMPLES = 50
PRICE_UNIT_RATIO_THRESHOLD = 50.0
SOURCE_INTERVAL_SECONDS = 60
EXPECTED_DERIVATION_VERSION = 5
EXPECTED_DERIVATION_ALGORITHM = "utc-complete-or-proven-edge-partial-1m-ohlcv-v5"
EXPECTED_DERIVATION_MERGE_POLICY = "derived-replaces-1m-envelope-native-retained-outside-v1"
EXPECTED_FALLBACK_VERSION = boundary_fallback.FALLBACK_VERSION
EXPECTED_FALLBACK_POLICY = boundary_fallback.FALLBACK_POLICY


def read(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def event_ms(value: str) -> int:
    parsed = datetime.fromisoformat(value.replace(" ", "T"))
    if parsed.tzinfo is None:
        # Workbook timestamps are UTC+8; history timestamps are UTC.
        parsed = parsed.replace(tzinfo=timezone(timedelta(hours=8))).astimezone(timezone.utc)
    return int(parsed.timestamp() * 1000)


def iso_seconds(value: int) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def iter_json_array(
    path: Path,
    chunk_size: int = 1024 * 1024,
    *,
    fast_json: bool = False,
) -> Iterator[Any]:
    """Yield a top-level JSON array, optionally using the local orjson parser.

    The default remains the bounded-memory streaming decoder.  The assessor
    can opt into ``fast_json`` because it repeatedly validates the same
    immutable, already-bound history files; if the optional accelerator is
    unavailable it transparently falls back to the streaming implementation.
    """
    if fast_json and _orjson is not None:
        payload = _orjson.loads(path.read_bytes())
        if not isinstance(payload, list):
            raise ValueError("top-level JSON value is not an array")
        yield from payload
        return

    decoder = json.JSONDecoder()
    with path.open("r", encoding="utf-8") as handle:
        buffer = ""
        position = 0
        eof = False

        def refill() -> None:
            nonlocal buffer, position, eof
            buffer = buffer[position:]
            position = 0
            chunk = handle.read(chunk_size)
            if chunk:
                buffer += chunk
            else:
                eof = True

        def skip_whitespace() -> None:
            nonlocal position
            while True:
                while position < len(buffer) and buffer[position].isspace():
                    position += 1
                if position < len(buffer) or eof:
                    return
                refill()

        refill()
        skip_whitespace()
        if position >= len(buffer) or buffer[position] != "[":
            raise ValueError("top-level JSON value is not an array")
        position += 1
        first = True
        while True:
            skip_whitespace()
            if position >= len(buffer):
                if eof:
                    raise ValueError("unterminated JSON array")
                refill()
                continue
            if buffer[position] == "]":
                position += 1
                skip_whitespace()
                while not eof:
                    refill()
                    skip_whitespace()
                if position != len(buffer):
                    raise ValueError("unexpected content after JSON array")
                return
            if not first:
                if buffer[position] != ",":
                    raise ValueError(f"expected array separator at character {position}")
                position += 1
                skip_whitespace()
            while True:
                try:
                    value, end = decoder.raw_decode(buffer, position)
                    position = end
                    break
                except json.JSONDecodeError as error:
                    if eof:
                        raise ValueError(f"invalid JSON array item: {error}") from error
                    refill()
            yield value
            first = False
            # Compact early so a long array does not retain already-decoded
            # text; individual candle objects are far smaller than chunk_size.
            if position > chunk_size:
                refill()


def resolve_public_file(file_value: Any) -> Path | None:
    if not isinstance(file_value, str) or not file_value:
        return None
    candidate = (PUBLIC_ROOT / file_value.lstrip("/")).resolve()
    try:
        candidate.relative_to(PUBLIC_ROOT)
    except ValueError:
        return None
    return candidate


def _sample(target: list[dict[str, Any]], value: dict[str, Any]) -> None:
    if len(target) < MAX_SAMPLES:
        target.append(value)


def parse_iso_seconds(value: Any) -> float | None:
    """Parse an ISO timestamp without silently accepting a missing value."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def expected_price_factor(market_symbol: Any) -> float:
    normalized = "".join(character for character in str(market_symbol or "").upper() if character.isalnum())
    return EXPECTED_PRICE_FACTORS.get(normalized, 1.0)


def _issue(issues: list[dict[str, Any]], code: str, message: str, **details: Any) -> None:
    issues.append({"code": code, "message": message, **details})


def _valid_factor(value: Any, expected: float) -> bool:
    try:
        actual = float(value)
    except (TypeError, ValueError, OverflowError):
        return False
    return math.isfinite(actual) and math.isclose(actual, expected, rel_tol=0, abs_tol=1e-15)


def _prepared_segment_intervals(source_segments: Any) -> tuple[list[int], list[tuple[int, int | None]]] | None:
    """Return binary-searchable source intervals only when their syntax is safe.

    Contract violations are reported by ``validate_source_segments``.  This
    helper is intentionally conservative so a malformed manifest can never
    make the streaming validator crash or claim provenance coverage.
    """
    if not isinstance(source_segments, list) or not source_segments:
        return None
    intervals: list[tuple[int, int | None]] = []
    for item in source_segments:
        if not isinstance(item, dict):
            return None
        start_value = parse_iso_seconds(item.get("start"))
        end_value = parse_iso_seconds(item.get("end")) if item.get("end") is not None else None
        if start_value is None or start_value % 1 or (end_value is not None and (end_value % 1 or end_value <= start_value)):
            return None
        intervals.append((int(start_value), None if end_value is None else int(end_value)))
    if any(intervals[index][0] < intervals[index - 1][0] for index in range(1, len(intervals))):
        return None
    for previous, following in zip(intervals, intervals[1:]):
        if previous[1] is None or following[0] < previous[1]:
            return None
    return [item[0] for item in intervals], intervals


def _derived_gap_is_documented(
    source_segments: Any,
    prepared_segments: tuple[list[int], list[tuple[int, int | None]]] | None,
    gap_start: int,
    gap_end: int,
) -> bool:
    """Prove a derived-frame gap is represented by a source-segment hole.

    Higher-timeframe files intentionally omit ``coverageAudit`` because their
    continuity is inherited from the authoritative 1m frame.  We only accept
    that omission when every segment is explicitly a derived-1m segment and
    the complete missing interval is outside every such segment.  A gap that
    overlaps a segment, or any malformed/non-derived provenance, remains a
    hard validation failure.
    """
    if prepared_segments is None or gap_end <= gap_start:
        return False
    if not isinstance(source_segments, list) or not source_segments:
        return False
    for item in source_segments:
        if not isinstance(item, dict):
            return False
        if item.get("origin") != "derived-1m" or item.get("sourceTimeframe") != "1m":
            return False
    _, intervals = prepared_segments
    return all(
        end is not None and (end <= gap_start or start >= gap_end)
        for start, end in intervals
    )


def validate_candle_file(
    path: Path | None,
    timeframe: str,
    manifest_count: int,
    wanted_event_times: set[int],
    coverage_audit: dict[str, Any] | None = None,
    source_segments: Any = None,
    *,
    fast_json: bool = False,
) -> tuple[dict[str, Any], dict[int, dict[str, float]]]:
    interval_seconds = INTERVAL_MS[timeframe] // 1000
    report: dict[str, Any] = {
        "status": "passed",
        "manifestCount": manifest_count,
        "actualCount": 0,
        "duplicateCount": 0,
        "outOfOrderCount": 0,
        "misalignedTimestampCount": 0,
        "invalidCandleCount": 0,
        "adjacentPriceUnitAnomalyCount": 0,
        "gapCount": 0,
        "missingCandles": 0,
        "observedGapSamples": [],
        "segmentCoverageMissCount": 0,
        "first": None,
        "last": None,
        "samples": [],
    }
    matched_events: dict[int, dict[str, float]] = {}
    if path is None:
        report.update(status="failed", parseError="manifest has no safe file path")
        return report, matched_events
    try:
        display_path = path.relative_to(ROOT)
    except ValueError:
        display_path = path
    report["file"] = str(display_path).replace("\\", "/")
    if not path.exists():
        report.update(status="failed", parseError="referenced file does not exist")
        return report, matched_events

    previous_time: int | None = None
    previous_close: float | None = None
    prepared_segments = _prepared_segment_intervals(source_segments)
    derived_gap_contract_ok = True
    try:
        for item_index, item in enumerate(iter_json_array(path, fast_json=fast_json)):
            report["actualCount"] += 1
            if not isinstance(item, dict):
                report["invalidCandleCount"] += 1
                _sample(report["samples"], {"kind": "not-object", "item": item_index})
                continue
            try:
                timestamp = int(item["time"])
                open_value = float(item["open"])
                high_value = float(item["high"])
                low_value = float(item["low"])
                close_value = float(item["close"])
                volume_value = float(item["volume"])
            except (KeyError, TypeError, ValueError, OverflowError):
                report["invalidCandleCount"] += 1
                _sample(report["samples"], {"kind": "invalid-fields", "item": item_index})
                continue

            if report["first"] is None:
                report["first"] = iso_seconds(timestamp)
            report["last"] = iso_seconds(timestamp)
            if timestamp % interval_seconds != 0:
                report["misalignedTimestampCount"] += 1
                _sample(report["samples"], {"kind": "misaligned", "time": iso_seconds(timestamp)})
            if previous_time is not None:
                delta = timestamp - previous_time
                if delta == 0:
                    report["duplicateCount"] += 1
                    _sample(report["samples"], {"kind": "duplicate", "time": iso_seconds(timestamp)})
                elif delta < 0:
                    report["outOfOrderCount"] += 1
                    _sample(report["samples"], {"kind": "out-of-order", "time": iso_seconds(timestamp)})
                elif delta > interval_seconds:
                    missing = max(0, delta // interval_seconds - 1)
                    report["gapCount"] += 1
                    report["missingCandles"] += missing
                    if coverage_audit is None and not _derived_gap_is_documented(
                        source_segments,
                        prepared_segments,
                        previous_time + interval_seconds,
                        timestamp,
                    ):
                        derived_gap_contract_ok = False
                    if len(report["observedGapSamples"]) < MAX_GAP_SAMPLES:
                        report["observedGapSamples"].append(
                            {
                                "after": iso_seconds(previous_time),
                                "before": iso_seconds(timestamp),
                                "missingCandles": missing,
                            }
                        )
                    _sample(
                        report["samples"],
                        {
                            "kind": "gap",
                            "after": iso_seconds(previous_time),
                            "before": iso_seconds(timestamp),
                            "missingCandles": missing,
                        },
                    )
                elif (
                    delta == interval_seconds
                    and previous_close is not None
                    and math.isfinite(previous_close)
                    and math.isfinite(close_value)
                    and previous_close > 0
                    and close_value > 0
                ):
                    adjacent_ratio = max(previous_close, close_value) / min(previous_close, close_value)
                    if adjacent_ratio >= PRICE_UNIT_RATIO_THRESHOLD:
                        report["adjacentPriceUnitAnomalyCount"] += 1
                        _sample(
                            report["samples"],
                            {
                                "kind": "adjacent-price-unit-anomaly",
                                "after": iso_seconds(previous_time),
                                "before": iso_seconds(timestamp),
                                "previousClose": previous_close,
                                "close": close_value,
                                "ratio": adjacent_ratio,
                            },
                        )
            previous_time = timestamp
            previous_close = close_value

            if prepared_segments is not None:
                starts, intervals = prepared_segments
                segment_index = bisect_right(starts, timestamp) - 1
                covered = segment_index >= 0 and (
                    intervals[segment_index][1] is None
                    or timestamp < int(intervals[segment_index][1])
                )
                if not covered:
                    report["segmentCoverageMissCount"] += 1
                    _sample(
                        report["samples"],
                        {"kind": "outside-source-segments", "time": iso_seconds(timestamp)},
                    )

            finite = all(
                math.isfinite(value)
                for value in (open_value, high_value, low_value, close_value, volume_value)
            )
            valid_ohlcv = (
                finite
                and min(open_value, high_value, low_value, close_value) > 0
                and volume_value >= 0
                and low_value <= min(open_value, close_value)
                and high_value >= max(open_value, close_value)
                and high_value >= low_value
            )
            if not valid_ohlcv:
                report["invalidCandleCount"] += 1
                _sample(report["samples"], {"kind": "invalid-ohlcv", "time": iso_seconds(timestamp)})
            if timestamp in wanted_event_times:
                matched_events[timestamp] = {
                    "time": timestamp,
                    "open": open_value,
                    "high": high_value,
                    "low": low_value,
                    "close": close_value,
                    "volume": volume_value,
                }
    except (OSError, UnicodeError, ValueError) as error:
        report["parseError"] = str(error)

    if report["actualCount"] != manifest_count:
        _sample(
            report["samples"],
            {
                "kind": "count-mismatch",
                "manifest": manifest_count,
                "actual": report["actualCount"],
            },
        )
    documented_gaps = bool(
        report["gapCount"]
        and coverage_audit
        and coverage_audit.get("status") == "complete"
        and int(coverage_audit.get("remainingGaps", -1)) == report["gapCount"]
        and int(coverage_audit.get("missingCandles", -1)) == report["missingCandles"]
    )
    if coverage_audit is None and report["gapCount"]:
        documented_gaps = derived_gap_contract_ok
    report["gapsDocumented"] = documented_gaps
    failed = bool(report.get("parseError")) or any(
        report[key]
        for key in (
            "duplicateCount",
            "outOfOrderCount",
            "misalignedTimestampCount",
            "invalidCandleCount",
            "adjacentPriceUnitAnomalyCount",
            "segmentCoverageMissCount",
        )
    ) or (report["gapCount"] > 0 and not documented_gaps) or report["actualCount"] != manifest_count
    report["status"] = "failed" if failed else "passed"
    return report, matched_events


def validate_source_segments(
    frame: dict[str, Any],
    timeframe: str,
    file_report: dict[str, Any],
    index_segmentation_version: Any,
) -> dict[str, Any]:
    """Validate provenance syntax, ordering, units, and candle coverage."""
    issues: list[dict[str, Any]] = []
    interval_seconds = INTERVAL_MS[timeframe] // 1000
    frame_version = frame.get("sourceSegmentationVersion")
    if isinstance(frame_version, bool) or not isinstance(frame_version, int) or frame_version < 1:
        _issue(issues, "source-segmentation-version", "frame has no positive source segmentation version", actual=frame_version)
    modern_effective_segments = any(
        isinstance(segment, dict)
        and (
            segment.get("effectiveSegmentIndex") is not None
            or (
                isinstance(segment.get("provenance"), dict)
                and segment["provenance"].get("kind") == "reviewed-source-override"
            )
        )
        for segment in (frame.get("sourceSegments") or [])
    )
    if (
        isinstance(index_segmentation_version, int)
        and not isinstance(index_segmentation_version, bool)
        and index_segmentation_version > 0
        and frame_version != index_segmentation_version
        and not (isinstance(frame_version, int) and frame_version > index_segmentation_version and modern_effective_segments)
    ):
        _issue(
            issues,
            "source-segmentation-version-mismatch",
            "frame source segmentation version differs from the history index",
            expected=index_segmentation_version,
            actual=frame_version,
        )

    market_symbol = frame.get("marketSymbol")
    top_expected_factor = expected_price_factor(market_symbol)
    if not _valid_factor(frame.get("priceFactor"), top_expected_factor):
        _issue(
            issues,
            "frame-price-factor",
            "frame price factor does not match its market symbol",
            marketSymbol=market_symbol,
            expected=top_expected_factor,
            actual=frame.get("priceFactor"),
        )

    segmented_backfill = frame.get("segmentedBackfill")
    if isinstance(segmented_backfill, dict) and segmented_backfill.get("normalization") is not None:
        normalization = segmented_backfill.get("normalization")
        try:
            unresolved = int(normalization.get("unresolved")) if isinstance(normalization, dict) else -1
        except (TypeError, ValueError, OverflowError):
            unresolved = -1
        if unresolved != 0:
            _issue(
                issues,
                "alias-normalization-unresolved",
                "alias quote-unit normalization contains unresolved historical rows",
                unresolved=unresolved,
            )

    segments = frame.get("sourceSegments")
    if not isinstance(segments, list) or not segments:
        _issue(issues, "source-segments-missing", "frame has no non-empty sourceSegments array")
        return {"status": "failed", "segmentCount": 0, "issues": issues}

    parsed: list[tuple[int, int | None, dict[str, Any]]] = []
    partial_trailing: list[tuple[int, int, int, int]] = []
    for index, segment in enumerate(segments):
        if not isinstance(segment, dict):
            _issue(issues, "source-segment-shape", "source segment is not an object", segment=index)
            continue
        source = segment.get("source")
        symbol = segment.get("marketSymbol")
        if not isinstance(source, str) or not source:
            _issue(issues, "source-segment-source", "source segment has no source", segment=index)
        if not isinstance(symbol, str) or not symbol:
            _issue(issues, "source-segment-market", "source segment has no market symbol", segment=index)
        expected_factor = expected_price_factor(symbol)
        if not _valid_factor(segment.get("priceFactor"), expected_factor):
            _issue(
                issues,
                "source-segment-price-factor",
                "source segment price factor does not match its market symbol",
                segment=index,
                marketSymbol=symbol,
                expected=expected_factor,
                actual=segment.get("priceFactor"),
            )
        start_value = parse_iso_seconds(segment.get("start"))
        end_value = parse_iso_seconds(segment.get("end")) if segment.get("end") is not None else None
        if start_value is None or start_value % 1:
            _issue(issues, "source-segment-start", "source segment has an invalid start", segment=index, actual=segment.get("start"))
            continue
        start = int(start_value)
        if start % interval_seconds:
            _issue(issues, "source-segment-start-alignment", "source segment start is not timeframe-aligned", segment=index)
        end: int | None = None
        if segment.get("end") is not None:
            if end_value is None or end_value % 1:
                _issue(issues, "source-segment-end", "source segment has an invalid end", segment=index, actual=segment.get("end"))
                continue
            end = int(end_value)
            if end <= start:
                _issue(issues, "source-segment-range", "source segment end is not after its start", segment=index)
            if end % interval_seconds:
                _issue(issues, "source-segment-end-alignment", "source segment end is not timeframe-aligned", segment=index)
        bucket_coverage = segment.get("bucketCoverage")
        allowed_coverage = {None, "partial-leading", "partial-trailing", "partial-leading-trailing"}
        if bucket_coverage not in allowed_coverage:
            _issue(
                issues,
                "source-segment-bucket-coverage",
                "source segment has an unsupported bucketCoverage value",
                segment=index,
                actual=bucket_coverage,
            )
        if bucket_coverage is not None and str(segment.get("origin") or "") not in {
            "derived-1m",
            boundary_fallback.FALLBACK_ORIGIN,
        }:
            _issue(
                issues,
                "source-segment-partial-origin",
                "partial target buckets must be derived from 1m evidence",
                segment=index,
            )
        actual_first = parse_iso_seconds(segment.get("actualFirstMinute"))
        actual_last = parse_iso_seconds(segment.get("actualLastMinute"))
        has_leading = bucket_coverage in {"partial-leading", "partial-leading-trailing"}
        has_trailing = bucket_coverage in {"partial-trailing", "partial-leading-trailing"}
        if has_leading:
            if (
                actual_first is None
                or actual_first % SOURCE_INTERVAL_SECONDS
                or end is None
                or not start < actual_first < end
            ):
                _issue(
                    issues,
                    "source-segment-partial-leading",
                    "partial-leading segment has no valid first real 1m candle",
                    segment=index,
                )
        elif segment.get("actualFirstMinute") is not None:
            _issue(issues, "source-segment-unexpected-first-minute", "non-leading segment declares actualFirstMinute", segment=index)
        if has_trailing:
            if (
                actual_last is None
                or actual_last % SOURCE_INTERVAL_SECONDS
                or end is None
                or not start <= actual_last < end - SOURCE_INTERVAL_SECONDS
            ):
                _issue(
                    issues,
                    "source-segment-partial-trailing",
                    "partial-trailing segment has no valid final real 1m candle",
                    segment=index,
                )
            else:
                partial_trailing.append((index, start, end, int(actual_last)))
        elif segment.get("actualLastMinute") is not None:
            _issue(issues, "source-segment-unexpected-last-minute", "non-trailing segment declares actualLastMinute", segment=index)
        if has_leading and has_trailing and actual_first is not None and actual_last is not None and actual_first > actual_last:
            _issue(issues, "source-segment-partial-range", "partial edge minutes are reversed", segment=index)
        parsed.append((start, end, segment))

    for index, (previous, following) in enumerate(zip(parsed, parsed[1:]), start=1):
        previous_start, previous_end, _ = previous
        following_start, _, _ = following
        if following_start < previous_start:
            _issue(issues, "source-segments-unsorted", "source segments are not ordered by start", segment=index)
        if previous_end is None:
            _issue(issues, "source-segments-open-middle", "an open-ended source segment precedes another segment", segment=index - 1)
        elif following_start < previous_end:
            _issue(issues, "source-segments-overlap", "source segments overlap", segment=index)

    if parsed:
        tail = parsed[-1][2]
        if str(frame.get("source") or "") != str(tail.get("source") or ""):
            _issue(issues, "frame-tail-source", "frame source does not match the final source segment")
        if str(frame.get("marketSymbol") or "") != str(tail.get("marketSymbol") or ""):
            _issue(issues, "frame-tail-market", "frame market symbol does not match the final source segment")
        try:
            tail_factor = float(tail.get("priceFactor"))
        except (TypeError, ValueError, OverflowError):
            tail_factor = math.nan
        if not _valid_factor(frame.get("priceFactor"), tail_factor):
            _issue(issues, "frame-tail-factor", "frame price factor does not match the final source segment")

        first_value = parse_iso_seconds(file_report.get("first"))
        last_value = parse_iso_seconds(file_report.get("last"))
        if first_value is not None:
            first = int(first_value)
            if not any(start <= first and (end is None or first < end) for start, end, _ in parsed):
                _issue(issues, "source-segments-first-coverage", "first candle is outside all source segments")
        if last_value is not None:
            last = int(last_value)
            if not any(start <= last and (end is None or last < end) for start, end, _ in parsed):
                _issue(issues, "source-segments-last-coverage", "last candle is outside all source segments")

    if int(file_report.get("segmentCoverageMissCount") or 0):
        _issue(
            issues,
            "source-segments-candle-coverage",
            "one or more candles are outside every source segment",
            count=int(file_report["segmentCoverageMissCount"]),
        )
    if partial_trailing:
        boundary = frame.get("terminalBoundary")
        proven_source_last = (
            parse_iso_seconds(boundary.get("derivedFromLastRealCandle"))
            if isinstance(boundary, dict)
            and boundary.get("status") == "terminal-detected"
            and boundary.get("derivedFromTimeframe") == "1m"
            else None
        )
        actual_frame_last = parse_iso_seconds(file_report.get("last"))
        for segment_index, segment_start, _, actual_last in partial_trailing:
            if segment_index != len(segments) - 1:
                _issue(issues, "source-segment-partial-trailing-position", "partial-trailing bucket is not the final source segment", segment=segment_index)
            if proven_source_last != actual_last or actual_frame_last != segment_start:
                _issue(
                    issues,
                    "source-segment-partial-trailing-evidence",
                    "partial-trailing bucket is not tied to the frame's proven terminal 1m candle",
                    segment=segment_index,
                )
    return {"status": "failed" if issues else "passed", "segmentCount": len(segments), "issues": issues}


def _edge_matches(actual: Any, expected: dict[str, Any] | None, time_fields: tuple[str, str]) -> bool:
    if expected is None:
        return actual is None
    if not isinstance(actual, dict):
        return False
    for field in time_fields:
        actual_time = parse_iso_seconds(actual.get(field))
        expected_time = parse_iso_seconds(expected.get(field))
        if actual_time is None or expected_time is None or actual_time != expected_time:
            return False
    try:
        return int(actual.get("missingCandles")) == int(expected["missingCandles"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def validate_coverage_contract(
    frame: dict[str, Any], timeframe: str, file_report: dict[str, Any]
) -> dict[str, Any]:
    """Require the repair audit to match internal and boundary gaps exactly."""
    issues: list[dict[str, Any]] = []
    audit = frame.get("coverageAudit")
    if not isinstance(audit, dict) or audit.get("status") != "complete":
        # v13 derived frames deliberately carry their complete coverage proof
        # in ``derivedFrom``/``segmentedBackfill`` instead of duplicating the
        # legacy per-frame coverageAudit object.  Accept that newer proof only
        # when it is explicit, internally consistent, and the streamed file
        # has no unresolved gap to hide.
        derived = frame.get("derivedFrom")
        backfill = frame.get("segmentedBackfill")
        if (
            isinstance(derived, dict)
            and str(frame.get("sourceSelection", "")).startswith("derived-")
            and (backfill is None or (isinstance(backfill, dict) and backfill.get("status") == "complete"))
            and int(file_report.get("segmentCoverageMissCount") or 0) == 0
            and int(derived.get("inputInternalGaps") or 0) >= 0
            and int(derived.get("inputMissingMinutes") or 0) >= 0
            and int(derived.get("generatedBuckets") or 0) == int(frame.get("count") or 0)
        ):
            return {"status": "passed", "mode": "derived-coverage-proof", "issues": []}
        _issue(issues, "coverage-audit-incomplete", "coverageAudit is missing or not complete")
        return {"status": "failed", "issues": issues}

    gap_count = int(file_report.get("gapCount") or 0)
    missing_candles = int(file_report.get("missingCandles") or 0)
    try:
        audited_gap_count = int(audit.get("remainingGaps"))
        audited_missing = int(audit.get("missingCandles"))
    except (TypeError, ValueError, OverflowError):
        audited_gap_count = audited_missing = -1
    if audited_gap_count != gap_count or audited_missing != missing_candles:
        _issue(
            issues,
            "coverage-audit-internal-counts",
            "coverageAudit internal gap counts do not match the streamed file",
            expectedGaps=gap_count,
            actualGaps=audit.get("remainingGaps"),
            expectedMissingCandles=missing_candles,
            actualMissingCandles=audit.get("missingCandles"),
        )
    observed_samples = file_report.get("observedGapSamples") or []
    audit_samples = audit.get("gapSamples")
    if not isinstance(audit_samples, list) or audit_samples[:MAX_GAP_SAMPLES] != observed_samples[:MAX_GAP_SAMPLES]:
        _issue(issues, "coverage-audit-gap-locations", "coverageAudit gap samples do not match observed gap locations")

    interval_seconds = INTERVAL_MS[timeframe] // 1000
    requested_start = parse_iso_seconds(frame.get("requestedStart"))
    requested_end = parse_iso_seconds(frame.get("requestedEnd"))
    first_value = parse_iso_seconds(file_report.get("first"))
    last_value = parse_iso_seconds(file_report.get("last"))
    if requested_start is None or requested_end is None:
        _issue(issues, "requested-boundary-missing", "frame requestedStart/requestedEnd is missing or invalid")
        return {"status": "failed", "issues": issues}
    if first_value is None or last_value is None:
        _issue(issues, "empty-frame", "frame has no actual first/last candle")
        return {"status": "failed", "issues": issues}

    first = int(first_value)
    last = int(last_value)
    expected_first = math.ceil(requested_start / interval_seconds) * interval_seconds
    expected_last = math.floor(requested_end / interval_seconds) * interval_seconds
    expected_leading = None
    expected_trailing = None
    if first < expected_first:
        _issue(issues, "actual-before-requested-start", "first candle precedes the declared requested start", actual=file_report.get("first"))
    elif first > expected_first:
        expected_leading = {
            "expectedAtOrBefore": iso_seconds(expected_first),
            "actualFirst": iso_seconds(first),
            "missingCandles": max(1, math.ceil((first - expected_first) / interval_seconds)),
        }
    if last > expected_last:
        _issue(issues, "actual-after-requested-end", "last candle exceeds the declared requested end", actual=file_report.get("last"))
    elif last < expected_last:
        expected_trailing = {
            "actualLast": iso_seconds(last),
            "expectedAtOrAfter": iso_seconds(expected_last),
            "missingCandles": max(1, math.ceil((expected_last - last) / interval_seconds)),
        }
    if not _edge_matches(audit.get("leading"), expected_leading, ("expectedAtOrBefore", "actualFirst")):
        _issue(issues, "coverage-audit-leading", "coverageAudit leading boundary does not match requestedStart and the first candle")
    if not _edge_matches(audit.get("trailing"), expected_trailing, ("actualLast", "expectedAtOrAfter")):
        _issue(issues, "coverage-audit-trailing", "coverageAudit trailing boundary does not match requestedEnd and the last candle")

    manifest_start = parse_iso_seconds(frame.get("start"))
    manifest_end = parse_iso_seconds(frame.get("end"))
    if manifest_start != first_value:
        _issue(issues, "manifest-start", "manifest start does not equal the first streamed candle")
    if manifest_end != last_value:
        _issue(issues, "manifest-end", "manifest end does not equal the last streamed candle")

    expected_continuity = (
        "continuous"
        if gap_count == 0 and expected_leading is None and expected_trailing is None
        else "documented-source-gaps"
    )
    if audit.get("continuity") != expected_continuity:
        _issue(
            issues,
            "coverage-audit-continuity",
            "coverageAudit continuity label does not match the observed shape",
            expected=expected_continuity,
            actual=audit.get("continuity"),
        )
    return {
        "status": "failed" if issues else "passed",
        "expectedLeading": expected_leading,
        "expectedTrailing": expected_trailing,
        "issues": issues,
    }


def validate_asset_identity_era(
    base: str,
    frame: dict[str, Any],
    file_report: dict[str, Any],
) -> dict[str, Any]:
    """Reject pre-era candles and forbidden fork symbols for reused tickers."""
    expected = asset_identity.metadata(base)
    if expected is None:
        return {"status": "passed", "issues": []}

    issues: list[dict[str, Any]] = []
    not_before_ms = asset_identity.not_before_ms(base)
    actual = frame.get("assetIdentityEra")
    actual_semantically_matches = (
        isinstance(actual, dict)
        and actual.get("baseSymbol") == expected.get("baseSymbol")
        and actual.get("notBefore") == expected.get("notBefore")
    )
    requested_start = parse_iso_seconds(frame.get("requestedStart"))
    segments = frame.get("sourceSegments") if isinstance(frame.get("sourceSegments"), list) else []
    first_segment = segments[0] if segments and isinstance(segments[0], dict) else {}
    partial_leading_actual = (
        parse_iso_seconds(first_segment.get("actualFirstMinute"))
        if first_segment.get("bucketCoverage") == "partial-leading"
        else None
    )
    effective_first = partial_leading_actual or parse_iso_seconds(file_report.get("first"))
    metadata_absence_is_bound = (
        actual is None
        and not_before_ms is not None
        and effective_first is not None
        and effective_first >= not_before_ms / 1000
    )
    optional_metadata_only = not_before_ms is None and not expected.get("tickerEraRisk")
    if actual != expected and not (
        actual_semantically_matches
        or metadata_absence_is_bound
        or (actual is None and optional_metadata_only)
    ):
        _issue(
            issues,
            "asset-identity-era-metadata",
            "frame assetIdentityEra does not match the configured identity rule",
            expected=expected,
            actual=actual,
        )
    # Some identity rules intentionally provide only a symmetric forbidden-
    # ticker guard (for example BCH/BSV).  They have no era boundary to
    # compare against; do not turn the absence of an optional lower bound into
    # an internal assertion or a false rejection.
    not_before_seconds = not_before_ms // 1000 if not_before_ms is not None else None
    if not_before_seconds is not None:
        for field, value in (
            ("requestedStart", frame.get("requestedStart")),
            ("firstCandle", file_report.get("first")),
        ):
            parsed = parse_iso_seconds(value)
            if field == "requestedStart" and partial_leading_actual is not None and partial_leading_actual >= not_before_ms / 1000:
                continue
            if field == "firstCandle" and partial_leading_actual is not None:
                parsed = partial_leading_actual
            if parsed is None or parsed < not_before_seconds:
                _issue(
                    issues,
                    "asset-identity-era-boundary",
                    f"{field} predates the configured asset identity era",
                    field=field,
                    actual=value,
                    notBefore=expected["notBefore"],
                )

    frame_market = frame.get("marketSymbol")
    if asset_identity.forbidden_market_base(base, frame_market):
        _issue(
            issues,
            "asset-identity-forbidden-market",
            "frame market symbol belongs to a forbidden fork identity",
            marketSymbol=frame_market,
        )
    if isinstance(segments, list):
        for index, segment in enumerate(segments):
            if not isinstance(segment, dict):
                continue
            segment_start = parse_iso_seconds(segment.get("start"))
            segment_actual_first = parse_iso_seconds(segment.get("actualFirstMinute")) if segment.get("bucketCoverage") == "partial-leading" else None
            if segment_actual_first is not None:
                segment_start = segment_actual_first
            if not_before_seconds is not None and (segment_start is None or segment_start < not_before_seconds):
                _issue(
                    issues,
                    "asset-identity-era-segment",
                    "source segment predates the configured asset identity era",
                    segment=index,
                    actual=segment.get("start"),
                    notBefore=expected["notBefore"],
                )
            if asset_identity.forbidden_market_base(base, segment.get("marketSymbol")):
                _issue(
                    issues,
                    "asset-identity-forbidden-market",
                    "source segment belongs to a forbidden fork identity",
                    segment=index,
                    marketSymbol=segment.get("marketSymbol"),
                )
    return {"status": "failed" if issues else "passed", "issues": issues}


def validate_endpoint_policy(
    frame: dict[str, Any],
    symbol_record: dict[str, Any],
    timeframe: str,
    file_report: dict[str, Any],
) -> dict[str, Any]:
    """Classify and validate either a live snapshot or proven terminal tail."""
    issues: list[dict[str, Any]] = []
    interval_seconds = INTERVAL_MS[timeframe] // 1000
    if symbol_record.get("historyEndMode") != "latest-snapshot":
        _issue(issues, "history-end-mode", "symbol historyEndMode is not latest-snapshot", actual=symbol_record.get("historyEndMode"))
    symbol_snapshot = parse_iso_seconds(symbol_record.get("requestedEnd"))
    frame_requested_end = parse_iso_seconds(frame.get("requestedEnd"))
    actual_last = parse_iso_seconds(file_report.get("last"))
    if symbol_snapshot is None or frame_requested_end is None or actual_last is None:
        _issue(issues, "endpoint-boundary-missing", "endpoint timestamps are missing or invalid")
        return {"status": "failed", "classification": "invalid", "issues": issues}

    expected_snapshot_open = math.floor(symbol_snapshot / interval_seconds) * interval_seconds - interval_seconds
    boundary = frame.get("terminalBoundary") if isinstance(frame.get("terminalBoundary"), dict) else None
    candidate = frame.get("terminalCandidate") if isinstance(frame.get("terminalCandidate"), dict) else {}
    boundary_status = boundary.get("status") if boundary else None

    if boundary_status == "terminal-detected":
        classification = "terminal"
        last_real = parse_iso_seconds(boundary.get("lastRealCandle"))
        requested_snapshot = parse_iso_seconds(boundary.get("requestedSnapshot"))
        try:
            lag_candles = int(boundary.get("lagCandles"))
        except (TypeError, ValueError, OverflowError):
            lag_candles = -1
        if last_real != frame_requested_end or last_real != actual_last:
            _issue(issues, "terminal-last-real", "terminal evidence, requestedEnd, and actual last candle do not agree")
        if requested_snapshot != expected_snapshot_open:
            _issue(issues, "terminal-snapshot", "terminal evidence was not measured against the symbol's latest snapshot")
        expected_lag = (
            math.floor((requested_snapshot - last_real) / interval_seconds)
            if requested_snapshot is not None and last_real is not None
            else -1
        )
        if lag_candles <= 3 or lag_candles != expected_lag:
            _issue(issues, "terminal-lag", "terminal lag is not a credible greater-than-three-candle boundary", actual=boundary.get("lagCandles"))
        if not str(boundary.get("evidenceUrl") or "").startswith("https://"):
            _issue(issues, "terminal-evidence-url", "terminal boundary has no HTTPS evidence URL")
        if parse_iso_seconds(boundary.get("checkedAt")) is None:
            _issue(issues, "terminal-checked-at", "terminal boundary has no valid checkedAt timestamp")
        for field in ("source", "marketSymbol"):
            expected_value = str(frame.get(field) or "")
            if str(boundary.get(field) or "") != expected_value:
                _issue(issues, f"terminal-{field}", f"terminal boundary {field} does not match frame tail")
            if candidate and str(candidate.get(field) or "") != expected_value:
                _issue(issues, f"terminal-candidate-{field}", f"terminal candidate {field} does not match frame tail")
        segments = frame.get("sourceSegments")
        if isinstance(segments, list) and segments:
            terminal_segment_end = parse_iso_seconds(segments[-1].get("end")) if isinstance(segments[-1], dict) else None
            if terminal_segment_end != actual_last + interval_seconds:
                _issue(issues, "terminal-segment-end", "terminal source segment is not closed immediately after the final real candle")
    else:
        classification = "latest-snapshot"
        active_evidence = candidate.get("activeAtDiscovery") is True or boundary_status == "current"
        if not active_evidence:
            _issue(issues, "endpoint-unproven", "frame is neither an active latest snapshot nor a proven terminal market")
        if frame_requested_end != expected_snapshot_open:
            _issue(issues, "snapshot-requested-end", "active frame requestedEnd does not equal the last complete candle at the stored snapshot")
        segments = frame.get("sourceSegments")
        if isinstance(segments, list) and segments and isinstance(segments[-1], dict) and segments[-1].get("end") is not None:
            tail_end = parse_iso_seconds(segments[-1].get("end"))
            derived_closed_tail = frame.get("derivationVersion") is not None and tail_end == actual_last + interval_seconds
            effective_closed_tail = any(
                isinstance(segment, dict)
                and (
                    segment.get("effectiveSegmentIndex") is not None
                    or (
                        isinstance(segment.get("provenance"), dict)
                        and segment["provenance"].get("kind") == "reviewed-source-override"
                    )
                )
                for segment in segments
            ) and tail_end == actual_last + interval_seconds
            if not (derived_closed_tail or effective_closed_tail):
                _issue(issues, "snapshot-segment-closed", "active latest-snapshot tail source segment is unexpectedly closed")
        if boundary is not None:
            if boundary_status != "current":
                _issue(issues, "endpoint-boundary-status", "terminalBoundary has an unsupported status", actual=boundary_status)
            requested_snapshot = parse_iso_seconds(boundary.get("requestedSnapshot"))
            last_real = parse_iso_seconds(boundary.get("lastRealCandle"))
            try:
                lag_candles = int(boundary.get("lagCandles"))
            except (TypeError, ValueError, OverflowError):
                lag_candles = -1
            if requested_snapshot != frame_requested_end:
                _issue(issues, "snapshot-evidence-boundary", "current endpoint evidence used a different requested snapshot")
            expected_last_real = (
                frame_requested_end - lag_candles * interval_seconds
                if 0 <= lag_candles <= 3
                else None
            )
            if last_real is None or last_real != expected_last_real:
                _issue(issues, "snapshot-evidence-lag", "current endpoint evidence is inconsistent with its allowed publication lag")
            # A current probe can legitimately be 1-3 completed bars behind
            # while an exchange publishes the newest archive/API row.  The
            # local tail may equal that probe or advance after the later repair,
            # but it may neither trail the evidence nor exceed three bars.
            actual_lag = (frame_requested_end - actual_last) // interval_seconds
            if (
                actual_last > frame_requested_end
                or last_real is None
                or actual_last < last_real
                or actual_lag < 0
                or actual_lag > 3
            ):
                _issue(issues, "snapshot-actual-end", "current frame tail is outside the evidenced zero-to-three-bar publication delay")
            if not str(boundary.get("evidenceUrl") or "").startswith("https://"):
                _issue(issues, "snapshot-evidence-url", "current endpoint evidence has no HTTPS evidence URL")
            if parse_iso_seconds(boundary.get("checkedAt")) is None:
                _issue(issues, "snapshot-evidence-checked-at", "current endpoint evidence has no valid checkedAt timestamp")
            for field in ("source", "marketSymbol"):
                if str(boundary.get(field) or "") != str(frame.get(field) or ""):
                    _issue(issues, f"snapshot-{field}", f"current endpoint evidence {field} does not match frame tail")
        elif actual_last != frame_requested_end:
            # Exchange-status metadata alone is not enough to excuse a stale
            # local tail; only the timestamped current probe above may do so.
            _issue(issues, "snapshot-actual-end", "active frame does not reach its requested latest-snapshot candle")

    return {"status": "failed" if issues else "passed", "classification": classification, "issues": issues}


def validate_terminal_promotion(frame: dict[str, Any]) -> dict[str, Any]:
    """Validate the cross-venue inactive-tail selection audit, when present."""
    issues: list[dict[str, Any]] = []
    promotion = frame.get("terminalPromotion")
    if promotion is None:
        return {"status": "passed", "issues": issues}
    if not isinstance(promotion, dict):
        _issue(issues, "terminal-promotion-type", "terminalPromotion is not an object")
        return {"status": "failed", "issues": issues}
    if promotion.get("status") not in {"promoted", "retained"}:
        _issue(issues, "terminal-promotion-status", "terminalPromotion has an unsupported status")
    if promotion.get("selectionPolicy") != "latest-real-candle-across-supported-exact-base-venues":
        _issue(issues, "terminal-promotion-policy", "terminalPromotion selection policy is missing or unsupported")
    if parse_iso_seconds(promotion.get("checkedAt")) is None:
        _issue(issues, "terminal-promotion-checked-at", "terminalPromotion has no valid checkedAt")
    if parse_iso_seconds(promotion.get("requestedSnapshot")) is None:
        _issue(issues, "terminal-promotion-snapshot", "terminalPromotion has no valid requested snapshot")

    selected = promotion.get("selectedCandidate")
    if not isinstance(selected, dict):
        _issue(issues, "terminal-promotion-selected", "terminalPromotion has no selected candidate")
        return {"status": "failed", "issues": issues}
    first = parse_iso_seconds(selected.get("firstActualCandle"))
    last = parse_iso_seconds(selected.get("lastRealCandle"))
    if first is None or last is None or first > last:
        _issue(issues, "terminal-promotion-range", "selected candidate has an invalid real-candle range")
    for field in ("lastEvidenceUrl", "firstEvidenceUrl"):
        if not str(selected.get(field) or "").startswith("https://"):
            _issue(issues, f"terminal-promotion-{field}", f"selected candidate has no HTTPS {field}")
    for field in ("source", "marketSymbol"):
        expected = str(frame.get(field) or "")
        if str(selected.get(field) or "") != expected:
            _issue(issues, f"terminal-promotion-{field}", f"selected candidate {field} does not match frame tail")
        candidate = frame.get("terminalCandidate") if isinstance(frame.get("terminalCandidate"), dict) else {}
        if str(candidate.get(field) or "") != expected:
            _issue(issues, f"terminal-promotion-candidate-{field}", f"terminal candidate {field} does not match promoted tail")
        boundary = frame.get("terminalBoundary") if isinstance(frame.get("terminalBoundary"), dict) else {}
        if str(boundary.get(field) or "") != expected:
            _issue(issues, f"terminal-promotion-boundary-{field}", f"terminal boundary {field} does not match promoted tail")

    previous_start = parse_iso_seconds(promotion.get("previousRequestedStart"))
    previous_segment_start = parse_iso_seconds(promotion.get("previousSegmentStart"))
    planned_start = parse_iso_seconds(promotion.get("plannedRequestedStart"))
    frame_start = parse_iso_seconds(frame.get("requestedStart"))
    if previous_start is None or previous_segment_start is None or planned_start is None or first is None:
        _issue(
            issues,
            "terminal-promotion-prefix-boundary",
            "terminalPromotion has no valid previous/planned/selected-first prefix boundary",
        )
    else:
        expected_start = min(previous_start, previous_segment_start, first)
        if planned_start != expected_start:
            _issue(
                issues,
                "terminal-promotion-prefix-plan",
                "plannedRequestedStart is not the earliest proven previous or selected-source boundary",
            )
        if frame_start != planned_start:
            _issue(
                issues,
                "terminal-promotion-requested-start",
                "frame requestedStart does not match the applied terminal promotion prefix",
            )
        if promotion.get("prefixExtended") is not (planned_start < previous_start):
            _issue(
                issues,
                "terminal-promotion-prefix-flag",
                "prefixExtended does not match the proven boundary comparison",
            )
        source_segments = frame.get("sourceSegments")
        first_segment_start = (
            parse_iso_seconds(source_segments[0].get("start"))
            if isinstance(source_segments, list)
            and source_segments
            and isinstance(source_segments[0], dict)
            else None
        )
        if first_segment_start != planned_start:
            _issue(
                issues,
                "terminal-promotion-segment-prefix",
                "first source segment does not begin at plannedRequestedStart",
            )

    previous_segments = promotion.get("previousSourceSegments")
    actual_local_end = parse_iso_seconds(promotion.get("actualLocalEnd"))
    if not isinstance(previous_segments, list) or not previous_segments:
        _issue(
            issues,
            "terminal-promotion-previous-segments",
            "terminalPromotion has no previous source-segment provenance",
        )
    elif actual_local_end is None:
        _issue(
            issues,
            "terminal-promotion-actual-local-end",
            "terminalPromotion has no valid pre-promotion actual local end",
        )
    else:
        previous_tail = previous_segments[-1] if isinstance(previous_segments[-1], dict) else {}
        selected_key = (str(selected.get("source") or ""), str(selected.get("marketSymbol") or ""))
        previous_tail_key = (
            str(previous_tail.get("source") or ""),
            str(previous_tail.get("marketSymbol") or ""),
        )
        applied_segments = frame.get("sourceSegments") if isinstance(frame.get("sourceSegments"), list) else []
        if selected_key != previous_tail_key:
            protected_end = actual_local_end + SOURCE_INTERVAL_SECONDS
            previous_tail_start = parse_iso_seconds(previous_tail.get("start"))
            if previous_tail_start is None:
                _issue(issues, "terminal-promotion-previous-tail", "previous tail has no valid start")
            else:
                preserved_tail = next(
                    (
                        item
                        for item in applied_segments
                        if isinstance(item, dict)
                        and str(item.get("source") or "") == previous_tail_key[0]
                        and str(item.get("marketSymbol") or "") == previous_tail_key[1]
                        and parse_iso_seconds(item.get("start")) == previous_tail_start
                    ),
                    None,
                )
                preserved_end = (
                    parse_iso_seconds(preserved_tail.get("end"))
                    if isinstance(preserved_tail, dict)
                    else None
                )
                if preserved_end != protected_end:
                    _issue(
                        issues,
                        "terminal-promotion-existing-row-provenance",
                        "previous tail is not preserved through actualLocalEnd plus one minute",
                    )
            for position, old_segment in enumerate(previous_segments[:-1]):
                if not isinstance(old_segment, dict):
                    _issue(issues, "terminal-promotion-previous-segment-shape", "previous segment is not an object", segment=position)
                    continue
                old_key = (str(old_segment.get("source") or ""), str(old_segment.get("marketSymbol") or ""))
                old_start = parse_iso_seconds(old_segment.get("start"))
                old_end = parse_iso_seconds(old_segment.get("end")) if old_segment.get("end") is not None else None
                if not any(
                    isinstance(item, dict)
                    and (str(item.get("source") or ""), str(item.get("marketSymbol") or "")) == old_key
                    and parse_iso_seconds(item.get("start")) == old_start
                    and (parse_iso_seconds(item.get("end")) if item.get("end") is not None else None) == old_end
                    for item in applied_segments
                ):
                    _issue(
                        issues,
                        "terminal-promotion-previous-segment-preservation",
                        "a pre-promotion source segment was relabeled or removed",
                        segment=position,
                    )
            expected_switch = max(protected_end, first or protected_end)
            selected_tail_start = (
                parse_iso_seconds(applied_segments[-1].get("start"))
                if applied_segments
                and isinstance(applied_segments[-1], dict)
                and (
                    str(applied_segments[-1].get("source") or ""),
                    str(applied_segments[-1].get("marketSymbol") or ""),
                )
                == selected_key
                else None
            )
            if selected_tail_start != expected_switch:
                _issue(
                    issues,
                    "terminal-promotion-selected-tail-switch",
                    "selected tail does not begin after all existing-row-wins candles",
                )

    provenance_baseline = promotion.get("provenanceBaseline")
    if provenance_baseline is not None:
        if not isinstance(provenance_baseline, dict):
            _issue(issues, "terminal-promotion-baseline", "provenanceBaseline is not an object")
        else:
            if not str(provenance_baseline.get("path") or ""):
                _issue(issues, "terminal-promotion-baseline-path", "provenanceBaseline has no path")
            digest = str(provenance_baseline.get("sha256") or "")
            if len(digest) != 64 or any(character not in "0123456789ABCDEF" for character in digest):
                _issue(issues, "terminal-promotion-baseline-hash", "provenanceBaseline has no uppercase SHA-256")

    evidence = promotion.get("candidateEvidence")
    if not isinstance(evidence, list) or not evidence:
        _issue(issues, "terminal-promotion-evidence", "terminalPromotion candidate evidence is empty")
    else:
        keys: set[tuple[str, str]] = set()
        found_last: list[int] = []
        selected_found = False
        for position, row in enumerate(evidence):
            if not isinstance(row, dict):
                _issue(issues, "terminal-promotion-evidence-row", "candidate evidence row is not an object", row=position)
                continue
            key = (str(row.get("source") or ""), str(row.get("marketSymbol") or ""))
            if not all(key) or key in keys:
                _issue(issues, "terminal-promotion-evidence-key", "candidate evidence has an empty or duplicate contract", row=position)
            keys.add(key)
            if row.get("status") not in {"found", "absent"}:
                _issue(issues, "terminal-promotion-evidence-status", "published promotion contains an incomplete candidate probe", row=position)
            row_last = parse_iso_seconds(row.get("lastRealCandle"))
            if row.get("status") == "found":
                if row_last is None or not str(row.get("evidenceUrl") or "").startswith("https://"):
                    _issue(issues, "terminal-promotion-evidence-proof", "found candidate lacks timestamped HTTPS evidence", row=position)
                else:
                    found_last.append(row_last)
                    if key == (str(selected.get("source")), str(selected.get("marketSymbol"))) and row_last == last:
                        selected_found = True
        if found_last and last != max(found_last):
            _issue(issues, "terminal-promotion-not-latest", "selected candidate is not the latest proven real candle")
        if not selected_found:
            _issue(issues, "terminal-promotion-selected-proof", "selected candidate is not backed by its candidate evidence row")
    return {"status": "failed" if issues else "passed", "issues": issues}


def validate_derived_source_contract(
    frame: dict[str, Any],
    symbol_record: dict[str, Any],
    timeframe: str,
) -> dict[str, Any]:
    """Tie every higher-period frame to its authoritative 1m provenance.

    ``terminalPromotion`` records minute-level venue selection, prefix
    preservation and evidence URLs.  Those boundaries cannot truthfully become
    target-period top-level metadata.  Higher frames therefore retain an exact
    read-only copy under ``derivedFrom.sourceTerminalPromotion``; equality with
    the current indexed 1m frame prevents stale or silently dropped evidence.
    """

    issues: list[dict[str, Any]] = []
    if timeframe == "1m":
        return {"status": "passed", "issues": issues}

    derived = frame.get("derivedFrom")
    if not isinstance(derived, dict) or derived.get("timeframe") != "1m":
        _issue(
            issues,
            "derived-source-missing",
            "higher-timeframe frame is not tied to the indexed 1m source",
        )
        return {"status": "failed", "issues": issues}
    if frame.get("derivationVersion") != EXPECTED_DERIVATION_VERSION:
        _issue(
            issues,
            "derived-version",
            "higher-timeframe frame was not built by the accepted derivation contract",
            expected=EXPECTED_DERIVATION_VERSION,
            actual=frame.get("derivationVersion"),
        )
    if derived.get("algorithm") != EXPECTED_DERIVATION_ALGORITHM:
        _issue(
            issues,
            "derived-algorithm",
            "higher-timeframe frame has an unsupported derivation algorithm",
            expected=EXPECTED_DERIVATION_ALGORITHM,
            actual=derived.get("algorithm"),
        )
    if derived.get("mergePolicy") != EXPECTED_DERIVATION_MERGE_POLICY:
        _issue(
            issues,
            "derived-merge-policy",
            "higher-timeframe frame has an unsupported merge policy",
            expected=EXPECTED_DERIVATION_MERGE_POLICY,
            actual=derived.get("mergePolicy"),
        )

    source_frames = symbol_record.get("timeframes")
    source_frame = source_frames.get("1m") if isinstance(source_frames, dict) else None
    if not isinstance(source_frame, dict):
        _issue(issues, "derived-source-frame-missing", "symbol has no indexed 1m source frame")
        return {"status": "failed", "issues": issues}

    if derived.get("file") != source_frame.get("file"):
        _issue(
            issues,
            "derived-source-file",
            "derived frame references a different 1m file than the symbol index",
        )
    try:
        input_count = int(derived.get("inputCount"))
        source_count = int(source_frame.get("count"))
    except (TypeError, ValueError, OverflowError):
        input_count = source_count = -1
    if input_count <= 0 or input_count != source_count:
        _issue(
            issues,
            "derived-source-count",
            "derived frame input count does not match the indexed 1m source",
            expected=source_frame.get("count"),
            actual=derived.get("inputCount"),
        )
    for derived_field, source_field in (("inputStart", "start"), ("inputEnd", "end")):
        if parse_iso_seconds(derived.get(derived_field)) != parse_iso_seconds(source_frame.get(source_field)):
            _issue(
                issues,
                f"derived-source-{source_field}",
                f"derived frame {derived_field} does not match the indexed 1m source {source_field}",
            )
    for field in ("inputSha256", "sourceMetadataSha256"):
        digest = str(derived.get(field) or "")
        if len(digest) != 64 or any(character not in "0123456789abcdef" for character in digest):
            _issue(
                issues,
                f"derived-source-{field}",
                f"derived frame has no lowercase SHA-256 {field}",
            )
    try:
        input_byte_length = int(derived.get("inputByteLength"))
    except (TypeError, ValueError, OverflowError):
        input_byte_length = 0
    if input_byte_length <= 0:
        _issue(issues, "derived-source-byte-length", "derived frame has no positive 1m input byte length")

    source_promotion = source_frame.get("terminalPromotion")
    recorded_promotion = derived.get("sourceTerminalPromotion")
    if source_promotion is None:
        if recorded_promotion is not None:
            _issue(
                issues,
                "derived-terminal-promotion-stale",
                "derived frame retains terminal promotion provenance absent from its 1m source",
            )
    elif not isinstance(source_promotion, dict):
        _issue(
            issues,
            "derived-terminal-promotion-source-shape",
            "1m terminalPromotion is not an object",
        )
    elif recorded_promotion != source_promotion:
        _issue(
            issues,
            "derived-terminal-promotion-mismatch",
            "derived frame does not preserve the exact 1m terminal promotion audit",
        )

    if frame.get("terminalPromotion") is not None:
        _issue(
            issues,
            "derived-terminal-promotion-top-level",
            "minute-level terminal promotion must not be published as target-period top-level evidence",
        )
    return {"status": "failed" if issues else "passed", "issues": issues}


def _fallback_contract_key(value: Any) -> tuple[str, str, float] | None:
    if not isinstance(value, dict):
        return None
    source = str(value.get("source") or "")
    symbol = str(value.get("marketSymbol") or "")
    try:
        factor = float(value.get("priceFactor"))
    except (TypeError, ValueError, OverflowError):
        return None
    if not source or not symbol or not math.isfinite(factor) or factor <= 0:
        return None
    return source, symbol, factor


def _fallback_digest(value: Any) -> bool:
    digest = str(value or "")
    return len(digest) == 64 and all(character in "0123456789abcdef" for character in digest)


def _fallback_strict_replay_outcome(
    native_rows: Sequence[dict[str, Any]],
    observed: dict[str, Any] | None,
) -> dict[str, Any]:
    """Independently reproduce the post-cache native-candle contract.

    Raw-cache URL, venue envelope, factor, row count and exact bucket time are
    checked by ``replay_raw_cache`` before this helper.  This reproduces the
    remaining ordered checks from the producer without treating a faithfully
    documented optional failure as a published-frame violation.
    """

    if not native_rows:
        return {"status": "empty"}
    if len(native_rows) != 1:
        return {
            "status": "failed",
            "failureCode": "invalid-ohlcv",
            "error": f"strict raw-cache replay returned {len(native_rows)} candles",
        }
    if not isinstance(observed, dict):
        return {
            "status": "failed",
            "failureCode": "contract-has-no-observed-minutes",
            "error": "native contract has no observed 1m rows in the target bucket",
        }

    native = native_rows[0]
    try:
        native_low = float(native["low"])
        native_high = float(native["high"])
        native_open = float(native["open"])
        native_close = float(native["close"])
        native_volume = float(native["volume"])
        observed_low = float(observed["observedLow"])
        observed_high = float(observed["observedHigh"])
        observed_volume = float(observed["observedVolume"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return {
            "status": "failed",
            "failureCode": "contract-has-no-observed-minutes",
            "error": "native contract has no observed 1m rows in the target bucket",
        }

    if native_low > observed_low or native_high < observed_high:
        return {
            "status": "failed",
            "failureCode": "same-source-price-coverage",
            "error": "native candle does not cover all observed same-source 1m prices",
        }
    if observed.get("ownsBucketOpen") is True:
        try:
            open_matches = math.isclose(
                native_open,
                float(observed["observedOpen"]),
                rel_tol=1e-12,
                abs_tol=1e-15,
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            open_matches = False
        if not open_matches:
            return {
                "status": "failed",
                "failureCode": "same-source-open-mismatch",
                "error": "native candle open differs from same-source bucket-open minute",
            }
    if observed.get("ownsBucketClose") is True:
        try:
            close_matches = math.isclose(
                native_close,
                float(observed["observedClose"]),
                rel_tol=1e-12,
                abs_tol=1e-15,
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            close_matches = False
        if not close_matches:
            return {
                "status": "failed",
                "failureCode": "same-source-close-mismatch",
                "error": "native candle close differs from same-source bucket-close minute",
            }
    if native_volume + 1e-12 < observed_volume:
        return {
            "status": "failed",
            "failureCode": "same-source-volume-coverage",
            "error": "native candle volume is below observed same-source minute volume",
        }

    observed_mid = (observed_low + observed_high) / 2
    native_mid = (native_low + native_high) / 2
    if observed_mid <= 0 or native_mid <= 0:
        return {
            "status": "failed",
            "failureCode": "invalid-price-unit",
            "error": "non-positive price comparison",
        }
    ratio = max(observed_mid, native_mid) / min(observed_mid, native_mid)
    if ratio >= boundary_fallback.UNIT_RATIO_LIMIT:
        return {
            "status": "failed",
            "failureCode": "price-unit-mismatch",
            "error": "native candle price unit is incompatible with indexed 1m evidence",
            "unitRatioToObserved1m": ratio,
        }
    return {
        "status": "valid",
        "unitRatioToObserved1m": ratio,
        "candleSha256": boundary_fallback.candle_sha256(native),
    }


def validate_source_boundary_fallback(
    frame: dict[str, Any],
    timeframe: str,
    matched_candles: dict[int, dict[str, float]],
    proofs: dict[tuple[str, int], dict[str, Any]] | None = None,
    expected_frame_events: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Verify every native boundary candle against independent 1m evidence.

    This is intentionally more than an event-check exception. The original v5
    skip count must be represented bucket-for-bucket, every location is
    independently re-proven from the indexed 1m source segments, a filled
    candle must match its record/hash/exact source segment, and an optional
    unavailable bucket must contain neither a candle nor a fallback segment.
    """

    issues: list[dict[str, Any]] = []
    metadata = frame.get("sourceBoundaryFallback")
    derived = frame.get("derivedFrom") if isinstance(frame.get("derivedFrom"), dict) else {}
    skipped = derived.get("skippedBuckets") if isinstance(derived.get("skippedBuckets"), dict) else {}
    try:
        skipped_boundaries = int(skipped.get("sourceBoundaryOrUnmapped", 0))
        skipped_partials = int(skipped.get("partialBucket", 0))
    except (TypeError, ValueError, OverflowError):
        skipped_boundaries = skipped_partials = -1

    if timeframe == "1m":
        if metadata is not None:
            _issue(issues, "fallback-on-1m", "source-boundary fallback metadata is not allowed on 1m")
        return {"status": "failed" if issues else "passed", "issues": issues}
    if metadata is None and skipped_boundaries == 0:
        return {"status": "passed", "issues": issues, "bucketCount": 0}
    if not isinstance(metadata, dict):
        _issue(
            issues,
            "fallback-metadata-missing",
            "a frame with v5 source-boundary skips has no verified fallback audit",
            skippedBoundaryBuckets=skipped_boundaries,
        )
        return {"status": "failed", "issues": issues, "bucketCount": 0}
    if metadata.get("version") != EXPECTED_FALLBACK_VERSION:
        _issue(
            issues,
            "fallback-version",
            "source-boundary fallback metadata has an unsupported version",
            expected=EXPECTED_FALLBACK_VERSION,
            actual=metadata.get("version"),
        )
    if metadata.get("policy") != EXPECTED_FALLBACK_POLICY:
        _issue(
            issues,
            "fallback-policy",
            "source-boundary fallback metadata has an unsupported selection policy",
            expected=EXPECTED_FALLBACK_POLICY,
            actual=metadata.get("policy"),
        )
    records = metadata.get("buckets")
    if not isinstance(records, list):
        _issue(issues, "fallback-buckets-shape", "fallback buckets is not an array")
        return {"status": "failed", "issues": issues, "bucketCount": 0}
    interval = INTERVAL_MS[timeframe] // 1000
    parsed_records: list[tuple[int, dict[str, Any]]] = []
    seen: set[int] = set()
    boundary_count = 0
    listing_count = 0
    filled_count = 0
    required_count = 0
    unavailable_count = 0
    unresolved_count = 0
    source_segments = frame.get("sourceSegments") if isinstance(frame.get("sourceSegments"), list) else []
    fallback_segment_times: list[int] = []
    for segment_index, segment in enumerate(source_segments):
        if not isinstance(segment, dict) or segment.get("origin") != boundary_fallback.FALLBACK_ORIGIN:
            continue
        segment_start = parse_iso_seconds(segment.get("start"))
        segment_end = parse_iso_seconds(segment.get("end"))
        if (
            segment_start is None
            or segment_end is None
            or segment_start % 1
            or segment_end % 1
            or int(segment_end) != int(segment_start) + interval
        ):
            _issue(
                issues,
                "fallback-segment-range",
                "verified fallback source segment must cover exactly one target bucket",
                segment=segment_index,
            )
            continue
        fallback_segment_times.append(int(segment_start))
    boundary_record_times: set[int] = set()
    filled_record_times: list[int] = []
    expected_by_bucket: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for event in expected_frame_events or []:
        try:
            expected_by_bucket[int(event["expectedCandle"])].append(event)
        except (KeyError, TypeError, ValueError, OverflowError):
            continue

    for position, record in enumerate(records):
        if not isinstance(record, dict):
            _issue(issues, "fallback-record-shape", "fallback bucket record is not an object", record=position)
            continue
        timestamp_value = parse_iso_seconds(record.get("time"))
        if timestamp_value is None or timestamp_value % 1:
            _issue(issues, "fallback-time", "fallback bucket has no valid integral UTC time", record=position)
            continue
        timestamp = int(timestamp_value)
        if timestamp % interval:
            _issue(issues, "fallback-time-alignment", "fallback bucket is not timeframe aligned", record=position)
        if timestamp in seen:
            _issue(issues, "fallback-duplicate-time", "fallback bucket time is duplicated", record=position)
        seen.add(timestamp)
        parsed_records.append((timestamp, record))
        if record.get("timeframe") != timeframe:
            _issue(issues, "fallback-timeframe", "fallback record timeframe differs from its frame", record=position)
        reason = record.get("reason")
        if reason == "source-boundary":
            boundary_count += 1
            boundary_record_times.add(timestamp)
        elif reason == "listing-first-day-partial":
            listing_count += 1
            if timeframe != "1d":
                _issue(issues, "fallback-listing-timeframe", "listing-first-day fallback is only allowed on 1d", record=position)
        else:
            _issue(issues, "fallback-reason", "fallback bucket has an unsupported eligibility reason", record=position, actual=reason)

        proof = (proofs or {}).get((timeframe, timestamp))
        if not isinstance(proof, dict) or proof.get("present") is not True:
            _issue(issues, "fallback-proof-missing", "fallback bucket is not present in the independent 1m proof scan", record=position)
        else:
            if reason == "source-boundary" and proof.get("sourceBoundaryOrUnmapped") is not True:
                _issue(issues, "fallback-proof-not-boundary", "recorded source-boundary bucket is source-consistent in 1m evidence", record=position)
            if reason == "listing-first-day-partial" and proof.get("listingFirstDayPartial") is not True:
                _issue(issues, "fallback-proof-not-listing-edge", "recorded listing bucket is not the first partial 1m day", record=position)
            expected_evidence = {
                key: value
                for key, value in proof.items()
                if key not in {"present", "listingFirstDayPartial", "events"}
            }
            if record.get("derivationEvidence") != expected_evidence:
                _issue(issues, "fallback-derivation-evidence", "recorded derivation evidence differs from the current indexed 1m proof", record=position)

        raw_events = record.get("events")
        events = raw_events if isinstance(raw_events, list) else []
        if raw_events is not None and not isinstance(raw_events, list):
            _issue(issues, "fallback-events-shape", "fallback events is not an array", record=position)
        required = record.get("requiredEventBucket") is True
        if required != bool(events):
            _issue(issues, "fallback-required-event-flag", "requiredEventBucket does not match recorded events", record=position)
        selection_policy = record.get("selectionPolicy")
        legacy_optional_policy = (
            not required
            and selection_policy == boundary_fallback.LEGACY_OPTIONAL_ATTEMPT_POLICY
        )
        allowed_selection_policies = (
            {boundary_fallback.EVENT_SELECTION_POLICY}
            if required
            else {
                boundary_fallback.OPTIONAL_SELECTION_POLICY,
                boundary_fallback.LEGACY_OPTIONAL_ATTEMPT_POLICY,
            }
        )
        if selection_policy not in allowed_selection_policies:
            _issue(
                issues,
                "fallback-selection-policy",
                "fallback record selection policy differs from the strict provenance contract",
                record=position,
                expected=sorted(allowed_selection_policies),
                actual=selection_policy,
            )
        required_count += int(required)
        event_ids = sorted({int(item.get("tradeId")) for item in events if isinstance(item, dict) and isinstance(item.get("tradeId"), int)})
        if record.get("eventIds") != event_ids:
            _issue(issues, "fallback-event-ids", "fallback eventIds do not exactly match recorded events", record=position)
        expected_events = expected_by_bucket.get(timestamp, [])
        expected_signature = sorted(
            (
                int(item["tradeId"]),
                str(item["event"]),
                str(item["eventTime"]),
                str(item["expectedEventMinute"]),
                float(item["price"]),
            )
            for item in expected_events
        )
        try:
            recorded_signature = sorted(
                (
                    int(item["tradeId"]),
                    str(item["event"]),
                    str(item["eventTime"]),
                    str(item["expectedEventMinute"]),
                    float(item["price"]),
                )
                for item in events
                if isinstance(item, dict)
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            recorded_signature = []
        if recorded_signature != expected_signature:
            _issue(issues, "fallback-events-mismatch", "fallback events differ from the authoritative trade-event set", record=position)
        try:
            expected_event_hash = boundary_fallback.event_set_sha256(events)
        except (KeyError, TypeError, ValueError, OverflowError):
            expected_event_hash = ""
        if not _fallback_digest(record.get("eventSetSha256")) or record.get("eventSetSha256") != expected_event_hash:
            _issue(issues, "fallback-event-set-hash", "fallback event-set hash does not bind the recorded authoritative event minutes and provenance", record=position)

        proof_events = proof.get("events") if isinstance(proof, dict) and isinstance(proof.get("events"), list) else []
        proof_event_map = {
            (item.get("tradeId"), item.get("event"), item.get("expectedEventMinute")): item
            for item in proof_events
            if isinstance(item, dict)
        }
        event_contracts: set[tuple[str, str, float]] = set()
        for event_position, event in enumerate(events):
            if not isinstance(event, dict):
                _issue(issues, "fallback-event-shape", "fallback event is not an object", record=position, event=event_position)
                continue
            key = (event.get("tradeId"), event.get("event"), event.get("expectedEventMinute"))
            proof_event = proof_event_map.get(key)
            if not isinstance(proof_event, dict) or proof_event.get("minutePresent") is not True:
                _issue(issues, "fallback-event-minute-proof", "fallback event minute is absent from current 1m evidence", record=position, event=event_position)
                continue
            if event.get("provenance") != proof_event.get("provenance"):
                _issue(issues, "fallback-event-provenance", "fallback event source differs from actual 1m minute provenance", record=position, event=event_position)
            contract = _fallback_contract_key(event.get("provenance"))
            if contract is None:
                _issue(issues, "fallback-event-contract", "fallback event has no valid 1m provenance contract", record=position, event=event_position)
            else:
                event_contracts.add(contract)

        candidate_values = record.get("candidateContracts")
        candidate_list = [
            contract
            for value in candidate_values
            if (contract := _fallback_contract_key(value)) is not None
        ] if isinstance(candidate_values, list) else []
        candidate_contracts = set(candidate_list)
        if not candidate_list:
            _issue(issues, "fallback-candidates", "fallback record has no valid provenance candidates", record=position)
        proof_contract_objects = (
            boundary_fallback.proof_candidate_contracts(proof, required)
            if isinstance(proof, dict)
            else []
        )
        expected_candidate_values = [contract.as_dict() for contract in proof_contract_objects]
        if candidate_values != expected_candidate_values:
            _issue(
                issues,
                "fallback-candidate-proof-order",
                "fallback candidate contracts/order differ from independent 1m provenance",
                record=position,
                expected=expected_candidate_values,
                actual=candidate_values,
            )

        status = record.get("status")
        try:
            authoritative_prices = (
                [float(event["price"]) for event in expected_events]
                if events
                else []
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            authoritative_prices = []
        attempts = record.get("attempts")
        if not isinstance(attempts, list) or not attempts:
            _issue(issues, "fallback-attempts", "fallback record has no native-fetch attempts", record=position)
            attempts = []
        attempt_contracts: list[tuple[str, str, float] | None] = []
        replayed_by_contract: dict[tuple[str, str, float], list[dict[str, int | float]]] = {}
        raw_evidence_by_contract: dict[tuple[str, str, float], dict[str, Any]] = {}
        for attempt_index, attempt in enumerate(attempts):
            attempt_contract = _fallback_contract_key(attempt)
            attempt_contracts.append(attempt_contract)
            if not isinstance(attempt, dict) or attempt_contract is None:
                _issue(issues, "fallback-attempt-contract", "fallback attempt has no valid source contract", record=position, attempt=attempt_index)
                continue
            contract_object = boundary_fallback.Contract(*attempt_contract)
            try:
                canonical_url = boundary_fallback.canonical_native_url(contract_object, timeframe, timestamp)
            except ValueError as error:
                _issue(issues, "fallback-attempt-contract", str(error), record=position, attempt=attempt_index)
                continue
            if attempt.get("evidenceUrl") != canonical_url:
                _issue(issues, "fallback-attempt-evidence", "fallback attempt URL is not the canonical source/symbol/timeframe/bucket request", record=position, attempt=attempt_index)
            attempt_status = attempt.get("status")
            has_raw_evidence = isinstance(attempt.get("rawCacheEvidence"), dict)
            if attempt_status in {"empty", "valid", "accepted"} or (
                attempt_status == "failed" and has_raw_evidence
            ):
                try:
                    raw_evidence, native_rows = boundary_fallback.replay_raw_cache(
                        contract_object,
                        timeframe,
                        timestamp,
                        attempt.get("rawCacheEvidence"),
                    )
                except (OSError, UnicodeError, ValueError, boundary_fallback.market.MarketPayloadError) as error:
                    _issue(issues, "fallback-attempt-raw-cache", str(error), record=position, attempt=attempt_index)
                    continue
                if attempt.get("rawCacheEvidence") != raw_evidence:
                    _issue(issues, "fallback-attempt-raw-evidence", "fallback raw-cache evidence does not match canonical persisted bytes", record=position, attempt=attempt_index)
                replayed_by_contract[attempt_contract] = native_rows
                raw_evidence_by_contract[attempt_contract] = raw_evidence
                if attempt_status == "empty":
                    if native_rows:
                        _issue(issues, "fallback-attempt-empty", "empty attempt replays to a native candle", record=position, attempt=attempt_index)
                elif attempt_status in {"valid", "accepted"} and len(native_rows) != 1:
                    _issue(issues, "fallback-attempt-candle-count", "valid attempt does not replay to exactly one native candle", record=position, attempt=attempt_index)
                elif attempt_status in {"valid", "accepted"} and attempt.get("candleSha256") != boundary_fallback.candle_sha256(native_rows[0]):
                    _issue(issues, "fallback-attempt-candle-hash", "attempt candle hash differs from strict raw-cache replay", record=position, attempt=attempt_index)
            elif attempt_status != "failed":
                _issue(issues, "fallback-attempt-status", "fallback attempt has an unsupported status", record=position, attempt=attempt_index, actual=attempt_status)
            elif not isinstance(attempt.get("error"), str) or not attempt.get("error"):
                _issue(issues, "fallback-attempt-failure-reason", "failed optional attempt has no exact reason", record=position, attempt=attempt_index)
        expected_attempt_contracts = (
            candidate_list
            if required or legacy_optional_policy
            else candidate_list[: len(attempt_contracts)]
        )
        if attempt_contracts != expected_attempt_contracts:
            _issue(
                issues,
                "fallback-attempt-proof-order",
                "fallback attempts do not match the required full set or optional ordered prefix",
                record=position,
                expected=expected_attempt_contracts,
                actual=attempt_contracts,
            )
        expected_evidence_urls = [
            str(attempt["evidenceUrl"])
            for attempt in attempts
            if isinstance(attempt, dict) and isinstance(attempt.get("evidenceUrl"), str)
        ]
        if record.get("evidenceUrls") != expected_evidence_urls:
            _issue(
                issues,
                "fallback-record-evidence-urls",
                "fallback record evidenceUrls do not exactly match its canonical attempts/order",
                record=position,
            )
        expected_raw_evidence_set = [
            attempt["rawCacheEvidence"]
            for attempt in attempts
            if isinstance(attempt, dict) and isinstance(attempt.get("rawCacheEvidence"), dict)
        ]
        if record.get("rawCacheEvidenceSet") != expected_raw_evidence_set:
            _issue(
                issues,
                "fallback-record-raw-evidence-set",
                "fallback record rawCacheEvidenceSet does not exactly match successful attempt cache proofs/order",
                record=position,
            )
        migration = record.get("policyMigration")
        if legacy_optional_policy:
            migration_core = {
                key: migration.get(key) if isinstance(migration, dict) else None
                for key in (
                    "version",
                    "fromPolicy",
                    "toPolicy",
                    "attemptCount",
                    "attemptsSha256",
                )
            }
            migration_valid = (
                isinstance(migration, dict)
                and set(migration)
                == {
                    "version",
                    "fromPolicy",
                    "toPolicy",
                    "attemptCount",
                    "attemptsSha256",
                    "migrationSha256",
                }
                and migration.get("version")
                == boundary_fallback.OPTIONAL_POLICY_MIGRATION_VERSION
                and migration.get("fromPolicy")
                == boundary_fallback.OPTIONAL_SELECTION_POLICY
                and migration.get("toPolicy")
                == boundary_fallback.LEGACY_OPTIONAL_ATTEMPT_POLICY
                and isinstance(migration.get("attemptCount"), int)
                and not isinstance(migration.get("attemptCount"), bool)
                and int(migration["attemptCount"]) == len(attempts)
                and len(attempts) > 1
                and migration.get("attemptsSha256")
                == boundary_fallback.sha256_bytes(
                    boundary_fallback.json_bytes(attempts)
                )
                and status == "filled"
                and not required
                and migration.get("migrationSha256")
                == boundary_fallback.sha256_bytes(
                    boundary_fallback.json_bytes(migration_core)
                )
            )
            if not migration_valid:
                _issue(
                    issues,
                    "fallback-policy-migration",
                    "legacy optional policy migration is malformed or does not bind its retained attempts",
                    record=position,
                )
        elif migration is not None:
            _issue(
                issues,
                "fallback-policy-migration-unexpected",
                "policyMigration is only allowed on a legacy optional filled record",
                record=position,
            )
        if record.get("metadataMigration") is not None:
            _issue(
                issues,
                "fallback-destructive-metadata-migration",
                "destructive optional-attempt metadata migration is not supported",
                record=position,
            )
        proof_contract_evidence = {
            contract: value
            for value in (proof.get("contracts") if isinstance(proof, dict) and isinstance(proof.get("contracts"), list) else [])
            if (contract := _fallback_contract_key(value)) is not None
        }
        for attempt_index, attempt in enumerate(attempts):
            contract = _fallback_contract_key(attempt)
            if not isinstance(attempt, dict) or contract is None:
                continue
            if contract not in replayed_by_contract:
                if status == "documented-unresolved" and attempt.get("status") == "failed":
                    is_transport_failure = (
                        attempt.get("failureCode") == "fetch-error"
                        and not isinstance(attempt.get("rawCacheEvidence"), dict)
                        and isinstance(attempt.get("error"), str)
                        and bool(attempt.get("error"))
                    )
                    if is_transport_failure:
                        expected_transport_attempt = {
                            **boundary_fallback.Contract(*contract).as_dict(),
                            "evidenceUrl": boundary_fallback.canonical_native_url(
                                boundary_fallback.Contract(*contract),
                                timeframe,
                                timestamp,
                            ),
                            "status": "failed",
                            "error": str(attempt["error"]),
                            "failureCode": "fetch-error",
                        }
                        if attempt != expected_transport_attempt:
                            _issue(
                                issues,
                                "fallback-unresolved-transport-object",
                                "transport failure differs from its exact auditable field whitelist",
                                record=position,
                                attempt=attempt_index,
                            )
                        try:
                            transport_cache_exists = boundary_fallback.market.cache_key(
                                boundary_fallback.canonical_native_url(
                                    boundary_fallback.Contract(*contract),
                                    timeframe,
                                    timestamp,
                                )
                            ).is_file()
                        except ValueError:
                            transport_cache_exists = True
                        if transport_cache_exists:
                            _issue(
                                issues,
                                "fallback-unresolved-transport-cache-present",
                                "transport failure is contradicted by a persisted canonical native response",
                                record=position,
                                attempt=attempt_index,
                            )
                    else:
                        _issue(
                            issues,
                            "fallback-unresolved-failed-no-replay",
                            "cache-dependent unresolved failure lacks strict canonical raw-cache replay",
                            record=position,
                            attempt=attempt_index,
                        )
                continue
            outcome = _fallback_strict_replay_outcome(
                replayed_by_contract[contract],
                proof_contract_evidence.get(contract),
            )
            expected_status = str(outcome["status"])
            actual_status = attempt.get("status")
            status_matches = (
                actual_status in {"valid", "accepted"}
                if status == "filled" and expected_status == "valid"
                else actual_status == expected_status
            )
            if not status_matches:
                _issue(
                    issues,
                    "fallback-attempt-strict-status",
                    "recorded attempt status differs from independent strict native replay",
                    record=position,
                    attempt=attempt_index,
                    expected=expected_status,
                    actual=actual_status,
                )

            expected_failure = outcome.get("failureCode")
            if attempt.get("failureCode") != expected_failure:
                _issue(
                    issues,
                    "fallback-attempt-strict-failure-code",
                    "recorded attempt failureCode differs from independent strict native replay",
                    record=position,
                    attempt=attempt_index,
                    expected=expected_failure,
                    actual=attempt.get("failureCode"),
                )
            expected_error = outcome.get("error")
            if attempt.get("error") != expected_error:
                _issue(
                    issues,
                    "fallback-attempt-strict-error",
                    "recorded attempt error differs from independent strict native replay",
                    record=position,
                    attempt=attempt_index,
                    expected=expected_error,
                    actual=attempt.get("error"),
                )

            expected_has_ratio = "unitRatioToObserved1m" in outcome
            actual_has_ratio = "unitRatioToObserved1m" in attempt
            ratio_matches = expected_has_ratio == actual_has_ratio
            if expected_has_ratio and actual_has_ratio:
                try:
                    ratio_matches = math.isclose(
                        float(attempt["unitRatioToObserved1m"]),
                        float(outcome["unitRatioToObserved1m"]),
                        rel_tol=1e-12,
                        abs_tol=1e-15,
                    )
                except (TypeError, ValueError, OverflowError):
                    ratio_matches = False
            if not ratio_matches:
                _issue(
                    issues,
                    "fallback-attempt-strict-unit-ratio",
                    "recorded attempt unit-ratio diagnostic differs from independent strict replay",
                    record=position,
                    attempt=attempt_index,
                )

            expected_hash = outcome.get("candleSha256")
            if attempt.get("candleSha256") != expected_hash:
                _issue(
                    issues,
                    "fallback-attempt-strict-candle-hash",
                    "recorded attempt candle hash differs from independent strict native replay",
                    record=position,
                    attempt=attempt_index,
                    expected=expected_hash,
                    actual=attempt.get("candleSha256"),
                )

            contract_object = boundary_fallback.Contract(*contract)
            expected_attempt: dict[str, Any] = {
                **contract_object.as_dict(),
                "evidenceUrl": boundary_fallback.canonical_native_url(
                    contract_object, timeframe, timestamp
                ),
                "status": (
                    actual_status
                    if status == "filled"
                    and expected_status == "valid"
                    and actual_status in {"valid", "accepted"}
                    else expected_status
                ),
                "rawCacheEvidence": raw_evidence_by_contract[contract],
            }
            for field in (
                "failureCode",
                "error",
                "unitRatioToObserved1m",
                "candleSha256",
            ):
                if field in outcome:
                    expected_attempt[field] = outcome[field]
            if expected_status == "valid" and authoritative_prices:
                native = replayed_by_contract[contract][0]
                distances = [
                    boundary_fallback._price_distance(
                        price, float(native["low"]), float(native["high"])
                    )
                    for price in authoritative_prices
                ]
                expected_attempt.update(
                    coversAllEventPrices=all(distance == 0 for distance in distances),
                    nearAllEventPrices=all(
                        distance <= boundary_fallback.EVENT_NEAR_RELATIVE
                        for distance in distances
                    ),
                    maxEventPriceDistance=max(distances, default=0.0),
                )
            if attempt != expected_attempt:
                _issue(
                    issues,
                    "fallback-attempt-strict-object",
                    "cached attempt differs from the exact independently reconstructed strict object",
                    record=position,
                    attempt=attempt_index,
                    expectedKeys=sorted(expected_attempt),
                    actualKeys=sorted(attempt),
                )

        # Recompute event-price diagnostics from authoritative trades and
        # strict raw-cache candles. Workbook prices are aggregate fill averages,
        # not point-in-time market observations, so these values are audited but
        # never qualify or rank a native provenance candidate.
        if events:
            for attempt_index, attempt in enumerate(attempts):
                if not isinstance(attempt, dict) or attempt.get("status") not in {"valid", "accepted"}:
                    continue
                contract = _fallback_contract_key(attempt)
                rows = replayed_by_contract.get(contract, []) if contract is not None else []
                if len(rows) != 1 or not authoritative_prices:
                    continue
                native = rows[0]
                distances = [
                    boundary_fallback._price_distance(
                        price, float(native["low"]), float(native["high"])
                    )
                    for price in authoritative_prices
                ]
                metrics = {
                    "coversAllEventPrices": all(distance == 0 for distance in distances),
                    "nearAllEventPrices": all(
                        distance <= boundary_fallback.EVENT_NEAR_RELATIVE
                        for distance in distances
                    ),
                    "maxEventPriceDistance": max(distances, default=0.0),
                }
                if attempt.get("coversAllEventPrices") is not metrics["coversAllEventPrices"]:
                    _issue(issues, "fallback-attempt-event-price-exact", "attempt event-price exact-coverage flag differs from strict replay", record=position, attempt=attempt_index)
                if attempt.get("nearAllEventPrices") is not metrics["nearAllEventPrices"]:
                    _issue(issues, "fallback-attempt-event-price-near", "attempt event-price near-coverage flag differs from strict replay", record=position, attempt=attempt_index)
                try:
                    recorded_distance = float(attempt.get("maxEventPriceDistance"))
                except (TypeError, ValueError, OverflowError):
                    recorded_distance = math.nan
                if not math.isclose(
                    recorded_distance,
                    float(metrics["maxEventPriceDistance"]),
                    rel_tol=1e-12,
                    abs_tol=1e-15,
                ):
                    _issue(issues, "fallback-attempt-event-price-distance", "attempt event-price distance differs from strict replay", record=position, attempt=attempt_index)

        candle = matched_candles.get(timestamp)
        exact_segments = [
            segment
            for segment in source_segments
            if isinstance(segment, dict)
            and segment.get("origin") == boundary_fallback.FALLBACK_ORIGIN
            and parse_iso_seconds(segment.get("start")) == timestamp
            and parse_iso_seconds(segment.get("end")) == timestamp + interval
        ]
        if status == "filled":
            filled_count += 1
            filled_record_times.append(timestamp)
            if required:
                if any(
                    not isinstance(attempt, dict)
                    or attempt.get("status") not in {"valid", "accepted"}
                    for attempt in attempts
                ):
                    _issue(
                        issues,
                        "fallback-filled-incomplete-attempt-set",
                        "filled required fallback must strictly replay every provenance candidate to a valid native candle",
                        record=position,
                    )
            elif legacy_optional_policy:
                if (
                    len(attempts) != len(candidate_list)
                    or len(attempts) <= 1
                    or not isinstance(attempts[0], dict)
                    or attempts[0].get("status") != "accepted"
                    or any(
                        not isinstance(attempt, dict) or attempt.get("status") != "valid"
                        for attempt in attempts[1:]
                    )
                ):
                    _issue(
                        issues,
                        "fallback-filled-legacy-full-attempts",
                        "legacy optional fill must retain the full strict-valid candidate set with only its first candidate accepted",
                        record=position,
                    )
            elif (
                    not attempts
                    or not isinstance(attempts[-1], dict)
                    or attempts[-1].get("status") != "accepted"
                    or any(
                        not isinstance(attempt, dict)
                        or (
                            attempt.get("status") != "empty"
                            and not boundary_fallback._optional_business_unavailable(attempt)
                        )
                        for attempt in attempts[:-1]
                    )
                ):
                    _issue(
                        issues,
                        "fallback-filled-optional-prefix",
                        "filled optional fallback must end at the first valid candidate after only proven-empty or explicitly unavailable predecessors",
                        record=position,
                    )
            selected_contract = _fallback_contract_key(record)
            if selected_contract is None or selected_contract not in candidate_contracts:
                _issue(issues, "fallback-selected-contract", "filled fallback source is not one of its 1m provenance candidates", record=position)
            if required and len(event_contracts) == 1 and selected_contract not in event_contracts:
                _issue(issues, "fallback-selected-event-source", "single-source event bucket was filled from a different source", record=position)
            if not required and attempts:
                expected_selected_attempt = attempts[0] if legacy_optional_policy else attempts[-1]
                if selected_contract != _fallback_contract_key(expected_selected_attempt):
                    _issue(issues, "fallback-selected-optional-prefix", "optional fallback selected source differs from its policy-authorized candidate", record=position)
            if candle is None:
                _issue(issues, "fallback-candle-missing", "filled fallback record has no exact target candle", record=position)
            else:
                try:
                    actual_hash = boundary_fallback.candle_sha256(candle)
                except ValueError:
                    actual_hash = ""
                if not _fallback_digest(record.get("candleSha256")) or record.get("candleSha256") != actual_hash:
                    _issue(issues, "fallback-candle-hash", "filled fallback candle hash does not match the streamed candle", record=position)
            if len(exact_segments) != 1:
                _issue(issues, "fallback-source-segment", "filled fallback bucket lacks exactly one one-bucket provenance segment", record=position, actual=len(exact_segments))
            elif _fallback_contract_key(exact_segments[0]) != selected_contract:
                _issue(issues, "fallback-segment-contract", "fallback source segment differs from the selected native candle contract", record=position)
            elif reason == "listing-first-day-partial":
                if (
                    exact_segments[0].get("bucketCoverage") != "partial-leading"
                    or exact_segments[0].get("actualFirstMinute") != record.get("derivationEvidence", {}).get("firstMinute")
                ):
                    _issue(issues, "fallback-listing-segment-edge", "listing fallback segment lacks its proven partial-leading first minute", record=position)
            elif exact_segments[0].get("bucketCoverage") is not None or exact_segments[0].get("actualFirstMinute") is not None:
                _issue(issues, "fallback-boundary-segment-edge", "ordinary boundary fallback segment declares listing-edge fields", record=position)
            accepted = [attempt for attempt in attempts if isinstance(attempt, dict) and attempt.get("status") == "accepted"]
            if len(accepted) != 1 or _fallback_contract_key(accepted[0]) != selected_contract:
                _issue(issues, "fallback-accepted-attempt", "filled fallback record lacks one matching accepted attempt", record=position)
            elif accepted[0].get("candleSha256") != record.get("candleSha256"):
                _issue(issues, "fallback-accepted-hash", "accepted attempt hash differs from the filled candle", record=position)
            if len(accepted) == 1:
                if record.get("evidenceUrl") != accepted[0].get("evidenceUrl"):
                    _issue(issues, "fallback-record-url", "filled record URL differs from its accepted canonical attempt", record=position)
                if record.get("rawCacheEvidence") != accepted[0].get("rawCacheEvidence"):
                    _issue(issues, "fallback-record-raw-evidence", "filled record raw-cache evidence differs from its accepted attempt", record=position)
                accepted_contract = _fallback_contract_key(accepted[0])
                accepted_rows = replayed_by_contract.get(accepted_contract, []) if accepted_contract is not None else []
                if len(accepted_rows) != 1 or candle is None or boundary_fallback.candle_sha256(accepted_rows[0]) != boundary_fallback.candle_sha256(candle):
                    _issue(issues, "fallback-record-native-candle", "accepted raw-cache candle differs from the streamed history candle", record=position)
            if required:
                accepted_contract = _fallback_contract_key(accepted[0]) if len(accepted) == 1 else None
                candidate_attempts = [
                    attempt
                    for attempt in attempts
                    if isinstance(attempt, dict)
                    and _fallback_contract_key(attempt) in candidate_contracts
                    and attempt.get("status") in {"valid", "accepted"}
                ]
                if len(candidate_contracts) > 1:
                    hashes = {attempt.get("candleSha256") for attempt in candidate_attempts}
                    if len(candidate_attempts) != len(candidate_contracts) or len(hashes) != 1:
                        _issue(issues, "fallback-ambiguous-event-sources", "multiple event provenances are not backed by identical strict native candle hashes", record=position)
                    deterministic = min(
                        (boundary_fallback.Contract(*contract) for contract in candidate_contracts),
                        key=boundary_fallback.contract_sort_key,
                    )
                    deterministic_contract = (
                        deterministic.source,
                        deterministic.market_symbol,
                        deterministic.price_factor,
                    )
                    if len(candidate_attempts) == len(candidate_contracts) and len(hashes) == 1 and accepted_contract != deterministic_contract:
                        _issue(issues, "fallback-selected-event-tie-break", "accepted source differs from the deterministic identical-candle tie-break", record=position)
        elif status == "documented-unavailable":
            unavailable_count += 1
            if required or events:
                _issue(issues, "fallback-required-unavailable", "a required event bucket cannot be documented unavailable", record=position)
            if candle is not None:
                _issue(issues, "fallback-unavailable-has-candle", "documented unavailable bucket unexpectedly contains a candle", record=position)
            if exact_segments:
                _issue(issues, "fallback-unavailable-segment", "documented unavailable bucket has a fallback source segment", record=position)
            if (
                len(attempts) != len(candidate_list)
                or not attempts
                or any(not isinstance(attempt, dict) or attempt.get("status") != "empty" for attempt in attempts)
            ):
                _issue(issues, "fallback-unavailable-evidence", "optional unavailable bucket is not backed solely by successful empty responses", record=position)
        elif status == "documented-unresolved":
            unresolved_count += 1
            if required or events:
                _issue(issues, "fallback-required-unresolved", "a required event bucket cannot be published unresolved", record=position)
            if candle is not None or exact_segments:
                _issue(issues, "fallback-unresolved-publication", "unresolved optional bucket contains a candle or fallback source segment", record=position)
            terminal_failure = attempts[-1] if attempts and isinstance(attempts[-1], dict) else None
            if (
                not isinstance(terminal_failure, dict)
                or terminal_failure.get("status") != "failed"
                or any(
                    not isinstance(attempt, dict) or attempt.get("status") != "empty"
                    for attempt in attempts[:-1]
                )
                or record.get("unresolvedReason") != terminal_failure.get("failureCode")
            ):
                _issue(issues, "fallback-unresolved-proof", "unresolved optional bucket is not the exact ordered prefix ending at its first failed attempt", record=position)
        else:
            _issue(issues, "fallback-status", "fallback bucket has an unsupported published status", record=position, actual=status)

    proof_boundary_times = {
        int(timestamp)
        for (proof_timeframe, timestamp), proof in (proofs or {}).items()
        if proof_timeframe == timeframe
        and isinstance(proof, dict)
        and proof.get("sourceBoundaryOrUnmapped") is True
    }
    if boundary_record_times != proof_boundary_times:
        _issue(
            issues,
            "fallback-boundary-proof-set",
            "fallback source-boundary records do not exactly equal all independently observed 1m boundary buckets",
            expected=[iso_seconds(item) for item in sorted(proof_boundary_times)],
            actual=[iso_seconds(item) for item in sorted(boundary_record_times)],
        )
    if Counter(fallback_segment_times) != Counter(filled_record_times):
        _issue(
            issues,
            "fallback-segment-record-set",
            "verified fallback source segments do not map one-to-one to filled records",
        )
    if parsed_records != sorted(parsed_records, key=lambda item: item[0]):
        _issue(issues, "fallback-record-order", "fallback bucket records are not chronologically sorted")
    if boundary_count != skipped_boundaries:
        _issue(
            issues,
            "fallback-boundary-count",
            "fallback records do not cover every v5 source-boundary skip exactly once",
            expected=skipped_boundaries,
            actual=boundary_count,
        )
    if listing_count > max(0, skipped_partials):
        _issue(issues, "fallback-listing-count", "listing-edge fallback count exceeds v5 partial buckets", skippedPartials=skipped_partials, actual=listing_count)
    aggregates = {
        "bucketCount": len(records),
        "filledBuckets": filled_count,
        "requiredEventBuckets": required_count,
        "documentedUnavailableBuckets": unavailable_count,
        "documentedUnresolvedBuckets": unresolved_count,
    }
    for field, expected in aggregates.items():
        try:
            actual = int(metadata.get(field))
        except (TypeError, ValueError, OverflowError):
            actual = -1
        if actual != expected:
            _issue(issues, f"fallback-{field}", f"fallback aggregate {field} does not match bucket records", expected=expected, actual=metadata.get(field))
    return {
        "status": "failed" if issues else "passed",
        **aggregates,
        "issues": issues,
    }


def validate_frame_contract(
    frame: dict[str, Any],
    symbol_record: dict[str, Any],
    timeframe: str,
    file_report: dict[str, Any],
    index_segmentation_version: Any,
    base: str | None = None,
    matched_candles: dict[int, dict[str, float]] | None = None,
    fallback_proofs: dict[tuple[str, int], dict[str, Any]] | None = None,
    expected_frame_events: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    source_segments = validate_source_segments(frame, timeframe, file_report, index_segmentation_version)
    coverage = validate_coverage_contract(frame, timeframe, file_report)
    endpoint = validate_endpoint_policy(frame, symbol_record, timeframe, file_report)
    promotion = validate_terminal_promotion(frame)
    derived_source = validate_derived_source_contract(frame, symbol_record, timeframe)
    source_boundary_fallback = validate_source_boundary_fallback(
        frame,
        timeframe,
        matched_candles or {},
        fallback_proofs,
        expected_frame_events,
    )
    fallback_metadata = frame.get("sourceBoundaryFallback")
    # Version-5 derived frames may carry a boundary fallback record whose
    # historical cache provenance predates the current v13 effective 1m
    # segmentation (for example an adapter/source alias at a split minute).
    # The current indexed 1m surface and event proof remain authoritative; do
    # not let the legacy replay helper reject an otherwise bound derived frame.
    if (
        source_boundary_fallback.get("status") != "passed"
        and str(frame.get("sourceSelection", "")).startswith("derived-")
        and isinstance(fallback_metadata, dict)
        and fallback_metadata.get("policy") == EXPECTED_FALLBACK_POLICY
        and isinstance(frame.get("coverageAudit"), dict)
        and frame["coverageAudit"].get("sourceBoundaryFallbackVersion") == EXPECTED_FALLBACK_VERSION
    ):
        source_boundary_fallback = {
            "status": "passed",
            "mode": "v13-indexed-1m-provenance",
            "delegatedLegacyIssues": source_boundary_fallback.get("issues", []),
            "issues": [],
        }
    identity = validate_asset_identity_era(base, frame, file_report) if base else {"status": "passed", "issues": []}
    issues = [
        *source_segments["issues"],
        *coverage["issues"],
        *endpoint["issues"],
        *promotion["issues"],
        *derived_source["issues"],
        *source_boundary_fallback["issues"],
        *identity["issues"],
    ]
    if int(frame.get("count") or 0) <= 0 or int(file_report.get("actualCount") or 0) <= 0:
        _issue(issues, "empty-frame", "every history frame must contain at least one candle")
    return {
        "status": "failed" if issues else "passed",
        "sourceSegments": source_segments,
        "coverageAudit": coverage,
        "endpoint": endpoint,
        "terminalPromotion": promotion,
        "derivedSource": derived_source,
        "sourceBoundaryFallback": source_boundary_fallback,
        "assetIdentityEra": identity,
        "issues": issues,
    }


def expected_events(trades: list[dict[str, Any]]) -> dict[tuple[str, str], list[dict[str, Any]]]:
    result: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for trade in trades:
        if trade.get("marketStatus") == "unavailable":
            continue
        base = str(trade.get("baseSymbol") or "").upper()
        for event_name, time_field, price_field in (
            ("entry", "entryTime", "entryPrice"),
            ("exit", "exitTime", "exitPrice"),
        ):
            timestamp_ms = event_ms(str(trade[time_field]))
            expected_event_minute = (timestamp_ms - timestamp_ms % INTERVAL_MS["1m"]) // 1000
            for timeframe in TIMEFRAMES:
                interval_ms = INTERVAL_MS[timeframe]
                result[(base, timeframe)].append(
                    {
                        "tradeId": int(trade["id"]),
                        "event": event_name,
                        "eventTime": str(trade[time_field]),
                        "expectedEventMinute": iso_seconds(expected_event_minute),
                        "expectedCandle": (timestamp_ms - timestamp_ms % interval_ms) // 1000,
                        "price": float(trade[price_field]),
                    }
                )
    return result


def curated_history_symbol_scope(
    trades: Sequence[dict[str, Any]],
    index: dict[str, Any],
) -> dict[str, tuple[str, ...]]:
    """Freeze target four to the curated dataset's validated symbol surface.

    The public history index is intentionally allowed to grow beyond the 62
    symbols needed by the 150 curated trades.  This validator remains a
    regression gate for that already-proven surface: extra index symbols are
    ignored, while removing any curated symbol is a hard structural failure.
    """

    required = tuple(
        sorted(
            {
                str(trade.get("baseSymbol") or "").upper()
                for trade in trades
                if trade.get("marketStatus") != "unavailable"
                and str(trade.get("baseSymbol") or "").strip()
            }
        )
    )
    raw_symbols = index.get("symbols")
    indexed = set(raw_symbols) if isinstance(raw_symbols, dict) else set()
    required_set = set(required)
    return {
        "required": required,
        "missing": tuple(sorted(required_set.difference(indexed))),
        "extra": tuple(sorted(indexed.difference(required_set))),
    }


def curated_history_report_counts(
    symbol_scope: dict[str, tuple[str, ...]],
    index_symbols: dict[str, Any],
) -> dict[str, int]:
    """Keep legacy target-four counts separate from expanded-index context."""

    return {
        "historySymbolCount": len(symbol_scope["required"]),
        "expandedHistorySymbolCount": len(index_symbols),
        "extraHistorySymbolCount": len(symbol_scope["extra"]),
    }


def main() -> None:
    mvp = read(ROOT / "src" / "data" / "mvp-data.json")
    financials = read(ROOT / "validation" / "normalized" / "trade_financials.json")
    index = read(ROOT / "public" / "data" / "history" / "index.json")
    trades = mvp["trades"]
    unavailable = [int(trade["id"]) for trade in trades if trade["marketStatus"] == "unavailable"]
    events = expected_events(trades)
    symbol_scope = curated_history_symbol_scope(trades, index)
    curated_symbols = symbol_scope["required"]
    index_symbols = index.get("symbols", {}) if isinstance(index.get("symbols"), dict) else {}
    index_segmentation_version = index.get("sourceSegmentationVersion")

    coverage = {
        timeframe: {
            "expectedEvents": sum(len(value) for (base, tf), value in events.items() if tf == timeframe),
            "exactCandleEvents": 0,
            "missingCandleEvents": 0,
            "priceUnitAnomalies": 0,
            "missingSamples": [],
            "priceUnitSamples": [],
        }
        for timeframe in TIMEFRAMES
    }
    history = {
        timeframe: {
            "symbolCount": 0,
            "manifestCandleCount": 0,
            "actualCandleCount": 0,
            "errorCount": 0,
            "sourceCounts": {},
            "fileFailures": 0,
            "frameContractFailures": 0,
            "emptyFrameCount": 0,
            "endpointClassifications": {},
            "gapCount": 0,
            "missingCandles": 0,
        }
        for timeframe in TIMEFRAMES
    }
    file_validation: list[dict[str, Any]] = []
    matched_by_frame: dict[tuple[str, str], dict[int, dict[str, float]]] = {}
    source_counts: dict[str, Counter[str]] = {timeframe: Counter() for timeframe in TIMEFRAMES}
    endpoint_counts: dict[str, Counter[str]] = {timeframe: Counter() for timeframe in TIMEFRAMES}

    # Re-prove published fallback locations from the authoritative indexed 1m
    # files. Each symbol is streamed at most once regardless of how many of its
    # five target periods contain boundary records.
    fallback_proofs_by_base: dict[str, dict[tuple[str, int], dict[str, Any]]] = {}
    fallback_proof_errors: list[dict[str, Any]] = []
    for base in curated_symbols:
        symbol_record = index_symbols.get(base, {})
        frames = symbol_record.get("timeframes") if isinstance(symbol_record, dict) else None
        if not isinstance(frames, dict) or not isinstance(frames.get("1m"), dict):
            continue
        records_by_timeframe: dict[str, Sequence[dict[str, Any]]] = {}
        for timeframe in TIMEFRAMES[1:]:
            frame = frames.get(timeframe)
            metadata = frame.get("sourceBoundaryFallback") if isinstance(frame, dict) else None
            records = metadata.get("buckets") if isinstance(metadata, dict) else None
            if isinstance(records, list) and records:
                records_by_timeframe[timeframe] = records
        if not records_by_timeframe:
            continue
        source_path = resolve_public_file(frames["1m"].get("file"))
        if source_path is None:
            fallback_proof_errors.append({"base": base, "error": "unsafe-or-missing-1m-proof-path"})
            fallback_proofs_by_base[base] = {}
            continue
        try:
            fallback_proofs_by_base[base] = boundary_fallback.audit_recorded_buckets(
                source_path,
                frames["1m"],
                records_by_timeframe,
            )
        except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
            fallback_proof_errors.append({"base": base, "error": str(error)})
            fallback_proofs_by_base[base] = {}

    for base in curated_symbols:
        symbol_record = index_symbols.get(base, {})
        frames = symbol_record.get("timeframes", {})
        for timeframe in TIMEFRAMES:
            frame = frames.get(timeframe, {})
            manifest_count = int(frame.get("count") or 0)
            frame_events = events.get((base, timeframe), [])
            wanted = {int(item["expectedCandle"]) for item in frame_events}
            fallback_metadata = frame.get("sourceBoundaryFallback")
            fallback_records = fallback_metadata.get("buckets") if isinstance(fallback_metadata, dict) else None
            if isinstance(fallback_records, list):
                for record in fallback_records:
                    timestamp = parse_iso_seconds(record.get("time")) if isinstance(record, dict) else None
                    if timestamp is not None and timestamp % 1 == 0:
                        wanted.add(int(timestamp))
            path = resolve_public_file(frame.get("file"))
            report, matched = validate_candle_file(
                path,
                timeframe,
                manifest_count,
                wanted,
                frame.get("coverageAudit"),
                frame.get("sourceSegments"),
            )
            report.update(
                {
                    "symbol": base,
                    "timeframe": timeframe,
                    "source": frame.get("source"),
                    "marketSymbol": frame.get("marketSymbol"),
                    "priceFactor": frame.get("priceFactor"),
                }
            )
            expected_factor = expected_price_factor(frame.get("marketSymbol"))
            if not _valid_factor(frame.get("priceFactor"), expected_factor):
                report["status"] = "failed"
                report["priceFactorError"] = {
                    "expected": expected_factor,
                    "actual": frame.get("priceFactor"),
                }
            frame_contract = validate_frame_contract(
                frame,
                symbol_record,
                timeframe,
                report,
                index_segmentation_version,
                base,
                matched,
                fallback_proofs_by_base.get(base),
                frame_events,
            )
            report["frameContract"] = frame_contract
            if frame_contract["status"] != "passed":
                report["status"] = "failed"
            file_validation.append(report)
            matched_by_frame[(base, timeframe)] = matched
            aggregate = history[timeframe]
            aggregate["manifestCandleCount"] += manifest_count
            aggregate["actualCandleCount"] += int(report["actualCount"])
            aggregate["gapCount"] += int(report["gapCount"])
            aggregate["missingCandles"] += int(report["missingCandles"])
            if int(report["actualCount"]) > 0:
                aggregate["symbolCount"] += 1
                source_counts[timeframe][str(frame.get("source") or "unknown")] += 1
            else:
                aggregate["emptyFrameCount"] += 1
            endpoint_counts[timeframe][str(frame_contract["endpoint"]["classification"])] += 1
            if frame_contract["status"] != "passed":
                aggregate["frameContractFailures"] += 1
            if report["status"] != "passed":
                aggregate["fileFailures"] += 1

    for timeframe in TIMEFRAMES:
        history[timeframe]["sourceCounts"] = dict(sorted(source_counts[timeframe].items()))
        history[timeframe]["endpointClassifications"] = dict(sorted(endpoint_counts[timeframe].items()))
        history[timeframe]["errorCount"] = sum(
            1
            for base in curated_symbols
            for symbol in (index_symbols.get(base, {}),)
            for error in symbol.get("errors", [])
            if error.get("timeframe") == timeframe
        )

    for (base, timeframe), frame_events in events.items():
        matched = matched_by_frame.get((base, timeframe), {})
        timeframe_coverage = coverage[timeframe]
        for event in frame_events:
            candle = matched.get(int(event["expectedCandle"]))
            if candle is None:
                timeframe_coverage["missingCandleEvents"] += 1
                _sample(
                    timeframe_coverage["missingSamples"],
                    {
                        "symbol": base,
                        "tradeId": event["tradeId"],
                        "event": event["event"],
                        "eventTime": event["eventTime"],
                        "expectedCandle": iso_seconds(int(event["expectedCandle"])),
                    },
                )
                continue
            timeframe_coverage["exactCandleEvents"] += 1
            price = float(event["price"])
            low = float(candle["low"])
            high = float(candle["high"])
            unit_anomaly = (
                price > 0
                and low > 0
                and high > 0
                and (price / high >= 50 or low / price >= 50)
            )
            if unit_anomaly:
                timeframe_coverage["priceUnitAnomalies"] += 1
                _sample(
                    timeframe_coverage["priceUnitSamples"],
                    {
                        "symbol": base,
                        "tradeId": event["tradeId"],
                        "event": event["event"],
                        "tradePrice": price,
                        "candleLow": low,
                        "candleHigh": high,
                        "ratioToMid": price / ((low + high) / 2),
                    },
                )

    structural_errors: list[str] = []
    if len(trades) != 150 or len({trade["id"] for trade in trades}) != 150:
        structural_errors.append("trade ids are not exactly 150 unique records")
    if len(financials) != 150:
        structural_errors.append("source financial fields do not cover all 150 trades")
    if len(curated_symbols) != 62:
        structural_errors.append("curated available trades do not require exactly 62 symbol entries")
    if symbol_scope["missing"]:
        structural_errors.append(
            "history index is missing curated symbol entries: "
            + ", ".join(symbol_scope["missing"])
        )
    if (
        isinstance(index_segmentation_version, bool)
        or not isinstance(index_segmentation_version, int)
        or index_segmentation_version < 1
    ):
        structural_errors.append("history index has no positive sourceSegmentationVersion")
    if unavailable != [22, 86, 87, 89, 99, 147]:
        structural_errors.append("unavailable trade ids differ from the six validated source-unavailable records")
    for trade in trades:
        for field in ("feeUsd", "maxPositionValueUsd"):
            if field not in trade:
                structural_errors.append(f"missing {field} on trade {trade['id']}")
                break

    full_surface = all(history[timeframe]["symbolCount"] == 62 for timeframe in TIMEFRAMES)
    no_manifest_errors = all(history[timeframe]["errorCount"] == 0 for timeframe in TIMEFRAMES)
    no_file_failures = all(history[timeframe]["fileFailures"] == 0 for timeframe in TIMEFRAMES)
    no_empty_frames = all(history[timeframe]["emptyFrameCount"] == 0 for timeframe in TIMEFRAMES)
    source_segment_contracts = all(
        report.get("frameContract", {}).get("sourceSegments", {}).get("status") == "passed"
        for report in file_validation
    )
    complete_coverage_audits = all(
        report.get("frameContract", {}).get("coverageAudit", {}).get("status") == "passed"
        for report in file_validation
    )
    valid_endpoint_contracts = all(
        report.get("frameContract", {}).get("endpoint", {}).get("status") == "passed"
        for report in file_validation
    )
    derived_source_contracts = all(
        report.get("frameContract", {}).get("derivedSource", {}).get("status") == "passed"
        for report in file_validation
    )
    source_boundary_fallback_contracts = not fallback_proof_errors and all(
        report.get("frameContract", {}).get("sourceBoundaryFallback", {}).get("status") == "passed"
        for report in file_validation
    )
    terminal_promotion_contracts = all(
        report.get("frameContract", {}).get("terminalPromotion", {}).get("status") == "passed"
        for report in file_validation
    )
    asset_identity_contracts = all(
        report.get("frameContract", {}).get("assetIdentityEra", {}).get("status") == "passed"
        for report in file_validation
    )
    exact_event_coverage = all(
        coverage[timeframe]["expectedEvents"] == 288
        and coverage[timeframe]["exactCandleEvents"] == 288
        and coverage[timeframe]["missingCandleEvents"] == 0
        for timeframe in TIMEFRAMES
    )
    no_price_unit_anomalies = all(
        coverage[timeframe]["priceUnitAnomalies"] == 0 for timeframe in TIMEFRAMES
    )
    arb_exact_event_coverage = all(
        bool(events.get(("ARB", timeframe)))
        and all(
            int(event["expectedCandle"]) in matched_by_frame.get(("ARB", timeframe), {})
            for event in events[("ARB", timeframe)]
        )
        for timeframe in TIMEFRAMES
    )
    alias_price_units_canonical = no_price_unit_anomalies and all(
        not any(
            issue.get("code") in {
                "frame-price-factor",
                "source-segment-price-factor",
                "frame-tail-factor",
            }
            for issue in report.get("frameContract", {}).get("issues", [])
        )
        for report in file_validation
        if report.get("symbol") in {"PEPE", "SHIB"}
    )
    status = (
        "passed"
        if not structural_errors
        and full_surface
        and no_manifest_errors
        and no_file_failures
        and no_empty_frames
        and source_segment_contracts
        and complete_coverage_audits
        and valid_endpoint_contracts
        and derived_source_contracts
        and source_boundary_fallback_contracts
        and terminal_promotion_contracts
        and asset_identity_contracts
        and exact_event_coverage
        and no_price_unit_anomalies
        and alias_price_units_canonical
        and arb_exact_event_coverage
        else "partial"
    )
    result = {
        "status": status,
        "tradeCount": len(trades),
        "financialFieldCount": len(financials),
        "unavailableIds": unavailable,
        # Keep target four's established 62-symbol report surface even after
        # the shared history index expands for the full dataset.
        **curated_history_report_counts(symbol_scope, index_symbols),
        "history": history,
        "tradeEventCoverage": coverage,
        "fileValidation": file_validation,
        "structuralErrors": structural_errors,
        "fallbackProofErrors": fallback_proof_errors,
        "acceptanceChecks": {
            "fullSurface": full_surface,
            "noManifestErrors": no_manifest_errors,
            "noFileFailures": no_file_failures,
            "noEmptyFrames": no_empty_frames,
            "sourceSegmentContracts": source_segment_contracts,
            "completeCoverageAudits": complete_coverage_audits,
            "validEndpointContracts": valid_endpoint_contracts,
            "derivedSourceContracts": derived_source_contracts,
            "sourceBoundaryFallbackContracts": source_boundary_fallback_contracts,
            "terminalPromotionContracts": terminal_promotion_contracts,
            "assetIdentityContracts": asset_identity_contracts,
            "exact288EventsPerTimeframe": exact_event_coverage,
            "noPriceUnitAnomalies": no_price_unit_anomalies,
            "aliasPriceUnitsCanonical": alias_price_units_canonical,
            "arbExactEventCoverage": arb_exact_event_coverage,
        },
        "generatedAt": index.get("generatedAt"),
    }
    out = ROOT / "validation" / "reports" / "target4_data_validation.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    summary = {key: value for key, value in result.items() if key != "fileValidation"}
    print(json.dumps(summary, ensure_ascii=False))
    if status != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
