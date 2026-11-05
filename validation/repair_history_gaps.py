"""Repair missing candle intervals in already-built static history files.

The first history builder used non-overlapping pages.  Some public endpoints
return fewer usable rows than their nominal limit, leaving a deterministic gap
at page boundaries.  This script reads the local files, requests only the
missing ranges from the recorded source/contract, merges returned candles, and
rewrites the manifest.  It never interpolates a candle.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import build_symbol_history as builder  # noqa: E402
import stream_history_merge as stream_merge  # noqa: E402
import validate_market as market  # noqa: E402

INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
TIMEFRAMES = tuple(market.INTERVALS)


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


def write_json_atomic(path: Path, value: Any) -> None:
    """Commit a complete JSON document without exposing a partial file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            json.dump(value, handle, ensure_ascii=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def parse_iso_ms(value: Any) -> int | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def iso_ms(value: int) -> str:
    return datetime.fromtimestamp(value / 1000, timezone.utc).isoformat()


def frame_source_segments(frame: dict[str, Any]) -> list[dict[str, Any]]:
    """Return auditable source ranges, or one legacy unbounded range.

    ``start`` is inclusive and ``end`` is exclusive.  The fallback preserves
    compatibility with v1 frames created before segmented backfill existed.
    """
    segments = frame.get("sourceSegments")
    if isinstance(segments, list) and segments:
        parsed = [item for item in segments if isinstance(item, dict) and item.get("source") and item.get("marketSymbol")]
        if parsed:
            return sorted(parsed, key=lambda item: parse_iso_ms(item.get("start")) or -1)
    source = frame.get("source")
    symbol = frame.get("marketSymbol")
    if not source or not symbol:
        return []
    return [{
        "source": source,
        "marketSymbol": symbol,
        "priceFactor": float(frame.get("priceFactor", builder.price_factor_for_symbol(str(symbol)))),
        "start": frame.get("requestedStart"),
        "end": None,
    }]


def source_jobs_for_range(
    frame: dict[str, Any],
    timeframe: str,
    range_start: int,
    range_end: int,
) -> list[dict[str, Any]]:
    """Split one missing range at recorded source boundaries.

    Exchanges have different page limits.  Every returned job therefore
    carries its own source contract and clipping range; an early OKX hole can
    never be repaired accidentally with the later Binance tail contract.
    """
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    jobs: list[dict[str, Any]] = []
    for segment in frame_source_segments(frame):
        segment_start = parse_iso_ms(segment.get("start"))
        segment_end = parse_iso_ms(segment.get("end"))
        start = max(range_start, segment_start) if segment_start is not None else range_start
        # Segment end is exclusive, while fetch ranges are inclusive.
        end = min(range_end, segment_end - interval_ms) if segment_end is not None else range_end
        if end < start:
            continue
        source = str(segment["source"])
        symbol = str(segment["marketSymbol"])
        factor = float(segment.get("priceFactor", builder.price_factor_for_symbol(symbol)))
        page_size = builder.OKX_USABLE_PAGE_SIZE if source == "okx" else 1000
        cursor = start
        while cursor <= end:
            request_end = min(end, cursor + (page_size - 1) * interval_ms)
            jobs.append({
                "source": source,
                "marketSymbol": symbol,
                "priceFactor": factor,
                "start": cursor,
                "end": request_end,
                "segmentStart": segment_start,
                "segmentEnd": segment_end,
            })
            if request_end >= end:
                break
            cursor = request_end + interval_ms
    return jobs


def continuity_audit(
    timestamps_ms: list[int],
    interval_ms: int,
    requested_start_ms: int | None = None,
    requested_end_ms: int | None = None,
) -> dict[str, Any]:
    ordered = sorted(set(timestamps_ms))
    gap_ranges: list[dict[str, Any]] = []
    missing_candles = 0
    for previous, following in zip(ordered, ordered[1:]):
        if following - previous <= interval_ms:
            continue
        missing = max(0, (following - previous) // interval_ms - 1)
        missing_candles += missing
        if len(gap_ranges) < 50:
            gap_ranges.append(
                {
                    "after": iso_ms(previous),
                    "before": iso_ms(following),
                    "missingCandles": missing,
                }
            )

    leading = None
    trailing = None
    if ordered and requested_start_ms is not None:
        # A venue can list midway through an exchange-aligned candle.  The
        # earliest complete source candle then starts at the next boundary;
        # treating the previous boundary as required would create a permanent
        # false leading gap.
        expected_first = (
            (requested_start_ms + interval_ms - 1) // interval_ms * interval_ms
        )
        if ordered[0] > expected_first:
            leading = {
                "expectedAtOrBefore": iso_ms(expected_first),
                "actualFirst": iso_ms(ordered[0]),
                "missingCandles": max(1, math.ceil((ordered[0] - expected_first) / interval_ms)),
            }
    if ordered and requested_end_ms is not None:
        expected_last = requested_end_ms - requested_end_ms % interval_ms
        if ordered[-1] < expected_last:
            trailing = {
                "actualLast": iso_ms(ordered[-1]),
                "expectedAtOrAfter": iso_ms(expected_last),
                "missingCandles": max(1, math.ceil((expected_last - ordered[-1]) / interval_ms)),
            }
    if not ordered:
        if requested_start_ms is not None:
            leading = {"expectedAtOrBefore": iso_ms(requested_start_ms), "actualFirst": None, "missingCandles": None}
        if requested_end_ms is not None:
            trailing = {"actualLast": None, "expectedAtOrAfter": iso_ms(requested_end_ms), "missingCandles": None}

    return {
        "remainingGaps": sum(1 for previous, following in zip(ordered, ordered[1:]) if following - previous > interval_ms),
        "missingCandles": missing_candles,
        "gapSamples": gap_ranges,
        "leading": leading,
        "trailing": trailing,
    }


def stream_continuity_scan(
    path: Path,
    interval_ms: int,
    requested_start_ms: int | None = None,
    requested_end_ms: int | None = None,
) -> tuple[stream_merge.HistoryStats, list[tuple[int, int]], dict[str, Any]]:
    """Validate and audit one chronological history file in constant memory."""
    count = 0
    first_ms: int | None = None
    previous_ms: int | None = None
    internal_gap_count = 0
    missing_candles = 0
    gap_samples: list[dict[str, Any]] = []
    missing_ranges: list[tuple[int, int]] = []

    if path.exists():
        for row in stream_merge.iter_json_array(path):
            timestamp_ms = stream_merge.candle_timestamp(row, "existing history") * 1000
            if previous_ms is not None and timestamp_ms <= previous_ms:
                raise ValueError("existing history timestamps are not strictly increasing")
            if first_ms is None:
                first_ms = timestamp_ms
            if previous_ms is not None and timestamp_ms - previous_ms > interval_ms:
                missing = max(0, (timestamp_ms - previous_ms) // interval_ms - 1)
                internal_gap_count += 1
                missing_candles += missing
                missing_ranges.append((previous_ms, timestamp_ms))
                if len(gap_samples) < 50:
                    gap_samples.append({
                        "after": iso_ms(previous_ms),
                        "before": iso_ms(timestamp_ms),
                        "missingCandles": missing,
                    })
            previous_ms = timestamp_ms
            count += 1

    leading = None
    trailing = None
    expected_first = (
        (requested_start_ms + interval_ms - 1) // interval_ms * interval_ms
        if requested_start_ms is not None else None
    )
    expected_last = (
        requested_end_ms - requested_end_ms % interval_ms
        if requested_end_ms is not None else None
    )
    if first_ms is not None and expected_first is not None and first_ms > expected_first:
        leading = {
            "expectedAtOrBefore": iso_ms(expected_first),
            "actualFirst": iso_ms(first_ms),
            "missingCandles": max(1, math.ceil((first_ms - expected_first) / interval_ms)),
        }
        missing_ranges.insert(0, (expected_first, first_ms))
    if previous_ms is not None and expected_last is not None and previous_ms < expected_last:
        trailing = {
            "actualLast": iso_ms(previous_ms),
            "expectedAtOrAfter": iso_ms(expected_last),
            "missingCandles": max(1, math.ceil((expected_last - previous_ms) / interval_ms)),
        }
        missing_ranges.append((previous_ms, expected_last))
    if count == 0:
        if requested_start_ms is not None:
            leading = {
                "expectedAtOrBefore": iso_ms(requested_start_ms),
                "actualFirst": None,
                "missingCandles": None,
            }
        if requested_end_ms is not None:
            trailing = {
                "actualLast": None,
                "expectedAtOrAfter": iso_ms(requested_end_ms),
                "missingCandles": None,
            }
        if expected_first is not None and expected_last is not None and expected_last >= expected_first:
            missing_ranges.append((expected_first, expected_last))

    stats = stream_merge.HistoryStats(
        count=count,
        first_time=first_ms // 1000 if first_ms is not None else None,
        last_time=previous_ms // 1000 if previous_ms is not None else None,
    )
    audit = {
        "remainingGaps": internal_gap_count,
        "missingCandles": missing_candles,
        "gapSamples": gap_samples,
        "leading": leading,
        "trailing": trailing,
    }
    return stats, missing_ranges, audit


def fetch_jobs_to_store(
    connection: Any,
    jobs: list[dict[str, Any]],
    timeframe: str,
    workers: int,
) -> tuple[list[dict[str, Any]], dict[str, int | bool]]:
    """Fetch repair pages with bounded in-flight results into SQLite.

    A valid exchange response may contain no rows (maintenance, a real source
    outage, or a range before listing).  Keep that auditable instead of
    treating it as either a transport failure or silently losing the fact that
    the range was queried.
    """
    errors: list[dict[str, Any]] = []
    jobs_queried = 0
    successful_jobs = 0
    empty_successful_jobs = 0
    returned_rows = 0
    aborted_after_error = False
    with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
        iterator = iter(jobs)
        pending: dict[Any, dict[str, Any]] = {}

        def submit(job: dict[str, Any]) -> None:
            future = executor.submit(
                builder.fetch_chunk,
                job["source"],
                job["marketSymbol"],
                timeframe,
                job["start"],
                job["end"],
                job["priceFactor"],
            )
            pending[future] = job

        for _ in range(max(1, workers) * 2):
            job = next(iterator, None)
            if job is None:
                break
            submit(job)

        while pending:
            future = next(as_completed(tuple(pending)))
            job = pending.pop(future)
            start = int(job["start"])
            end = int(job["end"])
            jobs_queried += 1
            try:
                url, rows, error = future.result()
                if error:
                    aborted_after_error = True
                    errors.append({
                        "timeframe": timeframe,
                        "source": job["source"],
                        "marketSymbol": job["marketSymbol"],
                        "start": start,
                        "end": end,
                        "url": url,
                        "error": error,
                    })
                else:
                    successful_jobs += 1
                    returned_rows += len(rows)
                    if not rows:
                        empty_successful_jobs += 1
                    stream_merge.stage_candidates(
                        connection,
                        rows,
                        [{"start": start, "end": end}],
                        end_inclusive=True,
                    )
            except (OSError, RuntimeError, ValueError) as error:
                aborted_after_error = True
                errors.append({
                    "timeframe": timeframe,
                    "source": job["source"],
                    "marketSymbol": job["marketSymbol"],
                    "start": start,
                    "end": end,
                    "url": None,
                    "error": str(error),
                })
            # One fully retried transport/payload failure already makes this
            # frame non-publishable.  Do not keep sending thousands of later
            # pages into the same outage or rate-limit condition; only drain
            # the small bounded set that was already in flight.
            following = None if aborted_after_error else next(iterator, None)
            if following is not None:
                submit(following)
    return errors, {
        "jobsQueried": jobs_queried,
        "successfulJobs": successful_jobs,
        "emptySuccessfulJobs": empty_successful_jobs,
        "returnedRows": returned_rows,
        "abortedAfterError": aborted_after_error,
    }


def repair_frame(
    base: str,
    timeframe: str,
    frame: dict[str, Any],
    workers: int,
    requested_end: Any = None,
) -> dict[str, Any]:
    file_value = frame.get("file")
    source = frame.get("source")
    symbol = frame.get("marketSymbol")
    if not file_value or not source or not symbol:
        return {"base": base, "timeframe": timeframe, "status": "skipped", "remainingGaps": None, "added": 0}
    path = ROOT / "public" / file_value.lstrip("/")
    if not path.exists():
        return {"base": base, "timeframe": timeframe, "status": "missing-file", "remainingGaps": None, "added": 0}
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    requested_start_ms = parse_iso_ms(frame.get("requestedStart"))
    requested_end_ms = parse_iso_ms(requested_end)
    try:
        initial_stats, missing_ranges, initial_audit = stream_continuity_scan(
            path,
            interval_ms,
            requested_start_ms,
            requested_end_ms,
        )
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
        frame["coverageAudit"] = {
            "status": "partial",
            "remainingGaps": None,
            "leading": None,
            "trailing": None,
            "parseError": str(error),
        }
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "parse-error",
            "remainingGaps": None,
            "added": 0,
            "errors": [{"timeframe": timeframe, "error": f"cannot parse history file: {error}"}],
        }

    jobs: list[dict[str, Any]] = []
    for previous, following in missing_ranges:
        jobs.extend(source_jobs_for_range(frame, timeframe, previous, following))
    try:
        with stream_merge.candidate_store(path) as candidates:
            errors, fetch_audit = fetch_jobs_to_store(candidates, jobs, timeframe, workers)
            if errors:
                # Never publish a repair assembled from only a subset of the
                # required successful pages. A rerun can reuse external caches
                # while the original history remains byte-for-byte intact.
                frame["coverageAudit"] = {
                    **initial_audit,
                    "status": "partial",
                    "continuity": "documented-source-gaps",
                }
                return {
                    "base": base,
                    "timeframe": timeframe,
                    "status": "partial",
                    "jobs": len(jobs),
                    **fetch_audit,
                    "added": 0,
                    **initial_audit,
                    "errors": errors,
                }
            candidate_count = int(
                candidates.execute("SELECT COUNT(*) FROM candidates").fetchone()[0]
            )
            if candidate_count:
                merged = stream_merge.merge_history_file(path, candidates)
                added = merged.added
            else:
                added = 0
    except (OSError, UnicodeError, ValueError, RuntimeError) as error:
        frame["coverageAudit"] = {
            **initial_audit,
            "status": "partial",
            "continuity": "documented-source-gaps",
        }
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "write-error",
            "jobs": len(jobs),
            **locals().get("fetch_audit", {
                "jobsQueried": 0,
                "successfulJobs": 0,
                "emptySuccessfulJobs": 0,
                "returnedRows": 0,
                "abortedAfterError": True,
            }),
            "added": 0,
            **initial_audit,
            "errors": [{"timeframe": timeframe, "error": str(error)}],
        }

    # A second streaming pass audits exactly what was atomically published.
    final_stats, _, audit = stream_continuity_scan(
        path,
        interval_ms,
        requested_start_ms,
        requested_end_ms,
    )
    frame["count"] = final_stats.count
    if final_stats.first_time is not None and final_stats.last_time is not None:
        frame["start"] = datetime.fromtimestamp(final_stats.first_time, timezone.utc).isoformat()
        frame["end"] = datetime.fromtimestamp(final_stats.last_time, timezone.utc).isoformat()
    # Completion means every detected range was queried without transport or
    # parse failure. Exchanges can legitimately expose a later first candle or
    # a real outage; preserve those as documented source gaps, never synthesize
    # them and never mislabel a successful audit as an HTTP failure.
    complete = not errors and final_stats.count > 0
    status = "complete" if complete else "partial"
    frame["coverageAudit"] = {
        **audit,
        "status": status,
        "jobsQueried": fetch_audit["jobsQueried"],
        "candidateRows": candidate_count,
        "emptySuccessfulJobs": fetch_audit["emptySuccessfulJobs"],
        "continuity": "continuous"
        if audit["remainingGaps"] == 0 and audit["leading"] is None and audit["trailing"] is None
        else "documented-source-gaps",
    }
    return {
        "base": base,
        "timeframe": timeframe,
        "status": status,
        "jobs": len(jobs),
        **fetch_audit,
        "candidateRows": candidate_count,
        "added": added,
        **audit,
        "errors": errors,
    }


def frame_gate_failures(
    base: str,
    timeframe: str,
    frame: dict[str, Any],
    report: dict[str, Any],
) -> list[dict[str, Any]]:
    """Return every reason a repaired frame cannot pass the CLI gate.

    A documented source gap is not itself a failure: ``repair_frame`` records
    those gaps while still setting both statuses to ``complete`` after every
    required range was fetched successfully.  Transport/payload failures,
    however, must never be hidden by an accidentally optimistic status field.
    """
    reasons: list[str] = []
    errors = report.get("errors")
    if isinstance(errors, list) and errors:
        reasons.append("frame-errors")
    if report.get("status") != "complete":
        reasons.append("report-not-complete")
    coverage = frame.get("coverageAudit")
    coverage_status = coverage.get("status") if isinstance(coverage, dict) else None
    if coverage_status != "complete":
        reasons.append("coverage-audit-not-complete")
    if not reasons:
        return []
    return [{
        "base": base,
        "timeframe": timeframe,
        "reasons": reasons,
        "reportStatus": report.get("status"),
        "coverageAuditStatus": coverage_status,
        "errorCount": len(errors) if isinstance(errors, list) else 0,
    }]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="*", help="optional base symbols for a bounded repair")
    parser.add_argument("--timeframes", nargs="*", choices=TIMEFRAMES, default=list(TIMEFRAMES))
    parser.add_argument(
        "--workers",
        type=int,
        choices=range(1, 3),
        default=2,
        metavar="{1,2}",
        help="bounded public-API concurrency (1 or 2; default: 2)",
    )
    args = parser.parse_args(argv)
    index = read_json(INDEX_PATH)
    reports: list[dict[str, Any]] = []
    gate_failures: list[dict[str, Any]] = []
    stopped_early = False
    wanted = {str(value).upper() for value in (args.symbols or [])}
    for base, symbol in sorted(index.get("symbols", {}).items()):
        if wanted and base.upper() not in wanted:
            continue
        fresh_errors: list[dict[str, Any]] = []
        for timeframe in args.timeframes:
            frame = symbol.get("timeframes", {}).get(timeframe, {})
            report = repair_frame(base, timeframe, frame, args.workers, frame.get("requestedEnd") or symbol.get("requestedEnd"))
            reports.append(report)
            fresh_errors.extend(report.get("errors", []))
            frame_failures = frame_gate_failures(base, timeframe, frame, report)
            gate_failures.extend(frame_failures)
            if frame_failures:
                stopped_early = True
                fresh_errors.append(
                    {
                        "timeframe": timeframe,
                        "error": (
                            "coverage repair gate failed "
                            f"(report={report.get('status')}, "
                            f"coverageAudit={frame.get('coverageAudit', {}).get('status')})"
                        ),
                        "remainingGaps": report.get("remainingGaps"),
                        "leading": report.get("leading"),
                        "trailing": report.get("trailing"),
                    }
                )
                break
        # Remove only errors for the repaired timeframes.  A successful gap
        # repair is authoritative; untouched timeframe failures remain.
        repaired = set(args.timeframes)
        symbol["errors"] = [item for item in symbol.get("errors", []) if item.get("timeframe") not in repaired] + fresh_errors
        index["symbols"][base] = symbol
        write_json_atomic(INDEX_PATH, index)
        if stopped_early:
            break
    index["generatedAt"] = datetime.now(timezone.utc).isoformat()
    write_json_atomic(INDEX_PATH, index)
    if not reports:
        gate_failures.append({
            "base": None,
            "timeframe": None,
            "reasons": ["no-frames-selected"],
            "reportStatus": None,
            "coverageAuditStatus": None,
            "errorCount": 0,
        })
    status = "complete" if not gate_failures else "partial"
    print(json.dumps({
        "status": status,
        "frames": len(reports),
        "failedFrames": len(gate_failures),
        "stoppedEarly": stopped_early,
        "gateFailures": gate_failures,
        "reports": reports,
    }, ensure_ascii=False))
    return 0 if status == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
