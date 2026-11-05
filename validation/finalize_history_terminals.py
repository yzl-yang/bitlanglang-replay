"""Converge requested ends for contracts that stopped trading.

Run after ``set_post_trade_tail.py --latest`` and archive backfill, but before
API gap repair.  Strict public venue queries prove the last real candle at or
before the requested snapshot.  When that candle is materially stale, the
frame's requested end is reduced to that evidence; the repair step will not
hammer an exchange for years of candles that do not exist.

Default mode is read-only. Pass ``--apply`` only after reviewing the summary.
Only venue responses with a strictly validated public last-candle query are
accepted. Unsupported or malformed responses are reported and never shorten a
frame from an inference or from a local file boundary.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import backfill_history_source_segments as segments  # noqa: E402
import build_symbol_history as builder  # noqa: E402
import repair_history_gaps as repair  # noqa: E402
import validate_market as market  # noqa: E402


INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
REPORT_PATH = ROOT / "validation" / "reports" / "history_terminal_candidates.json"
TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")
SUPPORTED_SOURCES = {"binance", "binance_spot", "okx", "bybit", "bybit_spot"}
BYBIT_TERMINAL_WINDOW_MS = 180 * 24 * 60 * 60 * 1000
MAX_TERMINAL_WINDOWS = 64


class TerminalResponseError(RuntimeError):
    """A venue response did not satisfy the terminal-evidence contract."""


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def terminal_query_url(
    source: str,
    symbol: str,
    timeframe: str,
    end_ms: int,
    start_ms: int | None = None,
) -> str:
    if source not in SUPPORTED_SOURCES:
        raise ValueError(f"unsupported terminal source: {source}")
    interval = market.INTERVALS.get(timeframe, {})
    venue_interval = interval.get(source)
    interval_ms = interval.get("ms")
    if not venue_interval or not isinstance(interval_ms, int):
        raise ValueError(f"unsupported timeframe for terminal source: {source}/{timeframe}")
    if source == "okx":
        # OKX's ``after`` cursor returns records older than the supplied
        # timestamp. Move it one complete interval past the requested candle
        # so an exactly aligned requested end remains eligible.
        return "https://www.okx.com/api/v5/market/history-candles?" + urlencode(
            {
                "instId": symbol,
                "bar": venue_interval,
                "after": end_ms + interval_ms,
                "limit": 2,
            }
        )
    if source in {"bybit", "bybit_spot"}:
        params: dict[str, Any] = {
            "category": "spot" if source == "bybit_spot" else "linear",
            "symbol": symbol,
            "interval": venue_interval,
            "end": end_ms,
            "limit": 2,
        }
        if start_ms is not None:
            params["start"] = start_ms
        return "https://api.bybit.com/v5/market/kline?" + urlencode(params)
    host = (
        "https://api.binance.com/api/v3/klines"
        if source == "binance_spot"
        else "https://fapi.binance.com/fapi/v1/klines"
    )
    return f"{host}?{urlencode({'symbol': symbol, 'interval': venue_interval, 'endTime': end_ms, 'limit': 2})}"


def _strict_timestamp(value: Any) -> int:
    if isinstance(value, bool):
        raise TerminalResponseError("boolean timestamp")
    try:
        timestamp = int(str(value))
    except (TypeError, ValueError) as error:
        raise TerminalResponseError("invalid timestamp") from error
    if timestamp < 0:
        raise TerminalResponseError("negative timestamp")
    return timestamp


def _strict_number(value: Any, field: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as error:
        raise TerminalResponseError(f"invalid {field}") from error
    if not math.isfinite(number):
        raise TerminalResponseError(f"non-finite {field}")
    return number


def _strict_row_timestamp(source: str, row: Any) -> int | None:
    required_length = 9 if source == "okx" else (7 if source in {"bybit", "bybit_spot"} else 6)
    if not isinstance(row, list) or len(row) < required_length:
        raise TerminalResponseError(f"invalid {source} candle row")
    timestamp = _strict_timestamp(row[0])
    open_price = _strict_number(row[1], "open")
    high = _strict_number(row[2], "high")
    low = _strict_number(row[3], "low")
    close = _strict_number(row[4], "close")
    volume = _strict_number(row[5], "volume")
    if min(open_price, high, low, close) <= 0 or volume < 0:
        raise TerminalResponseError("non-positive price or negative volume")
    if high < max(open_price, close, low) or low > min(open_price, close, high):
        raise TerminalResponseError("invalid OHLC ordering")
    if source == "okx":
        confirm = str(row[8])
        if confirm not in {"0", "1"}:
            raise TerminalResponseError("invalid OKX confirm flag")
        if confirm != "1":
            return None
    return timestamp


def parse_terminal_payload(source: str, symbol: str, payload: Any) -> list[int]:
    """Return validated completed candle timestamps from a venue response."""
    if source == "okx":
        if not isinstance(payload, dict) or str(payload.get("code")) != "0":
            raise TerminalResponseError("OKX response code is not 0")
        rows = payload.get("data")
        if not isinstance(rows, list):
            raise TerminalResponseError("OKX data is not a list")
    elif source in {"bybit", "bybit_spot"}:
        expected_category = "spot" if source == "bybit_spot" else "linear"
        if not isinstance(payload, dict) or payload.get("retCode") != 0:
            raise TerminalResponseError("Bybit retCode is not 0")
        result = payload.get("result")
        if not isinstance(result, dict):
            raise TerminalResponseError("Bybit result is not an object")
        if result.get("category") != expected_category:
            raise TerminalResponseError("Bybit category mismatch")
        if result.get("symbol") != symbol:
            raise TerminalResponseError("Bybit symbol mismatch")
        rows = result.get("list")
        if not isinstance(rows, list):
            raise TerminalResponseError("Bybit list is not an array")
    else:
        if not isinstance(payload, list):
            raise TerminalResponseError("Binance response is not an array")
        rows = payload
    timestamps: list[int] = []
    for row in rows:
        timestamp = _strict_row_timestamp(source, row)
        if timestamp is not None:
            timestamps.append(timestamp)
    if len(timestamps) != len(set(timestamps)):
        raise TerminalResponseError("duplicate candle timestamp")
    return sorted(timestamps)


def _probe_window(
    source: str,
    symbol: str,
    timeframe: str,
    end_ms: int,
    start_ms: int | None = None,
) -> dict[str, Any]:
    url = terminal_query_url(source, symbol, timeframe, end_ms, start_ms)
    try:
        timestamps = parse_terminal_payload(source, symbol, market.get_json(url))
    except (RuntimeError, TerminalResponseError) as error:
        return {"status": "error", "url": url, "error": str(error), "lastCandleMs": None}
    eligible = [
        timestamp
        for timestamp in timestamps
        if timestamp <= end_ms and (start_ms is None or timestamp >= start_ms)
    ]
    if not eligible:
        return {"status": "empty", "url": url, "error": None, "lastCandleMs": None}
    return {"status": "found", "url": url, "error": None, "lastCandleMs": max(eligible)}


def probe_last_candle(
    source: str,
    symbol: str,
    timeframe: str,
    end_ms: int,
    lower_bound_ms: int | None = None,
) -> dict[str, Any]:
    evidence = _probe_window(source, symbol, timeframe, end_ms)
    if evidence["status"] != "empty" or source not in {"bybit", "bybit_spot"}:
        return evidence
    if lower_bound_ms is None or lower_bound_ms > end_ms:
        return evidence
    # Bybit can return an empty list when a delisted market has no bars in the
    # endpoint's implicit recent window. Query explicit, contiguous historical
    # windows backwards. The first non-empty window proves the global last bar
    # because every later window has already returned an exchange-authored
    # empty list. No local candle boundary is accepted as the answer.
    query_urls = [evidence["url"]]
    window_end = end_ms
    for _ in range(MAX_TERMINAL_WINDOWS):
        window_start = max(lower_bound_ms, window_end - BYBIT_TERMINAL_WINDOW_MS + 1)
        historical = _probe_window(source, symbol, timeframe, window_end, window_start)
        query_urls.append(historical["url"])
        if historical["status"] == "error":
            return {**historical, "queryUrls": query_urls}
        if historical["status"] == "found":
            return {
                **historical,
                "queryUrls": query_urls,
                "searchWindowStart": repair.iso_ms(window_start),
                "searchWindowEnd": repair.iso_ms(window_end),
            }
        if window_start <= lower_bound_ms:
            return {**historical, "queryUrls": query_urls}
        window_end = window_start - 1
    return {
        "status": "error",
        "url": query_urls[-1],
        "queryUrls": query_urls,
        "error": "terminal search exceeded bounded window count",
        "lastCandleMs": None,
    }


def finalize_frame(base: str, timeframe: str, frame: dict[str, Any], apply: bool) -> dict[str, Any]:
    requested_end_ms = repair.parse_iso_ms(frame.get("requestedEnd"))
    candidate = frame.get("terminalCandidate") if isinstance(frame.get("terminalCandidate"), dict) else {}
    source = str(candidate.get("source") or frame.get("source") or "")
    symbol = str(candidate.get("marketSymbol") or frame.get("marketSymbol") or "")
    if requested_end_ms is None or not source or not symbol:
        return {"base": base, "timeframe": timeframe, "status": "missing-candidate"}
    if source not in SUPPORTED_SOURCES:
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "unsupported-source",
            "source": source,
            "marketSymbol": symbol,
            "activeAtDiscovery": candidate.get("activeAtDiscovery"),
        }
    source_segments = frame.get("sourceSegments")
    if apply and (
        not isinstance(source_segments, list)
        or not source_segments
        or source_segments[-1].get("source") != source
        or source_segments[-1].get("marketSymbol") != symbol
    ):
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "candidate-segment-mismatch",
            "source": source,
            "marketSymbol": symbol,
        }
    previous_boundary = frame.get("terminalBoundary") if isinstance(frame.get("terminalBoundary"), dict) else {}
    previous_snapshot_ms = repair.parse_iso_ms(previous_boundary.get("requestedSnapshot"))
    probe_end_ms = max(requested_end_ms, previous_snapshot_ms or requested_end_ms)
    lower_bound_ms = repair.parse_iso_ms(frame.get("requestedStart") or frame.get("start"))
    evidence = probe_last_candle(source, symbol, timeframe, probe_end_ms, lower_bound_ms)
    if evidence["status"] != "found":
        return {
            "base": base,
            "timeframe": timeframe,
            "status": f"probe-{evidence['status']}",
            "source": source,
            "marketSymbol": symbol,
            "activeAtDiscovery": candidate.get("activeAtDiscovery"),
            "evidence": evidence,
        }
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    last_ms = int(evidence["lastCandleMs"])
    if last_ms % interval_ms != 0:
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "probe-error",
            "source": source,
            "marketSymbol": symbol,
            "activeAtDiscovery": candidate.get("activeAtDiscovery"),
            "evidence": {**evidence, "error": "unaligned candle timestamp"},
        }
    lag_candles = max(0, (probe_end_ms - last_ms) // interval_ms)
    # Three bars accommodates an in-progress current bar and short publication
    # delay. A larger lag is concrete evidence that this market cannot satisfy
    # the snapshot boundary, regardless of stale exchange status metadata.
    terminal = lag_candles > 3
    status = "terminal-detected" if terminal else "current"
    boundary = {
        "status": status,
        "source": source,
        "marketSymbol": symbol,
        "activeAtDiscovery": candidate.get("activeAtDiscovery"),
        "requestedSnapshot": repair.iso_ms(probe_end_ms),
        "lastRealCandle": repair.iso_ms(last_ms),
        "lagCandles": lag_candles,
        "evidenceUrl": evidence["url"],
        "checkedAt": datetime.now(timezone.utc).isoformat(),
    }
    if isinstance(evidence.get("queryUrls"), list):
        boundary["evidenceUrls"] = list(evidence["queryUrls"])
        boundary["searchWindowStart"] = evidence.get("searchWindowStart")
        boundary["searchWindowEnd"] = evidence.get("searchWindowEnd")
    if apply:
        frame["terminalBoundary"] = boundary
        if terminal:
            frame["requestedEnd"] = repair.iso_ms(last_ms)
            if isinstance(source_segments, list) and source_segments:
                source_segments[-1]["end"] = repair.iso_ms(last_ms + interval_ms)
        frame.pop("coverageAudit", None)
    return {
        "base": base,
        "timeframe": timeframe,
        "status": status,
        "source": source,
        "marketSymbol": symbol,
        "activeAtDiscovery": candidate.get("activeAtDiscovery"),
        "lastRealCandle": boundary["lastRealCandle"],
        "lagCandles": lag_candles,
        "wouldConvergeTo": boundary["lastRealCandle"] if terminal else None,
        "evidenceUrl": evidence["url"],
        "evidenceUrls": evidence.get("queryUrls"),
    }


def summarize(reports: list[dict[str, Any]], applied: bool) -> dict[str, Any]:
    return {
        "applied": applied,
        "frames": len(reports),
        "statusCounts": dict(Counter(str(item.get("status")) for item in reports)),
        "terminalCount": sum(item.get("status") == "terminal-detected" for item in reports),
        "errorCount": sum(str(item.get("status", "")).startswith("probe-") for item in reports),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="*", help="optional bounded symbol list")
    parser.add_argument("--timeframes", nargs="*", choices=TIMEFRAMES, default=list(TIMEFRAMES))
    parser.add_argument("--apply", action="store_true", help="write proven terminal boundaries")
    parser.add_argument("--verbose", action="store_true", help="include per-frame evidence on stdout")
    args = parser.parse_args()

    index = read_json(INDEX_PATH)
    wanted = {str(item).upper() for item in (args.symbols or [])}
    reports: list[dict[str, Any]] = []
    for base, record in sorted(index.get("symbols", {}).items()):
        if wanted and base.upper() not in wanted:
            continue
        for timeframe in args.timeframes:
            frame = record.get("timeframes", {}).get(timeframe)
            if not isinstance(frame, dict):
                continue
            reports.append(finalize_frame(base, timeframe, frame, args.apply))
            if args.apply:
                record["timeframes"][timeframe] = frame
                index["symbols"][base] = record
                index["generatedAt"] = datetime.now(timezone.utc).isoformat()
                segments.write_json_atomic(INDEX_PATH, index)
                segments.write_json_atomic(REPORT_PATH, {"generatedAt": index["generatedAt"], "reports": reports})
    output = summarize(reports, args.apply)
    if args.verbose:
        output["reports"] = reports
    print(json.dumps(output, ensure_ascii=False))


if __name__ == "__main__":
    main()
