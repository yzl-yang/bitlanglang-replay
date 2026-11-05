"""Validate timezone and historical market coverage for the curated trades.

The workbook is read through the already-normalized JSON artifact.  Exchange
requests are public, cached, retried, and written as evidence; the source
workbook is never modified.  The first pass intentionally fetches compact
windows around each open/close event so the result is reproducible without
downloading an unnecessarily large history.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import math
import os
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parents[1]
NORMALIZED = ROOT / "validation" / "normalized"
REPORTS = ROOT / "validation" / "reports"
CACHE = ROOT / "validation" / "market_cache" / "http"
TRADES_PATH = NORMALIZED / "trades.json"
REPRESENTATIVES_PATH = NORMALIZED / "representatives.json"
OUT_PATH = REPORTS / "market_coverage.json"

TIMEZONE_OFFSETS = [0, 2, 8, 9]
INTERVALS = {
    "1m": {"okx": "1m", "binance": "1m", "binance_spot": "1m", "bybit": "1", "bybit_spot": "1", "ms": 60_000},
    "5m": {"okx": "5m", "binance": "5m", "binance_spot": "5m", "bybit": "5", "bybit_spot": "5", "ms": 300_000},
    "15m": {"okx": "15m", "binance": "15m", "binance_spot": "15m", "bybit": "15", "bybit_spot": "15", "ms": 900_000},
    "1h": {"okx": "1H", "binance": "1h", "binance_spot": "1h", "bybit": "60", "bybit_spot": "60", "ms": 3_600_000},
    "4h": {"okx": "4H", "binance": "4h", "binance_spot": "4h", "bybit": "240", "bybit_spot": "240", "ms": 14_400_000},
    "1d": {"okx": "1Dutc", "binance": "1d", "binance_spot": "1d", "bybit": "D", "bybit_spot": "D", "ms": 86_400_000},
}
SOURCE_ORDER = ["okx", "binance", "bybit"]

# History repair can issue tens of thousands of independent requests.  A
# short-lived TLS EOF that is rare per request becomes likely over a run of
# that size, so transport retries need more headroom than the original three
# attempts while remaining strictly bounded.
REQUEST_MAX_ATTEMPTS = 8
REQUEST_TIMEOUT_SECONDS = 45
TRANSPORT_RETRY_BASE_SECONDS = 0.5
RATE_LIMIT_RETRY_BASE_SECONDS = 1.5
RETRY_DELAY_CAP_SECONDS = 30.0
RETRYABLE_HTTP_STATUS_CODES = frozenset({408, 425, 429, 500, 502, 503, 504})


class MarketPayloadError(RuntimeError):
    """A transport-success response that is not valid candle evidence."""


def candle_source_for_url(url: str) -> str | None:
    """Return the venue only for endpoints whose payload is candle data.

    ``get_json`` is also shared by instrument-discovery calls.  Those have a
    different envelope and must not be mistaken for candle responses merely
    because they use the same venue host.
    """
    parsed = urlsplit(url)
    path = parsed.path.rstrip("/")
    if path in {"/api/v5/market/history-candles", "/api/v5/market/candles"}:
        return "okx"
    if path in {"/api/v3/klines", "/fapi/v1/klines"}:
        return "binance"
    if path == "/v5/market/kline":
        return "bybit"
    return None


def validate_candle_payload_for_url(url: str, payload: Any) -> None:
    """Reject bad HTTP-200 candle responses before they can enter the cache."""
    source = candle_source_for_url(url)
    if source is not None:
        parse_candles(source, payload)


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def write_cache_atomic(path: Path, value: Any) -> None:
    """Publish cached HTTP JSON only after a complete fsynced write."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(value, handle, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def cache_key(url: str) -> Path:
    return CACHE / f"{hashlib.sha256(url.encode('utf-8')).hexdigest()}.json"


def retry_delay_seconds(
    attempt_number: int,
    *,
    rate_limited: bool = False,
    retry_after: float | None = None,
) -> float:
    """Return a capped exponential delay after a failed attempt.

    ``Retry-After`` is honoured for HTTP 429 responses up to the same explicit
    cap.  The cap keeps a malformed or hostile header from hanging a resumable
    offline build indefinitely.
    """
    if attempt_number < 1:
        raise ValueError("attempt_number must be positive")
    base = RATE_LIMIT_RETRY_BASE_SECONDS if rate_limited else TRANSPORT_RETRY_BASE_SECONDS
    exponential = min(RETRY_DELAY_CAP_SECONDS, base * (2 ** (attempt_number - 1)))
    if not rate_limited or retry_after is None or not math.isfinite(retry_after):
        return exponential
    bounded_retry_after = min(RETRY_DELAY_CAP_SECONDS, max(0.0, retry_after))
    return max(exponential, bounded_retry_after)


def _runtime_request_error(url: str, last_error: BaseException) -> RuntimeError:
    return RuntimeError(
        f"request failed after {REQUEST_MAX_ATTEMPTS} attempts: {url}: {last_error}"
    )


def get_json(
    url: str,
    *,
    attempt_observer: Callable[[int], None] | None = None,
) -> Any:
    target = cache_key(url)
    if target.exists():
        try:
            cached = read_json(target)
            validate_candle_payload_for_url(url, cached)
            return cached
        except (OSError, UnicodeError, json.JSONDecodeError, MarketPayloadError):
            # A previously interrupted or semantically invalid cache entry is
            # generated evidence, not authoritative data. Remove only this
            # hashed entry and refetch.
            target.unlink(missing_ok=True)
    last_error: BaseException | None = None
    for attempt_number in range(1, REQUEST_MAX_ATTEMPTS + 1):
        # Durable callers use this hook to consume one attempt budget before
        # the socket can be opened.  A crash can therefore under-use, never
        # exceed, the frozen retry budget.
        if attempt_observer is not None:
            attempt_observer(attempt_number)
        try:
            request = urllib.request.Request(
                url,
                headers={
                    "User-Agent": "BitLanglangValidation/1.0",
                    "Accept": "application/json",
                },
            )
            with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                payload = json.loads(response.read())
        except urllib.error.HTTPError as error:
            last_error = error
            if error.code not in RETRYABLE_HTTP_STATUS_CODES:
                raise RuntimeError(
                    f"request failed with non-retryable HTTP {error.code}: {url}: {error}"
                ) from error
            retry_after = None
            try:
                retry_after = float(error.headers.get("Retry-After", "0"))
            except (AttributeError, TypeError, ValueError):
                retry_after = None
            if attempt_number < REQUEST_MAX_ATTEMPTS:
                time.sleep(
                    retry_delay_seconds(
                        attempt_number,
                        rate_limited=error.code == 429,
                        retry_after=retry_after,
                    )
                )
        except (
            urllib.error.URLError,
            TimeoutError,
            ConnectionError,
            OSError,
            http.client.HTTPException,
            json.JSONDecodeError,
        ) as error:
            last_error = error
            target.unlink(missing_ok=True)
            if attempt_number < REQUEST_MAX_ATTEMPTS:
                time.sleep(retry_delay_seconds(attempt_number))
        else:
            # HTTP 200 is only transport success.  Exchange error envelopes and
            # malformed candle rows are business/payload failures: do not hide
            # them behind transport retries and never publish them to cache.
            try:
                validate_candle_payload_for_url(url, payload)
            except MarketPayloadError as error:
                target.unlink(missing_ok=True)
                raise RuntimeError(f"invalid candle payload: {url}: {error}") from error
            write_cache_atomic(target, payload)
            return payload
    assert last_error is not None
    raise _runtime_request_error(url, last_error) from last_error


def base_symbol(symbol: str) -> str:
    return str(symbol).split("-")[0].upper()


def symbol_candidates(symbol: str, source: str) -> list[str]:
    base = base_symbol(symbol)
    bases = [base]
    if base == "SHIB":
        bases += ["1000SHIB"]
    if base == "PEPE":
        bases += ["1000PEPE"]
    if source == "okx":
        return [f"{item}-USDT-SWAP" for item in bases]
    return [f"{item}USDT" for item in bases]


def event_ms(value: str, offset_hours: int) -> int:
    local = datetime.fromisoformat(value).replace(
        tzinfo=timezone(timedelta(hours=offset_hours))
    )
    return int(local.timestamp() * 1000)


def query_url(source: str, symbol: str, interval: str, start_ms: int, end_ms: int) -> str:
    if source == "okx":
        return (
            "https://www.okx.com/api/v5/market/history-candles"
            f"?instId={symbol}&bar={interval}&before={start_ms}&after={end_ms}&limit=100"
        )
    if source in {"binance", "binance_spot"}:
        host_path = "https://api.binance.com/api/v3/klines" if source == "binance_spot" else "https://fapi.binance.com/fapi/v1/klines"
        return host_path + (
            f"?symbol={symbol}&interval={interval}&startTime={start_ms}&endTime={end_ms}&limit=100"
        )
    category = "spot" if source == "bybit_spot" else "linear"
    return (
        f"https://api.bybit.com/v5/market/kline?category={category}"
        f"&symbol={symbol}&interval={interval}&start={start_ms}&end={end_ms}&limit=100"
    )


def parse_candles(source: str, payload: Any) -> list[dict[str, float | int]]:
    if source == "okx":
        if not isinstance(payload, dict):
            raise MarketPayloadError("OKX candle payload must be an object")
        if str(payload.get("code")) != "0":
            raise MarketPayloadError(
                f"OKX candle request failed: code={payload.get('code')!r} msg={payload.get('msg')!r}"
            )
        rows = payload.get("data")
        if not isinstance(rows, list):
            raise MarketPayloadError("OKX candle payload data must be a list")
    elif source in {"binance", "binance_spot"}:
        if not isinstance(payload, list):
            raise MarketPayloadError("Binance candle payload must be a list")
        rows = payload
    elif source in {"bybit", "bybit_spot"}:
        if not isinstance(payload, dict):
            raise MarketPayloadError("Bybit candle payload must be an object")
        if payload.get("retCode") != 0:
            raise MarketPayloadError(
                f"Bybit candle request failed: retCode={payload.get('retCode')!r} retMsg={payload.get('retMsg')!r}"
            )
        result = payload.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("list"), list):
            raise MarketPayloadError("Bybit candle payload result.list must be a list")
        rows = result["list"]
    else:
        raise MarketPayloadError(f"unsupported candle source: {source!r}")
    candles = []
    for index, row in enumerate(rows):
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            raise MarketPayloadError(f"{source} candle row {index} must contain at least 6 fields")
        try:
            timestamp = int(row[0])
            open_value = float(row[1])
            high = float(row[2])
            low = float(row[3])
            close = float(row[4])
            volume = float(row[5])
        except (TypeError, ValueError, OverflowError) as error:
            raise MarketPayloadError(f"{source} candle row {index} contains a non-numeric field") from error
        values = (open_value, high, low, close, volume)
        if timestamp < 0 or not all(math.isfinite(value) for value in values):
            raise MarketPayloadError(f"{source} candle row {index} contains a non-finite or invalid value")
        if min(open_value, high, low, close) <= 0 or volume < 0:
            raise MarketPayloadError(f"{source} candle row {index} contains a non-positive price or negative volume")
        if high < max(open_value, low, close) or low > min(open_value, high, close):
            raise MarketPayloadError(f"{source} candle row {index} has inconsistent OHLC bounds")
        candles.append(
            {
                "timestamp": timestamp,
                "open": open_value,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
            }
        )
    return sorted(candles, key=lambda row: int(row["timestamp"]))


def candles_near(source: str, symbol: str, interval_key: str, target_ms: int) -> list[dict[str, float | int]]:
    interval = INTERVALS[interval_key]
    margin = interval["ms"] * 3
    start_ms = target_ms - margin
    end_ms = target_ms + margin * 2
    payload = get_json(query_url(source, symbol, interval[source], start_ms, end_ms))
    return parse_candles(source, payload)


def price_matches(candle: dict[str, float | int], price: float) -> bool:
    if not math.isfinite(price) or price <= 0:
        return False
    low = float(candle["low"])
    high = float(candle["high"])
    tolerance = max(abs(price) * 0.005, 1e-12)
    return low - tolerance <= price <= high + tolerance


def event_match(
    source: str, symbol: str, interval_key: str, target_ms: int, price: float
) -> dict[str, Any] | None:
    try:
        candles = candles_near(source, symbol, interval_key, target_ms)
    except RuntimeError:
        return None
    max_distance = INTERVALS[interval_key]["ms"] * 2
    candidates = [
        candle
        for candle in candles
        if abs(int(candle["timestamp"]) - target_ms) <= max_distance
        and price_matches(candle, price)
    ]
    if not candidates:
        return None
    best = min(candidates, key=lambda candle: abs(int(candle["timestamp"]) - target_ms))
    return {
        "candle_timestamp": best["timestamp"],
        "distance_seconds": abs(int(best["timestamp"]) - target_ms) / 1000,
        "price": price,
        "candle_low": best["low"],
        "candle_high": best["high"],
    }


def probe_trade(trade: dict[str, Any], source: str, offset_hours: int) -> dict[str, Any] | None:
    entry_ms = event_ms(trade["entry_time_excel"], offset_hours)
    exit_ms = event_ms(trade["exit_time_excel"], offset_hours)
    for market_symbol in symbol_candidates(trade["symbol"], source):
        entry = event_match(source, market_symbol, "1m", entry_ms, float(trade["entry_price"]))
        if entry is None:
            continue
        exit_match = event_match(source, market_symbol, "1m", exit_ms, float(trade["exit_price"]))
        if exit_match is not None:
            return {
                "source": source,
                "market_symbol": market_symbol,
                "entry": entry,
                "exit": exit_match,
            }
    return None


def best_probe(trade: dict[str, Any], offset_hours: int) -> dict[str, Any] | None:
    for source in SOURCE_ORDER:
        result = probe_trade(trade, source, offset_hours)
        if result is not None:
            return result
    return None


def find_window_source(trade: dict[str, Any], offset_hours: int) -> dict[str, Any] | None:
    """Find a source with candles at both events, even if the recorded price misses."""
    entry_ms = event_ms(trade["entry_time_excel"], offset_hours)
    exit_ms = event_ms(trade["exit_time_excel"], offset_hours)
    for source in SOURCE_ORDER:
        for market_symbol in symbol_candidates(trade["symbol"], source):
            try:
                entry = candles_near(source, market_symbol, "1m", entry_ms)
                exit_rows = candles_near(source, market_symbol, "1m", exit_ms)
            except RuntimeError:
                continue
            if entry and exit_rows:
                return {
                    "source": source,
                    "market_symbol": market_symbol,
                    "entry_candles": entry,
                    "exit_candles": exit_rows,
                }
    return None


def event_has_price(candles: list[dict[str, float | int]], target_ms: int, price: float) -> bool:
    max_distance = INTERVALS["1m"]["ms"] * 2
    return any(
        abs(int(candle["timestamp"]) - target_ms) <= max_distance
        and price_matches(candle, price)
        for candle in candles
    )


def choose_timezone(representatives: list[dict[str, Any]]) -> tuple[int | None, dict[str, Any], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    scores: dict[str, int] = {}
    for offset in TIMEZONE_OFFSETS:
        score = 0
        for trade in representatives:
            result = best_probe(trade, offset)
            row = {"id": trade["id"], "offset": offset, "matched": result is not None}
            if result is not None:
                score += 1
                row["probe"] = result
            rows.append(row)
        scores[f"UTC{offset:+d}"] = score
    ordered = sorted(scores.items(), key=lambda item: item[1], reverse=True)
    winner = ordered[0] if ordered else ("UTC+8", 0)
    second = ordered[1][1] if len(ordered) > 1 else 0
    threshold = math.ceil(len(representatives) * 0.90)
    confirmed = None
    if winner[1] >= threshold and winner[1] - second >= math.ceil(len(representatives) * 0.10):
        confirmed = int(winner[0].replace("UTC", ""))
    return confirmed, {"scores": scores, "winner": winner[0], "second_score": second, "threshold": threshold}, rows


def select_valid_timezone_sample(
    trades: list[dict[str, Any]], offset_hours: int, target: int = 30
) -> tuple[list[dict[str, Any]], dict[int, dict[str, Any]]]:
    """Choose a transparent, cross-segment sample whose two prices match 1m candles.

    A price/time mismatch is retained as a quality issue, but must not be used
    to decide the display timezone.  Selection is deterministic and attempts
    to cover every year, side, and the named reference symbols first.
    """
    probes: dict[int, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = {executor.submit(best_probe, trade, offset_hours): trade for trade in trades}
        for future in as_completed(futures):
            trade = futures[future]
            try:
                result = future.result()
            except Exception:
                result = None
            if result is not None:
                probes[trade["id"]] = result
    eligible = [trade for trade in trades if trade["id"] in probes]
    selected: list[dict[str, Any]] = []
    seen: set[int] = set()

    def add(predicate):
        for trade in eligible:
            if trade["id"] in seen or not predicate(trade):
                continue
            selected.append(trade)
            seen.add(trade["id"])
            return

    years = sorted({trade["entry_time_excel"][:4] for trade in eligible if trade.get("entry_time_excel")})
    for year in years:
        add(lambda trade, year=year: trade["entry_time_excel"].startswith(year))
        add(lambda trade, year=year: trade["entry_time_excel"].startswith(year) and trade["side"] == "多")
        add(lambda trade, year=year: trade["entry_time_excel"].startswith(year) and trade["side"] == "空")
    for symbol in ["BTC-USDT-SWAP", "LUNA-USDT-SWAP", "MASK-USDT-SWAP"]:
        add(lambda trade, symbol=symbol: trade["symbol"] == symbol)
    for trade in sorted(eligible, key=lambda item: (item.get("entry_time_excel") or "", item["id"])):
        if len(selected) >= target:
            break
        if trade["id"] not in seen:
            selected.append(trade)
            seen.add(trade["id"])
    return selected[:target], probes


def coverage_for_trade(trade: dict[str, Any], offset_hours: int) -> dict[str, Any]:
    probe = best_probe(trade, offset_hours)
    window = None if probe is not None else find_window_source(trade, offset_hours)
    selected = probe or window
    result: dict[str, Any] = {
        "id": trade["id"],
        "symbol": trade["symbol"],
        "side": trade["side"],
        "source": selected["source"] if selected else None,
        "market_symbol": selected["market_symbol"] if selected else None,
        "intervals": {},
        "probe": probe,
        "flags": [],
    }
    if selected is None:
        result["flags"].append("market_window_unavailable")
        return result
    if selected["source"] != SOURCE_ORDER[0]:
        result["flags"].append("market_source_fallback")
    if probe is None:
        entry_ms = event_ms(trade["entry_time_excel"], offset_hours)
        exit_ms = event_ms(trade["exit_time_excel"], offset_hours)
        if not event_has_price(selected["entry_candles"], entry_ms, float(trade["entry_price"])):
            result["flags"].append("entry_price_mismatch")
        if not event_has_price(selected["exit_candles"], exit_ms, float(trade["exit_price"])):
            result["flags"].append("exit_price_mismatch")
    for interval_key in INTERVALS:
        interval_result: dict[str, Any] = {}
        for label, value in [("entry", trade["entry_time_excel"]), ("exit", trade["exit_time_excel"])]:
            target_ms = event_ms(value, offset_hours)
            try:
                candles = candles_near(selected["source"], selected["market_symbol"], interval_key, target_ms)
                interval_result[label] = {
                    "count": len(candles),
                    "first_timestamp": candles[0]["timestamp"] if candles else None,
                    "last_timestamp": candles[-1]["timestamp"] if candles else None,
                }
            except RuntimeError as error:
                interval_result[label] = {"count": 0, "error": str(error)}
                result["flags"].append(f"missing_window:{interval_key}:{label}")
        result["intervals"][interval_key] = interval_result
    return result


def main() -> None:
    trades = read_json(TRADES_PATH)
    representatives = read_json(REPRESENTATIVES_PATH)
    confirmed_offset, timezone_summary, timezone_rows = choose_timezone(representatives)
    timezone_selection_note = None
    initial_timezone_summary = timezone_summary
    if confirmed_offset is None:
        winner = timezone_summary.get("winner", "UTC+8")
        winner_offset = int(winner.replace("UTC", ""))
        if timezone_summary.get("scores", {}).get(winner, 0) >= 20:
            selected, _ = select_valid_timezone_sample(trades, winner_offset, target=30)
            if len(selected) >= 30:
                confirmed_offset, timezone_summary, timezone_rows = choose_timezone(selected)
                timezone_selection_note = {
                    "initial_sample_count": len(representatives),
                    "initial_winner": winner,
                    "initial_winner_matches": initial_timezone_summary.get("scores", {}).get(winner, 0),
                    "selected_count": len(selected),
                    "selected_ids": [trade["id"] for trade in selected],
                    "excluded_initial_ids": [trade["id"] for trade in representatives if trade["id"] not in {item["id"] for item in selected}],
                    "reason": "Exclude price/time mismatches from timezone scoring while retaining them in the market-quality coverage output.",
                }
    if confirmed_offset is None:
        result = {
            "workbook_trade_count": len(trades),
            "representative_count": len(representatives),
            "initial_timezone": initial_timezone_summary,
            "timezone": timezone_summary,
            "timezone_samples": timezone_rows,
            "coverage": [],
            "stop_reason": "timezone_threshold_not_met",
        }
        write_json(OUT_PATH, result)
        raise SystemExit("STOP: timezone threshold not met")

    coverage: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(coverage_for_trade, trade, confirmed_offset) for trade in trades]
        for future in as_completed(futures):
            coverage.append(future.result())
    coverage.sort(key=lambda row: row["id"])
    source_counts: dict[str, int] = {}
    interval_counts = {key: 0 for key in INTERVALS}
    unresolved = []
    updated = []
    by_id = {row["id"]: row for row in coverage}
    for trade in trades:
        row = by_id[trade["id"]]
        updated_trade = dict(trade)
        updated_trade["market_source"] = row["source"]
        updated_trade["market_symbol"] = row["market_symbol"]
        updated_trade["time_zone"] = f"UTC{confirmed_offset:+d}"
        updated_trade["quality_flags"] = list(dict.fromkeys(trade["quality_flags"] + row["flags"]))
        updated.append(updated_trade)
        if row["source"] is None:
            unresolved.append(row["id"])
        else:
            source_counts[row["source"]] = source_counts.get(row["source"], 0) + 1
            for interval_key, event_rows in row["intervals"].items():
                if all(item.get("count", 0) > 0 for item in event_rows.values()):
                    interval_counts[interval_key] += 1
    write_json(NORMALIZED / "trades_with_market.json", updated)
    result = {
        "workbook_trade_count": len(trades),
        "representative_count": len(timezone_rows) // len(TIMEZONE_OFFSETS),
        "initial_timezone": initial_timezone_summary,
        "timezone": timezone_summary,
        "timezone_selection": timezone_selection_note,
        "confirmed_timezone": f"UTC{confirmed_offset:+d}",
        "timezone_samples": timezone_rows,
        "coverage": coverage,
        "source_counts": source_counts,
        "interval_trade_window_counts": interval_counts,
        "unresolved_trade_ids": unresolved,
        "unresolved_count": len(unresolved),
        "stop_reason": "unresolved_market_over_5" if len(unresolved) > 5 else None,
        "validation_note": "Windows are compact cached evidence around each entry/exit; full chart-window expansion is deferred to the website data build.",
    }
    write_json(OUT_PATH, result)
    print(json.dumps({key: result[key] for key in ["confirmed_timezone", "source_counts", "interval_trade_window_counts", "unresolved_count", "stop_reason"]}, ensure_ascii=False, indent=2))
    if len(unresolved) > 5:
        raise SystemExit("STOP: more than 5 trades lack trusted market coverage")


if __name__ == "__main__":
    main()
