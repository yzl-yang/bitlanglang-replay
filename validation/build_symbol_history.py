"""Build source-priority history chunks for each symbol and timeframe.

The replay page must not call an exchange from the browser.  This script uses
the already validated source/contract for each symbol, downloads public OHLCV
history into the local HTTP cache, and writes one static JSON file per symbol
and timeframe under ``public/data/history``.  The generated index records
coverage and retrieval errors instead of silently treating an event window as
full history.

No candles are interpolated. A chunk that cannot be retrieved is recorded in
the manifest; the UI reports the missing history instead of disguising a
near-trade event window as full coverage.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import validate_market as market  # noqa: E402
import asset_identity  # noqa: E402
import exchange_adapters  # noqa: E402


POLICY_PATH = ROOT / "validation" / "normalized" / "trades_with_policy.json"
OUT_ROOT = ROOT / "public" / "data" / "history"
INDEX_PATH = OUT_ROOT / "index.json"
STATE_PATH = ROOT / "validation" / "history_build_state.json"

HISTORY_TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")
OKX_HISTORY_LIMIT = 300
# ``history-candles`` treats ``before`` and ``after`` as open boundaries.
# ``history_query_url`` expands them by one millisecond, so all 300 advertised
# rows are usable for the caller's inclusive [start_ms, end_ms] range.
OKX_USABLE_PAGE_SIZE = 300
# Kept for compatibility with older callers that pass a low-timeframe map.
# A lower-priority market must never replace an available OKX contract merely
# because it starts earlier or needs fewer requests.  Fallback is decided by
# a verified missing interval in the source-segmentation pipeline.
LOW_TIMEFRAMES = {"1m", "5m", "15m"}
# Keep every historical builder on the same venue order.  The OKX-first
# rebuild adds broader fallback adapters, while this legacy builder still
# only downloads the sources it explicitly knows how to retrieve.
SOURCE_PRIORITY = dict(exchange_adapters.SOURCE_PRIORITY)

# A few venues quote a contract on 1,000 underlying tokens while the workbook
# and canonical OKX symbols quote one token.  History files always store the
# workbook/canonical unit.  Keeping the factor in every frame makes the
# normalization explicit and prevents a future repair from mixing units.
ALIASED_PRICE_FACTORS = {
    f"{exchange_base}USDT": float(record["priceFactor"])
    for exchange_base, record in asset_identity.EXPLICIT_UNIT_ALIASES.items()
}


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, value: Any) -> None:
    """Atomically publish generated history and index JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(value, handle, ensure_ascii=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def event_ms(value: str) -> int:
    return market.event_ms(value, 8)


def floor_ms(value: int, interval_ms: int) -> int:
    return value - value % interval_ms


def safe_number(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def price_factor_for_symbol(symbol: str) -> float:
    return ALIASED_PRICE_FACTORS.get(symbol.upper(), 1.0)


def history_query_url(source: str, symbol: str, interval_key: str, start_ms: int, end_ms: int) -> str:
    """Use the largest safe page for each public endpoint."""
    interval = market.INTERVALS[interval_key][source]
    if source == "okx":
        # OKX excludes candles exactly equal to ``before`` and ``after``.
        # The pipeline contract is an inclusive range, so expand by 1 ms and
        # let the caller's staging layer clip any unexpected endpoint rows.
        before_ms = max(0, start_ms - 1)
        after_ms = end_ms + 1
        return (
            "https://www.okx.com/api/v5/market/history-candles"
            f"?instId={symbol}&bar={interval}&before={before_ms}&after={after_ms}&limit={OKX_HISTORY_LIMIT}"
        )
    if source in {"binance", "binance_spot"}:
        host_path = "https://api.binance.com/api/v3/klines" if source == "binance_spot" else "https://fapi.binance.com/fapi/v1/klines"
        return host_path + (
            f"?symbol={symbol}&interval={interval}&startTime={start_ms}&endTime={end_ms}&limit=1000"
        )
    category = "spot" if source == "bybit_spot" else "linear"
    return (
        f"https://api.bybit.com/v5/market/kline?category={category}"
        f"&symbol={symbol}&interval={interval}&start={start_ms}&end={end_ms}&limit=1000"
    )


def parse_listing_ms(source: str, symbol: str, payload: Any) -> int | None:
    if source == "okx":
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        value = rows[0].get("listTime") if rows else None
    elif source in {"binance", "binance_spot"}:
        rows = payload.get("symbols", []) if isinstance(payload, dict) else []
        row = next((item for item in rows if item.get("symbol") == symbol), None)
        # Futures expose ``onboardDate``. Spot exchangeInfo usually does not,
        # so callers that need a trustworthy spot start must probe the first
        # real kline (see backfill_history_source_segments.py) rather than
        # inventing a listing timestamp from metadata.
        value = row.get("onboardDate") if row else None
    else:
        rows = payload.get("result", {}).get("list", []) if isinstance(payload, dict) else []
        row = next((item for item in rows if item.get("symbol") == symbol), None)
        value = row.get("launchTime") if row else None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def listing_url(source: str, symbol: str) -> str:
    if source == "okx":
        return f"https://www.okx.com/api/v5/public/instruments?instType=SWAP&instId={symbol}"
    if source == "binance":
        return "https://fapi.binance.com/fapi/v1/exchangeInfo"
    if source == "binance_spot":
        return "https://api.binance.com/api/v3/exchangeInfo"
    category = "spot" if source == "bybit_spot" else "linear"
    return f"https://api.bybit.com/v5/market/instruments-info?category={category}&symbol={symbol}"


def get_listing_ms(source: str, symbol: str, payload_cache: dict[str, Any]) -> int | None:
    url = listing_url(source, symbol)
    if url not in payload_cache:
        try:
            payload_cache[url] = market.get_json(url)
        except RuntimeError:
            return None
    return parse_listing_ms(source, symbol, payload_cache[url])


def canonical_symbols(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Choose one validated market contract per base symbol."""
    choices: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        if row.get("market_status") != "available":
            continue
        base = str(row["symbol"]).split("-")[0].upper()
        symbol = str(row["market_symbol"])
        item = {
            "source": str(row["market_source"]),
            "marketSymbol": symbol,
            "priceFactor": price_factor_for_symbol(symbol),
        }
        if item not in choices.setdefault(base, []):
            choices[base].append(item)
    return {
        base: sorted(items, key=lambda item: SOURCE_PRIORITY.get(item["source"], 99))[0]
        for base, items in choices.items()
    }


def binance_history_contracts(cache: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Return same-base Binance perpetuals as explicit fallback candidates.

    The returned contracts are available to the offline segmentation and
    backfill pipeline, but they are never selected because a Binance file is
    larger, earlier, cheaper, or easier to request.  They may be used only
    after a corresponding higher-priority OKX interval is verified missing.
    """
    url = "https://fapi.binance.com/fapi/v1/exchangeInfo"
    if url not in cache:
        try:
            cache[url] = market.get_json(url)
        except RuntimeError:
            return {}
    payload = cache[url]
    result: dict[str, dict[str, Any]] = {}
    for row in payload.get("symbols", []) if isinstance(payload, dict) else []:
        if row.get("contractType") != "PERPETUAL" or row.get("quoteAsset") != "USDT":
            continue
        if row.get("status") not in {"TRADING", "SETTLING", "BREAK"}:
            continue
        base = str(row.get("baseAsset") or "").upper()
        symbol = str(row.get("symbol") or "")
        if base and symbol:
            result.setdefault(
                base,
                {
                    "source": "binance",
                    "marketSymbol": symbol,
                    "priceFactor": price_factor_for_symbol(symbol),
                    "historyCandidate": True,
                    "activeAtDiscovery": row.get("status") == "TRADING",
                },
            )
    # 1000-token contracts are the same underlying with an explicit unit
    # conversion. LUNC is intentionally *not* treated as LUNA: after the 2022
    # fork those are different assets and merging their prices would fabricate
    # history.
    for alias, record in asset_identity.EXPLICIT_UNIT_ALIASES.items():
        base = str(record["baseSymbol"])
        row = result.get(alias)
        if row and base not in result:
            result[base] = row
    return result


def bybit_history_contracts(cache: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Return same-base Bybit perpetuals as last-resort fallback candidates."""
    url = "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000"
    if url not in cache:
        try:
            cache[url] = market.get_json(url)
        except RuntimeError:
            return {}
    payload = cache[url]
    result: dict[str, dict[str, Any]] = {}
    rows = payload.get("result", {}).get("list", []) if isinstance(payload, dict) else []
    for row in rows:
        if row.get("contractType") != "LinearPerpetual" or row.get("quoteCoin") != "USDT":
            continue
        base = str(row.get("baseCoin") or "").upper()
        symbol = str(row.get("symbol") or "")
        if base and symbol:
            result.setdefault(
                base,
                {
                    "source": "bybit",
                    "marketSymbol": symbol,
                    "priceFactor": price_factor_for_symbol(symbol),
                    "historyCandidate": True,
                    "activeAtDiscovery": row.get("status") == "Trading",
                },
            )
    for alias, record in asset_identity.EXPLICIT_UNIT_ALIASES.items():
        base = str(record["baseSymbol"])
        row = result.get(alias)
        if row and base not in result:
            result[base] = row
    return result


def make_candle(
    source: str,
    row: dict[str, Any],
    price_factor: float = 1.0,
) -> dict[str, float | int] | None:
    try:
        timestamp = int(row["timestamp"])
        values = {key: safe_number(row[key]) for key in ("open", "high", "low", "close", "volume")}
    except (KeyError, TypeError, ValueError):
        return None
    if any(value is None for value in values.values()):
        return None
    normalized = {
        key: float(value) * price_factor if key in {"open", "high", "low", "close"} else float(value)
        for key, value in values.items()
    }
    return {"time": timestamp // 1000, **normalized}


def fetch_chunk(
    source: str,
    symbol: str,
    timeframe: str,
    start_ms: int,
    end_ms: int,
    price_factor: float | None = None,
) -> tuple[str, list[dict[str, float | int]], str | None]:
    url = history_query_url(source, symbol, timeframe, start_ms, end_ms)
    try:
        payload = market.get_json(url)
        parsed = market.parse_candles(source, payload)
        factor = price_factor_for_symbol(symbol) if price_factor is None else price_factor
        candles = [
            candle
            for row in parsed
            if (candle := make_candle(source, row, factor)) is not None
        ]
        return url, candles, None
    except (RuntimeError, TypeError, ValueError) as error:
        return url, [], str(error)


def build_symbol(
    base: str,
    contract: dict[str, Any],
    bounds: dict[str, str],
    listing_cache: dict[str, Any],
    timeframes: tuple[str, ...],
    worker_count: int,
    lower_timeframe_contracts: dict[str, dict[str, Any]],
    previous_frames: dict[str, dict[str, Any]] | None = None,
    post_trade_tail_days: int = 30,
    history_end_ms: int | None = None,
) -> dict[str, Any]:
    # ``lower_timeframe_contracts`` is retained as a call-compatible argument
    # for old scripts and tests.  It used to allow an earlier Binance/Bybit
    # listing to replace the validated contract globally.  That was the source
    # of the BTC chart mismatch: a full-history optimization silently changed
    # the venue.  Any fallback must now be represented by explicit source
    # segments, never by this global override.
    del lower_timeframe_contracts
    source = contract["source"]
    market_symbol = contract["marketSymbol"]
    listing_ms = get_listing_ms(source, market_symbol, listing_cache)
    fallback_start = event_ms(bounds["start"])
    start_ms = max(0, listing_ms or fallback_start)
    event_end_ms = event_ms(bounds["end"])
    end_ms = history_end_ms or (event_end_ms + max(0, post_trade_tail_days) * 24 * 60 * 60 * 1000)
    frames: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, Any]] = []
    for timeframe in timeframes:
        active_contract = contract
        active_source = active_contract["source"]
        active_market_symbol = active_contract["marketSymbol"]
        active_price_factor = float(
            active_contract.get("priceFactor", price_factor_for_symbol(active_market_symbol))
        )
        active_listing_ms = listing_ms
        interval_ms = int(market.INTERVALS[timeframe]["ms"])
        timeframe_start_ms = max(0, active_listing_ms or fallback_start)
        cursor = floor_ms(timeframe_start_ms, interval_ms)
        # Request one complete candle beyond the last recorded exit.  Public
        # history endpoints return candle openings, and their final page can
        # otherwise stop one bar before an exit that occurs inside the last
        # candle.
        end = (
            max(cursor, floor_ms(end_ms, interval_ms) - interval_ms)
            if history_end_ms
            else floor_ms(end_ms, interval_ms) + interval_ms
        )
        # OKX accepts 300 bars per request; Binance/Bybit accept 1000.  Keep
        # this stable across resumptions so cached pages can be reused and a
        # retry cannot accidentally create a different boundary partition.
        # Binance can return 1500 for some intervals, but its 1m/long-range
        # responses have been observed to cap at 1000.  A 1000-bar partition
        # is the safe common boundary and prevents silent 500-bar gaps.
        # OKX's open boundaries are expanded in ``history_query_url``; this
        # makes all 300 returned rows usable while keeping pages contiguous.
        page_size = OKX_USABLE_PAGE_SIZE if active_source == "okx" else 1000
        jobs: list[tuple[int, int]] = []
        while cursor <= end:
            chunk_end = min(end, cursor + (page_size - 1) * interval_ms)
            jobs.append((cursor, chunk_end))
            cursor = chunk_end + interval_ms
        combined: dict[int, dict[str, float | int]] = {}
        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            future_map = {
                executor.submit(
                    fetch_chunk,
                    active_source,
                    active_market_symbol,
                    timeframe,
                    start,
                    chunk_end,
                    active_price_factor,
                ): (start, chunk_end)
                for start, chunk_end in jobs
            }
            for future in as_completed(future_map):
                start, chunk_end = future_map[future]
                url, candles, error = future.result()
                for candle in candles:
                    if start <= int(candle["time"]) * 1000 <= chunk_end + interval_ms:
                        combined[int(candle["time"])] = candle
                if error:
                    errors.append({"timeframe": timeframe, "start": start, "end": chunk_end, "url": url, "error": error})
        file_path = OUT_ROOT / base / f"{timeframe}.json"
        previous_frame = (previous_frames or {}).get(timeframe, {})
        previous_factor = previous_frame.get("priceFactor")
        factor_compatible = (
            previous_factor is not None
            and math.isclose(float(previous_factor), active_price_factor, rel_tol=0, abs_tol=1e-15)
        ) or (previous_factor is None and active_price_factor == 1.0)
        if (
            previous_frame.get("source") == active_source
            and previous_frame.get("marketSymbol") == active_market_symbol
            and factor_compatible
            and file_path.exists()
        ):
            try:
                existing = read_json(file_path)
                if isinstance(existing, list):
                    for candle in existing:
                        if isinstance(candle, dict) and "time" in candle:
                            combined.setdefault(int(candle["time"]), candle)
            except (OSError, TypeError, ValueError, json.JSONDecodeError):
                pass
        ordered = [combined[key] for key in sorted(combined)]
        if ordered:
            write_json(file_path, ordered)
            frames[timeframe] = {
                "file": f"/data/history/{base}/{timeframe}.json",
                "count": len(ordered),
                "start": datetime.fromtimestamp(ordered[0]["time"], timezone.utc).isoformat(),
                "end": datetime.fromtimestamp(ordered[-1]["time"], timezone.utc).isoformat(),
                "requestedStart": datetime.fromtimestamp(timeframe_start_ms / 1000, timezone.utc).isoformat(),
                "requestedEnd": datetime.fromtimestamp(end / 1000, timezone.utc).isoformat(),
                "source": active_source,
                "marketSymbol": active_market_symbol,
                "priceFactor": active_price_factor,
                "sourceSelection": active_contract.get("sourceSelection", "canonical"),
                "eventProbe": active_contract.get("eventProbe"),
            }
        else:
            frames[timeframe] = {
                "file": None,
                "count": 0,
                "requestedStart": datetime.fromtimestamp(timeframe_start_ms / 1000, timezone.utc).isoformat(),
                "requestedEnd": datetime.fromtimestamp(end / 1000, timezone.utc).isoformat(),
                "source": active_source,
                "marketSymbol": active_market_symbol,
                "priceFactor": active_price_factor,
                "sourceSelection": active_contract.get("sourceSelection", "canonical"),
                "eventProbe": active_contract.get("eventProbe"),
            }
    return {
        "source": source,
        "marketSymbol": market_symbol,
        "requestedStart": datetime.fromtimestamp(start_ms / 1000, timezone.utc).isoformat(),
        "requestedEnd": datetime.fromtimestamp(end_ms / 1000, timezone.utc).isoformat(),
        "eventEnd": datetime.fromtimestamp(event_end_ms / 1000, timezone.utc).isoformat(),
        "historyEndMode": "latest-snapshot" if history_end_ms else "post-trade-tail",
        "postTradeTailDays": None if history_end_ms else max(0, post_trade_tail_days),
        "listingTime": datetime.fromtimestamp(listing_ms / 1000, timezone.utc).isoformat() if listing_ms else None,
        "priceFactor": float(contract.get("priceFactor", price_factor_for_symbol(market_symbol))),
        "timeframes": frames,
        "errors": errors,
    }


def probe_event_candle(
    contract: dict[str, Any],
    first_trade_ms: int,
) -> dict[str, Any] | None:
    """Return evidence only when the alternate has the exact event candle.

    Listing metadata is only a venue declaration; several contracts publish
    their first actual candle hours later.  Requiring the containing 1m candle
    keeps those false positives (notably ARB on Binance) on canonical OKX.
    """
    source = str(contract["source"])
    symbol = str(contract["marketSymbol"])
    interval_ms = int(market.INTERVALS["1m"]["ms"])
    expected_open = floor_ms(first_trade_ms, interval_ms)
    factor = float(contract.get("priceFactor", price_factor_for_symbol(symbol)))
    url, candles, error = fetch_chunk(
        source,
        symbol,
        "1m",
        expected_open - interval_ms,
        expected_open + interval_ms,
        factor,
    )
    if error:
        return None
    candle = next(
        (row for row in candles if int(row["time"]) * 1000 == expected_open),
        None,
    )
    if candle is None:
        return None
    return {
        "timeframe": "1m",
        "eventTime": datetime.fromtimestamp(first_trade_ms / 1000, timezone.utc).isoformat(),
        "candleTime": datetime.fromtimestamp(expected_open / 1000, timezone.utc).isoformat(),
        "url": url,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="*", help="optional base symbols for a bounded test")
    parser.add_argument("--timeframes", nargs="*", choices=HISTORY_TIMEFRAMES, default=list(HISTORY_TIMEFRAMES))
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--tail-days", type=int, default=30, help="exact post-trade context requested after the latest selected exit")
    parser.add_argument("--end-mode", choices=("latest", "tail"), default="latest", help="latest completed snapshot (default) or bounded post-trade tail")
    args = parser.parse_args()
    history_end_ms = int(datetime.now(timezone.utc).timestamp() * 1000) if args.end_mode == "latest" else None

    rows = read_json(POLICY_PATH)
    contracts = canonical_symbols(rows)
    bounds: dict[str, dict[str, str]] = {}
    for row in rows:
        if row.get("market_status") != "available":
            continue
        base = str(row["symbol"]).split("-")[0].upper()
        current = bounds.setdefault(base, {"start": row["entry_time_excel"], "end": row["exit_time_excel"]})
        current["start"] = min(current["start"], row["entry_time_excel"])
        current["end"] = max(current["end"], row["exit_time_excel"])

    wanted = set(args.symbols or contracts.keys())
    wanted &= set(contracts)
    listing_cache: dict[str, Any] = {}
    index = read_json(INDEX_PATH) if INDEX_PATH.exists() else {"version": "history-v2", "timeframes": list(HISTORY_TIMEFRAMES), "symbols": {}}
    # The manifest describes the product's complete timeframe surface even
    # when a resumed invocation is currently filling only one timeframe.
    index["timeframes"] = list(HISTORY_TIMEFRAMES)
    OUT_ROOT.mkdir(parents=True, exist_ok=True)

    for base in sorted(wanted):
        # The builder consumes the contract selected by the validated policy.
        # It no longer probes another venue here: a successful probe is not
        # proof that the alternate is the right source for every historical
        # window, and a temporary 429 is not proof that OKX is absent.
        lower_contracts = {}
        previous = index["symbols"].get(base, {})
        previous_frames = previous.get("timeframes", {}) if isinstance(previous, dict) else {}
        previous_errors = previous.get("errors", []) if isinstance(previous, dict) else []
        result = build_symbol(base, contracts[base], bounds[base], listing_cache, tuple(args.timeframes), max(1, args.workers), lower_contracts, previous_frames, max(0, args.tail_days), history_end_ms)
        result["timeframes"] = {**previous_frames, **result["timeframes"]}
        # A resumed run owns the timeframes requested on its command line.  Do
        # not carry stale page failures forward after a later retry succeeds;
        # preserve only failures for untouched timeframes, then merge the
        # freshly observed failures for the current run.
        previous_errors = [item for item in previous_errors if item.get("timeframe") not in set(args.timeframes)]
        error_map = {(item.get("timeframe"), item.get("start"), item.get("end")): item for item in previous_errors}
        error_map.update({(item.get("timeframe"), item.get("start"), item.get("end")): item for item in result.get("errors", [])})
        result["errors"] = [error_map[key] for key in sorted(error_map, key=lambda item: (str(item[0]), item[1] or 0, item[2] or 0))]
        index["symbols"][base] = result
        write_json(INDEX_PATH, index)
        write_json(STATE_PATH, {"completed": sorted(index["symbols"]), "updatedAt": datetime.now(timezone.utc).isoformat()})
        print(json.dumps({"symbol": base, "frames": {key: value.get("count", 0) for key, value in result["timeframes"].items()}, "errors": len(result["errors"])}, ensure_ascii=False), flush=True)

    index["symbolCount"] = len(index["symbols"])
    index["generatedAt"] = datetime.now(timezone.utc).isoformat()
    write_json(INDEX_PATH, index)
    print(json.dumps({"symbolCount": len(index["symbols"]), "index": str(INDEX_PATH)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
