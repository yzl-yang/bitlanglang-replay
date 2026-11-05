"""Build the 10-trade static MVP data bundle from validated artifacts and caches."""

from __future__ import annotations

import json
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import validate_market as market  # noqa: E402


SELECTED_IDS = [1, 2, 7, 8, 14, 18, 22, 36, 86, 99]
OUT = ROOT / "src" / "data" / "mvp-data.json"

# The validation pass intentionally keeps compact evidence windows.  The
# website needs a real replay window: enough candles before and after the
# trade to pan/zoom through the market rather than a handful of event candles.
CONTEXT_POINTS = {
    "1m": 240,
    "5m": 240,
    "15m": 240,
    "1h": 240,
    "4h": 180,
    "1d": 180,
}
CHUNK_POINTS = 90


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def event_ms(value: str) -> int:
    return market.event_ms(value, 8)


def chart_jobs(trade: dict, source: str, symbol: str) -> list[dict]:
    entry_ms = event_ms(trade["entry_time_excel"])
    exit_ms = event_ms(trade["exit_time_excel"])
    first_event = min(entry_ms, exit_ms)
    last_event = max(entry_ms, exit_ms)
    jobs = []
    for interval_key, interval in market.INTERVALS.items():
        interval_ms = int(interval["ms"])
        context_ms = CONTEXT_POINTS[interval_key] * interval_ms
        start_ms = first_event - context_ms
        end_ms = last_event + context_ms
        cursor = start_ms
        while cursor <= end_ms:
            chunk_end = min(end_ms, cursor + (CHUNK_POINTS - 1) * interval_ms)
            url = market.query_url(source, symbol, interval[ source ], cursor, chunk_end)
            jobs.append({"interval": interval_key, "url": url, "start": cursor, "end": chunk_end})
            cursor = chunk_end + interval_ms
    return jobs


def build_candle_windows(trade: dict, source: str, symbol: str, payloads: dict[str, object]) -> dict:
    windows = {}
    for job in chart_jobs(trade, source, symbol):
        combined = windows.setdefault(job["interval"], {})
        for candle in market.parse_candles(source, payloads[job["url"]]):
            seconds = int(candle["timestamp"]) // 1000
            combined[seconds] = {
                "time": seconds,
                "open": candle["open"],
                "high": candle["high"],
                "low": candle["low"],
                "close": candle["close"],
                "volume": candle["volume"],
            }
    return {key: [values[key] for key in sorted(values)] for key, values in windows.items()}


def main() -> None:
    trades = {int(row["id"]): row for row in read_json(ROOT / "validation" / "normalized" / "trades_with_policy.json")}
    relationships = read_json(ROOT / "validation" / "normalized" / "trade_relationships.json")["index"]
    selected = []
    jobs_by_trade: dict[int, list[dict]] = {}
    all_urls: dict[str, tuple[str, str]] = {}
    for trade_id in SELECTED_IDS:
        trade = trades[trade_id]
        relation = relationships[str(trade_id)]
        item = {
            "id": trade_id,
            "symbol": trade["symbol"],
            "baseSymbol": trade["symbol"].split("-")[0],
            "side": trade["side"],
            "leverage": trade["leverage"],
            "entryPrice": trade["entry_price"],
            "exitPrice": trade["exit_price"],
            "leveragedReturn": trade["leveraged_return"],
            "pnlUsdt": trade["pnl_usdt"],
            "entryTime": trade["entry_time_excel"],
            "exitTime": trade["exit_time_excel"],
            "durationMinutes": trade["duration_minutes"],
            "actualMove": trade["actual_move"],
            "qualityFlags": trade["quality_flags"],
            "marketStatus": trade.get("market_status", "unavailable"),
            "marketSource": trade.get("market_source"),
            "marketSymbol": trade.get("market_symbol"),
            "relationship": relation,
            "candles": {},
        }
        if item["marketStatus"] == "available":
            jobs = chart_jobs(trade, trade["market_source"], trade["market_symbol"])
            jobs_by_trade[trade_id] = jobs
            for job in jobs:
                all_urls[job["url"]] = (trade["market_source"], trade["market_symbol"])
        selected.append(item)

    payloads: dict[str, object] = {}
    # Keep the public history endpoint below its burst limit. Most requests
    # are already cached after the first pass, so two workers are enough.
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {executor.submit(market.get_json, url): url for url in all_urls}
        for future in as_completed(futures):
            url = futures[future]
            payloads[url] = future.result()

    for item in selected:
        if item["marketStatus"] == "available":
            item["candles"] = build_candle_windows(
                trades[item["id"]],
                trades[item["id"]]["market_source"],
                trades[item["id"]]["market_symbol"],
                payloads,
            )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({"version": "mvp-v2-wide-window", "timezone": "UTC+8", "tradeIds": SELECTED_IDS, "trades": selected}, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"trade_count": len(selected), "selected_ids": SELECTED_IDS, "unavailable": [item["id"] for item in selected if item["marketStatus"] == "unavailable"], "candle_counts": {str(item["id"]): {key: len(value) for key, value in item["candles"].items()} for item in selected}}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
