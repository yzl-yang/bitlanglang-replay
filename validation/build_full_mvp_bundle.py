"""Merge the full 150-trade list with cached chart windows.

The ten-trade wide-window bundle is reused where available. Remaining
validated trades receive their cached evidence windows until their symbol
history chunks are expanded; no synthetic candles are created.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import validate_market as market  # noqa: E402

OUT = ROOT / "src" / "data" / "mvp-data.json"
WIDE = ROOT / "src" / "data" / "mvp-data.json"
POLICY = ROOT / "validation" / "normalized" / "trades_with_policy.json"
FINANCIALS = ROOT / "validation" / "normalized" / "trade_financials.json"
RELATIONSHIPS = ROOT / "validation" / "normalized" / "trade_relationships.json"


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def event_ms(value: str) -> int:
    return market.event_ms(value, 8)


def compact_windows(trade: dict) -> dict:
    if trade.get("market_status") != "available":
        return {}
    result: dict[str, list[dict]] = {}
    for interval_key in market.INTERVALS:
        combined: dict[int, dict] = {}
        for value in (trade["entry_time_excel"], trade["exit_time_excel"]):
            for candle in market.candles_near(trade["market_source"], trade["market_symbol"], interval_key, event_ms(value)):
                seconds = int(candle["timestamp"]) // 1000
                combined[seconds] = {
                    "time": seconds,
                    "open": candle["open"],
                    "high": candle["high"],
                    "low": candle["low"],
                    "close": candle["close"],
                    "volume": candle["volume"],
                }
        result[interval_key] = [combined[key] for key in sorted(combined)]
    return result


def main() -> None:
    policy = {int(row["id"]): row for row in read_json(POLICY)}
    financials = read_json(FINANCIALS)
    relations = read_json(RELATIONSHIPS)["index"]
    old_bundle = read_json(WIDE) if WIDE.exists() else {"trades": []}
    old_by_id = {int(row["id"]): row for row in old_bundle.get("trades", [])}
    symbol_ranges: dict[str, dict[str, str]] = {}
    selected = []
    for trade_id in sorted(policy):
        row = policy[trade_id]
        symbol = row["symbol"]
        base = symbol.split("-")[0]
        financial = financials.get(str(trade_id), {})
        bounds = symbol_ranges.setdefault(base, {"start": row["entry_time_excel"], "end": row["exit_time_excel"]})
        bounds["start"] = min(bounds["start"], row["entry_time_excel"])
        bounds["end"] = max(bounds["end"], row["exit_time_excel"])
        old = old_by_id.get(trade_id, {})
        candles = old.get("candles") if old.get("candles") else compact_windows(row)
        selected.append(
            {
                "id": trade_id,
                "symbol": symbol,
                "baseSymbol": base,
                "side": row["side"],
                "leverage": row["leverage"],
                "entryPrice": row["entry_price"],
                "exitPrice": row["exit_price"],
                "leveragedReturn": row["leveraged_return"],
                "pnlUsdt": row["pnl_usdt"],
                "feeUsd": financial.get("feeUsd"),
                "turnoverUsd": financial.get("turnoverUsd"),
                "maxPositionQuantity": financial.get("maxPositionQuantity"),
                "maxPositionValueUsd": financial.get("maxPositionValueUsd"),
                "maxMarginUsd": financial.get("maxMarginUsd"),
                "entryTime": row["entry_time_excel"],
                "exitTime": row["exit_time_excel"],
                "durationMinutes": row["duration_minutes"],
                "actualMove": row["actual_move"],
                "qualityFlags": row.get("quality_flags", []),
                "marketStatus": row.get("market_status", "unavailable"),
                "marketSource": row.get("market_source"),
                "marketSymbol": row.get("market_symbol"),
                "screenTag": "波动大于5%",
                "relationship": relations[str(trade_id)],
                "candles": candles,
            }
        )
    OUT.write_text(
        json.dumps(
            {
                "version": "mvp-v3-full-list",
                "filters": ["全部", "波动大于5%"],
                "tradeIds": [item["id"] for item in selected],
                "symbols": sorted(symbol_ranges),
                "symbolHistory": symbol_ranges,
                "trades": selected,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(json.dumps({"trade_count": len(selected), "symbol_count": len(symbol_ranges), "unavailable": [x["id"] for x in selected if x["marketStatus"] == "unavailable"], "candle_counts": {str(x["id"]): {k: len(v) for k, v in x["candles"].items()} for x in selected[:10]}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
