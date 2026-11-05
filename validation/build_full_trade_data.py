"""Build the full 150-trade metadata bundle for the replay UI.

Chart candles stay in separate history resources so the list can load all
trades without bundling one giant JSON object into the first paint.
"""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "src" / "data" / "trades-150.json"


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def main() -> None:
    trades = read_json(ROOT / "validation" / "normalized" / "trades_with_policy.json")
    financials = read_json(ROOT / "validation" / "normalized" / "trade_financials.json")
    relationships = read_json(ROOT / "validation" / "normalized" / "trade_relationships.json")["index"]
    selected = []
    for row in trades:
        trade_id = int(row["id"])
        symbol = row["symbol"]
        financial = financials.get(str(trade_id), {})
        selected.append(
            {
                "id": trade_id,
                "symbol": symbol,
                "baseSymbol": symbol.split("-")[0],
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
                "relationship": relationships[str(trade_id)],
            }
        )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(
        json.dumps(
            {
                "version": "trades-150-v1",
                "filters": ["全部", "波动大于5%"],
                "tradeIds": [item["id"] for item in selected],
                "symbols": sorted({item["baseSymbol"] for item in selected}),
                "trades": selected,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(
        json.dumps(
            {
                "trade_count": len(selected),
                "symbol_count": len({item["baseSymbol"] for item in selected}),
                "unavailable": [item["id"] for item in selected if item["marketStatus"] == "unavailable"],
                "filters": ["全部", "波动大于5%"],
            },
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
