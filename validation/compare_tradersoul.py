"""Compare the curated workbook trades with TraderSoul's public langlang report.

This is a read-only public reference check. It writes only a compact comparison
artifact; it never sends the workbook or any private data to the site.
"""

from __future__ import annotations

import json
import math
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TRADES_PATH = ROOT / "validation" / "normalized" / "trades.json"
OUT_PATH = ROOT / "validation" / "reports" / "tradersoul_comparison.json"
URL = "https://tradersoul.cc/api/trade-report?trader=langlang"


def get_json(url: str):
    request = urllib.request.Request(url, headers={"User-Agent": "BitLanglangValidation/1.0"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)


def parse_excel_time(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=None)


def epoch_to_naive(value: int, offset_hours: int) -> datetime:
    return datetime.fromtimestamp(value, tz=timezone.utc).astimezone(
        timezone(timedelta(hours=offset_hours))
    ).replace(tzinfo=None)


def symbol_aliases(symbol: str) -> set[str]:
    base = symbol.split("-")[0].upper()
    return {base, f"{base}USD", f"{base}USDT", symbol.upper()}


def close_enough(a: float | None, b: float | None) -> bool:
    if a is None or b is None:
        return False
    tolerance = max(abs(a), abs(b), 1.0) * 1e-7
    return abs(a - b) <= tolerance


def main() -> None:
    trades = json.loads(TRADES_PATH.read_text(encoding="utf-8"))
    report = get_json(URL)
    closed = report.get("closedTrades", [])
    matches = []
    unmatched = []
    used: set[str] = set()
    side_map = {"多": {"buy", "long"}, "空": {"sell", "short"}}
    for trade in trades:
        candidates = []
        for item in closed:
            position_id = str(item.get("positionId") or "")
            if position_id in used:
                continue
            if str(item.get("symbol", "")).upper() not in symbol_aliases(str(trade["symbol"])):
                continue
            if str(item.get("side", "")).lower() not in side_map.get(trade["side"], set()):
                continue
            if not close_enough(float(item.get("openPrice")), trade["entry_price"]):
                continue
            if not close_enough(float(item.get("closePrice")), trade["exit_price"]):
                continue
            candidates.append(item)
        if not candidates:
            unmatched.append({"id": trade["id"], "symbol": trade["symbol"], "side": trade["side"]})
            continue
        item = candidates[0]
        used.add(str(item.get("positionId") or ""))
        excel_entry = parse_excel_time(trade["entry_time_excel"])
        excel_exit = parse_excel_time(trade["exit_time_excel"])
        offsets = {}
        for offset in [0, 2, 8, 9]:
            entry_diff = (epoch_to_naive(int(item["openTime"]), offset) - excel_entry).total_seconds()
            exit_diff = (epoch_to_naive(int(item["closeTime"]), offset) - excel_exit).total_seconds()
            offsets[f"UTC{offset:+d}"] = {
                "entry_diff_seconds": entry_diff,
                "exit_diff_seconds": exit_diff,
                "entry_abs_seconds": abs(entry_diff),
                "exit_abs_seconds": abs(exit_diff),
            }
        matches.append(
            {
                "id": trade["id"],
                "symbol": trade["symbol"],
                "side": trade["side"],
                "excel_entry": trade["entry_time_excel"],
                "excel_exit": trade["exit_time_excel"],
                "report_position_id": item.get("positionId"),
                "report_open_time": item.get("openTime"),
                "report_close_time": item.get("closeTime"),
                "report_open_price": item.get("openPrice"),
                "report_close_price": item.get("closePrice"),
                "offset_comparison": offsets,
            }
        )
    offset_scores = {}
    for key in ["UTC+0", "UTC+2", "UTC+8", "UTC+9"]:
        valid = [
            row
            for row in matches
            if row["offset_comparison"][key]["entry_abs_seconds"] <= 120
            and row["offset_comparison"][key]["exit_abs_seconds"] <= 120
        ]
        offset_scores[key] = {"matched_within_2m": len(valid), "matched_total": len(matches)}
    result = {
        "source_url": URL,
        "report_closed_trade_count": len(closed),
        "workbook_trade_count": len(trades),
        "price_side_matches": len(matches),
        "unmatched_count": len(unmatched),
        "unmatched": unmatched,
        "offset_scores": offset_scores,
        "matches": matches,
        "source_note": "TraderSoul app-context.js states that Tradify report timestamps align with market data after converting from UTC+2; this artifact independently compares matched price/side pairs against Excel display times.",
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: result[k] for k in ["report_closed_trade_count", "workbook_trade_count", "price_side_matches", "unmatched_count", "offset_scores"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
