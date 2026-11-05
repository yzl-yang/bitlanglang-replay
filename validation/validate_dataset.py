"""Read-only profiling and normalization for the Bit浪浪 curated trade sheet.

This script never writes to the source workbook. It writes inspectable JSON
artifacts under validation/normalized and validation/reports.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from openpyxl import load_workbook


ROOT = Path(__file__).resolve().parents[1]
SOURCE = Path(r"E:\bit害害\000交易\1_2022.5~2024.6浪浪交易交割单数据3 (1).xlsx")
SHEET = "5%波动以上单子"
OUT = ROOT / "validation"
NORMALIZED = OUT / "normalized"
REPORTS = OUT / "reports"


def json_default(value: Any):
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, Path):
        return str(value)
    raise TypeError(f"not JSON serializable: {type(value)!r}")


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2, default=json_default),
        encoding="utf-8",
    )


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def as_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def iso(value: Any) -> str | None:
    return value.isoformat(sep=" ") if isinstance(value, datetime) else None


def load_rows() -> tuple[list[str], list[dict[str, Any]]]:
    workbook = load_workbook(SOURCE, read_only=True, data_only=True)
    if SHEET not in workbook.sheetnames:
        raise RuntimeError(f"missing sheet: {SHEET}; available={workbook.sheetnames}")
    sheet = workbook[SHEET]
    header_values = [cell.value for cell in next(sheet.iter_rows(min_row=2, max_row=2))]
    headers = [str(value).strip() if value is not None else "" for value in header_values]
    rows: list[dict[str, Any]] = []
    for values in sheet.iter_rows(min_row=3, values_only=True):
        if not values or values[0] is None:
            continue
        rows.append(dict(zip(headers, values)))
    return headers, rows


def normalize_row(row: dict[str, Any]) -> dict[str, Any]:
    entry = row.get("买入时间")
    exit_time = row.get("卖出时间")
    leverage = as_float(row.get("杠杆倍数"))
    leveraged_return = as_float(row.get("收益率"))
    actual_move = None
    if leverage not in (None, 0) and leveraged_return is not None:
        actual_move = abs(leveraged_return / leverage)
    duration = None
    if isinstance(entry, datetime) and isinstance(exit_time, datetime):
        duration = (exit_time - entry).total_seconds() / 60
    flags: list[str] = []
    required = ["交易对", "方向", "杠杆倍数", "开仓均价", "平仓均价", "收益率", "买入时间", "卖出时间"]
    for field in required:
        if row.get(field) in (None, ""):
            flags.append(f"missing:{field}")
    if actual_move is not None and actual_move < 0.05:
        flags.append("actual_move_below_5pct")
    if duration is not None and duration == 0:
        flags.append("zero_duration")
    if duration is not None and duration > 24 * 60:
        flags.append("duration_over_24h")
    if duration is not None and duration < 0:
        flags.append("negative_duration")
    return {
        "id": int(row["序号"]),
        "symbol": row.get("交易对"),
        "side": row.get("方向"),
        "leverage": leverage,
        "entry_price": as_float(row.get("开仓均价")),
        "exit_price": as_float(row.get("平仓均价")),
        "leveraged_return": leveraged_return,
        "pnl_usdt": as_float(row.get("收益 (USDT)")),
        "entry_time_excel": iso(entry),
        "exit_time_excel": iso(exit_time),
        "duration_minutes": duration,
        "actual_move": actual_move,
        "quality_flags": flags,
        "market_source": None,
        "market_symbol": None,
        "time_zone": None,
    }


def select_representatives(trades: list[dict[str, Any]], count: int = 30) -> list[dict[str, Any]]:
    """Deterministic coverage sample across years, symbols, sides and quality flags."""
    selected: list[dict[str, Any]] = []
    seen: set[int] = set()

    def add(predicate):
        for trade in trades:
            if trade["id"] in seen or not predicate(trade):
                continue
            selected.append(trade)
            seen.add(trade["id"])
            return

    years = sorted({trade["entry_time_excel"][:4] for trade in trades if trade["entry_time_excel"]})
    for year in years:
        add(lambda trade, year=year: trade["entry_time_excel"].startswith(year))
        add(lambda trade, year=year: trade["entry_time_excel"].startswith(year) and trade["side"] == "多")
        add(lambda trade, year=year: trade["entry_time_excel"].startswith(year) and trade["side"] == "空")
    for symbol in ["BTC-USDT-SWAP", "LUNA-USDT-SWAP", "MASK-USDT-SWAP"]:
        add(lambda trade, symbol=symbol: trade["symbol"] == symbol)
        add(lambda trade, symbol=symbol: trade["symbol"] == symbol and trade["duration_minutes"] == 0)
    add(lambda trade: "duration_over_24h" in trade["quality_flags"])
    add(lambda trade: trade["actual_move"] is not None and trade["actual_move"] > 0.30)
    add(lambda trade: trade["side"] == "空")
    add(lambda trade: trade["side"] == "多")
    for trade in sorted(trades, key=lambda item: (item["entry_time_excel"] or "", item["id"])):
        if len(selected) >= count:
            break
        if trade["id"] not in seen:
            selected.append(trade)
            seen.add(trade["id"])
    return selected[:count]


def profile() -> dict[str, Any]:
    headers, raw_rows = load_rows()
    trades = [normalize_row(row) for row in raw_rows]
    ids = [trade["id"] for trade in trades]
    symbols = Counter(trade["symbol"] for trade in trades)
    sides = Counter(trade["side"] for trade in trades)
    durations = [trade["duration_minutes"] for trade in trades if trade["duration_minutes"] is not None]
    moves = [trade["actual_move"] for trade in trades if trade["actual_move"] is not None]
    duplicate_ids = sorted(id_value for id_value, count in Counter(ids).items() if count > 1)
    duplicate_composite: dict[str, list[int]] = defaultdict(list)
    for trade in trades:
        key = "|".join(
            [
                str(trade["symbol"]),
                str(trade["side"]),
                str(trade["entry_time_excel"]),
                str(trade["exit_time_excel"]),
                str(trade["entry_price"]),
                str(trade["exit_price"]),
            ]
        )
        duplicate_composite[key].append(trade["id"])
    composite_dupes = {key: value for key, value in duplicate_composite.items() if len(value) > 1}
    flags = Counter(flag for trade in trades for flag in trade["quality_flags"])
    summary = {
        "source": str(SOURCE),
        "source_sha256": sha256(SOURCE),
        "sheet": SHEET,
        "headers": headers,
        "row_count": len(trades),
        "id_count": len(ids),
        "unique_id_count": len(set(ids)),
        "duplicate_ids": duplicate_ids,
        "duplicate_composite_count": len(composite_dupes),
        "side_counts": dict(sides),
        "unique_symbols": len(symbols),
        "top_symbols": symbols.most_common(15),
        "entry_time_min": min((trade["entry_time_excel"] for trade in trades if trade["entry_time_excel"]), default=None),
        "entry_time_max": max((trade["entry_time_excel"] for trade in trades if trade["entry_time_excel"]), default=None),
        "duration_minutes": {
            "min": min(durations) if durations else None,
            "median": statistics.median(durations) if durations else None,
            "max": max(durations) if durations else None,
            "zero_count": sum(value == 0 for value in durations),
            "over_24h_count": sum(value > 24 * 60 for value in durations),
        },
        "actual_move": {
            "min": min(moves) if moves else None,
            "median": statistics.median(moves) if moves else None,
            "max": max(moves) if moves else None,
            "at_least_5pct_count": sum(value >= 0.05 for value in moves),
            "below_5pct_count": sum(value < 0.05 for value in moves),
        },
        "quality_flag_counts": dict(flags),
        "composite_duplicates": composite_dupes,
        "representative_count": 30,
    }
    representatives = select_representatives(trades)
    write_json(NORMALIZED / "trades.json", trades)
    write_json(NORMALIZED / "representatives.json", representatives)
    write_json(REPORTS / "profile.json", summary)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", choices=["profile"], default="profile")
    args = parser.parse_args()
    if args.stage == "profile":
        summary = profile()
        print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
