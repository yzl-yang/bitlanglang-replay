"""Extract the display fields that are present only in the source workbook.

The normalized market-validation records intentionally contain only the fields
needed to validate a trade and its candles.  The replay card also needs the
source's fee and maximum-position columns, so this small import keeps those
values traceable to the untouched workbook without making the browser read an
Excel file at runtime.
"""

from __future__ import annotations

import json
from pathlib import Path

from openpyxl import load_workbook


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "validation" / "normalized" / "trade_financials.json"


def as_number(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def main() -> None:
    workbook_path = next(Path("E:/").glob("bit*/000*/*2022.5~2024.6*.xlsx"))
    workbook = load_workbook(workbook_path, data_only=True, read_only=True)
    sheet_name = "5%波动以上单子" if "5%波动以上单子" in workbook.sheetnames else next(name for name in workbook.sheetnames if name.startswith("5%"))
    sheet = workbook[sheet_name]
    rows = sheet.iter_rows(values_only=True)
    next(rows)
    headers = list(next(rows))
    positions = {str(value).strip(): index for index, value in enumerate(headers) if value is not None}

    def value(row, header):
        index = positions.get(header)
        return row[index] if index is not None and index < len(row) else None

    result = {}
    for row in rows:
        trade_id = value(row, "序号")
        if trade_id is None:
            continue
        try:
            trade_id = int(trade_id)
        except (TypeError, ValueError):
            continue
        result[str(int(trade_id))] = {
            "feeUsd": as_number(value(row, "手续费 (USD)")),
            "turnoverUsd": as_number(value(row, "交易额 (USD)")),
            "maxPositionQuantity": as_number(value(row, "持仓量（最大时）")),
            "maxPositionValueUsd": as_number(value(row, "持仓价值（最大时）")),
            "maxMarginUsd": as_number(value(row, "保证金（最大时）")),
        }

    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"tradeCount": len(result), "output": str(OUT)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
