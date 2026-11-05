"""Validate the full target-three static data contract."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "validation" / "normalized" / "trades_with_policy.json"
BUNDLE = ROOT / "src" / "data" / "mvp-data.json"
HISTORY_INDEX = ROOT / "public" / "data" / "history" / "index.json"
FALLBACK = ROOT / "validation" / "reports" / "fallback_market_probe.json"
APP = ROOT / "src" / "App.tsx"
OUT = ROOT / "validation" / "reports" / "target3_data_validation.json"


def read(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def main() -> None:
    policy = read(POLICY)
    bundle = read(BUNDLE)
    history = read(HISTORY_INDEX)
    fallback = read(FALLBACK)
    errors: list[str] = []
    ids = [int(row["id"]) for row in policy]
    if len(policy) != 150 or ids != list(range(1, 151)) or len(set(ids)) != 150:
        errors.append("policy ids are not exactly 1..150")
    if len(bundle.get("trades", [])) != 150 or bundle.get("tradeIds") != ids:
        errors.append("bundle trade ids/count mismatch")
    if bundle.get("filters") != ["全部", "波动大于5%"]:
        errors.append("screen filters mismatch")
    if any(row.get("screenTag") != "波动大于5%" for row in bundle["trades"]):
        errors.append("screen tag missing")
    policy_by_id = {int(row["id"]): row for row in policy}
    bundle_by_id = {int(row["id"]): row for row in bundle["trades"]}
    unavailable = sorted(row["id"] for row in policy if row.get("market_status") == "unavailable")
    available = sorted(row["id"] for row in policy if row.get("market_status") == "available")
    if unavailable != [22, 86, 87, 89, 99, 147]:
        errors.append(f"unavailable ids mismatch: {unavailable}")
    if len(available) != 144:
        errors.append(f"available count mismatch: {len(available)}")
    for trade_id in available:
        item = bundle_by_id[trade_id]
        for timeframe in ("1m", "5m", "15m", "1h", "4h", "1d"):
            if not item.get("candles", {}).get(timeframe):
                errors.append(f"missing event window {trade_id}/{timeframe}")
        if item.get("marketStatus") != "available":
            errors.append(f"bundle status mismatch {trade_id}")
    for trade_id in unavailable:
        item = bundle_by_id[trade_id]
        if item.get("marketStatus") != "unavailable" or item.get("candles"):
            errors.append(f"unavailable record was drawable {trade_id}")

    available_bases = {str(policy_by_id[trade_id]["symbol"]).split("-")[0] for trade_id in available}
    history_bases = set(history.get("symbols", {}))
    if history_bases != available_bases:
        errors.append(f"history symbols mismatch: missing={sorted(available_bases-history_bases)} extra={sorted(history_bases-available_bases)}")
    history_files = 0
    history_candle_count = 0
    for base, info in history.get("symbols", {}).items():
        for timeframe in ("1h", "4h", "1d"):
            frame = info.get("timeframes", {}).get(timeframe, {})
            if not frame.get("count") or not frame.get("file"):
                errors.append(f"empty history frame {base}/{timeframe}")
                continue
            target = ROOT / "public" / frame["file"].lstrip("/")
            if not target.exists():
                errors.append(f"missing history file {target}")
                continue
            history_files += 1
            history_candle_count += int(frame["count"])
    accepted = sorted(int(row["id"]) for row in fallback["trades"] if row.get("accepted"))
    if accepted != [138, 139, 143]:
        errors.append(f"fallback acceptance mismatch: {accepted}")
    if not all(bundle_by_id[trade_id].get("marketSource") == "bybit_spot" for trade_id in accepted):
        errors.append("fallback source not carried into bundle")
    app_text = APP.read_text(encoding="utf-8")
    if "${parts.year}年${parts.month}月${parts.day}日 ${parts.hour}:${parts.minute}" not in app_text:
        errors.append("full date axis formatter missing")
    source_path = Path(r"E:\bit害害\000交易\1_2022.5~2024.6浪浪交易交割单数据3 (1).xlsx")
    source_hash = hashlib.sha256(source_path.read_bytes()).hexdigest() if source_path.exists() else None
    result = {
        "status": "passed" if not errors else "failed",
        "tradeCount": len(policy),
        "availableCount": len(available),
        "unavailableCount": len(unavailable),
        "unavailableIds": unavailable,
        "symbolCount": len({str(row["symbol"]).split("-")[0] for row in policy}),
        "historySymbolCount": len(history_bases),
        "historyFileCount": history_files,
        "historyCandleCount": history_candle_count,
        "fallbackAcceptedIds": accepted,
        "sourceExcelSha256": source_hash,
        "errors": errors,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False))
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
