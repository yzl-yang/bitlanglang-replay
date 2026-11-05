"""Probe non-primary markets for the nine retained unavailable records.

This is deliberately conservative: a fallback is accepted only when both
entry and exit events have a nearby 1-minute candle whose range contains the
recorded price.  A listed symbol, a daily chart, or a rough visual similarity
is not enough to change the unavailable policy.
"""

from __future__ import annotations

import hashlib
import json
import math
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "validation" / "normalized" / "trades_with_policy.json"
OUT = ROOT / "validation" / "reports" / "fallback_market_probe.json"
CACHE = ROOT / "validation" / "market_cache" / "fallback"


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def event_ms(value: str) -> int:
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone(timedelta(hours=8))).timestamp() * 1000)


def cache_path(url: str) -> Path:
    return CACHE / f"{hashlib.sha256(url.encode('utf-8')).hexdigest()}.json"


def request(url: str) -> tuple[str, Any]:
    target = cache_path(url)
    if target.exists():
        try:
            return "ok", read_json(target)
        except json.JSONDecodeError:
            target.unlink()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "BitLanglangFallbackValidation/1.0", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=25) as response:
            payload = json.loads(response.read())
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        return "ok", payload
    except urllib.error.HTTPError as error:
        body = error.read().decode("utf-8", errors="replace")[:500]
        return f"http_{error.code}", body
    except Exception as error:  # network/TLS errors are evidence too
        return "error", f"{type(error).__name__}: {error}"


def urls(base: str, entry: int, exit: int) -> list[tuple[str, str]]:
    start = entry - 180_000
    end = exit + 180_000
    start_s, end_s = start // 1000, end // 1000
    return [
        ("okx_spot", f"https://www.okx.com/api/v5/market/history-candles?instId={base}-USDT&bar=1m&before={start}&after={end}&limit=100"),
        ("gate_spot", f"https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={base}_USDT&interval=1m&from={start_s}&to={end_s}&limit=1000"),
        ("gate_futures", f"https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract={base}_USDT&interval=1m&from={start_s}&to={end_s}&limit=1000"),
        ("mexc_spot", f"https://api.mexc.com/api/v3/klines?symbol={base}USDT&interval=1m&startTime={start}&endTime={end}&limit=1000"),
        ("mexc_contract", f"https://contract.mexc.com/api/v1/contract/kline/{base}_USDT?interval=Min1&start={start_s}&end={end_s}"),
        ("bybit_spot", f"https://api.bybit.com/v5/market/kline?category=spot&symbol={base}USDT&interval=1&start={start}&end={end}&limit=1000"),
        ("bybit_linear", f"https://api.bybit.com/v5/market/kline?category=linear&symbol={base}USDT&interval=1&start={start}&end={end}&limit=1000"),
        ("kucoin_spot", f"https://api.kucoin.com/api/v1/market/candles?type=1min&symbol={base}-USDT&startAt={start_s}&endAt={end_s}"),
    ]


def parse_rows(kind: str, payload: Any) -> list[dict[str, float | int]]:
    if kind == "okx_spot":
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        return [{"time": int(row[0]), "open": float(row[1]), "high": float(row[2]), "low": float(row[3]), "close": float(row[4])} for row in rows if len(row) >= 5]
    if kind == "gate_spot":
        rows = payload if isinstance(payload, list) else []
        # Gate: timestamp, volume, close, high, low, open, amount, ...
        return [{"time": int(row[0]) * 1000, "open": float(row[5]), "high": float(row[3]), "low": float(row[4]), "close": float(row[2])} for row in rows if len(row) >= 6]
    if kind == "mexc_spot":
        rows = payload if isinstance(payload, list) else []
        return [{"time": int(row[0]), "open": float(row[1]), "high": float(row[2]), "low": float(row[3]), "close": float(row[4])} for row in rows if len(row) >= 5]
    if kind == "mexc_contract":
        data = payload.get("data", {}) if isinstance(payload, dict) else {}
        times = data.get("time", [])
        return [{"time": int(times[index]) * 1000, "open": float(data["open"][index]), "high": float(data["high"][index]), "low": float(data["low"][index]), "close": float(data["close"][index])} for index in range(len(times))]
    if kind.startswith("bybit"):
        rows = payload.get("result", {}).get("list", []) if isinstance(payload, dict) else []
        return [{"time": int(row[0]), "open": float(row[1]), "high": float(row[2]), "low": float(row[3]), "close": float(row[4])} for row in rows if len(row) >= 5]
    if kind == "kucoin_spot":
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        return [{"time": int(row[0]) * 1000, "open": float(row[1]), "close": float(row[2]), "high": float(row[3]), "low": float(row[4])} for row in rows if len(row) >= 5]
    return []


def match(rows: list[dict[str, float | int]], target_ms: int, price: float) -> dict[str, Any] | None:
    tolerance = max(abs(price) * 0.005, 1e-12)
    candidates = [
        row for row in rows
        if abs(int(row["time"]) - target_ms) <= 120_000
        and float(row["low"]) - tolerance <= price <= float(row["high"]) + tolerance
    ]
    if not candidates:
        return None
    row = min(candidates, key=lambda item: abs(int(item["time"]) - target_ms))
    return {"candleTime": int(row["time"]), "distanceSeconds": abs(int(row["time"]) - target_ms) / 1000, "low": row["low"], "high": row["high"]}


def main() -> None:
    unavailable = [row for row in read_json(POLICY) if row.get("market_status") == "unavailable"]
    report: dict[str, Any] = {"timezone": "UTC+8", "rule": "both 1m events within 120 seconds and price inside candle range within 0.5%", "trades": []}
    for trade in unavailable:
        entry = event_ms(trade["entry_time_excel"])
        exit = event_ms(trade["exit_time_excel"])
        attempts = []
        accepted = None
        for kind, url in urls(trade["symbol"].split("-")[0], entry, exit):
            status, payload = request(url)
            rows: list[dict[str, float | int]] = []
            parse_error = None
            if status == "ok":
                try:
                    rows = parse_rows(kind, payload)
                except (TypeError, ValueError, KeyError, IndexError) as error:
                    parse_error = f"{type(error).__name__}: {error}"
            entry_match = match(rows, entry, float(trade["entry_price"])) if rows else None
            exit_match = match(rows, exit, float(trade["exit_price"])) if rows else None
            attempt = {"market": kind, "status": status, "rowCount": len(rows), "entryMatch": entry_match, "exitMatch": exit_match}
            if parse_error:
                attempt["parseError"] = parse_error
            if status != "ok":
                attempt["detail"] = str(payload)
            attempts.append(attempt)
            # A zero-duration source row must resolve to the same minute.  A
            # different adjacent candle would silently turn a timestamp
            # ambiguity into a fabricated exit event.
            zero_duration_ok = (
                entry != exit
                or (
                    entry_match is not None
                    and exit_match is not None
                    and entry_match["candleTime"] == exit_match["candleTime"]
                )
            )
            if entry_match and exit_match and zero_duration_ok and accepted is None:
                accepted = {"market": kind, "entry": entry_match, "exit": exit_match}
        report["trades"].append({"id": trade["id"], "symbol": trade["symbol"], "accepted": accepted, "attempts": attempts})
    report["acceptedIds"] = [row["id"] for row in report["trades"] if row["accepted"]]
    report["retainedUnavailableIds"] = [row["id"] for row in report["trades"] if not row["accepted"]]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"acceptedIds": report["acceptedIds"], "retainedUnavailableIds": report["retainedUnavailableIds"], "path": str(OUT)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
