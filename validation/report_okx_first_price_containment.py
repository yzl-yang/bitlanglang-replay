"""Report strict trade-price containment against the final local history.

The existing full-event audit checks event-bucket presence and price units.  It
does not assert that a fill price is between the matched candle's low/high.
This read-only report adds that diagnostic without changing the established
assessment contract or any trade data.
"""

from __future__ import annotations

import argparse
import json
import math
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TRADES = ROOT / "src" / "data" / "trades-all.assessed.json"
DEFAULT_EVENTS = ROOT / "validation" / "reports" / "okx_first_trade_event_validation.json"
DEFAULT_INDEX = ROOT / "public-runtime" / "data" / "history-v2" / "index.json"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "okx_first_price_containment.json"
TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def parse_iso_seconds(value: Any) -> int | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())
    except (TypeError, ValueError, OverflowError):
        return None


def segment_at(frame: dict[str, Any], timestamp: int) -> dict[str, Any] | None:
    for raw in frame.get("sourceSegments", []) if isinstance(frame.get("sourceSegments"), list) else []:
        if not isinstance(raw, dict):
            continue
        start = parse_iso_seconds(raw.get("start"))
        end = parse_iso_seconds(raw.get("end"))
        if start is not None and timestamp >= start and (end is None or timestamp < end):
            return raw
    return None


def event_source(index: dict[str, Any], base: str, timeframe: str, expected_candle: Any) -> dict[str, Any]:
    symbols = index.get("symbols") if isinstance(index.get("symbols"), dict) else {}
    frame = symbols.get(base, {}).get("timeframes", {}).get(timeframe) if isinstance(symbols.get(base), dict) else None
    timestamp = parse_iso_seconds(expected_candle)
    if not isinstance(frame, dict) or timestamp is None:
        return {"source": None, "marketSymbol": None, "selectionReason": None}
    segment = segment_at(frame, timestamp)
    if segment is None:
        return {"source": frame.get("source"), "marketSymbol": frame.get("marketSymbol"), "selectionReason": "frame-default"}
    return {
        "source": segment.get("source"),
        "marketSymbol": segment.get("marketSymbol"),
        "selectionReason": segment.get("selectionReason"),
    }


def build_report(trades_payload: dict[str, Any], events_payload: dict[str, Any], index: dict[str, Any]) -> dict[str, Any]:
    trades = trades_payload.get("trades") if isinstance(trades_payload, dict) else None
    event_trades = events_payload.get("trades") if isinstance(events_payload, dict) else None
    if not isinstance(trades, list) or not isinstance(event_trades, list):
        raise ValueError("trade or event report has no trades array")
    trade_by_key = {
        row.get("canonicalKey"): row
        for row in trades
        if isinstance(row, dict) and isinstance(row.get("canonicalKey"), str)
    }
    total = 0
    comparable = 0
    contained = 0
    outside = 0
    no_candle = 0
    by_timeframe: dict[str, Counter[str]] = {timeframe: Counter() for timeframe in TIMEFRAMES}
    by_base: Counter[str] = Counter()
    by_source_pair: Counter[str] = Counter()
    outside_samples: list[dict[str, Any]] = []
    selected: dict[str, list[dict[str, Any]]] = {"full:254": [], "full:14": []}

    for trade_report in event_trades:
        if not isinstance(trade_report, dict):
            continue
        canonical = str(trade_report.get("canonicalKey") or "")
        base = str(trade_report.get("baseSymbol") or "").upper()
        trade = trade_by_key.get(canonical, {})
        audit_source = trade.get("marketSource")
        audit_symbol = trade.get("marketSymbol")
        for timeframe, sides in (trade_report.get("timeframes") or {}).items():
            if timeframe not in TIMEFRAMES or not isinstance(sides, dict):
                continue
            for side, event in sides.items():
                if not isinstance(event, dict):
                    continue
                total += 1
                low = event.get("candleLow")
                high = event.get("candleHigh")
                price = event.get("price")
                source = event_source(index, base, timeframe, event.get("expectedCandle"))
                status = str(event.get("status") or "unknown")
                detail = {
                    "canonicalKey": canonical,
                    "baseSymbol": base,
                    "event": side,
                    "timeframe": timeframe,
                    "eventTime": event.get("eventTime"),
                    "expectedCandle": event.get("expectedCandle"),
                    "price": price,
                    "candleLow": low,
                    "candleHigh": high,
                    "eventGateStatus": status,
                    "auditMarketSource": audit_source,
                    "auditMarketSymbol": audit_symbol,
                    "chartSource": source.get("source"),
                    "chartMarketSymbol": source.get("marketSymbol"),
                    "chartSelectionReason": source.get("selectionReason"),
                }
                if isinstance(price, (int, float)) and not isinstance(price, bool) and math.isfinite(float(price)) and isinstance(low, (int, float)) and isinstance(high, (int, float)):
                    comparable += 1
                    is_contained = float(low) <= float(price) <= float(high)
                    detail["priceContained"] = is_contained
                    by_timeframe[timeframe]["contained" if is_contained else "outside"] += 1
                    by_source_pair[f"{audit_source or 'unknown'} -> {source.get('source') or 'unknown'}"] += 1
                    if is_contained:
                        contained += 1
                    else:
                        outside += 1
                        by_base[base] += 1
                        if len(outside_samples) < 100:
                            detail["relativeDistanceToRange"] = (
                                (float(low) - float(price)) / float(price)
                                if float(price) < float(low)
                                else (float(price) - float(high)) / float(price)
                            )
                            outside_samples.append(detail)
                else:
                    no_candle += 1
                    detail["priceContained"] = None
                    by_timeframe[timeframe]["no-candle"] += 1
                if canonical in selected:
                    selected[canonical].append(detail)

    return {
        "version": "okx-first-price-containment-v1",
        "status": "findings" if outside or no_candle else "passed",
        "interpretation": "This is a diagnostic of fill-price containment, not a request to modify trade records.",
        "summary": {
            "totalEvents": total,
            "comparableEvents": comparable,
            "containedEvents": contained,
            "outsideCandleRangeEvents": outside,
            "missingCandleOrInvalidPriceEvents": no_candle,
            "containmentRateAmongComparable": contained / comparable if comparable else None,
        },
        "byTimeframe": {timeframe: dict(sorted(counter.items())) for timeframe, counter in by_timeframe.items()},
        "outsideByBase": dict(by_base.most_common()),
        "auditSourceToChartSource": dict(by_source_pair.most_common()),
        "selectedTrades": selected,
        "outsideSamples": outside_samples,
        "inputs": {
            "tradeEventReport": str(DEFAULT_EVENTS),
            "historyV2Index": str(DEFAULT_INDEX),
        },
    }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", type=Path, default=DEFAULT_TRADES)
    parser.add_argument("--events", type=Path, default=DEFAULT_EVENTS)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    report = build_report(read_json(args.trades), read_json(args.events), read_json(args.index))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({key: value for key, value in report.items() if key not in {"selectedTrades", "outsideSamples"}}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
