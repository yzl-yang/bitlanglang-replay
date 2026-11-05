"""Extend each indexed symbol's requested end by a fixed post-trade window.

This changes only coverage metadata. Run ``repair_history_gaps.py`` afterward
to fetch every real candle between the current file end and the new boundary.
The original latest selected exit remains in ``eventEnd`` so repeated runs are
idempotent and never extend from an already-extended boundary.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

import repair_history_gaps as repair


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--latest", action="store_true", help="use the current UTC snapshot instead of eventEnd + days")
    args = parser.parse_args()
    days = max(0, args.days)
    index = repair.read_json(repair.INDEX_PATH)
    snapshot = datetime.now(timezone.utc)
    changed = 0
    for symbol in index.get("symbols", {}).values():
        baseline_value = symbol.get("eventEnd") or symbol.get("requestedEnd")
        if not baseline_value:
            continue
        baseline = datetime.fromisoformat(str(baseline_value).replace("Z", "+00:00"))
        requested = snapshot if args.latest else baseline + timedelta(days=days)
        symbol["eventEnd"] = baseline.isoformat()
        symbol["historyEndMode"] = "latest-snapshot" if args.latest else "post-trade-tail"
        symbol["postTradeTailDays"] = None if args.latest else days
        symbol["requestedEnd"] = requested.isoformat()
        for timeframe, frame in symbol.get("timeframes", {}).items():
            interval_ms = int(repair.market.INTERVALS[timeframe]["ms"])
            requested_ms = int(requested.timestamp() * 1000)
            last_complete_open = requested_ms - requested_ms % interval_ms - interval_ms if args.latest else requested_ms
            frame["requestedEnd"] = repair.iso_ms(max(0, last_complete_open))
        changed += 1
    if args.latest:
        index["historySnapshotAt"] = snapshot.isoformat()
    repair.write_json_atomic(repair.INDEX_PATH, index)
    print({
        "symbols": changed,
        "historyEndMode": "latest-snapshot" if args.latest else "post-trade-tail",
        "postTradeTailDays": None if args.latest else days,
        "historySnapshotAt": snapshot.isoformat() if args.latest else None,
    })


if __name__ == "__main__":
    main()
