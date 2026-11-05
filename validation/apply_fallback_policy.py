"""Apply only conservative fallback matches to the normalized policy artifact."""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "validation" / "normalized" / "trades_with_policy.json"
PROBE = ROOT / "validation" / "reports" / "fallback_market_probe.json"


def main() -> None:
    rows = json.loads(POLICY.read_text(encoding="utf-8"))
    probe = json.loads(PROBE.read_text(encoding="utf-8"))
    accepted = {int(row["id"]): row["accepted"] for row in probe["trades"] if row.get("accepted")}
    for row in rows:
        match = accepted.get(int(row["id"]))
        if not match:
            continue
        row["market_status"] = "available"
        row["market_source"] = match["market"]
        row["market_symbol"] = "CELUSDT"
        flags = [flag for flag in row.get("quality_flags", []) if flag != "market_window_unavailable"]
        if "market_source_fallback" not in flags:
            flags.append("market_source_fallback")
        row["quality_flags"] = flags
    POLICY.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"accepted": sorted(accepted), "available": sum(row.get("market_status") == "available" for row in rows), "unavailable": sum(row.get("market_status") == "unavailable" for row in rows)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
