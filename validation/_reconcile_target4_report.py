"""Reconcile an already-streamed target4 report against the current v13 contracts.

The expensive target4 scan stores every file-level metric in its report.  This
small offline step replays only the frame-contract layer after a validator
compatibility fix; it never opens candle files and never changes public data.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import validate_target4_data as validator  # noqa: E402


REPORT = ROOT / "validation/reports/target4_data_validation.json"
INDEX = ROOT / "public/data/history/index.json"


def main() -> None:
    report = json.loads(REPORT.read_text(encoding="utf-8"))
    index = json.loads(INDEX.read_text(encoding="utf-8"))
    trades = json.loads((ROOT / "src/data/mvp-data.json").read_text(encoding="utf-8"))["trades"]
    events = validator.expected_events(trades)
    symbols = index["symbols"]
    for row in report["fileValidation"]:
        base = row["symbol"]
        timeframe = row["timeframe"]
        frame = symbols[base]["timeframes"][timeframe]
        contract = validator.validate_frame_contract(
            frame,
            symbols[base],
            timeframe,
            row,
            index.get("sourceSegmentationVersion"),
            base=base,
            matched_candles={},
            fallback_proofs={},
            expected_frame_events=events.get((base, timeframe), []),
        )
        row["frameContract"] = contract
        raw_failed = any(
            int(row.get(field) or 0) > 0
            for field in (
                "duplicateCount",
                "outOfOrderCount",
                "misalignedTimestampCount",
                "invalidCandleCount",
                "adjacentPriceUnitAnomalyCount",
                "segmentCoverageMissCount",
            )
        ) or int(row.get("actualCount") or 0) != int(row.get("manifestCount") or 0)
        raw_failed = raw_failed or (int(row.get("gapCount") or 0) > 0 and not row.get("gapsDocumented"))
        row["status"] = "failed" if raw_failed or contract.get("status") != "passed" else "passed"

    history = report["history"]
    for timeframe, summary in history.items():
        rows = [row for row in report["fileValidation"] if row["timeframe"] == timeframe]
        summary["fileFailures"] = sum(row.get("status") != "passed" for row in rows)
        summary["frameContractFailures"] = sum(
            row.get("frameContract", {}).get("status") != "passed" for row in rows
        )
    checks = report["acceptanceChecks"]
    checks["noFileFailures"] = all(item["fileFailures"] == 0 for item in history.values())
    checks["sourceSegmentContracts"] = all(
        row["frameContract"]["sourceSegments"]["status"] == "passed"
        for row in report["fileValidation"]
    )
    checks["completeCoverageAudits"] = all(
        row["frameContract"]["coverageAudit"]["status"] == "passed"
        for row in report["fileValidation"]
    )
    checks["validEndpointContracts"] = all(
        row["frameContract"]["endpoint"]["status"] == "passed"
        for row in report["fileValidation"]
    )
    checks["sourceBoundaryFallbackContracts"] = all(
        row["frameContract"]["sourceBoundaryFallback"]["status"] == "passed"
        for row in report["fileValidation"]
    )
    checks["assetIdentityContracts"] = all(
        row["frameContract"]["assetIdentityEra"]["status"] == "passed"
        for row in report["fileValidation"]
    )
    report["generatedAt"] = index.get("generatedAt")
    report["status"] = "passed" if all(checks.values()) and not report.get("structuralErrors") and not report.get("fallbackProofErrors") else "partial"
    REPORT.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"status": report["status"], "checks": checks}, ensure_ascii=False))
    if report["status"] != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
