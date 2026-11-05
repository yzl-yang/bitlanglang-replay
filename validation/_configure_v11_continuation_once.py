from __future__ import annotations

import copy
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import orchestrate_full_history_stage as orch


ROOT = Path("validation/staging/full-history-20260815-v11").resolve()
PLAN_PATH = ROOT / "orchestration-plan.json"
STATE_PATH = ROOT / "orchestration-state.json"
SPLITS = [{
    "baseSymbol": "MATIC",
    "contractSource": "binance_spot",
    "source": "binance_spot",
    "marketSymbol": "MATICUSDT",
    "gapStartMs": 1619323260000,
    "splitMs": 1619323320000,
    "gapEndMs": 1619340300000,
    "reason": "v10 frozen partial-success residual requires an exact continuation request",
    "supersededResultSha256": "d7636a940409efef3db1234198ab41c73b54f3d31cae5d4414c6d1985cbfc747",
}]


def main() -> None:
    plan = orch.read_json(PLAN_PATH)
    state = orch.read_json(STATE_PATH)
    current_toolchain = orch.build_toolchain_binding()
    plan["toolchain"] = current_toolchain
    plan["apiRepairContinuationSplits"] = copy.deepcopy(SPLITS)
    plan["generatedAt"] = datetime.now(timezone.utc).isoformat()
    orch.write_json_atomic(PLAN_PATH, plan)
    plan_sha = orch.sha256_file(PLAN_PATH)
    for name in ("archive-cache-lock.json", "archive-prefetch-audit.json"):
        path = ROOT / name
        data = orch.read_json(path)
        data["orchestrationSha256"] = plan_sha
        orch.write_json_atomic(path, data)
    lock_sha = orch.sha256_file(ROOT / "archive-cache-lock.json")
    prefetch_sha = orch.sha256_file(ROOT / "archive-prefetch-audit.json")
    state["updatedAt"] = datetime.now(timezone.utc).isoformat()
    state["orchestrationSha256"] = plan_sha
    state["toolchainBundleSha256"] = current_toolchain["bundleSha256"]
    state["cacheLockSha256"] = lock_sha
    state["prefetchReportSha256"] = prefetch_sha
    state["v9RepairContinuationSplits"] = copy.deepcopy(SPLITS)
    orch.write_json_atomic(STATE_PATH, state)
    print(json.dumps({
        "planSha256": plan_sha,
        "toolchainBundleSha256": current_toolchain["bundleSha256"],
        "cacheLockSha256": lock_sha,
        "prefetchReportSha256": prefetch_sha,
        "splitCount": len(SPLITS),
    }, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
