from __future__ import annotations

import copy
import hashlib
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import orchestrate_full_history_stage as orch


SRC = Path("validation/staging/full-history-20260815-v12").resolve()
DST = Path("validation/staging/full-history-20260815-v13").resolve()
CONTROL_FILES = (
    "archive-apply-report.json",
    "archive-cache-lock.json",
    "archive-prefetch-audit.json",
    "bootstrap-staging-manifest.json",
)


def replace_tree(value, old: str, new: str):
    if isinstance(value, str):
        return value.replace(old, new)
    if isinstance(value, list):
        return [replace_tree(item, old, new) for item in value]
    if isinstance(value, dict):
        return {key: replace_tree(item, old, new) for key, item in value.items()}
    return value


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> None:
    if not SRC.is_dir() or not (SRC / "public").is_dir():
        raise RuntimeError("v12 source stage is missing")
    if DST.exists():
        raise RuntimeError("v13 target already exists")
    old_state = orch.read_json(SRC / "orchestration-state.json")
    old_result_path = SRC / "bounded-api-repair-report-v9.json"
    if old_state.get("phase") != "repair-v9-running" or not old_result_path.is_file():
        raise RuntimeError("v12 must be the frozen incomplete repair stage")
    old_result = orch.read_json(old_result_path)
    if old_result.get("status") != "incomplete" or old_result.get("historyIndexStateCommitted") is not False:
        raise RuntimeError("v12 result is not uncommitted incomplete evidence")
    for name in CONTROL_FILES + ("orchestration-plan.json", "orchestration-state.json"):
        if not (SRC / name).is_file():
            raise RuntimeError(f"missing v12 control file: {name}")

    shutil.copytree(SRC / "public", DST / "public")
    old_root = str(SRC)
    new_root = str(DST)
    old_plan = orch.read_json(SRC / "orchestration-plan.json")
    plan = replace_tree(copy.deepcopy(old_plan), old_root, new_root)
    plan["staging"]["root"] = new_root
    plan["staging"]["indexPath"] = str(DST / "public" / "data" / "history" / "index.json")
    plan["toolchain"] = orch.build_toolchain_binding()
    plan["generatedAt"] = datetime.now(timezone.utc).isoformat()
    orch.write_json_atomic(DST / "orchestration-plan.json", plan)
    plan_sha = sha(DST / "orchestration-plan.json")

    for name in CONTROL_FILES:
        data = replace_tree(orch.read_json(SRC / name), old_root, new_root)
        if name in {"archive-cache-lock.json", "archive-prefetch-audit.json"}:
            data["orchestrationSha256"] = plan_sha
        orch.write_json_atomic(DST / name, data)

    archive_sha = sha(DST / "archive-apply-report.json")
    lock_sha = sha(DST / "archive-cache-lock.json")
    prefetch_sha = sha(DST / "archive-prefetch-audit.json")
    index_sha = sha(DST / "public" / "data" / "history" / "index.json")
    state = replace_tree(copy.deepcopy(old_state), old_root, new_root)
    state.update({
        "updatedAt": datetime.now(timezone.utc).isoformat(),
        "phase": "archives-applied",
        "orchestrationPath": str(DST / "orchestration-plan.json"),
        "orchestrationSha256": plan_sha,
        "toolchainBundleSha256": plan["toolchain"]["bundleSha256"],
        "archiveReportPath": str(DST / "archive-apply-report.json"),
        "archiveReportSha256": archive_sha,
        "cacheLockPath": str(DST / "archive-cache-lock.json"),
        "cacheLockSha256": lock_sha,
        "prefetchReportPath": str(DST / "archive-prefetch-audit.json"),
        "prefetchReportSha256": prefetch_sha,
        "lastStageIndexSha256": index_sha,
        "pendingStageIndexSha256": None,
        "pendingStageIndexPhase": None,
        "completedApiBases": [],
        "v9RepairContinuationSplits": copy.deepcopy(plan.get("apiRepairContinuationSplits", [])),
    })
    reset_keys = (
        "repairPlanPath", "repairPlanSha256", "repairPlanReportPath", "repairPlanReportSha256",
        "repairAuthorizationPath", "repairAuthorizationSha256", "repairAuthorizedStateSha256",
        "repairExecutionId", "repairExecutionIntentPath", "repairExecutionIntentSha256",
        "repairLedgerManifestPath", "repairLedgerManifestSha256", "repairResolutionOverlayPath",
        "repairResolutionOverlaySha256", "apiReportPath", "apiReportSha256",
        "v9ApiReportPath", "v9ApiReportSha256", "v9ApiReportBytes",
        "v9RepairPlanPath", "v9RepairPlanSha256", "v9RepairPlanBytes",
        "v9RepairPlanReportPath", "v9RepairPlanReportSha256", "v9RepairPlanReportBytes",
        "v9RepairAuthorizationPath", "v9RepairAuthorizationSha256", "v9RepairAuthorizationBytes",
        "v9RepairExecutionIntentPath", "v9RepairExecutionIntentSha256", "v9RepairExecutionIntentBytes",
        "v9RepairExecutionId", "v9PriorIncompleteResultPath", "v9PriorIncompleteResultSha256",
        "v9PriorIncompleteResultBytes", "v9RepairResolutionOverlayPath",
        "v9RepairResolutionOverlaySha256", "v9RepairResolutionOverlayBytes",
    )
    for key in reset_keys:
        state[key] = None
    state["v9RepairContinuationSplits"] = copy.deepcopy(plan.get("apiRepairContinuationSplits", []))
    orch.write_json_atomic(DST / "orchestration-state.json", state)
    (DST / ".api-repair-execution.lock").write_bytes(b"\n")

    supersession = {
        "schemaVersion": "full-history-v12-incomplete-supersession-v1",
        "status": "superseded-incomplete",
        "sourceStageRoot": old_root,
        "sourceOrchestrationPath": str(SRC / "orchestration-plan.json"),
        "sourceOrchestrationSha256": sha(SRC / "orchestration-plan.json"),
        "sourceStatePath": str(SRC / "orchestration-state.json"),
        "sourceStateSha256": sha(SRC / "orchestration-state.json"),
        "sourceResultPath": str(old_result_path),
        "sourceResultSha256": sha(old_result_path),
        "sourceResultBytes": old_result_path.stat().st_size,
        "sourceResultStatus": old_result.get("status"),
        "sourceHistoryIndexStateCommitted": old_result.get("historyIndexStateCommitted"),
        "sourceLedgerSha256": sha(SRC / "api-repair-ledger-v9.json") if (SRC / "api-repair-ledger-v9.json").is_file() else None,
        "sourceOverlaySha256": sha(SRC / "api-repair-resolution-overlay-v9.json") if (SRC / "api-repair-resolution-overlay-v9.json").is_file() else None,
        "artifactsAdopted": False,
        "historyAdopted": False,
        "reason": "v12 candidate scan rejected adjacent reviewed gaps before commit; v13 rebinding applies coalesced coverage check",
        "createdAt": datetime.now(timezone.utc).isoformat(),
    }
    orch.write_json_atomic(DST / "v12-incomplete-supersession.json", supersession)
    print(json.dumps({
        "stageRoot": str(DST),
        "orchestrationSha256": plan_sha,
        "toolchainBundleSha256": plan["toolchain"]["bundleSha256"],
        "archiveReportSha256": archive_sha,
        "cacheLockSha256": lock_sha,
        "prefetchReportSha256": prefetch_sha,
        "stageIndexSha256": index_sha,
        "sourceResultSha256": supersession["sourceResultSha256"],
        "statePhase": state["phase"],
    }, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
