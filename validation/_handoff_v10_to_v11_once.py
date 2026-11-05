from __future__ import annotations

import copy
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import orchestrate_full_history_stage as orch


SRC = Path("validation/staging/full-history-20260815-v10")
DST = Path("validation/staging/full-history-20260815-v11")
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
        raise RuntimeError("v10 source stage is missing")
    if not DST.is_dir() or not (DST / "public").is_dir():
        raise RuntimeError("v11 public handoff target is missing")
    if (DST / "orchestration-plan.json").exists() or (DST / "orchestration-state.json").exists():
        raise RuntimeError("v11 control files already exist")
    old_root = str(SRC.resolve())
    new_root = str(DST.resolve())
    old_plan = orch.read_json(SRC / "orchestration-plan.json")
    old_state = orch.read_json(SRC / "orchestration-state.json")
    old_result = orch.read_json(SRC / "bounded-api-repair-report-v9.json")
    old_plan_sha = sha(SRC / "orchestration-plan.json")
    old_state_sha = sha(SRC / "orchestration-state.json")
    old_result_sha = sha(SRC / "bounded-api-repair-report-v9.json")
    old_result_bytes = (SRC / "bounded-api-repair-report-v9.json").stat().st_size
    if old_result.get("status") != "incomplete" or old_result.get("historyIndexStateCommitted") is not False:
        raise RuntimeError("v10 result is not an incomplete non-committed supersession")

    for name in CONTROL_FILES:
        src = SRC / name
        if not src.is_file():
            raise RuntimeError(f"missing v10 control file: {src}")
        data = replace_tree(orch.read_json(src), old_root, new_root)
        orch.write_json_atomic(DST / name, data)

    plan = replace_tree(copy.deepcopy(old_plan), old_root, new_root)
    orch.write_json_atomic(DST / "orchestration-plan.json", plan)
    plan_sha = sha(DST / "orchestration-plan.json")

    for name in ("archive-cache-lock.json", "archive-prefetch-audit.json"):
        path = DST / name
        data = orch.read_json(path)
        data["orchestrationSha256"] = plan_sha
        orch.write_json_atomic(path, data)

    plan_sha = sha(DST / "orchestration-plan.json")
    archive_sha = sha(DST / "archive-apply-report.json")
    lock_sha = sha(DST / "archive-cache-lock.json")
    prefetch_sha = sha(DST / "archive-prefetch-audit.json")
    index_path = DST / "public" / "data" / "history" / "index.json"
    index_sha = sha(index_path)
    state = replace_tree(copy.deepcopy(old_state), old_root, new_root)
    state.update({
        "updatedAt": datetime.now(timezone.utc).isoformat(),
        "phase": "archives-applied",
        "orchestrationPath": str(DST / "orchestration-plan.json"),
        "orchestrationSha256": plan_sha,
        "archiveReportPath": str(DST / "archive-apply-report.json"),
        "archiveReportSha256": archive_sha,
        "cacheLockPath": str(DST / "archive-cache-lock.json"),
        "cacheLockSha256": lock_sha,
        "prefetchReportPath": str(DST / "archive-prefetch-audit.json"),
        "prefetchReportSha256": prefetch_sha,
        "lastStageIndexSha256": index_sha,
        "pendingStageIndexSha256": None,
        "pendingStageIndexPhase": None,
        "boundPlanPath": None,
        "boundPlanSha256": None,
        "completedApiBases": [],
    })
    for key in (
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
    ):
        state[key] = None
    state["toolchainBundleSha256"] = plan["toolchain"]["bundleSha256"]
    state["bootstrapPlanSha256"] = plan["bootstrapPlan"]["sha256"]
    state["formalIndexSha256"] = plan["formalHistory"]["indexSha256"]
    orch.write_json_atomic(DST / "orchestration-state.json", state)
    (DST / ".api-repair-execution.lock").write_bytes(b"\n")

    handoff = {
        "schemaVersion": "full-history-v10-incomplete-supersession-v1",
        "status": "superseded-incomplete",
        "sourceStageRoot": old_root,
        "sourceOrchestrationPath": str(SRC / "orchestration-plan.json"),
        "sourceOrchestrationSha256": old_plan_sha,
        "sourceStatePath": str(SRC / "orchestration-state.json"),
        "sourceStateSha256": old_state_sha,
        "sourceResultPath": str(SRC / "bounded-api-repair-report-v9.json"),
        "sourceResultSha256": old_result_sha,
        "sourceResultBytes": old_result_bytes,
        "sourceResultStatus": old_result.get("status"),
        "sourceHistoryIndexStateCommitted": old_result.get("historyIndexStateCommitted"),
        "sourceResidualGapCount": len(old_result.get("residualGaps", [])),
        "sourcePartialResidualGapCount": sum(
            not item.get("strictEmptyJobIds") and not item.get("businessErrorJobIds")
            for item in old_result.get("residualGaps", [])
        ),
        "artifactsAdopted": False,
        "historyAdopted": False,
        "reason": "partial API success left an exact residual not representable by v9 overlay",
        "createdAt": datetime.now(timezone.utc).isoformat(),
    }
    orch.write_json_atomic(DST / "v10-incomplete-supersession.json", handoff)
    print(json.dumps({
        "stageRoot": new_root,
        "orchestrationSha256": plan_sha,
        "archiveReportSha256": archive_sha,
        "cacheLockSha256": lock_sha,
        "prefetchReportSha256": prefetch_sha,
        "stageIndexSha256": index_sha,
        "statePhase": state["phase"],
        "oldResultSha256": old_result_sha,
        "partialResidualGapCount": handoff["sourcePartialResidualGapCount"],
    }, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
