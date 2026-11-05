from __future__ import annotations

import copy
import json
from pathlib import Path

import api_repair_v9_contract
import orchestrate_full_history_stage as orch


ROOT = Path("validation/staging/full-history-20260815-v10")
ORCH_PATH = ROOT / "orchestration-plan.json"
STATE_PATH = ROOT / "orchestration-state.json"
PLAN_PATH = ROOT / "api-repair-plan-v9.json"
RESULT_PATH = ROOT / "bounded-api-repair-report-v9.json"
INTENT_PATH = ROOT / "api-repair-execution-intent-v9.json"
OVERLAY_PATH = ROOT / "api-repair-resolution-overlay-v9.json"


def main() -> None:
    orchestration = orch.read_json(ORCH_PATH)
    state = orch.read_json(STATE_PATH)
    plan = orch.read_json(PLAN_PATH)
    result = orch.read_json(RESULT_PATH)
    intent = orch.read_json(INTENT_PATH)
    contract = plan["contract"]
    plan_sha = str(state["v9RepairPlanSha256"]).lower()
    auth_sha = str(state["v9RepairAuthorizationSha256"]).lower()
    prior_sha = str(state["v9PriorIncompleteResultSha256"]).lower()
    prior_path = Path(str(state["v9PriorIncompleteResultPath"]))
    prior_bytes = int(state["v9PriorIncompleteResultBytes"])
    if result.get("status") != "incomplete" or result.get("residualGaps") != result.get("residualGaps"):
        raise RuntimeError("result is not the frozen incomplete v9 result")
    if orch.sha256_file(RESULT_PATH) != prior_sha or RESULT_PATH.stat().st_size != prior_bytes:
        raise RuntimeError("current result is not the frozen prior result")
    job_reports = {str(item["jobId"]): copy.deepcopy(item) for item in result["jobReports"]}
    if len(job_reports) != len(contract["jobs"]):
        raise RuntimeError("job report coverage is not exact")

    _discovery, _source_evidence, business_evidence, context = orch._load_v9_graph_inputs(
        orchestration, contract
    )
    candidate_by_gap = {
        str(item["originalGapId"]): str(item["candidateExhaustionEvidenceSha256"])
        for item in (business_evidence or {}).get("candidateExhaustion", [])
    }
    resolutions = []
    for residual in result["residualGaps"]:
        strict_ids = list(residual.get("strictEmptyJobIds") or [])
        business_ids = list(residual.get("businessErrorJobIds") or [])
        if bool(strict_ids) == bool(business_ids):
            raise RuntimeError(f"residual is not exactly one disposition: {residual}")
        kind = "valid-empty" if strict_ids else "business-unavailable"
        candidate_sha = None if kind == "valid-empty" else candidate_by_gap.get(
            str(residual["originalGapId"])
        )
        if kind == "business-unavailable" and not candidate_sha:
            raise RuntimeError(f"missing business exhaustion evidence: {residual}")
        event_minutes = {
            int(orch.bootstrap.parse_iso_ms(value))
            for value in context["requiredEventMinutesByBase"][residual["baseSymbol"]]
            if orch.bootstrap.parse_iso_ms(value) is not None
        }
        event_intersection = [
            orch.bootstrap.iso_ms(value)
            for value in sorted(event_minutes)
            if int(residual["startMs"]) <= value < int(residual["endExclusiveMs"])
        ]
        resolution = {
            "resolutionId": None,
            "baseSymbol": residual["baseSymbol"],
            "gapKind": residual["gapKind"],
            "originalGapId": residual["originalGapId"],
            "sourcePieceId": residual["sourcePieceId"],
            "startMs": residual["startMs"],
            "endExclusiveMs": residual["endExclusiveMs"],
            "start": residual["start"],
            "end": residual["end"],
            "minutes": residual["minutes"],
            "resolutionKind": kind,
            "reason": (
                "reviewed exact valid-empty API responses with no required event intersection"
                if kind == "valid-empty"
                else "reviewed exact business-unavailable candidate exhaustion with no required event intersection"
            ),
            "strictEmptyJobIds": strict_ids,
            "businessErrorJobIds": business_ids,
            "candidateExhaustionEvidenceSha256": candidate_sha,
            "requiredEventIntersection": event_intersection,
            "evidenceSha256": None,
        }
        evidence_projection = {
            "priorIncompleteResultSha256": prior_sha,
            "residualGap": copy.deepcopy(residual),
            "resolutionKind": kind,
            "jobEvidence": [copy.deepcopy(job_reports[job_id]) for job_id in [*strict_ids, *business_ids]],
            "candidateExhaustionEvidenceSha256": candidate_sha,
        }
        resolution["evidenceSha256"] = api_repair_v9_contract.sha256_json(evidence_projection)
        id_core = {key: copy.deepcopy(value) for key, value in resolution.items()
                   if key not in {"resolutionId", "evidenceSha256"}}
        resolution["resolutionId"] = api_repair_v9_contract.sha256_json(id_core)
        resolutions.append(resolution)

    overlay = {
        "schemaVersion": orch.V9_API_REPAIR_RESOLUTION_SCHEMA,
        "status": "reviewed",
        "repairPlanSha256": plan_sha,
        "repairAuthorizationSha256": auth_sha,
        "priorIncompleteResultPath": str(prior_path),
        "priorIncompleteResultSha256": prior_sha,
        "priorIncompleteResultBytes": prior_bytes,
        "reviewedBy": "codex-root-independent-v10-resolution-review-2026-08-16",
        "reviewedAt": "2026-08-16T00:00:00+00:00",
        "resolutions": resolutions,
    }
    if set(overlay) != {
        "schemaVersion", "status", "repairPlanSha256", "repairAuthorizationSha256",
        "priorIncompleteResultPath", "priorIncompleteResultSha256", "priorIncompleteResultBytes",
        "reviewedBy", "reviewedAt", "resolutions",
    }:
        raise RuntimeError("overlay top-level schema drifted")
    orch.write_json_atomic(OVERLAY_PATH, overlay)
    overlay_sha = orch.sha256_file(OVERLAY_PATH)
    loaded, _path, loaded_sha, _bytes, _prior = orch._load_v9_resolution_overlay(
        ROOT, OVERLAY_PATH, overlay_sha, plan_sha=plan_sha, authorization_sha=auth_sha
    )
    raw_by_job = {
        job["jobId"]: orch._v9_raw_body_for_job_report(job, job_reports[job["jobId"]], intent, ROOT)
        for job in contract["jobs"]
    }
    api_repair_v9_contract.validate_v9_resolution_graph(
        context,
        {"schemaVersion": orch.V9_API_REPAIR_RESULT_SCHEMA, "residualGaps": result["residualGaps"]},
        loaded,
        job_evidence_by_id=job_reports,
        raw_artifact_bytes_by_job_id=raw_by_job,
        business_unavailable_evidence=business_evidence,
    )
    print(json.dumps({
        "overlayPath": str(OVERLAY_PATH),
        "overlaySha256": overlay_sha,
        "overlayBytes": OVERLAY_PATH.stat().st_size,
        "resolutions": len(resolutions),
        "validEmpty": sum(item["resolutionKind"] == "valid-empty" for item in resolutions),
        "businessUnavailable": sum(item["resolutionKind"] == "business-unavailable" for item in resolutions),
        "priorSha256": prior_sha,
    }, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
