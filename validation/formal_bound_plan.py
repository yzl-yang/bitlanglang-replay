"""Authorize the one bound bootstrap plan that produced formal history.

This module is intentionally downstream of the v6 staging toolchain.  It never
imports or mutates staging state.  Instead it replays the immutable SHA/path
chain recorded by the orchestrator, state and formal apply report, and proves
that the bound plan is exactly the discovery plan with only the two staged-file
bindings filled in.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import stat
import sys
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any


MODULE_DIR = Path(__file__).resolve().parent
if str(MODULE_DIR) not in sys.path:
    sys.path.insert(0, str(MODULE_DIR))
import bootstrap_full_history as bootstrap  # noqa: E402
from api_repair_v8_contract import validate_v8_contract_graph  # noqa: E402


ORCHESTRATION_SCHEMA = "full-history-stage-orchestration-v1"
STATE_SCHEMA = "full-history-stage-state-v1"
PLAN_SCHEMA = "full-history-bootstrap-plan-v1"
APPLY_REPORT_SCHEMA = "full-history-bootstrap-apply-v1"
AUTHORIZATION_REPORT_SCHEMA = "post-publish-history-canonicalization-v1"
TOOLCHAIN_SCHEMA = "full-history-orchestration-toolchain-v1"
DERIVATION_LINEAGE_SCHEMA = "history-derivation-lineage-v1"
API_REPAIR_RECEIPT_SCHEMA = "post-publish-api-repair-receipt-v1"
V9_API_REPAIR_RECEIPT_SCHEMA = "post-publish-api-repair-receipt-v9"
BOOTSTRAP_PUBLISH_RECEIPT_SCHEMA = "full-history-bootstrap-publish-receipt-v1"
BOOTSTRAP_PERMISSION_SCHEMA = "full-history-bootstrap-permission-v1"
SHA256_LENGTH = 64

API_REPAIR_PUBLISH_EVIDENCE_KEYS = (
    "schemaVersion",
    "repairPlanPath",
    "repairPlanSha256",
    "repairAuthorizationPath",
    "repairAuthorizationSha256",
    "apiReportPath",
    "apiReportSha256",
    "resolutionOverlayPath",
    "resolutionOverlaySha256",
    "contractSha256",
)

TOOLCHAIN_SOURCE_PATHS = (
    "validation/api_repair_v8_contract.py",
    "validation/apply_cached_archives.py",
    "validation/asset_identity.py",
    "validation/backfill_binance_archives.py",
    "validation/backfill_okx_archives.py",
    "validation/bootstrap_full_history.py",
    "validation/build_symbol_history.py",
    "validation/okx_exact_duplicate_policy.py",
    "validation/orchestrate_full_history_stage.py",
    "validation/prefetch_binance_archives.py",
    "validation/prefetch_okx_archives.py",
    "validation/repair_history_gaps.py",
    "validation/stream_history_merge.py",
    "validation/validate_market.py",
)
V9_TOOLCHAIN_SOURCE_PATHS = (
    "validation/api_repair_v8_contract.py",
    "validation/api_repair_v9_contract.py",
    "validation/apply_cached_archives.py",
    "validation/asset_identity.py",
    "validation/backfill_binance_archives.py",
    "validation/backfill_okx_archives.py",
    "validation/bootstrap_full_history.py",
    "validation/build_symbol_history.py",
    "validation/build_v9_repair_source_override_evidence.py",
    "validation/build_v9_ton_business_unavailable_evidence.py",
    "validation/okx_exact_duplicate_policy.py",
    "validation/orchestrate_full_history_stage.py",
    "validation/prefetch_binance_archives.py",
    "validation/prefetch_okx_archives.py",
    "validation/repair_history_gaps.py",
    "validation/stream_history_merge.py",
    "validation/validate_market.py",
)


class BoundPlanAuthorizationError(RuntimeError):
    """The formal publication provenance is incomplete, stale or unsafe."""


@dataclass(frozen=True)
class AuthorizedBoundPlan:
    root: Path
    index_path: Path
    apply_report_path: Path
    orchestration_path: Path
    state_path: Path
    bound_plan_path: Path
    discovery_plan_path: Path
    index: dict[str, Any]
    apply_report: dict[str, Any]
    orchestration: dict[str, Any]
    state: dict[str, Any]
    bound_plan: dict[str, Any]
    discovery_plan: dict[str, Any]
    index_sha256: str
    apply_report_sha256: str
    orchestration_sha256: str
    state_sha256: str
    bound_plan_sha256: str
    discovery_plan_sha256: str
    toolchain_bundle_sha256: str
    stage_root: Path
    canonical_report_path: Path | None = None
    canonical_report_sha256: str | None = None
    canonical_index_input_sha256: str | None = None
    canonical_index_output_sha256: str | None = None
    derivation_report_path: Path | None = None
    derivation_report_sha256: str | None = None
    api_repair_context: dict[str, Any] | None = None


def _valid_sha(value: Any) -> bool:
    text = str(value or "").lower()
    return len(text) == SHA256_LENGTH and all(char in "0123456789abcdef" for char in text)


def _require_sha(value: Any, label: str) -> str:
    text = str(value or "").lower()
    if not _valid_sha(text):
        raise BoundPlanAuthorizationError(f"{label} is not an exact SHA-256")
    return text


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    before = path.lstat()
    with path.open("rb") as handle:
        opened_before = os.fstat(handle.fileno())
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
        opened_after = os.fstat(handle.fileno())
    after = path.lstat()
    fields = ("st_dev", "st_ino", "st_size", "st_mtime_ns")
    if any(
        getattr(before, field, None) != getattr(opened_before, field, None)
        or getattr(opened_before, field, None) != getattr(opened_after, field, None)
        or getattr(opened_before, field, None) != getattr(after, field, None)
        for field in fields
    ):
        raise BoundPlanAuthorizationError(f"file changed while hashing: {path}")
    return digest.hexdigest()


def _inside(path: Path, parent: Path, label: str) -> None:
    try:
        path.relative_to(parent)
    except ValueError as error:
        raise BoundPlanAuthorizationError(f"{label} escapes {parent}") from error


def _is_reparse(path: Path) -> bool:
    try:
        metadata = path.lstat()
    except OSError:
        return False
    attributes = int(getattr(metadata, "st_file_attributes", 0))
    reparse_flag = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    return path.is_symlink() or bool(attributes & reparse_flag)


def _regular_confined_file(path: Path, parent: Path, label: str) -> Path:
    lexical_parent = Path(os.path.abspath(parent))
    lexical = Path(os.path.abspath(path))
    if not lexical_parent.is_dir():
        raise BoundPlanAuthorizationError(f"{label} parent is missing: {lexical_parent}")
    # Check the spelling supplied by the caller before resolving it.  Walking
    # from the filesystem anchor also handles Windows 8.3 aliases and casing
    # differences without weakening the reparse-point rejection.
    chain = [*reversed(lexical.parents), lexical]
    for current in chain:
        if _is_reparse(current):
            raise BoundPlanAuthorizationError(f"{label} traverses a reparse point: {current}")
    try:
        resolved_parent = lexical_parent.resolve(strict=True)
        resolved = lexical.resolve(strict=True)
    except OSError as error:
        raise BoundPlanAuthorizationError(f"{label} is unavailable: {error}") from error
    _inside(resolved, resolved_parent, label)
    if not resolved.is_file() or not stat.S_ISREG(resolved.stat().st_mode):
        raise BoundPlanAuthorizationError(f"{label} is not a regular file")
    return resolved


def _exact_file(path: Path, expected: Path, parent: Path, label: str) -> Path:
    resolved = _regular_confined_file(path, parent, label)
    expected_resolved = _regular_confined_file(expected, parent, f"expected {label}")
    if resolved != expected_resolved:
        raise BoundPlanAuthorizationError(f"{label} is not the fixed project path")
    return resolved


def _stable_json(path: Path, label: str) -> tuple[dict[str, Any], bytes, str]:
    before = path.lstat()
    with path.open("rb") as handle:
        opened_before = os.fstat(handle.fileno())
        raw = handle.read()
        opened_after = os.fstat(handle.fileno())
    after = path.lstat()
    fields = ("st_size", "st_mtime_ns", "st_ino", "st_dev")
    if any(
        getattr(before, field, None) != getattr(opened_before, field, None)
        or getattr(opened_before, field, None) != getattr(opened_after, field, None)
        or getattr(opened_before, field, None) != getattr(after, field, None)
        for field in fields
    ):
        raise BoundPlanAuthorizationError(f"{label} changed while it was read")
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise BoundPlanAuthorizationError(f"{label} is not UTF-8 JSON: {error}") from error
    if not isinstance(value, dict):
        raise BoundPlanAuthorizationError(f"{label} root is not an object")
    return value, raw, sha256_bytes(raw)


def _stored_path(value: Any, label: str) -> Path:
    if not isinstance(value, str) or not value:
        raise BoundPlanAuthorizationError(f"{label} is missing")
    return Path(value)


def _same_path(left: Path, right: Path, label: str) -> None:
    try:
        left_resolved = left.resolve(strict=True)
        right_resolved = right.resolve(strict=True)
    except OSError as error:
        raise BoundPlanAuthorizationError(f"{label} path is unavailable: {error}") from error
    if left_resolved != right_resolved:
        raise BoundPlanAuthorizationError(f"{label} path binding is stale")


def _toolchain_bundle_sha(files: list[dict[str, Any]]) -> str:
    payload = {"schemaVersion": TOOLCHAIN_SCHEMA, "files": files}
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return sha256_bytes(raw)


def _verify_toolchain(
    root: Path,
    orchestration: dict[str, Any],
    state: dict[str, Any],
    *,
    source_paths: tuple[str, ...] = TOOLCHAIN_SOURCE_PATHS,
) -> str:
    binding = orchestration.get("toolchain")
    if (
        not isinstance(binding, dict)
        or set(binding) != {"schemaVersion", "files", "bundleSha256"}
        or binding.get("schemaVersion") != TOOLCHAIN_SCHEMA
    ):
        raise BoundPlanAuthorizationError("orchestration toolchain binding is malformed")
    files = binding.get("files")
    if not isinstance(files, list) or [
        item.get("path") for item in files if isinstance(item, dict)
    ] != list(source_paths):
        raise BoundPlanAuthorizationError("orchestration toolchain allow-list drifted")
    for position, entry in enumerate(files):
        if not isinstance(entry, dict) or set(entry) != {"path", "byteLength", "sha256"}:
            raise BoundPlanAuthorizationError(f"toolchain entry {position} is malformed")
        relative = Path(str(entry["path"]))
        source = _regular_confined_file(root / relative, root, f"toolchain source {relative.as_posix()}")
        raw = source.read_bytes()
        if len(raw) != entry.get("byteLength") or sha256_bytes(raw) != _require_sha(entry.get("sha256"), f"toolchain SHA {relative}"):
            raise BoundPlanAuthorizationError(f"toolchain source drifted: {relative.as_posix()}")
    bundle = _require_sha(binding.get("bundleSha256"), "toolchain bundle SHA-256")
    if bundle != _toolchain_bundle_sha(files):
        raise BoundPlanAuthorizationError("toolchain canonical bundle SHA-256 is stale")
    if _require_sha(state.get("toolchainBundleSha256"), "state toolchain bundle SHA-256") != bundle:
        raise BoundPlanAuthorizationError("state does not bind the orchestration toolchain")
    return bundle


def _cross_bind_plans(
    bound: dict[str, Any],
    discovery: dict[str, Any],
    *,
    orchestration_binding: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    if bound.get("schemaVersion") != PLAN_SCHEMA or discovery.get("schemaVersion") != PLAN_SCHEMA:
        raise BoundPlanAuthorizationError("bootstrap plan schemaVersion is unsupported")
    normalized = copy.deepcopy(bound)
    evidence = normalized.get("apiRepairEvidence")
    v9_evidence = normalized.get("apiRepairV9Evidence")
    if evidence is not None and v9_evidence is not None:
        raise BoundPlanAuthorizationError("bound plan mixes v8 and v9 API evidence")
    reviewed_by_base: dict[str, list[dict[str, Any]]] = {}
    api_repair_context: dict[str, Any] | None = None
    if v9_evidence is not None:
        try:
            context = bootstrap.validate_v9_api_repair_evidence(bound)
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            raise BoundPlanAuthorizationError(
                f"bound v9 API repair evidence is invalid: {error}"
            ) from error
        if context is None or context.get("schemaVersion") != bootstrap.V9_API_GAP_PUBLISH_SCHEMA:
            raise BoundPlanAuthorizationError("bound v9 API evidence did not validate")
        reviewed_by_base = context["reviewedGapsByBase"]
        publish_evidence = context.get("publishEvidence")
        if (
            not isinstance(publish_evidence, dict)
            or tuple(publish_evidence) != bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        ):
            raise BoundPlanAuthorizationError("bound v9 publish evidence projection drifted")
        api_repair_context = {
            "schemaVersion": context["schemaVersion"],
            "publishEvidence": copy.deepcopy(publish_evidence),
            "reviewedGapsByBase": copy.deepcopy(reviewed_by_base),
            "sourceOverridesByBase": copy.deepcopy(context["sourceOverridesByBase"]),
            "effectiveSourceSegmentsByBase": copy.deepcopy(
                context["effectiveSourceSegmentsByBase"]
            ),
            "frameReportsByBase": copy.deepcopy(context["frameReportsByBase"]),
            "contractGraph": copy.deepcopy(context["contractGraph"]),
            "resolutionGraph": copy.deepcopy(context["resolutionGraph"]),
            "overrideSummary": copy.deepcopy(context["overrideSummary"]),
            "reviewedSummary": copy.deepcopy(context["reviewedSummary"]),
        }
        normalized.pop("apiRepairV9Evidence", None)
    elif evidence is not None:
        try:
            context = bootstrap.validate_v8_api_repair_evidence(bound)
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            raise BoundPlanAuthorizationError(
                f"bound v8 API repair evidence is invalid: {error}"
            ) from error
        if context is None:
            raise BoundPlanAuthorizationError("bound v8 API evidence did not validate")
        reviewed_by_base = context["reviewedGapsByBase"]
        repair_plan_path = _regular_confined_file(
            Path(str(context["repairPlanPath"])),
            Path(str(context["stageRoot"])),
            "v8 API repair plan",
        )
        repair_plan, _repair_plan_raw, repair_plan_sha = _stable_json(
            repair_plan_path, "v8 API repair plan"
        )
        if repair_plan_sha != context.get("repairPlanSha256"):
            raise BoundPlanAuthorizationError("v8 API repair plan changed after validation")
        contract = repair_plan.get("contract")
        if not isinstance(contract, dict):
            raise BoundPlanAuthorizationError("v8 API repair plan lost its contract")
        try:
            graph_context = validate_v8_contract_graph(
                contract,
                discovery,
                orchestration_binding=orchestration_binding,
            )
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            raise BoundPlanAuthorizationError(
                f"bound v8 API repair contract graph is invalid: {error}"
            ) from error
        if not isinstance(graph_context, dict):
            raise BoundPlanAuthorizationError("v8 API contract graph validator returned no context")
        contract_sha = str(context.get("contractSha256") or "").lower()
        if (
            not _valid_sha(contract_sha)
            or graph_context.get("contractSha256") != contract_sha
            or repair_plan.get("contractSha256") != contract_sha
        ):
            raise BoundPlanAuthorizationError("v8 API contract SHA-256 contexts disagree")
        action_bases = [
            str(item.get("baseSymbol") or "").upper()
            for item in discovery.get("actions", [])
            if isinstance(item, dict) and item.get("status") == "ready"
        ]
        graph_bases = graph_context.get("readyBases")
        if (
            not isinstance(graph_bases, list)
            or [str(value).upper() for value in graph_bases] != sorted(action_bases)
        ):
            raise BoundPlanAuthorizationError("v8 API contract graph ready-base coverage drifted")
        publish_evidence = {
            key: copy.deepcopy(context[key]) for key in API_REPAIR_PUBLISH_EVIDENCE_KEYS
        }
        api_repair_context = {
            "publishEvidence": publish_evidence,
            "reviewedGapsByBase": copy.deepcopy(reviewed_by_base),
            "frameReportsByBase": copy.deepcopy(context["frameReportsByBase"]),
            "contractGraph": copy.deepcopy(graph_context),
        }
        normalized.pop("apiRepairEvidence", None)
    actions = normalized.get("actions")
    discovery_actions = discovery.get("actions")
    if not isinstance(actions, list) or not isinstance(discovery_actions, list) or not actions:
        raise BoundPlanAuthorizationError("bootstrap plan actions are missing")
    if [item.get("baseSymbol") for item in actions] != [
        item.get("baseSymbol") for item in discovery_actions
    ]:
        raise BoundPlanAuthorizationError("bound/discovery action coverage/order drifted")
    for action, original in zip(actions, discovery_actions):
        if not isinstance(action, dict):
            raise BoundPlanAuthorizationError("bound plan contains a malformed action")
        if action.get("status") != "ready":
            raise BoundPlanAuthorizationError("bound plan contains a non-ready action")
        if not action.get("stagedHistoryFile") or not _valid_sha(action.get("stagedHistorySha256")):
            raise BoundPlanAuthorizationError("bound plan action lacks a staged file binding")
        action["stagedHistoryFile"] = None
        action["stagedHistorySha256"] = None
        if evidence is not None or v9_evidence is not None:
            base = str(action.get("baseSymbol") or "").upper()
            expected_documented = [
                *copy.deepcopy(original.get("documentedSourceGaps", [])),
                *copy.deepcopy(reviewed_by_base.get(base, [])),
            ]
            if action.get("documentedSourceGaps", []) != expected_documented:
                raise BoundPlanAuthorizationError(
                    f"bound API documented-gap delta drifted: {base}"
                )
            if "documentedSourceGaps" in original:
                action["documentedSourceGaps"] = copy.deepcopy(
                    original["documentedSourceGaps"]
                )
            else:
                action.pop("documentedSourceGaps", None)
            if v9_evidence is not None:
                if api_repair_context is None:
                    raise BoundPlanAuthorizationError(
                        "bound v9 API repair context disappeared"
                    )
                effective = api_repair_context["effectiveSourceSegmentsByBase"].get(base)
                frame = action.get("frameTemplate")
                original_frame = original.get("frameTemplate")
                if (
                    not isinstance(effective, list)
                    or not effective
                    or action.get("sourceSegments") != effective
                    or not isinstance(frame, dict)
                    or not isinstance(original_frame, dict)
                    or frame.get("sourceSegments") != effective
                ):
                    raise BoundPlanAuthorizationError(
                        f"bound v9 effective source segments drifted: {base}"
                    )
                action["sourceSegments"] = copy.deepcopy(original.get("sourceSegments"))
                restored_frame = copy.deepcopy(frame)
                restored_frame["sourceSegments"] = copy.deepcopy(
                    original_frame.get("sourceSegments")
                )
                action["frameTemplate"] = restored_frame
    if normalized != discovery:
        raise BoundPlanAuthorizationError(
            "bound plan is not the exact discovery plan plus staged file/SHA bindings"
        )
    return api_repair_context


def authorize_bound_plan(
    *,
    root: Path,
    index_path: Path,
    apply_report_path: Path,
    orchestration_path: Path,
    state_path: Path,
    bound_plan_path: Path,
    verify_staged_files: bool = False,
) -> AuthorizedBoundPlan:
    """Replay every immutable path/SHA edge and return the authorized plan."""

    root = Path(os.path.abspath(root)).resolve(strict=True)
    fixed_index = root / "public" / "data" / "history" / "index.json"
    fixed_report = root / "validation" / "reports" / "full_history_bootstrap_apply.json"
    index_path = _exact_file(index_path, fixed_index, root, "formal history index")
    apply_report_path = _exact_file(apply_report_path, fixed_report, root, "formal apply report")

    staging_parent = (root / "validation" / "staging").resolve(strict=True)
    orchestration_path = _regular_confined_file(orchestration_path, staging_parent, "orchestration")
    state_path = _regular_confined_file(state_path, staging_parent, "orchestration state")
    bound_plan_path = _regular_confined_file(bound_plan_path, staging_parent, "bound plan")
    if orchestration_path.name != "orchestration-plan.json" or state_path.name != "orchestration-state.json" or bound_plan_path.name != "bound-bootstrap-plan.json":
        raise BoundPlanAuthorizationError("stage authorization filenames are not canonical")
    if not (orchestration_path.parent == state_path.parent == bound_plan_path.parent):
        raise BoundPlanAuthorizationError("orchestration, state and bound plan are not in one stage root")
    stage_root = orchestration_path.parent

    index, _index_raw, index_sha = _stable_json(index_path, "formal history index")
    apply_report, _apply_raw, apply_sha = _stable_json(apply_report_path, "formal apply report")
    orchestration, _orchestration_raw, orchestration_sha = _stable_json(orchestration_path, "orchestration")
    state, _state_raw, state_sha = _stable_json(state_path, "orchestration state")
    bound_plan, _bound_raw, bound_sha = _stable_json(bound_plan_path, "bound plan")

    if orchestration.get("schemaVersion") != ORCHESTRATION_SCHEMA:
        raise BoundPlanAuthorizationError("orchestration schemaVersion is unsupported")
    if state.get("schemaVersion") != STATE_SCHEMA or state.get("phase") != "formal-published":
        raise BoundPlanAuthorizationError("orchestration state is not formal-published")
    if apply_report.get("schemaVersion") != APPLY_REPORT_SCHEMA or apply_report.get("status") != "complete":
        raise BoundPlanAuthorizationError("formal apply report is incomplete")

    _same_path(_stored_path(state.get("orchestrationPath"), "state orchestrationPath"), orchestration_path, "state orchestration")
    if _require_sha(state.get("orchestrationSha256"), "state orchestration SHA-256") != orchestration_sha:
        raise BoundPlanAuthorizationError("state orchestration SHA-256 is stale")
    _same_path(_stored_path(state.get("boundPlanPath"), "state boundPlanPath"), bound_plan_path, "state bound plan")
    if _require_sha(state.get("boundPlanSha256"), "state bound plan SHA-256") != bound_sha:
        raise BoundPlanAuthorizationError("state bound plan SHA-256 is stale")
    _same_path(_stored_path(state.get("formalApplyReportPath"), "state formalApplyReportPath"), apply_report_path, "state formal apply report")
    if _require_sha(state.get("formalApplyReportSha256"), "state formal apply report SHA-256") != apply_sha:
        raise BoundPlanAuthorizationError("state formal apply report SHA-256 is stale")
    if (
        bound_plan.get("apiRepairEvidence") is not None
        or bound_plan.get("apiRepairV9Evidence") is not None
    ) and (
        type(state.get("formalApplyReportBytes")) is not int
        or int(state["formalApplyReportBytes"]) != len(_apply_raw)
    ):
        raise BoundPlanAuthorizationError(
            "API-repaired state formal apply report byte-length binding is stale"
        )

    staging = orchestration.get("staging")
    if not isinstance(staging, dict):
        raise BoundPlanAuthorizationError("orchestration staging contract is missing")
    _same_path(_stored_path(staging.get("root"), "orchestration staging root"), stage_root, "orchestration stage root")
    formal = orchestration.get("formalHistory")
    if not isinstance(formal, dict) or formal.get("mutationAllowed") is not False:
        raise BoundPlanAuthorizationError("orchestration formal-history contract is malformed")
    _same_path(_stored_path(formal.get("indexPath"), "orchestration formal index path"), index_path, "orchestration formal index")

    discovery_binding = orchestration.get("bootstrapPlan")
    if not isinstance(discovery_binding, dict):
        raise BoundPlanAuthorizationError("orchestration discovery-plan binding is missing")
    fixed_discovery = root / "validation" / "reports" / "full_history_bootstrap_plan.json"
    discovery_plan_path = _exact_file(
        _stored_path(discovery_binding.get("path"), "orchestration discovery plan path"),
        fixed_discovery,
        root,
        "discovery bootstrap plan",
    )
    discovery_plan, _discovery_raw, discovery_sha = _stable_json(discovery_plan_path, "discovery bootstrap plan")
    if _require_sha(discovery_binding.get("sha256"), "orchestration discovery plan SHA-256") != discovery_sha:
        raise BoundPlanAuthorizationError("orchestration discovery plan SHA-256 is stale")
    if _require_sha(state.get("bootstrapPlanSha256"), "state discovery plan SHA-256") != discovery_sha:
        raise BoundPlanAuthorizationError("state discovery plan SHA-256 is stale")

    api_repair_context = _cross_bind_plans(
        bound_plan,
        discovery_plan,
        orchestration_binding=orchestration,
    )
    plan_inputs = bound_plan.get("inputs")
    if not isinstance(plan_inputs, dict):
        raise BoundPlanAuthorizationError("bound plan inputs are missing")
    original_index_sha = _require_sha(plan_inputs.get("indexSha256"), "bound plan formal input SHA-256")
    if (
        _require_sha(formal.get("indexSha256"), "orchestration formal input SHA-256") != original_index_sha
        or _require_sha(state.get("formalIndexSha256"), "state formal input SHA-256") != original_index_sha
    ):
        raise BoundPlanAuthorizationError("formal input index SHA-256 chain is stale")

    _same_path(_stored_path(apply_report.get("planPath"), "apply report planPath"), bound_plan_path, "apply report bound plan")
    if _require_sha(apply_report.get("planSha256"), "apply report plan SHA-256") != bound_sha:
        raise BoundPlanAuthorizationError("apply report bound plan SHA-256 is stale")
    if _require_sha(apply_report.get("formalIndexInputSha256"), "apply report input index SHA-256") != original_index_sha:
        raise BoundPlanAuthorizationError("apply report formal input SHA-256 is stale")
    for field in ("historySnapshotAt", "historySnapshotEndpoint"):
        if apply_report.get(field) != plan_inputs.get(field):
            raise BoundPlanAuthorizationError(f"apply report {field} binding is stale")

    ready_bases = orchestration.get("readyBases")
    actions = bound_plan.get("actions")
    if not isinstance(ready_bases, list) or not isinstance(actions, list):
        raise BoundPlanAuthorizationError("ready-base coverage is missing")
    action_bases = [str(action.get("baseSymbol") or "").upper() for action in actions]
    if len(action_bases) != len(set(action_bases)) or set(action_bases) != set(ready_bases):
        raise BoundPlanAuthorizationError("bound plan ready coverage differs from orchestration")
    if apply_report.get("appliedFrames") != len(action_bases):
        raise BoundPlanAuthorizationError("formal apply report frame cardinality is incomplete")

    for action in actions:
        base = str(action["baseSymbol"]).upper()
        staged = _regular_confined_file(
            Path(str(action["stagedHistoryFile"])), stage_root, f"bound staged history for {base}"
        )
        expected_staged = stage_root / "public" / "data" / "history" / base / "1m.json"
        if staged != expected_staged.resolve(strict=True):
            raise BoundPlanAuthorizationError(f"{base}: bound staged history path is not canonical")
        if verify_staged_files and sha256_file(staged) != _require_sha(action["stagedHistorySha256"], f"{base} staged history SHA-256"):
            raise BoundPlanAuthorizationError(f"{base}: staged history bytes drifted")

    toolchain_bundle = _verify_toolchain(
        root,
        orchestration,
        state,
        source_paths=(
            V9_TOOLCHAIN_SOURCE_PATHS
            if isinstance(api_repair_context, dict)
            and api_repair_context.get("schemaVersion")
            == bootstrap.V9_API_GAP_PUBLISH_SCHEMA
            else TOOLCHAIN_SOURCE_PATHS
        ),
    )
    authorized = AuthorizedBoundPlan(
        root=root,
        index_path=index_path,
        apply_report_path=apply_report_path,
        orchestration_path=orchestration_path,
        state_path=state_path,
        bound_plan_path=bound_plan_path,
        discovery_plan_path=discovery_plan_path,
        index=index,
        apply_report=apply_report,
        orchestration=orchestration,
        state=state,
        bound_plan=bound_plan,
        discovery_plan=discovery_plan,
        index_sha256=index_sha,
        apply_report_sha256=apply_sha,
        orchestration_sha256=orchestration_sha,
        state_sha256=state_sha,
        bound_plan_sha256=bound_sha,
        discovery_plan_sha256=discovery_sha,
        toolchain_bundle_sha256=toolchain_bundle,
        stage_root=stage_root,
        api_repair_context=api_repair_context,
    )
    validate_bootstrap_publish_commit(authorized)
    return authorized


def authorization_report_path(root: Path) -> Path:
    return root / "validation" / "reports" / "post_publish_history_canonicalization.json"


def _canonical_json_sha256(value: Any) -> str:
    raw = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return sha256_bytes(raw)


def _documented_gap_minutes(gap: Any, label: str) -> int:
    if not isinstance(gap, dict):
        raise BoundPlanAuthorizationError(f"{label} is malformed")
    start = bootstrap.parse_iso_ms(gap.get("start"))
    end = bootstrap.parse_iso_ms(gap.get("end"))
    if (
        start is None
        or end is None
        or end <= start
        or start % 60_000
        or end % 60_000
    ):
        raise BoundPlanAuthorizationError(f"{label} has invalid minute boundaries")
    return (end - start) // 60_000


def _v9_receipt_payload(authorized: AuthorizedBoundPlan) -> dict[str, Any]:
    context = authorized.api_repair_context
    if not isinstance(context, dict) or context.get("schemaVersion") != bootstrap.V9_API_GAP_PUBLISH_SCHEMA:
        raise BoundPlanAuthorizationError("authorized v9 API repair context is malformed")
    expected_context_keys = {
        "schemaVersion", "publishEvidence", "reviewedGapsByBase",
        "sourceOverridesByBase", "effectiveSourceSegmentsByBase",
        "frameReportsByBase", "contractGraph", "resolutionGraph",
        "overrideSummary", "reviewedSummary",
    }
    if set(context) != expected_context_keys:
        raise BoundPlanAuthorizationError("authorized v9 API repair context shape drifted")

    # The authorization context is not a durable substitute for the evidence
    # graph.  Replay the complete v9 chain again at receipt construction time,
    # including every nested raw/receipt/ledger binding, and retain the stable
    # file identities for one final check immediately before returning.
    try:
        replayed = bootstrap.validate_v9_api_repair_evidence(authorized.bound_plan)
    except (OSError, RuntimeError, TypeError, UnicodeError, ValueError) as error:
        raise BoundPlanAuthorizationError(
            f"v9 receipt evidence replay failed: {error}"
        ) from error
    replay_keys = expected_context_keys | {"stageRoot", "_stableArtifacts"}
    if not isinstance(replayed, dict) or set(replayed) != replay_keys:
        raise BoundPlanAuthorizationError("v9 receipt evidence replay shape drifted")
    replayed_context = {
        key: copy.deepcopy(replayed[key]) for key in expected_context_keys
    }
    if replayed_context != context:
        raise BoundPlanAuthorizationError(
            "v9 receipt evidence replay differs from the authorized context"
        )
    stable_artifacts = replayed.get("_stableArtifacts")
    if (
        not isinstance(stable_artifacts, tuple)
        or not all(
            isinstance(item, bootstrap.StableFileBinding)
            for item in stable_artifacts
        )
    ):
        raise BoundPlanAuthorizationError(
            "v9 receipt evidence replay lost its stable file bindings"
        )
    evidence = context.get("publishEvidence")
    if (
        not isinstance(evidence, dict)
        or tuple(evidence) != bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        or evidence.get("schemaVersion") != bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_SCHEMA
    ):
        raise BoundPlanAuthorizationError("authorized v9 publish evidence is malformed")
    for stem in (
        "repairPlan", "repairAuthorization", "apiReport", "resolutionOverlay",
        "sourceOverrideEvidence", "businessUnavailableEvidence",
        "supersededV8Result",
    ):
        values = (
            evidence.get(f"{stem}Path"),
            evidence.get(f"{stem}Sha256"),
            evidence.get(f"{stem}Bytes"),
        )
        optional = stem in {"resolutionOverlay", "businessUnavailableEvidence"}
        if all(value is None for value in values):
            if optional:
                continue
            raise BoundPlanAuthorizationError(f"v9 {stem} evidence binding is missing")
        if any(value is None for value in values):
            raise BoundPlanAuthorizationError(f"v9 {stem} path/SHA/bytes projection drifted")
        byte_length = values[2]
        if isinstance(byte_length, bool) or not isinstance(byte_length, int) or byte_length <= 0:
            raise BoundPlanAuthorizationError(f"v9 {stem} evidence byte length is invalid")
        path = _regular_confined_file(
            Path(str(values[0])), authorized.root, f"v9 {stem} evidence"
        )
        if (
            str(path) != str(values[0])
            or path.stat().st_size != byte_length
            or sha256_file(path) != _require_sha(values[1], f"v9 {stem} evidence SHA-256")
        ):
            raise BoundPlanAuthorizationError(f"v9 {stem} evidence bytes drifted")

    source_outer, _source_raw, _source_sha = _stable_json(
        Path(str(evidence["sourceOverrideEvidencePath"])),
        "v9 source-override evidence",
    )
    source_inner = source_outer.get("report") if isinstance(source_outer, dict) else None
    if (
        not isinstance(source_inner, dict)
        or source_inner.get("overrideContractSha256")
        != evidence.get("sourceOverrideContractSha256")
        or _canonical_json_sha256(source_inner.get("overrideContract"))
        != evidence.get("sourceOverrideContractSha256")
    ):
        raise BoundPlanAuthorizationError("v9 source-override contract bytes drifted")
    business: dict[str, Any] | None = None
    if evidence.get("businessUnavailableEvidencePath") is not None:
        business, _business_raw, _business_sha = _stable_json(
            Path(str(evidence["businessUnavailableEvidencePath"])),
            "v9 business-unavailable evidence",
        )
        if (
            not isinstance(business, dict)
            or business.get("policyContractSha256")
            != evidence.get("businessUnavailableContractSha256")
            or _canonical_json_sha256(business.get("policyContract"))
            != evidence.get("businessUnavailableContractSha256")
        ):
            raise BoundPlanAuthorizationError(
                "v9 business-unavailable contract bytes drifted"
            )
    api_result, _api_result_raw, api_result_sha = _stable_json(
        Path(str(evidence["apiReportPath"])),
        "v9 API repair result receipt replay",
    )
    if (
        api_result_sha != evidence.get("apiReportSha256")
        or set(api_result) != bootstrap._V9_API_REPAIR_RESULT_KEYS
        or api_result.get("schemaVersion") != bootstrap.V9_API_REPAIR_RESULT_SCHEMA
        or api_result.get("status") != "complete"
        or api_result.get("historyIndexStateCommitted") is not True
        or any(
            api_result.get(f"{result_stem}{suffix}")
            != evidence.get(f"{evidence_stem}{suffix}")
            for result_stem, evidence_stem in (
                ("repairPlan", "repairPlan"),
                ("repairAuthorization", "repairAuthorization"),
                ("resolutionOverlay", "resolutionOverlay"),
                ("sourceOverrideEvidence", "sourceOverrideEvidence"),
                ("businessUnavailableEvidence", "businessUnavailableEvidence"),
                ("supersededV8Result", "supersededV8Result"),
            )
            for suffix in ("Path", "Sha256", "Bytes")
        )
        or api_result.get("contractSha256") != evidence.get("contractSha256")
    ):
        raise BoundPlanAuthorizationError("v9 API repair result receipt drifted")

    graph = context.get("contractGraph")
    resolution = context.get("resolutionGraph")
    reviewed_by_base = context.get("reviewedGapsByBase")
    overrides_by_base = context.get("sourceOverridesByBase")
    effective_by_base = context.get("effectiveSourceSegmentsByBase")
    if not all(isinstance(value, dict) for value in (
        graph, resolution, reviewed_by_base, overrides_by_base, effective_by_base
    )):
        raise BoundPlanAuthorizationError("authorized v9 graph projections are malformed")
    override_summary = bootstrap._v9_override_summary(overrides_by_base)
    if override_summary != context.get("overrideSummary") or graph.get(
        "overrideSummary"
    ) != override_summary:
        raise BoundPlanAuthorizationError("v9 override receipt summary/hash drifted")

    actions = authorized.bound_plan.get("actions")
    discovery_actions = authorized.discovery_plan.get("actions")
    if not isinstance(actions, list) or not isinstance(discovery_actions, list):
        raise BoundPlanAuthorizationError("v9 receipt has no bound/discovery actions")
    original_by_base = {
        str(item.get("baseSymbol") or "").upper(): item
        for item in discovery_actions
        if isinstance(item, dict) and item.get("status") == "ready"
    }
    ready_actions = [
        item for item in actions
        if isinstance(item, dict) and item.get("status") == "ready"
    ]
    ready_bases = [str(item.get("baseSymbol") or "").upper() for item in ready_actions]
    if (
        not ready_bases
        or len(ready_bases) != len(set(ready_bases))
        or set(original_by_base) != set(ready_bases)
        or set(reviewed_by_base) != set(ready_bases)
        or set(overrides_by_base) != set(ready_bases)
        or set(effective_by_base) != set(ready_bases)
    ):
        raise BoundPlanAuthorizationError("v9 receipt ready-base coverage drifted")
    result_frames = api_result.get("reports")
    if not isinstance(result_frames, list) or [
        str(item.get("baseSymbol") or "").upper() if isinstance(item, dict) else ""
        for item in result_frames
    ] != ready_bases:
        raise BoundPlanAuthorizationError("v9 receipt result-frame coverage/order drifted")
    result_frames_by_base = {
        str(item["baseSymbol"]).upper(): item for item in result_frames
    }
    if result_frames_by_base != context.get("frameReportsByBase"):
        raise BoundPlanAuthorizationError("v9 receipt result-frame context drifted")

    documented_hashes: dict[str, str] = {}
    reviewed_ids_by_base: dict[str, list[str]] = {}
    override_ids_by_base: dict[str, list[str]] = {}
    override_hashes_by_base: dict[str, str] = {}
    effective_hashes_by_base: dict[str, str] = {}
    documented_count = documented_minutes = 0
    reviewed: list[dict[str, Any]] = []
    all_overrides: list[dict[str, Any]] = []
    for action in ready_actions:
        base = str(action["baseSymbol"]).upper()
        original = original_by_base[base]
        legacy = copy.deepcopy(original.get("documentedSourceGaps", []))
        base_reviewed = copy.deepcopy(reviewed_by_base[base])
        overrides = copy.deepcopy(overrides_by_base[base])
        effective = copy.deepcopy(effective_by_base[base])
        if not all(isinstance(value, list) for value in (
            legacy, base_reviewed, overrides, effective
        )) or not effective:
            raise BoundPlanAuthorizationError(f"v9 receipt projection is malformed: {base}")
        combined = [*legacy, *base_reviewed]
        frame = action.get("frameTemplate")
        if (
            action.get("documentedSourceGaps", []) != combined
            or action.get("sourceSegments") != effective
            or not isinstance(frame, dict)
            or frame.get("sourceSegments") != effective
        ):
            raise BoundPlanAuthorizationError(
                f"v9 receipt documented/segment projection drifted: {base}"
            )
        documented_hashes[base] = _canonical_json_sha256(combined)
        reviewed_ids = [str(item.get("id") or "") for item in base_reviewed]
        override_ids = [str(item.get("overrideId") or "") for item in overrides]
        if (
            any(not value for value in [*reviewed_ids, *override_ids])
            or len(reviewed_ids) != len(set(reviewed_ids))
            or len(override_ids) != len(set(override_ids))
        ):
            raise BoundPlanAuthorizationError(f"v9 receipt IDs are invalid: {base}")
        reviewed_ids_by_base[base] = reviewed_ids
        override_ids_by_base[base] = override_ids
        override_hashes_by_base[base] = _canonical_json_sha256(overrides)
        effective_hashes_by_base[base] = _canonical_json_sha256(effective)
        result_frame = result_frames_by_base[base]
        if (
            set(result_frame) != bootstrap._V9_API_REPAIR_FRAME_REPORT_KEYS
            or result_frame.get("sourceOverrideIds") != override_ids
            or result_frame.get("sourceOverrideMinutes")
            != sum(int(item["minutes"]) for item in overrides)
            or result_frame.get("effectiveSourceSegments") != effective
            or result_frame.get("effectiveSourceSegmentsSha256")
            != effective_hashes_by_base[base]
            or result_frame.get("reviewedDocumentedGaps") != base_reviewed
        ):
            raise BoundPlanAuthorizationError(
                f"v9 receipt result-frame projection drifted: {base}"
            )
        documented_count += len(combined)
        documented_minutes += sum(
            _documented_gap_minutes(item, f"{base} documented gap")
            for item in combined
        )
        reviewed.extend(base_reviewed)
        all_overrides.extend(overrides)

    reviewed_kinds: dict[str, int] = {}
    for item in reviewed:
        kind = str(item.get("resolutionKind") or "")
        if kind not in {"valid-empty", "business-unavailable"}:
            raise BoundPlanAuthorizationError("v9 receipt resolution kind is invalid")
        reviewed_kinds[kind] = reviewed_kinds.get(kind, 0) + 1
    reviewed_summary = {
        "count": len(reviewed),
        "minutes": sum(
            _documented_gap_minutes(item, "v9 reviewed API gap") for item in reviewed
        ),
        "ids": [str(item["id"]) for item in reviewed],
        "sha256": _canonical_json_sha256(reviewed),
        "byKind": dict(sorted(reviewed_kinds.items())),
    }
    if (
        reviewed_summary != context.get("reviewedSummary")
        or resolution.get("reviewedSummary") != reviewed_summary
    ):
        raise BoundPlanAuthorizationError("v9 reviewed receipt summary/hash drifted")
    source_contract = source_inner.get("overrideContract")
    if (
        not isinstance(source_contract, dict)
        or source_contract.get("overrides") != all_overrides
    ):
        raise BoundPlanAuthorizationError(
            "v9 receipt source-override contract projection drifted"
        )
    graph_business_by_gap = graph.get("businessUnavailablePoliciesByGapId")
    if not isinstance(graph_business_by_gap, dict):
        raise BoundPlanAuthorizationError("v9 receipt business policy graph is malformed")
    if business is None:
        if graph_business_by_gap:
            raise BoundPlanAuthorizationError(
                "v9 receipt business policy exists without evidence"
            )
    else:
        policy_contract = business.get("policyContract")
        policies = policy_contract.get("policies") if isinstance(policy_contract, dict) else None
        policy_map = {
            str(item.get("originalGapId") or ""): item
            for item in policies if isinstance(item, dict)
        } if isinstance(policies, list) else {}
        if (
            not isinstance(policies, list)
            or len(policy_map) != len(policies)
            or "" in policy_map
            or policy_map != graph_business_by_gap
        ):
            raise BoundPlanAuthorizationError(
                "v9 receipt business policy contract projection drifted"
            )
    if evidence.get("contractSha256") != graph.get("contractSha256"):
        raise BoundPlanAuthorizationError("v9 receipt contract SHA-256 drifted")
    receipt = {
        "schemaVersion": V9_API_REPAIR_RECEIPT_SCHEMA,
        "contractSha256": evidence["contractSha256"],
        "sourceOverrideContractSha256": evidence["sourceOverrideContractSha256"],
        "businessUnavailableContractSha256": evidence[
            "businessUnavailableContractSha256"
        ],
        "documentedGapCount": documented_count,
        "documentedGapMinutes": documented_minutes,
        "reviewedGapCount": reviewed_summary["count"],
        "reviewedGapMinutes": reviewed_summary["minutes"],
        "reviewedGapKinds": reviewed_summary["byKind"],
        "documentedGapContractSha256ByBase": documented_hashes,
        "reviewedGapIdsByBase": reviewed_ids_by_base,
        "reviewedGapsSha256": reviewed_summary["sha256"],
        "sourceOverrideCount": override_summary["count"],
        "sourceOverrideMinutes": override_summary["minutes"],
        "sourceOverrideIds": copy.deepcopy(override_summary["ids"]),
        "sourceOverrideIdsByBase": override_ids_by_base,
        "sourceOverridesSha256": _canonical_json_sha256(all_overrides),
        "sourceOverridesSha256ByBase": override_hashes_by_base,
        "effectiveSourceSegmentsSha256ByBase": effective_hashes_by_base,
        "evidence": copy.deepcopy(evidence),
    }
    try:
        bootstrap._reverify_stable_bindings(stable_artifacts)
    except (OSError, RuntimeError, TypeError, ValueError) as error:
        raise BoundPlanAuthorizationError(
            f"v9 receipt evidence changed during replay: {error}"
        ) from error
    return receipt


def api_repair_receipt_payload(
    authorized: AuthorizedBoundPlan,
) -> dict[str, Any] | None:
    """Rebuild the exact schema-specific receipt from authorized artifacts."""

    context = authorized.api_repair_context
    if context is None:
        return None
    if context.get("schemaVersion") == bootstrap.V9_API_GAP_PUBLISH_SCHEMA:
        return _v9_receipt_payload(authorized)
    if set(context) != {
        "publishEvidence",
        "reviewedGapsByBase",
        "frameReportsByBase",
        "contractGraph",
    }:
        raise BoundPlanAuthorizationError("authorized v8 API repair context shape drifted")
    evidence = context.get("publishEvidence")
    reviewed_by_base = context.get("reviewedGapsByBase")
    if (
        not isinstance(evidence, dict)
        or tuple(evidence) != API_REPAIR_PUBLISH_EVIDENCE_KEYS
        or not isinstance(reviewed_by_base, dict)
    ):
        raise BoundPlanAuthorizationError("authorized v8 API repair evidence is malformed")

    actions = authorized.bound_plan.get("actions")
    discovery_actions = authorized.discovery_plan.get("actions")
    if not isinstance(actions, list) or not isinstance(discovery_actions, list):
        raise BoundPlanAuthorizationError("v8 receipt has no bound/discovery actions")
    original_by_base = {
        str(item.get("baseSymbol") or "").upper(): item
        for item in discovery_actions
        if isinstance(item, dict) and item.get("status") == "ready"
    }
    ready_actions = [
        item for item in actions
        if isinstance(item, dict) and item.get("status") == "ready"
    ]
    ready_bases = [str(item.get("baseSymbol") or "").upper() for item in ready_actions]
    if (
        not ready_bases
        or len(ready_bases) != len(set(ready_bases))
        or set(original_by_base) != set(ready_bases)
        or not set(reviewed_by_base).issubset(ready_bases)
    ):
        raise BoundPlanAuthorizationError("v8 receipt ready-base coverage drifted")

    documented_hashes: dict[str, str] = {}
    reviewed_ids: dict[str, list[str]] = {}
    documented_count = 0
    documented_minutes = 0
    reviewed_count = 0
    reviewed_minutes = 0
    for action in ready_actions:
        base = str(action["baseSymbol"]).upper()
        original = original_by_base[base]
        legacy = copy.deepcopy(original.get("documentedSourceGaps", []))
        reviewed = copy.deepcopy(reviewed_by_base.get(base, []))
        if not isinstance(legacy, list) or not isinstance(reviewed, list):
            raise BoundPlanAuthorizationError(f"v8 receipt documented gaps are malformed: {base}")
        combined = [*legacy, *reviewed]
        if action.get("documentedSourceGaps", []) != combined:
            raise BoundPlanAuthorizationError(
                f"v8 receipt documented-gap projection drifted: {base}"
            )
        ids = [str(item.get("id") or "") for item in reviewed if isinstance(item, dict)]
        if len(ids) != len(reviewed) or any(not value for value in ids) or len(ids) != len(set(ids)):
            raise BoundPlanAuthorizationError(f"v8 receipt reviewed gap IDs are invalid: {base}")
        documented_hashes[base] = _canonical_json_sha256(combined)
        reviewed_ids[base] = ids
        documented_count += len(combined)
        reviewed_count += len(reviewed)
        documented_minutes += sum(
            _documented_gap_minutes(item, f"{base} documented gap") for item in combined
        )
        reviewed_minutes += sum(
            _documented_gap_minutes(item, f"{base} reviewed API gap") for item in reviewed
        )

    return {
        "schemaVersion": API_REPAIR_RECEIPT_SCHEMA,
        "contractSha256": evidence["contractSha256"],
        "documentedGapCount": documented_count,
        "documentedGapMinutes": documented_minutes,
        "reviewedGapCount": reviewed_count,
        "reviewedGapMinutes": reviewed_minutes,
        "documentedGapContractSha256ByBase": documented_hashes,
        "reviewedGapIdsByBase": reviewed_ids,
        "evidence": copy.deepcopy(evidence),
    }


def validate_bootstrap_publish_commit(
    authorized: AuthorizedBoundPlan,
) -> dict[str, Any] | None:
    """Strictly replay the v8 bootstrap permission and committed destinations."""

    context = authorized.api_repair_context
    if context is None:
        return None
    evidence = context.get("publishEvidence") if isinstance(context, dict) else None
    commit = authorized.apply_report.get("publishCommit")
    expected_keys = {
        "schemaVersion",
        "status",
        "transactionId",
        "plan",
        "formalIndexBefore",
        "formalIndexAfter",
        "reportPath",
        "publishedHistoryFiles",
        "apiRepairContractSha256",
        "adoption",
    }
    if not isinstance(evidence, dict) or not isinstance(commit, dict) or set(commit) != expected_keys:
        raise BoundPlanAuthorizationError("v8 bootstrap publishCommit shape drifted")
    if (
        commit.get("schemaVersion") != BOOTSTRAP_PUBLISH_RECEIPT_SCHEMA
        or commit.get("status") != "committed"
        or authorized.apply_report.get("apiRepairEvidence") != evidence
        or commit.get("apiRepairContractSha256") != evidence.get("contractSha256")
    ):
        raise BoundPlanAuthorizationError("v8 bootstrap publishCommit authority drifted")

    plan = commit.get("plan")
    if not isinstance(plan, dict) or set(plan) != {"path", "sha256", "bytes"}:
        raise BoundPlanAuthorizationError("v8 bootstrap publishCommit plan binding is malformed")
    _same_path(
        _stored_path(plan.get("path"), "bootstrap publish plan path"),
        authorized.bound_plan_path,
        "bootstrap publish plan",
    )
    if (
        plan.get("path") != str(authorized.bound_plan_path)
        or plan.get("path") != authorized.apply_report.get("planPath")
        or plan.get("sha256") != authorized.bound_plan_sha256
        or plan.get("bytes") != authorized.bound_plan_path.stat().st_size
    ):
        raise BoundPlanAuthorizationError("v8 bootstrap publishCommit plan bytes drifted")

    before = commit.get("formalIndexBefore")
    after = commit.get("formalIndexAfter")
    for label, binding in (("before", before), ("after", after)):
        if (
            not isinstance(binding, dict)
            or set(binding) != {"path", "sha256", "bytes"}
            or not _valid_sha(binding.get("sha256"))
            or isinstance(binding.get("bytes"), bool)
            or not isinstance(binding.get("bytes"), int)
            or int(binding["bytes"]) <= 0
        ):
            raise BoundPlanAuthorizationError(
                f"v8 bootstrap formalIndex{label.title()} binding is malformed"
            )
        _same_path(
            _stored_path(binding.get("path"), f"bootstrap formal index {label} path"),
            authorized.index_path,
            f"bootstrap formal index {label}",
        )
        if binding.get("path") != str(authorized.index_path):
            raise BoundPlanAuthorizationError(
                f"v8 bootstrap formalIndex{label.title()} path spelling drifted"
            )
    original_index_sha = _require_sha(
        authorized.bound_plan.get("inputs", {}).get("indexSha256"),
        "bound plan formal input SHA-256",
    )
    if (
        before.get("sha256") != original_index_sha
        or before.get("sha256") != authorized.apply_report.get("formalIndexInputSha256")
    ):
        raise BoundPlanAuthorizationError("v8 bootstrap formalIndexBefore authority drifted")

    report_path = _stored_path(commit.get("reportPath"), "bootstrap publish receipt path")
    _same_path(report_path, authorized.apply_report_path, "bootstrap publish receipt")
    if commit.get("reportPath") != str(authorized.apply_report_path):
        raise BoundPlanAuthorizationError("v8 bootstrap publish receipt path spelling drifted")

    histories = commit.get("publishedHistoryFiles")
    actions = authorized.bound_plan.get("actions")
    ready_actions = [
        item for item in actions or []
        if isinstance(item, dict) and item.get("status") == "ready"
    ] if isinstance(actions, list) else []
    if not isinstance(histories, list) or len(histories) != len(ready_actions):
        raise BoundPlanAuthorizationError("v8 bootstrap published-history coverage drifted")
    history_destinations: list[str] = []
    for action, binding in zip(ready_actions, histories):
        base = str(action.get("baseSymbol") or "").upper()
        if not isinstance(binding, dict) or set(binding) != {
            "baseSymbol", "path", "sha256", "bytes"
        }:
            raise BoundPlanAuthorizationError(
                f"v8 bootstrap published-history binding is malformed: {base}"
            )
        expected_path = authorized.root / "public" / "data" / "history" / base / "1m.json"
        actual_path = _regular_confined_file(
            _stored_path(binding.get("path"), f"bootstrap published history path {base}"),
            authorized.root / "public" / "data" / "history",
            f"bootstrap published history {base}",
        )
        try:
            expected_resolved = expected_path.resolve(strict=True)
        except OSError as error:
            raise BoundPlanAuthorizationError(
                f"v8 bootstrap published history is missing: {base}"
            ) from error
        expected_sha = _require_sha(
            action.get("stagedHistorySha256"), f"{base} bound staged history SHA-256"
        )
        if (
            binding.get("baseSymbol") != base
            or actual_path != expected_resolved
            or binding.get("path") != str(expected_resolved)
            or binding.get("sha256") != expected_sha
            or binding.get("bytes") != actual_path.stat().st_size
            or sha256_file(actual_path) != expected_sha
        ):
            raise BoundPlanAuthorizationError(
                f"v8 bootstrap published-history bytes drifted: {base}"
            )
        history_destinations.append(str(binding["path"]))

    adoption = {
        "authority": "same-transaction-formal-index-history-and-report",
        "requiredStateTransition": "api-repaired-to-formal-published-adopted",
        "replayRule": "reopen-receipt-and-all-published-paths-by-sha256-and-bytes",
    }
    if commit.get("adoption") != adoption:
        raise BoundPlanAuthorizationError("v8 bootstrap publish adoption contract drifted")
    seed = {
        "schemaVersion": BOOTSTRAP_PERMISSION_SCHEMA,
        "plan": copy.deepcopy(plan),
        "formalIndexBefore": copy.deepcopy(before),
        "reportPath": commit["reportPath"],
        "historyDestinations": history_destinations,
        "apiRepairContractSha256": commit["apiRepairContractSha256"],
    }
    if commit.get("transactionId") != _canonical_json_sha256(seed):
        raise BoundPlanAuthorizationError("v8 bootstrap permission transactionId drifted")
    return copy.deepcopy(commit)


def derivation_lineage_path(root: Path) -> Path:
    return root / "validation" / "reports" / "history_derivation_lineage.json"


def _validate_derivation_lineage(
    *,
    root: Path,
    index_path: Path,
    index: dict[str, Any],
    index_sha256: str,
    canonical_report_path: Path,
    canonical_report_sha256: str,
    canonical_output_sha256: str,
    canonical_output_byte_length: int,
    lineage_path: Path,
    verify_files: bool,
) -> tuple[Path, str]:
    fixed = derivation_lineage_path(root)
    lineage_path = _exact_file(lineage_path, fixed, root, "history derivation lineage report")
    lineage, _lineage_raw, lineage_sha = _stable_json(lineage_path, "history derivation lineage report")
    if (
        lineage.get("schemaVersion") != DERIVATION_LINEAGE_SCHEMA
        or lineage.get("status") != "passed"
        or lineage.get("published") is not True
    ):
        raise BoundPlanAuthorizationError("history derivation lineage is not a published pass")
    canonical = lineage.get("canonicalAuthorization")
    if not isinstance(canonical, dict):
        raise BoundPlanAuthorizationError("history derivation lineage lacks canonical authorization")
    _same_path(
        _stored_path(canonical.get("path"), "derivation canonical report path"),
        canonical_report_path,
        "derivation canonical report",
    )
    if canonical.get("sha256") != canonical_report_sha256:
        raise BoundPlanAuthorizationError("history derivation canonical report SHA-256 is stale")
    if (
        canonical.get("outputIndexSha256") != canonical_output_sha256
        or canonical.get("outputIndexByteLength") != canonical_output_byte_length
    ):
        raise BoundPlanAuthorizationError("history derivation does not start at the canonical output index")

    derivation = lineage.get("derivation")
    if not isinstance(derivation, dict):
        raise BoundPlanAuthorizationError("history derivation payload is missing")
    source_index = derivation.get("sourceIndex")
    output_index = derivation.get("outputIndex")
    code = derivation.get("code")
    argv = derivation.get("argv")
    frames = derivation.get("frames")
    generation_id = derivation.get("generationId")
    if not isinstance(generation_id, str) or not generation_id.startswith("d") or len(generation_id) != 39:
        raise BoundPlanAuthorizationError("history derivation generationId is malformed")
    if not all(isinstance(value, dict) for value in (source_index, output_index, code)):
        raise BoundPlanAuthorizationError("history derivation index/code bindings are malformed")
    if (
        source_index.get("sha256") != canonical_output_sha256
        or source_index.get("byteLength") != canonical_output_byte_length
    ):
        raise BoundPlanAuthorizationError("history derivation source index SHA-256 is stale")
    _same_path(_stored_path(source_index.get("path"), "derivation source index path"), index_path, "derivation source index")
    _same_path(_stored_path(output_index.get("path"), "derived output index path"), index_path, "derived output index")
    if output_index.get("sha256") != index_sha256 or output_index.get("byteLength") != index_path.stat().st_size:
        raise BoundPlanAuthorizationError("history derivation output index byte binding is stale")
    expected_counts = {
        "symbolCount": 129,
        "frameCount": 774,
        "timeframeCounts": {name: 129 for name in ("1m", "5m", "15m", "1h", "4h", "1d")},
    }
    actual_counts = {
        "symbolCount": index.get("symbolCount"),
        "frameCount": index.get("frameCount"),
        "timeframeCounts": index.get("timeframeCounts"),
    }
    if output_index.get("counts") != expected_counts or actual_counts != expected_counts:
        raise BoundPlanAuthorizationError("history derivation does not bind the exact 129/774 surface")
    embedded = index.get("derivationLineage")
    if (
        not isinstance(embedded, dict)
        or embedded.get("schemaVersion") != DERIVATION_LINEAGE_SCHEMA
        or embedded.get("generationId") != generation_id
        or embedded.get("canonicalAuthorizationSha256") != canonical_report_sha256
        or embedded.get("canonicalOutputIndexSha256") != canonical_output_sha256
    ):
        raise BoundPlanAuthorizationError("derived index lineage header is stale")
    code_path = _exact_file(
        _stored_path(code.get("path"), "derivation code path"),
        root / "validation" / "derive_timeframes_from_1m.py",
        root,
        "derivation code",
    )
    if code.get("sha256") != sha256_file(code_path) or code.get("byteLength") != code_path.stat().st_size:
        raise BoundPlanAuthorizationError("history derivation code byte binding is stale")
    generation_prefix = f"d{canonical_output_sha256[:12]}-{code['sha256'][:12]}-"
    generation_suffix = generation_id[len(generation_prefix):]
    if (
        not generation_id.startswith(generation_prefix)
        or len(generation_suffix) != 12
        or any(character not in "0123456789abcdef" for character in generation_suffix)
    ):
        raise BoundPlanAuthorizationError("history derivation generationId is not bound to its input/code")
    if (
        not isinstance(argv, list)
        or not argv
        or any(not isinstance(value, str) or "--allow-network" in value for value in argv)
    ):
        raise BoundPlanAuthorizationError("history derivation argv binding is malformed")
    _same_path(
        _stored_path(argv[0], "derivation argv script path"),
        code_path,
        "derivation argv script",
    )
    if not isinstance(frames, list) or len(frames) != 645:
        raise BoundPlanAuthorizationError("history derivation frame receipt is not exactly 129 x 5")

    symbols = index.get("symbols")
    if not isinstance(symbols, dict) or len(symbols) != 129:
        raise BoundPlanAuthorizationError("derived index symbol map is not exactly 129")
    expected_pairs = {(base, timeframe) for base in symbols for timeframe in ("5m", "15m", "1h", "4h", "1d")}
    seen: set[tuple[str, str]] = set()
    source_cache: dict[Path, tuple[int, str]] = {}
    for position, record in enumerate(frames):
        if not isinstance(record, dict):
            raise BoundPlanAuthorizationError(f"derivation frame receipt {position} is malformed")
        base = str(record.get("baseSymbol") or "")
        timeframe = str(record.get("timeframe") or "")
        pair = (base, timeframe)
        if pair not in expected_pairs or pair in seen:
            raise BoundPlanAuthorizationError(f"derivation frame identity is invalid or duplicated: {base}/{timeframe}")
        seen.add(pair)
        symbol = symbols.get(base)
        frame = symbol.get("timeframes", {}).get(timeframe) if isinstance(symbol, dict) else None
        source_frame = symbol.get("timeframes", {}).get("1m") if isinstance(symbol, dict) else None
        if not isinstance(frame, dict) or not isinstance(source_frame, dict):
            raise BoundPlanAuthorizationError(f"derived index frame is missing: {base}/{timeframe}")
        if record.get("file") != frame.get("file"):
            raise BoundPlanAuthorizationError(f"derivation frame URL binding is stale: {base}/{timeframe}")
        if record.get("file") != f"/data/history/{base}/{timeframe}.{generation_id}.json":
            raise BoundPlanAuthorizationError(f"derivation frame URL is not generation-confined: {base}/{timeframe}")
        path = _regular_confined_file(
            root / "public" / str(frame.get("file") or "").lstrip("/"),
            root / "public" / "data" / "history",
            f"derived frame {base}/{timeframe}",
        )
        _same_path(_stored_path(record.get("path"), f"derived frame receipt path {base}/{timeframe}"), path, f"derived frame receipt {base}/{timeframe}")
        expected_sha = _require_sha(record.get("sha256"), f"derived frame SHA {base}/{timeframe}")
        if (
            record.get("byteLength") != path.stat().st_size
            or frame.get("outputByteLength") != record.get("byteLength")
            or frame.get("outputSha256") != expected_sha
        ):
            raise BoundPlanAuthorizationError(f"derivation frame byte metadata is stale: {base}/{timeframe}")
        source = record.get("input1m")
        if not isinstance(source, dict) or source.get("file") != source_frame.get("file"):
            raise BoundPlanAuthorizationError(f"derivation 1m input binding is stale: {base}/{timeframe}")
        source_path = _regular_confined_file(
            root / "public" / str(source_frame.get("file") or "").lstrip("/"),
            root / "public" / "data" / "history",
            f"derivation 1m input {base}",
        )
        _same_path(_stored_path(source.get("path"), f"derivation 1m receipt path {base}"), source_path, f"derivation 1m receipt {base}")
        source_sha = _require_sha(source.get("sha256"), f"derivation 1m SHA {base}")
        if source.get("byteLength") != source_path.stat().st_size:
            raise BoundPlanAuthorizationError(f"derivation 1m input length is stale: {base}")
        derived_from = frame.get("derivedFrom")
        if not isinstance(derived_from, dict) or derived_from.get("inputSha256") != source_sha:
            raise BoundPlanAuthorizationError(f"derived frame does not name its receipt 1m SHA: {base}/{timeframe}")
        if verify_files:
            if sha256_file(path) != expected_sha:
                raise BoundPlanAuthorizationError(f"derived frame bytes drifted: {base}/{timeframe}")
            cached = source_cache.get(source_path)
            if cached is None:
                cached = (source_path.stat().st_size, sha256_file(source_path))
                source_cache[source_path] = cached
            if cached != (source.get("byteLength"), source_sha):
                raise BoundPlanAuthorizationError(f"derivation 1m bytes drifted: {base}")
    if seen != expected_pairs:
        raise BoundPlanAuthorizationError("history derivation frame identities are incomplete")
    return lineage_path, lineage_sha


def authorize_from_report(
    report_path: Path,
    *,
    root: Path,
    index_path: Path | None = None,
    verify_staged_files: bool = False,
    derivation_report_path: Path | None = None,
    verify_derivation_files: bool = False,
) -> AuthorizedBoundPlan:
    """Load the fixed canonicalizer receipt, then replay its underlying chain."""

    root = Path(os.path.abspath(root)).resolve(strict=True)
    fixed = authorization_report_path(root)
    report_path = _exact_file(report_path, fixed, root, "post-publish authorization report")
    report, _raw, report_sha = _stable_json(report_path, "post-publish authorization report")
    if (
        report.get("schemaVersion") != AUTHORIZATION_REPORT_SCHEMA
        or report.get("status") != "passed"
        or report.get("published") is not True
    ):
        raise BoundPlanAuthorizationError("post-publish authorization report is not a published pass")
    authorization = report.get("authorization")
    if not isinstance(authorization, dict):
        raise BoundPlanAuthorizationError("post-publish authorization payload is missing")
    authorized = authorize_bound_plan(
        root=root,
        index_path=index_path or root / "public" / "data" / "history" / "index.json",
        apply_report_path=_stored_path(authorization.get("applyReportPath"), "authorized apply report path"),
        orchestration_path=_stored_path(authorization.get("orchestrationPath"), "authorized orchestration path"),
        state_path=_stored_path(authorization.get("statePath"), "authorized state path"),
        bound_plan_path=_stored_path(authorization.get("boundPlanPath"), "authorized bound plan path"),
        verify_staged_files=verify_staged_files,
    )
    expected_api_repair = api_repair_receipt_payload(authorized)
    if expected_api_repair is None:
        if "apiRepair" in report:
            raise BoundPlanAuthorizationError(
                "legacy post-publish receipt must not contain an apiRepair block"
            )
    elif report.get("apiRepair") != expected_api_repair:
        raise BoundPlanAuthorizationError(
            "post-publish apiRepair receipt does not exactly replay"
        )
    reported_paths = {
        "applyReportPath": authorized.apply_report_path,
        "orchestrationPath": authorized.orchestration_path,
        "statePath": authorized.state_path,
        "boundPlanPath": authorized.bound_plan_path,
        "discoveryPlanPath": authorized.discovery_plan_path,
    }
    for key, expected_path in reported_paths.items():
        _same_path(_stored_path(authorization.get(key), f"authorized {key}"), expected_path, f"authorized {key}")
    expected = {
        "applyReportSha256": authorized.apply_report_sha256,
        "orchestrationSha256": authorized.orchestration_sha256,
        "stateSha256": authorized.state_sha256,
        "boundPlanSha256": authorized.bound_plan_sha256,
        "discoveryPlanSha256": authorized.discovery_plan_sha256,
        "toolchainBundleSha256": authorized.toolchain_bundle_sha256,
    }
    for key, value in expected.items():
        if authorization.get(key) != value:
            raise BoundPlanAuthorizationError(f"post-publish authorization {key} is stale")
    formal = report.get("formalIndex")
    if not isinstance(formal, dict):
        raise BoundPlanAuthorizationError("post-publish authorization formalIndex binding is missing")
    _same_path(_stored_path(formal.get("path"), "canonical formal index path"), authorized.index_path, "canonical formal index")
    input_sha = _require_sha(formal.get("inputSha256"), "canonical input index SHA-256")
    input_length = formal.get("inputByteLength")
    output_sha = _require_sha(formal.get("outputSha256"), "canonical output index SHA-256")
    output_length = formal.get("outputByteLength")
    if isinstance(input_length, bool) or not isinstance(input_length, int) or input_length <= 0:
        raise BoundPlanAuthorizationError("canonical input index byte length is invalid")
    if isinstance(output_length, bool) or not isinstance(output_length, int) or output_length <= 0:
        raise BoundPlanAuthorizationError("canonical output index byte length is invalid")
    publish_commit = validate_bootstrap_publish_commit(authorized)
    if publish_commit is not None:
        committed_index = publish_commit["formalIndexAfter"]
        if (
            input_sha != committed_index.get("sha256")
            or input_length != committed_index.get("bytes")
        ):
            raise BoundPlanAuthorizationError(
                "canonical receipt input is not the committed bootstrap output index"
            )
    lineage_path: Path | None = None
    lineage_sha: str | None = None
    if authorized.index_sha256 == output_sha and authorized.index_path.stat().st_size == output_length:
        if derivation_report_path is not None:
            raise BoundPlanAuthorizationError("derivation lineage was supplied for an undifferentiated canonical index")
    else:
        if derivation_report_path is None:
            raise BoundPlanAuthorizationError("current history index differs from canonical output without derivation lineage")
        lineage_path, lineage_sha = _validate_derivation_lineage(
            root=root,
            index_path=authorized.index_path,
            index=authorized.index,
            index_sha256=authorized.index_sha256,
            canonical_report_path=report_path,
            canonical_report_sha256=report_sha,
            canonical_output_sha256=output_sha,
            canonical_output_byte_length=output_length,
            lineage_path=derivation_report_path,
            verify_files=verify_derivation_files,
        )
    return replace(
        authorized,
        canonical_report_path=report_path,
        canonical_report_sha256=report_sha,
        canonical_index_input_sha256=input_sha,
        canonical_index_output_sha256=output_sha,
        derivation_report_path=lineage_path,
        derivation_report_sha256=lineage_sha,
    )
