"""Fail-closed controller for the final replay-site release pipeline.

This command does not discover, download, repair, or refresh market history.
It only joins already-existing release gates in their required order.  A dry
run fingerprints every immutable input and prints the exact argv templates,
while a real run records an atomic, resumable JSON journal after every gate.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

import formal_bound_plan
import full_history_contract as history_contract


ROOT = Path(__file__).resolve().parents[1]
SCHEMA_VERSION = "final-delivery-pipeline-v1"
DEFAULT_LOG = ROOT / "validation" / "reports" / "final_delivery_pipeline.json"
MAX_CAPTURE_CHARS = 64 * 1024
FORBIDDEN_COMMAND_TOKENS = (
    "set_post_trade_tail.py",
    "--allow-network",
    "--apply-plan",
)
EXPECTED_FULL_SYMBOL_COUNT = 129
EXPECTED_POST_PUBLISH_FRAME_COUNT = 439
EXPECTED_FULL_FRAME_COUNT = 774
EXPECTED_FULL_TRADE_COUNT = 4_808
EXPECTED_TIMEFRAME_COUNTS = {
    timeframe: EXPECTED_FULL_SYMBOL_COUNT
    for timeframe in ("1m", "5m", "15m", "1h", "4h", "1d")
}
EXPECTED_POST_PUBLISH_TIMEFRAME_COUNTS = {
    "1m": 129,
    "5m": 62,
    "15m": 62,
    "1h": 62,
    "4h": 62,
    "1d": 62,
}

STEP_NAMES = (
    "post_publish_canonicalization",
    "assessment",
    "classification",
    "history_surface",
    "full_trade_events",
    "curated_target4",
    "history_v2_build",
    "history_v2_validate",
    "history_v2_prune",
    "publish_assessed_dataset",
    "validate_published_assessed_dataset",
    "frontend_test",
    "frontend_build",
    "dist_history_validate",
    "dist_trade_asset_validate",
)

STEP_SCRIPTS = {
    "post_publish_canonicalization": "validation/post_publish_history_canonicalizer.py",
    "assessment": "validation/assess_full_trade_dataset.py",
    "classification": "validation/build_full_history_classification.py",
    "history_surface": "validation/validate_history_surface.py",
    "full_trade_events": "validation/validate_full_trade_events.py",
    "curated_target4": "validation/validate_target4_data.py",
    "history_v2_build": "validation/build_history_v2.py",
    "history_v2_validate": "validation/validate_history_v2.py",
    "history_v2_prune": "validation/prune_history_v2_generations.py",
    "publish_assessed_dataset": "validation/publish_assessed_trade_dataset.py",
    "validate_published_assessed_dataset": "validation/validate_published_assessed_dataset.py",
    "dist_history_validate": "validation/validate_dist_history.py",
    "dist_trade_asset_validate": "validation/validate_dist_trade_lazy_asset.py",
}

PATHS = {
    "sourceTrades": "src/data/trades-all.json",
    "sourceTradesManifest": "src/data/trades-all.manifest.json",
    "publishedAssessedTrades": "src/data/trades-all.assessed.json",
    "curatedTrades": "src/data/mvp-data.json",
    "curatedFinancials": "validation/normalized/trade_financials.json",
    "historyIndex": "public/data/history/index.json",
    "bootstrapAuthorization": "validation/reports/post_publish_history_canonicalization.json",
    "derivationLineage": "validation/reports/history_derivation_lineage.json",
    "assessedTrades": "validation/staging/trades-all.assessed.json",
    "assessmentManifest": "validation/staging/trades-all.assessed.manifest.json",
    "assessmentReport": "validation/reports/full_trade_assessment.json",
    "classification": "validation/reports/full_history_classification.json",
    "classificationReport": "validation/reports/full_history_classification_build.json",
    "surfaceReport": "validation/reports/full_history_surface_validation.json",
    "eventsReport": "validation/reports/full_trade_event_validation.json",
    "target4Report": "validation/reports/target4_data_validation.json",
    "historyV2BuildReport": "validation/reports/history_v2_build.json",
    "historyV2ValidationReport": "validation/reports/history_v2_validation.json",
    "historyV2PruneReport": "validation/reports/history_v2_prune.json",
    "historyV2Root": "public-runtime/data/history-v2",
    "historyV2Index": "public-runtime/data/history-v2/index.json",
    "distRoot": "dist",
    "distIndex": "dist/index.html",
    "distHistoryIndex": "dist/data/history-v2/index.json",
    "distHistoryReport": "validation/reports/target4_dist_validation.json",
    "distTradeReport": "validation/reports/dist_trade_lazy_asset_validation.json",
    "publishAssessmentReport": "validation/reports/assessed_trade_frontend_publish.json",
    "publishedAssessmentReport": "validation/reports/published_assessed_dataset_validation.json",
}


class PipelineError(RuntimeError):
    """A release gate could not be proved and the pipeline stopped."""


@dataclass(frozen=True)
class FrozenInputs:
    payload: dict[str, Any]
    digest: str
    tracked: dict[str, Path]
    stats: dict[str, tuple[int, int]]


Runner = Callable[[Sequence[str], Path, Mapping[str, str]], subprocess.CompletedProcess[str]]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def canonical_sha256(value: Any) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _safe_inside(root: Path, path: Path, label: str) -> Path:
    resolved_root = root.resolve()
    resolved = path.resolve()
    try:
        resolved.relative_to(resolved_root)
    except ValueError as error:
        raise PipelineError(f"{label} escapes the workspace: {resolved}") from error
    if path.is_symlink():
        raise PipelineError(f"{label} must not be a symlink: {path}")
    return resolved


def _required_file(path: Path, label: str) -> Path:
    if not path.is_file():
        raise PipelineError(f"required {label} is missing: {path}")
    return path


def fingerprint_file(path: Path) -> dict[str, Any]:
    before = path.stat()
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while block := handle.read(4 * 1024 * 1024):
            size += len(block)
            digest.update(block)
    after = path.stat()
    before_identity = (before.st_size, before.st_mtime_ns)
    after_identity = (after.st_size, after.st_mtime_ns)
    if before_identity != after_identity or size != after.st_size:
        raise PipelineError(f"input changed while it was fingerprinted: {path}")
    return {"byteLength": size, "sha256": digest.hexdigest()}


def _read_json(path: Path, label: str) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise PipelineError(f"{label} is not valid UTF-8 JSON: {path}: {error}") from error


def _relative(root: Path, path: Path) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return str(path.resolve())


def _add_tracked(
    root: Path,
    tracked: dict[str, Path],
    label: str,
    path: Path,
    *,
    allow_external: bool = False,
) -> Path:
    resolved = path.resolve() if allow_external else _safe_inside(root, path, label)
    _required_file(resolved, label)
    previous = tracked.get(label)
    if previous is not None and previous != resolved:
        raise PipelineError(f"duplicate frozen-input label points to two files: {label}")
    tracked[label] = resolved
    return resolved


def _cache_paths(value: Any) -> set[str]:
    found: set[str] = set()
    if isinstance(value, dict):
        for key, item in value.items():
            if key == "cachePath" and isinstance(item, str):
                found.add(item)
            else:
                found.update(_cache_paths(item))
    elif isinstance(value, list):
        for item in value:
            found.update(_cache_paths(item))
    return found


def _history_paths(index: Any) -> set[str]:
    if not isinstance(index, dict) or not isinstance(index.get("symbols"), dict):
        raise PipelineError("history index has no symbols object")
    found: set[str] = set()
    for base, symbol in index["symbols"].items():
        frames = symbol.get("timeframes") if isinstance(symbol, dict) else None
        if not isinstance(frames, dict):
            raise PipelineError(f"history index {base!r} has no timeframes object")
        for timeframe, frame in frames.items():
            file_value = frame.get("file") if isinstance(frame, dict) else None
            if not history_contract.valid_history_file_url(str(base), str(timeframe), file_value):
                raise PipelineError(f"history index {base}/{timeframe} has a non-canonical file")
            found.add(file_value.lstrip("/"))
    if not found:
        raise PipelineError("history index references no candle files")
    return found


def _fingerprint_group(
    root: Path,
    tracked: dict[str, Path],
    paths: Iterable[tuple[str, Path]],
    *,
    allow_external: bool = False,
) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for label, path in sorted(paths, key=lambda item: item[0]):
        resolved = _add_tracked(root, tracked, label, path, allow_external=allow_external)
        result[label] = fingerprint_file(resolved)
    return result


def freeze_release_inputs(
    root: Path,
    *,
    python_executable: Path,
    pnpm_executable: Path,
    node_executable: Path | None = None,
) -> FrozenInputs:
    """Hash every immutable release input without writing any output."""

    root = root.resolve()
    tracked: dict[str, Path] = {}
    authorization_path = root / PATHS["bootstrapAuthorization"]
    derivation_path = root / PATHS["derivationLineage"]
    history_index_path = root / PATHS["historyIndex"]
    try:
        authorized = formal_bound_plan.authorize_from_report(
            authorization_path,
            root=root,
            index_path=history_index_path,
            verify_staged_files=False,
            derivation_report_path=derivation_path,
            verify_derivation_files=True,
        )
    except (OSError, ValueError, formal_bound_plan.BoundPlanAuthorizationError) as error:
        raise PipelineError(f"bound bootstrap-plan authorization failed: {error}") from error
    source_paths = {
        key: root / value
        for key, value in PATHS.items()
        if key in {
            "sourceTrades",
            "sourceTradesManifest",
            "curatedTrades",
            "curatedFinancials",
            "historyIndex",
            "bootstrapAuthorization",
            "derivationLineage",
        }
    }
    # The formal downstream plan is never selected by a caller-supplied path.
    # It is discovered only by replaying the canonicalizer receipt through the
    # apply report, mutable stage state and immutable orchestration record.
    source_paths.update({
        "bootstrapPlan": authorized.bound_plan_path,
        "bootstrapApplyReport": authorized.apply_report_path,
        "bootstrapOrchestration": authorized.orchestration_path,
        "bootstrapState": authorized.state_path,
        "bootstrapDiscoveryPlan": authorized.discovery_plan_path,
    })
    sources = _fingerprint_group(
        root,
        tracked,
        ((f"source:{key}", path) for key, path in source_paths.items()),
    )
    index_payload = _read_json(source_paths["historyIndex"], "history index")
    plan_payload = _read_json(source_paths["bootstrapPlan"], "bootstrap plan")

    history_files = _fingerprint_group(
        root,
        tracked,
        (
            (f"history:{relative}", root / "public" / relative)
            for relative in _history_paths(index_payload)
        ),
    )

    evidence_relatives = _cache_paths(index_payload) | _cache_paths(plan_payload)
    evidence_items: list[tuple[str, Path]] = []
    for value in evidence_relatives:
        normalized = value.replace("\\", "/")
        if not normalized.startswith("validation/market_cache/http/") or ".." in Path(normalized).parts:
            raise PipelineError(f"unsafe evidence cachePath in frozen inputs: {value!r}")
        evidence_items.append((f"evidence:{normalized}", root / Path(normalized)))
    evidence_files = _fingerprint_group(root, tracked, evidence_items)

    code_candidates: set[Path] = {
        root / name
        for name in (
            "package.json",
            "pnpm-lock.yaml",
            "pnpm-workspace.yaml",
            "tsconfig.json",
            "vite.config.ts",
            "index.html",
        )
    }
    source_root = root / "src"
    if not source_root.is_dir():
        raise PipelineError(f"frontend source directory is missing: {source_root}")
    generated_frontend_source = (root / PATHS["publishedAssessedTrades"]).resolve()
    code_candidates.update(
        path
        for path in source_root.rglob("*")
        if path.is_file() and path.resolve() != generated_frontend_source
    )
    validation_root = root / "validation"
    if not validation_root.is_dir():
        raise PipelineError(f"validation directory is missing: {validation_root}")
    code_candidates.update(
        path
        for path in validation_root.glob("*.py")
        if path.is_file() and not path.name.startswith("test_")
    )
    for relative in STEP_SCRIPTS.values():
        if root / relative not in code_candidates:
            code_candidates.add(root / relative)
    code_files = _fingerprint_group(
        root,
        tracked,
        (
            (f"code:{_relative(root, path)}", path)
            for path in code_candidates
        ),
    )

    external_tools: list[tuple[str, Path]] = [
        ("tool:python", python_executable),
        ("tool:pnpm", pnpm_executable),
    ]
    if node_executable is not None:
        external_tools.append(("tool:node", node_executable))
    tool_files = _fingerprint_group(
        root,
        tracked,
        external_tools,
        allow_external=True,
    )

    payload = {
        "sourceFiles": sources,
        "historyFiles": history_files,
        "evidenceFiles": evidence_files,
        "codeFiles": code_files,
        "toolFiles": tool_files,
        "historySnapshot": {
            "version": index_payload.get("version") if isinstance(index_payload, dict) else None,
            "generatedAt": index_payload.get("generatedAt") if isinstance(index_payload, dict) else None,
            "historySnapshotAt": index_payload.get("historySnapshotAt") if isinstance(index_payload, dict) else None,
            "symbolCount": len(index_payload.get("symbols", {})) if isinstance(index_payload, dict) else None,
            "indexSha256": sources["source:historyIndex"]["sha256"],
        },
        "boundPlanAuthorization": {
            "authorizationReportPath": str(authorization_path.resolve()),
            "authorizationReportSha256": sources["source:bootstrapAuthorization"]["sha256"],
            "boundPlanPath": str(authorized.bound_plan_path),
            "boundPlanSha256": authorized.bound_plan_sha256,
            "applyReportPath": str(authorized.apply_report_path),
            "applyReportSha256": authorized.apply_report_sha256,
            "orchestrationPath": str(authorized.orchestration_path),
            "orchestrationSha256": authorized.orchestration_sha256,
            "statePath": str(authorized.state_path),
            "stateSha256": authorized.state_sha256,
            "discoveryPlanPath": str(authorized.discovery_plan_path),
            "discoveryPlanSha256": authorized.discovery_plan_sha256,
            "toolchainBundleSha256": authorized.toolchain_bundle_sha256,
            "canonicalIndexOutputSha256": authorized.canonical_index_output_sha256,
            "derivationReportPath": str(authorized.derivation_report_path),
            "derivationReportSha256": authorized.derivation_report_sha256,
        },
        "toolchain": {
            "pythonExecutable": str(python_executable.resolve()),
            "pythonVersion": platform.python_version(),
            "pnpmExecutable": str(pnpm_executable.resolve()),
            "nodeExecutable": str(node_executable.resolve()) if node_executable is not None else None,
            "platform": platform.platform(),
        },
        "generatedInputPolicy": {
            "path": PATHS["publishedAssessedTrades"],
            "producerStep": "publish_assessed_dataset",
            "excludedFromImmutableSourceFingerprint": True,
            "postPublishFingerprintMustEqualAssessedCandidate": True,
        },
    }
    stats = {
        label: (path.stat().st_size, path.stat().st_mtime_ns)
        for label, path in tracked.items()
    }
    return FrozenInputs(payload=payload, digest=canonical_sha256(payload), tracked=tracked, stats=stats)


def assert_frozen_inputs_unchanged(frozen: FrozenInputs) -> None:
    changed: list[str] = []
    for label, path in frozen.tracked.items():
        try:
            stat = path.stat()
        except OSError:
            changed.append(f"{label} (missing/unreadable)")
            continue
        if (stat.st_size, stat.st_mtime_ns) != frozen.stats[label]:
            changed.append(label)
    if changed:
        sample = ", ".join(changed[:12])
        suffix = f" (+{len(changed) - 12} more)" if len(changed) > 12 else ""
        raise PipelineError(f"frozen release input changed during the run: {sample}{suffix}")


def assert_frozen_hashes_unchanged(frozen: FrozenInputs) -> None:
    """Repeat the expensive SHA pass once at the final publication barrier."""

    expected: dict[str, dict[str, Any]] = {}
    for group in ("sourceFiles", "historyFiles", "evidenceFiles", "codeFiles", "toolFiles"):
        records = frozen.payload.get(group)
        if isinstance(records, dict):
            expected.update(records)
    changed: list[str] = []
    for label, fingerprint in expected.items():
        path = frozen.tracked.get(label)
        if path is None or not path.is_file():
            changed.append(label)
            continue
        if fingerprint_file(path) != fingerprint:
            changed.append(label)
    if changed:
        sample = ", ".join(changed[:12])
        suffix = f" (+{len(changed) - 12} more)" if len(changed) > 12 else ""
        raise PipelineError(f"frozen release input SHA changed during the run: {sample}{suffix}")


def refresh_frozen_file(frozen: FrozenInputs, label: str, path: Path) -> None:
    """Advance one intentionally regenerated code input after SHA validation."""

    if frozen.tracked.get(label) != path.resolve():
        raise PipelineError(f"cannot refresh an untracked frozen input: {label}")
    stat = path.stat()
    frozen.stats[label] = (stat.st_size, stat.st_mtime_ns)
    record = fingerprint_file(path)
    code_files = frozen.payload.get("codeFiles")
    if not isinstance(code_files, dict) or label not in code_files:
        raise PipelineError(f"cannot refresh missing frozen code fingerprint: {label}")
    code_files[label] = record


def maybe_refresh_published_frontend_source(name: str, root: Path, frozen: FrozenInputs) -> None:
    if name != "publish_assessed_dataset":
        return
    path = (root / PATHS["publishedAssessedTrades"]).resolve()
    label = f"code:{PATHS['publishedAssessedTrades']}"
    if label in frozen.tracked:
        refresh_frozen_file(frozen, label, path)


def _sha(frozen: FrozenInputs, key: str) -> str:
    return str(frozen.payload["sourceFiles"][f"source:{key}"]["sha256"])


def _authorized_path(frozen: FrozenInputs, key: str) -> Path:
    authorization = frozen.payload.get("boundPlanAuthorization")
    if not isinstance(authorization, dict):
        raise PipelineError("frozen inputs have no bound-plan authorization")
    field = {
        "bootstrapPlan": "boundPlanPath",
        "bootstrapAuthorization": "authorizationReportPath",
    }.get(key)
    if field is None or not isinstance(authorization.get(field), str):
        raise PipelineError(f"frozen inputs have no authorized path for {key}")
    return Path(str(authorization[field]))


def _dynamic_sha(root: Path, relative: str, placeholder: str) -> str:
    path = root / relative
    return fingerprint_file(path)["sha256"] if path.is_file() else placeholder


def command_for_step(
    name: str,
    *,
    root: Path,
    python_executable: Path,
    pnpm_executable: Path,
    workers: int,
    frozen: FrozenInputs,
    dry_run: bool,
) -> list[str]:
    root = root.resolve()
    python = str(python_executable.resolve())
    script = lambda step: str((root / STEP_SCRIPTS[step]).resolve())
    path = lambda key: str(
        (
            _authorized_path(frozen, key)
            if key in {"bootstrapPlan", "bootstrapAuthorization"}
            else root / PATHS[key]
        ).resolve()
    )
    source_sha = _sha(frozen, "sourceTrades")
    index_sha = _sha(frozen, "historyIndex")
    plan_sha = _sha(frozen, "bootstrapPlan")
    candidate_placeholder = "<sha256:assessment.output>"
    manifest_placeholder = "<sha256:assessment.manifest>"
    candidate_sha = (
        candidate_placeholder
        if dry_run
        else _dynamic_sha(root, PATHS["assessedTrades"], candidate_placeholder)
    )
    manifest_sha = (
        manifest_placeholder
        if dry_run
        else _dynamic_sha(root, PATHS["assessmentManifest"], manifest_placeholder)
    )

    commands: dict[str, list[str]] = {
        "post_publish_canonicalization": [
            python,
            script("post_publish_canonicalization"),
            "--project-root", str(root),
            "--index", path("historyIndex"),
            "--output", path("bootstrapAuthorization"),
            "--check-authorization",
            "--derivation-lineage", path("derivationLineage"),
        ],
        "assessment": [
            python,
            script("assessment"),
            "--trades", path("sourceTrades"),
            "--index", path("historyIndex"),
            "--bootstrap-plan", path("bootstrapPlan"),
            "--bound-authorization", path("bootstrapAuthorization"),
            "--derivation-lineage", path("derivationLineage"),
            "--public-root", str((root / "public").resolve()),
            "--evidence-root", str(root),
            "--output", path("assessedTrades"),
            "--manifest", path("assessmentManifest"),
            "--report", path("assessmentReport"),
            "--expect-source-sha256", source_sha,
            "--expect-index-sha256", index_sha,
            "--expect-plan-sha256", plan_sha,
        ],
        "classification": [
            python,
            script("classification"),
            "--trades", path("assessedTrades"),
            "--index", path("historyIndex"),
            "--plan", path("bootstrapPlan"),
            "--bound-authorization", path("bootstrapAuthorization"),
            "--derivation-lineage", path("derivationLineage"),
            "--public-root", str((root / "public").resolve()),
            "--evidence-root", str(root),
            "--output", path("classification"),
            "--report", path("classificationReport"),
            "--assessment-manifest", path("assessmentManifest"),
            "--expect-trades-sha256", candidate_sha,
            "--expect-index-sha256", index_sha,
            "--expect-plan-sha256", plan_sha,
            "--source-trades-sha256", source_sha,
        ],
        "history_surface": [
            python,
            script("history_surface"),
            "--trades", path("assessedTrades"),
            "--classification", path("classification"),
            "--bootstrap-plan", path("bootstrapPlan"),
            "--index", path("historyIndex"),
            "--public-root", str((root / "public").resolve()),
            "--output", path("surfaceReport"),
        ],
        "full_trade_events": [
            python,
            script("full_trade_events"),
            "--trades", path("assessedTrades"),
            "--classification", path("classification"),
            "--bootstrap-plan", path("bootstrapPlan"),
            "--index", path("historyIndex"),
            "--public-root", str((root / "public").resolve()),
            "--output", path("eventsReport"),
        ],
        "curated_target4": [python, script("curated_target4")],
        "history_v2_build": [
            python,
            script("history_v2_build"),
            "--input-root", str((root / "public" / "data" / "history").resolve()),
            "--output-root", path("historyV2Root"),
            "--workers", str(workers),
            "--resume",
        ],
        "history_v2_validate": [
            python,
            script("history_v2_validate"),
            "--root", path("historyV2Root"),
            "--source-root", str((root / "public" / "data" / "history").resolve()),
        ],
        "history_v2_prune": [
            python,
            script("history_v2_prune"),
            "--root", path("historyV2Root"),
            "--apply",
            "--include-legacy",
        ],
        "publish_assessed_dataset": [
            python,
            script("publish_assessed_dataset"),
            "--project-root", str(root),
            "--source", path("sourceTrades"),
            "--index", path("historyIndex"),
            "--bootstrap-plan", path("bootstrapPlan"),
            "--bound-authorization", path("bootstrapAuthorization"),
            "--derivation-lineage", path("derivationLineage"),
            "--candidate", path("assessedTrades"),
            "--manifest", path("assessmentManifest"),
            "--destination", path("publishedAssessedTrades"),
            "--report", path("publishAssessmentReport"),
            "--expect-source-sha256", source_sha,
            "--expect-index-sha256", index_sha,
            "--expect-plan-sha256", plan_sha,
            "--expect-candidate-sha256", candidate_sha,
            "--expect-manifest-sha256", manifest_sha,
        ],
        "validate_published_assessed_dataset": [
            python,
            script("validate_published_assessed_dataset"),
            "--candidate", path("assessedTrades"),
            "--assessment-manifest", path("assessmentManifest"),
            "--published", path("publishedAssessedTrades"),
            "--output", path("publishedAssessmentReport"),
        ],
        "frontend_test": [str(pnpm_executable.resolve()), "test"],
        "frontend_build": [str(pnpm_executable.resolve()), "build"],
        "dist_history_validate": [python, script("dist_history_validate")],
        # The final website must contain the assessed candidate. Binding this
        # gate to the imported raw bundle would yield a green release whose
        # 4,658 newly assessed trades still render as unavailable.
        "dist_trade_asset_validate": [
            python,
            script("dist_trade_asset_validate"),
            "--source", path("publishedAssessedTrades"),
            "--dist", path("distRoot"),
            "--output", path("distTradeReport"),
        ],
    }
    if name not in commands:
        raise PipelineError(f"unknown pipeline step: {name}")
    command = commands[name]
    joined = " ".join(command).lower()
    forbidden = [token for token in FORBIDDEN_COMMAND_TOKENS if token.lower() in joined]
    if forbidden:
        raise PipelineError(f"pipeline command contains a forbidden snapshot/network action: {forbidden}")
    if not dry_run and any(value in command for value in (candidate_placeholder, manifest_placeholder)):
        raise PipelineError("downstream step cannot start before the assessed output/manifest SHA exists")
    return command


def command_line(command: Sequence[str]) -> str:
    return subprocess.list2cmdline(list(command))


def _report(root: Path, key: str) -> dict[str, Any]:
    value = _read_json(root / PATHS[key], key)
    if not isinstance(value, dict):
        raise PipelineError(f"{key} report root is not an object")
    return value


def _stdout_json(stdout: str, step: str) -> dict[str, Any]:
    try:
        value = json.loads(stdout.strip())
    except json.JSONDecodeError as error:
        raise PipelineError(f"{step} returned exit 0 without one JSON stdout object: {error}") from error
    if not isinstance(value, dict):
        raise PipelineError(f"{step} stdout JSON is not an object")
    return value


def verify_step_postcondition(name: str, root: Path, stdout: str) -> None:
    report: dict[str, Any] | None = None
    expected_status: str | None = None
    report_key: str | None = None
    if name == "post_publish_canonicalization":
        report = _stdout_json(stdout, name)
        receipt = _report(root, "bootstrapAuthorization")
        if (
            report.get("status") != "passed"
            or report.get("authorizationReplayed") is not True
            or receipt.get("status") != "passed"
            or receipt.get("published") is not True
        ):
            raise PipelineError("post-publish canonical authorization was not replayed from a published pass")
        receipt_formal = receipt.get("formalIndex")
        expected_post_publish_counts = {
            "symbolCount": EXPECTED_FULL_SYMBOL_COUNT,
            "frameCount": EXPECTED_POST_PUBLISH_FRAME_COUNT,
            "timeframeCounts": EXPECTED_POST_PUBLISH_TIMEFRAME_COUNTS,
        }
        if (
            not isinstance(receipt_formal, dict)
            or receipt_formal.get("inputCounts") != expected_post_publish_counts
            or receipt_formal.get("outputCounts") != expected_post_publish_counts
        ):
            raise PipelineError(
                "canonical authorization receipt was not published at the 129-symbol/439-frame boundary"
            )
        index = _read_json(root / PATHS["historyIndex"], "history index")
        if not isinstance(index, dict):
            raise PipelineError("history index is not an object after canonical authorization")
        actual_counts = {
            "symbolCount": index.get("symbolCount"),
            "frameCount": index.get("frameCount"),
            "timeframeCounts": index.get("timeframeCounts"),
        }
        expected_counts = {
            "symbolCount": EXPECTED_FULL_SYMBOL_COUNT,
            "frameCount": EXPECTED_FULL_FRAME_COUNT,
            "timeframeCounts": EXPECTED_TIMEFRAME_COUNTS,
        }
        if actual_counts != expected_counts:
            raise PipelineError(
                f"canonical history cardinality mismatch: expected {expected_counts}, got {actual_counts}"
            )
        formal = report.get("formalIndex")
        if not isinstance(formal, dict) or formal.get("outputCounts") != expected_counts:
            raise PipelineError("canonicalizer stdout does not bind the exact 129-symbol/774-frame map")
        if (
            report.get("terminalBaseCount") != receipt.get("terminalBaseCount")
            or report.get("terminalBases") != receipt.get("terminalBases")
        ):
            raise PipelineError("canonicalizer terminal scope differs from its published authorization receipt")
        return
    if name == "assessment":
        report_key, expected_status = "assessmentReport", "passed"
    elif name == "classification":
        report_key, expected_status = "classificationReport", "passed"
    elif name == "history_surface":
        report_key, expected_status = "surfaceReport", "passed"
    elif name == "full_trade_events":
        report_key, expected_status = "eventsReport", "passed"
    elif name == "curated_target4":
        report_key, expected_status = "target4Report", "passed"
    elif name == "publish_assessed_dataset":
        report_key, expected_status = "publishAssessmentReport", "passed"
    elif name == "validate_published_assessed_dataset":
        report_key, expected_status = "publishedAssessmentReport", "passed"
    elif name == "dist_history_validate":
        report_key, expected_status = "distHistoryReport", "ok"
    elif name == "dist_trade_asset_validate":
        report_key, expected_status = "distTradeReport", "passed"
    if report_key is not None:
        report = _report(root, report_key)
        if report.get("status") != expected_status:
            raise PipelineError(
                f"{name} report status is {report.get('status')!r}, expected {expected_status!r}"
            )
        if report.get("errorCount") not in (None, 0):
            raise PipelineError(f"{name} report has non-zero errorCount")
        if name == "assessment" and report.get("published") is not True:
            raise PipelineError("assessment exited 0 without publishing its output/manifest pair")
        if name == "full_trade_events":
            expected_events = EXPECTED_FULL_TRADE_COUNT * len(EXPECTED_TIMEFRAME_COUNTS) * 2
            if (
                report.get("tradeCount") != EXPECTED_FULL_TRADE_COUNT
                or report.get("expectedEventCount") != expected_events
                or report.get("assessedEventCount") != expected_events
                or report.get("acceptedEventCount") != expected_events
                or report.get("rejectedEventCount") != 0
            ):
                raise PipelineError("full-trade event gate did not accept all 4,808 x 6 x 2 events")
        if name == "curated_target4":
            history = report.get("history")
            if (
                report.get("tradeCount") != 150
                or report.get("historySymbolCount") != 62
                or report.get("expandedHistorySymbolCount") != EXPECTED_FULL_SYMBOL_COUNT
                or not isinstance(history, dict)
                or any(
                    not isinstance(history.get(timeframe), dict)
                    or history[timeframe].get("symbolCount") != 62
                    for timeframe in EXPECTED_TIMEFRAME_COUNTS
                )
            ):
                raise PipelineError("curated Target-4 gate no longer isolates its established 62-symbol surface")
        if name == "publish_assessed_dataset" and report.get("published") is not True:
            raise PipelineError("assessed frontend publisher exited 0 without publishing the destination/report pair")
        return
    if name == "history_v2_build":
        report = _stdout_json(stdout, name)
        if (
            report.get("status") != "ok"
            or report.get("partial") is not False
            or report.get("symbols") != EXPECTED_FULL_SYMBOL_COUNT
            or report.get("sourceFrames") != EXPECTED_FULL_FRAME_COUNT
            or report.get("outputFrames") != EXPECTED_FULL_FRAME_COUNT
        ):
            raise PipelineError("history-v2 build did not publish the complete 129 x 6 surface")
    elif name == "history_v2_validate":
        report = _stdout_json(stdout, name)
        if (
            report.get("status") != "ok"
            or report.get("errorCount") not in (None, 0)
            or report.get("expectedSymbols") != EXPECTED_FULL_SYMBOL_COUNT
            or report.get("expectedFrames") != EXPECTED_FULL_FRAME_COUNT
            or report.get("indexedFrames") != EXPECTED_FULL_FRAME_COUNT
        ):
            raise PipelineError("history-v2 validation did not prove the complete 129 x 6 surface")
    elif name == "history_v2_prune":
        report = _stdout_json(stdout, name)
        if report.get("applied") is not True or report.get("includeLegacy") is not True:
            raise PipelineError("history-v2 prune did not run in explicit apply+legacy mode")
        if report.get("deferredNewerThanIndex") not in (None, []):
            raise PipelineError("history-v2 prune deferred generations newer than the index")
        if report.get("deferredLegacyNewerThanIndex") not in (None, []):
            raise PipelineError("history-v2 prune deferred legacy artifacts newer than the index")


def _static_step_outputs(name: str) -> tuple[str, ...]:
    return {
        "post_publish_canonicalization": ("bootstrapAuthorization",),
        "assessment": ("assessedTrades", "assessmentManifest", "assessmentReport"),
        "classification": ("classification", "classificationReport"),
        "history_surface": ("surfaceReport",),
        "full_trade_events": ("eventsReport",),
        "curated_target4": ("target4Report",),
        "history_v2_build": ("historyV2Index", "historyV2BuildReport"),
        "history_v2_validate": ("historyV2ValidationReport",),
        "history_v2_prune": ("historyV2PruneReport",),
        "publish_assessed_dataset": ("publishedAssessedTrades", "publishAssessmentReport"),
        "validate_published_assessed_dataset": ("publishedAssessmentReport",),
        "dist_history_validate": ("distHistoryReport",),
        "dist_trade_asset_validate": ("distTradeReport",),
    }.get(name, ())


def collect_step_outputs(name: str, root: Path) -> dict[str, dict[str, Any]]:
    paths: set[Path] = {root / PATHS[key] for key in _static_step_outputs(name)}
    if name == "frontend_build":
        paths.update({root / PATHS["distIndex"], root / PATHS["distHistoryIndex"]})
        assets = sorted((root / "dist" / "assets").glob("trades-all.assessed-*.json"))
        if len(assets) != 1:
            raise PipelineError(
                f"frontend build must emit exactly one trades-all lazy asset, found {len(assets)}"
            )
        paths.add(assets[0])
        dist = (root / "dist").resolve()
        for candidate in dist.rglob("*"):
            if not candidate.is_file():
                continue
            relative = candidate.resolve().relative_to(dist)
            if relative.parts[:2] == ("data", "history-v2") or candidate == assets[0]:
                continue
            paths.add(candidate)
    outputs: dict[str, dict[str, Any]] = {}
    for path in sorted(paths, key=lambda item: str(item)):
        resolved = _safe_inside(root, path, f"{name} output")
        _required_file(resolved, f"{name} output")
        outputs[_relative(root, resolved)] = fingerprint_file(resolved)
    return outputs


def verify_recorded_outputs(name: str, root: Path, expected: Any) -> None:
    if not isinstance(expected, dict):
        raise PipelineError(f"resume log has no output fingerprints for passed step {name}")
    actual = collect_step_outputs(name, root)
    if actual != expected:
        raise PipelineError(f"passed step output changed after it was journaled: {name}")


def atomic_write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _tail(value: str) -> str:
    return value[-MAX_CAPTURE_CHARS:]


def persist_machine_report(name: str, root: Path, stdout: str, inputs_sha256: str) -> None:
    report_keys = {
        "history_v2_build": "historyV2BuildReport",
        "history_v2_validate": "historyV2ValidationReport",
        "history_v2_prune": "historyV2PruneReport",
    }
    key = report_keys.get(name)
    if key is None:
        return
    report = _stdout_json(stdout, name)
    report["pipelineInputsSha256"] = inputs_sha256
    atomic_write_json(root / PATHS[key], report)


def default_runner(
    command: Sequence[str],
    cwd: Path,
    environment: Mapping[str, str],
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(command),
        cwd=cwd,
        env=dict(environment),
        text=True,
        encoding="utf-8",
        errors="replace",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


def _initial_steps(
    root: Path,
    python_executable: Path,
    pnpm_executable: Path,
    workers: int,
    frozen: FrozenInputs,
) -> list[dict[str, Any]]:
    return [
        {
            "name": name,
            "status": "pending",
            "commandTemplate": command_for_step(
                name,
                root=root,
                python_executable=python_executable,
                pnpm_executable=pnpm_executable,
                workers=workers,
                frozen=frozen,
                dry_run=True,
            ),
            "attempts": [],
            "outputs": {},
        }
        for name in STEP_NAMES
    ]


def dry_run_plan(
    root: Path,
    python_executable: Path,
    pnpm_executable: Path,
    workers: int,
    frozen: FrozenInputs,
) -> dict[str, Any]:
    steps = _initial_steps(root, python_executable, pnpm_executable, workers, frozen)
    for step in steps:
        step["commandLine"] = command_line(step["commandTemplate"])
    unresolved = [
        {
            "step": step,
            "argument": argument,
            "value": value,
            "resolvedAfter": "assessment",
        }
        for step, argument, value in (
            ("classification", "--expect-trades-sha256", "<sha256:assessment.output>"),
            ("publish_assessed_dataset", "--expect-candidate-sha256", "<sha256:assessment.output>"),
            ("publish_assessed_dataset", "--expect-manifest-sha256", "<sha256:assessment.manifest>"),
        )
    ]
    return {
        "schemaVersion": SCHEMA_VERSION,
        "status": "dry-run",
        "dryRun": True,
        "workspaceRoot": str(root.resolve()),
        "snapshotRefreshPolicy": "forbidden",
        "pruneRequiresExplicitApply": True,
        "inputsSha256": frozen.digest,
        "inputs": frozen.payload,
        "unresolvedRuntimeBindings": unresolved,
        "steps": steps,
        "writesPerformed": False,
    }


def _fresh_log(
    root: Path,
    python_executable: Path,
    pnpm_executable: Path,
    workers: int,
    frozen: FrozenInputs,
) -> dict[str, Any]:
    now = utc_now()
    return {
        "schemaVersion": SCHEMA_VERSION,
        "status": "running",
        "runId": str(uuid.uuid4()),
        "createdAt": now,
        "updatedAt": now,
        "workspaceRoot": str(root.resolve()),
        "snapshotRefreshPolicy": "forbidden",
        "inputsSha256": frozen.digest,
        "inputs": frozen.payload,
        "options": {"workers": workers, "applyPrune": True},
        "steps": _initial_steps(root, python_executable, pnpm_executable, workers, frozen),
        "releaseArtifacts": {},
        "failedStep": None,
        "error": None,
    }


def _load_resume_log(path: Path, root: Path, workers: int, frozen: FrozenInputs) -> dict[str, Any]:
    payload = _read_json(path, "pipeline resume log")
    if not isinstance(payload, dict) or payload.get("schemaVersion") != SCHEMA_VERSION:
        raise PipelineError("resume log schemaVersion is missing or unsupported")
    if payload.get("workspaceRoot") != str(root.resolve()):
        raise PipelineError("resume log belongs to a different workspace root")
    if payload.get("inputsSha256") != frozen.digest or payload.get("inputs") != frozen.payload:
        raise PipelineError("resume log immutable input SHA set is stale")
    if payload.get("options") != {"workers": workers, "applyPrune": True}:
        raise PipelineError("resume options differ from the journaled release run")
    steps = payload.get("steps")
    if not isinstance(steps, list) or [item.get("name") for item in steps if isinstance(item, dict)] != list(STEP_NAMES):
        raise PipelineError("resume log step order is missing or has changed")
    return payload


def _release_artifacts(root: Path, inputs_sha256: str) -> dict[str, Any]:
    keys = (
        "bootstrapAuthorization",
        "derivationLineage",
        "assessedTrades",
        "assessmentManifest",
        "classification",
        "surfaceReport",
        "eventsReport",
        "target4Report",
        "historyV2BuildReport",
        "historyV2ValidationReport",
        "historyV2PruneReport",
        "historyV2Index",
        "publishedAssessedTrades",
        "publishAssessmentReport",
        "publishedAssessmentReport",
        "distIndex",
        "distHistoryIndex",
        "distHistoryReport",
        "distTradeReport",
    )
    artifacts = {
        PATHS[key]: fingerprint_file(_required_file(root / PATHS[key], key))
        for key in keys
    }
    lazy_assets = sorted((root / "dist" / "assets").glob("trades-all.assessed-*.json"))
    if len(lazy_assets) != 1:
        raise PipelineError("release artifact set has no unique lazy full-trade asset")
    artifacts[_relative(root, lazy_assets[0])] = fingerprint_file(lazy_assets[0])
    return {
        "inputsSha256": inputs_sha256,
        "files": dict(sorted(artifacts.items())),
        "artifactSetSha256": canonical_sha256(artifacts),
    }


def run_pipeline(
    *,
    root: Path = ROOT,
    log_path: Path = DEFAULT_LOG,
    python_executable: Path | None = None,
    pnpm_executable: Path | None = None,
    node_executable: Path | None = None,
    workers: int = 1,
    dry_run: bool = False,
    resume: bool = False,
    apply_prune: bool = False,
    runner: Runner = default_runner,
) -> tuple[int, dict[str, Any]]:
    root = root.resolve()
    python_executable = (python_executable or Path(sys.executable)).resolve()
    if pnpm_executable is None:
        found = shutil.which("pnpm.cmd") or shutil.which("pnpm")
        if not found:
            raise PipelineError("pnpm executable was not found")
        pnpm_executable = Path(found)
    pnpm_executable = pnpm_executable.resolve()
    if node_executable is None:
        found_node = shutil.which("node.exe") or shutil.which("node")
        node_executable = Path(found_node).resolve() if found_node else None
    if not 1 <= workers <= 32:
        raise PipelineError("--workers must be between 1 and 32")
    log_path = _safe_inside(root, log_path, "pipeline log")
    reports_root = (root / "validation" / "reports").resolve()
    try:
        log_path.relative_to(reports_root)
    except ValueError as error:
        raise PipelineError("pipeline log must stay under validation/reports") from error
    if not dry_run and not apply_prune:
        raise PipelineError("a real release run requires explicit --apply-prune")
    if dry_run and resume:
        raise PipelineError("--dry-run and --resume are mutually exclusive")

    frozen = freeze_release_inputs(
        root,
        python_executable=python_executable,
        pnpm_executable=pnpm_executable,
        node_executable=node_executable,
    )
    if dry_run:
        return 0, dry_run_plan(root, python_executable, pnpm_executable, workers, frozen)

    if resume:
        _required_file(log_path, "pipeline resume log")
        journal = _load_resume_log(log_path, root, workers, frozen)
    else:
        if log_path.exists():
            raise PipelineError(
                f"pipeline log already exists; use --resume or choose a new --log: {log_path}"
            )
        journal = _fresh_log(root, python_executable, pnpm_executable, workers, frozen)
        atomic_write_json(log_path, journal)

    environment = os.environ.copy()
    environment.update({
        "PYTHONIOENCODING": "utf-8",
        "PYTHONUTF8": "1",
        "NO_COLOR": "1",
        "FORCE_COLOR": "0",
    })
    for position, name in enumerate(STEP_NAMES):
        step = journal["steps"][position]
        command = command_for_step(
            name,
            root=root,
            python_executable=python_executable,
            pnpm_executable=pnpm_executable,
            workers=workers,
            frozen=frozen,
            dry_run=False,
        )
        if step.get("status") == "passed":
            if step.get("command") != command:
                raise PipelineError(f"passed step command changed since it was journaled: {name}")
            verify_recorded_outputs(name, root, step.get("outputs"))
            # Re-enter the v2 builder with its own --resume checkpoints, then
            # re-run every downstream byte-level gate.  An index fingerprint
            # alone is not proof that an already-built chunk tree is intact.
            rerun_from = STEP_NAMES.index("history_v2_build")
            if position < rerun_from:
                continue
        assert_frozen_inputs_unchanged(frozen)
        step["status"] = "running"
        step["command"] = command
        step["commandLine"] = command_line(command)
        started = utc_now()
        attempt: dict[str, Any] = {"startedAt": started, "command": command}
        step.setdefault("attempts", []).append(attempt)
        journal.update(status="running", updatedAt=started, failedStep=None, error=None)
        atomic_write_json(log_path, journal)
        monotonic_start = time.monotonic()
        try:
            completed = runner(command, root, environment)
            stdout = completed.stdout or ""
            stderr = completed.stderr or ""
            attempt.update(
                completedAt=utc_now(),
                durationSeconds=round(time.monotonic() - monotonic_start, 3),
                exitCode=int(completed.returncode),
                stdoutTail=_tail(stdout),
                stderrTail=_tail(stderr),
            )
            if name != "publish_assessed_dataset":
                assert_frozen_inputs_unchanged(frozen)
            if completed.returncode != 0:
                raise PipelineError(f"{name} exited with code {completed.returncode}")
            verify_step_postcondition(name, root, stdout)
            persist_machine_report(name, root, stdout, frozen.digest)
            outputs = collect_step_outputs(name, root)
            maybe_refresh_published_frontend_source(name, root, frozen)
        except (OSError, PipelineError) as error:
            attempt.setdefault("completedAt", utc_now())
            attempt.setdefault("durationSeconds", round(time.monotonic() - monotonic_start, 3))
            attempt["gateError"] = str(error)
            step["status"] = "failed"
            journal.update(
                status="failed",
                updatedAt=utc_now(),
                failedStep=name,
                error=str(error),
            )
            atomic_write_json(log_path, journal)
            return 1, journal
        step["status"] = "passed"
        step["outputs"] = outputs
        step["completedAt"] = attempt["completedAt"]
        journal["updatedAt"] = utc_now()
        atomic_write_json(log_path, journal)

    assert_frozen_inputs_unchanged(frozen)
    assert_frozen_hashes_unchanged(frozen)
    journal["releaseArtifacts"] = _release_artifacts(root, frozen.digest)
    journal.update(
        status="passed",
        completedAt=utc_now(),
        updatedAt=utc_now(),
        failedStep=None,
        error=None,
    )
    atomic_write_json(log_path, journal)
    return 0, journal


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="hash inputs and print commands; write nothing")
    parser.add_argument("--resume", action="store_true", help="resume only from the exact SHA-bound journal")
    parser.add_argument(
        "--apply-prune",
        action="store_true",
        help="required acknowledgement for a real run's stale-generation deletion step",
    )
    parser.add_argument("--workers", type=int, default=1, help="history-v2 conversion workers (1..32)")
    parser.add_argument("--log", type=Path, default=DEFAULT_LOG)
    parser.add_argument("--pnpm", type=Path, help="exact pnpm/pnpm.cmd executable")
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        code, result = run_pipeline(
            log_path=args.log,
            pnpm_executable=args.pnpm,
            workers=args.workers,
            dry_run=args.dry_run,
            resume=args.resume,
            apply_prune=args.apply_prune,
        )
    except (OSError, PipelineError, json.JSONDecodeError) as error:
        print(json.dumps({
            "schemaVersion": SCHEMA_VERSION,
            "status": "failed-closed",
            "errorType": type(error).__name__,
            "error": str(error),
        }, ensure_ascii=False), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
