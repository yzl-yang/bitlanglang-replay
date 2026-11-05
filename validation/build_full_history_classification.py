"""Build the SHA-bound full-history classification, or emit no artifact.

This is deliberately downstream of the fail-closed trade assessor, not a
discovery shortcut. It consumes the assessed staging candidate, the *final*
v1 history index and the exact bootstrap plan used to publish new 1m frames;
the candidate separately binds its immutable imported source SHA. A drawable
symbol is emitted only after all six indexed files pass the deep surface gate.
An unresolved bootstrap action may be emitted as unavailable only when its
official HTTPS response cache can be replayed and re-hashed locally.
"""

from __future__ import annotations

import argparse
import copy
import json
import math
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import asset_identity  # noqa: E402
import formal_bound_plan  # noqa: E402
import full_history_contract as contract  # noqa: E402
import validate_history_surface as surface_validator  # noqa: E402


DEFAULT_TRADES = ROOT / "validation" / "staging" / "trades-all.assessed.json"
DEFAULT_ASSESSMENT_MANIFEST = ROOT / "validation" / "staging" / "trades-all.assessed.manifest.json"
DEFAULT_INDEX = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_OUTPUT = ROOT / "validation" / "reports" / "full_history_classification.json"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "full_history_classification_build.json"
DEFAULT_BOUND_AUTHORIZATION = formal_bound_plan.authorization_report_path(ROOT)
DEFAULT_DERIVATION_LINEAGE = formal_bound_plan.derivation_lineage_path(ROOT)
BUILD_REPORT_VERSION = "full-history-classification-build-v1"
BASE_UNAVAILABLE_REASONS = frozenset({
    "market_unavailable",
    "no_market_on_supported_sources",
    "no_replayable_market_history",
    "unsupported_market_identity",
})


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _error(errors: list[str], message: str) -> None:
    if message not in errors:
        errors.append(message)


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(payload, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _valid_sha(value: Any) -> bool:
    return isinstance(value, str) and contract.SHA256.fullmatch(value) is not None


def _iter_raw_cache_records(value: Any, inherited_source: str = "") -> Iterator[tuple[str, str, dict[str, Any]]]:
    """Yield canonical URL/raw-cache pairs without trusting free-form evidence."""

    if isinstance(value, list):
        for item in value:
            yield from _iter_raw_cache_records(item, inherited_source)
        return
    if not isinstance(value, dict):
        return
    source = str(value.get("source") or inherited_source or "bootstrap-probe")
    canonical_url = value.get("canonicalUrl")
    nested_raw = value.get("rawCacheEvidence")
    if isinstance(canonical_url, str) and isinstance(nested_raw, dict):
        yield canonical_url, source, nested_raw
    if (
        isinstance(canonical_url, str)
        and isinstance(value.get("cacheKey"), str)
        and isinstance(value.get("cachePath"), str)
        and isinstance(value.get("rawSha256"), str)
    ):
        yield canonical_url, source, value
    for key, item in value.items():
        if key != "rawCacheEvidence":
            yield from _iter_raw_cache_records(item, source)


def unavailable_evidence_from_action(
    action: dict[str, Any],
    evidence_root: Path,
) -> list[dict[str, Any]]:
    reason_code = str(action.get("blockedReason") or "bootstrap_action_unresolved")
    # Retrieval debt is not market unavailability.  In particular, pagination,
    # staging, rate-limit and validation failures must keep the whole build
    # failed until fixed; an otherwise valid market probe cannot waive them.
    if reason_code not in BASE_UNAVAILABLE_REASONS:
        return []
    reason = f"full-history bootstrap unresolved: {reason_code}"
    records: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    candidates: list[Any] = []
    if "unavailableEvidence" in action:
        candidates.append(action.get("unavailableEvidence"))
    candidates.append(action.get("candidateEvidence"))
    for value in candidates:
        for canonical_url, source, raw in _iter_raw_cache_records(value):
            fingerprint = (canonical_url, str(raw.get("rawSha256") or ""))
            if fingerprint in seen:
                continue
            seen.add(fingerprint)
            records.append(
                {
                    "reason": reason,
                    "source": source,
                    "canonicalUrl": canonical_url,
                    "rawCacheEvidence": copy.deepcopy(raw),
                }
            )
            if len(records) >= 8:
                break
        if len(records) >= 8:
            break
    return records if contract.explicit_evidence(records, evidence_root) else []


def _frame_contract_errors(
    base: str,
    timeframe: str,
    frame: Any,
    public_root: Path,
) -> list[str]:
    errors: list[str] = []
    label = f"{base}/{timeframe}"
    if not isinstance(frame, dict):
        return [f"{label}: frame is missing"]
    if not contract.valid_history_file_url(base, timeframe, frame.get("file")):
        errors.append(f"{label}: frame file is not canonical")
    count = frame.get("count")
    if not isinstance(count, int) or isinstance(count, bool) or count <= 0:
        errors.append(f"{label}: frame count is not a positive integer")
    path = contract.resolve_public_file(public_root, frame.get("file"))
    if path is None or not path.is_file():
        errors.append(f"{label}: history file is missing or unsafe")
    for field in ("start", "end", "requestedStart", "requestedEnd"):
        if surface_validator.candle_validator.parse_iso_seconds(frame.get(field)) is None:
            errors.append(f"{label}: {field} is missing or invalid")
    if surface_validator.candle_validator._prepared_segment_intervals(frame.get("sourceSegments")) is None:
        errors.append(f"{label}: sourceSegments are missing or malformed")
    expected_factor = asset_identity.candidate_price_factor(base, frame.get("marketSymbol"))
    try:
        actual_factor = float(frame.get("priceFactor"))
    except (TypeError, ValueError, OverflowError):
        actual_factor = -1
    if expected_factor is None or not math.isclose(actual_factor, expected_factor, rel_tol=0, abs_tol=1e-12):
        errors.append(f"{label}: marketSymbol/priceFactor violates asset identity")
    return errors


def _ready_action_errors(
    action: dict[str, Any],
    one_minute: dict[str, Any],
    plan_sha256: str,
    public_root: Path,
) -> list[str]:
    base = str(action.get("baseSymbol") or "")
    errors: list[str] = []
    template = action.get("frameTemplate")
    if not isinstance(template, dict):
        return [f"{base}: ready bootstrap action has no frameTemplate"]
    for field in ("file", "requestedStart", "requestedEnd", "sourceSegments"):
        if one_minute.get(field) != template.get(field):
            errors.append(f"{base}: final 1m {field} differs from the bootstrap plan")
    apply_record = one_minute.get("bootstrapApply")
    if not isinstance(apply_record, dict) or apply_record.get("planSha256") != plan_sha256:
        errors.append(f"{base}: final 1m frame is not bound to the current bootstrap plan SHA-256")
    staged_sha = action.get("stagedHistorySha256")
    if not _valid_sha(staged_sha):
        errors.append(f"{base}: ready bootstrap action has no stagedHistorySha256")
    elif not isinstance(apply_record, dict) or apply_record.get("stagedHistorySha256") != staged_sha:
        errors.append(f"{base}: final 1m frame is not bound to the staged history SHA-256")
    path = contract.resolve_public_file(public_root, one_minute.get("file"))
    if path is None or not path.is_file():
        errors.append(f"{base}: final 1m history file is missing")
    elif _valid_sha(staged_sha):
        if contract.sha256_file(path) != staged_sha:
            errors.append(f"{base}: final 1m bytes differ from stagedHistorySha256")
        if not isinstance(apply_record, dict) or apply_record.get("stagedHistoryByteLength") != path.stat().st_size:
            errors.append(f"{base}: final 1m byte length differs from bootstrapApply")
    return errors


def build_classification(
    *,
    trades_payload: Any,
    index_payload: Any,
    plan_payload: Any,
    trades_sha256: str,
    index_sha256: str,
    plan_sha256: str,
    public_root: Path,
    evidence_root: Path,
    expected_trade_count: int = contract.EXPECTED_FULL_TRADE_COUNT,
    expected_trades_sha256: str | None = None,
    expected_index_sha256: str | None = None,
    expected_plan_sha256: str | None = None,
    source_trades_sha256: str | None = None,
    assessment_manifest: Any = None,
    assessment_manifest_sha256: str | None = None,
    assessed_trade_byte_length: int | None = None,
) -> dict[str, Any]:
    """Return a classification artifact only when the full gate passes."""

    errors = contract.validate_trade_bundle(trades_payload, expected_trade_count)
    actual_hashes = {
        "trades": trades_sha256,
        "index": index_sha256,
        "plan": plan_sha256,
    }
    for label, digest in actual_hashes.items():
        if not _valid_sha(digest):
            _error(errors, f"{label} SHA-256 is missing or invalid")
    for label, expected, actual in (
        ("trades", expected_trades_sha256, trades_sha256),
        ("index", expected_index_sha256, index_sha256),
        ("plan", expected_plan_sha256, plan_sha256),
    ):
        if expected is not None and expected != actual:
            _error(errors, f"stale {label} SHA-256: expected {expected}, got {actual}")

    assessment = (
        trades_payload.get("datasetManifest", {}).get("assessment")
        if isinstance(trades_payload, dict)
        and isinstance(trades_payload.get("datasetManifest"), dict)
        else None
    )
    embedded_source_sha = assessment.get("sourceTradesSha256") if isinstance(assessment, dict) else None
    if source_trades_sha256 is None:
        source_trades_sha256 = embedded_source_sha or trades_sha256
    if not _valid_sha(source_trades_sha256):
        _error(errors, "source trades SHA-256 is missing or invalid")
    if embedded_source_sha is not None and embedded_source_sha != source_trades_sha256:
        _error(errors, "assessed trade bundle source SHA-256 binding is stale")
    if isinstance(assessment, dict):
        if assessment.get("indexSha256") != index_sha256:
            _error(errors, "assessed trade bundle index SHA-256 binding is stale")
        if assessment.get("bootstrapPlanSha256") != plan_sha256:
            _error(errors, "assessed trade bundle bootstrap plan SHA-256 binding is stale")
        if not isinstance(assessment_manifest, dict):
            _error(errors, "assessed trade bundle manifest is missing")
        else:
            manifest_inputs = assessment_manifest.get("inputs")
            if assessment_manifest.get("schemaVersion") != contract.ASSESSMENT_VERSION:
                _error(errors, "assessment manifest schemaVersion is invalid")
            if assessment_manifest.get("status") != "complete":
                _error(errors, "assessment manifest is not complete")
            if not isinstance(manifest_inputs, dict):
                _error(errors, "assessment manifest inputs are missing")
            else:
                expected_manifest_inputs = {
                    "sourceTradesSha256": source_trades_sha256,
                    "indexSha256": index_sha256,
                    "bootstrapPlanSha256": plan_sha256,
                }
                for key, digest in expected_manifest_inputs.items():
                    if manifest_inputs.get(key) != digest:
                        _error(errors, f"assessment manifest {key} binding is stale")
            if assessment_manifest.get("outputSha256") != trades_sha256:
                _error(errors, "assessment manifest does not bind the exact assessed trade bytes")
            if assessment_manifest.get("outputJsonSha256") != contract.json_sha256(trades_payload):
                _error(errors, "assessment manifest does not bind the assessed trade JSON value")
            if assessment_manifest.get("outputByteLength") != assessed_trade_byte_length:
                _error(errors, "assessment manifest assessed trade byte length is stale")
            if assessment_manifest.get("tradeCount") != expected_trade_count:
                _error(errors, "assessment manifest trade count is stale")
        if not _valid_sha(assessment_manifest_sha256):
            _error(errors, "assessment manifest SHA-256 is missing or invalid")

    inputs = {
        "tradesSha256": trades_sha256,
        "indexSha256": index_sha256,
        "bootstrapPlanSha256": plan_sha256,
        "sourceTradesSha256": source_trades_sha256,
        **(
            {"assessmentManifestSha256": assessment_manifest_sha256}
            if isinstance(assessment, dict)
            else {}
        ),
    }
    prospective = {"version": contract.CLASSIFICATION_VERSION, "inputs": inputs, "symbols": {}}
    errors.extend(
        contract.validate_input_bindings(
            prospective,
            plan_payload,
            trades_sha256=trades_sha256,
            index_sha256=index_sha256,
            bootstrap_plan_sha256=plan_sha256,
            classification_sha256="0" * 64,
        )
    )

    trades = trades_payload.get("trades") if isinstance(trades_payload, dict) else []
    dataset_bases = {
        str(trade.get("baseSymbol") or "").upper()
        for trade in trades
        if isinstance(trade, dict) and str(trade.get("baseSymbol") or "").strip()
    }
    scope = plan_payload.get("scope") if isinstance(plan_payload, dict) else None
    if not isinstance(scope, dict) or scope.get("allWorkbookBases") != len(dataset_bases):
        _error(errors, "bootstrap plan allWorkbookBases does not match the trade dataset")
    actions_raw = plan_payload.get("actions") if isinstance(plan_payload, dict) else None
    actions = {
        str(action.get("baseSymbol")): action
        for action in actions_raw
        if isinstance(action, dict) and isinstance(action.get("baseSymbol"), str)
    } if isinstance(actions_raw, list) else {}
    target_bases = scope.get("targetBases") if isinstance(scope, dict) else None
    if isinstance(target_bases, list) and scope.get("targetBaseCount") != len(target_bases):
        _error(errors, "bootstrap plan targetBaseCount does not match targetBases")
    action_extras = sorted(set(actions).difference(dataset_bases))
    if action_extras:
        _error(errors, "bootstrap plan actions contain bases absent from the trade dataset: " + ", ".join(action_extras))

    index_symbols = index_payload.get("symbols") if isinstance(index_payload, dict) else None
    if not isinstance(index_payload, dict) or index_payload.get("version") != "history-v1":
        _error(errors, "final history index version must be history-v1")
    if not isinstance(index_symbols, dict):
        _error(errors, "final history index symbols is not an object")
        index_symbols = {}
    if tuple(index_payload.get("timeframes") or ()) != contract.TIMEFRAMES:
        _error(errors, "final history index does not declare the required six timeframes")

    symbol_records: dict[str, dict[str, Any]] = {}
    unavailable_bases: set[str] = set()
    drawable_bases: set[str] = set()
    for base in sorted(dataset_bases):
        action = actions.get(base)
        if isinstance(action, dict) and action.get("status") == "unresolved":
            evidence = unavailable_evidence_from_action(action, evidence_root)
            if not evidence:
                _error(
                    errors,
                    f"{base}: unresolved bootstrap action has no permitted terminal-unavailability reason with strict replayable evidence",
                )
                continue
            unavailable_bases.add(base)
            symbol_records[base] = {"status": "unavailable", "evidence": evidence}
            continue

        symbol_record = index_symbols.get(base)
        if not isinstance(symbol_record, dict):
            _error(errors, f"{base}: drawable base is missing from the final history index")
            continue
        frames = symbol_record.get("timeframes")
        if not isinstance(frames, dict) or set(frames) != set(contract.TIMEFRAMES):
            _error(errors, f"{base}: drawable base does not have the exact six-period frame set")
            continue
        base_errors: list[str] = []
        for timeframe in contract.TIMEFRAMES:
            base_errors.extend(_frame_contract_errors(base, timeframe, frames.get(timeframe), public_root))
        if isinstance(action, dict):
            if action.get("status") != "ready":
                base_errors.append(f"{base}: bootstrap action is neither ready nor unresolved")
            elif isinstance(frames.get("1m"), dict):
                base_errors.extend(_ready_action_errors(action, frames["1m"], plan_sha256, public_root))
        if base_errors:
            errors.extend(base_errors)
            continue
        history_sha = contract.history_contract_sha256(symbol_record)
        if history_sha is None:
            _error(errors, f"{base}: history frame contract cannot be hashed")
            continue
        drawable_bases.add(base)
        symbol_records[base] = {
            "status": "drawable",
            "evidence": [],
            "historyContractSha256": history_sha,
        }

    expected_index_bases = dataset_bases.difference(unavailable_bases)
    if set(index_symbols) != expected_index_bases:
        missing = sorted(expected_index_bases.difference(index_symbols))
        extra = sorted(set(index_symbols).difference(expected_index_bases))
        if missing:
            _error(errors, "final history index is missing drawable bases: " + ", ".join(missing))
        if extra:
            _error(errors, "final history index contains unavailable or out-of-dataset bases: " + ", ".join(extra))
    if len(symbol_records) != len(dataset_bases):
        _error(errors, "classification does not cover every full-dataset base")

    artifact: dict[str, Any] | None = None
    surface_summary: dict[str, Any] | None = None
    if not errors:
        artifact = {
            "version": contract.CLASSIFICATION_VERSION,
            "status": "complete",
            "generatedAt": datetime.now(timezone.utc).isoformat(),
            "inputs": inputs,
            "symbols": symbol_records,
            "unavailableEvents": {},
            "summary": {
                "datasetBaseCount": len(dataset_bases),
                "drawableBaseCount": len(drawable_bases),
                "unavailableBaseCount": len(unavailable_bases),
            },
        }
        surface = surface_validator.validate_history_surface(
            artifact,
            index_payload,
            public_root,
            trades_payload,
            bootstrap_plan=plan_payload,
            trades_sha256=trades_sha256,
            index_sha256=index_sha256,
            bootstrap_plan_sha256=plan_sha256,
            classification_sha256=contract.json_sha256(artifact),
            expected_trade_count=expected_trade_count,
            evidence_root=evidence_root,
        )
        surface_summary = {key: value for key, value in surface.items() if key != "frames"}
        if surface.get("status") != "passed":
            errors.extend(str(value) for value in surface.get("errors", []))
            artifact = None

    return {
        "schemaVersion": BUILD_REPORT_VERSION,
        "status": "passed" if artifact is not None and not errors else "failed",
        "inputs": inputs,
        "errorCount": len(errors),
        "errors": errors,
        "surfaceValidation": surface_summary,
        "artifact": artifact,
    }


def build_from_paths(
    *,
    trades_path: Path,
    index_path: Path,
    plan_path: Path,
    public_root: Path,
    evidence_root: Path,
    expected_trade_count: int = contract.EXPECTED_FULL_TRADE_COUNT,
    expected_trades_sha256: str | None = None,
    expected_index_sha256: str | None = None,
    expected_plan_sha256: str | None = None,
    source_trades_sha256: str | None = None,
    assessment_manifest_path: Path | None = None,
) -> dict[str, Any]:
    required = (trades_path, index_path, plan_path)
    missing = [path for path in required if not path.is_file()]
    if missing:
        return {
            "schemaVersion": BUILD_REPORT_VERSION,
            "status": "failed",
            "inputs": {},
            "errorCount": len(missing),
            "errors": [f"required input is missing: {path}" for path in missing],
            "surfaceValidation": None,
            "artifact": None,
        }
    try:
        trades_payload = read_json(trades_path)
        embedded_assessment = (
            trades_payload.get("datasetManifest", {}).get("assessment")
            if isinstance(trades_payload, dict)
            and isinstance(trades_payload.get("datasetManifest"), dict)
            else None
        )
        if assessment_manifest_path is None:
            assessment_manifest_path = trades_path.with_suffix(".manifest.json")
        assessment_manifest = None
        assessment_manifest_sha256 = None
        if isinstance(embedded_assessment, dict):
            if not assessment_manifest_path.is_file():
                return {
                    "schemaVersion": BUILD_REPORT_VERSION,
                    "status": "failed",
                    "inputs": {},
                    "errorCount": 1,
                    "errors": [f"required assessment manifest is missing: {assessment_manifest_path}"],
                    "surfaceValidation": None,
                    "artifact": None,
                }
            assessment_manifest = read_json(assessment_manifest_path)
            assessment_manifest_sha256 = contract.sha256_file(assessment_manifest_path)
        return build_classification(
            trades_payload=trades_payload,
            index_payload=read_json(index_path),
            plan_payload=read_json(plan_path),
            trades_sha256=contract.sha256_file(trades_path),
            index_sha256=contract.sha256_file(index_path),
            plan_sha256=contract.sha256_file(plan_path),
            public_root=public_root,
            evidence_root=evidence_root,
            expected_trade_count=expected_trade_count,
            expected_trades_sha256=expected_trades_sha256,
            expected_index_sha256=expected_index_sha256,
            expected_plan_sha256=expected_plan_sha256,
            source_trades_sha256=source_trades_sha256,
            assessment_manifest=assessment_manifest,
            assessment_manifest_sha256=assessment_manifest_sha256,
            assessed_trade_byte_length=trades_path.stat().st_size,
        )
    except (OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError) as error:
        return {
            "schemaVersion": BUILD_REPORT_VERSION,
            "status": "failed",
            "inputs": {},
            "errorCount": 1,
            "errors": [f"classification build input/validation error: {error}"],
            "surfaceValidation": None,
            "artifact": None,
        }


def write_artifact_if_complete(result: dict[str, Any], output: Path) -> bool:
    """Publish only a passed artifact; failed builds never touch the target."""

    artifact = result.get("artifact")
    if result.get("status") != "passed" or not isinstance(artifact, dict):
        return False
    _atomic_write_json(output, artifact)
    return True


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", type=Path, default=DEFAULT_TRADES)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--plan", type=Path)
    parser.add_argument(
        "--bound-authorization",
        type=Path,
        default=DEFAULT_BOUND_AUTHORIZATION,
        help="fixed post-publish receipt that authorizes the exact bound plan",
    )
    parser.add_argument(
        "--derivation-lineage",
        type=Path,
        default=DEFAULT_DERIVATION_LINEAGE,
        help="fixed canonical-output to 129/774 derivation receipt",
    )
    parser.add_argument("--public-root", type=Path, default=ROOT / "public")
    parser.add_argument("--evidence-root", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--expect-trades-sha256")
    parser.add_argument("--expect-index-sha256")
    parser.add_argument("--expect-plan-sha256")
    parser.add_argument("--source-trades-sha256")
    parser.add_argument("--assessment-manifest", type=Path, default=DEFAULT_ASSESSMENT_MANIFEST)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        authorized = formal_bound_plan.authorize_from_report(
            args.bound_authorization,
            root=ROOT,
            index_path=args.index,
            verify_staged_files=False,
            derivation_report_path=args.derivation_lineage,
            verify_derivation_files=True,
        )
        if args.plan is not None and args.plan.resolve(strict=True) != authorized.bound_plan_path:
            raise formal_bound_plan.BoundPlanAuthorizationError(
                "--plan is not the plan authorized by the formal apply receipt"
            )
        if args.expect_plan_sha256 is not None and args.expect_plan_sha256.lower() != authorized.bound_plan_sha256:
            raise formal_bound_plan.BoundPlanAuthorizationError(
                "--expect-plan-sha256 does not match the authorized bound plan"
            )
    except (OSError, ValueError, formal_bound_plan.BoundPlanAuthorizationError) as error:
        report = {
            "schemaVersion": BUILD_REPORT_VERSION,
            "status": "failed",
            "published": False,
            "errorCount": 1,
            "errors": [f"bound-plan authorization failed: {error}"],
        }
        _atomic_write_json(args.report, report)
        print(json.dumps(report, ensure_ascii=False))
        return 1
    result = build_from_paths(
        trades_path=args.trades,
        index_path=args.index,
        plan_path=authorized.bound_plan_path,
        public_root=args.public_root,
        evidence_root=args.evidence_root,
        expected_trades_sha256=args.expect_trades_sha256,
        expected_index_sha256=args.expect_index_sha256,
        expected_plan_sha256=authorized.bound_plan_sha256,
        source_trades_sha256=args.source_trades_sha256,
        assessment_manifest_path=args.assessment_manifest,
    )
    report = {key: value for key, value in result.items() if key != "artifact"}
    if write_artifact_if_complete(result, args.output):
        report["output"] = str(args.output.resolve())
        report["outputSha256"] = contract.sha256_file(args.output)
    _atomic_write_json(args.report, report)
    print(json.dumps(report, ensure_ascii=False))
    return 0 if result.get("status") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
