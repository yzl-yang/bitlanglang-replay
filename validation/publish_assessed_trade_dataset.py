"""Publish the SHA-pinned assessed trade candidate for the frontend.

This is deliberately a separate, fail-closed boundary after
``assess_full_trade_dataset.py``.  The immutable workbook import stays at
``src/data/trades-all.json``; only the assessor's byte-identical candidate may
become ``src/data/trades-all.assessed.json``.  All five input files are pinned
by caller-supplied SHA-256 values and are re-hashed immediately before the
recoverable output/report transaction.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import full_history_contract as contract  # noqa: E402
import formal_bound_plan  # noqa: E402
import recoverable_pair_transaction as pair_transaction  # noqa: E402
import assessment_quality_exceptions as quality_exception_contract  # noqa: E402


REPORT_VERSION = "assessed-trade-frontend-publish-v1"
EXPECTED_CURATED_COUNT = 150
ALLOWED_CHANGED_TRADE_PATHS = (
    "curatedRelationship.candle_relationship",
    "curatedRelationship.market_status",
    "dataScopeStatus",
    "marketSource",
    "marketStatus",
    "marketStatusReason",
    "marketSymbol",
    "relationship.candle_relationship",
    "relationship.market_status",
)
DIRECT_ASSESSMENT_FIELDS = frozenset({
    "marketStatus",
    "marketSource",
    "marketSymbol",
    "dataScopeStatus",
    "marketStatusReason",
})
ALLOWED_MANIFEST_CHANGES = frozenset({
    "marketDataScope",
    "dataScopeCounts",
    "marketStatusCounts",
    "assessment",
})
ACCEPTED_EVENT_STATUSES = frozenset({
    "exact",
    "base_unavailable",
    "invalid_time_preserved",
    "reviewed_price_unit_error",
    "reviewed_gap",
})
PRESERVED_INVALID_EVENT = {
    "canonicalKey": "full:3513",
    "side": "exit",
    "rawTime": "2023-10-00 27:00",
}


@dataclass(frozen=True)
class PublishPaths:
    root: Path
    source: Path
    index: Path
    plan: Path
    candidate: Path
    manifest: Path
    destination: Path
    report: Path


@dataclass(frozen=True)
class ExpectedHashes:
    source: str
    index: str
    plan: str
    candidate: str
    manifest: str


def default_paths(root: Path = ROOT) -> PublishPaths:
    return PublishPaths(
        root=root,
        source=root / "src" / "data" / "trades-all.json",
        index=root / "public" / "data" / "history" / "index.json",
        plan=root / "validation" / "reports" / "full_history_bootstrap_plan.json",
        candidate=root / "validation" / "staging" / "trades-all.assessed.json",
        manifest=root / "validation" / "staging" / "trades-all.assessed.manifest.json",
        destination=root / "src" / "data" / "trades-all.assessed.json",
        report=root / "validation" / "reports" / "assessed_trade_frontend_publish.json",
    )


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _normalise_expected_sha(label: str, value: str) -> str:
    normalised = value.lower()
    if contract.SHA256.fullmatch(normalised) is None:
        raise ValueError(f"expected {label} SHA-256 must be exactly 64 hexadecimal characters")
    return normalised


def normalise_expected_hashes(expected: ExpectedHashes) -> ExpectedHashes:
    return ExpectedHashes(**{
        field: _normalise_expected_sha(field, getattr(expected, field))
        for field in ExpectedHashes.__dataclass_fields__
    })


def _path_errors(paths: PublishPaths) -> list[str]:
    """Reject traversal, alternate targets, and symlink redirection."""

    errors: list[str] = []
    try:
        root = paths.root.resolve(strict=True)
    except OSError as error:
        return [f"project root is unavailable: {error}"]
    roles = (
        ("source", paths.source, root / "src" / "data", "trades-all.json", True),
        ("index", paths.index, root / "public" / "data" / "history", "index.json", True),
        ("candidate", paths.candidate, root / "validation" / "staging", "trades-all.assessed.json", True),
        ("manifest", paths.manifest, root / "validation" / "staging", "trades-all.assessed.manifest.json", True),
        ("destination", paths.destination, root / "src" / "data", "trades-all.assessed.json", False),
        ("report", paths.report, root / "validation" / "reports", "assessed_trade_frontend_publish.json", False),
    )
    for label, path, expected_parent, expected_name, must_exist in roles:
        if path.name != expected_name:
            errors.append(f"{label} path must end in {expected_name}")
            continue
        try:
            parent = path.parent.resolve(strict=True)
            allowed_parent = expected_parent.resolve(strict=True)
        except OSError as error:
            errors.append(f"{label} parent is unavailable: {error}")
            continue
        try:
            allowed_parent.relative_to(root)
        except ValueError:
            errors.append(f"{label} fixed project directory resolves outside the project root")
        if parent != allowed_parent:
            errors.append(f"{label} path escapes its fixed project directory")
        if path.is_symlink():
            errors.append(f"{label} path must not be a symlink")
        if must_exist and not path.is_file():
            errors.append(f"required {label} file is missing: {path}")
        if not must_exist and path.exists() and not path.is_file():
            errors.append(f"{label} target exists but is not a regular file")
    if paths.destination == paths.source:
        errors.append("destination must be independent from the immutable raw source")
    # The plan is deliberately not accepted by filename alone.  Its exact
    # staging path is authorized through formal_bound_plan below.
    try:
        plan = paths.plan.resolve(strict=True)
        staging = (root / "validation" / "staging").resolve(strict=True)
        plan.relative_to(staging)
        if paths.plan.is_symlink() or not plan.is_file() or plan.name != "bound-bootstrap-plan.json":
            errors.append("plan is not a regular canonical bound-bootstrap-plan.json")
    except (OSError, ValueError):
        errors.append("plan is missing or escapes validation/staging")
    return errors


def _read_json_bytes(label: str, path: Path, errors: list[str]) -> tuple[bytes, Any]:
    try:
        payload = path.read_bytes()
    except OSError as error:
        errors.append(f"cannot read {label}: {error}")
        return b"", None
    try:
        return payload, json.loads(payload.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as error:
        errors.append(f"{label} is not valid UTF-8 JSON: {error}")
        return payload, None


def _projection_without_assessment_fields(trade: dict[str, Any]) -> dict[str, Any]:
    projection = {
        key: copy.deepcopy(value)
        for key, value in trade.items()
        if key not in DIRECT_ASSESSMENT_FIELDS
    }
    for key in ("relationship", "curatedRelationship"):
        relationship = projection.get(key)
        if isinstance(relationship, dict):
            relationship.pop("market_status", None)
            relationship.pop("candle_relationship", None)
    return projection


def _candidate_integrity_errors(source: Any, candidate: Any) -> list[str]:
    if not isinstance(source, dict) or not isinstance(candidate, dict):
        return ["source and candidate roots must both be objects"]
    errors: list[str] = []
    if set(source) != set(candidate):
        errors.append("candidate root fields differ from the immutable source")
    for key in set(source).intersection(candidate).difference({"trades", "datasetManifest"}):
        if source[key] != candidate[key]:
            errors.append(f"candidate root field changed outside assessment: {key}")
    source_manifest = source.get("datasetManifest")
    candidate_manifest = candidate.get("datasetManifest")
    if not isinstance(source_manifest, dict) or not isinstance(candidate_manifest, dict):
        errors.append("source/candidate datasetManifest shape is invalid")
    else:
        preserved_source = {key: value for key, value in source_manifest.items() if key not in ALLOWED_MANIFEST_CHANGES}
        preserved_candidate = {key: value for key, value in candidate_manifest.items() if key not in ALLOWED_MANIFEST_CHANGES}
        if preserved_source != preserved_candidate:
            errors.append("candidate datasetManifest changed outside assessment metadata")
    source_trades = source.get("trades")
    candidate_trades = candidate.get("trades")
    if not isinstance(source_trades, list) or not isinstance(candidate_trades, list):
        errors.append("source/candidate trades arrays are missing")
        return errors
    if len(source_trades) != len(candidate_trades):
        errors.append("candidate trade cardinality changed")
        return errors
    for position, (before, after) in enumerate(zip(source_trades, candidate_trades)):
        if not isinstance(before, dict) or not isinstance(after, dict):
            errors.append(f"trade at position {position} changed shape")
            continue
        if _projection_without_assessment_fields(before) != _projection_without_assessment_fields(after):
            errors.append(f"{before.get('canonicalKey')}: non-assessment or financial fields changed")
    return errors


def _contains_not_assessed(value: Any) -> bool:
    if value == "not_assessed":
        return True
    if isinstance(value, dict):
        return any(_contains_not_assessed(key) or _contains_not_assessed(item) for key, item in value.items())
    if isinstance(value, list):
        return any(_contains_not_assessed(item) for item in value)
    return False


def _curated_mapping(payload: Any) -> list[tuple[int, str]] | None:
    trades = payload.get("trades") if isinstance(payload, dict) else None
    if not isinstance(trades, list):
        return None
    mapping: list[tuple[int, str]] = []
    for trade in trades:
        if not isinstance(trade, dict):
            return None
        curated_id = trade.get("curated5PctId")
        if curated_id is None:
            continue
        if not isinstance(curated_id, int) or isinstance(curated_id, bool) or not isinstance(trade.get("canonicalKey"), str):
            return None
        mapping.append((curated_id, trade["canonicalKey"]))
    return sorted(mapping)


def _assessed_contract_errors(
    source: Any,
    index: Any,
    plan: Any,
    candidate: Any,
    manifest: Any,
    *,
    hashes: dict[str, str],
    byte_lengths: dict[str, int],
    paths: PublishPaths,
) -> list[str]:
    errors = contract.validate_source_trade_bundle(source)
    errors.extend(_candidate_integrity_errors(source, candidate))
    errors.extend(contract.validate_trade_bundle(candidate))
    if not isinstance(index, dict) or index.get("version") != "history-v1":
        errors.append("index must be a history-v1 object")
    if not isinstance(plan, dict) or plan.get("schemaVersion") != contract.BOOTSTRAP_PLAN_VERSION:
        errors.append(f"plan must be a {contract.BOOTSTRAP_PLAN_VERSION} object")
    elif not isinstance(plan.get("inputs"), dict) or plan["inputs"].get("tradesSha256") != hashes["source"]:
        errors.append("plan does not bind the current immutable source SHA-256")

    if not isinstance(candidate, dict):
        return errors
    quality_path = paths.root / "validation" / "normalized" / "full-trade-assessment-exceptions.v1.json"
    quality_manifest = None
    quality_sha = None
    if quality_path.is_file():
        try:
            quality_manifest = quality_exception_contract.read_json(quality_path)
            quality_sha = quality_exception_contract.sha256_file(quality_path)
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            errors.append(f"quality exception manifest cannot be read: {error}")
        if quality_manifest is not None:
            errors.extend(
                quality_exception_contract.validate_manifest(
                    quality_manifest,
                    source_payload=source,
                    source_sha256=hashes["source"],
                    index_sha256=hashes["index"],
                    plan_sha256=hashes["plan"],
                )
            )
    trades = candidate.get("trades")
    source_mapping = _curated_mapping(source)
    candidate_mapping = _curated_mapping(candidate)
    required_mapping = list(range(1, EXPECTED_CURATED_COUNT + 1))
    if (
        source_mapping is None
        or candidate_mapping is None
        or source_mapping != candidate_mapping
        or [item[0] for item in candidate_mapping] != required_mapping
        or candidate.get("curated5PctCount") != EXPECTED_CURATED_COUNT
    ):
        errors.append("curated 150 membership/mapping differs from the immutable source")
    if _contains_not_assessed(candidate):
        errors.append("candidate still contains not_assessed")

    status_counts: Counter[str] = Counter()
    scope_counts: Counter[str] = Counter()
    if isinstance(trades, list):
        for position, trade in enumerate(trades):
            if not isinstance(trade, dict):
                continue
            status = trade.get("marketStatus")
            scope = trade.get("dataScopeStatus")
            status_counts[str(status)] += 1
            scope_counts[str(scope)] += 1
            if status not in {"available", "unavailable"}:
                errors.append(f"trade at position {position} has an invalid assessed marketStatus")
            elif status == "available":
                if scope != "full_history_validated":
                    errors.append(f"trade at position {position} is available without full-history validation")
                if trade.get("marketStatusReason") is not None:
                    errors.append(f"trade at position {position} has a stale available-status reason")
                if not isinstance(trade.get("marketSource"), str) or not str(trade.get("marketSource")).strip():
                    errors.append(f"trade at position {position} has no assessed market source")
                if not isinstance(trade.get("marketSymbol"), str) or not str(trade.get("marketSymbol")).strip():
                    errors.append(f"trade at position {position} has no assessed market symbol")
            else:
                if scope != "full_history_unavailable":
                    errors.append(f"trade at position {position} is unavailable without the terminal assessed scope")
                if not isinstance(trade.get("marketStatusReason"), str) or not str(trade.get("marketStatusReason")).strip():
                    errors.append(f"trade at position {position} has no assessed unavailability reason")
                if trade.get("marketSource") is not None or trade.get("marketSymbol") is not None:
                    errors.append(f"trade at position {position} has stale unavailable market identity")
            for relationship_key in ("relationship", "curatedRelationship"):
                relationship = trade.get(relationship_key)
                if relationship is None and relationship_key == "curatedRelationship":
                    continue
                if not isinstance(relationship, dict):
                    errors.append(f"trade at position {position} has invalid {relationship_key}")
                    continue
                expected_candle = "available" if status == "available" else None
                if relationship.get("market_status") != status or relationship.get("candle_relationship") != expected_candle:
                    errors.append(f"trade at position {position} has stale {relationship_key} assessment fields")
        preserved = next(
            (trade for trade in trades if isinstance(trade, dict) and trade.get("canonicalKey") == "full:3513"),
            None,
        )
        if (
            not isinstance(preserved, dict)
            or preserved.get("exitTime") is not None
            or preserved.get("rawExitTime") != PRESERVED_INVALID_EVENT["rawTime"]
            or preserved.get("marketStatus") != "unavailable"
            or preserved.get("dataScopeStatus") != "full_history_unavailable"
            or preserved.get("marketStatusReason") != "invalid_exit_time_preserved_full_3513"
        ):
            errors.append("candidate does not preserve the sole allowed invalid full:3513 exit event")

    dataset_manifest = candidate.get("datasetManifest")
    assessment = dataset_manifest.get("assessment") if isinstance(dataset_manifest, dict) else None
    expected_inputs = {
        "sourceTradesSha256": hashes["source"],
        "indexSha256": hashes["index"],
        "bootstrapPlanSha256": hashes["plan"],
    }
    if not isinstance(dataset_manifest, dict):
        errors.append("candidate datasetManifest is missing")
    else:
        if dataset_manifest.get("dataScopeCounts") != dict(sorted(scope_counts.items())):
            errors.append("candidate datasetManifest dataScopeCounts are stale")
        if dataset_manifest.get("marketStatusCounts") != dict(sorted(status_counts.items())):
            errors.append("candidate datasetManifest marketStatusCounts are stale")
    if not isinstance(assessment, dict) or assessment.get("schemaVersion") != contract.ASSESSMENT_VERSION:
        errors.append("candidate assessment metadata is missing or has the wrong schemaVersion")
    else:
        for key, value in expected_inputs.items():
            if assessment.get(key) != value:
                errors.append(f"candidate assessment {key} does not bind the current input")
        if tuple(assessment.get("requiredTimeframes") or ()) != contract.TIMEFRAMES:
            errors.append("candidate assessment does not require the exact six timeframes")
        if assessment.get("preservedInvalidEvent") != PRESERVED_INVALID_EVENT:
            errors.append("candidate assessment does not bind the sole preserved invalid event")
        if quality_manifest is not None:
            if assessment.get("qualityExceptionManifestSha256") != quality_sha:
                errors.append("candidate assessment quality exception binding is stale")
            if assessment.get("qualityExceptionCount") != len(quality_manifest.get("exceptions", ())):
                errors.append("candidate assessment quality exception count is stale")
            if assessment.get("qualityExceptionIds") != sorted(
                str(item.get("exceptionId"))
                for item in quality_manifest.get("exceptions", ())
                if isinstance(item, dict)
            ):
                errors.append("candidate assessment quality exception IDs are stale")
        expected_events = contract.EXPECTED_FULL_TRADE_COUNT * 2 * len(contract.TIMEFRAMES)
        event_counts = assessment.get("eventStatusCounts")
        if (
            assessment.get("requiredEventCount") != expected_events
            or not isinstance(event_counts, dict)
            or any(not isinstance(value, int) or isinstance(value, bool) or value < 0 for value in event_counts.values())
            or sum(event_counts.values()) != expected_events
        ):
            errors.append("candidate assessment event cardinality is incomplete")
        elif (
            set(event_counts).difference(ACCEPTED_EVENT_STATUSES)
            or event_counts.get("invalid_time_preserved") != len(contract.TIMEFRAMES)
        ):
            errors.append("candidate assessment contains rejected or unexpected event statuses")
        mapping_sha = contract.json_sha256(candidate_mapping) if candidate_mapping is not None else None
        if assessment.get("curatedMembershipCount") != EXPECTED_CURATED_COUNT or assessment.get("curatedMappingSha256") != mapping_sha:
            errors.append("candidate assessment curated mapping proof is stale")

    if not isinstance(manifest, dict):
        return [*errors, "assessment manifest root is not an object"]
    if manifest.get("schemaVersion") != contract.ASSESSMENT_VERSION or manifest.get("status") != "complete":
        errors.append("assessment manifest is not complete under the expected schema")
    if manifest.get("inputs") != expected_inputs:
        errors.append("assessment manifest input SHA chain is stale")
    if manifest.get("tradeCount") != contract.EXPECTED_FULL_TRADE_COUNT:
        errors.append("assessment manifest tradeCount is not 4,808")
    if manifest.get("allowedChangedTradePaths") != list(ALLOWED_CHANGED_TRADE_PATHS):
        errors.append("assessment manifest changed-field allow-list is invalid")
    if manifest.get("outputJsonSha256") != contract.json_sha256(candidate):
        errors.append("assessment manifest canonical candidate SHA-256 is stale")
    if manifest.get("outputSha256") != hashes["candidate"] or manifest.get("outputByteLength") != byte_lengths["candidate"]:
        errors.append("assessment manifest candidate byte binding is stale")
    output_value = manifest.get("output")
    try:
        output_path = Path(output_value).resolve(strict=True) if isinstance(output_value, str) else None
    except OSError:
        output_path = None
    if output_path != paths.candidate.resolve(strict=True):
        errors.append("assessment manifest output path does not name the fixed candidate")
    event_counts = assessment.get("eventStatusCounts") if isinstance(assessment, dict) else None
    if manifest.get("eventStatusCounts") != event_counts:
        errors.append("assessment manifest eventStatusCounts differ from the candidate")
    if manifest.get("tradeMarketStatusCounts") != dict(sorted(status_counts.items())):
        errors.append("assessment manifest market status counts are stale")
    mapping_sha = contract.json_sha256(candidate_mapping) if candidate_mapping is not None else None
    curated_regression = manifest.get("curatedRegression")
    if (
        not isinstance(curated_regression, dict)
        or curated_regression.get("membershipCount") != EXPECTED_CURATED_COUNT
        or curated_regression.get("mappingSha256") != mapping_sha
    ):
        errors.append("assessment manifest curated regression proof is stale")
    return errors


def validate_publish_inputs(
    paths: PublishPaths,
    expected: ExpectedHashes,
    *,
    authorization_path: Path | None = None,
    derivation_path: Path | None = None,
) -> tuple[dict[str, Any], bytes | None]:
    errors = _path_errors(paths)
    if authorization_path is not None:
        try:
            authorized = formal_bound_plan.authorize_from_report(
                authorization_path,
                root=paths.root,
                index_path=paths.index,
                verify_staged_files=False,
                derivation_report_path=derivation_path,
                verify_derivation_files=True,
            )
            if paths.plan.resolve(strict=True) != authorized.bound_plan_path:
                errors.append("plan is not the exact bound plan authorized by the formal apply receipt")
            if str(expected.plan).lower() != authorized.bound_plan_sha256:
                errors.append("expected plan SHA-256 is not the authorized bound plan SHA-256")
        except (OSError, ValueError, formal_bound_plan.BoundPlanAuthorizationError) as error:
            errors.append(f"bound-plan authorization failed: {error}")
    else:
        errors.append("bound-plan authorization receipt is required")
    if derivation_path is None:
        errors.append("history derivation lineage receipt is required")
    try:
        expected = normalise_expected_hashes(expected)
    except ValueError as error:
        errors.append(str(error))
        expected = ExpectedHashes("", "", "", "", "")
    payloads: dict[str, Any] = {}
    raw_bytes: dict[str, bytes] = {}
    if not errors:
        for label in ("source", "index", "plan", "candidate", "manifest"):
            raw_bytes[label], payloads[label] = _read_json_bytes(label, getattr(paths, label), errors)
    hashes = {label: sha256_bytes(payload) for label, payload in raw_bytes.items()}
    byte_lengths = {label: len(payload) for label, payload in raw_bytes.items()}
    if not errors:
        for label in ("source", "index", "plan", "candidate", "manifest"):
            wanted = getattr(expected, label)
            if hashes[label] != wanted:
                errors.append(f"stale {label} SHA-256: expected {wanted}, got {hashes[label]}")
        errors.extend(_assessed_contract_errors(
            payloads["source"],
            payloads["index"],
            payloads["plan"],
            payloads["candidate"],
            payloads["manifest"],
            hashes=hashes,
            byte_lengths=byte_lengths,
            paths=paths,
        ))
    report = {
        "schemaVersion": REPORT_VERSION,
        "status": "passed" if not errors else "failed",
        "published": False,
        "inputs": {
            label: {
                "file": str(getattr(paths, label).resolve()),
                "byteLength": byte_lengths.get(label, 0),
                "sha256": hashes.get(label, ""),
            }
            for label in ("source", "index", "plan", "candidate", "manifest")
        },
        "destination": {
            "file": str(paths.destination.resolve()),
            "byteLength": byte_lengths.get("candidate", 0),
            "sha256": hashes.get("candidate", ""),
        },
        "errorCount": len(errors),
        "errors": errors,
    }
    return report, raw_bytes.get("candidate") if not errors else None


def _transaction_path(paths: PublishPaths) -> Path:
    return paths.report.parent / ".assessed-trade-frontend-publish.transaction.json"


def _atomic_publish_pair(paths: PublishPaths, payload: bytes, report: dict[str, Any]) -> None:
    report_payload = (
        json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    ).encode("utf-8")
    pair_transaction.publish_pair(
        root=paths.root,
        journal_path=_transaction_path(paths),
        first_path=paths.report,
        first_payload=report_payload,
        second_path=paths.destination,
        second_payload=payload,
        transaction_name="assessed-trade-frontend-publication",
    )


def publish_assessed_trade_dataset(
    paths: PublishPaths,
    expected: ExpectedHashes,
    *,
    authorization_path: Path | None = None,
    derivation_path: Path | None = None,
) -> dict[str, Any]:
    pair_transaction.ensure_confined_parent(
        paths.root, paths.destination, "assessed-trade publication target"
    )
    pair_transaction.ensure_confined_parent(
        paths.root, paths.report, "assessed-trade publication report"
    )
    pair_transaction.recover_pair(
        root=paths.root,
        journal_path=_transaction_path(paths),
        first_path=paths.report,
        second_path=paths.destination,
    )
    report, candidate_bytes = validate_publish_inputs(
        paths,
        expected,
        authorization_path=authorization_path,
        derivation_path=derivation_path,
    )
    if report["status"] != "passed" or candidate_bytes is None:
        return report

    # Close the validation-to-replace race as far as a local single-writer
    # command can: every input must still have exactly the bytes just checked.
    for label in ("source", "index", "plan", "candidate", "manifest"):
        try:
            current = contract.sha256_file(getattr(paths, label))
        except OSError as error:
            report["errors"].append(f"{label} disappeared before publish: {error}")
            current = ""
        expected_current = report["inputs"][label]["sha256"]
        if current != expected_current:
            report["errors"].append(f"{label} changed after validation and before publish")
    if authorization_path is not None:
        try:
            reauthorized = formal_bound_plan.authorize_from_report(
                authorization_path,
                root=paths.root,
                index_path=paths.index,
                verify_staged_files=False,
                derivation_report_path=derivation_path,
                verify_derivation_files=True,
            )
            if (
                paths.plan.resolve(strict=True) != reauthorized.bound_plan_path
                or report["inputs"]["plan"]["sha256"] != reauthorized.bound_plan_sha256
            ):
                report["errors"].append(
                    "bound-plan authority changed after validation and before publish"
                )
        except (OSError, ValueError, formal_bound_plan.BoundPlanAuthorizationError) as error:
            report["errors"].append(
                f"bound-plan authority changed after validation and before publish: {error}"
            )
    if report["errors"]:
        report["status"] = "failed"
        report["errorCount"] = len(report["errors"])
        return report

    success_report = copy.deepcopy(report)
    success_report["generatedAt"] = datetime.now(timezone.utc).isoformat()
    success_report["published"] = True
    _atomic_publish_pair(paths, candidate_bytes, success_report)
    return success_report


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, default=ROOT)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--index", type=Path)
    parser.add_argument("--bootstrap-plan", type=Path)
    parser.add_argument(
        "--bound-authorization",
        type=Path,
        help="fixed post-publish receipt; defaults inside --project-root",
    )
    parser.add_argument(
        "--derivation-lineage",
        type=Path,
        help="fixed canonical-output to 129/774 derivation receipt",
    )
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--destination", type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--expect-source-sha256", required=True)
    parser.add_argument("--expect-index-sha256", required=True)
    parser.add_argument("--expect-plan-sha256", required=True)
    parser.add_argument("--expect-candidate-sha256", required=True)
    parser.add_argument("--expect-manifest-sha256", required=True)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    defaults = default_paths(args.project_root)
    authorization_path = args.bound_authorization or formal_bound_plan.authorization_report_path(
        args.project_root
    )
    derivation_path = args.derivation_lineage or formal_bound_plan.derivation_lineage_path(
        args.project_root
    )
    try:
        authorized = formal_bound_plan.authorize_from_report(
            authorization_path,
            root=args.project_root,
            index_path=args.index or defaults.index,
            verify_staged_files=False,
            derivation_report_path=derivation_path,
            verify_derivation_files=True,
        )
    except (OSError, ValueError, formal_bound_plan.BoundPlanAuthorizationError) as error:
        print(json.dumps({
            "schemaVersion": REPORT_VERSION,
            "status": "failed",
            "published": False,
            "errorCount": 1,
            "errors": [f"bound-plan authorization failed: {error}"],
        }, ensure_ascii=False))
        return 1
    paths = PublishPaths(
        root=args.project_root,
        source=args.source or defaults.source,
        index=args.index or defaults.index,
        plan=args.bootstrap_plan or authorized.bound_plan_path,
        candidate=args.candidate or defaults.candidate,
        manifest=args.manifest or defaults.manifest,
        destination=args.destination or defaults.destination,
        report=args.report or defaults.report,
    )
    expected = ExpectedHashes(
        source=args.expect_source_sha256,
        index=args.expect_index_sha256,
        plan=args.expect_plan_sha256,
        candidate=args.expect_candidate_sha256,
        manifest=args.expect_manifest_sha256,
    )
    try:
        report = publish_assessed_trade_dataset(
            paths,
            expected,
            authorization_path=authorization_path,
            derivation_path=derivation_path,
        )
    except (OSError, ValueError, TypeError, pair_transaction.PairTransactionError) as error:
        report = {
            "schemaVersion": REPORT_VERSION,
            "status": "failed",
            "published": False,
            "errorCount": 1,
            "errors": [f"publish transaction failed: {error}"],
        }
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report.get("status") == "passed" and report.get("published") is True else 1


if __name__ == "__main__":
    raise SystemExit(main())
