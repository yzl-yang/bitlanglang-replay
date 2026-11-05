"""Canonicalize the formal v1 index immediately after v6 publication.

The command is offline and fail-closed.  It authorizes the exact bound plan
through the orchestration/state/apply-report chain, verifies every published
1m byte binding, derives cardinalities from the actual index map, and
materializes only terminal boundaries explicitly proven by that plan.

Default mode validates and prints a summary without writing.  ``--apply``
atomically replaces the index and the canonical authorization receipt as one
recoverable pair.  ``--check-authorization`` replays an existing receipt and
is the release-pipeline hard gate used after higher-timeframe derivation.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import stat
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlparse

from formal_bound_plan import (
    AUTHORIZATION_REPORT_SCHEMA,
    API_REPAIR_RECEIPT_SCHEMA,
    V9_API_REPAIR_RECEIPT_SCHEMA,
    AuthorizedBoundPlan,
    BoundPlanAuthorizationError,
    authorization_report_path,
    api_repair_receipt_payload,
    authorize_bound_plan,
    authorize_from_report,
    sha256_bytes,
    sha256_file,
    validate_bootstrap_publish_commit,
)
from stream_history_merge import iter_json_array
import recoverable_pair_transaction as pair_transaction


ROOT = Path(__file__).resolve().parents[1]
INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
APPLY_REPORT_PATH = ROOT / "validation" / "reports" / "full_history_bootstrap_apply.json"
REPORT_PATH = authorization_report_path(ROOT)
TRANSACTION_PATH = ROOT / "validation" / "reports" / ".post-publish-history-canonicalization.transaction.json"
TIMEFRAME = "1m"
INTERVAL_SECONDS = 60


class CanonicalizationError(RuntimeError):
    """The published formal index does not satisfy the bound contract."""


def _parse_iso(value: Any, label: str) -> int:
    if not isinstance(value, str) or not value:
        raise CanonicalizationError(f"{label} is missing")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise CanonicalizationError(f"{label} is not an ISO timestamp") from error
    if parsed.tzinfo is None:
        raise CanonicalizationError(f"{label} is not timezone-aware")
    return int(parsed.timestamp())


def _iso(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def _https(value: Any, label: str) -> str:
    text = str(value or "")
    parsed = urlparse(text)
    if parsed.scheme != "https" or not parsed.netloc:
        raise CanonicalizationError(f"{label} is not an HTTPS URL")
    return text


def _json_sha(value: Any) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _confined_evidence_file(root: Path, value: Any, label: str) -> Path:
    if not isinstance(value, str) or not value:
        raise CanonicalizationError(f"{label} path is missing")
    candidate = Path(value)
    if not candidate.is_absolute():
        candidate = root / candidate
    lexical_root = Path(os.path.abspath(root))
    lexical_candidate = Path(os.path.abspath(candidate))
    try:
        resolved_root = lexical_root.resolve(strict=True)
        for current in [*reversed(lexical_candidate.parents), lexical_candidate]:
            metadata = current.lstat()
            attributes = int(getattr(metadata, "st_file_attributes", 0))
            if current.is_symlink() or attributes & int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)):
                raise CanonicalizationError(f"{label} traverses a reparse point")
        resolved = lexical_candidate.resolve(strict=True)
        resolved.relative_to(resolved_root)
    except (OSError, ValueError) as error:
        raise CanonicalizationError(f"{label} path is unavailable or escapes the project") from error
    if not resolved.is_file() or not stat.S_ISREG(resolved.stat().st_mode):
        raise CanonicalizationError(f"{label} is not a regular non-symlink file")
    return resolved


def _verify_evidence_file(root: Path, record: Any, label: str) -> dict[str, Any]:
    if not isinstance(record, dict):
        raise CanonicalizationError(f"{label} record is missing")
    path = _confined_evidence_file(root, record.get("path") or record.get("cachePath"), label)
    expected_sha = str(record.get("sha256") or record.get("rawSha256") or "").lower()
    expected_size = record.get("byteLength") if "byteLength" in record else record.get("rawByteLength")
    if len(expected_sha) != 64 or any(char not in "0123456789abcdef" for char in expected_sha):
        raise CanonicalizationError(f"{label} SHA-256 is invalid")
    if not isinstance(expected_size, int) or isinstance(expected_size, bool) or expected_size < 0:
        raise CanonicalizationError(f"{label} byte length is invalid")
    if path.stat().st_size != expected_size or sha256_file(path) != expected_sha:
        raise CanonicalizationError(f"{label} file binding is stale")
    return {
        "path": str(path),
        "byteLength": expected_size,
        "sha256": expected_sha,
    }


def _terminal_timestamp(action: dict[str, Any]) -> int | None:
    values: list[int] = []
    if action.get("forcedTerminalBoundary") is not None:
        values.append(_parse_iso(action.get("forcedTerminalBoundary"), f"{action.get('baseSymbol')} forced terminal"))
    selected = action.get("selectedTailContract")
    if isinstance(selected, dict) and selected.get("terminalBoundary") is not None:
        values.append(_parse_iso(selected.get("terminalBoundary"), f"{action.get('baseSymbol')} selected terminal"))
    if not values:
        return None
    if len(set(values)) != 1:
        raise CanonicalizationError(f"{action.get('baseSymbol')}: terminal boundaries disagree")
    return values[0]


def _selected_terminal_evidence(action: dict[str, Any], terminal_seconds: int) -> dict[str, Any]:
    forced = action.get("forcedTerminalEvidence")
    if forced is not None:
        if not isinstance(forced, dict) or forced.get("status") != "accepted-terminal":
            raise CanonicalizationError(f"{action.get('baseSymbol')}: forced terminal evidence is incomplete")
        evidence = forced
    else:
        selected = action.get("selectedTailContract")
        if not isinstance(selected, dict):
            raise CanonicalizationError(f"{action.get('baseSymbol')}: selected terminal contract is missing")
        matches: list[dict[str, Any]] = []
        for candidate in action.get("candidateEvidence", []):
            if not isinstance(candidate, dict):
                continue
            endpoint = candidate.get("endpoint")
            if (
                candidate.get("source") == selected.get("source")
                and candidate.get("marketSymbol") == selected.get("marketSymbol")
                and isinstance(endpoint, dict)
                and endpoint.get("status") == "accepted-terminal"
                and _parse_iso(endpoint.get("terminalBoundary"), f"{action.get('baseSymbol')} endpoint terminal") == terminal_seconds
            ):
                matches.append(endpoint)
        if len(matches) != 1:
            raise CanonicalizationError(
                f"{action.get('baseSymbol')}: expected one exact selected-tail terminal evidence record, got {len(matches)}"
            )
        evidence = matches[0]
    if _parse_iso(evidence.get("terminalBoundary"), f"{action.get('baseSymbol')} evidence terminal") != terminal_seconds:
        raise CanonicalizationError(f"{action.get('baseSymbol')}: terminal evidence boundary disagrees")
    normalized = evidence.get("normalizedCandle")
    if not isinstance(normalized, dict) or _parse_iso(normalized.get("time"), f"{action.get('baseSymbol')} evidence candle") != terminal_seconds:
        raise CanonicalizationError(f"{action.get('baseSymbol')}: terminal evidence candle is missing or stale")
    for field in ("open", "high", "low", "close", "volume"):
        value = normalized.get(field)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            raise CanonicalizationError(f"{action.get('baseSymbol')}: terminal evidence {field} is invalid")
    return evidence


def _candle_stats(path: Path, label: str) -> tuple[int, int, int]:
    first: int | None = None
    last: int | None = None
    count = 0
    for row in iter_json_array(path):
        if not isinstance(row, dict):
            raise CanonicalizationError(f"{label}: candle row is not an object")
        timestamp = row.get("time")
        if isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp < 0:
            raise CanonicalizationError(f"{label}: candle timestamp is invalid")
        if last is not None and timestamp <= last:
            raise CanonicalizationError(f"{label}: candle timestamps are not strictly increasing")
        if first is None:
            first = timestamp
        last = timestamp
        count += 1
    if first is None or last is None:
        raise CanonicalizationError(f"{label}: candle file is empty")
    return first, last, count


def _last_candle(path: Path, label: str) -> tuple[int, int]:
    _first, last, count = _candle_stats(path, label)
    return last, count


def _formal_frame_path(root: Path, base: str, frame: dict[str, Any]) -> Path:
    expected_url = f"/data/history/{base}/1m.json"
    if frame.get("file") != expected_url:
        raise CanonicalizationError(f"{base}: formal 1m file URL is not canonical")
    expected = (root / "public" / "data" / "history" / base / "1m.json").resolve()
    history_root = (root / "public" / "data" / "history").resolve(strict=True)
    try:
        path = expected.resolve(strict=True)
        path.relative_to(history_root)
    except (OSError, ValueError) as error:
        raise CanonicalizationError(f"{base}: formal 1m file is missing or unsafe") from error
    if expected.is_symlink() or not path.is_file():
        raise CanonicalizationError(f"{base}: formal 1m file is not a regular non-symlink file")
    return path


def _counter_snapshot(index: dict[str, Any]) -> dict[str, Any]:
    symbols = index.get("symbols")
    if not isinstance(symbols, dict):
        raise CanonicalizationError("formal history symbols is not an object")
    counts: Counter[str] = Counter()
    frame_count = 0
    for base, record in symbols.items():
        if not isinstance(base, str) or not isinstance(record, dict):
            raise CanonicalizationError("formal history contains a malformed symbol record")
        frames = record.get("timeframes")
        if not isinstance(frames, dict):
            raise CanonicalizationError(f"{base}: timeframes is not an object")
        for timeframe, frame in frames.items():
            if not isinstance(timeframe, str) or not isinstance(frame, dict):
                raise CanonicalizationError(f"{base}: timeframe record is malformed")
            counts[timeframe] += 1
            frame_count += 1
    declared = index.get("timeframes")
    order = [str(value) for value in declared] if isinstance(declared, list) else []
    extras = sorted(set(counts).difference(order))
    timeframe_counts = {key: counts.get(key, 0) for key in [*order, *extras]}
    return {
        "symbolCount": len(symbols),
        "frameCount": frame_count,
        "timeframeCounts": timeframe_counts,
    }


def _authorization_payload(authorized: AuthorizedBoundPlan) -> dict[str, Any]:
    return {
        "applyReportPath": str(authorized.apply_report_path),
        "applyReportSha256": authorized.apply_report_sha256,
        "orchestrationPath": str(authorized.orchestration_path),
        "orchestrationSha256": authorized.orchestration_sha256,
        "statePath": str(authorized.state_path),
        "stateSha256": authorized.state_sha256,
        "boundPlanPath": str(authorized.bound_plan_path),
        "boundPlanSha256": authorized.bound_plan_sha256,
        "discoveryPlanPath": str(authorized.discovery_plan_path),
        "discoveryPlanSha256": authorized.discovery_plan_sha256,
        "toolchainBundleSha256": authorized.toolchain_bundle_sha256,
    }


def _v8_gap_projection(
    authorized: AuthorizedBoundPlan,
    action: dict[str, Any],
) -> dict[str, Any]:
    context = authorized.api_repair_context
    if context is None:
        raise CanonicalizationError("v8 gap projection requested for a legacy plan")
    base = str(action.get("baseSymbol") or "").upper()
    template = action.get("frameTemplate")
    reviewed_by_base = context.get("reviewedGapsByBase")
    evidence = context.get("publishEvidence")
    if (
        not isinstance(template, dict)
        or not isinstance(reviewed_by_base, dict)
        or not isinstance(evidence, dict)
    ):
        raise CanonicalizationError(f"{base}: authorized v8 context is malformed")
    legacy = copy.deepcopy(template.get("documentedSourceGaps", []))
    reviewed = copy.deepcopy(reviewed_by_base.get(base, []))
    if not isinstance(legacy, list) or not isinstance(reviewed, list):
        raise CanonicalizationError(f"{base}: v8 documented-gap projection is malformed")
    documented = [*legacy, *reviewed]
    if action.get("documentedSourceGaps", []) != documented:
        raise CanonicalizationError(f"{base}: bound v8 documented gaps drifted")
    gap_samples: list[dict[str, Any]] = []
    minutes = 0
    for position, gap in enumerate(documented):
        if not isinstance(gap, dict):
            raise CanonicalizationError(f"{base}: documented gap {position} is malformed")
        start = _parse_iso(gap.get("start"), f"{base} documented gap {position} start")
        end = _parse_iso(gap.get("end"), f"{base} documented gap {position} end")
        if start % INTERVAL_SECONDS or end % INTERVAL_SECONDS or end <= start:
            raise CanonicalizationError(f"{base}: documented gap {position} is not minute-aligned")
        gap_minutes = (end - start) // INTERVAL_SECONDS
        minutes += gap_minutes
        gap_samples.append({
            "after": _iso(start - INTERVAL_SECONDS),
            "before": gap["end"],
            "missingCandles": gap_minutes,
        })
    reviewed_ids = [str(item.get("id") or "") for item in reviewed if isinstance(item, dict)]
    if len(reviewed_ids) != len(reviewed) or any(not value for value in reviewed_ids):
        raise CanonicalizationError(f"{base}: reviewed API gap IDs are malformed")
    return {
        "baseSymbol": base,
        "legacy": legacy,
        "reviewed": reviewed,
        "documented": documented,
        "gapCount": len(documented),
        "gapMinutes": minutes,
        "gapSamples": gap_samples,
        "documentedGapContractSha256": _json_sha(documented),
        "reviewedApiGapIds": reviewed_ids,
        "continuity": "documented-source-gaps" if documented else "continuous",
        "apiRepairEvidence": copy.deepcopy(evidence),
    }


def _coalesced_gap_count(gaps: list[dict[str, Any]]) -> int:
    """Count coverage gaps after merging adjacent half-open review pages.

    Bootstrap preserves every reviewed API page in ``documentedSourceGaps``
    and ``gapSamples`` for provenance, while its byte scanner reports coverage
    after coalescing adjacent half-open ranges.  Canonical replay must compare
    the same observable count without discarding the page-level evidence.
    """

    ranges: list[tuple[int, int]] = []
    for position, gap in enumerate(gaps):
        if not isinstance(gap, dict):
            raise CanonicalizationError(f"documented gap {position} is malformed")
        start = _parse_iso(gap.get("start"), f"documented gap {position} start")
        end = _parse_iso(gap.get("end"), f"documented gap {position} end")
        if end <= start:
            raise CanonicalizationError(f"documented gap {position} is not half-open")
        ranges.append((start, end))
    merged: list[tuple[int, int]] = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return len(merged)


def _v9_override_projection(
    authorized: AuthorizedBoundPlan,
    action: dict[str, Any],
) -> dict[str, Any]:
    context = authorized.api_repair_context
    base = str(action.get("baseSymbol") or "").upper()
    if (
        not isinstance(context, dict)
        or context.get("schemaVersion") != "full-history-api-gap-publish-v9"
    ):
        raise CanonicalizationError(f"{base}: v9 override projection has no v9 context")
    overrides_by_base = context.get("sourceOverridesByBase")
    effective_by_base = context.get("effectiveSourceSegmentsByBase")
    if not isinstance(overrides_by_base, dict) or not isinstance(effective_by_base, dict):
        raise CanonicalizationError(f"{base}: v9 override context is malformed")
    overrides = copy.deepcopy(overrides_by_base.get(base, []))
    effective = copy.deepcopy(effective_by_base.get(base))
    if not isinstance(overrides, list) or not isinstance(effective, list) or not effective:
        raise CanonicalizationError(f"{base}: v9 override/effective segments are malformed")
    ordered = sorted(
        overrides,
        key=lambda item: (
            str(item.get("baseSymbol") or "").upper(),
            int(item.get("startMs", -1)),
            int(item.get("endExclusiveMs", -1)),
            str(item.get("overrideId") or ""),
        ),
    )
    ids = [str(item.get("overrideId") or "") for item in ordered]
    if overrides != ordered or any(not value for value in ids) or len(ids) != len(set(ids)):
        raise CanonicalizationError(f"{base}: v9 override ordering/IDs drifted")
    if (
        action.get("sourceSegments") != effective
        or action.get("frameTemplate", {}).get("sourceSegments") != effective
    ):
        raise CanonicalizationError(f"{base}: v9 effective source segments drifted")
    return {
        "sourceOverrideIds": ids,
        "sourceOverrideCount": len(ordered),
        "sourceOverrideMinutes": sum(int(item.get("minutes", 0)) for item in ordered),
        "sourceOverridesSha256": _json_sha(ordered),
        "effectiveSourceSegmentsSha256": _json_sha(effective),
    }


def _validate_v8_frame_and_apply_receipt(
    authorized: AuthorizedBoundPlan,
    action: dict[str, Any],
    frame: dict[str, Any],
    formal_path: Path,
    apply_record: Any,
    apply_report_record: Any,
    candle_stats: tuple[int, int, int],
    publish_commit: dict[str, Any],
    extra_projection: dict[str, Any] | None = None,
) -> None:
    extra_projection = copy.deepcopy(extra_projection or {})
    projection = _v8_gap_projection(authorized, action)
    base = projection["baseSymbol"]
    staged_sha = str(action.get("stagedHistorySha256") or "").lower()
    required = action.get("requiredEventMinutes", [])
    if (
        not isinstance(required, list)
        or any(not isinstance(value, str) for value in required)
        or len(required) != len(set(required))
    ):
        raise CanonicalizationError(f"{base}: required event-minute contract is malformed")
    validated_events = len(required)
    first, last, actual_count = candle_stats
    if (
        frame.get("count") != actual_count
        or frame.get("start") != _iso(first)
        or frame.get("end") != _iso(last)
    ):
        raise CanonicalizationError(f"{base}: formal v8 frame metadata differs from its bytes")
    context = authorized.api_repair_context
    frame_reports = context.get("frameReportsByBase") if isinstance(context, dict) else None
    source_result = frame_reports.get(base) if isinstance(frame_reports, dict) else None
    is_v9_context = (
        isinstance(context, dict)
        and context.get("schemaVersion") == "full-history-api-gap-publish-v9"
    )
    if is_v9_context:
        source_extra_projection = {
            "sourceOverrideIds": copy.deepcopy(extra_projection.get("sourceOverrideIds")),
            "sourceOverrideMinutes": extra_projection.get("sourceOverrideMinutes"),
            "effectiveSourceSegments": copy.deepcopy(
                context.get("effectiveSourceSegmentsByBase", {}).get(base)
            ),
            "effectiveSourceSegmentsSha256": extra_projection.get(
                "effectiveSourceSegmentsSha256"
            ),
        }
    else:
        source_extra_projection = copy.deepcopy(extra_projection)
    if (
        not isinstance(source_result, dict)
        or source_result.get("status") != "complete"
        or source_result.get("count") != actual_count
        or source_result.get("start") != _iso(first)
        or source_result.get("end") != _iso(last)
        or source_result.get("historySha256" if is_v9_context else "sha256")
        != staged_sha
        or source_result.get("historyBytes" if is_v9_context else "bytes")
        != formal_path.stat().st_size
        or source_result.get("reviewedDocumentedGaps") != projection["reviewed"]
        or any(
            source_result.get(key) != value
            for key, value in source_extra_projection.items()
        )
    ):
        raise CanonicalizationError(f"{base}: API repaired-frame context does not exactly replay")
    expected_coverage = {
        "remainingGaps": _coalesced_gap_count(projection["documented"]),
        "missingCandles": projection["gapMinutes"],
        "gapSamples": projection["gapSamples"],
        "leading": None,
        "trailing": None,
        "status": "complete",
        "continuity": projection["continuity"],
        "documentedSourceGaps": projection["documented"],
        "documentedGapContractSha256": projection["documentedGapContractSha256"],
        "reviewedApiGapIds": projection["reviewedApiGapIds"],
        **copy.deepcopy(extra_projection),
        "bootstrapPublishTransactionId": publish_commit["transactionId"],
        "bootstrapPublishReceiptPath": publish_commit["reportPath"],
        "apiRepairEvidence": projection["apiRepairEvidence"],
    }
    if frame.get("coverageAudit") != expected_coverage:
        raise CanonicalizationError(f"{base}: formal v8 coverageAudit does not exactly replay")
    expected_apply = {
        "schemaVersion": authorized.apply_report.get("schemaVersion"),
        "planSha256": authorized.bound_plan_sha256,
        "transactionId": publish_commit["transactionId"],
        "publishReceiptPath": publish_commit["reportPath"],
        "stagedHistorySha256": staged_sha,
        "stagedHistoryByteLength": formal_path.stat().st_size,
        "validatedEventMinutes": validated_events,
        "continuity": projection["continuity"],
        "documentedGapContractSha256": projection["documentedGapContractSha256"],
        "reviewedApiGapIds": projection["reviewedApiGapIds"],
        **copy.deepcopy(extra_projection),
        "apiRepairEvidence": projection["apiRepairEvidence"],
        "snapshotFrozen": True,
    }
    if apply_record != expected_apply:
        raise CanonicalizationError(f"{base}: formal v8 bootstrapApply does not exactly replay")
    expected_report = {
        "baseSymbol": base,
        "kind": action.get("kind"),
        "status": "prepared",
        "count": frame.get("count"),
        "start": frame.get("start"),
        "end": frame.get("end"),
        "sha256": staged_sha,
        "bytes": formal_path.stat().st_size,
        "validatedEventMinutes": validated_events,
        "documentedGapContractSha256": projection["documentedGapContractSha256"],
        "reviewedApiGapIds": projection["reviewedApiGapIds"],
        **copy.deepcopy(extra_projection),
        "apiRepairEvidence": projection["apiRepairEvidence"],
    }
    if apply_report_record != expected_report:
        raise CanonicalizationError(f"{base}: v8 apply report frame does not exactly replay")


def build_canonical_index(authorized: AuthorizedBoundPlan) -> tuple[dict[str, Any], dict[str, Any]]:
    index = copy.deepcopy(authorized.index)
    plan = authorized.bound_plan
    symbols = index.get("symbols")
    actions = plan.get("actions")
    inputs = plan.get("inputs")
    scope = plan.get("scope")
    if index.get("version") != "history-v1" or not isinstance(symbols, dict):
        raise CanonicalizationError("formal index is not history-v1")
    if not isinstance(actions, list) or not isinstance(inputs, dict) or not isinstance(scope, dict):
        raise CanonicalizationError("bound bootstrap plan is malformed")
    if scope.get("allWorkbookBases") != len(symbols):
        raise CanonicalizationError("formal symbol map does not match the bound workbook scope")
    snapshot_endpoint = _parse_iso(inputs.get("historySnapshotEndpoint"), "frozen history snapshot endpoint")
    _parse_iso(inputs.get("historySnapshotAt"), "frozen history snapshot")
    checked_at = plan.get("generatedAt")
    _parse_iso(checked_at, "bound plan generatedAt")

    api_repair_receipt = api_repair_receipt_payload(authorized)
    try:
        publish_commit = validate_bootstrap_publish_commit(authorized)
    except BoundPlanAuthorizationError as error:
        raise CanonicalizationError(f"API bootstrap publishCommit replay failed: {error}") from error
    apply_reports_by_base: dict[str, dict[str, Any]] = {}
    if api_repair_receipt is None:
        if "apiRepairEvidence" in authorized.apply_report:
            raise CanonicalizationError("legacy apply report contains v8 API repair evidence")
    else:
        if api_repair_receipt.get("schemaVersion") not in {
            API_REPAIR_RECEIPT_SCHEMA,
            V9_API_REPAIR_RECEIPT_SCHEMA,
        }:
            raise CanonicalizationError("API repair receipt schema is unsupported")
        expected_top_keys = {
            "schemaVersion",
            "generatedAt",
            "status",
            "planPath",
            "planSha256",
            "formalIndexInputSha256",
            "historySnapshotAt",
            "historySnapshotEndpoint",
            "appliedFrames",
            "apiRepairEvidence",
            "publishCommit",
            "reports",
        }
        if set(authorized.apply_report) != expected_top_keys:
            raise CanonicalizationError("API repair apply report top-level shape drifted")
        if authorized.apply_report.get("apiRepairEvidence") != api_repair_receipt["evidence"]:
            raise CanonicalizationError("API repair apply report top-level evidence drifted")
        if publish_commit is None or authorized.apply_report.get("publishCommit") != publish_commit:
            raise CanonicalizationError("API repair apply report publishCommit drifted")
        after = publish_commit["formalIndexAfter"]
        if authorized.canonical_report_path is None and (
            authorized.index_sha256 != after.get("sha256")
            or authorized.index_path.stat().st_size != after.get("bytes")
        ):
            raise CanonicalizationError(
                "initial canonicalization is not reading the committed bootstrap index"
            )
        generated_at = authorized.apply_report.get("generatedAt")
        _parse_iso(generated_at, "v8 apply report generatedAt")
        apply_reports = authorized.apply_report.get("reports")
        ready_bases = [
            str(item.get("baseSymbol") or "").upper()
            for item in actions
            if isinstance(item, dict) and item.get("status") == "ready"
        ]
        if not isinstance(apply_reports, list) or [
            str(item.get("baseSymbol") or "").upper() if isinstance(item, dict) else ""
            for item in apply_reports
        ] != ready_bases:
            raise CanonicalizationError("API repair apply report frame coverage/order drifted")
        apply_reports_by_base = {
            str(item["baseSymbol"]).upper(): item for item in apply_reports
        }
        if len(apply_reports_by_base) != len(apply_reports):
            raise CanonicalizationError("API repair apply report contains duplicate frame receipts")

    terminal_bases: list[str] = []
    verified_frames = 0
    for action in actions:
        if not isinstance(action, dict) or action.get("status") != "ready":
            raise CanonicalizationError("bound plan contains a malformed/non-ready action")
        base = str(action.get("baseSymbol") or "").upper()
        symbol = symbols.get(base)
        template = action.get("frameTemplate")
        if not isinstance(symbol, dict) or not isinstance(template, dict):
            raise CanonicalizationError(f"{base}: formal symbol/frame template is missing")
        frame = symbol.get("timeframes", {}).get(TIMEFRAME)
        if not isinstance(frame, dict):
            raise CanonicalizationError(f"{base}: formal 1m frame is missing")
        for field, expected_value in template.items():
            if field == "terminalBoundary":
                # This is the one field intentionally materialized by this
                # gate; a later authorization replay reconstructs it below.
                continue
            if frame.get(field) != expected_value:
                raise CanonicalizationError(f"{base}: formal 1m {field} differs from the bound plan")
        apply_record = frame.get("bootstrapApply")
        staged_sha = str(action.get("stagedHistorySha256") or "").lower()
        if (
            not isinstance(apply_record, dict)
            or apply_record.get("planSha256") != authorized.bound_plan_sha256
            or apply_record.get("stagedHistorySha256") != staged_sha
            or apply_record.get("snapshotFrozen") is not True
        ):
            raise CanonicalizationError(f"{base}: formal 1m bootstrapApply binding is stale")
        formal_path = _formal_frame_path(authorized.root, base, frame)
        if apply_record.get("stagedHistoryByteLength") != formal_path.stat().st_size:
            raise CanonicalizationError(f"{base}: formal 1m byte length differs from bootstrapApply")
        if sha256_file(formal_path) != staged_sha:
            raise CanonicalizationError(f"{base}: formal 1m bytes differ from the bound staged SHA-256")
        v8_candle_stats: tuple[int, int, int] | None = None
        if api_repair_receipt is not None:
            v8_candle_stats = _candle_stats(formal_path, f"{base}/1m")
            extra_projection = (
                _v9_override_projection(authorized, action)
                if api_repair_receipt.get("schemaVersion")
                == V9_API_REPAIR_RECEIPT_SCHEMA
                else {}
            )
            _validate_v8_frame_and_apply_receipt(
                authorized,
                action,
                frame,
                formal_path,
                apply_record,
                apply_reports_by_base.get(base),
                v8_candle_stats,
                publish_commit,
                extra_projection,
            )
        elif (
            "apiRepairEvidence" in apply_record
            or (
                isinstance(frame.get("coverageAudit"), dict)
                and "apiRepairEvidence" in frame["coverageAudit"]
            )
        ):
            raise CanonicalizationError(f"{base}: legacy formal frame contains v8 evidence")
        verified_frames += 1

        # A symbol-level requestedEnd is a snapshot boundary, while the 1m
        # frame requestedEnd is the last complete candle open.  The v6 apply
        # path intentionally copies only the frame boundary into newly created
        # symbol records, so normalize every ready action from the plan's
        # frozen snapshot.  This is a SHA-bound convention repair, not an
        # endpoint guess; live/terminal classification below remains untouched.
        symbol["requestedEnd"] = inputs["historySnapshotAt"]
        symbol["historyEndMode"] = "latest-snapshot"
        symbols[base] = symbol

        terminal_seconds = _terminal_timestamp(action)
        if terminal_seconds is None:
            continue
        evidence = _selected_terminal_evidence(action, terminal_seconds)
        if evidence.get("frozenHistorySnapshotEndpoint") != inputs.get("historySnapshotEndpoint"):
            raise CanonicalizationError(f"{base}: terminal evidence uses another frozen snapshot")
        evidence_url = _https(evidence.get("canonicalUrl"), f"{base} terminal evidence URL")
        evidence_files: list[dict[str, Any]] = []
        if evidence.get("rawCacheEvidence") is not None:
            raw_record = evidence["rawCacheEvidence"]
            if not isinstance(raw_record, dict) or raw_record.get("canonicalUrl") != evidence_url:
                raise CanonicalizationError(f"{base}: terminal raw-cache URL binding is stale")
            evidence_files.append(_verify_evidence_file(authorized.root, raw_record, f"{base} terminal raw cache"))
        if evidence.get("researchEvidence") is not None:
            research = evidence["researchEvidence"]
            if not isinstance(research, dict) or research.get("status") != "available":
                raise CanonicalizationError(f"{base}: terminal research evidence is unavailable")
            evidence_files.append(_verify_evidence_file(authorized.root, research, f"{base} terminal research"))
        if not evidence_files:
            raise CanonicalizationError(f"{base}: terminal evidence has no SHA-bound official artifact")

        if v8_candle_stats is None:
            last, count = _last_candle(formal_path, f"{base}/1m")
        else:
            _first, last, count = v8_candle_stats
        if last != terminal_seconds or frame.get("count") != count:
            raise CanonicalizationError(f"{base}: actual 1m tail/count differs from the terminal bound plan")
        if _parse_iso(frame.get("end"), f"{base} formal 1m end") != terminal_seconds:
            raise CanonicalizationError(f"{base}: formal 1m metadata does not name the actual terminal tail")
        if _parse_iso(frame.get("requestedEnd"), f"{base} formal 1m requestedEnd") != terminal_seconds:
            raise CanonicalizationError(f"{base}: formal 1m requestedEnd differs from terminal evidence")
        segments = frame.get("sourceSegments")
        if not isinstance(segments, list) or not segments or not isinstance(segments[-1], dict):
            raise CanonicalizationError(f"{base}: terminal source segments are missing")
        tail = segments[-1]
        if tail.get("source") != frame.get("source") or tail.get("marketSymbol") != frame.get("marketSymbol"):
            raise CanonicalizationError(f"{base}: terminal tail contract differs from the frame")
        if _parse_iso(tail.get("end"), f"{base} terminal segment end") != terminal_seconds + INTERVAL_SECONDS:
            raise CanonicalizationError(f"{base}: terminal source segment is not closed after the last candle")
        candidate = frame.get("terminalCandidate")
        selected_tail = action.get("selectedTailContract")
        if not isinstance(candidate, dict) or not isinstance(selected_tail, dict):
            raise CanonicalizationError(f"{base}: terminalCandidate is missing")
        materialized_candidate = copy.deepcopy(selected_tail)
        materialized_candidate["historyCandidate"] = True
        if candidate != materialized_candidate:
            raise CanonicalizationError(f"{base}: terminalCandidate differs from the bound selected tail")
        if (
            candidate.get("source") != frame.get("source")
            or candidate.get("marketSymbol") != frame.get("marketSymbol")
            or candidate.get("activeAtDiscovery") is not False
        ):
            raise CanonicalizationError(f"{base}: terminalCandidate does not prove an inactive tail")
        if snapshot_endpoint <= terminal_seconds or (snapshot_endpoint - terminal_seconds) % INTERVAL_SECONDS:
            raise CanonicalizationError(f"{base}: frozen snapshot cannot produce an exact terminal lag")
        lag = (snapshot_endpoint - terminal_seconds) // INTERVAL_SECONDS
        if lag <= 3:
            raise CanonicalizationError(f"{base}: terminal lag is not greater than three candles")
        boundary = {
            "status": "terminal-detected",
            "source": frame["source"],
            "marketSymbol": frame["marketSymbol"],
            "activeAtDiscovery": False,
            "requestedSnapshot": inputs["historySnapshotEndpoint"],
            "lastRealCandle": _iso(terminal_seconds),
            "lagCandles": lag,
            "evidenceUrl": evidence_url,
            "checkedAt": checked_at,
            "evidenceBinding": {
                "boundPlanSha256": authorized.bound_plan_sha256,
                "endpointEvidenceSha256": _json_sha(evidence),
                "artifacts": evidence_files,
            },
        }
        frame["terminalCandidate"] = materialized_candidate
        frame["terminalCandidate"]["activeAtDiscovery"] = False
        frame["sourceSegments"][-1]["end"] = _iso(terminal_seconds + INTERVAL_SECONDS)
        frame["terminalBoundary"] = boundary
        symbol["timeframes"][TIMEFRAME] = frame
        symbols[base] = symbol
        terminal_bases.append(base)

    if verified_frames != len(actions):
        raise CanonicalizationError("formal 1m verification did not cover every ready action")
    index["symbols"] = symbols
    counts_before = _counter_snapshot(authorized.index)
    counts_after = _counter_snapshot(index)
    index.update(counts_after)
    report = {
        "schemaVersion": AUTHORIZATION_REPORT_SCHEMA,
        "status": "passed",
        "published": False,
        "authorization": _authorization_payload(authorized),
        "formalIndex": {
            "path": str(authorized.index_path),
            "inputSha256": authorized.index_sha256,
            "inputByteLength": authorized.index_path.stat().st_size,
            "inputCounts": counts_before,
            "outputCounts": counts_after,
        },
        "verifiedReadyFrames": verified_frames,
        "terminalBaseCount": len(terminal_bases),
        "terminalBases": sorted(terminal_bases),
        "terminalPolicy": "only-explicit-bound-plan-terminal-evidence",
    }
    if api_repair_receipt is not None:
        report["apiRepair"] = api_repair_receipt
    return index, report


def _json_bytes(value: Any, *, pretty: bool = False) -> bytes:
    if pretty:
        text = json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    else:
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return text.encode("utf-8")


def _atomic_publish_pair(
    root: Path,
    index_path: Path,
    index_bytes: bytes,
    report_path: Path,
    report_bytes: bytes,
    input_index_fingerprint: dict[str, Any],
) -> None:
    pair_transaction.publish_pair(
        root=root,
        journal_path=root / "validation" / "reports" / TRANSACTION_PATH.name,
        first_path=report_path,
        first_payload=report_bytes,
        second_path=index_path,
        second_payload=index_bytes,
        transaction_name="post-publish-history-canonicalization",
        second_expected_current=input_index_fingerprint,
    )


def canonicalize(authorized: AuthorizedBoundPlan, *, apply: bool, report_path: Path) -> dict[str, Any]:
    expected_report = authorization_report_path(authorized.root)
    try:
        report_parent = Path(report_path).parent.resolve(strict=True)
        expected_parent = expected_report.parent.resolve(strict=True)
    except OSError as error:
        raise CanonicalizationError(f"canonical report parent is unavailable: {error}") from error
    if (
        report_parent != expected_parent
        or Path(report_path).name != expected_report.name
        or (Path(report_path).exists() and Path(report_path).is_symlink())
    ):
        raise CanonicalizationError("canonical report must use the fixed project authorization path")
    pair_transaction.recover_pair(
        root=authorized.root,
        journal_path=authorized.root / "validation" / "reports" / TRANSACTION_PATH.name,
        first_path=report_path,
        second_path=authorized.index_path,
    )
    input_index_fingerprint = pair_transaction.file_fingerprint(authorized.index_path)
    if input_index_fingerprint["sha256"] != authorized.index_sha256:
        raise CanonicalizationError("canonical index changed during transaction recovery; re-authorize and rerun")
    index, report = build_canonical_index(authorized)
    report["formalIndex"]["inputByteLength"] = input_index_fingerprint["byteLength"]
    index_bytes = _json_bytes(index)
    report["formalIndex"]["outputSha256"] = sha256_bytes(index_bytes)
    report["formalIndex"]["outputByteLength"] = len(index_bytes)
    if not apply:
        return report
    report["published"] = True
    report["generatedAt"] = datetime.now(timezone.utc).isoformat()
    report_bytes = _json_bytes(report, pretty=True)
    _atomic_publish_pair(
        authorized.root,
        authorized.index_path,
        index_bytes,
        report_path,
        report_bytes,
        input_index_fingerprint,
    )
    return report


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, default=ROOT)
    parser.add_argument("--index", type=Path)
    parser.add_argument("--apply-report", type=Path)
    parser.add_argument("--orchestration", type=Path)
    parser.add_argument("--state", type=Path)
    parser.add_argument("--bound-plan", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--derivation-lineage",
        type=Path,
        help="required when replaying authorization after the 129/774 derivation",
    )
    parser.add_argument("--apply", action="store_true")
    parser.add_argument(
        "--check-authorization",
        action="store_true",
        help="replay the already-published canonical authorization receipt without writing",
    )
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    root = args.project_root.resolve()
    index = args.index or root / "public" / "data" / "history" / "index.json"
    report_path = args.output or authorization_report_path(root)
    try:
        pair_transaction.recover_pair(
            root=root,
            journal_path=root / "validation" / "reports" / TRANSACTION_PATH.name,
            first_path=report_path,
            second_path=index,
        )
        if args.check_authorization:
            if args.apply:
                raise CanonicalizationError("--check-authorization cannot be combined with --apply")
            authorized = authorize_from_report(
                report_path,
                root=root,
                index_path=index,
                verify_staged_files=False,
                derivation_report_path=args.derivation_lineage,
                verify_derivation_files=True,
            )
            result = canonicalize(authorized, apply=False, report_path=report_path)
            result["authorizationReplayed"] = True
        else:
            missing = [
                name
                for name, value in (
                    ("--orchestration", args.orchestration),
                    ("--state", args.state),
                    ("--bound-plan", args.bound_plan),
                )
                if value is None
            ]
            if missing:
                raise CanonicalizationError("missing required authorization paths: " + ", ".join(missing))
            authorized = authorize_bound_plan(
                root=root,
                index_path=index,
                apply_report_path=args.apply_report or root / "validation" / "reports" / "full_history_bootstrap_apply.json",
                orchestration_path=args.orchestration,
                state_path=args.state,
                bound_plan_path=args.bound_plan,
                verify_staged_files=True,
            )
            result = canonicalize(authorized, apply=args.apply, report_path=report_path)
    except (
        OSError,
        ValueError,
        TypeError,
        BoundPlanAuthorizationError,
        CanonicalizationError,
        pair_transaction.PairTransactionError,
    ) as error:
        print(json.dumps({
            "schemaVersion": AUTHORIZATION_REPORT_SCHEMA,
            "status": "failed-closed",
            "published": False,
            "errorType": type(error).__name__,
            "error": str(error),
        }, ensure_ascii=False), file=__import__("sys").stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
