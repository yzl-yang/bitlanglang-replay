"""Create a SHA-bound, fully assessed candidate trade bundle.

Pipeline order (intentional): imported trades + final v1 index + bootstrap plan
-> this assessor -> classification -> final event/surface validators.  The
assessor is the only step allowed to replace the imported ``not_assessed``
market fields.  It streams every drawable frame, requires exact entry/exit
buckets on all six periods, and writes nothing unless the entire run passes.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import sys
import tempfile
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import asset_identity  # noqa: E402
import build_full_history_classification as classification_builder  # noqa: E402
import full_history_contract as contract  # noqa: E402
import formal_bound_plan  # noqa: E402
import validate_target4_data as candle_validator  # noqa: E402
import recoverable_pair_transaction as pair_transaction  # noqa: E402
import assessment_quality_exceptions as quality_exceptions  # noqa: E402


DEFAULT_TRADES = ROOT / "src" / "data" / "trades-all.json"
DEFAULT_INDEX = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_PUBLIC_ROOT = ROOT / "public"
DEFAULT_OUTPUT = ROOT / "validation" / "staging" / "trades-all.assessed.json"
DEFAULT_MANIFEST = ROOT / "validation" / "staging" / "trades-all.assessed.manifest.json"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "full_trade_assessment.json"
DEFAULT_QUALITY_EXCEPTIONS = quality_exceptions.DEFAULT_PATH
DEFAULT_BOUND_AUTHORIZATION = formal_bound_plan.authorization_report_path(ROOT)
DEFAULT_DERIVATION_LINEAGE = formal_bound_plan.derivation_lineage_path(ROOT)
ASSESSMENT_VERSION = contract.ASSESSMENT_VERSION
PRICE_UNIT_RATIO_THRESHOLD = 50.0
ALLOWED_ASSESSMENT_PATHS = frozenset({
    "marketStatus",
    "marketSource",
    "marketSymbol",
    "dataScopeStatus",
    "marketStatusReason",
    "relationship.market_status",
    "relationship.candle_relationship",
    "curatedRelationship.market_status",
    "curatedRelationship.candle_relationship",
})
DIRECT_ASSESSMENT_FIELDS = frozenset({
    "marketStatus",
    "marketSource",
    "marketSymbol",
    "dataScopeStatus",
    "marketStatusReason",
})
ALLOWED_INVALID_EVENT = {
    "canonicalKey": "full:3513",
    "side": "exit",
    "rawTime": "2023-10-00 27:00",
}


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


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


def _parse_event_seconds(value: Any) -> int | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return candle_validator.event_ms(value.strip()) // 1000
    except (TypeError, ValueError, OverflowError):
        return None


def _positive_price(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) and parsed > 0 else None


def _known_zero_price_exception(base: str, value: Any) -> bool:
    if base != "AIDOGE" or isinstance(value, bool):
        return False
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return False
    return math.isfinite(parsed) and parsed == 0


def _is_allowed_invalid(trade: dict[str, Any], side: str) -> bool:
    return (
        trade.get("canonicalKey") == ALLOWED_INVALID_EVENT["canonicalKey"]
        and side == ALLOWED_INVALID_EVENT["side"]
        and trade.get("exitTime") is None
        and trade.get("rawExitTime") == ALLOWED_INVALID_EVENT["rawTime"]
    )


def _relationship_with_market(record: Any, status: str) -> Any:
    if not isinstance(record, dict):
        return record
    result = copy.deepcopy(record)
    result["market_status"] = status
    result["candle_relationship"] = "available" if status == "available" else None
    return result


def _non_assessment_fingerprint(trade: dict[str, Any]) -> str:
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
    return contract.json_sha256(projection)


def _candidate_integrity_errors(
    source_payload: dict[str, Any],
    candidate_payload: dict[str, Any],
) -> list[str]:
    """Detect any mutation outside the narrow assessment allow-list."""

    errors: list[str] = []
    source_keys = set(source_payload)
    candidate_keys = set(candidate_payload)
    allowed_root_additions: set[str] = set()
    if source_keys != candidate_keys.difference(allowed_root_additions):
        errors.append("candidate root fields changed outside the assessment contract")
    for key in sorted(source_keys):
        if key in {"trades", "datasetManifest"}:
            continue
        if source_payload.get(key) != candidate_payload.get(key):
            errors.append(f"candidate root field changed: {key}")
    source_manifest = source_payload.get("datasetManifest")
    candidate_manifest = candidate_payload.get("datasetManifest")
    if isinstance(source_manifest, dict) and isinstance(candidate_manifest, dict):
        allowed_manifest_fields = {"marketDataScope", "dataScopeCounts", "marketStatusCounts", "assessment"}
        source_preserved = {key: value for key, value in source_manifest.items() if key not in allowed_manifest_fields}
        candidate_preserved = {key: value for key, value in candidate_manifest.items() if key not in allowed_manifest_fields}
        if source_preserved != candidate_preserved:
            errors.append("candidate datasetManifest changed outside assessment metadata")
    elif source_manifest != candidate_manifest:
        errors.append("candidate datasetManifest shape changed")
    source_trades = source_payload.get("trades")
    candidate_trades = candidate_payload.get("trades")
    if not isinstance(source_trades, list) or not isinstance(candidate_trades, list) or len(source_trades) != len(candidate_trades):
        errors.append("candidate trade cardinality changed")
        return errors
    for before, after in zip(source_trades, candidate_trades):
        if not isinstance(before, dict) or not isinstance(after, dict):
            errors.append("candidate trade shape changed")
            continue
        if _non_assessment_fingerprint(before) != _non_assessment_fingerprint(after):
            errors.append(f"{before.get('canonicalKey')}: a non-assessment/financial field changed")
    return errors


def _index_and_plan_contract(
    source_payload: Any,
    index_payload: Any,
    plan_payload: Any,
    *,
    source_sha256: str,
    index_sha256: str,
    plan_sha256: str,
    public_root: Path,
    evidence_root: Path,
    expected_trade_count: int,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], list[str]]:
    errors = contract.validate_source_trade_bundle(source_payload, expected_trade_count)
    for label, digest in (("source trades", source_sha256), ("index", index_sha256), ("bootstrap plan", plan_sha256)):
        if not _valid_sha(digest):
            errors.append(f"{label} SHA-256 is missing or invalid")
    trades = source_payload.get("trades") if isinstance(source_payload, dict) else []
    bases = {
        str(trade.get("baseSymbol") or "").upper()
        for trade in trades
        if isinstance(trade, dict) and str(trade.get("baseSymbol") or "").strip()
    }
    if not isinstance(plan_payload, dict) or plan_payload.get("schemaVersion") != contract.BOOTSTRAP_PLAN_VERSION:
        errors.append(f"bootstrap plan schemaVersion must be {contract.BOOTSTRAP_PLAN_VERSION}")
        actions: dict[str, dict[str, Any]] = {}
    else:
        plan_inputs = plan_payload.get("inputs")
        if not isinstance(plan_inputs, dict) or plan_inputs.get("tradesSha256") != source_sha256:
            errors.append("bootstrap plan does not bind the source trade bundle SHA-256")
        scope = plan_payload.get("scope")
        target_bases = scope.get("targetBases") if isinstance(scope, dict) else None
        if not isinstance(scope, dict) or scope.get("allWorkbookBases") != len(bases):
            errors.append("bootstrap plan allWorkbookBases does not match source trades")
        if (
            not isinstance(target_bases, list)
            or scope.get("targetBaseCount") != len(target_bases)
            or len(set(target_bases)) != len(target_bases)
        ):
            errors.append("bootstrap plan targetBases are invalid")
        raw_actions = plan_payload.get("actions")
        actions = {
            str(action.get("baseSymbol")): action
            for action in raw_actions
            if isinstance(action, dict) and isinstance(action.get("baseSymbol"), str)
        } if isinstance(raw_actions, list) else {}
        if (
            not isinstance(raw_actions, list)
            or len(actions) != len(raw_actions)
            or set(actions) != set(target_bases or [])
            or any(action.get("status") not in {"ready", "unresolved"} for action in actions.values())
        ):
            errors.append("bootstrap plan actions do not exactly cover targetBases")

    if not isinstance(index_payload, dict) or index_payload.get("version") != "history-v1":
        errors.append("final history index version must be history-v1")
        index_symbols: dict[str, dict[str, Any]] = {}
    else:
        raw_symbols = index_payload.get("symbols")
        index_symbols = raw_symbols if isinstance(raw_symbols, dict) else {}
        if not isinstance(raw_symbols, dict):
            errors.append("final history index symbols is not an object")
        if tuple(index_payload.get("timeframes") or ()) != contract.TIMEFRAMES:
            errors.append("final history index does not declare the exact six periods")
        if index_payload.get("symbolCount") != len(index_symbols):
            errors.append("final history index symbolCount does not match symbols")

    unavailable: set[str] = set()
    for base, action in actions.items():
        if action.get("status") == "unresolved":
            evidence = classification_builder.unavailable_evidence_from_action(action, evidence_root)
            if not evidence:
                errors.append(f"{base}: unresolved action lacks permitted replayable unavailability evidence")
            else:
                unavailable.add(base)
    expected_index = bases.difference(unavailable)
    if set(index_symbols) != expected_index:
        missing = sorted(expected_index.difference(index_symbols))
        extra = sorted(set(index_symbols).difference(expected_index))
        if missing:
            errors.append("final history index is missing drawable bases: " + ", ".join(missing))
        if extra:
            errors.append("final history index contains unavailable/out-of-dataset bases: " + ", ".join(extra))

    classifications: dict[str, dict[str, Any]] = {}
    for base in sorted(bases):
        if base in unavailable:
            classifications[base] = {
                "status": "unavailable",
                "evidence": classification_builder.unavailable_evidence_from_action(actions[base], evidence_root),
            }
            continue
        symbol = index_symbols.get(base)
        frames = symbol.get("timeframes") if isinstance(symbol, dict) else None
        if not isinstance(frames, dict) or set(frames) != set(contract.TIMEFRAMES):
            errors.append(f"{base}: drawable base lacks exact six-period frame set")
            continue
        base_errors: list[str] = []
        for timeframe in contract.TIMEFRAMES:
            base_errors.extend(
                classification_builder._frame_contract_errors(base, timeframe, frames.get(timeframe), public_root)
            )
        action = actions.get(base)
        if isinstance(action, dict):
            if action.get("status") != "ready":
                base_errors.append(f"{base}: action is neither ready nor terminal-unavailable")
            elif isinstance(frames.get("1m"), dict):
                base_errors.extend(
                    classification_builder._ready_action_errors(action, frames["1m"], plan_sha256, public_root)
                )
        if base_errors:
            errors.extend(base_errors)
            continue
        history_sha = contract.history_contract_sha256(symbol)
        if history_sha is None:
            errors.append(f"{base}: history frame contract cannot be hashed")
            continue
        classifications[base] = {
            "status": "drawable",
            "historyContractSha256": history_sha,
            "evidence": [],
        }
    if set(classifications) != bases:
        errors.append("derived base classification does not cover every source base")
    return classifications, actions, errors


def assess_dataset(
    source_payload: Any,
    index_payload: Any,
    plan_payload: Any,
    public_root: Path,
    evidence_root: Path,
    *,
    source_sha256: str,
    index_sha256: str,
    plan_sha256: str,
    expected_trade_count: int = contract.EXPECTED_FULL_TRADE_COUNT,
    expected_source_sha256: str | None = None,
    expected_index_sha256: str | None = None,
    expected_plan_sha256: str | None = None,
    quality_exception_manifest: dict[str, Any] | None = None,
    quality_exception_sha256: str | None = None,
) -> dict[str, Any]:
    """Assess all events and return an in-memory candidate only on success."""

    classifications, actions, errors = _index_and_plan_contract(
        source_payload,
        index_payload,
        plan_payload,
        source_sha256=source_sha256,
        index_sha256=index_sha256,
        plan_sha256=plan_sha256,
        public_root=public_root,
        evidence_root=evidence_root,
        expected_trade_count=expected_trade_count,
    )
    if quality_exception_manifest is not None:
        errors.extend(
            quality_exceptions.validate_manifest(
                quality_exception_manifest,
                source_payload=source_payload,
                source_sha256=source_sha256,
                index_sha256=index_sha256,
                plan_sha256=plan_sha256,
            )
        )
        if not quality_exception_sha256 or not quality_exceptions._valid_sha(quality_exception_sha256):
            errors.append("quality exception manifest SHA-256 is missing or invalid")
    for label, expected, actual in (
        ("source trades", expected_source_sha256, source_sha256),
        ("index", expected_index_sha256, index_sha256),
        ("bootstrap plan", expected_plan_sha256, plan_sha256),
    ):
        if expected is not None and expected != actual:
            errors.append(f"stale {label} SHA-256: expected {expected}, got {actual}")

    source_trades = source_payload.get("trades") if isinstance(source_payload, dict) else None
    if not isinstance(source_trades, list):
        source_trades = []
    candidate = copy.deepcopy(source_payload) if isinstance(source_payload, dict) else None
    candidate_trades = candidate.get("trades") if isinstance(candidate, dict) else None
    if not isinstance(candidate_trades, list):
        errors.append("candidate has no trades array")
        candidate_trades = []

    # Requests are grouped so each large history file is streamed exactly once.
    requests: dict[tuple[str, str], dict[int, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    trade_results: dict[str, dict[str, Any]] = {}
    invalid_event_count = 0
    negative_duration_keys: list[str] = []
    zero_price_keys: set[str] = set()
    seen: set[str] = set()
    for position, trade in enumerate(source_trades):
        if not isinstance(trade, dict):
            continue
        canonical = trade.get("canonicalKey")
        row_id = trade.get("sourceRowId")
        if canonical != f"full:{row_id}" or canonical in seen:
            errors.append(f"trade at position {position} has duplicate/invalid canonical identity")
            continue
        seen.add(canonical)
        base = str(trade.get("baseSymbol") or "").upper()
        base_status = classifications.get(base, {}).get("status")
        duration = trade.get("durationMinutes")
        entry_seconds_for_order = _parse_event_seconds(trade.get("entryTime"))
        exit_seconds_for_order = _parse_event_seconds(trade.get("exitTime"))
        negative_duration = (
            isinstance(duration, (int, float))
            and not isinstance(duration, bool)
            and duration < 0
        ) or (
            entry_seconds_for_order is not None
            and exit_seconds_for_order is not None
            and exit_seconds_for_order < entry_seconds_for_order
        )
        if negative_duration:
            negative_duration_keys.append(canonical)
        result = {
            "canonicalKey": canonical,
            "baseSymbol": base,
            "baseStatus": base_status,
            "negativeDuration": negative_duration,
            "eventsAssessedIndependently": True,
            "events": {},
        }
        trade_results[canonical] = result
        for side, time_field, raw_field, price_field in (
            ("entry", "entryTime", "rawEntryTime", "entryPrice"),
            ("exit", "exitTime", "rawExitTime", "exitPrice"),
        ):
            event_seconds = _parse_event_seconds(trade.get(time_field))
            allowed_invalid = _is_allowed_invalid(trade, side)
            event = {
                "side": side,
                "eventTime": trade.get(time_field),
                "rawTime": trade.get(raw_field),
                "timeframes": {},
            }
            result["events"][side] = event
            if event_seconds is None:
                invalid_event_count += 1
                for timeframe in contract.TIMEFRAMES:
                    event["timeframes"][timeframe] = {
                        "status": "invalid_time_preserved" if allowed_invalid else "invalid_time",
                        "accepted": allowed_invalid,
                        "reason": (
                            "preserved invalid source exit time for full:3513"
                            if allowed_invalid else "event time is missing or invalid"
                        ),
                    }
                if not allowed_invalid:
                    errors.append(f"{canonical}:{side}: unexpected invalid event time")
                continue
            if base_status == "unavailable":
                for timeframe in contract.TIMEFRAMES:
                    event["timeframes"][timeframe] = {
                        "status": "base_unavailable",
                        "accepted": True,
                        "reason": "base has strict terminal-unavailability evidence",
                    }
                continue
            if base_status != "drawable":
                for timeframe in contract.TIMEFRAMES:
                    event["timeframes"][timeframe] = {
                        "status": "classification_error",
                        "accepted": False,
                        "reason": "base has no valid derived classification",
                    }
                continue
            raw_price = trade.get(price_field)
            price = _positive_price(raw_price)
            allow_zero_price_skip = _known_zero_price_exception(base, raw_price)
            if allow_zero_price_skip:
                zero_price_keys.add(canonical)
            for timeframe in contract.TIMEFRAMES:
                interval = candle_validator.INTERVAL_MS[timeframe] // 1000
                bucket = event_seconds - event_seconds % interval
                item = {
                    "canonicalKey": canonical,
                    "side": side,
                    "timeframe": timeframe,
                    "status": "pending",
                    "accepted": False,
                    "expectedCandle": candle_validator.iso_seconds(bucket),
                    "priceUnitCheck": (
                        "skipped_known_aidoge_zero_price"
                        if allow_zero_price_skip
                        else ("invalid_trade_price" if price is None else "pending")
                    ),
                    "_price": price,
                    "_allowZeroPriceSkip": allow_zero_price_skip,
                }
                event["timeframes"][timeframe] = item
                requests[(base, timeframe)][bucket].append(item)

    frame_reports: list[dict[str, Any]] = []
    index_symbols = index_payload.get("symbols") if isinstance(index_payload, dict) else {}
    if not isinstance(index_symbols, dict):
        index_symbols = {}
    for (base, timeframe), by_bucket in sorted(requests.items()):
        symbol = index_symbols.get(base)
        frames = symbol.get("timeframes") if isinstance(symbol, dict) else None
        frame = frames.get(timeframe) if isinstance(frames, dict) else None
        pending = [item for items in by_bucket.values() for item in items]
        issues: list[str] = []
        if not isinstance(frame, dict):
            issues.append("missing indexed timeframe frame")
            strict: dict[str, Any] = {"status": "failed"}
            matched: dict[int, dict[str, float]] = {}
        else:
            path = contract.resolve_public_file(public_root, frame.get("file"))
            count = frame.get("count")
            manifest_count = count if isinstance(count, int) and not isinstance(count, bool) and count > 0 else -1
            strict, matched = candle_validator.validate_candle_file(
                path,
                timeframe,
                manifest_count,
                set(by_bucket),
                frame.get("coverageAudit") if isinstance(frame.get("coverageAudit"), dict) else None,
                frame.get("sourceSegments"),
                fast_json=True,
            )
            if not contract.valid_history_file_url(base, timeframe, frame.get("file")):
                issues.append("frame file is non-canonical")
            if strict.get("status") != "passed":
                issues.append("strict streamed frame validation failed")
            if strict.get("first") != frame.get("start") or strict.get("last") != frame.get("end"):
                issues.append("manifest range differs from real candles")
            expected_factor = asset_identity.candidate_price_factor(base, frame.get("marketSymbol"))
            try:
                actual_factor = float(frame.get("priceFactor"))
            except (TypeError, ValueError, OverflowError):
                actual_factor = -1
            if expected_factor is None or not math.isclose(actual_factor, expected_factor, rel_tol=0, abs_tol=1e-12):
                issues.append("frame identity/price factor violates registry")
        frame_reports.append({
            "baseSymbol": base,
            "timeframe": timeframe,
            "status": "passed" if not issues else "failed",
            "requestedBucketCount": len(by_bucket),
            "matchedBucketCount": len(matched),
            "issues": issues,
            "fileValidation": strict,
        })
        if issues:
            for item in pending:
                item.update(status="frame_error", accepted=False, reason="; ".join(issues))
            continue
        first = candle_validator.parse_iso_seconds(strict.get("first"))
        last = candle_validator.parse_iso_seconds(strict.get("last"))
        for bucket, items in by_bucket.items():
            candle = matched.get(bucket)
            for item in items:
                if candle is None:
                    reviewed = quality_exceptions.exception_for_event(
                        quality_exception_manifest,
                        str(item.get("canonicalKey")),
                        str(item.get("side")),
                        timeframe,
                    )
                    if (
                        isinstance(reviewed, dict)
                        and reviewed.get("kind") == "reviewed_history_gap"
                        and item.get("expectedCandle") == (reviewed.get("events") or [{}])[0].get("expectedCandle")
                    ):
                        item.update(
                            status="reviewed_gap",
                            accepted=True,
                            reason=reviewed.get("reason"),
                            qualityExceptionId=reviewed.get("exceptionId"),
                            evidenceRef=f"quality-exception:{reviewed.get('exceptionId')}",
                        )
                        continue
                    if first is not None and bucket < first:
                        reason = "event predates the first real candle"
                        status = "out_of_range_before"
                    elif last is not None and bucket > last:
                        reason = "event follows the last real candle"
                        status = "out_of_range_after"
                    else:
                        reason = "exact event bucket is absent inside the frame envelope"
                        status = "missing_candle"
                    item.update(status=status, accepted=False, reason=reason)
                    continue
                price = item.pop("_price", None)
                allow_zero_price_skip = item.pop("_allowZeroPriceSkip", False)
                low = float(candle["low"])
                high = float(candle["high"])
                if price is None and allow_zero_price_skip:
                    # AIDOGE's six zero workbook prices are unusable for unit
                    # comparison, but do not erase valid time/candle evidence.
                    item.update(status="exact", accepted=True, candleLow=low, candleHigh=high)
                elif price is None:
                    item.update(
                        status="invalid_trade_price",
                        accepted=False,
                        reason="trade price is non-positive or invalid outside the known AIDOGE zero-price exception",
                        candleLow=low,
                        candleHigh=high,
                    )
                elif max(price / high, low / price) >= PRICE_UNIT_RATIO_THRESHOLD:
                    reviewed = quality_exceptions.exception_for_event(
                        quality_exception_manifest,
                        str(item.get("canonicalKey")),
                        str(item.get("side")),
                        timeframe,
                    )
                    evidence = None
                    if isinstance(reviewed, dict):
                        evidence = next(
                            (
                                row
                                for row in reviewed.get("events", ())
                                if isinstance(row, dict)
                                and row.get("side") == item.get("side")
                                and row.get("timeframe") == timeframe
                            ),
                            None,
                        )
                    if (
                        isinstance(reviewed, dict)
                        and reviewed.get("kind") == "price_unit_warning"
                        and isinstance(evidence, dict)
                        and evidence.get("expectedCandle") == item.get("expectedCandle")
                        and math.isclose(float(evidence.get("candleLow")), low, rel_tol=0, abs_tol=1e-12)
                        and math.isclose(float(evidence.get("candleHigh")), high, rel_tol=0, abs_tol=1e-12)
                        and math.isclose(float(evidence.get("ratio")), max(price / high, low / price), rel_tol=0, abs_tol=1e-9)
                    ):
                        item.update(
                            status="reviewed_price_unit_error",
                            accepted=True,
                            reason=reviewed.get("reason"),
                            priceUnitCheck="reviewed_warning",
                            qualityExceptionId=reviewed.get("exceptionId"),
                            evidenceRef=f"quality-exception:{reviewed.get('exceptionId')}",
                            candleLow=low,
                            candleHigh=high,
                        )
                    else:
                        item.update(
                            status="price_unit_error",
                            accepted=False,
                            reason="trade price and matched candle use incompatible units",
                            priceUnitCheck="failed",
                            candleLow=low,
                            candleHigh=high,
                        )
                else:
                    item.update(
                        status="exact",
                        accepted=True,
                        priceUnitCheck="passed",
                        candleLow=low,
                        candleHigh=high,
                    )

    status_counts: Counter[str] = Counter()
    trade_status_counts: Counter[str] = Counter()
    for original, assessed in zip(source_trades, candidate_trades):
        if not isinstance(original, dict) or not isinstance(assessed, dict):
            continue
        canonical = str(original.get("canonicalKey"))
        result = trade_results.get(canonical)
        if not isinstance(result, dict):
            errors.append(f"{canonical}: no event assessment result")
            continue
        base_record = classifications.get(str(original.get("baseSymbol") or "").upper(), {})
        items = [
            item
            for event in result["events"].values()
            for item in event["timeframes"].values()
        ]
        for item in items:
            item.pop("_price", None)
            item.pop("_allowZeroPriceSkip", None)
            status_counts[str(item.get("status"))] += 1
        all_events_accepted = bool(items) and all(item.get("accepted") is True for item in items)
        reviewed_exception_ids = sorted(
            {
                str(item.get("qualityExceptionId"))
                for item in items
                if isinstance(item.get("qualityExceptionId"), str)
            }
        )
        has_reviewed_quality_exception = bool(reviewed_exception_ids)
        invalid_preserved = _is_allowed_invalid(original, "exit")
        available = (
            base_record.get("status") == "drawable"
            and all_events_accepted
            and not invalid_preserved
            and not has_reviewed_quality_exception
        )
        if base_record.get("status") == "unavailable":
            action = actions.get(str(original.get("baseSymbol") or "").upper(), {})
            reason_code = str(action.get("blockedReason") or "terminal_market_unavailable")
            reason = f"base_unavailable:{reason_code}"
            scope = "full_history_unavailable"
        elif invalid_preserved:
            reason = "invalid_exit_time_preserved_full_3513"
            scope = "full_history_unavailable"
        elif has_reviewed_quality_exception:
            reason = "reviewed_quality_exception:" + ",".join(reviewed_exception_ids)
            scope = "full_history_unavailable"
        elif all_events_accepted:
            reason = None
            scope = "full_history_validated"
        else:
            rejected = sorted({str(item.get("status")) for item in items if item.get("accepted") is not True})
            reason = "event_validation_failed:" + ",".join(rejected)
            scope = "full_history_unavailable"
            # Missing candles and price-unit failures are data defects, not
            # evidence of market unavailability.  Fail the entire build.
            errors.append(f"{canonical}: required event checks failed ({', '.join(rejected)})")
        market_status = "available" if available else "unavailable"
        frame_1m = (
            index_symbols.get(str(original.get("baseSymbol") or "").upper(), {})
            .get("timeframes", {})
            .get("1m")
        )
        assessed["marketStatus"] = market_status
        assessed["dataScopeStatus"] = scope
        assessed["marketStatusReason"] = reason
        assessed["marketSource"] = frame_1m.get("source") if available and isinstance(frame_1m, dict) else None
        assessed["marketSymbol"] = frame_1m.get("marketSymbol") if available and isinstance(frame_1m, dict) else None
        assessed["relationship"] = _relationship_with_market(assessed.get("relationship"), market_status)
        assessed["curatedRelationship"] = _relationship_with_market(assessed.get("curatedRelationship"), market_status)
        trade_status_counts[market_status] += 1
    expected_event_count = len(source_trades) * 2 * len(contract.TIMEFRAMES)
    actual_event_count = sum(status_counts.values())
    if actual_event_count != expected_event_count:
        errors.append(f"event cardinality mismatch: expected {expected_event_count}, got {actual_event_count}")

    curated_source = [trade for trade in source_trades if isinstance(trade, dict) and trade.get("curated5PctId") is not None]
    curated_candidate = [trade for trade in candidate_trades if isinstance(trade, dict) and trade.get("curated5PctId") is not None]
    source_mapping = sorted((trade.get("curated5PctId"), trade.get("canonicalKey")) for trade in curated_source)
    candidate_mapping = sorted((trade.get("curated5PctId"), trade.get("canonicalKey")) for trade in curated_candidate)
    expected_curated_count = source_payload.get("curated5PctCount") if isinstance(source_payload, dict) else None
    source_curated_ids = [item[0] for item in source_mapping]
    source_manifest = source_payload.get("datasetManifest") if isinstance(source_payload, dict) else None
    manifest_curated_count = source_manifest.get("curated5PctCount") if isinstance(source_manifest, dict) else None
    valid_curated_ids = (
        isinstance(expected_curated_count, int)
        and not isinstance(expected_curated_count, bool)
        and expected_curated_count >= 0
        and source_curated_ids == list(range(1, expected_curated_count + 1))
    )
    if (
        len(curated_source) != expected_curated_count
        or manifest_curated_count != expected_curated_count
        or not valid_curated_ids
        or source_mapping != candidate_mapping
    ):
        errors.append("curated membership/mapping changed or does not match curated5PctCount")
    old_curated = Counter(str(trade.get("marketStatus")) for trade in curated_source)
    new_curated = Counter(str(trade.get("marketStatus")) for trade in curated_candidate)
    curated_changes = [
        {
            "canonicalKey": before.get("canonicalKey"),
            "curated5PctId": before.get("curated5PctId"),
            "baseSymbol": before.get("baseSymbol"),
            "from": before.get("marketStatus"),
            "to": after.get("marketStatus"),
            "reason": after.get("marketStatusReason"),
            "eventEvidence": trade_results.get(str(before.get("canonicalKey")), {}).get("events"),
            "baseEvidence": classifications.get(str(before.get("baseSymbol") or "").upper()),
        }
        for before, after in zip(source_trades, candidate_trades)
        if isinstance(before, dict)
        and isinstance(after, dict)
        and before.get("curated5PctId") is not None
        and before.get("marketStatus") != after.get("marketStatus")
    ]

    manifest = None
    if isinstance(candidate, dict):
        dataset_manifest = candidate.get("datasetManifest")
        if not isinstance(dataset_manifest, dict):
            errors.append("candidate datasetManifest is missing")
        else:
            dataset_manifest["marketDataScope"] = "all trades assessed against the SHA-bound final six-period history surface"
            dataset_manifest["dataScopeCounts"] = dict(sorted(Counter(
                str(trade.get("dataScopeStatus")) for trade in candidate_trades if isinstance(trade, dict)
            ).items()))
            dataset_manifest["marketStatusCounts"] = dict(sorted(trade_status_counts.items()))
            dataset_manifest["assessment"] = {
                "schemaVersion": ASSESSMENT_VERSION,
                "sourceTradesSha256": source_sha256,
                "indexSha256": index_sha256,
                "bootstrapPlanSha256": plan_sha256,
                "requiredTimeframes": list(contract.TIMEFRAMES),
                "requiredEventCount": expected_event_count,
                "eventStatusCounts": dict(sorted(status_counts.items())),
                "negativeDurationPolicy": "entry and exit are assessed independently; chronological reversal does not block drawing",
                "negativeDurationTradeCount": len(negative_duration_keys),
                "zeroPricePolicy": "only known AIDOGE zero prices skip trade-price unit comparison; exact time-bucket candles remain mandatory",
                "zeroPriceTradeCount": len(zero_price_keys),
                "preservedInvalidEvent": ALLOWED_INVALID_EVENT,
                "curatedMembershipCount": len(candidate_mapping),
                "curatedMappingSha256": contract.json_sha256(candidate_mapping),
                "curatedMarketStatusBefore": dict(sorted(old_curated.items())),
                "curatedMarketStatusAfter": dict(sorted(new_curated.items())),
                "curatedStatusChanges": curated_changes,
                "qualityExceptionManifestSha256": quality_exception_sha256,
                "qualityExceptionCount": len(quality_exception_manifest.get("exceptions", ())) if isinstance(quality_exception_manifest, dict) else 0,
                "qualityExceptionIds": sorted(
                    str(item.get("exceptionId"))
                    for item in quality_exception_manifest.get("exceptions", ())
                    if isinstance(item, dict)
                ) if isinstance(quality_exception_manifest, dict) else [],
            }
        errors.extend(_candidate_integrity_errors(source_payload, candidate))
        if not errors:
            output_sha = contract.json_sha256(candidate)
            manifest = {
                "schemaVersion": ASSESSMENT_VERSION,
                "status": "complete",
                "generatedAt": datetime.now(timezone.utc).isoformat(),
                "inputs": {
                    "sourceTradesSha256": source_sha256,
                    "indexSha256": index_sha256,
                    "bootstrapPlanSha256": plan_sha256,
                },
                "outputJsonSha256": output_sha,
                "tradeCount": len(candidate_trades),
                "allowedChangedTradePaths": sorted(ALLOWED_ASSESSMENT_PATHS),
                "eventStatusCounts": dict(sorted(status_counts.items())),
                "tradeMarketStatusCounts": dict(sorted(trade_status_counts.items())),
                "curatedRegression": {
                    "membershipCount": len(candidate_mapping),
                    "mappingSha256": contract.json_sha256(candidate_mapping),
                    "before": dict(sorted(old_curated.items())),
                    "after": dict(sorted(new_curated.items())),
                    "changes": curated_changes,
                },
            }

    return {
        "schemaVersion": ASSESSMENT_VERSION,
        "status": "passed" if not errors and candidate is not None and manifest is not None else "failed",
        "inputs": {
            "sourceTradesSha256": source_sha256,
            "indexSha256": index_sha256,
            "bootstrapPlanSha256": plan_sha256,
        },
        "tradeCount": len(source_trades),
        "expectedEventCount": expected_event_count,
        "assessedEventCount": actual_event_count,
        "eventStatusCounts": dict(sorted(status_counts.items())),
        "marketStatusCounts": dict(sorted(trade_status_counts.items())),
        "negativeDurationCanonicalKeys": negative_duration_keys,
        "zeroPriceCanonicalKeys": sorted(zero_price_keys),
        "invalidEventCount": invalid_event_count,
        "curatedRegression": manifest.get("curatedRegression") if isinstance(manifest, dict) else {
            "membershipCount": len(candidate_mapping),
            "before": dict(sorted(old_curated.items())),
            "after": dict(sorted(new_curated.items())),
        },
        "errorCount": len(errors),
        "errors": errors,
        "qualityExceptions": {
            "sha256": quality_exception_sha256,
            "count": len(quality_exception_manifest.get("exceptions", ())) if isinstance(quality_exception_manifest, dict) else 0,
            "ids": sorted(
                str(item.get("exceptionId"))
                for item in quality_exception_manifest.get("exceptions", ())
                if isinstance(item, dict)
            ) if isinstance(quality_exception_manifest, dict) else [],
        },
        "frames": frame_reports,
        "trades": trade_results,
        "candidate": candidate if not errors else None,
        "manifest": manifest if not errors else None,
    }


def assess_from_paths(
    *,
    trades_path: Path,
    index_path: Path,
    plan_path: Path,
    public_root: Path,
    evidence_root: Path,
    expected_trade_count: int = contract.EXPECTED_FULL_TRADE_COUNT,
    expected_source_sha256: str | None = None,
    expected_index_sha256: str | None = None,
    expected_plan_sha256: str | None = None,
    quality_exceptions_path: Path | None = None,
) -> dict[str, Any]:
    missing = [path for path in (trades_path, index_path, plan_path) if not path.is_file()]
    if missing:
        return {
            "schemaVersion": ASSESSMENT_VERSION,
            "status": "failed",
            "errorCount": len(missing),
            "errors": [f"required input is missing: {path}" for path in missing],
            "candidate": None,
            "manifest": None,
            "frames": [],
            "trades": {},
        }
    try:
        source_payload = read_json(trades_path)
        index_payload = read_json(index_path)
        plan_payload = read_json(plan_path)
        exception_manifest = None
        exception_sha256 = None
        exception_errors: list[str] = []
        if quality_exceptions_path is not None:
            exception_manifest, exception_errors, exception_sha256 = quality_exceptions.load_manifest(
                quality_exceptions_path,
                source_payload=source_payload,
                source_sha256=contract.sha256_file(trades_path),
                index_sha256=contract.sha256_file(index_path),
                plan_sha256=contract.sha256_file(plan_path),
            )
            if exception_errors:
                return {
                    "schemaVersion": ASSESSMENT_VERSION,
                    "status": "failed",
                    "errorCount": len(exception_errors),
                    "errors": exception_errors,
                    "candidate": None,
                    "manifest": None,
                    "frames": [],
                    "trades": {},
                    "qualityExceptions": {"sha256": exception_sha256, "count": 0, "ids": []},
                }
        return assess_dataset(
            source_payload,
            index_payload,
            plan_payload,
            public_root,
            evidence_root,
            source_sha256=contract.sha256_file(trades_path),
            index_sha256=contract.sha256_file(index_path),
            plan_sha256=contract.sha256_file(plan_path),
            expected_trade_count=expected_trade_count,
            expected_source_sha256=expected_source_sha256,
            expected_index_sha256=expected_index_sha256,
            expected_plan_sha256=expected_plan_sha256,
            quality_exception_manifest=exception_manifest,
            quality_exception_sha256=exception_sha256,
        )
    except (OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError) as error:
        return {
            "schemaVersion": ASSESSMENT_VERSION,
            "status": "failed",
            "errorCount": 1,
            "errors": [f"assessment input/validation error: {error}"],
            "candidate": None,
            "manifest": None,
            "frames": [],
            "trades": {},
        }


def write_outputs_if_passed(
    result: dict[str, Any],
    output_path: Path,
    manifest_path: Path,
    *,
    root: Path | None = None,
) -> bool:
    """Publish output+manifest as a recoverable pair only after a full pass."""

    transaction_root = (root or Path(os.path.commonpath([
        str(output_path.resolve()), str(manifest_path.resolve())
    ]))).resolve()
    if transaction_root.is_file():
        transaction_root = transaction_root.parent
    while not transaction_root.exists() and transaction_root != transaction_root.parent:
        transaction_root = transaction_root.parent
    pair_transaction.ensure_confined_parent(
        transaction_root, output_path, "assessment output target"
    )
    pair_transaction.ensure_confined_parent(
        transaction_root, manifest_path, "assessment manifest target"
    )
    journal_path = manifest_path.parent / ".full-trade-assessment.transaction.json"
    pair_transaction.recover_pair(
        root=transaction_root,
        journal_path=journal_path,
        first_path=manifest_path,
        second_path=output_path,
    )
    candidate = result.get("candidate")
    manifest = copy.deepcopy(result.get("manifest"))
    if result.get("status") != "passed" or not isinstance(candidate, dict) or not isinstance(manifest, dict):
        return False
    output_payload = (json.dumps(candidate, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")
    manifest["output"] = str(output_path.resolve())
    manifest["outputSha256"] = hashlib.sha256(output_payload).hexdigest()
    manifest["outputByteLength"] = len(output_payload)
    manifest_payload = (json.dumps(manifest, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")
    pair_transaction.publish_pair(
        root=transaction_root,
        journal_path=journal_path,
        first_path=manifest_path,
        first_payload=manifest_payload,
        second_path=output_path,
        second_payload=output_payload,
        transaction_name="full-trade-assessment-output-manifest",
    )
    return True


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", type=Path, default=DEFAULT_TRADES)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--bootstrap-plan", type=Path)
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
    parser.add_argument("--public-root", type=Path, default=DEFAULT_PUBLIC_ROOT)
    parser.add_argument("--evidence-root", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--quality-exceptions", type=Path, default=DEFAULT_QUALITY_EXCEPTIONS)
    parser.add_argument("--expect-source-sha256")
    parser.add_argument("--expect-index-sha256")
    parser.add_argument("--expect-plan-sha256")
    return parser.parse_args(argv)


def _validate_cli_output_paths(output: Path, manifest: Path, report: Path) -> None:
    """Constrain the three assessment publications to their fixed project paths."""

    expected = (
        (output, DEFAULT_OUTPUT, "assessment candidate"),
        (manifest, DEFAULT_MANIFEST, "assessment manifest"),
        (report, DEFAULT_REPORT, "assessment report"),
    )
    for supplied, fixed, label in expected:
        pair_transaction.ensure_confined_parent(ROOT, supplied, label)
        try:
            supplied_parent = supplied.parent.resolve(strict=True)
            fixed_parent = fixed.parent.resolve(strict=True)
        except OSError as error:
            raise ValueError(f"{label} parent is unavailable: {error}") from error
        if supplied_parent != fixed_parent or supplied.name != fixed.name:
            raise ValueError(f"{label} must use the fixed project path {fixed}")
        if supplied.is_symlink() or (supplied.exists() and not supplied.is_file()):
            raise ValueError(f"{label} is not a regular non-reparse target")


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        _validate_cli_output_paths(args.output, args.manifest, args.report)
    except (OSError, ValueError, pair_transaction.PairTransactionError) as error:
        failed = {
            "schemaVersion": ASSESSMENT_VERSION,
            "status": "failed",
            "published": False,
            "errorCount": 1,
            "errors": [f"assessment output path authorization failed: {error}"],
        }
        print(json.dumps(failed, ensure_ascii=False))
        return 1
    try:
        authorized = formal_bound_plan.authorize_from_report(
            args.bound_authorization,
            root=ROOT,
            index_path=args.index,
            verify_staged_files=False,
            derivation_report_path=args.derivation_lineage,
            verify_derivation_files=True,
        )
        if args.bootstrap_plan is not None and args.bootstrap_plan.resolve(strict=True) != authorized.bound_plan_path:
            raise formal_bound_plan.BoundPlanAuthorizationError(
                "--bootstrap-plan is not the plan authorized by the formal apply receipt"
            )
        if args.expect_plan_sha256 is not None and args.expect_plan_sha256.lower() != authorized.bound_plan_sha256:
            raise formal_bound_plan.BoundPlanAuthorizationError(
                "--expect-plan-sha256 does not match the authorized bound plan"
            )
    except (OSError, ValueError, formal_bound_plan.BoundPlanAuthorizationError) as error:
        report = {
            "schemaVersion": ASSESSMENT_VERSION,
            "status": "failed",
            "published": False,
            "errorCount": 1,
            "errors": [f"bound-plan authorization failed: {error}"],
        }
        _atomic_write_json(args.report, report)
        print(json.dumps(report, ensure_ascii=False))
        return 1
    result = assess_from_paths(
        trades_path=args.trades,
        index_path=args.index,
        plan_path=authorized.bound_plan_path,
        public_root=args.public_root,
        evidence_root=args.evidence_root,
        expected_source_sha256=args.expect_source_sha256,
        expected_index_sha256=args.expect_index_sha256,
        expected_plan_sha256=authorized.bound_plan_sha256,
        quality_exceptions_path=args.quality_exceptions,
    )
    try:
        published = write_outputs_if_passed(result, args.output, args.manifest, root=ROOT)
    except (OSError, ValueError, TypeError, pair_transaction.PairTransactionError) as error:
        published = False
        result = {
            "schemaVersion": ASSESSMENT_VERSION,
            "status": "failed",
            "errorCount": 1,
            "errors": [f"assessment output transaction failed: {error}"],
        }
    report = {key: value for key, value in result.items() if key not in {"candidate", "manifest", "frames", "trades"}}
    report["published"] = published
    if published:
        report["output"] = str(args.output.resolve())
        report["outputSha256"] = contract.sha256_file(args.output)
        report["manifest"] = str(args.manifest.resolve())
        report["manifestSha256"] = contract.sha256_file(args.manifest)
    _atomic_write_json(args.report, report)
    print(json.dumps(report, ensure_ascii=False))
    return 0 if published else 1


if __name__ == "__main__":
    raise SystemExit(main())
