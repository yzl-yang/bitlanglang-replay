"""Hard gate for every full-dataset trade event on all six history periods."""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import asset_identity  # noqa: E402
import full_history_contract as contract  # noqa: E402
import validate_target4_data as candle_validator  # noqa: E402
import assessment_quality_exceptions as quality_exception_contract  # noqa: E402


DEFAULT_TRADES = ROOT / "validation" / "staging" / "trades-all.assessed.json"
DEFAULT_CLASSIFICATION = ROOT / "validation" / "reports" / "full_history_classification.json"
DEFAULT_BOOTSTRAP_PLAN = ROOT / "validation" / "reports" / "full_history_bootstrap_plan.json"
DEFAULT_INDEX = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_PUBLIC_ROOT = ROOT / "public"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "full_trade_event_validation.json"
DEFAULT_QUALITY_EXCEPTIONS = quality_exception_contract.DEFAULT_PATH
ALLOWED_INVALID_EVENT = {
    "canonicalKey": "full:3513",
    "event": "exit",
    "rawTime": "2023-10-00 27:00",
}
PRICE_UNIT_RATIO_THRESHOLD = 50.0


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _finite_positive(value: Any) -> float | None:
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


def _parse_event_time(value: Any) -> int | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return candle_validator.event_ms(value.strip()) // 1000
    except (TypeError, ValueError, OverflowError):
        return None


def _allowed_invalid_event(trade: dict[str, Any], event: str, raw_time: Any) -> bool:
    return (
        trade.get("canonicalKey") == ALLOWED_INVALID_EVENT["canonicalKey"]
        and event == ALLOWED_INVALID_EVENT["event"]
        and trade.get("exitTime") is None
        and raw_time == ALLOWED_INVALID_EVENT["rawTime"]
    )


def _event_status(
    *,
    canonical_key: Any,
    source_row_id: Any,
    event: str,
    timeframe: str,
    event_time: Any,
    expected_candle: int | None,
    price: Any,
) -> dict[str, Any]:
    return {
        "eventKey": f"{canonical_key}:{event}:{timeframe}",
        "canonicalKey": canonical_key,
        "sourceRowId": source_row_id,
        "event": event,
        "timeframe": timeframe,
        "eventTime": event_time,
        "expectedCandle": (
            candle_validator.iso_seconds(expected_candle)
            if expected_candle is not None
            else None
        ),
        "price": price,
        "status": "pending",
        "accepted": False,
        "_expectedSeconds": expected_candle,
    }


def _frame_identity_issues(base: str, frame: dict[str, Any]) -> list[str]:
    issues: list[str] = []
    market_symbol = frame.get("marketSymbol")
    expected_factor = asset_identity.candidate_price_factor(base, market_symbol)
    actual_factor = _finite_positive(frame.get("priceFactor"))
    if expected_factor is None:
        issues.append("frame marketSymbol violates the explicit asset-identity registry")
    elif actual_factor is None or not math.isclose(actual_factor, expected_factor, rel_tol=0, abs_tol=1e-12):
        issues.append("frame priceFactor differs from the explicit asset-identity registry")
    if not isinstance(frame.get("source"), str) or not frame.get("source"):
        issues.append("frame source is missing")
    return issues


def validate_full_trade_events(
    trades_payload: Any,
    classification_payload: Any,
    history_index: Any,
    public_root: Path,
    *,
    bootstrap_plan: Any = None,
    trades_sha256: str | None = None,
    index_sha256: str | None = None,
    bootstrap_plan_sha256: str | None = None,
    classification_sha256: str | None = None,
    expected_trade_count: int = contract.EXPECTED_FULL_TRADE_COUNT,
    evidence_root: Path | None = None,
    quality_exception_manifest: dict[str, Any] | None = None,
    quality_exception_sha256: str | None = None,
) -> dict[str, Any]:
    errors = contract.validate_trade_bundle(trades_payload, expected_trade_count)
    errors.extend(
        contract.validate_input_bindings(
            classification_payload,
            bootstrap_plan,
            trades_sha256=trades_sha256,
            index_sha256=index_sha256,
            bootstrap_plan_sha256=bootstrap_plan_sha256,
            classification_sha256=classification_sha256,
        )
    )
    if quality_exception_manifest is not None:
        source_sha = (
            quality_exception_manifest.get("inputs", {}).get("sourceTradesSha256")
            if isinstance(quality_exception_manifest.get("inputs"), dict)
            else None
        )
        errors.extend(
            quality_exception_contract.validate_manifest(
                quality_exception_manifest,
                source_payload=trades_payload,
                source_sha256=source_sha,
                index_sha256=index_sha256,
                plan_sha256=bootstrap_plan_sha256,
            )
        )
        if not isinstance(quality_exception_sha256, str) or quality_exception_contract.contract.SHA256.fullmatch(quality_exception_sha256) is None:
            errors.append("quality exception manifest SHA-256 is missing or invalid")
    trades = trades_payload.get("trades") if isinstance(trades_payload, dict) else None
    if not isinstance(trades, list):
        return {
            "status": "failed",
            "errorCount": 1,
            "errors": ["trade bundle has no trades array"],
            "trades": [],
            "frames": [],
        }
    dataset_bases = {
        str(trade.get("baseSymbol") or "").upper()
        for trade in trades
        if isinstance(trade, dict) and str(trade.get("baseSymbol") or "").strip()
    }
    plan_scope = bootstrap_plan.get("scope") if isinstance(bootstrap_plan, dict) else None
    if not isinstance(plan_scope, dict) or plan_scope.get("allWorkbookBases") != len(dataset_bases):
        errors.append("bootstrap plan allWorkbookBases does not match the trade dataset")
    classifications, classification_errors = contract.validate_classification(
        classification_payload,
        dataset_bases,
        evidence_root,
    )
    errors.extend(classification_errors)
    unavailable_events, unavailable_event_errors = contract.validate_unavailable_events(
        classification_payload,
        evidence_root,
    )
    errors.extend(unavailable_event_errors)

    index_symbols: dict[str, Any] = {}
    if not isinstance(history_index, dict):
        errors.append("history index root is not an object")
    else:
        if history_index.get("version") != "history-v1":
            errors.append("history index version must be history-v1")
        if tuple(history_index.get("timeframes") or ()) != contract.TIMEFRAMES:
            errors.append("history index does not declare the required six timeframes")
        if isinstance(history_index.get("symbols"), dict):
            index_symbols = history_index["symbols"]
        else:
            errors.append("history index symbols is not an object")
    drawable = {base for base, row in classifications.items() if row.get("status") == "drawable"}
    if set(index_symbols) != drawable:
        missing = sorted(drawable.difference(index_symbols))
        extra = sorted(set(index_symbols).difference(drawable))
        if missing:
            errors.append("drawable bases missing from history index: " + ", ".join(missing))
        if extra:
            errors.append("history index contains non-drawable bases: " + ", ".join(extra))
    for base in sorted(drawable.intersection(index_symbols)):
        actual_contract_sha = contract.history_contract_sha256(index_symbols.get(base))
        if classifications[base].get("historyContractSha256") != actual_contract_sha:
            errors.append(f"{base}: classification history contract does not bind the indexed frames")

    actions = bootstrap_plan.get("actions") if isinstance(bootstrap_plan, dict) else None
    if isinstance(actions, list):
        for position, action in enumerate(actions):
            if not isinstance(action, dict):
                errors.append(f"bootstrap action at position {position} is not an object")
                continue
            base = action.get("baseSymbol")
            action_status = action.get("status")
            classification_status = classifications.get(base, {}).get("status")
            if action_status == "ready" and classification_status != "drawable":
                errors.append(f"{base}: ready bootstrap action is not classified drawable")
            elif action_status != "ready" and classification_status != "unavailable":
                errors.append(f"{base}: unresolved bootstrap action is not classified unavailable")

    trade_reports: list[dict[str, Any]] = []
    requests: dict[tuple[str, str], dict[int, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    seen_canonical: set[str] = set()
    seen_event_keys: set[str] = set()
    not_assessed: list[str] = []
    market_status_mismatches: list[str] = []
    invalid_event_keys: list[str] = []
    negative_duration_keys: list[str] = []
    consumed_unavailable_events: set[tuple[str, str]] = set()
    invalid_unavailable_bindings: set[str] = set()
    trades_by_key = {
        trade.get("canonicalKey"): trade
        for trade in trades
        if isinstance(trade, dict) and isinstance(trade.get("canonicalKey"), str)
    }
    for unavailable_key, record in unavailable_events.items():
        canonical_key, event = unavailable_key.rsplit(":", 1)
        trade = trades_by_key.get(canonical_key)
        time_field = "entryTime" if event == "entry" else "exitTime"
        mismatch = (
            not isinstance(trade, dict)
            or record.get("sourceRowId") != trade.get("sourceRowId")
            or record.get("baseSymbol") != str(trade.get("baseSymbol") or "").upper()
            or record.get("side") != event
            or record.get("eventTime") != trade.get(time_field)
        )
        if mismatch:
            invalid_unavailable_bindings.add(unavailable_key)
            errors.append(f"{unavailable_key}: unavailable event fingerprint does not match the dataset event")

    for position, raw_trade in enumerate(trades):
        if not isinstance(raw_trade, dict):
            errors.append(f"trade at position {position} is not an object")
            continue
        trade = raw_trade
        canonical_key = trade.get("canonicalKey")
        source_row_id = trade.get("sourceRowId")
        valid_source_row_id = (
            isinstance(source_row_id, int)
            and not isinstance(source_row_id, bool)
            and source_row_id > 0
        )
        expected_key = f"full:{source_row_id}" if valid_source_row_id else None
        if not valid_source_row_id:
            errors.append(f"trade at position {position} has invalid sourceRowId")
        if not isinstance(canonical_key, str) or canonical_key != expected_key:
            errors.append(f"trade at position {position} has invalid canonicalKey")
        elif canonical_key in seen_canonical:
            errors.append(f"duplicate canonicalKey: {canonical_key}")
        else:
            seen_canonical.add(canonical_key)
        base = str(trade.get("baseSymbol") or "").upper()
        classification = classifications.get(base)
        classification_status = classification.get("status") if isinstance(classification, dict) else None
        if trade.get("dataScopeStatus") not in {
            "curated_history_validated",
            "full_history_validated",
            "full_history_unavailable",
        }:
            not_assessed.append(str(canonical_key))
        has_event_exception = any(
            key in unavailable_events
            for key in (f"{canonical_key}:entry", f"{canonical_key}:exit")
        )
        has_quality_exception = any(
            quality_exception_contract.exception_for_event(
                quality_exception_manifest,
                str(canonical_key),
                event,
                timeframe,
            ) is not None
            for event in ("entry", "exit")
            for timeframe in contract.TIMEFRAMES
        )
        if has_event_exception and classification_status != "drawable":
            errors.append(
                f"{canonical_key}: per-event unavailable evidence is only valid for a drawable base"
            )
        has_preserved_invalid = _allowed_invalid_event(
            trade, "exit", trade.get("rawExitTime")
        )
        expected_market_status = (
            "available"
            if classification_status == "drawable"
            and not has_event_exception
            and not has_quality_exception
            and not has_preserved_invalid
            else "unavailable"
        )
        if classification_status in {"drawable", "unavailable"} and trade.get("marketStatus") != expected_market_status:
            market_status_mismatches.append(str(canonical_key))
        duration = trade.get("durationMinutes")
        negative_duration = isinstance(duration, (int, float)) and not isinstance(duration, bool) and duration < 0
        if negative_duration:
            negative_duration_keys.append(str(canonical_key))
        trade_report: dict[str, Any] = {
            "canonicalKey": canonical_key,
            "sourceRowId": source_row_id,
            "baseSymbol": base,
            "classification": classification_status,
            "durationMinutes": duration,
            "negativeDuration": negative_duration,
            "eventsAssessedIndependently": True,
            "timeframes": {},
        }
        for timeframe in contract.TIMEFRAMES:
            frame_events: dict[str, Any] = {}
            trade_report["timeframes"][timeframe] = frame_events
            interval = candle_validator.INTERVAL_MS[timeframe] // 1000
            for event, time_field, raw_field, price_field in (
                ("entry", "entryTime", "rawEntryTime", "entryPrice"),
                ("exit", "exitTime", "rawExitTime", "exitPrice"),
            ):
                seconds = _parse_event_time(trade.get(time_field))
                expected_candle = seconds - seconds % interval if seconds is not None else None
                item = _event_status(
                    canonical_key=canonical_key,
                    source_row_id=source_row_id,
                    event=event,
                    timeframe=timeframe,
                    event_time=trade.get(time_field),
                    expected_candle=expected_candle,
                    price=trade.get(price_field),
                )
                frame_events[event] = item
                event_key = str(item["eventKey"])
                if event_key in seen_event_keys:
                    errors.append(f"duplicate full event key: {event_key}")
                seen_event_keys.add(event_key)
                if seconds is None:
                    allowed = _allowed_invalid_event(trade, event, trade.get(raw_field))
                    item.update(
                        status="invalid_time",
                        accepted=allowed,
                        reason=(
                            "preserved source invalid exit time for full:3513"
                            if allowed
                            else "event time is missing or invalid"
                        ),
                        rawTime=trade.get(raw_field),
                    )
                    if not allowed:
                        invalid_event_keys.append(event_key)
                    continue
                unavailable_key = f"{canonical_key}:{event}"
                unavailable_record = unavailable_events.get(unavailable_key)
                if (
                    isinstance(unavailable_record, dict)
                    and timeframe in unavailable_record.get("timeframes", ())
                    and unavailable_key not in invalid_unavailable_bindings
                ):
                    item["_unavailableKey"] = unavailable_key
                if classification_status == "unavailable":
                    item.update(
                        status="unavailable",
                        accepted=True,
                        reason="base is explicitly classified unavailable",
                        evidenceRef=f"classification:{base}",
                    )
                    continue
                if classification_status != "drawable":
                    item.update(status="classification_error", reason="base has no valid full-history classification")
                    continue
                raw_price = trade.get(price_field)
                item["_tradePrice"] = _finite_positive(raw_price)
                item["_allowZeroPriceSkip"] = _known_zero_price_exception(base, raw_price)
                requests[(base, timeframe)][expected_candle].append(item)
        trade_reports.append(trade_report)

    if not_assessed:
        errors.append(f"{len(not_assessed)} trades remain not_assessed")
    if market_status_mismatches:
        errors.append(f"{len(market_status_mismatches)} trades disagree with their base classification")
    if invalid_event_keys:
        errors.append("unexpected invalid event times: " + ", ".join(invalid_event_keys[:20]))
    frame_reports: list[dict[str, Any]] = []
    for (base, timeframe), by_timestamp in sorted(requests.items()):
        symbol_record = index_symbols.get(base)
        frames = symbol_record.get("timeframes") if isinstance(symbol_record, dict) else None
        frame = frames.get(timeframe) if isinstance(frames, dict) else None
        pending = [item for values in by_timestamp.values() for item in values]
        if not isinstance(frame, dict):
            for item in pending:
                item.update(status="frame_error", reason="drawable base has no indexed timeframe frame")
            frame_reports.append({"symbol": base, "timeframe": timeframe, "status": "failed", "issues": ["missing frame"]})
            continue
        raw_manifest_count = frame.get("count")
        if isinstance(raw_manifest_count, int) and not isinstance(raw_manifest_count, bool) and raw_manifest_count > 0:
            manifest_count = raw_manifest_count
        else:
            manifest_count = -1
        path = contract.resolve_public_file(public_root, frame.get("file"))
        strict, matched = candle_validator.validate_candle_file(
            path,
            timeframe,
            manifest_count,
            set(by_timestamp),
            frame.get("coverageAudit") if isinstance(frame.get("coverageAudit"), dict) else None,
            frame.get("sourceSegments"),
        )
        issues = _frame_identity_issues(base, frame)
        if not contract.valid_history_file_url(base, timeframe, frame.get("file")):
            issues.append("frame file is not the canonical base/timeframe path")
        if strict.get("status") != "passed":
            issues.append("strict candle validation failed")
        if strict.get("first") != frame.get("start"):
            issues.append("manifest start differs from first real candle")
        if strict.get("last") != frame.get("end"):
            issues.append("manifest end differs from last real candle")
        frame_report = {
            "symbol": base,
            "timeframe": timeframe,
            "status": "passed" if not issues else "failed",
            "requestedEventBucketCount": len(by_timestamp),
            "matchedEventBucketCount": len(matched),
            "issues": issues,
            "fileValidation": strict,
        }
        frame_reports.append(frame_report)
        if issues:
            for item in pending:
                item.update(status="frame_error", reason="; ".join(issues))
            continue
        first = candle_validator.parse_iso_seconds(strict.get("first"))
        last = candle_validator.parse_iso_seconds(strict.get("last"))
        for timestamp, items in by_timestamp.items():
            candle = matched.get(timestamp)
            for item in items:
                if candle is None:
                    unavailable_key = item.get("_unavailableKey")
                    reviewed_accepted = False
                    if isinstance(unavailable_key, str):
                        item.update(
                            status="unavailable",
                            accepted=True,
                            reason="exact event bucket is absent and strictly evidenced unavailable",
                            evidenceRef=f"classification-event:{unavailable_key}",
                        )
                        consumed_unavailable_events.add((unavailable_key, timeframe))
                    else:
                        reviewed = quality_exception_contract.exception_for_event(
                            quality_exception_manifest,
                            str(item.get("canonicalKey")),
                            str(item.get("event")),
                            timeframe,
                        )
                        reviewed_event = next(
                            (
                                row
                                for row in reviewed.get("events", ())
                                if isinstance(row, dict)
                                and row.get("side") == item.get("event")
                                and row.get("timeframe") == timeframe
                            ),
                            None,
                        ) if isinstance(reviewed, dict) else None
                        if (
                            isinstance(reviewed, dict)
                            and reviewed.get("kind") == "reviewed_history_gap"
                            and isinstance(reviewed_event, dict)
                            and reviewed_event.get("expectedCandle") == item.get("expectedCandle")
                        ):
                            item.update(
                                status="reviewed_gap",
                                accepted=True,
                                reason=reviewed.get("reason"),
                                qualityExceptionId=reviewed.get("exceptionId"),
                                evidenceRef=f"quality-exception:{reviewed.get('exceptionId')}",
                            )
                            reviewed_accepted = True
                    if not reviewed_accepted and not isinstance(unavailable_key, str):
                        if first is not None and timestamp < first:
                            status = "out_of_range"
                            reason = "event predates the first real candle"
                        elif last is not None and timestamp > last:
                            status = "out_of_range"
                            reason = "event follows the last real candle"
                        else:
                            status = "gap"
                            reason = "exact event bucket is absent inside the frame envelope"
                        item.update(status=status, reason=reason)
                    continue
                trade_price = item.pop("_tradePrice", None)
                allow_zero_price_skip = item.pop("_allowZeroPriceSkip", False)
                low = float(candle["low"])
                high = float(candle["high"])
                unit_error = (
                    (trade_price is None and not allow_zero_price_skip)
                    or (
                        trade_price is not None
                        and max(trade_price / high, low / trade_price) >= PRICE_UNIT_RATIO_THRESHOLD
                    )
                )
                if unit_error:
                    reviewed = quality_exception_contract.exception_for_event(
                        quality_exception_manifest,
                        str(item.get("canonicalKey")),
                        str(item.get("event")),
                        timeframe,
                    )
                    reviewed_event = next(
                        (
                            row
                            for row in reviewed.get("events", ())
                            if isinstance(row, dict)
                            and row.get("side") == item.get("event")
                            and row.get("timeframe") == timeframe
                        ),
                        None,
                    ) if isinstance(reviewed, dict) else None
                    ratio = max(trade_price / high, low / trade_price) if trade_price is not None else None
                    if (
                        isinstance(reviewed, dict)
                        and reviewed.get("kind") == "price_unit_warning"
                        and isinstance(reviewed_event, dict)
                        and reviewed_event.get("expectedCandle") == item.get("expectedCandle")
                        and math.isclose(float(reviewed_event.get("candleLow")), low, rel_tol=0, abs_tol=1e-12)
                        and math.isclose(float(reviewed_event.get("candleHigh")), high, rel_tol=0, abs_tol=1e-12)
                        and ratio is not None
                        and math.isclose(float(reviewed_event.get("ratio")), ratio, rel_tol=0, abs_tol=1e-9)
                    ):
                        item.update(
                            status="reviewed_price_unit_error",
                            accepted=True,
                            reason=reviewed.get("reason"),
                            qualityExceptionId=reviewed.get("exceptionId"),
                            evidenceRef=f"quality-exception:{reviewed.get('exceptionId')}",
                            candleLow=low,
                            candleHigh=high,
                        )
                    else:
                        item.update(
                            status="price_unit_error",
                            reason="trade price and matched candle have incompatible or invalid units",
                            candleLow=low,
                            candleHigh=high,
                        )
                else:
                    item.update(
                        status="exact",
                        accepted=True,
                        candleLow=low,
                        candleHigh=high,
                        priceUnitCheck=(
                            "skipped_known_aidoge_zero_price"
                            if allow_zero_price_skip
                            else "passed"
                        ),
                    )

    expected_unavailable_events = {
        (key, timeframe)
        for key, record in unavailable_events.items()
        for timeframe in record.get("timeframes", ())
    }
    stale_unavailable_events = sorted(expected_unavailable_events.difference(consumed_unavailable_events))
    if stale_unavailable_events:
        errors.append(
            "unavailable event evidence is stale or does not bind an absent dataset event bucket: "
            + ", ".join(f"{key}/{timeframe}" for key, timeframe in stale_unavailable_events[:20])
        )

    status_counts: Counter[str] = Counter()
    accepted_count = 0
    for trade_report in trade_reports:
        trade_items = [
            item
            for frame in trade_report["timeframes"].values()
            for item in frame.values()
        ]
        for item in trade_items:
            item.pop("_expectedSeconds", None)
            item.pop("_tradePrice", None)
            item.pop("_allowZeroPriceSkip", None)
            item.pop("_unavailableKey", None)
            status_counts[str(item.get("status"))] += 1
            accepted_count += int(item.get("accepted") is True)
        trade_report["status"] = "passed" if all(item.get("accepted") is True for item in trade_items) else "failed"

    total_event_count = len(trades) * len(contract.TIMEFRAMES) * 2
    if len(seen_event_keys) != total_event_count:
        errors.append(f"event cardinality mismatch: expected {total_event_count}, got {len(seen_event_keys)}")
    failed_frames = [frame for frame in frame_reports if frame.get("status") != "passed"]
    if failed_frames:
        errors.append(f"{len(failed_frames)} requested history frames failed strict validation")
    rejected_count = total_event_count - accepted_count
    if rejected_count:
        errors.append(f"{rejected_count} full trade events are not accepted")

    unavailable_base_evidence = {
        base: classifications[base].get("evidence")
        for base in sorted(classifications)
        if classifications[base].get("status") == "unavailable"
    }
    return {
        "status": "passed" if not errors else "failed",
        "tradeCount": len(trades),
        "timeframes": list(contract.TIMEFRAMES),
        "expectedEventCount": total_event_count,
        "assessedEventCount": len(seen_event_keys),
        "acceptedEventCount": accepted_count,
        "rejectedEventCount": rejected_count,
        "eventStatusCounts": dict(sorted(status_counts.items())),
        "notAssessedTradeCount": len(not_assessed),
        "marketStatusMismatchCount": len(market_status_mismatches),
        "preservedInvalidEvent": ALLOWED_INVALID_EVENT,
        "negativeDurationTradeCount": len(negative_duration_keys),
        "negativeDurationCanonicalKeys": negative_duration_keys,
        "inputBindings": {
            "tradesSha256": trades_sha256,
            "sourceTradesSha256": (
                classification_payload.get("inputs", {}).get("sourceTradesSha256")
                if isinstance(classification_payload, dict)
                and isinstance(classification_payload.get("inputs"), dict)
                else None
            ),
            "indexSha256": index_sha256,
            "bootstrapPlanSha256": bootstrap_plan_sha256,
            "classificationSha256": classification_sha256,
        },
        "unavailableEvidence": {
            "bases": unavailable_base_evidence,
            "events": {
                key: {
                    "timeframes": list(record.get("timeframes", ())),
                    "evidence": record.get("evidence"),
                }
                for key, record in sorted(unavailable_events.items())
            },
        },
        "qualityExceptions": {
            "sha256": quality_exception_sha256,
            "count": len(quality_exception_manifest.get("exceptions", ())) if isinstance(quality_exception_manifest, dict) else 0,
            "ids": sorted(
                str(item.get("exceptionId"))
                for item in quality_exception_manifest.get("exceptions", ())
                if isinstance(item, dict)
            ) if isinstance(quality_exception_manifest, dict) else [],
        },
        "frameCount": len(frame_reports),
        "failedFrameCount": len(failed_frames),
        "errorCount": len(errors),
        "errors": errors,
        "frames": frame_reports,
        "trades": trade_reports,
    }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", type=Path, default=DEFAULT_TRADES)
    parser.add_argument("--classification", type=Path, default=DEFAULT_CLASSIFICATION)
    parser.add_argument("--bootstrap-plan", type=Path, default=DEFAULT_BOOTSTRAP_PLAN)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--public-root", type=Path, default=DEFAULT_PUBLIC_ROOT)
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--quality-exceptions", type=Path, default=DEFAULT_QUALITY_EXCEPTIONS)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    missing_inputs = [path for path in (args.trades, args.classification, args.bootstrap_plan, args.index) if not path.is_file()]
    if missing_inputs:
        report = {
            "status": "failed",
            "errorCount": len(missing_inputs),
            "errors": [f"required input is missing: {path}" for path in missing_inputs],
            "trades": [],
            "frames": [],
        }
    else:
        trades_payload = read_json(args.trades)
        index_payload = read_json(args.index)
        plan_payload = read_json(args.bootstrap_plan)
        quality_manifest, quality_errors, quality_sha = quality_exception_contract.load_manifest(
            args.quality_exceptions,
            source_payload=trades_payload,
            source_sha256=(
                trades_payload.get("datasetManifest", {}).get("assessment", {}).get("sourceTradesSha256")
                if isinstance(trades_payload, dict)
                and isinstance(trades_payload.get("datasetManifest"), dict)
                and isinstance(trades_payload.get("datasetManifest", {}).get("assessment"), dict)
                else None
            ),
            index_sha256=contract.sha256_file(args.index),
            plan_sha256=contract.sha256_file(args.bootstrap_plan),
        )
        report = validate_full_trade_events(
            trades_payload,
            read_json(args.classification),
            index_payload,
            args.public_root,
            bootstrap_plan=plan_payload,
            trades_sha256=contract.sha256_file(args.trades),
            index_sha256=contract.sha256_file(args.index),
            bootstrap_plan_sha256=contract.sha256_file(args.bootstrap_plan),
            classification_sha256=contract.sha256_file(args.classification),
            evidence_root=ROOT,
            quality_exception_manifest=quality_manifest,
            quality_exception_sha256=quality_sha,
        )
        if quality_errors:
            report["status"] = "failed"
            report["errorCount"] = int(report.get("errorCount", 0)) + len(quality_errors)
            report.setdefault("errors", []).extend(quality_errors)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    summary = {key: value for key, value in report.items() if key not in {"frames", "trades"}}
    print(json.dumps(summary, ensure_ascii=False))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
