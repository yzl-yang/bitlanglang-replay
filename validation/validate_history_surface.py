"""Validate the complete drawable v1 history surface before v2 conversion.

Unlike the v2 converter's ``partial`` flag, this gate starts from the
authoritative full-history classification.  Every drawable base must be the
exact v1 index set and must expose six deeply valid, non-empty candle frames.
Documented unavailable bases stay outside the history index.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import full_history_contract as contract  # noqa: E402
import validate_target4_data as candle_validator  # noqa: E402
import asset_identity  # noqa: E402


DEFAULT_CLASSIFICATION = ROOT / "validation" / "reports" / "full_history_classification.json"
DEFAULT_BOOTSTRAP_PLAN = ROOT / "validation" / "reports" / "full_history_bootstrap_plan.json"
DEFAULT_TRADES = ROOT / "validation" / "staging" / "trades-all.assessed.json"
DEFAULT_INDEX = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_PUBLIC_ROOT = ROOT / "public"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "full_history_surface_validation.json"


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _positive_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value > 0 else None


def _valid_factor(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return False
    return math.isfinite(parsed) and parsed > 0


def _history_boundary_issues(frame: dict[str, Any], timeframe: str, strict: dict[str, Any]) -> list[str]:
    """Reject self-consistent slices that do not cover their declared surface."""

    issues: list[str] = []
    requested_start = candle_validator.parse_iso_seconds(frame.get("requestedStart"))
    requested_end = candle_validator.parse_iso_seconds(frame.get("requestedEnd"))
    actual_start = candle_validator.parse_iso_seconds(strict.get("first"))
    actual_end = candle_validator.parse_iso_seconds(strict.get("last"))
    interval = candle_validator.INTERVAL_MS[timeframe] // 1000
    audit = frame.get("coverageAudit") if isinstance(frame.get("coverageAudit"), dict) else {}
    segments = frame.get("sourceSegments")
    if requested_start is None or requested_start % 1:
        issues.append("requestedStart is missing or invalid")
    if requested_end is None or requested_end % 1:
        issues.append("requestedEnd is missing or invalid")
    if requested_start is not None and requested_end is not None and requested_end < requested_start:
        issues.append("requested history envelope is reversed")
    if actual_start is not None and requested_start is not None:
        if actual_start < requested_start:
            issues.append("first candle predates requestedStart")
        elif actual_start != requested_start:
            leading = audit.get("leading")
            expected_missing = int((actual_start - requested_start) // interval)
            segment_documented = False
            if isinstance(segments, list) and segments:
                first_segment = segments[0]
                segment_start = candle_validator.parse_iso_seconds(first_segment.get("start")) if isinstance(first_segment, dict) else None
                segment_end = candle_validator.parse_iso_seconds(first_segment.get("end")) if isinstance(first_segment, dict) else None
                actual_first_minute = candle_validator.parse_iso_seconds(first_segment.get("actualFirstMinute")) if isinstance(first_segment, dict) else None
                segment_documented = (
                    isinstance(first_segment, dict)
                    and first_segment.get("bucketCoverage") in {"partial-leading", "partial-leading-trailing"}
                    and segment_start == actual_start
                    and segment_end == actual_start + interval
                    and actual_first_minute is not None
                    and actual_start <= actual_first_minute < segment_end
                )
            if not (
                audit.get("status") == "complete"
                and isinstance(leading, dict)
                and candle_validator.parse_iso_seconds(leading.get("expectedAtOrBefore")) == requested_start
                and candle_validator.parse_iso_seconds(leading.get("actualFirst")) == actual_start
                and leading.get("missingCandles") == expected_missing
                and expected_missing > 0
            ) and not segment_documented:
                issues.append("leading history shortfall is not explicitly and exactly documented")
    if actual_end is not None and requested_end is not None:
        if actual_end > requested_end:
            issues.append("last candle follows requestedEnd")
        elif actual_end != requested_end:
            trailing = audit.get("trailing")
            expected_missing = int((requested_end - actual_end) // interval)
            if not (
                audit.get("status") == "complete"
                and isinstance(trailing, dict)
                and candle_validator.parse_iso_seconds(trailing.get("expectedAtOrAfter")) == requested_end
                and candle_validator.parse_iso_seconds(trailing.get("actualLast")) == actual_end
                and trailing.get("missingCandles") == expected_missing
                and expected_missing > 0
            ):
                issues.append("trailing history shortfall is not explicitly and exactly documented")
    prepared = candle_validator._prepared_segment_intervals(segments)
    if prepared is None:
        issues.append("sourceSegments are missing or malformed")
    elif actual_start is not None and actual_end is not None:
        _, intervals = prepared
        if intervals[0][0] > actual_start:
            issues.append("sourceSegments do not cover the first candle")
        terminal = intervals[-1][1]
        if terminal is not None and terminal <= actual_end:
            issues.append("sourceSegments do not cover the last candle")
    return issues


def validate_history_surface(
    classification_payload: Any,
    history_index: Any,
    public_root: Path,
    trades_payload: Any,
    *,
    bootstrap_plan: Any = None,
    trades_sha256: str | None = None,
    index_sha256: str | None = None,
    bootstrap_plan_sha256: str | None = None,
    classification_sha256: str | None = None,
    expected_trade_count: int = contract.EXPECTED_FULL_TRADE_COUNT,
    evidence_root: Path | None = None,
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
    trades = trades_payload.get("trades") if isinstance(trades_payload, dict) else []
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
    _, unavailable_event_errors = contract.validate_unavailable_events(classification_payload, evidence_root)
    errors.extend(unavailable_event_errors)

    index_symbols: dict[str, Any] = {}
    if not isinstance(history_index, dict):
        errors.append("history index root is not an object")
    else:
        if history_index.get("version") != "history-v1":
            errors.append("history index version must be history-v1")
        raw_index_symbols = history_index.get("symbols")
        if isinstance(raw_index_symbols, dict):
            index_symbols = raw_index_symbols
        else:
            errors.append("history index symbols is not an object")
        if tuple(history_index.get("timeframes") or ()) != contract.TIMEFRAMES:
            errors.append("history index timeframe list/order is not the required six-period surface")

    drawable = {base for base, record in classifications.items() if record.get("status") == "drawable"}
    unavailable = {base for base, record in classifications.items() if record.get("status") == "unavailable"}
    indexed = set(index_symbols)
    missing_symbols = sorted(drawable.difference(indexed))
    extra_symbols = sorted(indexed.difference(drawable))
    if missing_symbols:
        errors.append("drawable bases missing from history index: " + ", ".join(missing_symbols))
    if extra_symbols:
        errors.append("history index contains non-drawable bases: " + ", ".join(extra_symbols))

    if isinstance(history_index, dict) and history_index.get("symbolCount") != len(indexed):
        errors.append("history index symbolCount does not match its symbol map")
    for base in sorted(drawable.intersection(indexed)):
        actual_contract_sha = contract.history_contract_sha256(index_symbols.get(base))
        if classifications[base].get("historyContractSha256") != actual_contract_sha:
            errors.append(f"{base}: classification history contract does not bind the indexed frames")

    ready_actions: dict[str, dict[str, Any]] = {}
    actions = bootstrap_plan.get("actions") if isinstance(bootstrap_plan, dict) else None
    if not isinstance(actions, list):
        errors.append("bootstrap plan actions is not an array")
    else:
        for position, action in enumerate(actions):
            if not isinstance(action, dict):
                errors.append(f"bootstrap action at position {position} is not an object")
                continue
            base = action.get("baseSymbol")
            if not isinstance(base, str) or base not in classifications:
                errors.append(f"bootstrap action at position {position} has no classified base")
                continue
            if action.get("status") == "ready":
                ready_actions[base] = action
                if classifications[base].get("status") != "drawable":
                    errors.append(f"{base}: ready bootstrap action is not classified drawable")
            elif classifications[base].get("status") != "unavailable":
                errors.append(f"{base}: unresolved bootstrap action is not classified unavailable")

    frame_reports: list[dict[str, Any]] = []
    for base in sorted(drawable):
        symbol_record = index_symbols.get(base)
        if not isinstance(symbol_record, dict):
            continue
        frames = symbol_record.get("timeframes")
        if not isinstance(frames, dict):
            errors.append(f"{base}: timeframes is not an object")
            continue
        missing_timeframes = sorted(set(contract.TIMEFRAMES).difference(frames))
        extra_timeframes = sorted(set(frames).difference(contract.TIMEFRAMES))
        if missing_timeframes:
            errors.append(f"{base}: missing timeframes: {', '.join(missing_timeframes)}")
        if extra_timeframes:
            errors.append(f"{base}: unexpected timeframes: {', '.join(extra_timeframes)}")

        for timeframe in contract.TIMEFRAMES:
            frame = frames.get(timeframe)
            if not isinstance(frame, dict):
                continue
            count = _positive_int(frame.get("count"))
            path = contract.resolve_public_file(public_root, frame.get("file"))
            report: dict[str, Any] = {"symbol": base, "timeframe": timeframe}
            if count is None:
                report.update(status="failed", issues=["manifest count is not a positive integer"])
                frame_reports.append(report)
                errors.append(f"{base}/{timeframe}: manifest count is not positive")
                continue
            strict, _ = candle_validator.validate_candle_file(
                path,
                timeframe,
                count,
                set(),
                frame.get("coverageAudit") if isinstance(frame.get("coverageAudit"), dict) else None,
                frame.get("sourceSegments"),
            )
            issues: list[str] = []
            if not contract.valid_history_file_url(base, timeframe, frame.get("file")):
                issues.append("frame file is not the canonical base/timeframe path")
            if strict.get("status") != "passed":
                issues.append("strict candle validation failed")
            if strict.get("first") != frame.get("start"):
                issues.append("manifest start differs from first real candle")
            if strict.get("last") != frame.get("end"):
                issues.append("manifest end differs from last real candle")
            issues.extend(_history_boundary_issues(frame, timeframe, strict))
            if not isinstance(frame.get("source"), str) or not frame.get("source"):
                issues.append("frame source is missing")
            if not isinstance(frame.get("marketSymbol"), str) or not frame.get("marketSymbol"):
                issues.append("frame marketSymbol is missing")
            expected_factor = asset_identity.candidate_price_factor(base, frame.get("marketSymbol"))
            actual_factor = float(frame["priceFactor"]) if _valid_factor(frame.get("priceFactor")) else None
            if actual_factor is None:
                issues.append("frame priceFactor is not positive and finite")
            elif expected_factor is None:
                issues.append("frame marketSymbol violates the explicit asset-identity registry")
            elif not math.isclose(actual_factor, expected_factor, rel_tol=0, abs_tol=1e-12):
                issues.append("frame priceFactor differs from the explicit asset-identity registry")
            if timeframe == "1m" and base in ready_actions:
                template = ready_actions[base].get("frameTemplate")
                if not isinstance(template, dict):
                    issues.append("ready bootstrap action has no frameTemplate")
                else:
                    for field in ("requestedStart", "requestedEnd"):
                        if frame.get(field) != template.get(field):
                            issues.append(f"1m {field} differs from the SHA-bound bootstrap plan")
                    if frame.get("sourceSegments") != template.get("sourceSegments"):
                        issues.append("1m sourceSegments differ from the SHA-bound bootstrap plan")
            report.update(
                status="passed" if not issues else "failed",
                issues=issues,
                fileValidation=strict,
            )
            frame_reports.append(report)
            if issues:
                errors.append(f"{base}/{timeframe}: " + "; ".join(issues))

    expected_frame_count = len(drawable) * len(contract.TIMEFRAMES)
    valid_frame_count = sum(report.get("status") == "passed" for report in frame_reports)
    actual_index_frame_count = sum(
        len(record.get("timeframes", {}))
        for record in index_symbols.values()
        if isinstance(record, dict) and isinstance(record.get("timeframes"), dict)
    )
    if isinstance(history_index, dict) and "frameCount" in history_index and history_index.get("frameCount") != actual_index_frame_count:
        errors.append("history index frameCount does not match its frame maps")

    return {
        "status": "passed" if not errors and valid_frame_count == expected_frame_count else "failed",
        "classificationVersion": classification_payload.get("version") if isinstance(classification_payload, dict) else None,
        "classificationBaseCount": len(classifications),
        "drawableSymbolCount": len(drawable),
        "unavailableSymbolCount": len(unavailable),
        "indexedSymbolCount": len(indexed),
        "expectedFrameCount": expected_frame_count,
        "validFrameCount": valid_frame_count,
        "missingDrawableSymbols": missing_symbols,
        "extraIndexedSymbols": extra_symbols,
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
        "errorCount": len(errors),
        "errors": errors,
        "frames": frame_reports,
    }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", type=Path, default=DEFAULT_TRADES)
    parser.add_argument("--classification", type=Path, default=DEFAULT_CLASSIFICATION)
    parser.add_argument("--bootstrap-plan", type=Path, default=DEFAULT_BOOTSTRAP_PLAN)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--public-root", type=Path, default=DEFAULT_PUBLIC_ROOT)
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    missing_inputs = [path for path in (args.trades, args.classification, args.bootstrap_plan, args.index) if not path.is_file()]
    if missing_inputs:
        report = {
            "status": "failed",
            "errorCount": len(missing_inputs),
            "errors": [f"required input is missing: {path}" for path in missing_inputs],
            "frames": [],
        }
    else:
        trades_payload = read_json(args.trades)
        trades = trades_payload.get("trades") if isinstance(trades_payload, dict) else None
        if not isinstance(trades, list):
            report = {
                "status": "failed",
                "errorCount": 1,
                "errors": ["trade bundle has no trades array"],
                "frames": [],
            }
        else:
            report = validate_history_surface(
                read_json(args.classification),
                read_json(args.index),
                args.public_root,
                trades_payload,
                bootstrap_plan=read_json(args.bootstrap_plan),
                trades_sha256=contract.sha256_file(args.trades),
                index_sha256=contract.sha256_file(args.index),
                bootstrap_plan_sha256=contract.sha256_file(args.bootstrap_plan),
                classification_sha256=contract.sha256_file(args.classification),
                evidence_root=ROOT,
            )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({key: value for key, value in report.items() if key != "frames"}, ensure_ascii=False))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
