"""SHA-bound, narrowly scoped assessment data-quality exceptions.

The imported workbook and published history remain immutable.  This module
only permits the three reviewed event defects that were independently
replayed against the frozen source/index/plan chain.  Any mutation of the
scope, event identity, evidence, or input bindings fails closed.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
from pathlib import Path
from typing import Any

import full_history_contract as contract


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PATH = ROOT / "validation" / "normalized" / "full-trade-assessment-exceptions.v1.json"
SCHEMA_VERSION = "full-trade-assessment-exceptions-v1"
EXPECTED_EXCEPTION_IDS = {
    "full-1635-price-unit-warning",
    "full-3483-reviewed-history-gap",
    "full-4305-price-unit-warning",
}
PRICE_EXCEPTION_KEYS = {"full:1635", "full:4305"}
GAP_EXCEPTION_KEYS = {"full:3483"}


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def sha256_file(path: Path) -> str:
    return contract.sha256_file(path)


def trade_fingerprint(trade: dict[str, Any]) -> str:
    projection = {
        key: copy.deepcopy(trade.get(key))
        for key in (
            "canonicalKey",
            "sourceRowId",
            "baseSymbol",
            "entryTime",
            "exitTime",
            "rawEntryTime",
            "rawExitTime",
            "entryPrice",
            "exitPrice",
            "durationMinutes",
        )
    }
    return contract.json_sha256(projection)


def _valid_sha(value: Any) -> bool:
    return isinstance(value, str) and contract.SHA256.fullmatch(value) is not None


def _event_key(canonical_key: str, side: str, timeframe: str) -> str:
    return f"{canonical_key}:{side}:{timeframe}"


def _exception_event_map(manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for exception in manifest.get("exceptions", ()):
        if not isinstance(exception, dict):
            continue
        canonical = exception.get("canonicalKey")
        for event in exception.get("events", ()):
            if not isinstance(event, dict):
                continue
            side = event.get("side")
            timeframe = event.get("timeframe")
            if isinstance(canonical, str) and isinstance(side, str) and isinstance(timeframe, str):
                result[_event_key(canonical, side, timeframe)] = exception
    return result


def event_exception_map(manifest: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    return _exception_event_map(manifest) if isinstance(manifest, dict) else {}


def exception_for_event(
    manifest: dict[str, Any] | None,
    canonical_key: str,
    side: str,
    timeframe: str,
) -> dict[str, Any] | None:
    return event_exception_map(manifest).get(_event_key(canonical_key, side, timeframe))


def exception_ids_for_trade(manifest: dict[str, Any] | None, canonical_key: str) -> list[str]:
    if not isinstance(manifest, dict):
        return []
    return sorted(
        str(exception.get("exceptionId"))
        for exception in manifest.get("exceptions", ())
        if isinstance(exception, dict) and exception.get("canonicalKey") == canonical_key
    )


def _event_signature(event: dict[str, Any]) -> tuple[Any, ...]:
    return (
        event.get("side"),
        event.get("timeframe"),
        event.get("expectedCandle"),
        event.get("candleLow"),
        event.get("candleHigh"),
        event.get("ratio"),
    )


def validate_manifest(
    manifest: Any,
    *,
    source_payload: Any = None,
    source_sha256: str | None = None,
    index_sha256: str | None = None,
    plan_sha256: str | None = None,
) -> list[str]:
    """Validate the exception manifest and optional source identity binding."""

    errors: list[str] = []
    if not isinstance(manifest, dict):
        return ["quality exception manifest is not an object"]
    if manifest.get("schemaVersion") != SCHEMA_VERSION:
        errors.append(f"quality exception schemaVersion must be {SCHEMA_VERSION}")
    if manifest.get("status") != "reviewed":
        errors.append("quality exception manifest is not reviewed")
    inputs = manifest.get("inputs")
    if not isinstance(inputs, dict):
        errors.append("quality exception input bindings are missing")
        inputs = {}
    expected_inputs = {
        "sourceTradesSha256": source_sha256,
        "indexSha256": index_sha256,
        "bootstrapPlanSha256": plan_sha256,
    }
    for key, expected in expected_inputs.items():
        if expected is not None and inputs.get(key) != expected:
            errors.append(f"quality exception {key} binding is stale")
        if not _valid_sha(inputs.get(key)):
            errors.append(f"quality exception {key} is missing or invalid")

    exceptions = manifest.get("exceptions")
    if not isinstance(exceptions, list) or len(exceptions) != 3:
        errors.append("quality exception manifest must contain exactly three exceptions")
        exceptions = []
    ids = [item.get("exceptionId") for item in exceptions if isinstance(item, dict)]
    if set(ids) != EXPECTED_EXCEPTION_IDS or len(ids) != len(set(ids)):
        errors.append("quality exception IDs are not the exact reviewed set")
    by_key: dict[str, dict[str, Any]] = {}
    for item in exceptions:
        if not isinstance(item, dict):
            errors.append("quality exception entry is not an object")
            continue
        exception_id = item.get("exceptionId")
        canonical = item.get("canonicalKey")
        kind = item.get("kind")
        if not isinstance(exception_id, str) or not isinstance(canonical, str):
            errors.append("quality exception identity is malformed")
            continue
        if canonical in by_key:
            errors.append(f"duplicate quality exception canonical key: {canonical}")
        by_key[canonical] = item
        if kind not in {"price_unit_warning", "reviewed_history_gap"}:
            errors.append(f"{exception_id}: unsupported quality exception kind")
        if not _valid_sha(item.get("tradeFingerprintSha256")):
            errors.append(f"{exception_id}: trade fingerprint is missing or invalid")
        if not isinstance(item.get("reason"), str) or not item.get("reason", "").strip():
            errors.append(f"{exception_id}: reason is missing")
        events = item.get("events")
        if not isinstance(events, list) or not events:
            errors.append(f"{exception_id}: event evidence is missing")
            continue
        event_keys = set()
        for event in events:
            if not isinstance(event, dict):
                errors.append(f"{exception_id}: event evidence is not an object")
                continue
            side, timeframe = event.get("side"), event.get("timeframe")
            key = (side, timeframe)
            if key in event_keys:
                errors.append(f"{exception_id}: duplicate event evidence")
            event_keys.add(key)
            if side not in {"entry", "exit"} or timeframe not in contract.TIMEFRAMES:
                errors.append(f"{exception_id}: event side/timeframe is outside the fixed contract")
            if not isinstance(event.get("expectedCandle"), str):
                errors.append(f"{exception_id}: expected candle is missing")
            if kind == "price_unit_warning":
                for field in ("candleLow", "candleHigh", "ratio"):
                    value = event.get(field)
                    if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(float(value)):
                        errors.append(f"{exception_id}: {field} evidence is invalid")
                if float(event.get("ratio", 0)) < 50.0:
                    errors.append(f"{exception_id}: price warning ratio is below the hard unit-error threshold")
            elif kind == "reviewed_history_gap":
                if event.get("side") != "entry" or event.get("timeframe") != "4h":
                    errors.append(f"{exception_id}: reviewed history gap must be the BSV entry 4h bucket")
        if kind == "price_unit_warning" and len(events) != 12:
            errors.append(f"{exception_id}: price warning must cover entry/exit on all six timeframes")
        if kind == "reviewed_history_gap" and len(events) != 1:
            errors.append(f"{exception_id}: reviewed history gap must contain one exact event")

    if set(by_key) != PRICE_EXCEPTION_KEYS | GAP_EXCEPTION_KEYS:
        errors.append("quality exception canonical keys are not the exact reviewed set")
    if by_key.get("full:1635", {}).get("baseSymbol") != "ETH":
        errors.append("full:1635 quality exception base identity is stale")
    if by_key.get("full:4305", {}).get("baseSymbol") != "DOGE":
        errors.append("full:4305 quality exception base identity is stale")
    if by_key.get("full:3483", {}).get("baseSymbol") != "BSV":
        errors.append("full:3483 quality exception base identity is stale")

    if isinstance(source_payload, dict):
        trades = source_payload.get("trades")
        by_canonical = {
            row.get("canonicalKey"): row
            for row in trades
            if isinstance(row, dict) and isinstance(row.get("canonicalKey"), str)
        } if isinstance(trades, list) else {}
        for canonical, exception in by_key.items():
            row = by_canonical.get(canonical)
            if not isinstance(row, dict):
                errors.append(f"{canonical}: quality exception trade is not in source")
                continue
            if exception.get("tradeFingerprintSha256") != trade_fingerprint(row):
                errors.append(f"{canonical}: quality exception trade fingerprint is stale")

    return errors


def load_manifest(
    path: Path = DEFAULT_PATH,
    *,
    source_payload: Any = None,
    source_sha256: str | None = None,
    index_sha256: str | None = None,
    plan_sha256: str | None = None,
) -> tuple[dict[str, Any] | None, list[str], str | None]:
    try:
        payload = read_json(path)
        digest = sha256_file(path)
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        return None, [f"quality exception manifest cannot be read: {error}"], None
    errors = validate_manifest(
        payload,
        source_payload=source_payload,
        source_sha256=source_sha256,
        index_sha256=index_sha256,
        plan_sha256=plan_sha256,
    )
    return payload if isinstance(payload, dict) and not errors else None, errors, digest


def event_signature(event: dict[str, Any]) -> tuple[Any, ...]:
    return _event_signature(event)
