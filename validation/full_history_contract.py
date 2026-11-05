"""Shared fail-closed contract for the expanded full-history surface."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlsplit


CLASSIFICATION_VERSION = "full-history-classification-v1"
ASSESSMENT_VERSION = "full-trade-assessment-v1"
TRADES_VERSION = "trades-all-v1"
BOOTSTRAP_PLAN_VERSION = "full-history-bootstrap-plan-v1"
EXPECTED_FULL_TRADE_COUNT = 4_808
TIMEFRAMES: tuple[str, ...] = ("1m", "5m", "15m", "1h", "4h", "1d")
STATUSES = {"drawable", "unavailable"}
ASSESSED_DATA_SCOPES = {
    "curated_history_validated",
    "full_history_validated",
    "full_history_unavailable",
}
FULL_EVENT_KEY = re.compile(r"^full:[1-9][0-9]*:(entry|exit)$")
SHA256 = re.compile(r"^[0-9a-f]{64}$")
HISTORY_CONTRACT_FIELDS = (
    "file",
    "count",
    "start",
    "end",
    "requestedStart",
    "requestedEnd",
    "source",
    "marketSymbol",
    "priceFactor",
    "sourceSegments",
)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def json_sha256(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def history_contract_sha256(symbol_record: Any) -> str | None:
    frames = symbol_record.get("timeframes") if isinstance(symbol_record, dict) else None
    if not isinstance(frames, dict) or set(frames) != set(TIMEFRAMES):
        return None
    payload: dict[str, Any] = {}
    for timeframe in TIMEFRAMES:
        frame = frames.get(timeframe)
        if not isinstance(frame, dict):
            return None
        payload[timeframe] = {field: frame.get(field) for field in HISTORY_CONTRACT_FIELDS}
    return json_sha256(payload)


def _https_url(value: Any) -> bool:
    if not isinstance(value, str) or not value:
        return False
    parsed = urlsplit(value)
    return parsed.scheme == "https" and bool(parsed.netloc) and not parsed.username and not parsed.password


def _strict_raw_cache_evidence(value: Any, canonical_url: str, evidence_root: Path | None) -> bool:
    if not isinstance(value, dict) or value.get("canonicalUrl") != canonical_url:
        return False
    cache_key = value.get("cacheKey")
    raw_sha = value.get("rawSha256")
    byte_length = value.get("rawByteLength")
    cache_path = value.get("cachePath")
    if (
        not isinstance(cache_key, str)
        or SHA256.fullmatch(cache_key) is None
        or cache_key != hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()
        or not isinstance(raw_sha, str)
        or SHA256.fullmatch(raw_sha) is None
        or not isinstance(byte_length, int)
        or isinstance(byte_length, bool)
        or byte_length <= 0
        or not isinstance(cache_path, str)
        or not cache_path.startswith("validation/market_cache/http/")
        or Path(cache_path).name != f"{cache_key}.json"
    ):
        return False
    if evidence_root is None:
        return True
    root = evidence_root.resolve()
    candidate = (root / cache_path).resolve()
    try:
        candidate.relative_to(root / "validation" / "market_cache" / "http")
    except ValueError:
        return False
    return (
        candidate.is_file()
        and candidate.stat().st_size == byte_length
        and sha256_file(candidate) == raw_sha
    )


def explicit_evidence(value: Any, evidence_root: Path | None = None) -> bool:
    """Require replayable HTTPS evidence, not a free-form assertion.

    Every evidence row binds its canonical URL to the exact cached response by
    URL hash, byte length and raw SHA-256.  When ``evidence_root`` is supplied,
    the cache file itself is re-hashed.
    """

    if not isinstance(value, list) or not value:
        return False
    for item in value:
        if not isinstance(item, dict):
            return False
        reason = item.get("reason")
        source = item.get("source")
        canonical_url = item.get("canonicalUrl")
        if (
            not isinstance(reason, str)
            or not reason.strip()
            or not isinstance(source, str)
            or not source.strip()
            or not _https_url(canonical_url)
            or not _strict_raw_cache_evidence(item.get("rawCacheEvidence"), canonical_url, evidence_root)
        ):
            return False
    return True


def validate_trade_bundle(payload: Any, expected_trade_count: int = EXPECTED_FULL_TRADE_COUNT) -> list[str]:
    """Bind a validation run to the canonical complete trade bundle."""

    errors: list[str] = []
    if not isinstance(payload, dict):
        return ["trade bundle root is not an object"]
    if payload.get("version") != TRADES_VERSION:
        errors.append(f"trade bundle version must be {TRADES_VERSION}")
    trades = payload.get("trades")
    if not isinstance(trades, list):
        return [*errors, "trade bundle has no trades array"]
    if payload.get("tradeCount") != expected_trade_count or len(trades) != expected_trade_count:
        errors.append(f"trade bundle must contain exactly {expected_trade_count} trades")
    manifest = payload.get("datasetManifest")
    if not isinstance(manifest, dict):
        errors.append("trade bundle datasetManifest is missing")
    else:
        if manifest.get("schemaVersion") != TRADES_VERSION:
            errors.append(f"datasetManifest schemaVersion must be {TRADES_VERSION}")
        if manifest.get("tradeCount") != expected_trade_count:
            errors.append("datasetManifest tradeCount does not match the full dataset")
        if manifest.get("canonicalKeyRule") != "full:<sourceRowId>":
            errors.append("datasetManifest canonicalKeyRule is not canonical")
    row_ids = [row.get("sourceRowId") for row in trades if isinstance(row, dict)]
    valid_unique_ids = (
        len(row_ids) == expected_trade_count
        and len(set(row_ids)) == expected_trade_count
        and all(isinstance(value, int) and not isinstance(value, bool) and value > 0 for value in row_ids)
    )
    if not valid_unique_ids:
        errors.append("trade bundle sourceRowId values are not unique positive integers")
    elif expected_trade_count == EXPECTED_FULL_TRADE_COUNT and set(row_ids) != set(range(1, expected_trade_count + 1)):
        errors.append("trade bundle sourceRowId set is not the complete canonical range")
    invalid_canonical_keys = [
        row.get("canonicalKey")
        for row in trades
        if not isinstance(row, dict)
        or not isinstance(row.get("sourceRowId"), int)
        or isinstance(row.get("sourceRowId"), bool)
        or row.get("canonicalKey") != f"full:{row.get('sourceRowId')}"
    ]
    if invalid_canonical_keys:
        errors.append(f"{len(invalid_canonical_keys)} trades do not satisfy canonicalKey=full:<sourceRowId>")
    canonical_keys = [
        row.get("canonicalKey")
        for row in trades
        if isinstance(row, dict) and isinstance(row.get("canonicalKey"), str)
    ]
    if len(set(canonical_keys)) != len(canonical_keys):
        errors.append("trade bundle canonicalKey values are not unique")
    invalid_scopes = [
        row.get("canonicalKey") if isinstance(row, dict) else None
        for row in trades
        if not isinstance(row, dict) or row.get("dataScopeStatus") not in ASSESSED_DATA_SCOPES
    ]
    if invalid_scopes:
        errors.append(f"{len(invalid_scopes)} trades have an unassessed or invalid dataScopeStatus")
    return errors


def validate_source_trade_bundle(
    payload: Any,
    expected_trade_count: int = EXPECTED_FULL_TRADE_COUNT,
) -> list[str]:
    """Validate the immutable imported bundle before market assessment.

    The imported workbook rows deliberately contain ``not_assessed``.  That is
    a valid *input* state, but never a publishable full-history state.  Keeping
    this entry point separate from :func:`validate_trade_bundle` prevents the
    assessor/classifier dependency cycle without weakening any final gate.
    """

    errors = validate_trade_bundle(payload, expected_trade_count)
    errors = [
        error
        for error in errors
        if "unassessed or invalid dataScopeStatus" not in error
    ]
    trades = payload.get("trades") if isinstance(payload, dict) else None
    if not isinstance(trades, list):
        return errors
    allowed = ASSESSED_DATA_SCOPES | {"not_assessed"}
    invalid = [
        row.get("canonicalKey") if isinstance(row, dict) else None
        for row in trades
        if not isinstance(row, dict) or row.get("dataScopeStatus") not in allowed
    ]
    if invalid:
        errors.append(f"{len(invalid)} source trades have an invalid dataScopeStatus")
    return errors


def validate_input_bindings(
    classification_payload: Any,
    bootstrap_plan: Any,
    *,
    trades_sha256: str | None,
    index_sha256: str | None,
    bootstrap_plan_sha256: str | None,
    classification_sha256: str | None,
) -> list[str]:
    """Require classification, bootstrap plan, trades and index to be one chain."""

    errors: list[str] = []
    hashes = {
        "trades": trades_sha256,
        "index": index_sha256,
        "bootstrapPlan": bootstrap_plan_sha256,
        "classification": classification_sha256,
    }
    for label, digest in hashes.items():
        if not isinstance(digest, str) or SHA256.fullmatch(digest) is None:
            errors.append(f"{label} input SHA-256 is missing or invalid")
    classification_inputs = classification_payload.get("inputs") if isinstance(classification_payload, dict) else None
    source_trades_sha256 = (
        classification_inputs.get("sourceTradesSha256")
        if isinstance(classification_inputs, dict)
        else None
    )
    if source_trades_sha256 is None:
        # Backwards-compatible path for pre-assessment fixtures/artifacts.
        source_trades_sha256 = trades_sha256
    elif not isinstance(source_trades_sha256, str) or SHA256.fullmatch(source_trades_sha256) is None:
        errors.append("classification sourceTradesSha256 is invalid")
    if not isinstance(bootstrap_plan, dict) or bootstrap_plan.get("schemaVersion") != BOOTSTRAP_PLAN_VERSION:
        errors.append(f"bootstrap plan schemaVersion must be {BOOTSTRAP_PLAN_VERSION}")
    else:
        plan_inputs = bootstrap_plan.get("inputs")
        if not isinstance(plan_inputs, dict) or plan_inputs.get("tradesSha256") != source_trades_sha256:
            errors.append("bootstrap plan does not bind the source trade bundle SHA-256")
        scope = bootstrap_plan.get("scope")
        target_bases = scope.get("targetBases") if isinstance(scope, dict) else None
        actions = bootstrap_plan.get("actions")
        action_bases = [action.get("baseSymbol") for action in actions if isinstance(action, dict)] if isinstance(actions, list) else []
        if (
            not isinstance(target_bases, list)
            or not target_bases
            or any(not isinstance(base, str) or not base or base != base.upper() for base in target_bases)
            or len(set(target_bases)) != len(target_bases)
        ):
            errors.append("bootstrap plan scope targetBases is missing or invalid")
        elif (
            not isinstance(actions, list)
            or len(action_bases) != len(actions)
            or len(set(action_bases)) != len(action_bases)
            or set(action_bases) != set(target_bases)
        ):
            errors.append("bootstrap plan actions do not exactly cover scope targetBases")
        elif any(
            action.get("status") not in {"ready", "unresolved"}
            for action in actions
            if isinstance(action, dict)
        ):
            errors.append("bootstrap plan action status must be ready or unresolved")
    inputs = classification_inputs
    if not isinstance(inputs, dict):
        errors.append("classification inputs binding is missing")
    else:
        expected = {
            "tradesSha256": trades_sha256,
            "indexSha256": index_sha256,
            "bootstrapPlanSha256": bootstrap_plan_sha256,
        }
        for key, digest in expected.items():
            if inputs.get(key) != digest:
                errors.append(f"classification {key} does not bind the current input")
    return errors


def validate_classification(
    payload: Any,
    dataset_bases: Iterable[str] | None = None,
    evidence_root: Path | None = None,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    errors: list[str] = []
    if not isinstance(payload, dict):
        return {}, ["classification root is not an object"]
    if payload.get("version") != CLASSIFICATION_VERSION:
        errors.append(f"classification version must be {CLASSIFICATION_VERSION}")
    raw_symbols = payload.get("symbols")
    if not isinstance(raw_symbols, dict):
        return {}, [*errors, "classification symbols is not an object"]

    symbols: dict[str, dict[str, Any]] = {}
    for raw_base, record in raw_symbols.items():
        base = str(raw_base).upper()
        if raw_base != base or not base or Path(base).name != base or "/" in base or "\\" in base:
            errors.append(f"classification has unsafe or non-canonical base: {raw_base!r}")
            continue
        if not isinstance(record, dict):
            errors.append(f"{base}: classification record is not an object")
            continue
        status = record.get("status")
        if status not in STATUSES:
            errors.append(f"{base}: status must be drawable or unavailable")
        if status == "drawable" and (
            not isinstance(record.get("historyContractSha256"), str)
            or SHA256.fullmatch(record["historyContractSha256"]) is None
        ):
            errors.append(f"{base}: drawable classification has no historyContractSha256")
        if status == "unavailable" and not explicit_evidence(record.get("evidence"), evidence_root):
            errors.append(f"{base}: unavailable classification has no explicit evidence")
        symbols[base] = record

    if dataset_bases is not None:
        expected = {str(value).upper() for value in dataset_bases if str(value).strip()}
        actual = set(symbols)
        missing = sorted(expected.difference(actual))
        extra = sorted(actual.difference(expected))
        if missing:
            errors.append("classification is missing dataset bases: " + ", ".join(missing))
        if extra:
            errors.append("classification contains bases absent from the dataset: " + ", ".join(extra))
    return symbols, errors


def validate_unavailable_events(
    payload: Any,
    evidence_root: Path | None = None,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Validate optional per-trade event exceptions for drawable bases.

    Keys deliberately stop at ``entry``/``exit``.  ``timeframes`` then makes
    the affected six-period surface explicit without copying the same evidence
    six times.
    """

    if not isinstance(payload, dict):
        return {}, ["classification root is not an object"]
    raw = payload.get("unavailableEvents", {})
    if not isinstance(raw, dict):
        return {}, ["classification unavailableEvents is not an object"]
    result: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    for key, record in raw.items():
        if not isinstance(key, str) or FULL_EVENT_KEY.fullmatch(key) is None:
            errors.append(f"invalid unavailable event key: {key!r}")
            continue
        if not isinstance(record, dict):
            errors.append(f"{key}: unavailable event record is not an object")
            continue
        if not explicit_evidence(record.get("evidence"), evidence_root):
            errors.append(f"{key}: unavailable event has no explicit evidence")
        match = FULL_EVENT_KEY.fullmatch(key)
        expected_side = match.group(1) if match else None
        row_id = record.get("sourceRowId")
        if not isinstance(row_id, int) or isinstance(row_id, bool) or row_id <= 0:
            errors.append(f"{key}: unavailable event sourceRowId is invalid")
        elif not key.startswith(f"full:{row_id}:"):
            errors.append(f"{key}: unavailable event sourceRowId does not match its key")
        if record.get("side") != expected_side:
            errors.append(f"{key}: unavailable event side does not match its key")
        base = record.get("baseSymbol")
        if not isinstance(base, str) or not base or base != base.upper():
            errors.append(f"{key}: unavailable event baseSymbol is invalid")
        if not isinstance(record.get("eventTime"), str) or not record.get("eventTime"):
            errors.append(f"{key}: unavailable event eventTime is missing")
        raw_timeframes = record.get("timeframes")
        if (
            not isinstance(raw_timeframes, list)
            or not raw_timeframes
            or any(value not in TIMEFRAMES for value in raw_timeframes)
            or len(set(raw_timeframes)) != len(raw_timeframes)
        ):
            errors.append(f"{key}: unavailable event timeframes are invalid")
            timeframes: tuple[str, ...] = ()
        else:
            timeframes = tuple(raw_timeframes)
        result[key] = {**record, "timeframes": timeframes}
    return result, errors


def resolve_public_file(public_root: Path, file_value: Any) -> Path | None:
    if not isinstance(file_value, str) or not file_value.startswith("/data/history/"):
        return None
    root = public_root.resolve()
    history_root = (root / "data" / "history").resolve()
    candidate = (root / file_value.removeprefix("/")).resolve()
    try:
        candidate.relative_to(history_root)
    except ValueError:
        return None
    return candidate


def valid_history_file_url(base: str, timeframe: str, file_value: Any) -> bool:
    """Accept canonical 1m and either legacy or receipt-versioned derived files."""

    if not isinstance(file_value, str):
        return False
    legacy = f"/data/history/{base}/{timeframe}.json"
    if file_value == legacy:
        return True
    if timeframe == "1m":
        return False
    prefix = re.escape(f"/data/history/{base}/{timeframe}.")
    return re.fullmatch(prefix + r"d[0-9a-f]{12}-[0-9a-f]{12}-[0-9a-f]{12}\.json", file_value) is not None


def resolve_indexed_history_file(
    history_root: Path,
    base: str,
    timeframe: str,
    file_value: Any,
) -> Path | None:
    """Resolve one exact legacy/versioned index URL without reparse traversal."""

    if not valid_history_file_url(base, timeframe, file_value):
        return None
    lexical_root = Path(os.path.abspath(history_root))
    relative = Path(str(file_value).removeprefix("/data/history/"))
    lexical = Path(os.path.abspath(lexical_root / relative))
    try:
        lexical.relative_to(lexical_root)
    except ValueError:
        return None
    chain = [lexical_root]
    current = lexical_root
    for part in lexical.relative_to(lexical_root).parts:
        current = current / part
        chain.append(current)
    for current in chain:
        try:
            metadata = current.lstat()
        except OSError:
            continue
        attributes = int(getattr(metadata, "st_file_attributes", 0))
        reparse_flag = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
        if current.is_symlink() or bool(attributes & reparse_flag):
            return None
    try:
        resolved_root = lexical_root.resolve(strict=True)
        resolved = lexical.resolve(strict=True)
        resolved.relative_to(resolved_root)
    except (OSError, ValueError):
        return None
    if not resolved.is_file() or not stat.S_ISREG(resolved.stat().st_mode):
        return None
    return resolved
