"""Pure semantic contract graph for the offline v9 API-repair workflow.

The v9 graph is intentionally independent from the v8 schema.  A frozen v8
result may be cited as lineage, but it is never treated as execution authority.
All discovery gaps, reviewed source overrides, effective source segments,
pieces, requests, cache eligibility and attempt budgets are recomputed here.

This module performs no filesystem or network I/O.  Callers must stable-read
and SHA-bind every referenced artifact before invoking these validators.
"""

from __future__ import annotations

import copy
import base64
import hashlib
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from typing import Any, Iterable

import build_symbol_history as builder


SCHEMA = "full-history-api-repair-plan-v9"
SOURCE_OVERRIDE_REPORT_SCHEMA = "v9-repair-source-override-evidence-report-v3"
SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA = (
    "v9-repair-source-override-report-envelope-v3"
)
SOURCE_OVERRIDE_CONTRACT_SCHEMA = "v9-repair-source-override-contract-v3"
SOURCE_OVERRIDE_IDENTITY_BOUNDARY_SCHEMA = (
    "v9-repair-source-override-identity-boundary-v1"
)
SOURCE_OVERRIDE_SUPERSEDED_COLLECTION_SCHEMA = (
    "v9-repair-source-override-superseded-collection-attempt-v2"
)
SOURCE_OVERRIDE_PREVIOUS_SUPERSEDED_COLLECTION_SCHEMA = (
    "v9-repair-source-override-superseded-collection-attempt-v1"
)
BUSINESS_UNAVAILABLE_REPORT_SCHEMA = (
    "v9-api-business-unavailable-evidence-report-v1"
)
BUSINESS_UNAVAILABLE_CONTRACT_SCHEMA = (
    "v9-api-business-unavailable-contract-v1"
)
TON_BUSINESS_MANIFEST_SCHEMA = (
    "v9-ton-business-unavailable-collection-manifest-v2"
)
TON_BUSINESS_IDENTITY_SCHEMA = (
    "v9-ton-business-unavailable-identity-evidence-v2"
)
TON_BUSINESS_REVIEW_SCHEMA = "v9-ton-business-unavailable-review-v2"
TON_BUSINESS_SUPERSEDED_COLLECTION_SCHEMA = (
    "v9-ton-business-unavailable-superseded-collection-attempt-v1"
)
RESOLUTION_SCHEMA = "full-history-api-repair-resolution-v9"
RAW_ATTEMPT_RECEIPT_SCHEMA = "full-history-api-repair-raw-attempt-receipt-v9"
TIMEFRAME = "1m"
INTERVAL_MS = 60_000
LOGICAL_PAGE_SIZE = 1_000
MAX_SINGLE_LOGICAL_API_RANGE = 1_000
GLOBAL_LOGICAL_API_PAGE_CAP = 6_500
ORDINARY_MAXIMUM_ATTEMPTS = int(builder.market.REQUEST_MAX_ATTEMPTS)
BUSINESS_PROBE_MAXIMUM_ATTEMPTS = 1
PRODUCTION_SOURCE_OVERRIDE_POLICY_SHA256 = (
    "e94cccf9d70c2e4f3f9701fb837021af70eed01639487a3336134e8b5f563a63"
)
DEFAULT_SOURCE_OVERRIDE_POLICY_SHA256 = PRODUCTION_SOURCE_OVERRIDE_POLICY_SHA256
DEFAULT_SOURCE_OVERRIDE_COUNT = 17
DEFAULT_SOURCE_OVERRIDE_MINUTES = 30_398
DEFAULT_EVIDENCE_PRESENT_JOBS = 45
DEFAULT_SOURCE_IDENTITY_ARTIFACTS = 5
DEFAULT_SOURCE_BOUNDARY_ARTIFACTS = 34
DEFAULT_SOURCE_CANDLE_ARTIFACTS = 79
DEFAULT_SOURCE_ARTIFACTS = 84
DEFAULT_ORIGINAL_JOBS_SUPERSEDED = 112
USTC_IDENTITY_BOUNDARY_MS = 1_653_796_800_000
USTC_IDENTITY_BOUNDARY = "2022-05-29T04:00:00+00:00"
USTC_IDENTITY_BOUNDARY_SOURCE = (
    "bootstrap-discovery-requested-start-source-segment-and-rare-research"
)
USTC_BYBIT_SPOT_EXPECTED_STATUS = "Trading"
USTC_RESEARCH_SHA256 = (
    "e7408cf4fcea25486a797d2a482befe035431242b0850f707b6ce9d37cccb538"
)
USTC_RESEARCH_BYTES = 21_204
USTC_RESEARCH_RECORD_SHA256 = (
    "ff252ce69c396e40a71ccb2825c3249fa9c9c10d2a2daf1c589e9f885338e0e6"
)
SUPERSEDED_COLLECTION_ERROR = "boundary-ratio-exceeds-hard-limit"
SUPERSEDED_COLLECTION_FAILURE_PHASE = "verified-report-build"
SUPERSEDED_COLLECTION_DISPOSITION = "unresolved-review-required"
PREVIOUS_SUPERSEDED_COLLECTION_ERROR = "bybit-spot-launch-time-field-unavailable"
PRODUCTION_FAILED_BOUNDARY_PROJECTIONS_SHA256 = (
    "dc9a9dac3806e4d1bc04f7c0943a17688163d7c8f404d2b047d6d5afd3b8728b"
)
PRODUCTION_REJECTED_OVERRIDE_IDS = (
    "ae5a9b7796efe6bd7a0a0889e13f9a06199a719f36de9c169b6a5f1622122a13",
    "053c63a4e877af9fd08e39f09abc207c8f9bab64b948f389ffb4489f62ede8f3",
    "761a86639c327d927b720e7af58a4ba9eb41f338af6409957849197fdeecd5f3",
)
PRODUCTION_TON_BUSINESS_POLICY_SHA256 = (
    "538b2cad1215d4e7b2fee0330cc1ca48c6e844a741eb0366d96bc51fedae0b6d"
)
PRODUCTION_TON_BUSINESS_COLLECTION_ATTEMPT_ID = (
    "b14a3a999c69ad53e492c4cccfcc623460f95348be21433880b3af0289af3023"
)
TON_BUSINESS_EXPECTED_STATUS = "Closed"
TON_BUSINESS_EXPECTED_LAUNCH_MS = 1_693_460_834_000
TON_BUSINESS_EXPECTED_DELIVERY_MS = 1_781_514_000_000
TON_BUSINESS_SUPERSEDED_FAILURE_PHASE = "identity-validation"
TON_BUSINESS_SUPERSEDED_ERROR = (
    "Bybit TONUSDT identity/base/quote/contract/status drifted"
)
TON_BUSINESS_SUPERSEDED_PROJECTION_SHA256 = (
    "b9c1134cfb95915c8f74bd6cc4b76e1fb0603d13ccce8f090f3a34c6cb2a48ec"
)
FROZEN_PRODUCTION_V8_PLAN_SHA256 = (
    "6dfb6fa600e7e774aa721d55a9d6c5d12b7112d6cad9f9e4b9bf77cb51790c28"
)
API_SOURCES = {"okx", "okx_spot", "binance", "binance_spot", "bybit", "bybit_spot"}
ADAPTER_SOURCES = {"okx", "binance", "binance_spot", "bybit", "bybit_spot"}


class V9ContractGraphError(ValueError):
    """A SHA-valid document does not describe the canonical v9 graph."""


def _fail(message: str) -> None:
    raise V9ContractGraphError(message)


def sha256_json(value: Any) -> str:
    raw = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _require_sha256(value: Any, label: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(ch not in "0123456789abcdef" for ch in value)
    ):
        _fail(f"{label} SHA-256 is malformed")
    return value


def _require_ustc_spot_trading_status(summary: Any) -> None:
    if (
        not isinstance(summary, dict)
        or summary.get("status") != USTC_BYBIT_SPOT_EXPECTED_STATUS
    ):
        _fail("USTC Bybit spot identity status is not exact Trading")


def _parse_iso_ms(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def iso_ms(value: int) -> str:
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).isoformat()


def _canonical_decimal(value: Any, label: str) -> str:
    if isinstance(value, bool):
        _fail(f"{label} is not a canonical positive decimal")
    try:
        decimal = Decimal(str(value))
    except (InvalidOperation, ValueError):
        _fail(f"{label} is not a canonical positive decimal")
    if not decimal.is_finite() or decimal <= 0:
        _fail(f"{label} is not a canonical positive decimal")
    normalized = format(decimal.normalize(), "f")
    if "." in normalized:
        normalized = normalized.rstrip("0").rstrip(".")
    return normalized or "0"


def _canonical_nonnegative_decimal(value: Any, label: str) -> str:
    if isinstance(value, bool):
        _fail(f"{label} is not a canonical nonnegative decimal")
    try:
        decimal = Decimal(str(value))
    except (InvalidOperation, ValueError):
        _fail(f"{label} is not a canonical nonnegative decimal")
    if not decimal.is_finite() or decimal < 0:
        _fail(f"{label} is not a canonical nonnegative decimal")
    if decimal == 0:
        return "0"
    normalized = format(decimal, "f")
    if "." in normalized:
        normalized = normalized.rstrip("0").rstrip(".")
    return normalized


def _validate_previous_source_collection_audit(
    value: Any, *, production_scope: bool
) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != {
        "schemaVersion", "status", "manifest", "evidenceRoot",
        "closedInventory", "error", "failedRequestId", "artifactsAdopted",
    }:
        _fail("previous superseded source collection audit fields are not exact")
    manifest = value.get("manifest")
    inventory = value.get("closedInventory")
    if (
        value.get("schemaVersion")
        != SOURCE_OVERRIDE_PREVIOUS_SUPERSEDED_COLLECTION_SCHEMA
        or value.get("status") != "failed"
        or value.get("error") != PREVIOUS_SUPERSEDED_COLLECTION_ERROR
        or value.get("artifactsAdopted") is not False
        or not isinstance(value.get("evidenceRoot"), str)
        or not value["evidenceRoot"]
        or not isinstance(manifest, dict)
        or set(manifest) != {"path", "sha256", "bytes", "manifestSha256"}
        or type(manifest.get("bytes")) is not int
        or int(manifest["bytes"]) <= 0
        or not isinstance(inventory, dict)
        or set(inventory) != {
            "rawFiles", "receiptFiles", "files", "bytes", "treeSha256"
        }
        or inventory.get("rawFiles") != 93
        or inventory.get("receiptFiles") != 93
        or inventory.get("files") != 186
        or type(inventory.get("bytes")) is not int
        or int(inventory["bytes"]) <= 0
    ):
        _fail("previous superseded source collection audit is malformed")
    for label, candidate in (
        ("previous superseded manifest file", manifest.get("sha256")),
        ("previous superseded manifest semantic", manifest.get("manifestSha256")),
        ("previous superseded inventory", inventory.get("treeSha256")),
        ("previous superseded failed request", value.get("failedRequestId")),
    ):
        _require_sha256(candidate, label)
    if production_scope and (
        not str(manifest.get("path") or "").replace("\\", "/").endswith(
            "/validation/evidence/v9-repair-source-overrides-20260815.manifest.json"
        )
        or manifest.get("sha256")
        != "9eafc3c57297baa0055b4eb0dba5e3a5cc9ae044b8b823db441ca4a28e1dc8ba"
        or manifest.get("bytes") != 99_143
        or manifest.get("manifestSha256")
        != "5e67c7b34a3a38c059a004de7ecfdab4e129ad4926d1ef0c8b2d3bfd1e0bf5ee"
        or not value["evidenceRoot"].replace("\\", "/").endswith(
            "/validation/evidence/v9-repair-source-overrides-20260815"
        )
        or inventory != {
            "rawFiles": 93,
            "receiptFiles": 93,
            "files": 186,
            "bytes": 2_022_131,
            "treeSha256": "7d8a21856ef10b37b6aef03495554fd33b1764fd3ed77529f107d78ba5cf749d",
        }
        or value.get("failedRequestId")
        != "7a950f0aa03993488163cf12ec34e153fe1ddcf79c34aceabeb823f788cc2ece"
    ):
        _fail("embedded production retry00 collection audit drifted")
    return copy.deepcopy(value)


def _validate_failed_boundary_projection(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != {
        "overrideId", "baseSymbol", "originalGapId", "start", "end",
        "rejectedRule", "side", "requestId", "canonicalUrl", "original",
        "replacement", "fieldRatios", "maximumRatio", "threshold",
        "disposition",
    }:
        _fail("failed source-override boundary projection fields are not exact")
    for label, candidate in (
        ("rejected override", value.get("overrideId")),
        ("rejected gap", value.get("originalGapId")),
        ("rejected boundary request", value.get("requestId")),
    ):
        _require_sha256(candidate, label)
    start = _parse_iso_ms(value.get("start"))
    end = _parse_iso_ms(value.get("end"))
    rule = value.get("rejectedRule")
    if (
        start is None
        or end is None
        or end <= start
        or iso_ms(start) != value.get("start")
        or iso_ms(end) != value.get("end")
        or value.get("side") not in {"previous", "following"}
        or not isinstance(value.get("canonicalUrl"), str)
        or not value["canonicalUrl"].startswith("https://")
        or value.get("threshold") != "0.01"
        or value.get("disposition") != SUPERSEDED_COLLECTION_DISPOSITION
        or not isinstance(rule, dict)
        or set(rule) != {
            "baseSymbol", "start", "end", "originalContractSource",
            "originalAdapterSource", "originalMarketSymbol",
            "replacementContractSource", "replacementAdapterSource",
            "replacementMarketSymbol", "priceFactor",
        }
        or rule.get("baseSymbol") != value.get("baseSymbol")
        or rule.get("start") != value.get("start")
        or rule.get("end") != value.get("end")
        or rule.get("priceFactor") != "1"
    ):
        _fail("failed source-override boundary identity/rule drifted")
    original = value.get("original")
    replacement = value.get("replacement")
    row_keys = {"timestampMs", "open", "high", "low", "close", "volume"}
    if (
        not isinstance(original, dict)
        or set(original) != row_keys
        or not isinstance(replacement, dict)
        or set(replacement) != row_keys
        or type(original.get("timestampMs")) is not int
        or original.get("timestampMs") != replacement.get("timestampMs")
    ):
        _fail("failed source-override boundary rows drifted")
    ratios: dict[str, str] = {}
    with localcontext() as context:
        context.prec = 50
        for field in ("open", "high", "low", "close"):
            original_text = _canonical_decimal(
                original.get(field), f"failed original {field}"
            )
            replacement_text = _canonical_decimal(
                replacement.get(field), f"failed replacement {field}"
            )
            denominator = Decimal(original_text)
            ratio = abs(Decimal(replacement_text) - denominator) / denominator
            ratios[field] = _canonical_nonnegative_decimal(
                ratio, f"failed {field} ratio"
            )
    _canonical_nonnegative_decimal(original.get("volume"), "failed original volume")
    _canonical_nonnegative_decimal(
        replacement.get("volume"), "failed replacement volume"
    )
    maximum = max(Decimal(candidate) for candidate in ratios.values())
    maximum_text = _canonical_nonnegative_decimal(maximum, "failed maximum ratio")
    if (
        value.get("fieldRatios") != ratios
        or value.get("maximumRatio") != maximum_text
        or maximum <= Decimal("0.01")
    ):
        _fail("failed source-override boundary ratios do not prove >1%")
    return copy.deepcopy(value)


def _validate_superseded_source_collection_audit(
    value: Any, *, production_scope: bool
) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != {
        "schemaVersion", "status", "failurePhase", "manifest", "evidenceRoot",
        "closedInventory", "collectionAttemptId", "collectionCompletedRequests",
        "totalRequests", "publishedArtifacts", "error",
        "failedBoundaryProjections", "failedBoundaryProjectionsSha256",
        "supersedesPreviousCollectionAttempt", "artifactsAdopted",
    }:
        _fail("superseded source collection audit fields are not exact")
    manifest = value.get("manifest")
    inventory = value.get("closedInventory")
    projections = value.get("failedBoundaryProjections")
    if (
        value.get("schemaVersion")
        != SOURCE_OVERRIDE_SUPERSEDED_COLLECTION_SCHEMA
        or value.get("status") != "failed"
        or value.get("failurePhase") != SUPERSEDED_COLLECTION_FAILURE_PHASE
        or value.get("error") != SUPERSEDED_COLLECTION_ERROR
        or value.get("artifactsAdopted") is not False
        or value.get("collectionCompletedRequests") != 93
        or value.get("totalRequests") != 93
        or value.get("publishedArtifacts")
        != {"report": False, "overrideContract": False, "bundle": False}
        or not isinstance(value.get("evidenceRoot"), str)
        or not value["evidenceRoot"]
        or not isinstance(manifest, dict)
        or set(manifest) != {"path", "sha256", "bytes", "manifestSha256"}
        or type(manifest.get("bytes")) is not int
        or int(manifest["bytes"]) <= 0
        or not isinstance(inventory, dict)
        or set(inventory) != {
            "rawFiles", "receiptFiles", "files", "bytes", "treeSha256"
        }
        or inventory.get("rawFiles") != 93
        or inventory.get("receiptFiles") != 93
        or inventory.get("files") != 186
        or type(inventory.get("bytes")) is not int
        or int(inventory["bytes"]) <= 0
        or not isinstance(projections, list)
        or len(projections) != 3
    ):
        _fail("superseded source collection audit is malformed")
    for label, candidate in (
        ("superseded manifest file", manifest.get("sha256")),
        ("superseded manifest semantic", manifest.get("manifestSha256")),
        ("superseded collection attempt", value.get("collectionAttemptId")),
        ("superseded inventory", inventory.get("treeSha256")),
    ):
        _require_sha256(candidate, label)
    validated = [_validate_failed_boundary_projection(item) for item in projections]
    projection_sha = sha256_json(validated)
    if (
        value.get("failedBoundaryProjectionsSha256") != projection_sha
        or len({item["overrideId"] for item in validated}) != 3
        or len({item["requestId"] for item in validated}) != 3
    ):
        _fail("superseded failed-boundary projection binding drifted")
    _validate_previous_source_collection_audit(
        value.get("supersedesPreviousCollectionAttempt"),
        production_scope=production_scope,
    )
    if production_scope and (
        not str(manifest.get("path") or "").replace("\\", "/").endswith(
            "/validation/evidence/v9-repair-source-overrides-20260815-retry01.manifest.json"
        )
        or manifest.get("sha256")
        != "08f5c58c7a864dac4076f4e20fcdbd2d2b50ce57d50ace4aafad1a4268c34d32"
        or manifest.get("bytes") != 102_932
        or manifest.get("manifestSha256")
        != "3e55a52386a251161e91412e2613b63cc02bbc499ebe13702c41ccce81ac9095"
        or value.get("collectionAttemptId")
        != "09482d63408f34fa1d5b170131a5ea68f44976a3e9b1b8efc88ef066eb21abfb"
        or not value["evidenceRoot"].replace("\\", "/").endswith(
            "/validation/evidence/v9-repair-source-overrides-20260815-retry01"
        )
        or inventory != {
            "rawFiles": 93,
            "receiptFiles": 93,
            "files": 186,
            "bytes": 2_031_152,
            "treeSha256": "85786d28c9ef6797d7980ca11eceb4c689bb79bbee25f6dd43558ae58ca62009",
        }
        or projection_sha != PRODUCTION_FAILED_BOUNDARY_PROJECTIONS_SHA256
        or tuple(item["overrideId"] for item in validated)
        != PRODUCTION_REJECTED_OVERRIDE_IDS
    ):
        _fail("superseded production retry01 source collection audit drifted")
    return copy.deepcopy(value)


def _adapter_source(source: str) -> str:
    return "okx" if source == "okx_spot" else source


def _normalized_discovery_segments(
    action: dict[str, Any], base: str
) -> list[dict[str, Any]]:
    values = action.get("sourceSegments")
    if not isinstance(values, list) or not values:
        _fail(f"discovery action has no source segments: {base}")
    segments: list[dict[str, Any]] = []
    for index, raw in enumerate(values):
        if not isinstance(raw, dict):
            _fail(f"invalid discovery source segment: {base}")
        start = _parse_iso_ms(raw.get("start"))
        end = _parse_iso_ms(raw.get("end"))
        source = str(raw.get("source") or "")
        adapter = _adapter_source(source)
        symbol = str(raw.get("marketSymbol") or "")
        factor = _canonical_decimal(raw.get("priceFactor", 1), "source price factor")
        if (
            start is None
            or end is None
            or end <= start
            or start % INTERVAL_MS
            or end % INTERVAL_MS
            or source not in API_SOURCES
            or adapter not in ADAPTER_SOURCES
            or not symbol
        ):
            _fail(f"invalid discovery source segment: {base}")
        segments.append({
            "segmentIndex": index,
            "source": source,
            "adapterSource": adapter,
            "marketSymbol": symbol,
            "priceFactor": factor,
            "startMs": start,
            "endExclusiveMs": end,
            "start": iso_ms(start),
            "end": iso_ms(end),
        })
    segments.sort(key=lambda item: (int(item["startMs"]), int(item["endExclusiveMs"])))
    for left, right in zip(segments, segments[1:]):
        if int(right["startMs"]) < int(left["endExclusiveMs"]):
            _fail(f"overlapping discovery source segments: {base}")
    return segments


def _validate_raw_gap(item: Any) -> dict[str, Any]:
    expected = {
        "baseSymbol", "kind", "startMs", "endExclusiveMs", "start", "end",
        "minutes", "rawPreviousMs", "rawFollowingMs", "rawPrevious",
        "rawFollowing", "gapId",
    }
    if not isinstance(item, dict) or set(item) != expected:
        _fail("raw gap fields are not canonical")
    base = str(item.get("baseSymbol") or "").upper()
    start = item.get("startMs")
    end = item.get("endExclusiveMs")
    if (
        not base
        or item.get("kind") not in {"internal", "leading", "trailing", "empty"}
        or type(start) is not int
        or type(end) is not int
        or end <= start
        or start % INTERVAL_MS
        or end % INTERVAL_MS
        or item.get("start") != iso_ms(start)
        or item.get("end") != iso_ms(end)
        or item.get("minutes") != (end - start) // INTERVAL_MS
    ):
        _fail(f"raw gap bounds are not canonical: {base}")
    for ms_key, iso_key in (
        ("rawPreviousMs", "rawPrevious"),
        ("rawFollowingMs", "rawFollowing"),
    ):
        value = item.get(ms_key)
        if value is not None and type(value) is not int:
            _fail(f"raw gap boundary type drifted: {base}")
        if item.get(iso_key) != (iso_ms(value) if value is not None else None):
            _fail(f"raw gap boundary ISO drifted: {base}")
    core = {key: copy.deepcopy(value) for key, value in item.items() if key != "gapId"}
    if item.get("gapId") != sha256_json(core):
        _fail(f"raw gap ID is not derived from its core: {base}")
    return copy.deepcopy(item)


def _required_event_intersection(
    action: dict[str, Any], start: int, end_exclusive: int
) -> list[str]:
    result: list[str] = []
    values = action.get("requiredEventMinutes", [])
    if not isinstance(values, list):
        _fail("required event minutes are malformed")
    for raw in values:
        minute = _parse_iso_ms(raw)
        if minute is None or minute % INTERVAL_MS:
            _fail("required event minute is malformed")
        if start <= minute < end_exclusive:
            result.append(str(raw))
    return sorted(result)


def _original_piece_core(
    base: str,
    gap: dict[str, Any],
    segment: dict[str, Any],
    start: int,
    end_exclusive: int,
) -> dict[str, Any]:
    return {
        "baseSymbol": base,
        "gapId": str(gap["gapId"]),
        "gapKind": str(gap["kind"]),
        "segmentIndex": int(segment["segmentIndex"]),
        "contractSource": str(segment["source"]),
        "source": str(segment["adapterSource"]),
        "marketSymbol": str(segment["marketSymbol"]),
        # v8 used a JSON number for this hash input.  Preserve that historical
        # owner identity solely for the reviewed evidence cross-binding.
        "priceFactor": float(Decimal(str(segment["priceFactor"]))),
        "startMs": start,
        "endExclusiveMs": end_exclusive,
        "start": iso_ms(start),
        "end": iso_ms(end_exclusive),
        "minutes": (end_exclusive - start) // INTERVAL_MS,
    }


def _expected_original_piece(
    base: str,
    gap: dict[str, Any],
    segments: list[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]]:
    matches = [
        segment for segment in segments
        if int(segment["startMs"]) <= int(gap["startMs"])
        and int(segment["endExclusiveMs"]) >= int(gap["endExclusiveMs"])
    ]
    if len(matches) != 1:
        _fail(f"reviewed source override does not lie in one original segment: {base}")
    segment = matches[0]
    core = _original_piece_core(
        base, gap, segment, int(gap["startMs"]), int(gap["endExclusiveMs"])
    )
    return segment, {**core, "sourcePieceId": sha256_json(core)}


def _validate_source_identity_boundary_and_failed_audit(
    report: dict[str, Any],
    overrides: list[dict[str, Any]],
    actions: dict[str, dict[str, Any]],
    orchestration: dict[str, Any],
) -> dict[str, Any] | None:
    boundaries = report.get("identityBoundaries")
    if not isinstance(boundaries, list):
        _fail("source override identity-boundary authorities are malformed")
    spot_overrides = [
        item
        for item in overrides
        if item.get("replacementContractSource") == "bybit_spot"
    ]
    production_scope = (
        report.get("policy", {}).get("policySha256")
        == PRODUCTION_SOURCE_OVERRIDE_POLICY_SHA256
        and report.get("bindings", {}).get("frozenV8Plan", {}).get("sha256")
        == FROZEN_PRODUCTION_V8_PLAN_SHA256
    )
    if spot_overrides:
        if (
            len(spot_overrides) != 1
            or spot_overrides[0].get("baseSymbol") != "USTC"
            or spot_overrides[0].get("replacementAdapterSource") != "bybit_spot"
            or spot_overrides[0].get("replacementMarketSymbol") != "USTCUSDT"
            or int(spot_overrides[0].get("startMs", -1)) <= USTC_IDENTITY_BOUNDARY_MS
            or len(boundaries) != 1
        ):
            _fail("only the exact post-boundary USTC Bybit spot override is admissible")
        boundary = boundaries[0]
        expected_keys = {
            "schemaVersion", "baseSymbol", "replacementContractSource",
            "replacementAdapterSource", "replacementMarketSymbol", "boundary",
            "boundaryMs", "identityBoundarySource", "discoveryPlan",
            "discoveryRequestedStart", "discoveryActionSourceSegment",
            "discoveryFrameSourceSegment", "researchEvidence", "identitySource",
        }
        if not isinstance(boundary, dict) or set(boundary) != expected_keys:
            _fail("USTC identity-boundary authority fields are not exact")
        discovery_ref = boundary.get("discoveryPlan")
        bootstrap_ref = orchestration.get("bootstrapPlan")
        action = actions.get("USTC")
        frame = action.get("frameTemplate") if isinstance(action, dict) else None
        action_segments = action.get("sourceSegments") if isinstance(action, dict) else None
        frame_segments = frame.get("sourceSegments") if isinstance(frame, dict) else None
        if (
            boundary.get("schemaVersion")
            != SOURCE_OVERRIDE_IDENTITY_BOUNDARY_SCHEMA
            or boundary.get("baseSymbol") != "USTC"
            or boundary.get("replacementContractSource") != "bybit_spot"
            or boundary.get("replacementAdapterSource") != "bybit_spot"
            or boundary.get("replacementMarketSymbol") != "USTCUSDT"
            or boundary.get("boundary") != USTC_IDENTITY_BOUNDARY
            or boundary.get("boundaryMs") != USTC_IDENTITY_BOUNDARY_MS
            or boundary.get("identityBoundarySource")
            != USTC_IDENTITY_BOUNDARY_SOURCE
            or boundary.get("discoveryRequestedStart") != USTC_IDENTITY_BOUNDARY
            or not isinstance(discovery_ref, dict)
            or set(discovery_ref) != {"path", "sha256", "bytes"}
            or not isinstance(bootstrap_ref, dict)
            or discovery_ref.get("path") != bootstrap_ref.get("path")
            or discovery_ref.get("sha256") != bootstrap_ref.get("sha256")
            or type(discovery_ref.get("bytes")) is not int
            or int(discovery_ref["bytes"]) <= 0
            or not isinstance(frame, dict)
            or frame.get("requestedStart") != USTC_IDENTITY_BOUNDARY
            or not isinstance(action_segments, list)
            or not isinstance(frame_segments, list)
            or not action_segments
            or not frame_segments
            or action_segments[0] != frame_segments[0]
            or boundary.get("discoveryActionSourceSegment") != action_segments[0]
            or boundary.get("discoveryFrameSourceSegment") != frame_segments[0]
        ):
            _fail("USTC identity boundary lost its bootstrap discovery authority")
        first_segment = action_segments[0]
        if (
            first_segment.get("source") != "okx_spot"
            or first_segment.get("marketSymbol") != "USTC-USDT"
            or first_segment.get("start") != USTC_IDENTITY_BOUNDARY
        ):
            _fail("USTC discovery first source segment no longer proves the boundary")
        research = boundary.get("researchEvidence")
        rare = action.get("rareSourceResearch")
        if (
            not isinstance(research, dict)
            or set(research) != {"path", "sha256", "bytes", "symbolRecordSha256"}
            or research.get("sha256") != USTC_RESEARCH_SHA256
            or research.get("bytes") != USTC_RESEARCH_BYTES
            or research.get("symbolRecordSha256") != USTC_RESEARCH_RECORD_SHA256
            or not str(research.get("path") or "").replace("\\", "/").endswith(
                "/validation/reports/rare_symbol_source_research.json"
            )
            or not isinstance(rare, dict)
            or rare.get("status") != "available"
            or rare.get("path") != "validation/reports/rare_symbol_source_research.json"
            or rare.get("sha256") != research.get("sha256")
            or rare.get("byteLength") != research.get("bytes")
        ):
            _fail("USTC identity boundary lost its rare-research authority")
        identity = boundary.get("identitySource")
        if (
            not isinstance(identity, dict)
            or set(identity) != {
                "source", "marketSymbol", "identityUrl", "finding",
                "expectedStatus", "firstRealCandle", "startBoundary",
            }
            or identity.get("source") != "bybit_spot"
            or identity.get("marketSymbol") != "USTCUSDT"
            or identity.get("identityUrl")
            != "https://api.bybit.com/v5/market/instruments-info?category=spot&symbol=USTCUSDT"
            or identity.get("finding")
            != "Bybit metadata returns category spot, symbol USTCUSDT, baseCoin USTC and quoteCoin USDT."
            or identity.get("expectedStatus") != USTC_BYBIT_SPOT_EXPECTED_STATUS
            or identity.get("firstRealCandle") != USTC_IDENTITY_BOUNDARY
            or identity.get("startBoundary") != "asset-identity-not-before"
        ):
            _fail("USTC identity source projection drifted")
        candidates = [
            item
            for item in action.get("candidateEvidence", [])
            if isinstance(item, dict)
            and item.get("source") == "bybit_spot"
            and item.get("marketSymbol") == "USTCUSDT"
            and item.get("researchOverride") is True
        ]
        if len(candidates) != 1:
            _fail("USTC discovery research override is missing or duplicated")
        candidate_identity = candidates[0].get("identityEvidence")
        candidate_first = candidates[0].get("firstReal")
        if (
            candidates[0].get("eligibleHistory") is not True
            or not isinstance(candidate_identity, dict)
            or candidate_identity.get("finding") != identity["finding"]
            or not isinstance(candidate_first, dict)
            or candidate_first.get("firstRealCandle") != USTC_IDENTITY_BOUNDARY
            or candidate_first.get("startBoundary") != "asset-identity-not-before"
        ):
            _fail("USTC discovery research override projection drifted")
    else:
        boundary = None
        if boundaries:
            _fail("identity-boundary authority exists without a Bybit spot override")
    if production_scope and boundary is None:
        _fail("frozen source-override policy lost the USTC identity boundary")

    superseded = _validate_superseded_source_collection_audit(
        report.get("supersedesCollectionAttempt"),
        production_scope=production_scope,
    )
    rejected_ids = {
        item["overrideId"] for item in superseded["failedBoundaryProjections"]
    }
    retained_ids = {str(item.get("overrideId")) for item in overrides}
    if rejected_ids & retained_ids:
        _fail("a >1% rejected source override was retained in the v9 contract")
    return copy.deepcopy(boundary) if boundary is not None else None

def _validate_source_override_report(
    report: Any,
    actions: dict[str, dict[str, Any]],
    actionable_by_id: dict[str, dict[str, Any]],
    discovery_segments: dict[str, list[dict[str, Any]]],
    orchestration: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, dict[str, Any]]]:
    if not isinstance(report, dict) or set(report) != {
        "schemaVersion", "status", "collectionAttemptId", "manifest", "bindings", "policy",
        "identityBoundaries", "supersedesCollectionAttempt",
        "artifacts", "overrides", "counts", "overrideContract",
        "overrideContractSha256",
    } or report.get("schemaVersion") != SOURCE_OVERRIDE_REPORT_SCHEMA:
        _fail("reviewed source override evidence schema drifted")
    if report.get("status") != "verified":
        _fail("reviewed source override evidence is not verified")
    _require_sha256(report.get("collectionAttemptId"), "source collection attempt ID")
    policy = report.get("policy")
    if (
        not isinstance(policy, dict)
        or policy.get("policySha256") != DEFAULT_SOURCE_OVERRIDE_POLICY_SHA256
    ):
        _fail("reviewed source override policy is not the frozen v9 default scope")
    override_contract = report.get("overrideContract")
    if (
        not isinstance(override_contract, dict)
        or set(override_contract) != {
            "schemaVersion", "resolutionKind", "policySha256", "overrides",
            "evidencePresentJobs", "counts"
        }
        or override_contract.get("schemaVersion") != SOURCE_OVERRIDE_CONTRACT_SCHEMA
        or override_contract.get("resolutionKind") != "reviewed-source-override"
        or override_contract.get("policySha256")
        != DEFAULT_SOURCE_OVERRIDE_POLICY_SHA256
        or not isinstance(override_contract.get("overrides"), list)
        or report.get("overrideContractSha256") != sha256_json(override_contract)
    ):
        _fail("reviewed source override contract binding drifted")
    overrides = copy.deepcopy(override_contract["overrides"])
    expected_keys = {
        "overrideId", "baseSymbol", "originalGapId", "originalSourcePieceId",
        "originalJobIds",
        "originalGapKind", "originalSegmentIndex", "originalContractSource",
        "originalAdapterSource", "originalMarketSymbol", "startMs",
        "endExclusiveMs", "start", "end", "minutes",
        "replacementContractSource", "replacementAdapterSource",
        "replacementMarketSymbol", "priceFactor", "identityEvidenceSha256",
        "candidateEvidenceSha256", "boundaryEvidence",
        "requiredEventIntersection",
    }
    seen_ids: set[str] = set()
    seen_gaps: set[str] = set()
    previous_order: tuple[str, int, str] | None = None
    for override in overrides:
        if not isinstance(override, dict) or set(override) != expected_keys:
            _fail("source override fields are not exact")
        base = str(override.get("baseSymbol") or "").upper()
        gap_id = str(override.get("originalGapId") or "")
        gap = actionable_by_id.get(gap_id)
        if gap is None or gap.get("baseSymbol") != base or base not in actions:
            _fail("source override references another/non-actionable gap")
        if gap.get("kind") != "internal" or override.get("originalGapKind") != "internal":
            _fail(f"source override is not an internal gap: {base}")
        if (
            override.get("startMs") != gap.get("startMs")
            or override.get("endExclusiveMs") != gap.get("endExclusiveMs")
            or override.get("start") != gap.get("start")
            or override.get("end") != gap.get("end")
            or override.get("minutes") != gap.get("minutes")
        ):
            _fail(f"source override is not the exact original gap: {base}")
        segment, original_piece = _expected_original_piece(
            base, gap, discovery_segments[base]
        )
        if (
            override.get("originalSourcePieceId") != original_piece["sourcePieceId"]
            or override.get("originalSegmentIndex") != segment["segmentIndex"]
            or override.get("originalContractSource") != segment["source"]
            or override.get("originalAdapterSource") != segment["adapterSource"]
            or override.get("originalMarketSymbol") != segment["marketSymbol"]
        ):
            _fail(f"source override original owner drifted: {base}")
        replacement_source = str(override.get("replacementContractSource") or "")
        replacement_adapter = str(override.get("replacementAdapterSource") or "")
        if (
            replacement_source not in API_SOURCES
            or replacement_adapter != _adapter_source(replacement_source)
            or replacement_adapter not in ADAPTER_SOURCES
            or not str(override.get("replacementMarketSymbol") or "")
            or override.get("priceFactor")
            != _canonical_decimal(override.get("priceFactor"), "override factor")
        ):
            _fail(f"source override replacement owner drifted: {base}")
        for field in ("identityEvidenceSha256", "candidateEvidenceSha256"):
            _require_sha256(override.get(field), f"source override {field}")
        if not isinstance(override.get("boundaryEvidence"), dict):
            _fail(f"source override boundary evidence is missing: {base}")
        required = _required_event_intersection(
            actions[base], int(gap["startMs"]), int(gap["endExclusiveMs"])
        )
        if required or override.get("requiredEventIntersection") != required:
            _fail(f"source override intersects a required event: {base}")
        override_id = str(override.get("overrideId") or "")
        _require_sha256(override_id, "reviewed source override ID")
        original_jobs = []
        original_piece_core = {key: value for key, value in original_piece.items() if key != "sourcePieceId"}
        original_piece_for_partition = {
            **original_piece_core,
            "sourcePieceId": original_piece["sourcePieceId"],
        }
        authorization = (
            "preauthorized-bounded-range"
            if _piece_is_preauthorized(orchestration, original_piece_for_partition)
            else "review-required"
        )
        for page_index, request in enumerate(_partition_piece({
            "contractSource": original_piece["contractSource"],
            "source": original_piece["source"],
            "marketSymbol": original_piece["marketSymbol"],
            "priceFactor": _canonical_decimal(original_piece["priceFactor"], "original factor"),
            "startMs": original_piece["startMs"],
            "endExclusiveMs": original_piece["endExclusiveMs"],
        })):
            job_core = {
                "baseSymbol": base,
                "gapId": gap_id,
                "gapKind": "internal",
                "sourcePieceId": original_piece["sourcePieceId"],
                "pageIndex": page_index,
                "contractSource": request["contractSource"],
                "source": request["source"],
                "marketSymbol": request["marketSymbol"],
                "priceFactor": float(Decimal(request["priceFactor"])),
                "start": int(request["start"]),
                "end": int(request["end"]),
                "startIso": iso_ms(int(request["start"])),
                "endInclusiveIso": iso_ms(int(request["end"])),
                "endExclusive": int(request["end"]) + INTERVAL_MS,
                "endExclusiveIso": iso_ms(int(request["end"]) + INTERVAL_MS),
                "canonicalUrl": request["canonicalUrl"],
                "authorizationStatus": authorization,
            }
            original_jobs.append(sha256_json(job_core))
        if override.get("originalJobIds") != original_jobs:
            _fail(f"source override original job IDs drifted: {base}")
        if override_id in seen_ids or gap_id in seen_gaps:
            _fail("source override IDs/gaps are duplicated")
        seen_ids.add(override_id)
        seen_gaps.add(gap_id)
        order = (base, int(gap["startMs"]), override_id)
        if previous_order is not None and order < previous_order:
            _fail("source overrides are not in canonical order")
        previous_order = order
    identity_boundary = _validate_source_identity_boundary_and_failed_audit(
        report, overrides, actions, orchestration
    )
    declared = report.get("overrides")
    if not isinstance(declared, list) or [item.get("overrideId") for item in declared if isinstance(item, dict)] != [
        item["overrideId"] for item in overrides
    ]:
        _fail("source override report/contract ID projections differ")
    declared_by_id = {
        str(item.get("overrideId")): item for item in declared if isinstance(item, dict)
    }
    for override in overrides:
        evidence = declared_by_id.get(str(override["overrideId"]))
        if (
            not isinstance(evidence, dict)
            or set(evidence) != {
                "overrideId", "baseSymbol", "start", "end", "identityEvidence",
                "identityEvidenceSha256", "candidateEvidence", "candidateEvidenceSha256",
            }
            or evidence.get("baseSymbol") != override["baseSymbol"]
            or evidence.get("start") != override["start"]
            or evidence.get("end") != override["end"]
            or evidence.get("identityEvidenceSha256") != override["identityEvidenceSha256"]
            or evidence.get("candidateEvidenceSha256") != override["candidateEvidenceSha256"]
            or sha256_json(evidence.get("identityEvidence")) != override["identityEvidenceSha256"]
            or sha256_json(evidence.get("candidateEvidence")) != override["candidateEvidenceSha256"]
        ):
            _fail("source override semantic evidence projection drifted")
        if identity_boundary is not None:
            identity_core = evidence.get("identityEvidence")
            summary_value = (
                identity_core.get("summary") if isinstance(identity_core, dict) else None
            )
            replacement = str(override.get("replacementContractSource") or "")
            if replacement == "bybit_spot":
                _require_ustc_spot_trading_status(summary_value)
                expected_boundary_summary = {
                    "schemaVersion": SOURCE_OVERRIDE_IDENTITY_BOUNDARY_SCHEMA,
                    "boundary": USTC_IDENTITY_BOUNDARY,
                    "boundaryMs": USTC_IDENTITY_BOUNDARY_MS,
                    "source": USTC_IDENTITY_BOUNDARY_SOURCE,
                    "discoveryPlan": copy.deepcopy(identity_boundary["discoveryPlan"]),
                    "discoveryRequestedStart": USTC_IDENTITY_BOUNDARY,
                    "discoveryActionSourceSegment": copy.deepcopy(
                        identity_boundary["discoveryActionSourceSegment"]
                    ),
                    "discoveryFrameSourceSegment": copy.deepcopy(
                        identity_boundary["discoveryFrameSourceSegment"]
                    ),
                    "researchEvidence": copy.deepcopy(
                        identity_boundary["researchEvidence"]
                    ),
                    "identitySource": copy.deepcopy(identity_boundary["identitySource"]),
                }
                if (
                    not isinstance(summary_value, dict)
                    or summary_value.get("venue") != "bybit"
                    or summary_value.get("category") != "spot"
                    or summary_value.get("marketSymbol") != "USTCUSDT"
                    or summary_value.get("baseAsset") != "USTC"
                    or summary_value.get("quoteAsset") != "USDT"
                    or summary_value.get("contractType") != "spot"
                    or summary_value.get("launchTimeAvailability")
                    not in {"not-returned", "returned-and-valid"}
                    or not _require_sha256(
                        summary_value.get("identityRowSha256"),
                        "USTC identity row",
                    )
                    or summary_value.get("identityBoundarySource")
                    != expected_boundary_summary
                ):
                    _fail("USTC spot identity evidence lost its explicit era boundary")
                launch = summary_value.get("launchTimeMs")
                if summary_value["launchTimeAvailability"] == "not-returned":
                    if launch is not None:
                        _fail("USTC absent spot launchTime was replaced by an inferred value")
                elif (
                    type(launch) is not int
                    or launch <= 0
                    or launch > int(override["startMs"])
                ):
                    _fail("USTC returned spot launchTime is invalid for the reviewed gap")
            elif replacement == "bybit":
                if (
                    not isinstance(summary_value, dict)
                    or summary_value.get("launchTimeAvailability")
                    != "returned-and-valid"
                    or type(summary_value.get("launchTimeMs")) is not int
                    or int(summary_value["launchTimeMs"]) <= 0
                    or int(summary_value["launchTimeMs"])
                    > int(override["startMs"])
                ):
                    _fail("Bybit linear identity lost its mandatory launchTime")
    counts = report.get("counts")
    if not isinstance(counts, dict):
        _fail("source override report counts are malformed")
    production_scope = (
        report.get("policy", {}).get("policySha256")
        == PRODUCTION_SOURCE_OVERRIDE_POLICY_SHA256
        and report.get("bindings", {}).get("frozenV8Plan", {}).get("sha256")
        == FROZEN_PRODUCTION_V8_PLAN_SHA256
    )
    if (
        counts.get("overrides") != len(overrides)
        or counts.get("expectedMinutes") != sum(int(item["minutes"]) for item in overrides)
        or counts.get("missingMinutes") != 0
        or counts.get("extraMinutes") != 0
        or counts.get("duplicateMinutes") != 0
        or counts.get("eventIntersections") != 0
    ):
        _fail("source override report counts do not prove exact coverage")
    contract_counts = override_contract.get("counts")
    if contract_counts != {
        "overrides": DEFAULT_SOURCE_OVERRIDE_COUNT,
        "minutes": DEFAULT_SOURCE_OVERRIDE_MINUTES,
        "evidencePresentJobs": DEFAULT_EVIDENCE_PRESENT_JOBS,
        "requiredEventIntersections": 0,
    }:
        _fail("source override contract counts drifted")
    if (
        len(overrides) != DEFAULT_SOURCE_OVERRIDE_COUNT
        or sum(int(item["minutes"]) for item in overrides)
        != DEFAULT_SOURCE_OVERRIDE_MINUTES
        or counts.get("overrides") != DEFAULT_SOURCE_OVERRIDE_COUNT
        or counts.get("expectedMinutes") != DEFAULT_SOURCE_OVERRIDE_MINUTES
        or counts.get("repairCandleArtifacts") != DEFAULT_EVIDENCE_PRESENT_JOBS
    ):
        _fail("source override report scope/counts differ from frozen v9 policy")
    if production_scope and any(
        counts.get(key) != expected
        for key, expected in {
            "identityArtifacts": DEFAULT_SOURCE_IDENTITY_ARTIFACTS,
            "boundaryCandleArtifacts": DEFAULT_SOURCE_BOUNDARY_ARTIFACTS,
            "candleArtifacts": DEFAULT_SOURCE_CANDLE_ARTIFACTS,
            "artifacts": DEFAULT_SOURCE_ARTIFACTS,
            "originalJobsSuperseded": DEFAULT_ORIGINAL_JOBS_SUPERSEDED,
            "normalizedRows": DEFAULT_SOURCE_OVERRIDE_MINUTES,
        }.items()
    ):
        _fail("production source override artifact/job counts drifted")
    artifacts = report.get("artifacts")
    if not isinstance(artifacts, list):
        _fail("source override artifacts are malformed")
    artifact_by_id: dict[str, dict[str, Any]] = {}
    expected_artifact_keys = {
        "artifactId", "kind", "contractSource", "source", "marketSymbol",
        "canonicalUrl", "httpStatus", "rawPath", "rawBytes", "rawSha256",
        "receiptPath", "receiptBytes", "receiptSha256", "envelope",
        "normalizedRows", "normalizedRowsSha256",
    }
    for artifact in artifacts:
        if not isinstance(artifact, dict) or set(artifact) != expected_artifact_keys:
            _fail("source override artifact fields are not exact")
        _require_sha256(artifact.get("rawSha256"), "source override raw artifact")
        _require_sha256(artifact.get("receiptSha256"), "source override receipt")
        if artifact.get("normalizedRowsSha256") is not None:
            _require_sha256(
                artifact.get("normalizedRowsSha256"), "source override normalized rows"
            )
        if artifact.get("kind") == "repair-candles":
            url = str(artifact.get("canonicalUrl") or "")
            if any(item.get("canonicalUrl") == url for item in artifact_by_id.values()):
                _fail("source override repair artifact canonical URL is duplicated")
            if (
                artifact.get("httpStatus") != 200
                or type(artifact.get("rawBytes")) is not int
                or int(artifact["rawBytes"]) <= 0
                or type(artifact.get("receiptBytes")) is not int
                or int(artifact["receiptBytes"]) <= 0
                or type(artifact.get("normalizedRows")) is not int
                or int(artifact["normalizedRows"]) <= 0
                or not isinstance(artifact.get("envelope"), dict)
                or artifact["envelope"].get("businessStatus") != "success"
            ):
                _fail("source override repair artifact is not valid evidence-present data")
            artifact_by_id[str(artifact["artifactId"])] = copy.deepcopy(artifact)
    if production_scope and (
        len(artifacts) != DEFAULT_SOURCE_ARTIFACTS
        or Counter(str(item.get("kind")) for item in artifacts)
        != Counter(
            {
                "identity": DEFAULT_SOURCE_IDENTITY_ARTIFACTS,
                "repair-candles": DEFAULT_EVIDENCE_PRESENT_JOBS,
                "boundary-previous": DEFAULT_SOURCE_BOUNDARY_ARTIFACTS // 2,
                "boundary-following": DEFAULT_SOURCE_BOUNDARY_ARTIFACTS // 2,
            }
        )
    ):
        _fail("production source override artifact inventory drifted")
    evidence_jobs = override_contract.get("evidencePresentJobs")
    if not isinstance(evidence_jobs, list):
        _fail("source override evidence-present jobs are malformed")
    expected_evidence_keys = {
        "evidenceStatus", "networkEligible", "maximumHttpAttempts",
        "artifactId", "overrideId", "contractSource", "source", "marketSymbol",
        "priceFactor", "startMs", "endInclusiveMs", "endExclusiveMs",
        "canonicalUrl", "evidenceArtifact",
    }
    repair_artifacts_by_url: dict[str, dict[str, Any]] = {}
    override_by_id = {str(item["overrideId"]): item for item in overrides}
    for evidence_job in evidence_jobs:
        if not isinstance(evidence_job, dict) or set(evidence_job) != expected_evidence_keys:
            _fail("source override evidence-present job fields are not exact")
        artifact = artifact_by_id.get(str(evidence_job.get("artifactId") or ""))
        evidence_artifact = evidence_job.get("evidenceArtifact")
        override = override_by_id.get(str(evidence_job.get("overrideId") or ""))
        url = str(evidence_job.get("canonicalUrl") or "")
        if (
            evidence_job.get("evidenceStatus") != "evidence-present"
            or evidence_job.get("networkEligible") is not False
            or evidence_job.get("maximumHttpAttempts") != 0
            or artifact is None
            or override is None
            or not isinstance(evidence_artifact, dict)
            or set(evidence_artifact) != {
                "artifactId", "path", "sha256", "bytes", "receiptPath",
                "receiptSha256", "normalizedRows", "normalizedRowsSha256",
            }
            or evidence_artifact.get("artifactId") != evidence_job.get("artifactId")
            or artifact.get("canonicalUrl") != url
            or evidence_job.get("contractSource") != artifact.get("contractSource")
            or evidence_job.get("source") != artifact.get("source")
            or evidence_job.get("marketSymbol") != artifact.get("marketSymbol")
            or evidence_artifact.get("path") != artifact.get("rawPath")
            or evidence_artifact.get("sha256") != artifact.get("rawSha256")
            or evidence_artifact.get("bytes") != artifact.get("rawBytes")
            or evidence_artifact.get("receiptPath") != artifact.get("receiptPath")
            or evidence_artifact.get("receiptSha256") != artifact.get("receiptSha256")
            or evidence_artifact.get("normalizedRows") != artifact.get("normalizedRows")
            or evidence_artifact.get("normalizedRowsSha256")
            != artifact.get("normalizedRowsSha256")
            or evidence_job.get("contractSource") != override.get("replacementContractSource")
            or evidence_job.get("source") != override.get("replacementAdapterSource")
            or evidence_job.get("marketSymbol") != override.get("replacementMarketSymbol")
            or evidence_job.get("priceFactor") != override.get("priceFactor")
            or int(evidence_job.get("startMs", -1)) < int(override["startMs"])
            or int(evidence_job.get("endExclusiveMs", -1)) > int(override["endExclusiveMs"])
            or evidence_job.get("maximumHttpAttempts") != 0
            or evidence_job.get("endInclusiveMs")
            != int(evidence_job.get("endExclusiveMs", -1)) - INTERVAL_MS
            or url in repair_artifacts_by_url
        ):
            _fail("source override evidence-present job projection drifted")
        repair_artifacts_by_url[url] = copy.deepcopy(evidence_job)
    if len(repair_artifacts_by_url) != DEFAULT_EVIDENCE_PRESENT_JOBS:
        _fail("source override repair artifact URL coverage/count drifted")
    summary = {
        "count": len(overrides),
        "minutes": sum(int(item["minutes"]) for item in overrides),
        "ids": [str(item["overrideId"]) for item in overrides],
    }
    summary["sha256"] = sha256_json(summary["ids"])
    return overrides, summary, repair_artifacts_by_url


def _unwrap_source_override_evidence(value: Any) -> tuple[dict[str, Any], str]:
    if not isinstance(value, dict) or set(value) != {
        "schemaVersion", "status", "reportSha256", "report"
    }:
        _fail("source override report envelope fields are not exact")
    report = value.get("report")
    report_sha = value.get("reportSha256")
    if (
        value.get("schemaVersion") != SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA
        or value.get("status") != "verified"
        or not isinstance(report, dict)
        or report_sha != sha256_json(report)
    ):
        _fail("source override report envelope binding drifted")
    return report, str(report_sha)


def _effective_segments(
    base: str,
    discovery: list[dict[str, Any]],
    overrides: list[dict[str, Any]],
    report_sha256: str,
) -> list[dict[str, Any]]:
    by_segment: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for override in overrides:
        by_segment[int(override["originalSegmentIndex"])].append(override)
    result: list[dict[str, Any]] = []
    for segment in discovery:
        cursor = int(segment["startMs"])
        segment_end = int(segment["endExclusiveMs"])
        values = sorted(
            by_segment.get(int(segment["segmentIndex"]), []),
            key=lambda item: (int(item["startMs"]), int(item["endExclusiveMs"])),
        )
        for left, right in zip(values, values[1:]):
            if int(right["startMs"]) < int(left["endExclusiveMs"]):
                _fail(f"reviewed source overrides overlap: {base}")

        def append_segment(
            start: int,
            end: int,
            source: str,
            adapter: str,
            symbol: str,
            factor: str,
            provenance: dict[str, Any],
        ) -> None:
            if end <= start:
                return
            core = {
                "effectiveSegmentIndex": len(result),
                "source": source,
                "adapterSource": adapter,
                "marketSymbol": symbol,
                "priceFactor": factor,
                "startMs": start,
                "endExclusiveMs": end,
                "start": iso_ms(start),
                "end": iso_ms(end),
                "provenance": provenance,
            }
            result.append({**core, "effectiveSegmentId": sha256_json(core)})

        for override in values:
            start = int(override["startMs"])
            end = int(override["endExclusiveMs"])
            if start < cursor or end > segment_end:
                _fail(f"reviewed source override leaves its original segment: {base}")
            append_segment(
                cursor,
                start,
                str(segment["source"]),
                str(segment["adapterSource"]),
                str(segment["marketSymbol"]),
                str(segment["priceFactor"]),
                {
                    "schemaVersion": "api-repair-source-segment-provenance-v1",
                    "kind": "discovery",
                    "discoverySegmentIndex": int(segment["segmentIndex"]),
                },
            )
            append_segment(
                start,
                end,
                str(override["replacementContractSource"]),
                str(override["replacementAdapterSource"]),
                str(override["replacementMarketSymbol"]),
                str(override["priceFactor"]),
                {
                    "schemaVersion": "api-repair-source-segment-provenance-v1",
                    "kind": "reviewed-source-override",
                    "discoverySegmentIndex": int(segment["segmentIndex"]),
                    "sourceOverrideId": str(override["overrideId"]),
                    "sourceOverrideEvidenceSha256": report_sha256,
                },
            )
            cursor = end
        append_segment(
            cursor,
            segment_end,
            str(segment["source"]),
            str(segment["adapterSource"]),
            str(segment["marketSymbol"]),
            str(segment["priceFactor"]),
            {
                "schemaVersion": "api-repair-source-segment-provenance-v1",
                "kind": "discovery",
                "discoverySegmentIndex": int(segment["segmentIndex"]),
            },
        )
    for left, right in zip(result, result[1:]):
        if (
            int(right["startMs"]) < int(left["endExclusiveMs"])
            and int(right["provenance"]["discoverySegmentIndex"])
            == int(left["provenance"]["discoverySegmentIndex"])
        ):
            _fail(f"effective source segments overlap: {base}")
    return result


def _partition_piece(
    piece: dict[str, Any], orchestration: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    adapter = str(piece["source"])
    page_size = builder.OKX_USABLE_PAGE_SIZE if adapter == "okx" else LOGICAL_PAGE_SIZE
    jobs: list[dict[str, Any]] = []
    split_points = sorted({
        int(item["splitMs"])
        for item in (orchestration or {}).get("apiRepairContinuationSplits", [])
        if isinstance(item, dict)
        and str(item.get("baseSymbol") or "").upper() == str(piece["baseSymbol"]).upper()
        and str(item.get("contractSource") or "") == str(piece["contractSource"])
        and str(item.get("source") or "") == adapter
        and str(item.get("marketSymbol") or "") == str(piece["marketSymbol"])
        and int(item.get("gapStartMs", -1)) == int(piece["startMs"])
        and int(item.get("gapEndMs", -1)) == int(piece["endExclusiveMs"])
        and int(piece["startMs"]) < int(item.get("splitMs", -1)) < int(piece["endExclusiveMs"])
    })
    boundaries = [int(piece["startMs"]), *split_points, int(piece["endExclusiveMs"])]
    for segment_start, segment_end in zip(boundaries, boundaries[1:]):
        cursor = segment_start
        last = segment_end - INTERVAL_MS
        while cursor <= last:
            request_end = min(last, cursor + (page_size - 1) * INTERVAL_MS)
            jobs.append({
                "contractSource": str(piece["contractSource"]),
                "source": adapter,
                "marketSymbol": str(piece["marketSymbol"]),
                "priceFactor": str(piece["priceFactor"]),
                "start": cursor,
                "end": request_end,
                "canonicalUrl": builder.history_query_url(
                    adapter,
                    str(piece["marketSymbol"]),
                    TIMEFRAME,
                    cursor,
                    request_end,
                ),
            })
            cursor = request_end + INTERVAL_MS
    return jobs


def _piece_is_preauthorized(
    orchestration: dict[str, Any], piece: dict[str, Any]
) -> bool:
    cursor = int(piece["startMs"])
    end = int(piece["endExclusiveMs"])
    ranges: list[tuple[int, int]] = []
    for item in orchestration.get("boundedApiRepairs", []):
        if not isinstance(item, dict):
            _fail("orchestration boundedApiRepairs is malformed")
        if (
            str(item.get("baseSymbol") or "").upper() != piece["baseSymbol"]
            or str(item.get("source") or "") != piece["contractSource"]
            or str(item.get("marketSymbol") or "") != piece["marketSymbol"]
        ):
            continue
        start = _parse_iso_ms(item.get("start"))
        following = _parse_iso_ms(item.get("end"))
        if start is not None and following is not None:
            ranges.append((start, following))
    for start, following in sorted(ranges):
        if following <= cursor or start >= end:
            continue
        if start > cursor:
            return False
        cursor = max(cursor, following)
        if cursor >= end:
            return True
    return cursor >= end


def _split_gap(
    base: str,
    gap: dict[str, Any],
    segments: list[dict[str, Any]],
    orchestration: dict[str, Any],
) -> list[dict[str, Any]]:
    gap_start = int(gap["startMs"])
    gap_end = int(gap["endExclusiveMs"])
    cursor = gap_start
    pieces: list[dict[str, Any]] = []
    for segment in segments:
        start = max(gap_start, int(segment["startMs"]))
        end = min(gap_end, int(segment["endExclusiveMs"]))
        if end <= start:
            continue
        if start != cursor:
            _fail(f"effective source segment hole/overlap in gap: {base}")
        provenance = segment["provenance"]
        override_id = (
            str(provenance["sourceOverrideId"])
            if provenance.get("kind") == "reviewed-source-override"
            else None
        )
        evidence_sha = (
            str(provenance["sourceOverrideEvidenceSha256"])
            if override_id is not None
            else None
        )
        core = {
            "baseSymbol": base,
            "gapId": str(gap["gapId"]),
            "gapKind": str(gap["kind"]),
            "effectiveSegmentIndex": int(segment["effectiveSegmentIndex"]),
            "effectiveSegmentId": str(segment["effectiveSegmentId"]),
            "contractSource": str(segment["source"]),
            "source": str(segment["adapterSource"]),
            "marketSymbol": str(segment["marketSymbol"]),
            "priceFactor": str(segment["priceFactor"]),
            "startMs": start,
            "endExclusiveMs": end,
            "start": iso_ms(start),
            "end": iso_ms(end),
            "minutes": (end - start) // INTERVAL_MS,
            "sourceOverrideId": override_id,
            "sourceOverrideEvidenceSha256": evidence_sha,
        }
        piece_id = sha256_json(core)
        if override_id is not None:
            authorization = "reviewed-source-override"
        else:
            authorization = (
                "preauthorized-bounded-range"
                if _piece_is_preauthorized(orchestration, core)
                else "review-required"
            )
        pieces.append({
            **core,
            "sourcePieceId": piece_id,
            "authorizationStatus": authorization,
            "logicalPages": math.ceil(int(core["minutes"]) / LOGICAL_PAGE_SIZE),
            "requestJobs": len(_partition_piece(core, orchestration)),
        })
        cursor = end
    if cursor != gap_end:
        _fail(f"actionable gap is not exactly partitioned by effective segments: {base}")
    return pieces


def _validate_bindings(
    contract: dict[str, Any],
    discovery_plan: dict[str, Any],
    orchestration: dict[str, Any],
    source_override_report: dict[str, Any],
    source_override_report_sha256: str,
    business_report: dict[str, Any] | None,
) -> tuple[str, str | None]:
    bindings = contract.get("bindings")
    expected_keys = {
        "orchestration", "toolchainBundleSha256", "bootstrapPlanSha256",
        "formalIndexSha256", "state", "stageIndex", "archiveReport",
        "archiveCacheLock", "histories", "marketCacheRoot",
        "reviewedSourceOverrideEvidence", "businessUnavailableEvidence",
        "supersededV8",
    }
    if not isinstance(bindings, dict) or set(bindings) != expected_keys:
        _fail("v9 contract immutable binding fields are not exact")
    bootstrap = orchestration.get("bootstrapPlan")
    formal = orchestration.get("formalHistory")
    toolchain = orchestration.get("toolchain")
    stage = orchestration.get("staging")
    if not all(isinstance(value, dict) for value in (bootstrap, formal, toolchain, stage)):
        _fail("orchestration immutable bindings are malformed")
    orchestration_ref = bindings.get("orchestration")
    if not isinstance(orchestration_ref, dict) or set(orchestration_ref) != {"path", "sha256"}:
        _fail("v9 orchestration binding is malformed")
    expected_orchestration_path = str(Path(str(stage.get("root"))) / "orchestration-plan.json")
    if (
        orchestration_ref.get("path") != expected_orchestration_path
        or bindings.get("bootstrapPlanSha256") != bootstrap.get("sha256")
        or bindings.get("formalIndexSha256") != formal.get("indexSha256")
        or bindings.get("toolchainBundleSha256") != toolchain.get("bundleSha256")
        or bootstrap.get("schemaVersion") != discovery_plan.get("schemaVersion")
    ):
        _fail("v9 discovery/orchestration immutable binding drifted")
    _require_sha256(orchestration_ref.get("sha256"), "v9 orchestration")

    source_binding = bindings.get("reviewedSourceOverrideEvidence")
    expected_source_keys = {
        "path", "sha256", "bytes", "schemaVersion", "reportSha256",
        "overrideContractSha256"
    }
    if not isinstance(source_binding, dict) or set(source_binding) != expected_source_keys:
        _fail("reviewed source override evidence binding is malformed")
    if (
        source_binding.get("schemaVersion") != SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA
        or source_binding.get("reportSha256") != source_override_report_sha256
        or source_binding.get("overrideContractSha256")
        != source_override_report.get("overrideContractSha256")
        or type(source_binding.get("bytes")) is not int
        or int(source_binding["bytes"]) <= 0
        or not str(source_binding.get("path") or "")
    ):
        _fail("reviewed source override evidence binding drifted")
    source_report_sha = _require_sha256(
        source_binding.get("sha256"), "reviewed source override report"
    )

    business_binding = bindings.get("businessUnavailableEvidence")
    business_report_sha: str | None = None
    if business_report is None:
        if business_binding is not None:
            _fail("business-unavailable evidence is bound without a report")
    else:
        expected_business_keys = {
            "path", "sha256", "bytes", "schemaVersion", "policyContractSha256"
        }
        if not isinstance(business_binding, dict) or set(business_binding) != expected_business_keys:
            _fail("business-unavailable evidence binding is malformed")
        if (
            business_binding.get("schemaVersion") != BUSINESS_UNAVAILABLE_REPORT_SCHEMA
            or business_binding.get("policyContractSha256")
            != business_report.get("policyContractSha256")
            or type(business_binding.get("bytes")) is not int
            or int(business_binding["bytes"]) <= 0
            or not str(business_binding.get("path") or "")
        ):
            _fail("business-unavailable evidence binding drifted")
        business_report_sha = _require_sha256(
            business_binding.get("sha256"), "business-unavailable evidence report"
        )

    superseded = bindings.get("supersededV8")
    report_superseded = source_override_report.get("bindings")
    if not isinstance(superseded, dict) or superseded != report_superseded:
        _fail("frozen v8 superseded lineage differs from override review evidence")
    expected_superseded_keys = {"frozenV8Plan", "frozenV8IncompleteResult"}
    if set(superseded) != expected_superseded_keys:
        _fail("frozen v8 superseded lineage fields are not exact")
    frozen_plan = superseded.get("frozenV8Plan")
    frozen_result = superseded.get("frozenV8IncompleteResult")
    if not isinstance(frozen_plan, dict) or not isinstance(frozen_result, dict):
        _fail("frozen v8 superseded lineage is malformed")
    for label, item in (("plan", frozen_plan), ("result", frozen_result)):
        if not str(item.get("path") or "") or type(item.get("bytes")) is not int:
            _fail(f"frozen v8 superseded {label} binding is malformed")
        _require_sha256(item.get("sha256"), f"frozen v8 superseded {label}")
    if (
        frozen_plan.get("schemaVersion") != "full-history-api-repair-plan-v8"
        or frozen_result.get("schemaVersion") != "full-history-api-repair-result-v8"
        or frozen_result.get("status") != "incomplete"
        or frozen_result.get("historyIndexStateCommitted") is not False
        or frozen_result.get("repairPlanSha256") != frozen_plan.get("sha256")
        or frozen_result.get("contractSha256") != frozen_plan.get("contractSha256")
    ):
        _fail("frozen v8 result is not an exact uncommitted incomplete lineage")
    return source_report_sha, business_report_sha


def _validate_ton_business_superseded_collection(
    value: Any, *, production_scope: bool
) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != {
        "schemaVersion", "status", "failurePhase", "manifest", "evidenceRoot",
        "closedInventory", "collectionCompletedRequests", "totalRequests",
        "publishedArtifacts", "error", "identityFailureProjection",
        "identityFailureProjectionSha256", "artifactsAdopted",
    }:
        _fail("superseded TON business collection fields are not exact")
    manifest = value.get("manifest")
    inventory = value.get("closedInventory")
    projection = value.get("identityFailureProjection")
    if (
        value.get("schemaVersion")
        != TON_BUSINESS_SUPERSEDED_COLLECTION_SCHEMA
        or value.get("status") != "failed"
        or value.get("failurePhase") != TON_BUSINESS_SUPERSEDED_FAILURE_PHASE
        or value.get("error") != TON_BUSINESS_SUPERSEDED_ERROR
        or value.get("artifactsAdopted") is not False
        or value.get("collectionCompletedRequests") != 26
        or value.get("totalRequests") != 26
        or value.get("publishedArtifacts")
        != {"report": False, "policyContract": False, "bundle": False}
        or not isinstance(value.get("evidenceRoot"), str)
        or not value["evidenceRoot"]
        or not isinstance(manifest, dict)
        or set(manifest) != {"path", "sha256", "bytes", "manifestSha256"}
        or not str(manifest.get("path") or "")
        or type(manifest.get("bytes")) is not int
        or int(manifest["bytes"]) <= 0
        or not isinstance(inventory, dict)
        or set(inventory)
        != {"rawFiles", "receiptFiles", "files", "bytes", "treeSha256"}
        or inventory.get("rawFiles") != 26
        or inventory.get("receiptFiles") != 26
        or inventory.get("files") != 52
        or type(inventory.get("bytes")) is not int
        or int(inventory["bytes"]) <= 0
        or not isinstance(projection, dict)
        or set(projection) != {
            "requestId", "canonicalUrl", "responseArtifact", "receiptArtifact",
            "envelope", "identity", "chronology", "validatorExpectation",
            "disposition",
        }
    ):
        _fail("superseded TON business collection is malformed")
    for label, candidate in (
        ("superseded TON manifest file", manifest.get("sha256")),
        ("superseded TON manifest semantic", manifest.get("manifestSha256")),
        ("superseded TON inventory", inventory.get("treeSha256")),
        ("superseded TON identity request", projection.get("requestId")),
        (
            "superseded TON identity projection",
            value.get("identityFailureProjectionSha256"),
        ),
    ):
        _require_sha256(candidate, label)
    response = projection.get("responseArtifact")
    receipt = projection.get("receiptArtifact")
    identity = projection.get("identity")
    envelope = projection.get("envelope")
    chronology = projection.get("chronology")
    if (
        projection.get("canonicalUrl")
        != "https://api.bybit.com/v5/market/instruments-info?category=linear&symbol=TONUSDT"
        or not isinstance(response, dict)
        or set(response) != {"path", "sha256", "bytes", "httpStatus"}
        or not str(response.get("path") or "")
        or type(response.get("bytes")) is not int
        or int(response["bytes"]) <= 0
        or response.get("httpStatus") != 200
        or not isinstance(receipt, dict)
        or set(receipt) != {"path", "sha256", "bytes"}
        or not str(receipt.get("path") or "")
        or type(receipt.get("bytes")) is not int
        or int(receipt["bytes"]) <= 0
        or envelope
        != {
            "retCode": 0,
            "retMsg": "OK",
            "category": "linear",
            "responseTimeMs": 1_786_771_974_560,
        }
        or identity
        != {
            "symbol": "TONUSDT",
            "baseCoin": "TON",
            "quoteCoin": "USDT",
            "settleCoin": "USDT",
            "contractType": "LinearPerpetual",
            "status": TON_BUSINESS_EXPECTED_STATUS,
            "launchTimeMs": TON_BUSINESS_EXPECTED_LAUNCH_MS,
            "deliveryTimeMs": TON_BUSINESS_EXPECTED_DELIVERY_MS,
            "isPreListing": False,
        }
        or chronology
        != {
            "maxGapEndExclusiveMs": 1_687_472_340_000,
            "allGapEndsBeforeLaunch": True,
            "launchBeforeDelivery": True,
            "deliveryBeforeResponse": True,
        }
        or projection.get("validatorExpectation") != {"status": "Trading"}
        or projection.get("disposition") != "unresolved-review-required"
        or not (
            chronology["maxGapEndExclusiveMs"]
            < identity["launchTimeMs"]
            < identity["deliveryTimeMs"]
            < envelope["responseTimeMs"]
        )
        or value.get("identityFailureProjectionSha256") != sha256_json(projection)
    ):
        _fail("superseded TON identity failure projection drifted")
    _require_sha256(response.get("sha256"), "superseded TON identity raw")
    _require_sha256(receipt.get("sha256"), "superseded TON identity receipt")
    if production_scope and (
        not str(manifest["path"]).replace("\\", "/").endswith(
            "/validation/evidence/v9-ton-business-unavailable-20260815.manifest.json"
        )
        or manifest.get("sha256")
        != "3b2eefca6276dbd738fd4bdefc9bdd6c1deef8a382fbeaac2c0ba3c48ae464d9"
        or manifest.get("bytes") != 25_529
        or manifest.get("manifestSha256")
        != "190a8986e85f32d7c5879447c6e1b58b4f402e685fb6d5cd5c143c68d05aaf65"
        or not value["evidenceRoot"].replace("\\", "/").endswith(
            "/validation/evidence/v9-ton-business-unavailable-20260815"
        )
        or inventory
        != {
            "rawFiles": 26,
            "receiptFiles": 26,
            "files": 52,
            "bytes": 26_451,
            "treeSha256": "124303dc76a52009da02cd17430d046d5506696990a9775d2407ac158f63d4ef",
        }
        or projection.get("requestId")
        != "ceaa12d8ea0fa0bc14c43fd2f267d3b70c476c41b8997670673cce2b8fec6f62"
        or response.get("sha256")
        != "f5674df85430bd3c8bf028ff85bc49b7bf92ce0d9432971efd9a42c5ffbe5503"
        or response.get("bytes") != 986
        or receipt.get("sha256")
        != "340d51d0ff6d0fd5f28fa69a93304d8c807bd4a730dc07eadb6140b42f1881a1"
        or receipt.get("bytes") != 840
        or value.get("identityFailureProjectionSha256")
        != TON_BUSINESS_SUPERSEDED_PROJECTION_SHA256
    ):
        _fail("superseded production TON collection audit drifted")
    return copy.deepcopy(value)


def _validate_ton_business_report_bindings(
    bindings: Any,
    candidate_exhaustion: list[dict[str, Any]],
    *,
    production_scope: bool,
) -> None:
    if not isinstance(bindings, dict) or set(bindings) != {
        "collectionManifest", "frozenV8Plan", "frozenV8IncompleteResult",
        "supersedesCollectionAttempt", "captureInventory", "identityEvidence",
        "review",
    }:
        _fail("TON business-unavailable report bindings are not exact")
    manifest = bindings.get("collectionManifest")
    if (
        not isinstance(manifest, dict)
        or set(manifest) != {
            "path", "sha256", "bytes", "manifestSha256", "schemaVersion",
            "collectionAttemptId", "policySha256",
        }
        or manifest.get("schemaVersion") != TON_BUSINESS_MANIFEST_SCHEMA
        or not str(manifest.get("path") or "")
        or type(manifest.get("bytes")) is not int
        or int(manifest["bytes"]) <= 0
    ):
        _fail("TON business collection-manifest binding drifted")
    for label, candidate in (
        ("TON business manifest file", manifest.get("sha256")),
        ("TON business manifest semantic", manifest.get("manifestSha256")),
        ("TON business collection attempt", manifest.get("collectionAttemptId")),
        ("TON business collection policy", manifest.get("policySha256")),
    ):
        _require_sha256(candidate, label)
    superseded = _validate_ton_business_superseded_collection(
        bindings.get("supersedesCollectionAttempt"),
        production_scope=production_scope,
    )
    captures = bindings.get("captureInventory")
    if not isinstance(captures, list) or len(captures) != 26:
        _fail("TON business capture inventory is not exactly 26 artifacts")
    captures_by_url: dict[str, dict[str, Any]] = {}
    reviewers: set[str] = set()
    captured_times: list[int] = []
    for capture in captures:
        if not isinstance(capture, dict) or set(capture) != {
            "requestId", "collectionAttemptId", "policySha256", "purpose",
            "candidateRole", "canonicalUrl", "finalUrl", "httpStatus",
            "contentType", "contentEncoding", "capturedAt",
            "independentGoReviewer", "rawPath", "rawBytes", "rawSha256",
            "receiptPath", "receiptBytes", "receiptSha256",
        }:
            _fail("TON business capture fields are not exact")
        captured = _parse_iso_ms(capture.get("capturedAt"))
        url = str(capture.get("canonicalUrl") or "")
        if (
            not url.startswith("https://")
            or url in captures_by_url
            or capture.get("finalUrl") != url
            or capture.get("httpStatus") != 200
            or str(capture.get("contentType") or "").split(";", 1)[0].lower()
            != "application/json"
            or str(capture.get("contentEncoding") or "").lower()
            not in {"", "identity"}
            or capture.get("collectionAttemptId")
            != manifest["collectionAttemptId"]
            or capture.get("policySha256") != manifest["policySha256"]
            or capture.get("purpose") not in {"candidate-probe", "identity-probe"}
            or type(capture.get("rawBytes")) is not int
            or int(capture["rawBytes"]) <= 0
            or type(capture.get("receiptBytes")) is not int
            or int(capture["receiptBytes"]) <= 0
            or not str(capture.get("rawPath") or "")
            or not str(capture.get("receiptPath") or "")
            or captured is None
            or not str(capture.get("independentGoReviewer") or "")
        ):
            _fail("TON business capture transport/attempt/policy binding drifted")
        for label, candidate in (
            ("TON business request", capture.get("requestId")),
            ("TON business raw", capture.get("rawSha256")),
            ("TON business receipt", capture.get("receiptSha256")),
        ):
            _require_sha256(candidate, label)
        captures_by_url[url] = capture
        reviewers.add(str(capture["independentGoReviewer"]))
        captured_times.append(captured)
    if (
        len(reviewers) != 1
        or sum(item["purpose"] == "candidate-probe" for item in captures) != 25
        or sum(item["purpose"] == "identity-probe" for item in captures) != 1
    ):
        _fail("TON business capture purpose/reviewer partition drifted")
    identities = bindings.get("identityEvidence")
    if not isinstance(identities, list) or len(identities) != 1:
        _fail("TON business identity evidence is not exactly one artifact")
    evidence = identities[0]
    if not isinstance(evidence, dict) or set(evidence) != {
        "schemaVersion", "requestId", "collectionAttemptId", "policySha256",
        "contractSource", "adapterSource", "marketSymbol", "canonicalUrl",
        "responseArtifact", "identity",
    }:
        _fail("TON business identity evidence fields are not exact")
    identity = evidence.get("identity")
    artifact = evidence.get("responseArtifact")
    covered = identity.get("coveredOriginalGapIds") if isinstance(identity, dict) else None
    if (
        evidence.get("schemaVersion") != TON_BUSINESS_IDENTITY_SCHEMA
        or evidence.get("collectionAttemptId") != manifest["collectionAttemptId"]
        or evidence.get("policySha256") != manifest["policySha256"]
        or evidence.get("contractSource") != "bybit"
        or evidence.get("adapterSource") != "bybit"
        or evidence.get("marketSymbol") != "TONUSDT"
        or not isinstance(identity, dict)
        or set(identity) != {
            "baseSymbol", "marketSymbol", "baseCoin", "quoteCoin", "settleCoin",
            "contractType", "status", "launchTimeMs", "launchTime",
            "deliveryTimeMs", "deliveryTime", "responseTimeMs", "responseTime",
            "allGapEndsBeforeLaunch", "launchBeforeDelivery",
            "deliveryBeforeResponse", "coveredOriginalGapIds",
        }
        or identity.get("baseSymbol") != "TON"
        or identity.get("marketSymbol") != "TONUSDT"
        or identity.get("baseCoin") != "TON"
        or identity.get("quoteCoin") != "USDT"
        or identity.get("settleCoin") != "USDT"
        or identity.get("contractType") != "LinearPerpetual"
        or identity.get("status") != TON_BUSINESS_EXPECTED_STATUS
        or identity.get("launchTimeMs") != TON_BUSINESS_EXPECTED_LAUNCH_MS
        or identity.get("deliveryTimeMs") != TON_BUSINESS_EXPECTED_DELIVERY_MS
        or type(identity.get("responseTimeMs")) is not int
        or not (
            1_687_472_340_000 < identity["launchTimeMs"]
            < identity["deliveryTimeMs"] < identity["responseTimeMs"]
        )
        or identity.get("launchTime") != iso_ms(identity["launchTimeMs"])
        or identity.get("deliveryTime") != iso_ms(identity["deliveryTimeMs"])
        or identity.get("responseTime") != iso_ms(identity["responseTimeMs"])
        or identity.get("allGapEndsBeforeLaunch") is not True
        or identity.get("launchBeforeDelivery") is not True
        or identity.get("deliveryBeforeResponse") is not True
        or not isinstance(covered, list)
        or len(covered) != 5
        or len(set(covered)) != 5
        or not isinstance(artifact, dict)
        or set(artifact) != {"path", "sha256", "bytes", "httpStatus", "envelope"}
    ):
        _fail("TON business Closed identity/chronology drifted")
    _require_sha256(evidence.get("requestId"), "TON business identity request")
    identity_capture = captures_by_url.get(str(evidence.get("canonicalUrl") or ""))
    if (
        identity_capture is None
        or identity_capture.get("purpose") != "identity-probe"
        or identity_capture.get("requestId") != evidence.get("requestId")
        or artifact.get("path") != identity_capture.get("rawPath")
        or artifact.get("sha256") != identity_capture.get("rawSha256")
        or artifact.get("bytes") != identity_capture.get("rawBytes")
        or artifact.get("httpStatus") != identity_capture.get("httpStatus")
    ):
        _fail("TON business identity artifact/capture binding drifted")
    candidate_urls: set[str] = set()
    for group in candidate_exhaustion:
        for candidate in group["candidates"]:
            url = str(candidate.get("canonicalUrl") or "")
            capture = captures_by_url.get(url)
            response_artifact = candidate.get("responseArtifact")
            if (
                url in candidate_urls
                or capture is None
                or capture.get("purpose") != "candidate-probe"
                or not isinstance(response_artifact, dict)
                or response_artifact.get("path") != capture.get("rawPath")
                or response_artifact.get("sha256") != capture.get("rawSha256")
                or response_artifact.get("bytes") != capture.get("rawBytes")
                or response_artifact.get("httpStatus") != capture.get("httpStatus")
            ):
                _fail("TON business candidate artifact/capture binding drifted")
            candidate_urls.add(url)
    if len(candidate_urls) != 25 or set(captures_by_url) != candidate_urls | {
        str(evidence["canonicalUrl"])
    }:
        _fail("TON business capture coverage differs from candidate/identity evidence")
    review = bindings.get("review")
    if not isinstance(review, dict) or set(review) != {
        "schemaVersion", "independentGoReviewer", "reviewer", "reviewedAt",
        "decision", "reviewScopeSha256",
    }:
        _fail("TON business review fields are not exact")
    review_time = _parse_iso_ms(review.get("reviewedAt"))
    scope = {
        "manifestSha256": manifest["manifestSha256"],
        "collectionAttemptId": manifest["collectionAttemptId"],
        "policySha256": manifest["policySha256"],
        "supersededCollectionAttemptSha256": sha256_json(superseded),
        "candidateExhaustionSha256": sha256_json(candidate_exhaustion),
        "identityEvidenceSha256": sha256_json(identities),
        "captureInventorySha256": sha256_json(captures),
    }
    if (
        review.get("schemaVersion") != TON_BUSINESS_REVIEW_SCHEMA
        or review.get("independentGoReviewer") != next(iter(reviewers))
        or not str(review.get("reviewer") or "")
        or review.get("reviewer") == review.get("independentGoReviewer")
        or review.get("decision")
        != "reviewed-business-unavailable-exact-five-ton-gaps"
        or review_time is None
        or review_time < max(captured_times)
        or review.get("reviewScopeSha256") != sha256_json(scope)
    ):
        _fail("TON business review scope/independence drifted")
    if production_scope and (
        not str(manifest["path"]).replace("\\", "/").endswith(
            "/validation/evidence/v9-ton-business-unavailable-20260815-retry01.manifest.json"
        )
        or manifest["collectionAttemptId"]
        != PRODUCTION_TON_BUSINESS_COLLECTION_ATTEMPT_ID
        or manifest["policySha256"] != PRODUCTION_TON_BUSINESS_POLICY_SHA256
    ):
        _fail("production TON retry01 manifest/attempt/policy binding drifted")


def _validate_business_unavailable_report(
    report: Any,
    actions: dict[str, dict[str, Any]],
    actionable_by_id: dict[str, dict[str, Any]],
    effective_segments: dict[str, list[dict[str, Any]]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    if not isinstance(report, dict) or set(report) != {
        "schemaVersion", "status", "bindings", "candidateExhaustion",
        "policyContract", "policyContractSha256", "counts",
    }:
        _fail("business-unavailable evidence report fields are not exact")
    if (
        report.get("schemaVersion") != BUSINESS_UNAVAILABLE_REPORT_SCHEMA
        or report.get("status") != "reviewed"
    ):
        _fail("business-unavailable evidence report schema/status drifted")
    contract = report.get("policyContract")
    if (
        not isinstance(contract, dict)
        or set(contract) != {"schemaVersion", "policies"}
        or contract.get("schemaVersion") != BUSINESS_UNAVAILABLE_CONTRACT_SCHEMA
        or not isinstance(contract.get("policies"), list)
        or report.get("policyContractSha256") != sha256_json(contract)
    ):
        _fail("business-unavailable policy contract binding drifted")
    candidates = report.get("candidateExhaustion")
    if not isinstance(candidates, list):
        _fail("business-unavailable candidate exhaustion evidence is malformed")
    candidate_by_gap: dict[str, dict[str, Any]] = {}
    for item in candidates:
        if not isinstance(item, dict) or set(item) != {
            "baseSymbol", "originalGapId", "candidates",
            "candidateExhaustionEvidenceSha256",
        }:
            _fail("business-unavailable candidate evidence fields are not exact")
        gap_id = str(item.get("originalGapId") or "")
        values = item.get("candidates")
        if gap_id in candidate_by_gap or not isinstance(values, list) or not values:
            _fail("business-unavailable candidates are empty/duplicated")
        for candidate in values:
            if not isinstance(candidate, dict) or set(candidate) != {
                "contractSource", "adapterSource", "marketSymbol", "priceFactor",
                "canonicalUrl", "classification", "responseArtifact",
            }:
                _fail("business-unavailable candidate fields are not exact")
            if candidate.get("classification") not in {"strict-empty", "business-error"}:
                _fail("business-unavailable candidate was not exhaustively unavailable")
            artifact = candidate.get("responseArtifact")
            if not isinstance(artifact, dict) or set(artifact) != {
                "path", "sha256", "bytes", "httpStatus", "envelope"
            }:
                _fail("business-unavailable candidate artifact is malformed")
            _require_sha256(artifact.get("sha256"), "candidate raw response")
            if type(artifact.get("bytes")) is not int or int(artifact["bytes"]) < 0:
                _fail("candidate raw response byte length is malformed")
        core = {
            "baseSymbol": item.get("baseSymbol"),
            "originalGapId": gap_id,
            "candidates": copy.deepcopy(values),
        }
        if item.get("candidateExhaustionEvidenceSha256") != sha256_json(core):
            _fail("candidate exhaustion evidence digest drifted")
        candidate_by_gap[gap_id] = item

    bindings = report.get("bindings")
    frozen_plan = bindings.get("frozenV8Plan") if isinstance(bindings, dict) else None
    production_scope = (
        isinstance(frozen_plan, dict)
        and frozen_plan.get("sha256") == FROZEN_PRODUCTION_V8_PLAN_SHA256
    )
    _validate_ton_business_report_bindings(
        bindings,
        candidates,
        production_scope=production_scope,
    )

    policies = copy.deepcopy(contract["policies"])
    expected_policy_keys = {
        "policyId", "baseSymbol", "originalGapId", "originalGapKind",
        "contractSource", "adapterSource", "marketSymbol", "priceFactor",
        "startMs", "endExclusiveMs", "start", "end", "minutes",
        "canonicalUrl", "expectedBusinessError",
        "candidateExhaustionEvidenceSha256", "requiredEventIntersection",
    }
    seen: set[str] = set()
    previous_order: tuple[str, int, str] | None = None
    for policy in policies:
        if not isinstance(policy, dict) or set(policy) != expected_policy_keys:
            _fail("business-unavailable policy fields are not exact")
        base = str(policy.get("baseSymbol") or "").upper()
        gap_id = str(policy.get("originalGapId") or "")
        gap = actionable_by_id.get(gap_id)
        if gap is None or gap.get("baseSymbol") != base or base not in actions:
            _fail("business-unavailable policy references another/non-actionable gap")
        if gap.get("kind") != "internal" or policy.get("originalGapKind") != "internal":
            _fail("business-unavailable policy is not for an internal gap")
        if (
            policy.get("startMs") != gap.get("startMs")
            or policy.get("endExclusiveMs") != gap.get("endExclusiveMs")
            or policy.get("start") != gap.get("start")
            or policy.get("end") != gap.get("end")
            or policy.get("minutes") != gap.get("minutes")
        ):
            _fail("business-unavailable policy does not cover its exact gap")
        required = _required_event_intersection(
            actions[base], int(gap["startMs"]), int(gap["endExclusiveMs"])
        )
        if required or policy.get("requiredEventIntersection") != required:
            _fail("business-unavailable policy intersects a required event")
        matching_segments = [
            segment for segment in effective_segments[base]
            if int(segment["startMs"]) <= int(gap["startMs"])
            and int(segment["endExclusiveMs"]) >= int(gap["endExclusiveMs"])
        ]
        if len(matching_segments) != 1:
            _fail("business-unavailable gap is not within one effective source segment")
        segment = matching_segments[0]
        if (
            policy.get("contractSource") != segment["source"]
            or policy.get("adapterSource") != segment["adapterSource"]
            or policy.get("marketSymbol") != segment["marketSymbol"]
            or policy.get("priceFactor") != segment["priceFactor"]
        ):
            _fail("business-unavailable probe owner drifted")
        pseudo_piece = {
            "contractSource": policy["contractSource"],
            "source": policy["adapterSource"],
            "marketSymbol": policy["marketSymbol"],
            "priceFactor": policy["priceFactor"],
            "startMs": policy["startMs"],
            "endExclusiveMs": policy["endExclusiveMs"],
        }
        partition = _partition_piece(pseudo_piece)
        if len(partition) != 1 or policy.get("canonicalUrl") != partition[0]["canonicalUrl"]:
            _fail("business-unavailable evidence probe is not one canonical request")
        expected_error = policy.get("expectedBusinessError")
        if not isinstance(expected_error, dict) or set(expected_error) != {
            "venue", "code", "message"
        }:
            _fail("expected business-error envelope is malformed")
        if (
            expected_error.get("venue") != policy.get("adapterSource")
            or not str(expected_error.get("code") or "")
            or not isinstance(expected_error.get("message"), str)
        ):
            _fail("expected business-error envelope owner/code drifted")
        candidate = candidate_by_gap.get(gap_id)
        if (
            candidate is None
            or candidate.get("baseSymbol") != base
            or policy.get("candidateExhaustionEvidenceSha256")
            != candidate.get("candidateExhaustionEvidenceSha256")
        ):
            _fail("business-unavailable policy lost candidate exhaustion evidence")
        core = {key: copy.deepcopy(value) for key, value in policy.items() if key != "policyId"}
        policy_id = str(policy.get("policyId") or "")
        if policy_id != sha256_json(core) or policy_id in seen:
            _fail("business-unavailable policy ID is not canonical/unique")
        seen.add(policy_id)
        order = (base, int(policy["startMs"]), policy_id)
        if previous_order is not None and order < previous_order:
            _fail("business-unavailable policies are not in canonical order")
        previous_order = order
    if set(candidate_by_gap) != {str(item["originalGapId"]) for item in policies}:
        _fail("candidate exhaustion/policy gap coverage differs")
    counts = report.get("counts")
    if counts != {
        "policies": len(policies),
        "candidateSets": len(candidates),
        "candidateRequests": sum(len(item["candidates"]) for item in candidates),
        "minutes": sum(int(item["minutes"]) for item in policies),
        "requiredEventIntersections": 0,
    }:
        _fail("business-unavailable evidence counts drifted")
    summary = {
        "count": len(policies),
        "minutes": sum(int(item["minutes"]) for item in policies),
        "ids": [str(item["policyId"]) for item in policies],
    }
    summary["sha256"] = sha256_json(policies)
    return policies, summary


def _validate_exact_ton_probe_scope(
    actionable_gaps: list[dict[str, Any]],
    policies: list[dict[str, Any]],
) -> None:
    """Freeze the only v9 business-error probe scope to the five TON gaps.

    Valid-empty review remains generic, but business-unavailable is a stronger
    disposition and must not become an open-ended escape hatch.  The frozen v8
    projection contains exactly five internal TON gaps; all five (and no other
    gap) require an exact one-request policy before a v9 plan can be built.
    Synthetic contracts without TON retain the empty-policy legacy test path.
    """

    ton_gap_ids = sorted(
        str(item.get("gapId") or "")
        for item in actionable_gaps
        if str(item.get("baseSymbol") or "").upper() == "TON"
    )
    policy_gap_ids = sorted(str(item.get("originalGapId") or "") for item in policies)
    if ton_gap_ids and len(ton_gap_ids) != 5:
        _fail("v9 frozen TON probe scope is not exactly five actionable gaps")
    if policy_gap_ids != ton_gap_ids:
        _fail("v9 business-unavailable policies are not the exact five TON gaps")


def _projection_by_base(
    values: Iterable[dict[str, Any]],
    *,
    id_key: str,
    base_key: str = "baseSymbol",
) -> dict[str, dict[str, Any]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in values:
        grouped[str(item[base_key]).upper()].append(item)
    result: dict[str, dict[str, Any]] = {}
    for base in sorted(grouped):
        ordered = sorted(
            grouped[base],
            key=lambda item: (
                int(item.get("startMs", 0)),
                int(item.get("endExclusiveMs", 0)),
                str(item[id_key]),
            ),
        )
        result[base] = {
            "count": len(ordered),
            "minutes": sum(int(item.get("minutes", 0)) for item in ordered),
            "ids": [str(item[id_key]) for item in ordered],
            "sha256": sha256_json(ordered),
        }
    return result


def validate_v9_contract_graph(
    contract: Any,
    discovery_plan: Any,
    orchestration_binding: Any,
    source_override_evidence: Any,
    business_unavailable_evidence: Any = None,
) -> dict[str, Any]:
    """Validate the complete v9 plan graph and return canonical projections."""
    if not isinstance(contract, dict) or contract.get("schemaVersion") != SCHEMA:
        _fail("unsupported v9 repair contract schema")
    if not isinstance(discovery_plan, dict) or not isinstance(orchestration_binding, dict):
        _fail("v9 graph validation requires bound discovery and orchestration objects")
    expected_top = {
        "schemaVersion", "bindings", "frameAudits", "rawGaps",
        "documentedExclusions", "actionableGaps", "sourceOverrides",
        "businessUnavailablePolicies", "sourcePieces", "jobs", "scope",
        "counts",
    }
    if set(contract) != expected_top:
        _fail("v9 repair contract top-level fields are not exact")
    if not isinstance(source_override_evidence, dict):
        _fail("v9 graph requires stable-read source override evidence")
    source_override_report, source_override_report_sha = (
        _unwrap_source_override_evidence(source_override_evidence)
    )

    actions_raw = discovery_plan.get("actions")
    if not isinstance(actions_raw, list):
        _fail("discovery actions are missing")
    actions: dict[str, dict[str, Any]] = {}
    for action in actions_raw:
        if not isinstance(action, dict) or action.get("status") != "ready":
            continue
        base = str(action.get("baseSymbol") or "").upper()
        if not base or base in actions:
            _fail("duplicate/invalid ready discovery action")
        actions[base] = action
    ready_bases = sorted(
        str(item).upper() for item in orchestration_binding.get("readyBases", [])
    )
    if len(ready_bases) != len(set(ready_bases)) or set(actions) != set(ready_bases):
        _fail("discovery/orchestration ready-base coverage drifted")

    source_report_sha, business_report_sha = _validate_bindings(
        contract,
        discovery_plan,
        orchestration_binding,
        source_override_report,
        source_override_report_sha,
        business_unavailable_evidence,
    )
    bindings = contract["bindings"]
    histories = bindings.get("histories")
    if not isinstance(histories, list):
        _fail("history bindings are missing")
    history_bases = [
        str(item.get("baseSymbol") or "").upper()
        for item in histories
        if isinstance(item, dict)
    ]
    if history_bases != ready_bases or len(histories) != len(history_bases):
        _fail("history binding coverage/order is not the ready-base projection")
    for item in histories:
        if (
            type(item.get("bytes")) is not int
            or int(item["bytes"]) < 0
            or type(item.get("count")) is not int
            or int(item["count"]) < 0
        ):
            _fail("history binding counts are malformed")

    discovery_segments = {
        base: _normalized_discovery_segments(actions[base], base)
        for base in ready_bases
    }

    raw_values = contract.get("rawGaps")
    if not isinstance(raw_values, list):
        _fail("raw gaps are missing")
    raw_gaps = [_validate_raw_gap(item) for item in raw_values]
    if raw_gaps != sorted(
        raw_gaps, key=lambda item: (item["baseSymbol"], int(item["startMs"]))
    ):
        _fail("raw gap order is not canonical")
    if len({item["gapId"] for item in raw_gaps}) != len(raw_gaps):
        _fail("raw gap IDs are not unique")
    raw_by_id = {str(item["gapId"]): item for item in raw_gaps}
    raw_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in raw_gaps:
        if item["baseSymbol"] not in actions:
            _fail("raw gap references a non-ready base")
        raw_by_base[item["baseSymbol"]].append(item)
    for base, values in raw_by_base.items():
        for left, right in zip(values, values[1:]):
            if int(right["startMs"]) < int(left["endExclusiveMs"]):
                _fail(f"raw gaps overlap: {base}")

    orchestration_docs = orchestration_binding.get("documentedSourceGaps")
    if not isinstance(orchestration_docs, list):
        _fail("orchestration documented gaps are malformed")
    docs_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in orchestration_docs:
        if not isinstance(item, dict):
            _fail("orchestration documented gap is malformed")
        docs_by_base[str(item.get("baseSymbol") or "").upper()].append(item)
    for base in ready_bases:
        if actions[base].get("documentedSourceGaps", []) != docs_by_base.get(base, []):
            _fail(f"documented gaps are not discovery/orchestration projection: {base}")

    exclusions = contract.get("documentedExclusions")
    actionable = contract.get("actionableGaps")
    if not isinstance(exclusions, list) or not isinstance(actionable, list):
        _fail("gap partition arrays are malformed")
    expected_exclusions: list[dict[str, Any]] = []
    excluded_ids: set[str] = set()
    for base in ready_bases:
        for documented in docs_by_base.get(base, []):
            start = _parse_iso_ms(documented.get("start"))
            end = _parse_iso_ms(documented.get("end"))
            matches = [
                gap for gap in raw_by_base.get(base, [])
                if int(gap["startMs"]) == start
                and int(gap["endExclusiveMs"]) == end
            ]
            if len(matches) != 1:
                _fail(f"documented gap is not one exact raw gap: {base}")
            gap = matches[0]
            if str(gap["gapId"]) in excluded_ids:
                _fail("one raw gap is documented more than once")
            excluded_ids.add(str(gap["gapId"]))
            expected_exclusions.append({
                "baseSymbol": base,
                "gapId": gap["gapId"],
                "start": gap["start"],
                "end": gap["end"],
                "minutes": gap["minutes"],
                "documentedGap": copy.deepcopy(documented),
            })
    expected_exclusions.sort(key=lambda item: (item["baseSymbol"], item["start"]))
    expected_actionable = [
        copy.deepcopy(item) for item in raw_gaps
        if str(item["gapId"]) not in excluded_ids
    ]
    if exclusions != expected_exclusions or actionable != expected_actionable:
        _fail("actionable/documented arrays are not an exact raw-gap partition")
    actionable_by_id = {str(item["gapId"]): item for item in expected_actionable}

    overrides, override_summary_base, evidence_jobs_by_url = _validate_source_override_report(
        source_override_report,
        actions,
        actionable_by_id,
        discovery_segments,
        orchestration_binding,
    )
    if contract.get("sourceOverrides") != overrides:
        _fail("v9 contract source overrides differ from reviewed evidence")
    overrides_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for override in overrides:
        overrides_by_base[str(override["baseSymbol"]).upper()].append(override)
    effective_segments = {
        base: _effective_segments(
            base,
            discovery_segments[base],
            overrides_by_base.get(base, []),
            source_report_sha,
        )
        for base in ready_bases
    }

    if business_unavailable_evidence is None:
        policies: list[dict[str, Any]] = []
        business_summary = {"count": 0, "minutes": 0, "ids": [], "sha256": sha256_json([])}
    else:
        policies, business_summary = _validate_business_unavailable_report(
            business_unavailable_evidence,
            actions,
            actionable_by_id,
            effective_segments,
        )
    _validate_exact_ton_probe_scope(expected_actionable, policies)
    if contract.get("businessUnavailablePolicies") != policies:
        _fail("v9 business-unavailable policies differ from reviewed evidence")
    override_gap_ids = {str(item["originalGapId"]) for item in overrides}
    policy_gap_ids = {str(item["originalGapId"]) for item in policies}
    if override_gap_ids & policy_gap_ids:
        _fail("one gap cannot be both source-overridden and business-unavailable")
    policy_by_gap = {str(item["originalGapId"]): item for item in policies}

    frame_values = contract.get("frameAudits")
    if not isinstance(frame_values, list):
        _fail("frame audits are missing")
    frame_by_base: dict[str, dict[str, Any]] = {}
    expected_frame_keys = {
        "baseSymbol", "existingRows", "rawGapRanges", "rawGapMinutes",
        "documentedGapRanges", "documentedGapMinutes", "actionableGapRanges",
        "actionableGapMinutes", "requiredEventMinutes",
        "discoverySourceSegments", "effectiveSourceSegments",
        "sourceOverrideIds", "sourceOverrideMinutes",
        "businessUnavailablePolicyIds", "continuityAudit",
    }
    for frame in frame_values:
        if not isinstance(frame, dict) or set(frame) != expected_frame_keys:
            _fail("v9 frame audit fields are not exact")
        base = str(frame.get("baseSymbol") or "").upper()
        if base in frame_by_base:
            _fail("duplicate v9 frame audit")
        frame_by_base[base] = frame
    if list(frame_by_base) != ready_bases:
        _fail("v9 frame audit coverage/order drifted")
    for index, base in enumerate(ready_bases):
        frame = frame_by_base[base]
        base_raw = raw_by_base.get(base, [])
        base_exclusions = [
            item for item in expected_exclusions if item["baseSymbol"] == base
        ]
        base_actionable = [
            item for item in expected_actionable if item["baseSymbol"] == base
        ]
        base_overrides = overrides_by_base.get(base, [])
        base_policies = [item for item in policies if item["baseSymbol"] == base]
        expected_events = sorted(str(item) for item in actions[base].get("requiredEventMinutes", []))
        if (
            frame.get("existingRows") != histories[index]["count"]
            or frame.get("rawGapRanges") != len(base_raw)
            or frame.get("rawGapMinutes") != sum(int(item["minutes"]) for item in base_raw)
            or frame.get("documentedGapRanges") != len(base_exclusions)
            or frame.get("documentedGapMinutes") != sum(int(item["minutes"]) for item in base_exclusions)
            or frame.get("actionableGapRanges") != len(base_actionable)
            or frame.get("actionableGapMinutes") != sum(int(item["minutes"]) for item in base_actionable)
            or frame.get("requiredEventMinutes") != expected_events
            or frame.get("discoverySourceSegments") != discovery_segments[base]
            or frame.get("effectiveSourceSegments") != effective_segments[base]
            or frame.get("sourceOverrideIds")
            != [item["overrideId"] for item in base_overrides]
            or frame.get("sourceOverrideMinutes")
            != sum(int(item["minutes"]) for item in base_overrides)
            or frame.get("businessUnavailablePolicyIds")
            != [item["policyId"] for item in base_policies]
        ):
            _fail(f"v9 frame audit is not an exact graph projection: {base}")

    expected_pieces: list[dict[str, Any]] = []
    for gap in expected_actionable:
        expected_pieces.extend(_split_gap(
            str(gap["baseSymbol"]),
            gap,
            effective_segments[str(gap["baseSymbol"])],
            orchestration_binding,
        ))
    expected_pieces.sort(
        key=lambda item: (
            item["baseSymbol"], int(item["startMs"]),
            int(item["endExclusiveMs"]), item["sourcePieceId"],
        )
    )
    if contract.get("sourcePieces") != expected_pieces:
        _fail("source pieces are not exact actionable/effective-segment partition")
    if any(int(item["logicalPages"]) > MAX_SINGLE_LOGICAL_API_RANGE for item in expected_pieces):
        _fail("one source piece exceeds the logical page cap")
    if sum(int(item["logicalPages"]) for item in expected_pieces) > GLOBAL_LOGICAL_API_PAGE_CAP:
        _fail("source pieces exceed the global logical page cap")

    declared_jobs = contract.get("jobs")
    if not isinstance(declared_jobs, list):
        _fail("v9 API jobs are missing")
    declared_by_id = {
        str(item.get("jobId") or ""): item
        for item in declared_jobs if isinstance(item, dict)
    }
    if len(declared_by_id) != len(declared_jobs) or "" in declared_by_id:
        _fail("v9 API job IDs are missing or duplicated")
    expected_job_cores: list[dict[str, Any]] = []
    for piece in expected_pieces:
        policy = policy_by_gap.get(str(piece["gapId"]))
        requests = _partition_piece(piece, orchestration_binding)
        if policy is not None and (len(requests) != 1 or len([
            item for item in expected_pieces if item["gapId"] == piece["gapId"]
        ]) != 1):
            _fail("business-unavailable policy must own exactly one request")
        for page_index, request in enumerate(requests):
            expected_error = copy.deepcopy(policy["expectedBusinessError"]) if policy else None
            core = {
                "baseSymbol": piece["baseSymbol"],
                "gapId": piece["gapId"],
                "gapKind": piece["gapKind"],
                "sourcePieceId": piece["sourcePieceId"],
                "pageIndex": page_index,
                "contractSource": request["contractSource"],
                "source": request["source"],
                "marketSymbol": request["marketSymbol"],
                "priceFactor": request["priceFactor"],
                "start": int(request["start"]),
                "end": int(request["end"]),
                "startIso": iso_ms(int(request["start"])),
                "endInclusiveIso": iso_ms(int(request["end"])),
                "endExclusive": int(request["end"]) + INTERVAL_MS,
                "endExclusiveIso": iso_ms(int(request["end"]) + INTERVAL_MS),
                "canonicalUrl": request["canonicalUrl"],
                "authorizationStatus": piece["authorizationStatus"],
                "sourceOverrideId": piece["sourceOverrideId"],
                "jobPurpose": "business-unavailable-probe" if policy else "repair",
                "businessUnavailablePolicyId": policy["policyId"] if policy else None,
                "evidenceOnly": policy is not None,
                "expectedBusinessError": expected_error,
            }
            core["jobId"] = sha256_json(core)
            expected_job_cores.append(core)
    expected_job_cores.sort(
        key=lambda item: (
            item["baseSymbol"], int(item["start"]), int(item["pageIndex"]),
            item["jobId"],
        )
    )
    if [str(item.get("jobId") or "") for item in declared_jobs] != [
        item["jobId"] for item in expected_job_cores
    ]:
        _fail("v9 API job order/coverage is not canonical pagination projection")

    cache_root = str(bindings.get("marketCacheRoot") or "")
    cache_statuses: Counter[str] = Counter()
    evidence_statuses: Counter[str] = Counter()
    source_counts: Counter[str] = Counter()
    adapter_counts: Counter[str] = Counter()
    purpose_counts: Counter[str] = Counter()
    network_eligible_jobs = 0
    physical_budget = 0
    for core in expected_job_cores:
        declared = declared_by_id[core["jobId"]]
        if any(declared.get(key) != value for key, value in core.items()):
            _fail(f"v9 API job owner/range/purpose/URL/ID drifted: {core['jobId']}")
        cache_key = hashlib.sha256(core["canonicalUrl"].encode("utf-8")).hexdigest()
        cache_path = str(Path(cache_root) / f"{cache_key}.json")
        status = declared.get("cacheStatus")
        evidence_job = evidence_jobs_by_url.get(str(core["canonicalUrl"]))
        evidence_status = "evidence-present" if evidence_job is not None else "absent"
        if (
            declared.get("cacheKey") != cache_key
            or declared.get("cachePath") != cache_path
            or status not in {"absent", "present-valid"}
        ):
            _fail(f"v9 API job cache identity/status drifted: {core['jobId']}")
        if evidence_job is not None and status != "absent":
            _fail(f"v9 job cannot be both cache-present and evidence-present: {core['jobId']}")
        if core["sourceOverrideId"] is not None and evidence_job is None:
            _fail(f"reviewed source-override job lost collected raw evidence: {core['jobId']}")
        if evidence_job is not None and (
            evidence_job.get("overrideId") != core["sourceOverrideId"]
            or evidence_job.get("contractSource") != core["contractSource"]
            or evidence_job.get("source") != core["source"]
            or evidence_job.get("marketSymbol") != core["marketSymbol"]
            or evidence_job.get("priceFactor") != core["priceFactor"]
            or evidence_job.get("startMs") != core["start"]
            or evidence_job.get("endInclusiveMs") != core["end"]
            or evidence_job.get("endExclusiveMs") != core["endExclusive"]
        ):
            _fail(f"v9 evidence-present job owner/range drifted: {core['jobId']}")
        network_eligible = status == "absent" and evidence_job is None
        maximum_attempts = (
            BUSINESS_PROBE_MAXIMUM_ATTEMPTS
            if network_eligible and core["evidenceOnly"]
            else ORDINARY_MAXIMUM_ATTEMPTS
            if network_eligible
            else 0
        )
        common_keys = {
            *core,
            "cacheKey", "cachePath", "cacheStatus", "evidenceStatus",
            "evidenceArtifact", "networkEligible", "maximumAttempts",
        }
        if (
            declared.get("networkEligible") is not network_eligible
            or declared.get("maximumAttempts") != maximum_attempts
            or declared.get("evidenceStatus") != evidence_status
            or declared.get("evidenceArtifact")
            != (
                copy.deepcopy(evidence_job["evidenceArtifact"])
                if evidence_job is not None else None
            )
        ):
            _fail(f"v9 API job network eligibility/budget drifted: {core['jobId']}")
        if status == "absent":
            if set(declared) != common_keys:
                _fail(f"absent v9 cache evidence has extra/missing fields: {core['jobId']}")
        else:
            if set(declared) != {
                *common_keys, "cacheSha256", "cacheBytes", "cachePayloadRows"
            }:
                _fail(f"present v9 cache evidence has extra/missing fields: {core['jobId']}")
            _require_sha256(declared.get("cacheSha256"), "present v9 cache")
            if (
                type(declared.get("cacheBytes")) is not int
                or int(declared["cacheBytes"]) < 0
                or type(declared.get("cachePayloadRows")) is not int
                or int(declared["cachePayloadRows"]) < 0
            ):
                _fail("present v9 cache evidence metadata is malformed")
        cache_statuses[str(status)] += 1
        evidence_statuses[evidence_status] += 1
        source_counts[str(core["contractSource"])] += 1
        adapter_counts[str(core["source"])] += 1
        purpose_counts[str(core["jobPurpose"])] += 1
        network_eligible_jobs += int(network_eligible)
        physical_budget += maximum_attempts
    if len({item["canonicalUrl"] for item in expected_job_cores}) != len(expected_job_cores):
        _fail("v9 canonical API URLs are duplicated")
    if set(evidence_jobs_by_url) != {
        str(item["canonicalUrl"])
        for item in expected_job_cores if item["sourceOverrideId"] is not None
    }:
        _fail("v9 evidence-present URL coverage differs from source-override jobs")

    unreviewed = [
        {
            key: copy.deepcopy(piece[key])
            for key in (
                "sourcePieceId", "baseSymbol", "gapId", "gapKind",
                "contractSource", "source", "marketSymbol", "priceFactor",
                "start", "end", "minutes", "logicalPages", "requestJobs",
            )
        }
        for piece in expected_pieces
        if piece["authorizationStatus"] == "review-required"
    ]
    override_piece_scope = [
        {
            "sourcePieceId": piece["sourcePieceId"],
            "sourceOverrideId": piece["sourceOverrideId"],
            "baseSymbol": piece["baseSymbol"],
            "gapId": piece["gapId"],
            "start": piece["start"],
            "end": piece["end"],
            "contractSource": piece["contractSource"],
            "source": piece["source"],
            "marketSymbol": piece["marketSymbol"],
            "priceFactor": piece["priceFactor"],
        }
        for piece in expected_pieces
        if piece["authorizationStatus"] == "reviewed-source-override"
    ]
    business_probe_scope = [
        {
            "jobId": item["jobId"],
            "businessUnavailablePolicyId": item["businessUnavailablePolicyId"],
            "baseSymbol": item["baseSymbol"],
            "gapId": item["gapId"],
            "canonicalUrl": item["canonicalUrl"],
            "expectedBusinessError": copy.deepcopy(item["expectedBusinessError"]),
            "maximumAttempts": declared_by_id[item["jobId"]]["maximumAttempts"],
        }
        for item in expected_job_cores if item["evidenceOnly"]
    ]
    expected_scope = {
        "reviewRequired": bool(unreviewed or override_piece_scope or business_probe_scope),
        "preauthorizedSourcePieces": sum(
            item["authorizationStatus"] == "preauthorized-bounded-range"
            for item in expected_pieces
        ),
        "unreviewedSourcePieces": unreviewed,
        "unreviewedScopeSha256": sha256_json(unreviewed),
        "reviewedSourceOverridePieces": override_piece_scope,
        "sourceOverrideScopeSha256": sha256_json(override_piece_scope),
        "businessProbeJobs": business_probe_scope,
        "businessProbeScopeSha256": sha256_json(business_probe_scope),
    }
    if contract.get("scope") != expected_scope:
        _fail("v9 repair scope is not exact graph projection")

    expected_counts = {
        "historyFrames": len(histories),
        "historyBytes": sum(int(item["bytes"]) for item in histories),
        "historyRows": sum(int(item["count"]) for item in histories),
        "rawGapRanges": len(raw_gaps),
        "rawGapMinutes": sum(int(item["minutes"]) for item in raw_gaps),
        "documentedGapRanges": len(expected_exclusions),
        "documentedGapMinutes": sum(int(item["minutes"]) for item in expected_exclusions),
        "actionableGapRanges": len(expected_actionable),
        "actionableGapMinutes": sum(int(item["minutes"]) for item in expected_actionable),
        "sourceOverrides": len(overrides),
        "sourceOverrideMinutes": sum(int(item["minutes"]) for item in overrides),
        "businessUnavailablePolicies": len(policies),
        "businessUnavailableMinutes": sum(int(item["minutes"]) for item in policies),
        "effectiveSourceSegments": sum(len(items) for items in effective_segments.values()),
        "sourcePieces": len(expected_pieces),
        "logicalApiPages": sum(int(item["logicalPages"]) for item in expected_pieces),
        "apiRequestJobs": len(expected_job_cores),
        "networkEligibleJobs": network_eligible_jobs,
        "networkIneligibleJobs": len(expected_job_cores) - network_eligible_jobs,
        "globalCachePresentJobs": cache_statuses.get("present-valid", 0),
        "evidencePresentJobs": evidence_statuses.get("evidence-present", 0),
        "ordinaryNetworkJobs": sum(
            declared_by_id[item["jobId"]]["networkEligible"]
            and not item["evidenceOnly"] for item in expected_job_cores
        ),
        "businessProbeNetworkJobs": sum(
            declared_by_id[item["jobId"]]["networkEligible"]
            and item["evidenceOnly"] for item in expected_job_cores
        ),
        "physicalHttpAttemptUpperBound": physical_budget,
        "jobsByContractSource": dict(sorted(source_counts.items())),
        "jobsByAdapterSource": dict(sorted(adapter_counts.items())),
        "jobsByCacheStatus": dict(sorted(cache_statuses.items())),
        "jobsByEvidenceStatus": dict(sorted(evidence_statuses.items())),
        "jobsByPurpose": dict(sorted(purpose_counts.items())),
    }
    if contract.get("counts") != expected_counts:
        _fail("v9 counts/cache eligibility/budget are not exact projections")

    override_summary = {
        **override_summary_base,
        "sha256": sha256_json(overrides),
        "byBase": _projection_by_base(overrides, id_key="overrideId"),
    }
    business_summary = {
        **business_summary,
        "byBase": _projection_by_base(policies, id_key="policyId"),
    }
    return {
        "schemaVersion": SCHEMA,
        "contractSha256": sha256_json(contract),
        "sourceOverrideReportSha256": source_report_sha,
        "businessUnavailableReportSha256": business_report_sha,
        "readyBases": ready_bases,
        "rawGapIds": [str(item["gapId"]) for item in raw_gaps],
        "documentedGapIds": [str(item["gapId"]) for item in expected_exclusions],
        "actionableGapIds": [str(item["gapId"]) for item in expected_actionable],
        "sourceOverrideIds": [str(item["overrideId"]) for item in overrides],
        "sourceOverridesByBase": {
            base: copy.deepcopy(overrides_by_base.get(base, [])) for base in ready_bases
        },
        "effectiveSourceSegmentsByBase": copy.deepcopy(effective_segments),
        "sourcePieceIds": [str(item["sourcePieceId"]) for item in expected_pieces],
        "sourcePiecesById": {
            str(item["sourcePieceId"]): copy.deepcopy(item) for item in expected_pieces
        },
        "jobIds": [str(item["jobId"]) for item in expected_job_cores],
        "jobsById": copy.deepcopy(declared_by_id),
        "actionableGapsById": copy.deepcopy(actionable_by_id),
        "requiredEventMinutesByBase": {
            base: sorted(str(item) for item in actions[base].get("requiredEventMinutes", []))
            for base in ready_bases
        },
        "businessUnavailablePoliciesByGapId": copy.deepcopy(policy_by_gap),
        "counts": copy.deepcopy(expected_counts),
        "scope": copy.deepcopy(expected_scope),
        "legacyDocumentedGapsByBase": {
            base: copy.deepcopy(docs_by_base.get(base, [])) for base in ready_bases
        },
        "overrideSummary": override_summary,
        "businessUnavailableSummary": business_summary,
    }


def _merge_ranges(ranges: Iterable[tuple[int, int]]) -> list[tuple[int, int]]:
    merged: list[tuple[int, int]] = []
    for start, end in sorted((int(a), int(b)) for a, b in ranges if int(b) > int(a)):
        if not merged or start > merged[-1][1]:
            merged.append((start, end))
        else:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
    return merged


def _subtract_ranges(
    start: int, end: int, returned: Iterable[tuple[int, int]]
) -> list[tuple[int, int]]:
    cursor = start
    residuals: list[tuple[int, int]] = []
    for range_start, range_end in _merge_ranges(returned):
        range_start = max(start, range_start)
        range_end = min(end, range_end)
        if range_end <= cursor:
            continue
        if range_start > cursor:
            residuals.append((cursor, range_start))
        cursor = max(cursor, range_end)
        if cursor >= end:
            break
    if cursor < end:
        residuals.append((cursor, end))
    return residuals


def _parse_returned_ranges(
    job: dict[str, Any], evidence: dict[str, Any]
) -> list[tuple[int, int]]:
    values = evidence.get("returnedMinuteRanges")
    if not isinstance(values, list):
        _fail("v9 job returned-minute ranges are malformed")
    parsed: list[tuple[int, int]] = []
    for item in values:
        if not isinstance(item, dict) or set(item) != {"start", "end", "minutes"}:
            _fail("v9 job returned-minute range fields are not exact")
        start = _parse_iso_ms(item.get("start"))
        end = _parse_iso_ms(item.get("end"))
        if (
            start is None
            or end is None
            or end <= start
            or start % INTERVAL_MS
            or end % INTERVAL_MS
            or item.get("minutes") != (end - start) // INTERVAL_MS
            or start < int(job["start"])
            or end > int(job["endExclusive"])
        ):
            _fail("v9 job returned-minute range exceeds/corrupts its owner")
        parsed.append((start, end))
    if parsed != _merge_ranges(parsed):
        _fail("v9 job returned-minute ranges are not canonical")
    return parsed


_JOB_EVIDENCE_KEYS = {
    "jobId", "canonicalUrl", "classification", "ledgerAttemptCount",
    "parsedPayloadRows", "clippedRows", "returnedRows",
    "returnedMinuteRanges", "normalizedRowsSha256", "businessEnvelope",
    "rawArtifact",
}


def _validate_job_evidence(
    job: dict[str, Any], evidence: Any
) -> dict[str, Any]:
    if not isinstance(evidence, dict) or set(evidence) != _JOB_EVIDENCE_KEYS:
        _fail(f"v9 job evidence fields are not exact: {job['jobId']}")
    if (
        evidence.get("jobId") != job["jobId"]
        or evidence.get("canonicalUrl") != job["canonicalUrl"]
        or evidence.get("classification")
        not in {"success", "strict-empty", "business-error"}
        or type(evidence.get("ledgerAttemptCount")) is not int
        or not 0 <= int(evidence["ledgerAttemptCount"]) <= int(job["maximumAttempts"])
    ):
        _fail(f"v9 job evidence identity/attempt count drifted: {job['jobId']}")
    artifact = evidence.get("rawArtifact")
    expected_artifact_keys = {
        "path", "sha256", "bytes", "bodySha256", "bodyBytes", "httpStatus",
        "captureKind", "attemptNumber",
    }
    if not isinstance(artifact, dict) or set(artifact) != expected_artifact_keys:
        _fail(f"v9 raw attempt artifact binding is malformed: {job['jobId']}")
    _require_sha256(artifact.get("sha256"), "v9 raw attempt artifact")
    _require_sha256(artifact.get("bodySha256"), "v9 raw response body")
    if (
        type(artifact.get("bytes")) is not int
        or int(artifact["bytes"]) <= 0
        or type(artifact.get("bodyBytes")) is not int
        or int(artifact["bodyBytes"]) < 0
        or type(artifact.get("httpStatus")) is not int
        or artifact.get("captureKind") not in {
            "network-attempt", "bound-cache-replay", "reviewed-evidence-replay"
        }
        or type(artifact.get("attemptNumber")) is not int
    ):
        _fail(f"v9 raw attempt artifact metadata drifted: {job['jobId']}")
    if job["networkEligible"]:
        if (
            artifact["captureKind"] != "network-attempt"
            or not 1 <= int(artifact["attemptNumber"]) <= int(job["maximumAttempts"])
            or int(evidence["ledgerAttemptCount"]) < int(artifact["attemptNumber"])
        ):
            _fail(f"v9 network artifact is not a budgeted attempt: {job['jobId']}")
    elif job.get("evidenceStatus") == "evidence-present":
        evidence_artifact = job.get("evidenceArtifact")
        if (
            artifact["captureKind"] != "reviewed-evidence-replay"
            or artifact["attemptNumber"] != 0
            or evidence["ledgerAttemptCount"] != 0
            or not isinstance(evidence_artifact, dict)
            or artifact.get("path") != evidence_artifact.get("path")
            or artifact.get("sha256") != evidence_artifact.get("sha256")
            or artifact.get("bytes") != evidence_artifact.get("bytes")
            or artifact.get("bodySha256") != evidence_artifact.get("sha256")
            or artifact.get("bodyBytes") != evidence_artifact.get("bytes")
        ):
            _fail(f"reviewed-evidence v9 job artifact drifted: {job['jobId']}")
    else:
        if (
            artifact["captureKind"] != "bound-cache-replay"
            or artifact["attemptNumber"] != 0
            or evidence["ledgerAttemptCount"] != 0
            or artifact.get("path") != job.get("cachePath")
            or artifact.get("sha256") != job.get("cacheSha256")
            or artifact.get("bytes") != job.get("cacheBytes")
            or artifact.get("bodySha256") != job.get("cacheSha256")
            or artifact.get("bodyBytes") != job.get("cacheBytes")
        ):
            _fail(f"cached v9 job consumed or forged network attempts: {job['jobId']}")

    classification = evidence["classification"]
    parsed = evidence.get("parsedPayloadRows")
    clipped = evidence.get("clippedRows")
    returned = evidence.get("returnedRows")
    if any(type(value) is not int or int(value) < 0 for value in (parsed, clipped, returned)):
        _fail(f"v9 parsed/clipped/returned row counts are malformed: {job['jobId']}")
    ranges = _parse_returned_ranges(job, evidence)
    if returned != sum((end - start) // INTERVAL_MS for start, end in ranges):
        _fail(f"v9 returned rows/ranges disagree: {job['jobId']}")
    _require_sha256(evidence.get("normalizedRowsSha256"), "v9 normalized rows")
    if classification == "success":
        if returned <= 0 or parsed <= 0 or evidence.get("businessEnvelope") is None:
            _fail(f"v9 success has no parsed/returned business payload: {job['jobId']}")
        if job["evidenceOnly"]:
            _fail(f"business evidence-only probe unexpectedly became repair data: {job['jobId']}")
    elif classification == "strict-empty":
        # Strict empty is about the original valid payload, not clipping.
        if parsed != 0 or clipped != 0 or returned != 0 or ranges:
            _fail(f"v9 strict-empty was inferred after clipping: {job['jobId']}")
        envelope = evidence.get("businessEnvelope")
        if not isinstance(envelope, dict) or envelope.get("status") != "success":
            _fail(f"v9 strict-empty lacks a successful venue envelope: {job['jobId']}")
    else:
        if not job["evidenceOnly"] or job.get("expectedBusinessError") is None:
            _fail(f"unexpected v9 business error is not an authorized probe: {job['jobId']}")
        if parsed != 0 or clipped != 0 or returned != 0 or ranges:
            _fail(f"v9 business error was treated as market rows: {job['jobId']}")
        envelope = evidence.get("businessEnvelope")
        if envelope != job["expectedBusinessError"]:
            _fail(f"v9 business error differs from exact expected envelope: {job['jobId']}")
    return {
        **copy.deepcopy(evidence),
        "returnedRanges": ranges,
    }


def _json_no_duplicate_keys(raw: bytes, label: str) -> Any:
    def pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                _fail(f"{label} contains duplicate JSON key: {key}")
            result[key] = value
        return result

    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=pairs_hook)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise V9ContractGraphError(f"{label} is not strict UTF-8 JSON") from error


def validate_v9_business_candidate_artifact(
    candidate: Any, raw_body: bytes
) -> dict[str, Any]:
    """Strictly replay one candidate-exhaustion response from its raw body.

    Candidate reports are reviewed evidence, not API repair jobs, so they do
    not carry the job-range/ledger fields accepted by ``validate_v9_job_artifact``.
    This independent entry point nevertheless derives the venue envelope and
    strict-empty/business-error classification from the immutable body bytes.
    """
    expected_candidate_keys = {
        "contractSource", "adapterSource", "marketSymbol", "priceFactor",
        "canonicalUrl", "classification", "responseArtifact",
    }
    if not isinstance(candidate, dict) or set(candidate) != expected_candidate_keys:
        _fail("v9 business candidate fields are not exact")
    source = str(candidate.get("adapterSource") or "")
    if source not in {"okx", "bybit", "bybit_spot", "binance", "binance_spot"}:
        _fail("v9 business candidate adapter is unsupported")
    if candidate.get("classification") not in {"strict-empty", "business-error"}:
        _fail("v9 business candidate is not unavailable")
    artifact = candidate.get("responseArtifact")
    if not isinstance(artifact, dict) or set(artifact) != {
        "path", "sha256", "bytes", "httpStatus", "envelope"
    }:
        _fail("v9 business candidate response artifact fields are not exact")
    _require_sha256(artifact.get("sha256"), "v9 business candidate raw body")
    if (
        not isinstance(raw_body, bytes)
        or artifact.get("sha256") != hashlib.sha256(raw_body).hexdigest()
        or artifact.get("bytes") != len(raw_body)
        or type(artifact.get("httpStatus")) is not int
    ):
        _fail("v9 business candidate raw SHA/length/status binding drifted")
    payload = _json_no_duplicate_keys(raw_body, "v9 business candidate raw body")
    business_error: dict[str, str] | None = None
    if source == "okx":
        if not isinstance(payload, dict):
            _fail("v9 OKX candidate business envelope is malformed")
        code = str(payload.get("code"))
        message = str(payload.get("msg") or "")
        if code != "0":
            business_error = {"venue": "okx", "code": code, "message": message}
        success_envelope = {
            "status": "success", "venue": "okx", "code": code,
            "message": message,
        }
    elif source in {"bybit", "bybit_spot"}:
        if not isinstance(payload, dict):
            _fail("v9 Bybit candidate business envelope is malformed")
        code = str(payload.get("retCode"))
        message = str(payload.get("retMsg") or "")
        if payload.get("retCode") != 0:
            business_error = {"venue": source, "code": code, "message": message}
        success_envelope = {
            "status": "success", "venue": source, "code": code,
            "message": message,
        }
    else:
        if isinstance(payload, dict):
            business_error = {
                "venue": source,
                "code": str(payload.get("code")),
                "message": str(payload.get("msg") or ""),
            }
        success_envelope = {
            "status": "success", "venue": source,
            "code": "list-payload", "message": "",
        }
    if business_error is not None:
        classification = "business-error"
        envelope: dict[str, Any] = business_error
        parsed_rows = 0
    else:
        try:
            builder.market.validate_candle_payload_for_url(
                str(candidate.get("canonicalUrl") or ""), payload
            )
            parsed = builder.market.parse_candles(source, payload)
        except (RuntimeError, TypeError, ValueError) as error:
            raise V9ContractGraphError(
                "v9 successful candidate payload is invalid"
            ) from error
        parsed_rows = len(parsed)
        classification = "strict-empty" if parsed_rows == 0 else "available"
        envelope = success_envelope
    if (
        classification != candidate.get("classification")
        or envelope != artifact.get("envelope")
    ):
        _fail("v9 business candidate declaration differs from raw replay")
    return {
        "classification": classification,
        "businessEnvelope": copy.deepcopy(envelope),
        "parsedPayloadRows": parsed_rows,
        "rawSha256": hashlib.sha256(raw_body).hexdigest(),
        "rawBytes": len(raw_body),
    }


def _compress_timestamps(values: Iterable[int]) -> list[dict[str, Any]]:
    ordered = sorted(set(int(value) for value in values))
    if not ordered:
        return []
    ranges: list[dict[str, Any]] = []
    start = previous = ordered[0]
    for timestamp in ordered[1:]:
        if timestamp == previous + INTERVAL_MS:
            previous = timestamp
            continue
        ranges.append({
            "start": iso_ms(start),
            "end": iso_ms(previous + INTERVAL_MS),
            "minutes": (previous + INTERVAL_MS - start) // INTERVAL_MS,
        })
        start = previous = timestamp
    ranges.append({
        "start": iso_ms(start),
        "end": iso_ms(previous + INTERVAL_MS),
        "minutes": (previous + INTERVAL_MS - start) // INTERVAL_MS,
    })
    return ranges


def validate_v9_job_artifact(
    job: Any,
    evidence: Any,
    raw_body: Any,
) -> dict[str, Any]:
    """Reparse one stable-open raw body and derive its exact disposition.

    The executor must durably publish ``raw_body`` before calling this helper.
    Bootstrap/formal replay stable-opens the same bound path and invokes this
    helper again, so a rehashed job report cannot turn a business error or a
    clipped non-empty payload into strict empty.
    """
    if not isinstance(job, dict) or not isinstance(raw_body, bytes):
        _fail("v9 raw artifact validation requires job and byte snapshot")
    validated = _validate_job_evidence(job, evidence)
    artifact = validated["rawArtifact"]
    raw_sha = hashlib.sha256(raw_body).hexdigest()
    if (
        len(raw_body) != artifact["bodyBytes"]
        or raw_sha != artifact["bodySha256"]
        or (
            artifact["captureKind"] != "network-attempt"
            and (
                len(raw_body) != artifact["bytes"]
                or raw_sha != artifact["sha256"]
            )
        )
    ):
        _fail(f"v9 raw response body SHA/length drifted: {job['jobId']}")
    if artifact["httpStatus"] != 200:
        _fail(f"v9 API HTTP status is not successful: {job['jobId']}")
    payload = _json_no_duplicate_keys(raw_body, f"v9 raw response {job['jobId']}")
    source = str(job["source"])
    business_error: dict[str, Any] | None = None
    if source == "okx":
        if not isinstance(payload, dict):
            _fail(f"v9 OKX response envelope is malformed: {job['jobId']}")
        code = str(payload.get("code"))
        message = str(payload.get("msg") or "")
        if code != "0":
            business_error = {"venue": "okx", "code": code, "message": message}
        success_envelope = {
            "status": "success", "venue": "okx", "code": code, "message": message
        }
    elif source in {"bybit", "bybit_spot"}:
        if not isinstance(payload, dict):
            _fail(f"v9 Bybit response envelope is malformed: {job['jobId']}")
        code = str(payload.get("retCode"))
        message = str(payload.get("retMsg") or "")
        if payload.get("retCode") != 0:
            business_error = {"venue": source, "code": code, "message": message}
        success_envelope = {
            "status": "success", "venue": source, "code": code, "message": message
        }
    elif source in {"binance", "binance_spot"}:
        if isinstance(payload, dict):
            business_error = {
                "venue": source,
                "code": str(payload.get("code")),
                "message": str(payload.get("msg") or ""),
            }
        success_envelope = {
            "status": "success", "venue": source,
            "code": "list-payload", "message": "",
        }
    else:
        _fail(f"unsupported v9 job source: {source}")

    if business_error is not None:
        derived_classification = "business-error"
        parsed_payload_rows = 0
        clipped_rows = 0
        rows: list[dict[str, Any]] = []
        returned_minutes: list[int] = []
        envelope = business_error
    else:
        try:
            builder.market.validate_candle_payload_for_url(str(job["canonicalUrl"]), payload)
            parsed = builder.market.parse_candles(source, payload)
        except (RuntimeError, TypeError, ValueError) as error:
            raise V9ContractGraphError(
                f"v9 successful business payload is invalid: {job['jobId']}"
            ) from error
        parsed_payload_rows = len(parsed)
        clipped_rows = 0
        rows = []
        returned_minutes = []
        previous: int | None = None
        for item in parsed:
            candle = builder.make_candle(source, item, float(job["priceFactor"]))
            if not isinstance(candle, dict) or set(candle) != {
                "time", "open", "high", "low", "close", "volume"
            }:
                _fail(f"v9 payload row cannot be normalized: {job['jobId']}")
            timestamp = int(candle["time"]) * 1000
            if timestamp % INTERVAL_MS or (previous is not None and timestamp <= previous):
                _fail(f"v9 normalized timestamps are not canonical: {job['jobId']}")
            previous = timestamp
            if int(job["start"]) <= timestamp < int(job["endExclusive"]):
                rows.append(candle)
                returned_minutes.append(timestamp)
            else:
                clipped_rows += 1
        if clipped_rows:
            _fail(f"v9 payload contains out-of-range rows: {job['jobId']}")
        derived_classification = "success" if parsed_payload_rows else "strict-empty"
        envelope = success_envelope
    expected_ranges = _compress_timestamps(returned_minutes)
    if (
        validated["classification"] != derived_classification
        or validated["parsedPayloadRows"] != parsed_payload_rows
        or validated["clippedRows"] != clipped_rows
        or validated["returnedRows"] != len(rows)
        or validated["returnedMinuteRanges"] != expected_ranges
        or validated["normalizedRowsSha256"] != sha256_json(rows)
        or validated["businessEnvelope"] != envelope
    ):
        _fail(f"v9 job report is not exact raw-body replay: {job['jobId']}")
    if job.get("evidenceStatus") == "evidence-present":
        evidence_artifact = job["evidenceArtifact"]
        if (
            evidence_artifact.get("normalizedRows") != len(rows)
            or len(rows) != (int(job["endExclusive"]) - int(job["start"])) // INTERVAL_MS
        ):
            _fail(f"v9 evidence-present artifact does not exactly fill its job: {job['jobId']}")
    return validated


def validate_v9_raw_attempt_receipt(
    job: Any,
    receipt: Any,
    *,
    execution_id: str,
    repair_plan_sha256: str,
    contract_sha256: str,
) -> bytes:
    """Validate an atomic pre-parse network receipt and return its body bytes."""
    expected_keys = {
        "schemaVersion", "executionId", "repairPlanSha256", "contractSha256",
        "jobId", "canonicalUrl", "attemptNumber", "httpStatus", "bodyBase64",
        "bodySha256", "bodyBytes", "capturedAt",
    }
    if not isinstance(job, dict) or not isinstance(receipt, dict) or set(receipt) != expected_keys:
        _fail("v9 raw attempt receipt fields are not exact")
    if (
        receipt.get("schemaVersion") != RAW_ATTEMPT_RECEIPT_SCHEMA
        or receipt.get("executionId") != execution_id
        or receipt.get("repairPlanSha256") != repair_plan_sha256
        or receipt.get("contractSha256") != contract_sha256
        or receipt.get("jobId") != job.get("jobId")
        or receipt.get("canonicalUrl") != job.get("canonicalUrl")
        or type(receipt.get("attemptNumber")) is not int
        or not 1 <= int(receipt["attemptNumber"]) <= int(job.get("maximumAttempts", 0))
        or type(receipt.get("httpStatus")) is not int
        or not isinstance(receipt.get("capturedAt"), str)
    ):
        _fail("v9 raw attempt receipt authority/owner drifted")
    try:
        body = base64.b64decode(str(receipt.get("bodyBase64") or ""), validate=True)
    except (ValueError, TypeError) as error:
        raise V9ContractGraphError("v9 raw attempt body is not canonical base64") from error
    if (
        receipt.get("bodyBytes") != len(body)
        or receipt.get("bodySha256") != hashlib.sha256(body).hexdigest()
    ):
        _fail("v9 raw attempt body SHA/length drifted")
    return body


def _expected_residual_gaps(
    context: dict[str, Any],
    evidence_by_id: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    jobs = context["jobsById"]
    pieces = context["sourcePiecesById"]
    jobs_by_gap: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for job_id in context["jobIds"]:
        jobs_by_gap[str(jobs[job_id]["gapId"])].append(jobs[job_id])
    residuals: list[dict[str, Any]] = []
    for gap_id in context["actionableGapIds"]:
        gap = context["actionableGapsById"][gap_id]
        gap_jobs = jobs_by_gap[gap_id]
        returned = [
            item
            for job in gap_jobs
            for item in evidence_by_id[str(job["jobId"])]["returnedRanges"]
        ]
        for residual_start, residual_end in _subtract_ranges(
            int(gap["startMs"]), int(gap["endExclusiveMs"]), returned
        ):
            boundaries = {residual_start, residual_end}
            for job in gap_jobs:
                if int(job["endExclusive"]) > residual_start and int(job["start"]) < residual_end:
                    boundaries.add(max(residual_start, int(job["start"])))
                    boundaries.add(min(residual_end, int(job["endExclusive"])))
            for start, end in zip(sorted(boundaries), sorted(boundaries)[1:]):
                if end <= start:
                    continue
                owner_jobs = [
                    job for job in gap_jobs
                    if int(job["start"]) <= start and end <= int(job["endExclusive"])
                ]
                if len(owner_jobs) != 1:
                    _fail("v9 residual range is not owned by exactly one canonical job")
                job = owner_jobs[0]
                piece = pieces[str(job["sourcePieceId"])]
                evidence = evidence_by_id[str(job["jobId"])]
                empty_ids = [str(job["jobId"])] if evidence["classification"] == "strict-empty" else []
                business_ids = [str(job["jobId"])] if evidence["classification"] == "business-error" else []
                residuals.append({
                    "baseSymbol": gap["baseSymbol"],
                    "gapKind": gap["kind"],
                    "originalGapId": gap_id,
                    "sourcePieceId": piece["sourcePieceId"],
                    "contractSource": piece["contractSource"],
                    "source": piece["source"],
                    "marketSymbol": piece["marketSymbol"],
                    "start": iso_ms(start),
                    "end": iso_ms(end),
                    "startMs": start,
                    "endExclusiveMs": end,
                    "minutes": (end - start) // INTERVAL_MS,
                    "strictEmptyJobIds": empty_ids,
                    "businessErrorJobIds": business_ids,
                })
    return residuals


def derive_v9_residual_gaps(
    contract_context: Any,
    *,
    job_evidence_by_id: Any,
    raw_artifact_bytes_by_job_id: Any,
) -> dict[str, Any]:
    """Replay every raw artifact and derive exact half-open residuals.

    Executors use this before a reviewed overlay exists.  The later resolution
    validator repeats the same derivation and requires the result document to
    contain an identical residual array.
    """
    if not isinstance(contract_context, dict) or contract_context.get("schemaVersion") != SCHEMA:
        _fail("v9 residual derivation requires canonical contract context")
    job_ids = contract_context.get("jobIds")
    if (
        not isinstance(job_ids, list)
        or not isinstance(job_evidence_by_id, dict)
        or set(job_evidence_by_id) != set(job_ids)
        or not isinstance(raw_artifact_bytes_by_job_id, dict)
        or set(raw_artifact_bytes_by_job_id) != set(job_ids)
    ):
        _fail("v9 residual derivation job/raw coverage differs from the plan")
    validated = {
        job_id: validate_v9_job_artifact(
            contract_context["jobsById"][job_id],
            job_evidence_by_id[job_id],
            raw_artifact_bytes_by_job_id[job_id],
        )
        for job_id in job_ids
    }
    return {
        "residualGaps": _expected_residual_gaps(contract_context, validated),
        "validatedJobEvidenceById": validated,
    }


def validate_v9_resolution_graph(
    contract_context: Any,
    result: Any,
    overlay: Any,
    *,
    job_evidence_by_id: Any,
    raw_artifact_bytes_by_job_id: Any,
    business_unavailable_evidence: Any = None,
) -> dict[str, Any]:
    """Validate strict-empty/business-unavailable residual resolution evidence."""
    if not isinstance(contract_context, dict) or contract_context.get("schemaVersion") != SCHEMA:
        _fail("v9 resolution validation requires canonical contract context")
    if not isinstance(result, dict) or result.get("schemaVersion") != "full-history-api-repair-result-v9":
        _fail("v9 repair result schema drifted")
    if not isinstance(job_evidence_by_id, dict) or set(job_evidence_by_id) != set(
        contract_context["jobIds"]
    ):
        _fail("v9 result job evidence coverage differs from the plan")
    if (
        not isinstance(raw_artifact_bytes_by_job_id, dict)
        or set(raw_artifact_bytes_by_job_id) != set(contract_context["jobIds"])
    ):
        _fail("v9 raw artifact byte coverage differs from the plan")
    validated_jobs = {
        job_id: validate_v9_job_artifact(
            contract_context["jobsById"][job_id],
            job_evidence_by_id[job_id],
            raw_artifact_bytes_by_job_id[job_id],
        )
        for job_id in contract_context["jobIds"]
    }
    expected_residuals = _expected_residual_gaps(contract_context, validated_jobs)
    if result.get("residualGaps") != expected_residuals:
        _fail("v9 result residuals are not exact returned-minute subtraction")

    if expected_residuals:
        if not isinstance(overlay, dict) or set(overlay) != {
            "schemaVersion", "status", "repairPlanSha256",
            "repairAuthorizationSha256", "priorIncompleteResultPath",
            "priorIncompleteResultSha256", "priorIncompleteResultBytes",
            "reviewedBy", "reviewedAt", "resolutions",
        }:
            _fail("v9 residuals require one exact reviewed overlay")
        if (
            overlay.get("schemaVersion") != RESOLUTION_SCHEMA
            or overlay.get("status") != "reviewed"
            or not str(overlay.get("reviewedBy") or "").strip()
            or not str(overlay.get("reviewedAt") or "").strip()
            or not isinstance(overlay.get("resolutions"), list)
        ):
            _fail("v9 resolution overlay schema/status/reviewer drifted")
    else:
        if overlay is not None:
            _fail("v9 resolution overlay exists without residual gaps")
        return {
            "reviewedGapsByBase": {base: [] for base in contract_context["readyBases"]},
            "reviewedSummary": {
                "count": 0, "minutes": 0, "ids": [], "sha256": sha256_json([]),
                "byKind": {},
            },
            "resolutionKindsByGapId": {},
            "validatedJobEvidenceById": validated_jobs,
        }

    resolutions = overlay["resolutions"]
    if len(resolutions) != len(expected_residuals):
        _fail("v9 overlay resolution count differs from exact residuals")
    reviewed_by_base: dict[str, list[dict[str, Any]]] = {
        base: [] for base in contract_context["readyBases"]
    }
    resolution_kinds: dict[str, str] = {}
    reviewed: list[dict[str, Any]] = []
    policy_by_gap = contract_context["businessUnavailablePoliciesByGapId"]
    expected_resolution_keys = {
        "resolutionId", "baseSymbol", "gapKind", "originalGapId",
        "sourcePieceId", "startMs", "endExclusiveMs", "start", "end",
        "minutes", "resolutionKind", "reason", "strictEmptyJobIds",
        "businessErrorJobIds", "candidateExhaustionEvidenceSha256",
        "requiredEventIntersection", "evidenceSha256",
    }
    for residual, resolution in zip(expected_residuals, resolutions):
        if not isinstance(resolution, dict) or set(resolution) != expected_resolution_keys:
            _fail("v9 reviewed resolution fields are not exact")
        base = str(residual["baseSymbol"])
        if (
            residual["gapKind"] != "internal"
            or resolution.get("gapKind") != "internal"
            or any(resolution.get(key) != residual.get(key) for key in (
                "baseSymbol", "originalGapId", "sourcePieceId", "startMs",
                "endExclusiveMs", "start", "end", "minutes",
            ))
        ):
            _fail("v9 reviewed resolution is not one exact internal residual")
        required = [
            value for value in contract_context["requiredEventMinutesByBase"][base]
            if int(residual["startMs"]) <= int(_parse_iso_ms(value)) < int(residual["endExclusiveMs"])
        ]
        if required or resolution.get("requiredEventIntersection") != required:
            _fail("v9 reviewed residual intersects a required event")
        kind = resolution.get("resolutionKind")
        strict_ids = residual["strictEmptyJobIds"]
        business_ids = residual["businessErrorJobIds"]
        if kind == "valid-empty":
            if (
                resolution.get("strictEmptyJobIds") != strict_ids
                or not strict_ids
                or resolution.get("businessErrorJobIds") != []
                or resolution.get("candidateExhaustionEvidenceSha256") is not None
                or any(validated_jobs[job_id]["classification"] != "strict-empty" for job_id in strict_ids)
            ):
                _fail("v9 valid-empty resolution is not strict raw-payload empty")
        elif kind == "business-unavailable":
            policy = policy_by_gap.get(str(residual["originalGapId"]))
            if (
                policy is None
                or resolution.get("strictEmptyJobIds") != []
                or resolution.get("businessErrorJobIds") != business_ids
                or not business_ids
                or resolution.get("candidateExhaustionEvidenceSha256")
                != policy.get("candidateExhaustionEvidenceSha256")
                or any(validated_jobs[job_id]["classification"] != "business-error" for job_id in business_ids)
            ):
                _fail("v9 business-unavailable resolution lacks exact error/exhaustion evidence")
        else:
            _fail("v9 resolution kind is unsupported")
        evidence_projection = {
            "priorIncompleteResultSha256": overlay["priorIncompleteResultSha256"],
            "residualGap": copy.deepcopy(residual),
            "resolutionKind": kind,
            "jobEvidence": [
                copy.deepcopy(job_evidence_by_id[job_id])
                for job_id in [*strict_ids, *business_ids]
            ],
            "candidateExhaustionEvidenceSha256": resolution.get(
                "candidateExhaustionEvidenceSha256"
            ),
        }
        if resolution.get("evidenceSha256") != sha256_json(evidence_projection):
            _fail("v9 resolution evidence digest is not reproducible")
        id_core = {
            key: copy.deepcopy(value)
            for key, value in resolution.items()
            if key not in {"resolutionId", "evidenceSha256"}
        }
        if resolution.get("resolutionId") != sha256_json(id_core):
            _fail("v9 resolution ID is not derived from its core")
        piece = contract_context["sourcePiecesById"][residual["sourcePieceId"]]
        reviewed_gap = {
            "id": (
                "api-empty-" if kind == "valid-empty" else "api-business-unavailable-"
            ) + str(resolution["resolutionId"])[:20],
            "baseSymbol": base,
            "source": piece["contractSource"],
            "marketSymbol": piece["marketSymbol"],
            "timeframe": TIMEFRAME,
            "start": residual["start"],
            "end": residual["end"],
            "reason": str(resolution["reason"]),
            "boundaryDerivation": (
                "reviewed-exact-valid-empty-api-jobs"
                if kind == "valid-empty"
                else "reviewed-exact-business-unavailable-api-evidence"
            ),
            "originalGapId": residual["originalGapId"],
            "sourcePieceId": residual["sourcePieceId"],
            "resolutionId": resolution["resolutionId"],
            "resolutionKind": kind,
            "resolutionEvidenceSha256": resolution["evidenceSha256"],
            "strictEmptyJobIds": copy.deepcopy(strict_ids),
            "businessErrorJobIds": copy.deepcopy(business_ids),
            "candidateExhaustionEvidenceSha256": resolution.get(
                "candidateExhaustionEvidenceSha256"
            ),
        }
        reviewed_by_base[base].append(reviewed_gap)
        reviewed.append(reviewed_gap)
        resolution_kinds[str(residual["originalGapId"])] = str(kind)
    ids = [str(item["id"]) for item in reviewed]
    summary = {
        "count": len(reviewed),
        "minutes": sum(
            (int(_parse_iso_ms(item["end"])) - int(_parse_iso_ms(item["start"])))
            // INTERVAL_MS
            for item in reviewed
        ),
        "ids": ids,
        "sha256": sha256_json(reviewed),
        "byKind": dict(sorted(Counter(item["resolutionKind"] for item in reviewed).items())),
    }
    return {
        "reviewedGapsByBase": reviewed_by_base,
        "reviewedSummary": summary,
        "resolutionKindsByGapId": resolution_kinds,
        "validatedJobEvidenceById": validated_jobs,
    }


def build_v9_contract_from_v8_projection(
    v8_contract: Any,
    discovery_plan: Any,
    orchestration_binding: Any,
    source_override_evidence: Any,
    source_override_binding: Any,
    *,
    business_unavailable_evidence: Any = None,
    business_unavailable_binding: Any = None,
) -> dict[str, Any]:
    """Construct a canonical v9 graph from a freshly rebuilt v8-shaped scan.

    ``v8_contract`` is only a convenient in-memory projection produced by the
    current scanner.  Its plan/result bytes are not trusted or cited.  The
    returned graph is independently validated under :data:`SCHEMA`; frozen v8
    lineage comes exclusively from the reviewed override report bindings.
    """
    if not isinstance(v8_contract, dict) or not isinstance(discovery_plan, dict):
        _fail("v9 construction requires fresh scan/discovery projections")
    source_report, source_report_sha = _unwrap_source_override_evidence(
        source_override_evidence
    )
    actions = {
        str(item.get("baseSymbol") or "").upper(): item
        for item in discovery_plan.get("actions", [])
        if isinstance(item, dict) and item.get("status") == "ready"
    }
    ready_bases = sorted(
        str(item).upper() for item in orchestration_binding.get("readyBases", [])
    )
    raw_gaps = [_validate_raw_gap(item) for item in v8_contract.get("rawGaps", [])]
    actionable = copy.deepcopy(v8_contract.get("actionableGaps", []))
    actionable_by_id = {str(item["gapId"]): item for item in actionable}
    discovery_segments = {
        base: _normalized_discovery_segments(actions[base], base)
        for base in ready_bases
    }
    overrides, _summary, evidence_jobs_by_url = _validate_source_override_report(
        source_report,
        actions,
        actionable_by_id,
        discovery_segments,
        orchestration_binding,
    )
    overrides_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for override in overrides:
        overrides_by_base[str(override["baseSymbol"])].append(override)
    source_file_sha = _require_sha256(
        source_override_binding.get("sha256")
        if isinstance(source_override_binding, dict) else None,
        "reviewed source override report",
    )
    effective_segments = {
        base: _effective_segments(
            base, discovery_segments[base], overrides_by_base.get(base, []),
            source_file_sha,
        )
        for base in ready_bases
    }
    if business_unavailable_evidence is None:
        policies: list[dict[str, Any]] = []
    else:
        policies, _business_summary = _validate_business_unavailable_report(
            business_unavailable_evidence,
            actions,
            actionable_by_id,
            effective_segments,
        )
    _validate_exact_ton_probe_scope(actionable, policies)
    policy_by_gap = {str(item["originalGapId"]): item for item in policies}

    pieces: list[dict[str, Any]] = []
    for gap in actionable:
        pieces.extend(_split_gap(
            str(gap["baseSymbol"]), gap,
            effective_segments[str(gap["baseSymbol"])], orchestration_binding,
        ))
    pieces.sort(key=lambda item: (
        item["baseSymbol"], int(item["startMs"]), int(item["endExclusiveMs"]),
        item["sourcePieceId"],
    ))
    old_jobs_by_url = {
        str(item.get("canonicalUrl")): item
        for item in v8_contract.get("jobs", []) if isinstance(item, dict)
    }
    cache_root = str(v8_contract.get("bindings", {}).get("marketCacheRoot") or "")
    jobs: list[dict[str, Any]] = []
    for piece in pieces:
        policy = policy_by_gap.get(str(piece["gapId"]))
        for page_index, request in enumerate(_partition_piece(piece, orchestration_binding)):
            core = {
                "baseSymbol": piece["baseSymbol"],
                "gapId": piece["gapId"],
                "gapKind": piece["gapKind"],
                "sourcePieceId": piece["sourcePieceId"],
                "pageIndex": page_index,
                "contractSource": request["contractSource"],
                "source": request["source"],
                "marketSymbol": request["marketSymbol"],
                "priceFactor": request["priceFactor"],
                "start": int(request["start"]),
                "end": int(request["end"]),
                "startIso": iso_ms(int(request["start"])),
                "endInclusiveIso": iso_ms(int(request["end"])),
                "endExclusive": int(request["end"]) + INTERVAL_MS,
                "endExclusiveIso": iso_ms(int(request["end"]) + INTERVAL_MS),
                "canonicalUrl": request["canonicalUrl"],
                "authorizationStatus": piece["authorizationStatus"],
                "sourceOverrideId": piece["sourceOverrideId"],
                "jobPurpose": "business-unavailable-probe" if policy else "repair",
                "businessUnavailablePolicyId": policy["policyId"] if policy else None,
                "evidenceOnly": policy is not None,
                "expectedBusinessError": (
                    copy.deepcopy(policy["expectedBusinessError"]) if policy else None
                ),
            }
            core["jobId"] = sha256_json(core)
            cache_key = hashlib.sha256(core["canonicalUrl"].encode("utf-8")).hexdigest()
            cache_path = str(Path(cache_root) / f"{cache_key}.json")
            old = old_jobs_by_url.get(core["canonicalUrl"])
            evidence_job = evidence_jobs_by_url.get(core["canonicalUrl"])
            status = str(old.get("cacheStatus")) if old is not None else "absent"
            if status not in {"absent", "present-valid"}:
                _fail("fresh scan supplied an unsupported cache disposition")
            if evidence_job is not None and status != "absent":
                _fail("fresh scan would double-authorize cache and reviewed evidence")
            network_eligible = status == "absent" and evidence_job is None
            maximum_attempts = (
                BUSINESS_PROBE_MAXIMUM_ATTEMPTS
                if network_eligible and policy is not None
                else ORDINARY_MAXIMUM_ATTEMPTS if network_eligible else 0
            )
            job = {
                **core,
                "cacheKey": cache_key,
                "cachePath": cache_path,
                "cacheStatus": status,
                "evidenceStatus": (
                    "evidence-present" if evidence_job is not None else "absent"
                ),
                "evidenceArtifact": (
                    copy.deepcopy(evidence_job["evidenceArtifact"])
                    if evidence_job is not None else None
                ),
                "networkEligible": network_eligible,
                "maximumAttempts": maximum_attempts,
            }
            if status == "present-valid":
                for key in ("cacheSha256", "cacheBytes", "cachePayloadRows"):
                    if old is None or key not in old:
                        _fail("fresh present cache projection is incomplete")
                    job[key] = copy.deepcopy(old[key])
            jobs.append(job)
    jobs.sort(key=lambda item: (
        item["baseSymbol"], int(item["start"]), int(item["pageIndex"]), item["jobId"]
    ))

    histories = copy.deepcopy(v8_contract.get("bindings", {}).get("histories", []))
    old_frames = {
        str(item.get("baseSymbol")): item
        for item in v8_contract.get("frameAudits", []) if isinstance(item, dict)
    }
    exclusions = copy.deepcopy(v8_contract.get("documentedExclusions", []))
    frames: list[dict[str, Any]] = []
    for index, base in enumerate(ready_bases):
        base_raw = [item for item in raw_gaps if item["baseSymbol"] == base]
        base_exclusions = [item for item in exclusions if item["baseSymbol"] == base]
        base_actionable = [item for item in actionable if item["baseSymbol"] == base]
        base_overrides = overrides_by_base.get(base, [])
        base_policies = [item for item in policies if item["baseSymbol"] == base]
        frames.append({
            "baseSymbol": base,
            "existingRows": int(histories[index]["count"]),
            "rawGapRanges": len(base_raw),
            "rawGapMinutes": sum(int(item["minutes"]) for item in base_raw),
            "documentedGapRanges": len(base_exclusions),
            "documentedGapMinutes": sum(int(item["minutes"]) for item in base_exclusions),
            "actionableGapRanges": len(base_actionable),
            "actionableGapMinutes": sum(int(item["minutes"]) for item in base_actionable),
            "requiredEventMinutes": sorted(
                str(item) for item in actions[base].get("requiredEventMinutes", [])
            ),
            "discoverySourceSegments": discovery_segments[base],
            "effectiveSourceSegments": effective_segments[base],
            "sourceOverrideIds": [item["overrideId"] for item in base_overrides],
            "sourceOverrideMinutes": sum(int(item["minutes"]) for item in base_overrides),
            "businessUnavailablePolicyIds": [item["policyId"] for item in base_policies],
            "continuityAudit": copy.deepcopy(old_frames[base].get("continuityAudit", {})),
        })

    unreviewed = [{
        key: copy.deepcopy(piece[key])
        for key in (
            "sourcePieceId", "baseSymbol", "gapId", "gapKind", "contractSource",
            "source", "marketSymbol", "priceFactor", "start", "end", "minutes",
            "logicalPages", "requestJobs",
        )
    } for piece in pieces if piece["authorizationStatus"] == "review-required"]
    override_scope = [{
        "sourcePieceId": piece["sourcePieceId"],
        "sourceOverrideId": piece["sourceOverrideId"],
        "baseSymbol": piece["baseSymbol"],
        "gapId": piece["gapId"],
        "start": piece["start"],
        "end": piece["end"],
        "contractSource": piece["contractSource"],
        "source": piece["source"],
        "marketSymbol": piece["marketSymbol"],
        "priceFactor": piece["priceFactor"],
    } for piece in pieces if piece["authorizationStatus"] == "reviewed-source-override"]
    business_scope = [{
        "jobId": job["jobId"],
        "businessUnavailablePolicyId": job["businessUnavailablePolicyId"],
        "baseSymbol": job["baseSymbol"],
        "gapId": job["gapId"],
        "canonicalUrl": job["canonicalUrl"],
        "expectedBusinessError": copy.deepcopy(job["expectedBusinessError"]),
        "maximumAttempts": job["maximumAttempts"],
    } for job in jobs if job["evidenceOnly"]]
    scope = {
        "reviewRequired": bool(unreviewed or override_scope or business_scope),
        "preauthorizedSourcePieces": sum(
            item["authorizationStatus"] == "preauthorized-bounded-range" for item in pieces
        ),
        "unreviewedSourcePieces": unreviewed,
        "unreviewedScopeSha256": sha256_json(unreviewed),
        "reviewedSourceOverridePieces": override_scope,
        "sourceOverrideScopeSha256": sha256_json(override_scope),
        "businessProbeJobs": business_scope,
        "businessProbeScopeSha256": sha256_json(business_scope),
    }
    cache_counts = Counter(str(item["cacheStatus"]) for item in jobs)
    evidence_counts = Counter(str(item["evidenceStatus"]) for item in jobs)
    source_counts = Counter(str(item["contractSource"]) for item in jobs)
    adapter_counts = Counter(str(item["source"]) for item in jobs)
    purpose_counts = Counter(str(item["jobPurpose"]) for item in jobs)
    counts = {
        "historyFrames": len(histories),
        "historyBytes": sum(int(item["bytes"]) for item in histories),
        "historyRows": sum(int(item["count"]) for item in histories),
        "rawGapRanges": len(raw_gaps),
        "rawGapMinutes": sum(int(item["minutes"]) for item in raw_gaps),
        "documentedGapRanges": len(exclusions),
        "documentedGapMinutes": sum(int(item["minutes"]) for item in exclusions),
        "actionableGapRanges": len(actionable),
        "actionableGapMinutes": sum(int(item["minutes"]) for item in actionable),
        "sourceOverrides": len(overrides),
        "sourceOverrideMinutes": sum(int(item["minutes"]) for item in overrides),
        "businessUnavailablePolicies": len(policies),
        "businessUnavailableMinutes": sum(int(item["minutes"]) for item in policies),
        "effectiveSourceSegments": sum(len(items) for items in effective_segments.values()),
        "sourcePieces": len(pieces),
        "logicalApiPages": sum(int(item["logicalPages"]) for item in pieces),
        "apiRequestJobs": len(jobs),
        "networkEligibleJobs": sum(bool(item["networkEligible"]) for item in jobs),
        "networkIneligibleJobs": sum(not item["networkEligible"] for item in jobs),
        "globalCachePresentJobs": cache_counts.get("present-valid", 0),
        "evidencePresentJobs": evidence_counts.get("evidence-present", 0),
        "ordinaryNetworkJobs": sum(
            item["networkEligible"] and not item["evidenceOnly"] for item in jobs
        ),
        "businessProbeNetworkJobs": sum(
            item["networkEligible"] and item["evidenceOnly"] for item in jobs
        ),
        "physicalHttpAttemptUpperBound": sum(int(item["maximumAttempts"]) for item in jobs),
        "jobsByContractSource": dict(sorted(source_counts.items())),
        "jobsByAdapterSource": dict(sorted(adapter_counts.items())),
        "jobsByCacheStatus": dict(sorted(cache_counts.items())),
        "jobsByEvidenceStatus": dict(sorted(evidence_counts.items())),
        "jobsByPurpose": dict(sorted(purpose_counts.items())),
    }
    old_bindings = v8_contract.get("bindings", {})
    contract = {
        "schemaVersion": SCHEMA,
        "bindings": {
            key: copy.deepcopy(old_bindings[key])
            for key in (
                "orchestration", "toolchainBundleSha256", "bootstrapPlanSha256",
                "formalIndexSha256", "state", "stageIndex", "archiveReport",
                "archiveCacheLock", "histories", "marketCacheRoot",
            )
        } | {
            "reviewedSourceOverrideEvidence": copy.deepcopy(source_override_binding),
            "businessUnavailableEvidence": copy.deepcopy(business_unavailable_binding),
            "supersededV8": copy.deepcopy(source_report["bindings"]),
        },
        "frameAudits": frames,
        "rawGaps": raw_gaps,
        "documentedExclusions": exclusions,
        "actionableGaps": actionable,
        "sourceOverrides": overrides,
        "businessUnavailablePolicies": policies,
        "sourcePieces": pieces,
        "jobs": jobs,
        "scope": scope,
        "counts": counts,
    }
    validate_v9_contract_graph(
        contract,
        discovery_plan,
        orchestration_binding,
        source_override_evidence,
        business_unavailable_evidence,
    )
    return contract
