"""Build and replay the exact TON v9 business-unavailable evidence package.

This module is deliberately isolated from history repair, bootstrap, formal
publication, market cache, and staging.  ``manifest`` is offline-only;
``collect`` is the sole network-capable command and requires both
``--allow-network`` and a named independent GO reviewer.  HTTP body bytes are
immutably published before any JSON or venue-envelope interpretation.

The frozen scope is five internal TON gaps (43 minutes).  Each gap must have
exactly five unavailable candidate probes:

* original OKX spot ``TON-USDT``: HTTP 200 / business code 51001;
* Binance spot ``TONUSDT``: a successful strict-empty list;
* Binance linear ``TONUSDT``: a successful strict-empty list;
* Bybit spot ``TONUSDT``: HTTP 200 / business code 10001;
* Bybit linear ``TONUSDT``: a successful strict-empty list.

One shared Bybit-linear instrument request must additionally prove exact
``Closed`` status, the frozen launch/delivery times, and strict ordering after
all five gaps.  A business code is never classified as strict empty.  Any
returned candle, even outside the requested gap, makes candidate exhaustion
fail closed.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import re
import stat
import tempfile
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import api_repair_v9_contract as v9
import build_symbol_history as builder


INTERVAL_MS = 60_000
MAX_RAW_BODY_BYTES = 512 * 1024
MAX_RECEIPT_BYTES = 32 * 1024
FILE_ATTRIBUTE_REPARSE_POINT = 0x0400

WORKSPACE_ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_AUTHORITY_ROOT = Path(__file__).resolve().parent / "evidence"

MANIFEST_SCHEMA = "v9-ton-business-unavailable-collection-manifest-v2"
MANIFEST_ENVELOPE_SCHEMA = (
    "v9-ton-business-unavailable-collection-manifest-envelope-v2"
)
RAW_RECEIPT_SCHEMA = "v9-ton-business-unavailable-http-raw-receipt-v2"
SUPERSEDED_RAW_RECEIPT_SCHEMA = (
    "v9-ton-business-unavailable-http-raw-receipt-v1"
)
POLICY_SCHEMA = "v9-ton-business-unavailable-collection-policy-v2"
REVIEW_SCHEMA = "v9-ton-business-unavailable-review-v2"
IDENTITY_EVIDENCE_SCHEMA = "v9-ton-business-unavailable-identity-evidence-v2"
SUPERSEDED_COLLECTION_SCHEMA = (
    "v9-ton-business-unavailable-superseded-collection-attempt-v1"
)
COLLECTION_ATTEMPT_SCHEMA = (
    "v9-ton-business-unavailable-collection-attempt-v2"
)
POLICY_CONTRACT_SCHEMA = v9.BUSINESS_UNAVAILABLE_CONTRACT_SCHEMA
POLICY_CONTRACT_ENVELOPE_SCHEMA = (
    "v9-ton-business-unavailable-policy-contract-envelope-v2"
)
REPORT_SCHEMA = v9.BUSINESS_UNAVAILABLE_REPORT_SCHEMA
BUNDLE_SCHEMA = "v9-ton-business-unavailable-evidence-bundle-v2"
BUNDLE_ENVELOPE_SCHEMA = "v9-ton-business-unavailable-evidence-bundle-envelope-v2"

RETRY_MANIFEST_FILE_NAME = (
    "v9-ton-business-unavailable-20260815-retry01.manifest.json"
)
RETRY_EVIDENCE_ROOT_NAME = "v9-ton-business-unavailable-20260815-retry01"
SUPERSEDED_MANIFEST_ENVELOPE_SCHEMA = (
    "v9-ton-business-unavailable-collection-manifest-envelope-v1"
)
SUPERSEDED_COLLECTION_FAILURE_PHASE = "identity-validation"
SUPERSEDED_COLLECTION_ERROR = (
    "Bybit TONUSDT identity/base/quote/contract/status drifted"
)
SUPERSEDED_COLLECTION_DISPOSITION = "unresolved-review-required"
EXPECTED_IDENTITY_STATUS = "Closed"
EXPECTED_IDENTITY_LAUNCH_MS = 1_693_460_834_000
EXPECTED_IDENTITY_DELIVERY_MS = 1_781_514_000_000

FROZEN_FAILED_COLLECTION = {
    "manifestFileName": "v9-ton-business-unavailable-20260815.manifest.json",
    "manifestSha256": (
        "3b2eefca6276dbd738fd4bdefc9bdd6c1deef8a382fbeaac2c0ba3c48ae464d9"
    ),
    "manifestBytes": 25_529,
    "manifestSemanticSha256": (
        "190a8986e85f32d7c5879447c6e1b58b4f402e685fb6d5cd5c143c68d05aaf65"
    ),
    "policySha256": (
        "af428ecba79273df3b1fab39782bba18e7eddbac82c578bd794a2760e38d07a6"
    ),
    "evidenceRootName": "v9-ton-business-unavailable-20260815",
    "rawFiles": 26,
    "receiptFiles": 26,
    "files": 52,
    "bytes": 26_451,
    "treeSha256": (
        "124303dc76a52009da02cd17430d046d5506696990a9775d2407ac158f63d4ef"
    ),
    "identityRequestId": (
        "ceaa12d8ea0fa0bc14c43fd2f267d3b70c476c41b8997670673cce2b8fec6f62"
    ),
    "identityRawSha256": (
        "f5674df85430bd3c8bf028ff85bc49b7bf92ce0d9432971efd9a42c5ffbe5503"
    ),
    "identityRawBytes": 986,
    "identityReceiptSha256": (
        "340d51d0ff6d0fd5f28fa69a93304d8c807bd4a730dc07eadb6140b42f1881a1"
    ),
    "identityReceiptBytes": 840,
    "identityResponseTimeMs": 1_786_771_974_560,
    "identityFailureProjectionSha256": (
        "b9c1134cfb95915c8f74bd6cc4b76e1fb0603d13ccce8f090f3a34c6cb2a48ec"
    ),
}
FROZEN_RETRY_POLICY_SHA256 = (
    "538b2cad1215d4e7b2fee0330cc1ca48c6e844a741eb0366d96bc51fedae0b6d"
)
FROZEN_RETRY_COLLECTION_ATTEMPT_ID = (
    "b14a3a999c69ad53e492c4cccfcc623460f95348be21433880b3af0289af3023"
)

FROZEN_V8_PLAN = {
    "schemaVersion": "full-history-api-repair-plan-v8",
    "status": "review-required",
    "sha256": "6dfb6fa600e7e774aa721d55a9d6c5d12b7112d6cad9f9e4b9bf77cb51790c28",
    "bytes": 1_560_660,
    "contractSha256": "b642b982074ee4368fdb0f2c23c171c46dd24a4b54b6daf3c98976aa40aff9c8",
}
FROZEN_V8_RESULT = {
    "schemaVersion": "full-history-api-repair-result-v8",
    "status": "incomplete",
    "sha256": "3e6e4e67bfc7132160b14ed7935282c4cfac2ce42eed1cbb53dab407f99c5c82",
    "bytes": 420_095,
    "contractSha256": FROZEN_V8_PLAN["contractSha256"],
    "executionId": "428edf2a169ae7ac087f0bef4687a2cf40d82939f5de945565773797fde7cdba",
}

TON_GAP_SCOPE: tuple[dict[str, Any], ...] = (
    {
        "originalGapId": "ca0da217aafa4c9bec15cfeb8257a7ef0b30126be7815d4e9e17e7f5705b2b5e",
        "start": "2022-10-09T02:29:00+00:00",
        "end": "2022-10-09T02:30:00+00:00",
        "minutes": 1,
    },
    {
        "originalGapId": "1d51e818374d8996ad65e89ccab85f25632c8fc0b86002526406e44ff7861e99",
        "start": "2022-10-26T02:48:00+00:00",
        "end": "2022-10-26T02:49:00+00:00",
        "minutes": 1,
    },
    {
        "originalGapId": "b0537513f6e3cc2384330cc96fab365a0d7b84b6c3b184ab945b58045feb9db6",
        "start": "2022-12-18T03:02:00+00:00",
        "end": "2022-12-18T03:11:00+00:00",
        "minutes": 9,
    },
    {
        "originalGapId": "12a91fb4f94ce9e266ab4dbc6d252d5d958ebf3a12d3b662b6bf767dbc7554d9",
        "start": "2022-12-18T09:58:00+00:00",
        "end": "2022-12-18T10:28:00+00:00",
        "minutes": 30,
    },
    {
        "originalGapId": "8581a8a40b871c9d6a87d2f7b18744152d2b131cc32efcb0ac441df5cdf480ab",
        "start": "2023-06-22T22:17:00+00:00",
        "end": "2023-06-22T22:19:00+00:00",
        "minutes": 2,
    },
)

CANDIDATE_ROLES: tuple[dict[str, Any], ...] = (
    {
        "candidateRole": "original-okx-spot",
        "contractSource": "okx_spot",
        "adapterSource": "okx",
        "marketSymbol": "TON-USDT",
        "expectedClassification": "business-error",
        "expectedBusinessCode": "51001",
    },
    {
        "candidateRole": "binance-spot",
        "contractSource": "binance_spot",
        "adapterSource": "binance_spot",
        "marketSymbol": "TONUSDT",
        "expectedClassification": "strict-empty",
        "expectedBusinessCode": None,
    },
    {
        "candidateRole": "binance-linear",
        "contractSource": "binance",
        "adapterSource": "binance",
        "marketSymbol": "TONUSDT",
        "expectedClassification": "strict-empty",
        "expectedBusinessCode": None,
    },
    {
        "candidateRole": "bybit-spot",
        "contractSource": "bybit_spot",
        "adapterSource": "bybit_spot",
        "marketSymbol": "TONUSDT",
        "expectedClassification": "business-error",
        "expectedBusinessCode": "10001",
    },
    {
        "candidateRole": "bybit-linear",
        "contractSource": "bybit",
        "adapterSource": "bybit",
        "marketSymbol": "TONUSDT",
        "expectedClassification": "strict-empty",
        "expectedBusinessCode": None,
    },
)

IDENTITY_ROLE = {
    "candidateRole": "bybit-linear-identity",
    "contractSource": "bybit",
    "adapterSource": "bybit",
    "marketSymbol": "TONUSDT",
    "expectedClassification": "identity",
    "expectedBusinessCode": "0",
    "expectedStatus": EXPECTED_IDENTITY_STATUS,
    "expectedLaunchTimeMs": EXPECTED_IDENTITY_LAUNCH_MS,
    "expectedDeliveryTimeMs": EXPECTED_IDENTITY_DELIVERY_MS,
}


class TonBusinessUnavailableEvidenceError(ValueError):
    """The candidate-exhaustion package is not exact or replayable."""


def _fail(message: str) -> None:
    raise TonBusinessUnavailableEvidenceError(message)


def _canonical_bytes(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_json(value: Any) -> str:
    return _sha256_bytes(_canonical_bytes(value))


def _is_sha256(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _iso_ms(value: int) -> str:
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).isoformat()


def _parse_iso_ms(value: Any, label: str = "timestamp") -> int:
    if not isinstance(value, str):
        _fail(f"{label} must be an ISO string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise TonBusinessUnavailableEvidenceError(
            f"{label} is not valid ISO time"
        ) from error
    if parsed.tzinfo is None:
        _fail(f"{label} lacks a timezone")
    result = int(parsed.timestamp() * 1000)
    if result % INTERVAL_MS:
        _fail(f"{label} is not minute-aligned")
    return result


def _json_no_duplicate_keys(raw: bytes, label: str) -> Any:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise TonBusinessUnavailableEvidenceError(
            f"{label} is not UTF-8"
        ) from error

    def pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                _fail(f"{label} contains duplicate JSON key {key!r}")
            result[key] = value
        return result

    try:
        return json.loads(text, object_pairs_hook=pairs_hook)
    except json.JSONDecodeError as error:
        raise TonBusinessUnavailableEvidenceError(
            f"{label} is not strict JSON"
        ) from error


def _content_media_type(value: Any) -> str:
    return str(value or "").split(";", 1)[0].strip().lower()


def _gap_scope_with_ms() -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for item in TON_GAP_SCOPE:
        start = _parse_iso_ms(item["start"], "TON gap start")
        end = _parse_iso_ms(item["end"], "TON gap end")
        if (end - start) // INTERVAL_MS != item["minutes"]:
            _fail("frozen TON gap minutes drifted")
        result.append({**copy.deepcopy(item), "startMs": start, "endExclusiveMs": end})
    return result


def _policy_core() -> dict[str, Any]:
    scope_core = {
        "gaps": _gap_scope_with_ms(),
        "candidateRoles": copy.deepcopy(list(CANDIDATE_ROLES)),
        "identityRole": copy.deepcopy(IDENTITY_ROLE),
    }
    return {
        "schemaVersion": POLICY_SCHEMA,
        "baseSymbol": "TON",
        "timeframe": "1m",
        "candidateRoles": copy.deepcopy(list(CANDIDATE_ROLES)),
        "identityRoles": [copy.deepcopy(IDENTITY_ROLE)],
        "maximumRawBodyBytes": MAX_RAW_BODY_BYTES,
        "allowedMediaTypes": ["application/json"],
        "networkGate": "collect-requires-allow-network-and-independent-go-reviewer",
        "rawFirst": True,
        "lineageRule": "retry01-supersedes-failed-identity-validation",
        "identityTemporalRule": {
            "status": EXPECTED_IDENTITY_STATUS,
            "launchTimeMs": EXPECTED_IDENTITY_LAUNCH_MS,
            "deliveryTimeMs": EXPECTED_IDENTITY_DELIVERY_MS,
            "ordering": "all-gap-ends<launch<delivery<response",
        },
        "fixedScopeSha256": _sha256_json(scope_core),
    }


DEFAULT_POLICY = {**_policy_core(), "policySha256": _sha256_json(_policy_core())}
if DEFAULT_POLICY["policySha256"] != FROZEN_RETRY_POLICY_SHA256:
    raise RuntimeError("frozen TON retry01 policy SHA drifted")


def _require_file_ref(
    value: Any, expected_keys: set[str], label: str
) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != expected_keys:
        _fail(f"{label} file binding fields are not exact")
    if (
        not isinstance(value.get("path"), str)
        or not value["path"]
        or not _is_sha256(value.get("sha256"))
        or type(value.get("bytes")) is not int
        or int(value["bytes"]) <= 0
    ):
        _fail(f"{label} file binding is malformed")
    return copy.deepcopy(value)


def _validate_frozen_inputs(
    plan: Any,
    result: Any,
    plan_ref: Mapping[str, Any],
    result_ref: Mapping[str, Any],
    *,
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> tuple[dict[str, Any], dict[str, Any]]:
    plan_binding = _require_file_ref(
        plan_ref,
        {"path", "sha256", "bytes", "schemaVersion", "status", "contractSha256"},
        "frozen v8 plan",
    )
    result_binding = _require_file_ref(
        result_ref,
        {
            "path", "sha256", "bytes", "schemaVersion", "status",
            "contractSha256", "executionId", "historyIndexStateCommitted",
            "repairPlanSha256",
        },
        "frozen v8 result",
    )
    if (
        not isinstance(plan, dict)
        or not isinstance(result, dict)
        or plan_binding["schemaVersion"] != expected_plan["schemaVersion"]
        or plan_binding["status"] != expected_plan["status"]
        or plan_binding["sha256"] != expected_plan["sha256"]
        or plan_binding["bytes"] != expected_plan["bytes"]
        or plan_binding["contractSha256"] != expected_plan["contractSha256"]
        or result_binding["schemaVersion"] != expected_result["schemaVersion"]
        or result_binding["status"] != expected_result["status"]
        or result_binding["sha256"] != expected_result["sha256"]
        or result_binding["bytes"] != expected_result["bytes"]
        or result_binding["contractSha256"] != expected_result["contractSha256"]
        or result_binding["executionId"] != expected_result["executionId"]
    ):
        _fail("frozen v8 plan/result binding differs from the reviewed parent")
    if (
        plan.get("schemaVersion") != plan_binding["schemaVersion"]
        or plan.get("status") != plan_binding["status"]
        or plan.get("contractSha256") != plan_binding["contractSha256"]
        or not isinstance(plan.get("contract"), dict)
        or _sha256_json(plan["contract"]) != plan_binding["contractSha256"]
        or result.get("schemaVersion") != result_binding["schemaVersion"]
        or result.get("status") != "incomplete"
        or result.get("contractSha256") != plan_binding["contractSha256"]
        or result.get("executionId") != result_binding["executionId"]
        or result.get("historyIndexStateCommitted") is not False
        or result_binding.get("historyIndexStateCommitted") is not False
        or result.get("repairPlanSha256") != plan_binding["sha256"]
        or result_binding.get("repairPlanSha256") != plan_binding["sha256"]
    ):
        _fail("frozen v8 parent is not one exact uncommitted incomplete execution")
    return plan_binding, result_binding


def _validate_failed_identity_projection(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        _fail("superseded identity failure projection is missing")
    item = copy.deepcopy(dict(value))
    if set(item) != {
        "requestId", "canonicalUrl", "responseArtifact", "receiptArtifact",
        "envelope", "identity", "chronology", "validatorExpectation",
        "disposition",
    }:
        _fail("superseded identity failure projection fields are not exact")
    response = item.get("responseArtifact")
    receipt = item.get("receiptArtifact")
    envelope = item.get("envelope")
    identity = item.get("identity")
    chronology = item.get("chronology")
    if (
        not _is_sha256(item.get("requestId"))
        or item.get("canonicalUrl")
        != "https://api.bybit.com/v5/market/instruments-info?category=linear&symbol=TONUSDT"
        or not isinstance(response, dict)
        or set(response) != {"path", "sha256", "bytes", "httpStatus"}
        or not Path(str(response.get("path") or "")).is_absolute()
        or not _is_sha256(response.get("sha256"))
        or type(response.get("bytes")) is not int
        or int(response["bytes"]) <= 0
        or response.get("httpStatus") != 200
        or not isinstance(receipt, dict)
        or set(receipt) != {"path", "sha256", "bytes"}
        or not Path(str(receipt.get("path") or "")).is_absolute()
        or not _is_sha256(receipt.get("sha256"))
        or type(receipt.get("bytes")) is not int
        or int(receipt["bytes"]) <= 0
        or envelope != {
            "retCode": 0,
            "retMsg": "OK",
            "category": "linear",
            "responseTimeMs": FROZEN_FAILED_COLLECTION["identityResponseTimeMs"],
        }
        or identity != {
            "symbol": "TONUSDT",
            "baseCoin": "TON",
            "quoteCoin": "USDT",
            "settleCoin": "USDT",
            "contractType": "LinearPerpetual",
            "status": EXPECTED_IDENTITY_STATUS,
            "launchTimeMs": EXPECTED_IDENTITY_LAUNCH_MS,
            "deliveryTimeMs": EXPECTED_IDENTITY_DELIVERY_MS,
            "isPreListing": False,
        }
        or chronology != {
            "maxGapEndExclusiveMs": max(
                int(gap["endExclusiveMs"]) for gap in _gap_scope_with_ms()
            ),
            "allGapEndsBeforeLaunch": True,
            "launchBeforeDelivery": True,
            "deliveryBeforeResponse": True,
        }
        or item.get("validatorExpectation") != {"status": "Trading"}
        or item.get("disposition") != SUPERSEDED_COLLECTION_DISPOSITION
    ):
        _fail("superseded identity failure projection is malformed")
    if not (
        chronology["maxGapEndExclusiveMs"] < identity["launchTimeMs"]
        < identity["deliveryTimeMs"] < envelope["responseTimeMs"]
    ):
        _fail("superseded identity failure chronology is not strict")
    return item


def _validate_superseded_collection_attempt(
    value: Any, *, production: bool
) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        _fail("superseded collection attempt is missing")
    item = copy.deepcopy(dict(value))
    if set(item) != {
        "schemaVersion", "status", "failurePhase", "manifest", "evidenceRoot",
        "closedInventory", "collectionCompletedRequests", "totalRequests",
        "publishedArtifacts", "error", "identityFailureProjection",
        "identityFailureProjectionSha256", "artifactsAdopted",
    }:
        _fail("superseded collection attempt fields are not exact")
    manifest = item.get("manifest")
    inventory = item.get("closedInventory")
    projection = _validate_failed_identity_projection(
        item.get("identityFailureProjection")
    )
    if (
        item.get("schemaVersion") != SUPERSEDED_COLLECTION_SCHEMA
        or item.get("status") != "failed"
        or item.get("failurePhase") != SUPERSEDED_COLLECTION_FAILURE_PHASE
        or item.get("error") != SUPERSEDED_COLLECTION_ERROR
        or item.get("artifactsAdopted") is not False
        or item.get("collectionCompletedRequests") != 26
        or item.get("totalRequests") != 26
        or item.get("publishedArtifacts")
        != {"report": False, "policyContract": False, "bundle": False}
        or not isinstance(item.get("evidenceRoot"), str)
        or not Path(item["evidenceRoot"]).is_absolute()
        or not isinstance(manifest, dict)
        or set(manifest) != {"path", "sha256", "bytes", "manifestSha256"}
        or not Path(str(manifest.get("path") or "")).is_absolute()
        or not _is_sha256(manifest.get("sha256"))
        or not _is_sha256(manifest.get("manifestSha256"))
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
        or not _is_sha256(inventory.get("treeSha256"))
        or item.get("identityFailureProjectionSha256") != _sha256_json(projection)
    ):
        _fail("superseded collection attempt is malformed")
    if production:
        expected = FROZEN_FAILED_COLLECTION
        raw_suffix = (
            "/validation/evidence/" + expected["evidenceRootName"] + "/raw/"
            + expected["identityRequestId"] + ".json.raw"
        )
        receipt_suffix = (
            "/validation/evidence/" + expected["evidenceRootName"] + "/receipts/"
            + expected["identityRequestId"] + ".receipt.json"
        )
        if (
            not str(manifest["path"]).replace("\\", "/").endswith(
                "/validation/evidence/" + expected["manifestFileName"]
            )
            or manifest["sha256"] != expected["manifestSha256"]
            or manifest["bytes"] != expected["manifestBytes"]
            or manifest["manifestSha256"] != expected["manifestSemanticSha256"]
            or not item["evidenceRoot"].replace("\\", "/").endswith(
                "/validation/evidence/" + expected["evidenceRootName"]
            )
            or any(
                inventory[key] != expected[key]
                for key in ("rawFiles", "receiptFiles", "files", "bytes", "treeSha256")
            )
            or projection["requestId"] != expected["identityRequestId"]
            or projection["responseArtifact"]["sha256"]
            != expected["identityRawSha256"]
            or projection["responseArtifact"]["bytes"]
            != expected["identityRawBytes"]
            or not projection["responseArtifact"]["path"].replace("\\", "/").endswith(
                raw_suffix
            )
            or projection["receiptArtifact"]["sha256"]
            != expected["identityReceiptSha256"]
            or projection["receiptArtifact"]["bytes"]
            != expected["identityReceiptBytes"]
            or not projection["receiptArtifact"]["path"].replace("\\", "/").endswith(
                receipt_suffix
            )
            or item["identityFailureProjectionSha256"]
            != expected["identityFailureProjectionSha256"]
        ):
            _fail("superseded collection is not the frozen failed TON attempt")
    return item


def _extract_exact_ton_gaps(plan: Mapping[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    contract = plan.get("contract")
    if not isinstance(contract, dict):
        _fail("frozen v8 contract is missing")
    actionable = contract.get("actionableGaps")
    frames = contract.get("frameAudits")
    if not isinstance(actionable, list) or not isinstance(frames, list):
        _fail("frozen v8 gap/frame projection is malformed")
    ton_values = sorted(
        [item for item in actionable if isinstance(item, dict) and item.get("baseSymbol") == "TON"],
        key=lambda item: (int(item.get("startMs", -1)), str(item.get("gapId") or "")),
    )
    expected = _gap_scope_with_ms()
    if len(ton_values) != 5:
        _fail("frozen v8 parent does not contain exactly five TON gaps")
    frame_values = [item for item in frames if isinstance(item, dict) and item.get("baseSymbol") == "TON"]
    if len(frame_values) != 1:
        _fail("frozen v8 parent does not contain exactly one TON frame audit")
    frame = frame_values[0]
    segments = frame.get("sourceSegments")
    events = frame.get("requiredEventMinutes")
    if not isinstance(segments, list) or not isinstance(events, list):
        _fail("TON source segments/events are malformed")
    result: list[dict[str, Any]] = []
    for observed, frozen in zip(ton_values, expected):
        if (
            observed.get("gapId") != frozen["originalGapId"]
            or observed.get("kind") != "internal"
            or observed.get("startMs") != frozen["startMs"]
            or observed.get("endExclusiveMs") != frozen["endExclusiveMs"]
            or observed.get("start") != frozen["start"]
            or observed.get("end") != frozen["end"]
            or observed.get("minutes") != frozen["minutes"]
        ):
            _fail("frozen v8 TON gap identity/bounds drifted")
        owners = [
            segment for segment in segments
            if isinstance(segment, dict)
            and int(segment.get("startMs", -1)) <= frozen["startMs"]
            and int(segment.get("endExclusiveMs", -1)) >= frozen["endExclusiveMs"]
        ]
        if len(owners) != 1:
            _fail("TON gap is not owned by exactly one discovery source segment")
        owner = owners[0]
        if (
            owner.get("source") != "okx_spot"
            or owner.get("adapterSource") != "okx"
            or owner.get("marketSymbol") != "TON-USDT"
            or str(owner.get("priceFactor")) not in {"1", "1.0"}
        ):
            _fail("TON gap original source owner drifted")
        intersection = sorted(
            str(value) for value in events
            if frozen["startMs"] <= _parse_iso_ms(value, "required event minute") < frozen["endExclusiveMs"]
        )
        if intersection:
            _fail("TON business-unavailable scope intersects a required event")
        core = {
            "baseSymbol": "TON",
            "originalGapId": frozen["originalGapId"],
            "originalGapKind": "internal",
            "contractSource": "okx_spot",
            "adapterSource": "okx",
            "marketSymbol": "TON-USDT",
            "priceFactor": "1",
            "startMs": frozen["startMs"],
            "endExclusiveMs": frozen["endExclusiveMs"],
            "start": frozen["start"],
            "end": frozen["end"],
            "minutes": frozen["minutes"],
            "requiredEventIntersection": [],
        }
        result.append({**core, "gapOwnerSha256": _sha256_json(core)})
    if sum(int(item["minutes"]) for item in result) != 43:
        _fail("TON frozen gap minute total drifted")
    return result, copy.deepcopy(frame)


def _candidate_url(adapter: str, symbol: str, start: int, end_exclusive: int) -> str:
    return builder.history_query_url(adapter, symbol, "1m", start, end_exclusive - INTERVAL_MS)


def _request_core_for_candidate(
    gap: Mapping[str, Any],
    role: Mapping[str, Any],
    *,
    policy_sha256: str,
    superseded_attempt_sha256: str,
) -> dict[str, Any]:
    return {
        "policySha256": policy_sha256,
        "supersededCollectionAttemptSha256": superseded_attempt_sha256,
        "purpose": "candidate-probe",
        "candidateRole": role["candidateRole"],
        "baseSymbol": "TON",
        "originalGapIds": [gap["originalGapId"]],
        "gapOwnerSha256": gap["gapOwnerSha256"],
        "contractSource": role["contractSource"],
        "adapterSource": role["adapterSource"],
        "marketSymbol": role["marketSymbol"],
        "priceFactor": "1",
        "startMs": gap["startMs"],
        "endExclusiveMs": gap["endExclusiveMs"],
        "start": gap["start"],
        "end": gap["end"],
        "canonicalUrl": _candidate_url(
            str(role["adapterSource"]), str(role["marketSymbol"]),
            int(gap["startMs"]), int(gap["endExclusiveMs"]),
        ),
        "expectedClassification": role["expectedClassification"],
        "expectedBusinessCode": role["expectedBusinessCode"],
    }


def _request_core_for_identity(
    gaps: Sequence[Mapping[str, Any]],
    *,
    policy_sha256: str,
    superseded_attempt_sha256: str,
) -> dict[str, Any]:
    owner_digest = _sha256_json([item["gapOwnerSha256"] for item in gaps])
    return {
        "policySha256": policy_sha256,
        "supersededCollectionAttemptSha256": superseded_attempt_sha256,
        "purpose": "identity-probe",
        "candidateRole": IDENTITY_ROLE["candidateRole"],
        "baseSymbol": "TON",
        "originalGapIds": [item["originalGapId"] for item in gaps],
        "gapOwnerSha256": owner_digest,
        "contractSource": "bybit",
        "adapterSource": "bybit",
        "marketSymbol": "TONUSDT",
        "priceFactor": "1",
        "startMs": None,
        "endExclusiveMs": None,
        "start": None,
        "end": None,
        "canonicalUrl": (
            "https://api.bybit.com/v5/market/instruments-info"
            "?category=linear&symbol=TONUSDT"
        ),
        "expectedClassification": "identity",
        "expectedBusinessCode": "0",
        "expectedStatus": EXPECTED_IDENTITY_STATUS,
        "expectedLaunchTimeMs": EXPECTED_IDENTITY_LAUNCH_MS,
        "expectedDeliveryTimeMs": EXPECTED_IDENTITY_DELIVERY_MS,
    }


def _requests_from_gaps(
    gaps: Sequence[Mapping[str, Any]],
    *,
    policy_sha256: str,
    superseded_attempt_sha256: str,
) -> list[dict[str, Any]]:
    requests: list[dict[str, Any]] = []
    for gap in gaps:
        for role in CANDIDATE_ROLES:
            core = _request_core_for_candidate(
                gap,
                role,
                policy_sha256=policy_sha256,
                superseded_attempt_sha256=superseded_attempt_sha256,
            )
            requests.append({**core, "requestId": _sha256_json(core)})
    identity = _request_core_for_identity(
        gaps,
        policy_sha256=policy_sha256,
        superseded_attempt_sha256=superseded_attempt_sha256,
    )
    requests.append({**identity, "requestId": _sha256_json(identity)})
    if len(requests) != 26 or len({item["requestId"] for item in requests}) != 26:
        _fail("TON request graph is not exactly 25 candidates plus one identity")
    return requests


def build_collection_manifest_core(
    plan: Mapping[str, Any],
    result: Mapping[str, Any],
    plan_ref: Mapping[str, Any],
    result_ref: Mapping[str, Any],
    *,
    supersedes_collection_attempt: Mapping[str, Any],
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> dict[str, Any]:
    plan_binding, result_binding = _validate_frozen_inputs(
        plan, result, plan_ref, result_ref,
        expected_plan=expected_plan, expected_result=expected_result,
    )
    gaps, _frame = _extract_exact_ton_gaps(plan)
    production = expected_plan.get("sha256") == FROZEN_V8_PLAN["sha256"]
    superseded_attempt = _validate_superseded_collection_attempt(
        supersedes_collection_attempt, production=production
    )
    superseded_attempt_sha256 = _sha256_json(superseded_attempt)
    requests = _requests_from_gaps(
        gaps,
        policy_sha256=DEFAULT_POLICY["policySha256"],
        superseded_attempt_sha256=superseded_attempt_sha256,
    )
    attempt_core = {
        "schemaVersion": COLLECTION_ATTEMPT_SCHEMA,
        "frozenV8PlanSha256": plan_binding["sha256"],
        "frozenV8ResultSha256": result_binding["sha256"],
        "policySha256": DEFAULT_POLICY["policySha256"],
        "supersededCollectionAttemptSha256": superseded_attempt_sha256,
        "gapOwnerSha256s": [item["gapOwnerSha256"] for item in gaps],
        "requestIds": [item["requestId"] for item in requests],
    }
    collection_attempt_id = _sha256_json(attempt_core)
    if production and collection_attempt_id != FROZEN_RETRY_COLLECTION_ATTEMPT_ID:
        _fail("frozen production TON retry01 collection attempt ID drifted")
    requests = [
        {**request, "collectionAttemptId": collection_attempt_id}
        for request in requests
    ]
    return {
        "schemaVersion": MANIFEST_SCHEMA,
        "status": "collection-pending-independent-go",
        "collectionAttemptId": collection_attempt_id,
        "bindings": {
            "frozenV8Plan": plan_binding,
            "frozenV8IncompleteResult": result_binding,
        },
        "policy": copy.deepcopy(DEFAULT_POLICY),
        "supersedesCollectionAttempt": superseded_attempt,
        "gaps": gaps,
        "requests": requests,
        "counts": {
            "gaps": 5,
            "minutes": 43,
            "candidateRequests": 25,
            "identityRequests": 1,
            "totalRequests": 26,
            "requiredEventIntersections": 0,
        },
    }


def validate_collection_manifest(
    manifest: Any,
    plan: Mapping[str, Any],
    result: Mapping[str, Any],
    *,
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> dict[str, Any]:
    if not isinstance(manifest, dict) or set(manifest) != {
        "schemaVersion", "status", "collectionAttemptId", "bindings", "policy",
        "supersedesCollectionAttempt", "gaps", "requests", "counts"
    }:
        _fail("TON collection manifest fields are not exact")
    if (
        manifest.get("schemaVersion") != MANIFEST_SCHEMA
        or manifest.get("status") != "collection-pending-independent-go"
        or manifest.get("policy") != DEFAULT_POLICY
    ):
        _fail("TON collection manifest schema/status/policy drifted")
    bindings = manifest.get("bindings")
    if not isinstance(bindings, dict) or set(bindings) != {
        "frozenV8Plan", "frozenV8IncompleteResult"
    }:
        _fail("TON collection manifest bindings are malformed")
    expected = build_collection_manifest_core(
        plan, result, bindings["frozenV8Plan"], bindings["frozenV8IncompleteResult"],
        supersedes_collection_attempt=manifest.get("supersedesCollectionAttempt", {}),
        expected_plan=expected_plan, expected_result=expected_result,
    )
    if manifest != expected:
        _fail("TON collection manifest is not the exact frozen-input projection")
    return {
        "manifestSha256": _sha256_json(manifest),
        "collectionAttemptId": manifest["collectionAttemptId"],
        "policySha256": manifest["policy"]["policySha256"],
        "gapIds": [item["originalGapId"] for item in manifest["gaps"]],
        "requestIds": [item["requestId"] for item in manifest["requests"]],
        "counts": copy.deepcopy(manifest["counts"]),
    }


def _manifest_envelope(manifest: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": MANIFEST_ENVELOPE_SCHEMA,
        "status": "pending-independent-go",
        "manifestSha256": _sha256_json(manifest),
        "manifest": copy.deepcopy(dict(manifest)),
    }


def _file_ref(path: Path, raw: bytes, **extra: Any) -> dict[str, Any]:
    return {
        "path": str(_absolute_lexical(path)),
        "sha256": _sha256_bytes(raw),
        "bytes": len(raw),
        **copy.deepcopy(extra),
    }


def _validate_reviewer(value: Any, label: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:@/\-]{7,127}", value):
        _fail(f"{label} is not a durable reviewer identity")
    return value


def _validate_review_time(value: Any, label: str) -> str:
    if not isinstance(value, str):
        _fail(f"{label} is not an ISO timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise TonBusinessUnavailableEvidenceError(f"{label} is invalid") from error
    if parsed.tzinfo is None:
        _fail(f"{label} lacks a timezone")
    return value


def _receipt_from_raw(
    request: Mapping[str, Any],
    raw: Mapping[str, Any],
    *,
    receipt_schema: str = RAW_RECEIPT_SCHEMA,
) -> tuple[bytes, dict[str, Any]]:
    if not isinstance(raw, dict) or set(raw) != {"body", "bodyPath", "receiptBytes", "receiptPath"}:
        _fail("raw artifact adapter fields are not exact")
    body = raw.get("body")
    receipt_bytes = raw.get("receiptBytes")
    if not isinstance(body, bytes) or not isinstance(receipt_bytes, bytes):
        _fail("raw artifact body/receipt is not bytes")
    if len(body) > MAX_RAW_BODY_BYTES:
        _fail("raw artifact exceeds the frozen body-size cap")
    if len(receipt_bytes) > MAX_RECEIPT_BYTES:
        _fail("raw receipt exceeds its frozen byte-size cap")
    receipt = _json_no_duplicate_keys(receipt_bytes, "raw receipt")
    expected_receipt_keys = {
        "schemaVersion", "requestId", "canonicalUrl", "finalUrl", "httpStatus",
        "contentType", "contentEncoding", "capturedAt", "independentGoReviewer",
        "rawPath", "rawBytes", "rawSha256",
    }
    if receipt_schema == RAW_RECEIPT_SCHEMA:
        expected_receipt_keys.update({"collectionAttemptId", "policySha256"})
    elif receipt_schema != SUPERSEDED_RAW_RECEIPT_SCHEMA:
        _fail("raw receipt schema is not a supported frozen lineage")
    if (
        not isinstance(receipt, dict)
        or set(receipt) != expected_receipt_keys
        or receipt_bytes != _canonical_bytes(receipt)
        or receipt.get("schemaVersion") != receipt_schema
        or receipt.get("requestId") != request.get("requestId")
        or receipt.get("canonicalUrl") != request.get("canonicalUrl")
        or receipt.get("finalUrl") != request.get("canonicalUrl")
        or type(receipt.get("httpStatus")) is not int
        or receipt.get("httpStatus") != 200
        or _content_media_type(receipt.get("contentType")) != "application/json"
        or str(receipt.get("contentEncoding") or "").lower() not in {"", "identity"}
        or receipt.get("rawPath") != raw.get("bodyPath")
        or raw.get("receiptPath") is None
        or receipt.get("rawBytes") != len(body)
        or receipt.get("rawSha256") != _sha256_bytes(body)
        or (
            receipt_schema == RAW_RECEIPT_SCHEMA
            and (
                receipt.get("collectionAttemptId")
                != request.get("collectionAttemptId")
                or receipt.get("policySha256") != request.get("policySha256")
                or not _is_sha256(receipt.get("collectionAttemptId"))
                or not _is_sha256(receipt.get("policySha256"))
            )
        )
    ):
        _fail("raw response receipt/status/URL/MIME/body binding drifted")
    _validate_review_time(receipt.get("capturedAt"), "capture time")
    _validate_reviewer(receipt.get("independentGoReviewer"), "independent GO reviewer")
    body_path = Path(str(raw["bodyPath"]))
    receipt_path = Path(str(raw["receiptPath"]))
    request_id = str(request["requestId"])
    if (
        body_path.name != f"{request_id}.json.raw"
        or receipt_path.name != f"{request_id}.receipt.json"
        or body_path.parent.name != "raw"
        or receipt_path.parent.name != "receipts"
    ):
        _fail("raw/receipt path owner does not match the request ID")
    return body, receipt


def _capture_projection(
    request: Mapping[str, Any], raw: Mapping[str, Any], receipt: Mapping[str, Any]
) -> dict[str, Any]:
    receipt_bytes = raw["receiptBytes"]
    return {
        "requestId": request["requestId"],
        "collectionAttemptId": request["collectionAttemptId"],
        "policySha256": request["policySha256"],
        "purpose": request["purpose"],
        "candidateRole": request["candidateRole"],
        "canonicalUrl": request["canonicalUrl"],
        "finalUrl": receipt["finalUrl"],
        "httpStatus": receipt["httpStatus"],
        "contentType": receipt["contentType"],
        "contentEncoding": receipt["contentEncoding"],
        "capturedAt": receipt["capturedAt"],
        "independentGoReviewer": receipt["independentGoReviewer"],
        "rawPath": raw["bodyPath"],
        "rawBytes": receipt["rawBytes"],
        "rawSha256": receipt["rawSha256"],
        "receiptPath": raw["receiptPath"],
        "receiptBytes": len(receipt_bytes),
        "receiptSha256": _sha256_bytes(receipt_bytes),
    }


_ROW_CONTAINER_NAMES = {
    "data", "list", "lists", "row", "rows", "candle", "candles",
    "kline", "klines", "bar", "bars", "ohlc", "ohlcv",
}


def _looks_like_candle_sequence(value: Any) -> bool:
    if not isinstance(value, list) or len(value) < 5:
        return False
    try:
        timestamp = int(str(value[0]))
        prices = [float(str(item)) for item in value[1:5]]
    except (TypeError, ValueError):
        return False
    return timestamp > 0 and all(math.isfinite(item) for item in prices)


def _looks_like_candle_mapping(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    keys = {str(key).lower() for key in value}
    time_keys = {"time", "timestamp", "ts", "open_time", "opentime"}
    price_groups = (
        {"open", "high", "low", "close"},
        {"o", "h", "l", "c"},
    )
    return bool(keys & time_keys) and any(group <= keys for group in price_groups)


def _assert_business_error_contains_no_market_rows(payload: Any, label: str) -> None:
    """Reject hidden rows before interpreting a venue business-error code.

    Exact envelope-shape checks below are the primary allowlist.  This
    independent recursive scan prevents a future allowlist expansion (or an
    unfamiliar nested key) from making ``business-error`` coexist with K-line
    data.  JSON is acyclic, but depth/node caps keep adversarial bodies bounded.
    """

    stack: list[tuple[str, Any, int]] = [("$", payload, 0)]
    visited = 0
    while stack:
        path, value, depth = stack.pop()
        visited += 1
        if visited > 10_000 or depth > 32:
            _fail(f"{label} nesting exceeds the frozen inspection cap")
        if _looks_like_candle_sequence(value) or _looks_like_candle_mapping(value):
            _fail(f"{label} contains candle-like market rows at {path}")
        if isinstance(value, dict):
            for raw_key, item in value.items():
                key = str(raw_key)
                normalized = re.sub(r"[^a-z0-9]", "", key.lower())
                row_container = (
                    normalized in _ROW_CONTAINER_NAMES
                    or any(
                        normalized.endswith(suffix)
                        for suffix in (
                            "data", "list", "lists", "row", "rows", "candle",
                            "candles", "kline", "klines", "bar", "bars", "ohlc",
                            "ohlcv",
                        )
                    )
                )
                if row_container and isinstance(item, (list, dict)) and len(item) > 0:
                    _fail(
                        f"{label} contains non-empty market-row container at {path}.{key}"
                    )
                stack.append((f"{path}.{key}", item, depth + 1))
        elif isinstance(value, list):
            for index, item in enumerate(value):
                stack.append((f"{path}[{index}]", item, depth + 1))


def _strict_candidate_payload_guard(request: Mapping[str, Any], payload: Any) -> None:
    role = request["candidateRole"]
    if role == "original-okx-spot":
        _assert_business_error_contains_no_market_rows(payload, "OKX TON business-error")
        if (
            not isinstance(payload, dict)
            or set(payload) != {"code", "msg", "data"}
            or type(payload.get("code")) is not str
            or payload.get("code") != "51001"
            or not isinstance(payload.get("msg"), str)
            or payload.get("data") != []
        ):
            _fail(
                "OKX TON response is not the exact code/msg/empty-data "
                "HTTP-200 business-error envelope 51001"
            )
    elif role in {"binance-spot", "binance-linear"}:
        if payload != []:
            _fail("Binance TON candidate is not a strict empty list")
    elif role == "bybit-spot":
        _assert_business_error_contains_no_market_rows(
            payload, "Bybit spot TON business-error"
        )
        if (
            not isinstance(payload, dict)
            or set(payload) != {
                "retCode", "retMsg", "result", "retExtInfo", "time"
            }
            or type(payload.get("retCode")) is not int
            or payload.get("retCode") != 10001
            or not isinstance(payload.get("retMsg"), str)
            or payload.get("result") != {}
            or payload.get("retExtInfo") != {}
            or type(payload.get("time")) is not int
            or int(payload["time"]) <= 0
        ):
            _fail(
                "Bybit spot TON response is not the exact retCode/retMsg/"
                "empty-result/empty-retExtInfo/time business-error envelope 10001"
            )
    elif role == "bybit-linear":
        if (
            not isinstance(payload, dict)
            or type(payload.get("retCode")) is not int
            or payload.get("retCode") != 0
            or not isinstance(payload.get("retMsg"), str)
            or not isinstance(payload.get("result"), dict)
            or payload["result"].get("list") != []
        ):
            _fail("Bybit linear TON candidate is not a successful strict-empty list")
    else:
        _fail("unknown TON candidate role")


def _candidate_from_raw(request: Mapping[str, Any], raw: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    body, receipt = _receipt_from_raw(request, raw)
    payload = _json_no_duplicate_keys(body, "TON candidate raw body")
    _strict_candidate_payload_guard(request, payload)
    artifact_base = {
        "path": raw["bodyPath"],
        "sha256": _sha256_bytes(body),
        "bytes": len(body),
        "httpStatus": receipt["httpStatus"],
    }
    provisional = {
        "contractSource": request["contractSource"],
        "adapterSource": request["adapterSource"],
        "marketSymbol": request["marketSymbol"],
        "priceFactor": request["priceFactor"],
        "canonicalUrl": request["canonicalUrl"],
        "classification": request["expectedClassification"],
        "responseArtifact": {**artifact_base, "envelope": {}},
    }
    # Derive the envelope independently, then ask the core v9 replay helper to
    # cross-check the exact candidate declaration from the immutable bytes.
    source = request["adapterSource"]
    if source == "okx":
        envelope: dict[str, Any] = {
            "venue": "okx", "code": str(payload["code"]), "message": str(payload["msg"])
        }
    elif source == "bybit_spot":
        envelope = {
            "venue": "bybit_spot", "code": str(payload["retCode"]),
            "message": str(payload["retMsg"]),
        }
    elif source == "bybit":
        envelope = {
            "status": "success", "venue": "bybit", "code": "0",
            "message": str(payload["retMsg"]),
        }
    else:
        envelope = {
            "status": "success", "venue": str(source), "code": "list-payload", "message": ""
        }
    provisional["responseArtifact"]["envelope"] = envelope
    try:
        replay = v9.validate_v9_business_candidate_artifact(provisional, body)
    except v9.V9ContractGraphError as error:
        raise TonBusinessUnavailableEvidenceError(
            f"v9 core rejected TON candidate replay: {error}"
        ) from error
    if (
        replay["classification"] != request["expectedClassification"]
        or replay["businessEnvelope"] != envelope
        or (
            request["expectedBusinessCode"] is not None
            and envelope.get("code") != request["expectedBusinessCode"]
        )
        or (request["expectedBusinessCode"] is None and replay["classification"] == "business-error")
    ):
        _fail("TON candidate outcome/business code differs from the frozen role")
    return provisional, _capture_projection(request, raw, receipt)


def _identity_from_raw(
    request: Mapping[str, Any], raw: Mapping[str, Any], gaps: Sequence[Mapping[str, Any]]
) -> tuple[dict[str, Any], dict[str, Any]]:
    body, receipt = _receipt_from_raw(request, raw)
    payload = _json_no_duplicate_keys(body, "Bybit TON identity raw body")
    if (
        not isinstance(payload, dict)
        or set(payload) != {"retCode", "retMsg", "result", "retExtInfo", "time"}
        or type(payload.get("retCode")) is not int
        or payload.get("retCode") != 0
        or not isinstance(payload.get("retMsg"), str)
        or not isinstance(payload.get("result"), dict)
        or set(payload["result"]) != {"category", "list", "nextPageCursor"}
        or payload["result"].get("category") != "linear"
        or not isinstance(payload["result"].get("list"), list)
        or not isinstance(payload["result"].get("nextPageCursor"), str)
        or payload.get("retExtInfo") != {}
        or type(payload.get("time")) is not int
        or int(payload["time"]) <= 0
    ):
        _fail("Bybit linear identity envelope is malformed or unsuccessful")
    rows = payload["result"]["list"]
    matches = [row for row in rows if isinstance(row, dict) and row.get("symbol") == "TONUSDT"]
    if len(rows) != 1 or len(matches) != 1:
        _fail("Bybit identity response does not contain exactly one TONUSDT instrument")
    row = matches[0]
    if (
        row.get("baseCoin") != "TON"
        or row.get("quoteCoin") != "USDT"
        or row.get("settleCoin") != "USDT"
        or row.get("contractType") != "LinearPerpetual"
        or row.get("status") != EXPECTED_IDENTITY_STATUS
        or row.get("isPreListing") is not False
    ):
        _fail("Bybit TONUSDT identity/base/quote/contract/status drifted")
    launch_raw = row.get("launchTime")
    delivery_raw = row.get("deliveryTime")
    if (
        type(launch_raw) is not str
        or launch_raw != str(EXPECTED_IDENTITY_LAUNCH_MS)
        or type(delivery_raw) is not str
        or delivery_raw != str(EXPECTED_IDENTITY_DELIVERY_MS)
    ):
        _fail("Bybit TONUSDT launchTime/deliveryTime differs from frozen exact values")
    launch = int(launch_raw)
    delivery = int(delivery_raw)
    response_time = int(payload["time"])
    max_gap_end = max(int(item["endExclusiveMs"]) for item in gaps)
    if not max_gap_end < launch < delivery < response_time:
        _fail(
            "Bybit TONUSDT chronology is not all-gap-ends<launch<delivery<response"
        )
    envelope = {
        "status": "success", "venue": "bybit", "code": "0",
        "message": str(payload["retMsg"]),
    }
    response_artifact = {
        "path": raw["bodyPath"],
        "sha256": _sha256_bytes(body),
        "bytes": len(body),
        "httpStatus": receipt["httpStatus"],
        "envelope": envelope,
    }
    identity = {
        "baseSymbol": "TON",
        "marketSymbol": "TONUSDT",
        "baseCoin": "TON",
        "quoteCoin": "USDT",
        "settleCoin": "USDT",
        "contractType": "LinearPerpetual",
        "status": EXPECTED_IDENTITY_STATUS,
        "launchTimeMs": launch,
        "launchTime": datetime.fromtimestamp(launch / 1000, tz=timezone.utc).isoformat(),
        "deliveryTimeMs": delivery,
        "deliveryTime": datetime.fromtimestamp(
            delivery / 1000, tz=timezone.utc
        ).isoformat(),
        "responseTimeMs": response_time,
        "responseTime": datetime.fromtimestamp(
            response_time / 1000, tz=timezone.utc
        ).isoformat(),
        "allGapEndsBeforeLaunch": True,
        "launchBeforeDelivery": True,
        "deliveryBeforeResponse": True,
        "coveredOriginalGapIds": [item["originalGapId"] for item in gaps],
    }
    evidence = {
        "schemaVersion": IDENTITY_EVIDENCE_SCHEMA,
        "requestId": request["requestId"],
        "collectionAttemptId": request["collectionAttemptId"],
        "policySha256": request["policySha256"],
        "contractSource": request["contractSource"],
        "adapterSource": request["adapterSource"],
        "marketSymbol": request["marketSymbol"],
        "canonicalUrl": request["canonicalUrl"],
        "responseArtifact": response_artifact,
        "identity": identity,
    }
    return evidence, _capture_projection(request, raw, receipt)


def _manifest_ref_validate(value: Any) -> dict[str, Any]:
    result = _require_file_ref(
        value,
        {
            "path", "sha256", "bytes", "manifestSha256", "schemaVersion",
            "collectionAttemptId", "policySha256",
        },
        "collection manifest",
    )
    if (
        not _is_sha256(result.get("manifestSha256"))
        or result.get("schemaVersion") != MANIFEST_SCHEMA
        or not _is_sha256(result.get("collectionAttemptId"))
        or not _is_sha256(result.get("policySha256"))
    ):
        _fail("collection manifest semantic SHA is malformed")
    return result


def _core_acceptance_context(
    plan: Mapping[str, Any], report: Mapping[str, Any]
) -> None:
    gaps, frame = _extract_exact_ton_gaps(plan)
    actionable_by_id = {
        str(item["gapId"]): item
        for item in plan["contract"]["actionableGaps"]
        if item.get("baseSymbol") == "TON"
    }
    normalized_segments: list[dict[str, Any]] = []
    for segment in frame["sourceSegments"]:
        item = copy.deepcopy(segment)
        item["priceFactor"] = (
            "1" if str(item["priceFactor"]) in {"1", "1.0"}
            else str(item["priceFactor"])
        )
        normalized_segments.append(item)
    segments = {"TON": normalized_segments}
    try:
        policies, _summary = v9._validate_business_unavailable_report(
            report,
            {"TON": frame},
            actionable_by_id,
            segments,
        )
        v9._validate_exact_ton_probe_scope(
            [actionable_by_id[item["originalGapId"]] for item in gaps], policies
        )
    except v9.V9ContractGraphError as error:
        raise TonBusinessUnavailableEvidenceError(
            f"v9 core rejected TON business-unavailable report: {error}"
        ) from error


def build_reviewed_report_core(
    manifest: Mapping[str, Any],
    plan: Mapping[str, Any],
    result: Mapping[str, Any],
    raw_artifacts: Mapping[str, Mapping[str, Any]],
    *,
    manifest_file_ref: Mapping[str, Any],
    reviewer: str,
    reviewed_at: str,
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> dict[str, Any]:
    validation = validate_collection_manifest(
        manifest, plan, result,
        expected_plan=expected_plan, expected_result=expected_result,
    )
    manifest_ref = _manifest_ref_validate(manifest_file_ref)
    if manifest_ref["manifestSha256"] != validation["manifestSha256"]:
        _fail("manifest file/semantic SHA binding drifted")
    if (
        manifest_ref["collectionAttemptId"] != manifest["collectionAttemptId"]
        or manifest_ref["policySha256"] != manifest["policy"]["policySha256"]
    ):
        _fail("manifest attempt/policy file binding drifted")
    reviewer = _validate_reviewer(reviewer, "business-unavailable reviewer")
    reviewed_at = _validate_review_time(reviewed_at, "business-unavailable review time")
    request_by_id = {item["requestId"]: item for item in manifest["requests"]}
    if set(raw_artifacts) != set(request_by_id):
        _fail("raw artifact coverage does not exactly match all 26 requests")

    candidates_by_gap: dict[str, list[dict[str, Any]]] = {
        item["originalGapId"]: [] for item in manifest["gaps"]
    }
    captures: list[dict[str, Any]] = []
    identity_evidence: list[dict[str, Any]] = []
    go_reviewers: set[str] = set()
    captured_times: list[datetime] = []
    for request in manifest["requests"]:
        raw = raw_artifacts[request["requestId"]]
        if request["purpose"] == "candidate-probe":
            candidate, capture = _candidate_from_raw(request, raw)
            candidates_by_gap[request["originalGapIds"][0]].append(candidate)
        elif request["purpose"] == "identity-probe":
            identity, capture = _identity_from_raw(request, raw, manifest["gaps"])
            identity_evidence.append(identity)
        else:
            _fail("unknown TON evidence request purpose")
        captures.append(capture)
        go_reviewers.add(str(capture["independentGoReviewer"]))
        captured_times.append(
            datetime.fromisoformat(str(capture["capturedAt"]).replace("Z", "+00:00"))
        )
    if len(go_reviewers) != 1:
        _fail("collection receipts do not share one independent GO reviewer")
    independent_go_reviewer = next(iter(go_reviewers))
    if reviewer == independent_go_reviewer:
        _fail("final business-unavailable reviewer must differ from the collection GO reviewer")
    review_time = datetime.fromisoformat(reviewed_at.replace("Z", "+00:00"))
    if captured_times and review_time < max(captured_times):
        _fail("business-unavailable review predates raw collection")
    if len(identity_evidence) != 1:
        _fail("exactly one shared Bybit linear identity artifact is required")

    exhaustion: list[dict[str, Any]] = []
    policies: list[dict[str, Any]] = []
    for gap in manifest["gaps"]:
        gap_id = str(gap["originalGapId"])
        candidates = candidates_by_gap[gap_id]
        if len(candidates) != 5:
            _fail("each TON gap must retain exactly five candidate probes")
        role_order = [
            request["candidateRole"] for request in manifest["requests"]
            if request["purpose"] == "candidate-probe"
            and request["originalGapIds"] == [gap_id]
        ]
        if role_order != [item["candidateRole"] for item in CANDIDATE_ROLES]:
            _fail("TON candidate set/order is not exhaustive and canonical")
        candidate_core = {
            "baseSymbol": "TON", "originalGapId": gap_id,
            "candidates": candidates,
        }
        evidence_sha = _sha256_json(candidate_core)
        exhaustion.append({
            **candidate_core,
            "candidateExhaustionEvidenceSha256": evidence_sha,
        })
        original = candidates[0]
        expected_error = original["responseArtifact"]["envelope"]
        if (
            original["contractSource"] != "okx_spot"
            or original["classification"] != "business-error"
            or expected_error.get("venue") != "okx"
            or expected_error.get("code") != "51001"
        ):
            _fail("original TON OKX 51001 evidence is missing")
        policy_core = {
            "baseSymbol": "TON",
            "originalGapId": gap_id,
            "originalGapKind": "internal",
            "contractSource": "okx_spot",
            "adapterSource": "okx",
            "marketSymbol": "TON-USDT",
            "priceFactor": "1",
            "startMs": gap["startMs"],
            "endExclusiveMs": gap["endExclusiveMs"],
            "start": gap["start"],
            "end": gap["end"],
            "minutes": gap["minutes"],
            "canonicalUrl": candidates[0]["canonicalUrl"],
            "expectedBusinessError": copy.deepcopy(expected_error),
            "candidateExhaustionEvidenceSha256": evidence_sha,
            "requiredEventIntersection": [],
        }
        policies.append({"policyId": _sha256_json(policy_core), **policy_core})
    policy_contract = {
        "schemaVersion": POLICY_CONTRACT_SCHEMA,
        "policies": policies,
    }
    review_scope = {
        "manifestSha256": manifest_ref["manifestSha256"],
        "collectionAttemptId": manifest["collectionAttemptId"],
        "policySha256": manifest["policy"]["policySha256"],
        "supersededCollectionAttemptSha256": _sha256_json(
            manifest["supersedesCollectionAttempt"]
        ),
        "candidateExhaustionSha256": _sha256_json(exhaustion),
        "identityEvidenceSha256": _sha256_json(identity_evidence),
        "captureInventorySha256": _sha256_json(captures),
    }
    review = {
        "schemaVersion": REVIEW_SCHEMA,
        "independentGoReviewer": independent_go_reviewer,
        "reviewer": reviewer,
        "reviewedAt": reviewed_at,
        "decision": "reviewed-business-unavailable-exact-five-ton-gaps",
        "reviewScopeSha256": _sha256_json(review_scope),
    }
    report = {
        "schemaVersion": REPORT_SCHEMA,
        "status": "reviewed",
        "bindings": {
            "collectionManifest": manifest_ref,
            "frozenV8Plan": copy.deepcopy(manifest["bindings"]["frozenV8Plan"]),
            "frozenV8IncompleteResult": copy.deepcopy(
                manifest["bindings"]["frozenV8IncompleteResult"]
            ),
            "supersedesCollectionAttempt": copy.deepcopy(
                manifest["supersedesCollectionAttempt"]
            ),
            "captureInventory": captures,
            "identityEvidence": identity_evidence,
            "review": review,
        },
        "candidateExhaustion": exhaustion,
        "policyContract": policy_contract,
        "policyContractSha256": _sha256_json(policy_contract),
        "counts": {
            "policies": 5,
            "candidateSets": 5,
            "candidateRequests": 25,
            "minutes": 43,
            "requiredEventIntersections": 0,
        },
    }
    _core_acceptance_context(plan, report)
    return report


def validate_reviewed_report(
    report: Any,
    manifest: Mapping[str, Any],
    plan: Mapping[str, Any],
    result: Mapping[str, Any],
    raw_artifacts: Mapping[str, Mapping[str, Any]],
    *,
    manifest_file_ref: Mapping[str, Any],
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> dict[str, Any]:
    if not isinstance(report, dict) or set(report) != {
        "schemaVersion", "status", "bindings", "candidateExhaustion",
        "policyContract", "policyContractSha256", "counts",
    }:
        _fail("business-unavailable report fields are not exact")
    bindings = report.get("bindings")
    if not isinstance(bindings, dict) or set(bindings) != {
        "collectionManifest", "frozenV8Plan", "frozenV8IncompleteResult",
        "supersedesCollectionAttempt", "captureInventory", "identityEvidence",
        "review",
    }:
        _fail("business-unavailable report bindings are not exact")
    review = bindings.get("review")
    if not isinstance(review, dict) or set(review) != {
        "schemaVersion", "independentGoReviewer", "reviewer", "reviewedAt",
        "decision", "reviewScopeSha256",
    }:
        _fail("business-unavailable review attestation fields are not exact")
    expected = build_reviewed_report_core(
        manifest, plan, result, raw_artifacts,
        manifest_file_ref=manifest_file_ref,
        reviewer=review.get("reviewer"),
        reviewed_at=review.get("reviewedAt"),
        expected_plan=expected_plan,
        expected_result=expected_result,
    )
    if report != expected:
        _fail("business-unavailable report differs from full immutable replay")
    return {
        "reportSha256": _sha256_json(report),
        "policyContractSha256": report["policyContractSha256"],
        "counts": copy.deepcopy(report["counts"]),
    }


def _contract_envelope(contract: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": POLICY_CONTRACT_ENVELOPE_SCHEMA,
        "status": "reviewed",
        "policyContractSha256": _sha256_json(contract),
        "policyContract": copy.deepcopy(dict(contract)),
    }


def _bundle_envelope(bundle: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": BUNDLE_ENVELOPE_SCHEMA,
        "status": "verified",
        "bundleSha256": _sha256_json(bundle),
        "bundle": copy.deepcopy(dict(bundle)),
    }


def _expected_bundle(
    manifest_ref: Mapping[str, Any], report_ref: Mapping[str, Any],
    contract_ref: Mapping[str, Any], report: Mapping[str, Any]
) -> dict[str, Any]:
    captures = report["bindings"]["captureInventory"]
    return {
        "schemaVersion": BUNDLE_SCHEMA,
        "manifest": copy.deepcopy(dict(manifest_ref)),
        "report": copy.deepcopy(dict(report_ref)),
        "policyContract": copy.deepcopy(dict(contract_ref)),
        "artifacts": [
            {
                key: copy.deepcopy(item[key])
                for key in (
                    "requestId", "collectionAttemptId", "policySha256",
                    "canonicalUrl", "rawPath", "rawBytes", "rawSha256",
                    "receiptPath", "receiptBytes", "receiptSha256",
                )
            }
            for item in captures
        ],
        "counts": {
            "gaps": 5,
            "minutes": 43,
            "candidateRequests": 25,
            "identityRequests": 1,
            "rawArtifacts": 26,
            "receipts": 26,
            "policies": 5,
        },
    }


# ---------------------------------------------------------------------------
# Filesystem/network adapter.  All semantic functions above are I/O-free.
# ---------------------------------------------------------------------------


def _stat_identity(value: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        int(value.st_dev), int(value.st_ino), int(stat.S_IFMT(value.st_mode)),
        int(value.st_size), int(value.st_mtime_ns),
        int(getattr(value, "st_file_attributes", 0)),
    )


def _object_identity(value: os.stat_result) -> tuple[int, int, int, int]:
    return (
        int(value.st_dev), int(value.st_ino), int(stat.S_IFMT(value.st_mode)),
        int(getattr(value, "st_file_attributes", 0)),
    )


def _stat_is_reparse(value: Any) -> bool:
    return bool(
        stat.S_ISLNK(int(value.st_mode))
        or int(getattr(value, "st_file_attributes", 0)) & FILE_ATTRIBUTE_REPARSE_POINT
    )


def _path_is_junction(path: Path) -> bool:
    predicate = getattr(path, "is_junction", None)
    if predicate is None:
        return False
    try:
        return bool(predicate())
    except OSError:
        return True


def _absolute_lexical(path: Path | str) -> Path:
    value = Path(path)
    if ".." in value.parts:
        _fail(f"parent traversal is forbidden: {value}")
    return Path(os.path.abspath(os.fspath(value)))


def _path_prefixes(path: Path) -> Iterator[Path]:
    absolute = _absolute_lexical(path)
    current = Path(absolute.parts[0])
    yield current
    for part in absolute.parts[1:]:
        current /= part
        yield current


def _lstat_non_reparse(path: Path, label: str) -> os.stat_result:
    try:
        value = os.lstat(path)
    except OSError as error:
        raise TonBusinessUnavailableEvidenceError(
            f"{label} cannot be lstat'ed: {path}"
        ) from error
    if _stat_is_reparse(value) or _path_is_junction(path):
        _fail(f"{label} is a symlink/junction/reparse point: {path}")
    return value


def _reject_reparse_components(path: Path, *, require_final: bool = False) -> Path:
    absolute = _absolute_lexical(path)
    missing = False
    for component in _path_prefixes(absolute):
        if not os.path.lexists(component):
            missing = True
            break
        value = _lstat_non_reparse(component, "path component")
        if component != absolute and not stat.S_ISDIR(value.st_mode):
            _fail(f"path parent is not a directory: {component}")
    if require_final and (missing or not os.path.lexists(absolute)):
        _fail(f"required path is missing: {absolute}")
    return absolute


def _assert_resolved_within(root: Path, candidate: Path, *, must_exist: bool) -> None:
    root = _reject_reparse_components(root, require_final=True)
    candidate = _reject_reparse_components(candidate, require_final=must_exist)
    try:
        candidate.resolve(strict=must_exist).relative_to(root.resolve(strict=True))
    except (OSError, ValueError) as error:
        raise TonBusinessUnavailableEvidenceError(
            f"path resolves outside authority root: {candidate}"
        ) from error


def _secure_child(root: Path, *parts: str, must_exist: bool = False) -> Path:
    root = _absolute_lexical(root)
    candidate = root
    for raw in parts:
        part = Path(raw)
        if part.is_absolute() or part.drive or not part.parts or any(
            item in {"", ".", ".."} for item in part.parts
        ):
            _fail(f"invalid evidence-relative component: {raw!r}")
        candidate /= part
    try:
        candidate.relative_to(root)
    except ValueError as error:
        raise TonBusinessUnavailableEvidenceError("evidence path escapes its root") from error
    _assert_resolved_within(root, candidate, must_exist=must_exist)
    return candidate


def _directory_snapshot(path: Path) -> tuple[Path, tuple[int, int, int, int]]:
    path = _reject_reparse_components(path, require_final=True)
    value = _lstat_non_reparse(path, "directory")
    if not stat.S_ISDIR(value.st_mode):
        _fail(f"not a directory: {path}")
    return path, _object_identity(value)


def _capture_directory_chain(root: Path, directory: Path) -> tuple[tuple[Path, tuple[int, int, int, int]], ...]:
    root = _absolute_lexical(root)
    directory = _absolute_lexical(directory)
    try:
        relative = directory.relative_to(root)
    except ValueError as error:
        raise TonBusinessUnavailableEvidenceError("directory escapes evidence root") from error
    _assert_resolved_within(root, directory, must_exist=True)
    paths = [root]
    current = root
    for part in relative.parts:
        current /= part
        paths.append(current)
    return tuple(_directory_snapshot(path) for path in paths)


def _recheck_directory_chain(
    root: Path, snapshots: Sequence[tuple[Path, tuple[int, int, int, int]]]
) -> None:
    for path, identity in snapshots:
        current = _lstat_non_reparse(path, "directory")
        if not stat.S_ISDIR(current.st_mode) or _object_identity(current) != identity:
            _fail(f"directory identity changed during I/O: {path}")
    if snapshots:
        _assert_resolved_within(root, snapshots[-1][0], must_exist=True)


def _ensure_secure_directory(path: Path) -> Path:
    path = _absolute_lexical(path)
    for component in _path_prefixes(path):
        if os.path.lexists(component):
            value = _lstat_non_reparse(component, "directory component")
            if not stat.S_ISDIR(value.st_mode):
                _fail(f"directory component is not a directory: {component}")
            continue
        parent, parent_identity = _directory_snapshot(component.parent)
        try:
            os.mkdir(component)
        except FileExistsError:
            pass
        current = _lstat_non_reparse(parent, "directory parent")
        if _object_identity(current) != parent_identity:
            _fail(f"directory parent changed while creating: {component}")
        created = _lstat_non_reparse(component, "created directory")
        if not stat.S_ISDIR(created.st_mode):
            _fail(f"created path is not a directory: {component}")
    return _reject_reparse_components(path, require_final=True)


def _stable_read_snapshot(
    path: Path,
    *,
    trusted_root: Path | None = None,
    maximum_bytes: int | None = None,
    after_read: Callable[[Path], None] | None = None,
) -> tuple[bytes, tuple[int, int, int, int, int, int]]:
    path = _reject_reparse_components(path, require_final=True)
    chain: tuple[tuple[Path, tuple[int, int, int, int]], ...] = ()
    if trusted_root is not None:
        _assert_resolved_within(trusted_root, path, must_exist=True)
        chain = _capture_directory_chain(trusted_root, path.parent)
    lexical = _lstat_non_reparse(path, "snapshot file")
    if not stat.S_ISREG(lexical.st_mode):
        _fail(f"snapshot target is not a regular file: {path}")
    with path.open("rb") as handle:
        before = os.fstat(handle.fileno())
        if _stat_identity(before) != _stat_identity(lexical):
            _fail(f"TOCTOU opening snapshot: {path}")
        raw = handle.read() if maximum_bytes is None else handle.read(maximum_bytes + 1)
        if maximum_bytes is not None and len(raw) > maximum_bytes:
            _fail(f"snapshot exceeds frozen byte cap: {path}")
        if after_read is not None:
            after_read(path)
        after = os.fstat(handle.fileno())
    current = _lstat_non_reparse(path, "snapshot file")
    if (
        _stat_identity(before) != _stat_identity(after)
        or _stat_identity(after) != _stat_identity(current)
        or len(raw) != int(before.st_size)
    ):
        _fail(f"TOCTOU while reading snapshot: {path}")
    if chain:
        _recheck_directory_chain(Path(trusted_root), chain)
    return raw, _stat_identity(current)


def _stable_read_bytes(
    path: Path, *, trusted_root: Path | None = None,
    maximum_bytes: int | None = None,
    after_read: Callable[[Path], None] | None = None,
) -> bytes:
    return _stable_read_snapshot(
        path, trusted_root=trusted_root, maximum_bytes=maximum_bytes,
        after_read=after_read,
    )[0]


def _snapshot_json(path: Path, *, trusted_root: Path | None = None) -> tuple[bytes, Any]:
    raw = _stable_read_bytes(path, trusted_root=trusted_root)
    return raw, _json_no_duplicate_keys(raw, str(path))


def _publish_immutable(
    path: Path,
    raw: bytes,
    *,
    trusted_root: Path | None = None,
    fault_after_bytes: int | None = None,
    after_parent_snapshot: Callable[[Path], None] | None = None,
) -> None:
    path = _absolute_lexical(path)
    root: Path | None = None
    if trusted_root is not None:
        root = _reject_reparse_components(trusted_root, require_final=True)
        _assert_resolved_within(root, path, must_exist=False)
    _ensure_secure_directory(path.parent)
    if root is not None:
        chain = _capture_directory_chain(root, path.parent)

        def recheck() -> None:
            _recheck_directory_chain(root, chain)
    else:
        parent, identity = _directory_snapshot(path.parent)

        def recheck() -> None:
            current = _lstat_non_reparse(parent, "publication parent")
            if not stat.S_ISDIR(current.st_mode) or _object_identity(current) != identity:
                _fail(f"publication parent identity changed: {parent}")
    if after_parent_snapshot is not None:
        after_parent_snapshot(path.parent)
    recheck()
    if os.path.lexists(path):
        if _stable_read_bytes(path, trusted_root=root) != raw:
            _fail(f"refusing to overwrite different immutable evidence: {path}")
        return
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = _absolute_lexical(temporary_name)
    descriptor_open = True
    published = False
    try:
        temporary_stat = _lstat_non_reparse(temporary, "temporary evidence file")
        if _stat_identity(temporary_stat) != _stat_identity(os.fstat(descriptor)):
            _fail("temporary file identity drifted")
        with os.fdopen(descriptor, "wb") as handle:
            descriptor_open = False
            if fault_after_bytes is None:
                handle.write(raw)
            else:
                handle.write(raw[:fault_after_bytes])
                handle.flush()
                os.fsync(handle.fileno())
                raise OSError("injected partial write")
            handle.flush()
            os.fsync(handle.fileno())
            written = os.fstat(handle.fileno())
        recheck()
        if int(written.st_size) != len(raw):
            _fail("temporary evidence length drifted")
        try:
            os.link(temporary, path)
            published = True
        except FileExistsError:
            if _stable_read_bytes(path, trusted_root=root) != raw:
                _fail("immutable publication raced with different bytes")
        recheck()
        target = _lstat_non_reparse(path, "published evidence")
        if not stat.S_ISREG(target.st_mode):
            _fail("published evidence is not a regular file")
        if published and _object_identity(target) != _object_identity(written):
            _fail("published target identity differs from temporary file")
        if _stable_read_bytes(path, trusted_root=root) != raw:
            _fail("published evidence bytes changed")
    finally:
        if descriptor_open:
            os.close(descriptor)
        try:
            recheck()
        except TonBusinessUnavailableEvidenceError:
            pass
        else:
            if os.path.lexists(temporary):
                temporary.unlink()


def _authority_path(path: Path, *, must_exist: bool) -> Path:
    authority = _ensure_secure_directory(EVIDENCE_AUTHORITY_ROOT)
    candidate = _reject_reparse_components(path, require_final=must_exist)
    _assert_resolved_within(authority, candidate, must_exist=must_exist)
    return candidate


def _workspace_input(path: Path) -> Path:
    root = _reject_reparse_components(WORKSPACE_ROOT, require_final=True)
    candidate = _reject_reparse_components(path, require_final=True)
    _assert_resolved_within(root, candidate, must_exist=True)
    value = _lstat_non_reparse(candidate, "workspace input")
    if not stat.S_ISREG(value.st_mode):
        _fail("workspace input is not a regular file")
    return candidate


def _evidence_root(path: Path, *, must_exist: bool) -> Path:
    root = _authority_path(path, must_exist=must_exist)
    if root == _absolute_lexical(EVIDENCE_AUTHORITY_ROOT):
        _fail("evidence root must be a dedicated child of validation/evidence")
    if not root.name.startswith("v9-ton-business-unavailable-"):
        _fail("evidence root name must start with v9-ton-business-unavailable-")
    return root


def _retry_evidence_root(path: Path, *, must_exist: bool) -> Path:
    root = _evidence_root(path, must_exist=must_exist)
    if root.name != RETRY_EVIDENCE_ROOT_NAME:
        _fail(f"retry01 evidence root must be named {RETRY_EVIDENCE_ROOT_NAME}")
    return root


def _load_manifest(path: Path) -> tuple[bytes, dict[str, Any], dict[str, Any]]:
    path = _authority_path(path, must_exist=True)
    if path.name != RETRY_MANIFEST_FILE_NAME:
        _fail(f"retry01 manifest must be named {RETRY_MANIFEST_FILE_NAME}")
    raw, envelope = _snapshot_json(path, trusted_root=EVIDENCE_AUTHORITY_ROOT)
    if (
        not isinstance(envelope, dict)
        or set(envelope) != {"schemaVersion", "status", "manifestSha256", "manifest"}
        or envelope.get("schemaVersion") != MANIFEST_ENVELOPE_SCHEMA
        or envelope.get("status") != "pending-independent-go"
        or envelope.get("manifestSha256") != _sha256_json(envelope.get("manifest"))
        or raw != _canonical_bytes(envelope)
    ):
        _fail("manifest envelope/file bytes are not canonical")
    return raw, envelope, envelope["manifest"]


def _load_bound_inputs(
    manifest: Mapping[str, Any], *,
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> tuple[dict[str, Any], dict[str, Any]]:
    bindings = manifest["bindings"]
    plan_path = _workspace_input(Path(bindings["frozenV8Plan"]["path"]))
    result_path = _workspace_input(Path(bindings["frozenV8IncompleteResult"]["path"]))
    plan_raw, plan = _snapshot_json(plan_path, trusted_root=WORKSPACE_ROOT)
    result_raw, result = _snapshot_json(result_path, trusted_root=WORKSPACE_ROOT)
    if (
        len(plan_raw) != bindings["frozenV8Plan"]["bytes"]
        or _sha256_bytes(plan_raw) != bindings["frozenV8Plan"]["sha256"]
        or len(result_raw) != bindings["frozenV8IncompleteResult"]["bytes"]
        or _sha256_bytes(result_raw) != bindings["frozenV8IncompleteResult"]["sha256"]
    ):
        _fail("frozen v8 parent files changed after manifest creation")
    validate_collection_manifest(
        manifest, plan, result,
        expected_plan=expected_plan, expected_result=expected_result,
    )
    return plan, result


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        return None


def _fetch_http_raw(url: str) -> tuple[int, str, str, str, bytes]:
    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": "BitLanglangV9TonUnavailableEvidence/1.0",
            "Accept": "application/json",
        },
    )
    opener = urllib.request.build_opener(_NoRedirect())
    try:
        response = opener.open(request, timeout=45)
    except urllib.error.HTTPError as error:
        return (
            int(error.code), str(error.geturl()), str(error.headers.get("Content-Type", "")),
            str(error.headers.get("Content-Encoding", "")),
            error.read(MAX_RAW_BODY_BYTES + 1),
        )
    with response:
        return (
            int(response.getcode()), str(response.geturl()),
            str(response.headers.get("Content-Type", "")),
            str(response.headers.get("Content-Encoding", "")),
            response.read(MAX_RAW_BODY_BYTES + 1),
        )


def _collect_one(
    evidence_root: Path,
    request: Mapping[str, Any],
    *,
    independent_go_reviewer: str,
    fetcher: Callable[[str], tuple[int, str, str, str, bytes]] = _fetch_http_raw,
) -> dict[str, Any]:
    independent_go_reviewer = _validate_reviewer(
        independent_go_reviewer, "independent GO reviewer"
    )
    root = _ensure_secure_directory(evidence_root)
    raw_root = _ensure_secure_directory(_secure_child(root, "raw"))
    receipt_root = _ensure_secure_directory(_secure_child(root, "receipts"))
    raw_chain = _capture_directory_chain(root, raw_root)
    receipt_chain = _capture_directory_chain(root, receipt_root)
    request_id = str(request["requestId"])
    raw_path = _secure_child(root, "raw", f"{request_id}.json.raw")
    receipt_path = _secure_child(root, "receipts", f"{request_id}.receipt.json")
    raw_exists = os.path.lexists(raw_path)
    receipt_exists = os.path.lexists(receipt_path)
    if raw_exists != receipt_exists:
        _fail(f"partial raw/receipt pair exists; use a new evidence root: {request_id}")
    if raw_exists:
        return {
            "body": _stable_read_bytes(raw_path, trusted_root=root, maximum_bytes=MAX_RAW_BODY_BYTES),
            "bodyPath": str(raw_path),
            "receiptBytes": _stable_read_bytes(
                receipt_path, trusted_root=root, maximum_bytes=MAX_RECEIPT_BYTES
            ),
            "receiptPath": str(receipt_path),
        }
    status, final_url, content_type, content_encoding, body = fetcher(
        str(request["canonicalUrl"])
    )
    if len(body) > MAX_RAW_BODY_BYTES:
        _fail(f"HTTP body exceeds frozen cap before publication: {request_id}")
    # Raw-first: durable bytes and transport receipt precede all JSON/envelope replay.
    _publish_immutable(raw_path, body, trusted_root=root)
    stable_body = _stable_read_bytes(raw_path, trusted_root=root, maximum_bytes=MAX_RAW_BODY_BYTES)
    if stable_body != body:
        _fail("raw body changed immediately after publication")
    receipt = {
        "schemaVersion": RAW_RECEIPT_SCHEMA,
        "requestId": request_id,
        "collectionAttemptId": request["collectionAttemptId"],
        "policySha256": request["policySha256"],
        "canonicalUrl": request["canonicalUrl"],
        "finalUrl": final_url,
        "httpStatus": status,
        "contentType": content_type,
        "contentEncoding": content_encoding,
        "capturedAt": datetime.now(timezone.utc).isoformat(),
        "independentGoReviewer": independent_go_reviewer,
        "rawPath": str(raw_path),
        "rawBytes": len(body),
        "rawSha256": _sha256_bytes(body),
    }
    receipt_bytes = _canonical_bytes(receipt)
    _publish_immutable(receipt_path, receipt_bytes, trusted_root=root)
    _recheck_directory_chain(root, raw_chain)
    _recheck_directory_chain(root, receipt_chain)
    return {
        "body": stable_body,
        "bodyPath": str(raw_path),
        "receiptBytes": _stable_read_bytes(
            receipt_path, trusted_root=root, maximum_bytes=MAX_RECEIPT_BYTES
        ),
        "receiptPath": str(receipt_path),
    }


def _inventory(
    root: Path, requests: Sequence[Mapping[str, Any]], *, final: bool
) -> None:
    root = _reject_reparse_components(root, require_final=True)
    expected_dirs = {"raw", "receipts"}
    expected_files: set[str] = set()
    for request in requests:
        request_id = str(request["requestId"])
        expected_files.add(f"raw/{request_id}.json.raw")
        expected_files.add(f"receipts/{request_id}.receipt.json")
    if final:
        expected_files.update({"report.json", "policy-contract.json", "bundle.json"})
    actual_dirs: set[str] = set()
    actual_files: set[str] = set()
    snapshots: list[tuple[Path, tuple[int, int, int, int]]] = []
    pending = [root]
    while pending:
        directory = pending.pop()
        value = _lstat_non_reparse(directory, "inventory directory")
        if not stat.S_ISDIR(value.st_mode):
            _fail("inventory directory is not a directory")
        snapshots.append((directory, _object_identity(value)))
        for entry in os.scandir(directory):
            path = _absolute_lexical(entry.path)
            value = _lstat_non_reparse(path, "inventory entry")
            _assert_resolved_within(root, path, must_exist=True)
            relative = path.relative_to(root).as_posix()
            if stat.S_ISDIR(value.st_mode):
                actual_dirs.add(relative)
                pending.append(path)
            elif stat.S_ISREG(value.st_mode):
                actual_files.add(relative)
            else:
                _fail(f"unsupported inventory entry: {relative}")
    if actual_dirs != expected_dirs or actual_files != expected_files:
        _fail(
            "evidence inventory is not exact: "
            f"missingDirs={sorted(expected_dirs-actual_dirs)} extraDirs={sorted(actual_dirs-expected_dirs)} "
            f"missingFiles={sorted(expected_files-actual_files)} extraFiles={sorted(actual_files-expected_files)}"
        )
    for directory, identity in snapshots:
        current = _lstat_non_reparse(directory, "inventory directory")
        if _object_identity(current) != identity:
            _fail(f"directory identity changed during inventory: {directory}")


def _closed_failed_collection_inventory(root: Path) -> dict[str, Any]:
    """Hash the complete immutable retry00 tree, rejecting every extra entry."""

    root = _reject_reparse_components(root, require_final=True)
    value = _lstat_non_reparse(root, "failed TON collection root")
    if not stat.S_ISDIR(value.st_mode):
        _fail("failed TON collection root is not a directory")
    actual_directories: set[str] = set()
    entries: list[dict[str, Any]] = []
    directory_snapshots: list[tuple[Path, tuple[int, int, int, int], set[str]]] = []
    pending = [root]
    while pending:
        directory = pending.pop()
        directory_value = _lstat_non_reparse(
            directory, "failed TON collection directory"
        )
        if not stat.S_ISDIR(directory_value.st_mode):
            _fail("failed TON collection directory is not a directory")
        scanned = list(os.scandir(directory))
        directory_snapshots.append(
            (
                directory,
                _object_identity(directory_value),
                {entry.name for entry in scanned},
            )
        )
        for entry in scanned:
            path = _absolute_lexical(entry.path)
            _assert_resolved_within(root, path, must_exist=True)
            item = _lstat_non_reparse(path, "failed TON collection entry")
            relative = path.relative_to(root).as_posix()
            if stat.S_ISDIR(item.st_mode):
                actual_directories.add(relative)
                pending.append(path)
            elif stat.S_ISREG(item.st_mode):
                raw = _stable_read_bytes(path, trusted_root=root)
                entries.append(
                    {
                        "path": relative,
                        "bytes": len(raw),
                        "sha256": _sha256_bytes(raw),
                    }
                )
            else:
                _fail("failed TON collection has an unsupported inventory entry")
    entries.sort(key=lambda item: item["path"])
    if actual_directories != {"raw", "receipts"}:
        _fail("failed TON collection directory inventory is not closed")
    for directory, identity, names in directory_snapshots:
        current = _lstat_non_reparse(
            directory, "failed TON collection directory"
        )
        if (
            not stat.S_ISDIR(current.st_mode)
            or _object_identity(current) != identity
            or {entry.name for entry in os.scandir(directory)} != names
        ):
            _fail("failed TON collection directory changed during inventory")
    return {
        "rawFiles": sum(item["path"].startswith("raw/") for item in entries),
        "receiptFiles": sum(
            item["path"].startswith("receipts/") for item in entries
        ),
        "files": len(entries),
        "bytes": sum(int(item["bytes"]) for item in entries),
        "treeSha256": _sha256_json(entries),
    }


def _failed_identity_projection_from_raw(
    request: Mapping[str, Any],
    raw_artifact: Mapping[str, Any],
) -> dict[str, Any]:
    body, receipt = _receipt_from_raw(
        request, raw_artifact, receipt_schema=SUPERSEDED_RAW_RECEIPT_SCHEMA
    )
    payload = _json_no_duplicate_keys(body, "superseded Bybit TON identity body")
    if (
        not isinstance(payload, dict)
        or set(payload) != {"retCode", "retMsg", "result", "retExtInfo", "time"}
        or payload.get("retCode") != 0
        or payload.get("retMsg") != "OK"
        or payload.get("retExtInfo") != {}
        or type(payload.get("time")) is not int
        or not isinstance(payload.get("result"), dict)
        or payload["result"].get("category") != "linear"
        or not isinstance(payload["result"].get("list"), list)
        or len(payload["result"]["list"]) != 1
    ):
        _fail("superseded Bybit TON identity envelope drifted")
    row = payload["result"]["list"][0]
    if (
        not isinstance(row, dict)
        or row.get("symbol") != "TONUSDT"
        or row.get("baseCoin") != "TON"
        or row.get("quoteCoin") != "USDT"
        or row.get("settleCoin") != "USDT"
        or row.get("contractType") != "LinearPerpetual"
        or row.get("status") != EXPECTED_IDENTITY_STATUS
        or row.get("launchTime") != str(EXPECTED_IDENTITY_LAUNCH_MS)
        or row.get("deliveryTime") != str(EXPECTED_IDENTITY_DELIVERY_MS)
        or row.get("isPreListing") is not False
    ):
        _fail("superseded Bybit TON identity projection drifted")
    response_time = int(payload["time"])
    max_gap_end = max(int(item["endExclusiveMs"]) for item in _gap_scope_with_ms())
    if not (
        max_gap_end < EXPECTED_IDENTITY_LAUNCH_MS
        < EXPECTED_IDENTITY_DELIVERY_MS < response_time
    ):
        _fail("superseded Bybit TON identity chronology drifted")
    projection = {
        "requestId": request["requestId"],
        "canonicalUrl": request["canonicalUrl"],
        "responseArtifact": {
            "path": raw_artifact["bodyPath"],
            "sha256": _sha256_bytes(body),
            "bytes": len(body),
            "httpStatus": receipt["httpStatus"],
        },
        "receiptArtifact": {
            "path": raw_artifact["receiptPath"],
            "sha256": _sha256_bytes(raw_artifact["receiptBytes"]),
            "bytes": len(raw_artifact["receiptBytes"]),
        },
        "envelope": {
            "retCode": 0,
            "retMsg": "OK",
            "category": "linear",
            "responseTimeMs": response_time,
        },
        "identity": {
            "symbol": "TONUSDT",
            "baseCoin": "TON",
            "quoteCoin": "USDT",
            "settleCoin": "USDT",
            "contractType": "LinearPerpetual",
            "status": EXPECTED_IDENTITY_STATUS,
            "launchTimeMs": EXPECTED_IDENTITY_LAUNCH_MS,
            "deliveryTimeMs": EXPECTED_IDENTITY_DELIVERY_MS,
            "isPreListing": False,
        },
        "chronology": {
            "maxGapEndExclusiveMs": max_gap_end,
            "allGapEndsBeforeLaunch": True,
            "launchBeforeDelivery": True,
            "deliveryBeforeResponse": True,
        },
        "validatorExpectation": {"status": "Trading"},
        "disposition": SUPERSEDED_COLLECTION_DISPOSITION,
    }
    return _validate_failed_identity_projection(projection)


def _snapshot_superseded_collection_attempt(
    manifest_path: Path,
    evidence_root: Path,
    *,
    production: bool,
) -> dict[str, Any]:
    manifest_path = _authority_path(manifest_path, must_exist=True)
    evidence_root = _evidence_root(evidence_root, must_exist=True)
    manifest_raw, envelope = _snapshot_json(
        manifest_path, trusted_root=EVIDENCE_AUTHORITY_ROOT
    )
    if (
        not isinstance(envelope, dict)
        or set(envelope) != {"schemaVersion", "status", "manifestSha256", "manifest"}
        or envelope.get("schemaVersion") != SUPERSEDED_MANIFEST_ENVELOPE_SCHEMA
        or envelope.get("status") != "pending-independent-go"
        or envelope.get("manifestSha256") != _sha256_json(envelope.get("manifest"))
        or manifest_raw != _canonical_bytes(envelope)
    ):
        _fail("superseded TON manifest envelope is malformed")
    manifest = envelope.get("manifest")
    if (
        not isinstance(manifest, dict)
        or manifest.get("schemaVersion")
        != "v9-ton-business-unavailable-collection-manifest-v1"
        or manifest.get("status") != "collection-pending-independent-go"
        or manifest.get("policy", {}).get("policySha256")
        != FROZEN_FAILED_COLLECTION["policySha256"]
        or manifest.get("counts") != {
            "gaps": 5,
            "minutes": 43,
            "candidateRequests": 25,
            "identityRequests": 1,
            "totalRequests": 26,
            "requiredEventIntersections": 0,
        }
        or not isinstance(manifest.get("requests"), list)
        or len(manifest["requests"]) != 26
        or len({item.get("requestId") for item in manifest["requests"]}) != 26
    ):
        _fail("superseded TON manifest graph is malformed")
    inventory = _closed_failed_collection_inventory(evidence_root)
    candidate_count = 0
    identity_projection: dict[str, Any] | None = None
    for request in manifest["requests"]:
        if not isinstance(request, dict) or not _is_sha256(request.get("requestId")):
            _fail("superseded TON request identity is malformed")
        request_id = str(request["requestId"])
        raw_path = _secure_child(
            evidence_root, "raw", f"{request_id}.json.raw", must_exist=True
        )
        receipt_path = _secure_child(
            evidence_root,
            "receipts",
            f"{request_id}.receipt.json",
            must_exist=True,
        )
        raw_artifact = {
            "body": _stable_read_bytes(
                raw_path, trusted_root=evidence_root, maximum_bytes=MAX_RAW_BODY_BYTES
            ),
            "bodyPath": str(raw_path),
            "receiptBytes": _stable_read_bytes(
                receipt_path,
                trusted_root=evidence_root,
                maximum_bytes=MAX_RECEIPT_BYTES,
            ),
            "receiptPath": str(receipt_path),
        }
        if request.get("purpose") == "candidate-probe":
            body, _receipt = _receipt_from_raw(
                request,
                raw_artifact,
                receipt_schema=SUPERSEDED_RAW_RECEIPT_SCHEMA,
            )
            _strict_candidate_payload_guard(
                request, _json_no_duplicate_keys(body, "superseded TON candidate")
            )
            candidate_count += 1
        elif request.get("purpose") == "identity-probe":
            if identity_projection is not None:
                _fail("superseded TON identity request is duplicated")
            identity_projection = _failed_identity_projection_from_raw(
                request, raw_artifact
            )
        else:
            _fail("superseded TON request purpose drifted")
    if candidate_count != 25 or identity_projection is None:
        _fail("superseded TON collection is not 25 candidates plus one identity")
    attempt = {
        "schemaVersion": SUPERSEDED_COLLECTION_SCHEMA,
        "status": "failed",
        "failurePhase": SUPERSEDED_COLLECTION_FAILURE_PHASE,
        "manifest": _file_ref(
            manifest_path,
            manifest_raw,
            manifestSha256=envelope["manifestSha256"],
        ),
        "evidenceRoot": str(evidence_root),
        "closedInventory": inventory,
        "collectionCompletedRequests": 26,
        "totalRequests": 26,
        "publishedArtifacts": {
            "report": False,
            "policyContract": False,
            "bundle": False,
        },
        "error": SUPERSEDED_COLLECTION_ERROR,
        "identityFailureProjection": identity_projection,
        "identityFailureProjectionSha256": _sha256_json(identity_projection),
        "artifactsAdopted": False,
    }
    return _validate_superseded_collection_attempt(attempt, production=production)


def _raw_artifacts_and_snapshot(
    root: Path, requests: Sequence[Mapping[str, Any]]
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    root = _reject_reparse_components(root, require_final=True)
    raw_root = _secure_child(root, "raw", must_exist=True)
    receipt_root = _secure_child(root, "receipts", must_exist=True)
    raw_chain = _capture_directory_chain(root, raw_root)
    receipt_chain = _capture_directory_chain(root, receipt_root)
    result: dict[str, dict[str, Any]] = {}
    files: list[dict[str, Any]] = []
    for request in requests:
        request_id = str(request["requestId"])
        raw_path = _secure_child(root, "raw", f"{request_id}.json.raw", must_exist=True)
        receipt_path = _secure_child(
            root, "receipts", f"{request_id}.receipt.json", must_exist=True
        )
        body, raw_identity = _stable_read_snapshot(
            raw_path, trusted_root=root, maximum_bytes=MAX_RAW_BODY_BYTES
        )
        receipt, receipt_identity = _stable_read_snapshot(
            receipt_path, trusted_root=root, maximum_bytes=MAX_RECEIPT_BYTES
        )
        result[request_id] = {
            "body": body, "bodyPath": str(raw_path),
            "receiptBytes": receipt, "receiptPath": str(receipt_path),
        }
        files.extend(
            [
                {"path": raw_path, "identity": raw_identity, "bytes": len(body), "sha256": _sha256_bytes(body)},
                {"path": receipt_path, "identity": receipt_identity, "bytes": len(receipt), "sha256": _sha256_bytes(receipt)},
            ]
        )
    return result, {
        "root": root, "rawChain": raw_chain, "receiptChain": receipt_chain,
        "files": tuple(files),
    }


def _recheck_raw_snapshot(root: Path, snapshot: Mapping[str, Any]) -> None:
    root = _reject_reparse_components(root, require_final=True)
    if snapshot.get("root") != root:
        _fail("raw snapshot root drifted")
    _recheck_directory_chain(root, snapshot["rawChain"])
    _recheck_directory_chain(root, snapshot["receiptChain"])
    for item in snapshot["files"]:
        raw, identity = _stable_read_snapshot(
            item["path"], trusted_root=root, maximum_bytes=item["bytes"]
        )
        if (
            identity != item["identity"]
            or len(raw) != item["bytes"]
            or _sha256_bytes(raw) != item["sha256"]
        ):
            _fail(f"raw/receipt file changed across verify: {item['path']}")


def _write_reviewed_outputs(
    root: Path,
    manifest_ref: Mapping[str, Any],
    report: Mapping[str, Any],
) -> dict[str, Any]:
    root = _reject_reparse_components(root, require_final=True)
    report_raw = _canonical_bytes(report)
    contract_value = _contract_envelope(report["policyContract"])
    contract_raw = _canonical_bytes(contract_value)
    report_path = _secure_child(root, "report.json")
    contract_path = _secure_child(root, "policy-contract.json")
    _publish_immutable(report_path, report_raw, trusted_root=root)
    _publish_immutable(contract_path, contract_raw, trusted_root=root)
    report_ref = _file_ref(
        report_path, report_raw,
        schemaVersion=REPORT_SCHEMA,
        policyContractSha256=report["policyContractSha256"],
    )
    contract_ref = _file_ref(
        contract_path, contract_raw,
        policyContractSha256=contract_value["policyContractSha256"],
    )
    bundle = _expected_bundle(manifest_ref, report_ref, contract_ref, report)
    bundle_value = _bundle_envelope(bundle)
    bundle_raw = _canonical_bytes(bundle_value)
    bundle_path = _secure_child(root, "bundle.json")
    _publish_immutable(bundle_path, bundle_raw, trusted_root=root)
    return {
        "manifest": copy.deepcopy(dict(manifest_ref)),
        "report": report_ref,
        "policyContract": contract_ref,
        "bundle": _file_ref(bundle_path, bundle_raw, bundleSha256=bundle_value["bundleSha256"]),
    }


def command_manifest(args: argparse.Namespace) -> dict[str, Any]:
    plan_path = _workspace_input(Path(args.plan))
    result_path = _workspace_input(Path(args.result))
    plan_raw, plan = _snapshot_json(plan_path, trusted_root=WORKSPACE_ROOT)
    result_raw, result = _snapshot_json(result_path, trusted_root=WORKSPACE_ROOT)
    plan_ref = _file_ref(
        plan_path, plan_raw, schemaVersion=plan.get("schemaVersion"),
        status=plan.get("status"), contractSha256=plan.get("contractSha256"),
    )
    result_ref = _file_ref(
        result_path, result_raw, schemaVersion=result.get("schemaVersion"),
        status=result.get("status"), contractSha256=result.get("contractSha256"),
        executionId=result.get("executionId"),
        historyIndexStateCommitted=result.get("historyIndexStateCommitted"),
        repairPlanSha256=result.get("repairPlanSha256"),
    )
    superseded = _snapshot_superseded_collection_attempt(
        _secure_child(
            EVIDENCE_AUTHORITY_ROOT,
            FROZEN_FAILED_COLLECTION["manifestFileName"],
            must_exist=True,
        ),
        _secure_child(
            EVIDENCE_AUTHORITY_ROOT,
            FROZEN_FAILED_COLLECTION["evidenceRootName"],
            must_exist=True,
        ),
        production=True,
    )
    manifest = build_collection_manifest_core(
        plan,
        result,
        plan_ref,
        result_ref,
        supersedes_collection_attempt=superseded,
    )
    envelope = _manifest_envelope(manifest)
    output = _authority_path(Path(args.output), must_exist=False)
    if output.name != RETRY_MANIFEST_FILE_NAME:
        _fail(f"retry01 manifest output must be named {RETRY_MANIFEST_FILE_NAME}")
    raw = _canonical_bytes(envelope)
    _publish_immutable(output, raw, trusted_root=EVIDENCE_AUTHORITY_ROOT)
    return _file_ref(
        output,
        raw,
        schemaVersion=MANIFEST_SCHEMA,
        manifestSha256=envelope["manifestSha256"],
        collectionAttemptId=manifest["collectionAttemptId"],
        policySha256=manifest["policy"]["policySha256"],
        counts=manifest["counts"],
    )


def command_collect(args: argparse.Namespace) -> dict[str, Any]:
    if not args.allow_network:
        _fail("collect requires the explicit --allow-network gate")
    go_reviewer = _validate_reviewer(
        args.independent_go_reviewer, "independent GO reviewer"
    )
    manifest_path = _authority_path(Path(args.manifest), must_exist=True)
    manifest_raw, envelope, manifest = _load_manifest(manifest_path)
    plan, result = _load_bound_inputs(manifest)
    validate_collection_manifest(manifest, plan, result)
    root = _retry_evidence_root(Path(args.evidence_root), must_exist=False)
    root = _ensure_secure_directory(root)
    artifacts: dict[str, dict[str, Any]] = {}
    for request in manifest["requests"]:
        artifacts[request["requestId"]] = _collect_one(
            root, request, independent_go_reviewer=go_reviewer
        )
    _inventory(root, manifest["requests"], final=False)
    # Full semantic replay happens after all raw bytes/receipts are frozen.
    for request in manifest["requests"]:
        if request["purpose"] == "candidate-probe":
            _candidate_from_raw(request, artifacts[request["requestId"]])
        else:
            _identity_from_raw(request, artifacts[request["requestId"]], manifest["gaps"])
    return {
        "status": "collected-review-required",
        "manifestSha256": envelope["manifestSha256"],
        "manifestFileSha256": _sha256_bytes(manifest_raw),
        "evidenceRoot": str(root),
        "rawArtifacts": 26,
        "receipts": 26,
        "networkReview": go_reviewer,
    }


def command_review(args: argparse.Namespace) -> dict[str, Any]:
    reviewer = _validate_reviewer(args.reviewer, "business-unavailable reviewer")
    reviewed_at = args.reviewed_at or datetime.now(timezone.utc).isoformat()
    manifest_path = _authority_path(Path(args.manifest), must_exist=True)
    manifest_raw, envelope, manifest = _load_manifest(manifest_path)
    plan, result = _load_bound_inputs(manifest)
    root = _retry_evidence_root(Path(args.evidence_root), must_exist=True)
    _inventory(root, manifest["requests"], final=False)
    raw_artifacts, snapshot = _raw_artifacts_and_snapshot(root, manifest["requests"])
    manifest_ref = _file_ref(
        manifest_path,
        manifest_raw,
        schemaVersion=MANIFEST_SCHEMA,
        manifestSha256=envelope["manifestSha256"],
        collectionAttemptId=manifest["collectionAttemptId"],
        policySha256=manifest["policy"]["policySha256"],
    )
    report = build_reviewed_report_core(
        manifest, plan, result, raw_artifacts,
        manifest_file_ref=manifest_ref,
        reviewer=reviewer,
        reviewed_at=reviewed_at,
    )
    outputs = _write_reviewed_outputs(root, manifest_ref, report)
    _inventory(root, manifest["requests"], final=True)
    _recheck_raw_snapshot(root, snapshot)
    return {
        "status": "reviewed",
        "reportSha256": outputs["report"]["sha256"],
        "policyContractSha256": report["policyContractSha256"],
        "bundleSha256": outputs["bundle"]["bundleSha256"],
        "counts": copy.deepcopy(report["counts"]),
    }


def command_verify(args: argparse.Namespace) -> dict[str, Any]:
    manifest_path = _authority_path(Path(args.manifest), must_exist=True)
    manifest_raw, envelope, manifest = _load_manifest(manifest_path)
    plan, result = _load_bound_inputs(manifest)
    root = _retry_evidence_root(Path(args.evidence_root), must_exist=True)
    _inventory(root, manifest["requests"], final=True)
    raw_artifacts, snapshot = _raw_artifacts_and_snapshot(root, manifest["requests"])
    report_path = _secure_child(root, "report.json", must_exist=True)
    contract_path = _secure_child(root, "policy-contract.json", must_exist=True)
    bundle_path = _secure_child(root, "bundle.json", must_exist=True)
    report_raw, report = _snapshot_json(report_path, trusted_root=root)
    contract_raw, contract_value = _snapshot_json(contract_path, trusted_root=root)
    bundle_raw, bundle_value = _snapshot_json(bundle_path, trusted_root=root)
    if (
        report_raw != _canonical_bytes(report)
        or contract_raw != _canonical_bytes(contract_value)
        or bundle_raw != _canonical_bytes(bundle_value)
    ):
        _fail("report/contract/bundle file bytes are not canonical JSON")
    manifest_ref = _file_ref(
        manifest_path,
        manifest_raw,
        schemaVersion=MANIFEST_SCHEMA,
        manifestSha256=envelope["manifestSha256"],
        collectionAttemptId=manifest["collectionAttemptId"],
        policySha256=manifest["policy"]["policySha256"],
    )
    validation = validate_reviewed_report(
        report, manifest, plan, result, raw_artifacts,
        manifest_file_ref=manifest_ref,
    )
    expected_contract = _contract_envelope(report["policyContract"])
    if contract_value != expected_contract:
        _fail("exported policy contract differs from replayed report")
    report_ref = _file_ref(
        report_path, report_raw, schemaVersion=REPORT_SCHEMA,
        policyContractSha256=report["policyContractSha256"],
    )
    contract_ref = _file_ref(
        contract_path, contract_raw,
        policyContractSha256=contract_value["policyContractSha256"],
    )
    expected_bundle = _bundle_envelope(
        _expected_bundle(manifest_ref, report_ref, contract_ref, report)
    )
    if bundle_value != expected_bundle:
        _fail("bundle differs from exact manifest/report/raw projection")
    _inventory(root, manifest["requests"], final=True)
    _recheck_raw_snapshot(root, snapshot)
    return {
        "status": "verified-offline",
        "manifestSha256": envelope["manifestSha256"],
        "reportSha256": validation["reportSha256"],
        "reportFileSha256": _sha256_bytes(report_raw),
        "policyContractSha256": validation["policyContractSha256"],
        "bundleSha256": expected_bundle["bundleSha256"],
        "counts": validation["counts"],
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build/replay exact v9 TON business-unavailable evidence"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    manifest = subparsers.add_parser("manifest", help="offline frozen-scope manifest")
    manifest.add_argument("--plan", required=True)
    manifest.add_argument("--result", required=True)
    manifest.add_argument("--output", required=True)
    manifest.set_defaults(handler=command_manifest)

    collect = subparsers.add_parser("collect", help="raw-first official HTTP collection")
    collect.add_argument("--manifest", required=True)
    collect.add_argument("--evidence-root", required=True)
    collect.add_argument("--allow-network", action="store_true")
    collect.add_argument("--independent-go-reviewer", required=True)
    collect.set_defaults(handler=command_collect)

    review = subparsers.add_parser("review", help="offline reviewed disposition publication")
    review.add_argument("--manifest", required=True)
    review.add_argument("--evidence-root", required=True)
    review.add_argument("--reviewer", required=True)
    review.add_argument("--reviewed-at")
    review.set_defaults(handler=command_review)

    verify = subparsers.add_parser("verify", help="strict offline replay and inventory check")
    verify.add_argument("--manifest", required=True)
    verify.add_argument("--evidence-root", required=True)
    verify.set_defaults(handler=command_verify)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        result = args.handler(args)
    except (OSError, TonBusinessUnavailableEvidenceError) as error:
        parser.exit(2, f"ERROR: {error}\n")
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
