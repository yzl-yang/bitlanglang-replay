"""Build and verify reviewed v9 repair-source override evidence.

This module is intentionally isolated from the history repair/publish pipeline.
It can produce a collection manifest from the frozen v8 repair plan/result,
collect official HTTP evidence only behind an explicit ``--allow-network``
gate, and replay every byte completely offline.  It never writes history,
market-cache, stage, bootstrap, formal, or publish artifacts.

The semantic validators in this file are pure: callers provide parsed frozen
inputs, exact neighbour rows, and raw artifact bytes.  Filesystem/network I/O
is confined to the CLI adapter at the bottom of the module.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import io
import json
import math
import os
import stat
import sys
import tempfile
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence


INTERVAL_MS = 60_000
MAX_BOUNDARY_RATIO = Decimal("0.01")
PRICE_FACTOR = Decimal("1")
MAX_RAW_BODY_BYTES = 2 * 1024 * 1024
FILE_ATTRIBUTE_REPARSE_POINT = 0x0400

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

POLICY_SCHEMA = "v9-repair-source-override-policy-v3"
MANIFEST_SCHEMA = "v9-repair-source-override-collection-manifest-v3"
MANIFEST_ENVELOPE_SCHEMA = "v9-repair-source-override-manifest-envelope-v3"
RAW_RECEIPT_SCHEMA = "v9-repair-source-override-http-raw-receipt-v3"
REPORT_SCHEMA = "v9-repair-source-override-evidence-report-v3"
REPORT_ENVELOPE_SCHEMA = "v9-repair-source-override-report-envelope-v3"
CONTRACT_SCHEMA = "v9-repair-source-override-contract-v3"
CONTRACT_ENVELOPE_SCHEMA = "v9-repair-source-override-contract-envelope-v3"
BUNDLE_SCHEMA = "v9-repair-source-override-evidence-bundle-v3"
BUNDLE_ENVELOPE_SCHEMA = "v9-repair-source-override-bundle-envelope-v3"
IDENTITY_BOUNDARY_SCHEMA = "v9-repair-source-override-identity-boundary-v1"
SUPERSEDED_COLLECTION_SCHEMA = (
    "v9-repair-source-override-superseded-collection-attempt-v2"
)
PREVIOUS_SUPERSEDED_COLLECTION_SCHEMA = (
    "v9-repair-source-override-superseded-collection-attempt-v1"
)
COLLECTION_ATTEMPT_SCHEMA = "v9-repair-source-override-collection-attempt-v2"
SUPERSEDED_COLLECTION_ERROR = "boundary-ratio-exceeds-hard-limit"
SUPERSEDED_COLLECTION_FAILURE_PHASE = "verified-report-build"
SUPERSEDED_COLLECTION_DISPOSITION = "unresolved-review-required"
SUPERSEDED_MANIFEST_ENVELOPE_SCHEMA = (
    "v9-repair-source-override-manifest-envelope-v2"
)
SUPERSEDED_RAW_RECEIPT_SCHEMA = (
    "v9-repair-source-override-http-raw-receipt-v2"
)
PREVIOUS_SUPERSEDED_COLLECTION_ERROR = (
    "bybit-spot-launch-time-field-unavailable"
)

FROZEN_PRODUCTION_V8_PLAN_SHA256 = (
    "6dfb6fa600e7e774aa721d55a9d6c5d12b7112d6cad9f9e4b9bf77cb51790c28"
)
FROZEN_BOOTSTRAP_DISCOVERY_SHA256 = (
    "47264a2d1a19d13695a425d863858ec31b654766ae60582e5bbf603c570a1a0d"
)
RETRY_MANIFEST_FILE_NAME = (
    "v9-repair-source-overrides-20260815-retry02.manifest.json"
)
RETRY_EVIDENCE_ROOT_NAME = "v9-repair-source-overrides-20260815-retry02"
FROZEN_PREVIOUS_FAILED_COLLECTION = {
    "manifestFileName": "v9-repair-source-overrides-20260815.manifest.json",
    "manifestSha256": "9eafc3c57297baa0055b4eb0dba5e3a5cc9ae044b8b823db441ca4a28e1dc8ba",
    "manifestBytes": 99_143,
    "manifestSemanticSha256": (
        "5e67c7b34a3a38c059a004de7ecfdab4e129ad4926d1ef0c8b2d3bfd1e0bf5ee"
    ),
    "evidenceRootName": "v9-repair-source-overrides-20260815",
    "rawFiles": 93,
    "receiptFiles": 93,
    "files": 186,
    "bytes": 2_022_131,
    "treeSha256": "7d8a21856ef10b37b6aef03495554fd33b1764fd3ed77529f107d78ba5cf749d",
    "failedRequestId": (
        "7a950f0aa03993488163cf12ec34e153fe1ddcf79c34aceabeb823f788cc2ece"
    ),
}
FROZEN_FAILED_COLLECTION = {
    "manifestFileName": (
        "v9-repair-source-overrides-20260815-retry01.manifest.json"
    ),
    "manifestSha256": (
        "08f5c58c7a864dac4076f4e20fcdbd2d2b50ce57d50ace4aafad1a4268c34d32"
    ),
    "manifestBytes": 102_932,
    "manifestSemanticSha256": (
        "3e55a52386a251161e91412e2613b63cc02bbc499ebe13702c41ccce81ac9095"
    ),
    "collectionAttemptId": (
        "09482d63408f34fa1d5b170131a5ea68f44976a3e9b1b8efc88ef066eb21abfb"
    ),
    "evidenceRootName": "v9-repair-source-overrides-20260815-retry01",
    "rawFiles": 93,
    "receiptFiles": 93,
    "files": 186,
    "bytes": 2_031_152,
    "treeSha256": (
        "85786d28c9ef6797d7980ca11eceb4c689bb79bbee25f6dd43558ae58ca62009"
    ),
}

FROZEN_REJECTED_OVERRIDE_RULES: tuple[dict[str, Any], ...] = (
    {
        "baseSymbol": "1INCH",
        "start": "2021-02-11T03:41:00+00:00",
        "end": "2021-02-11T05:00:00+00:00",
        "originalContractSource": "binance_spot",
        "originalAdapterSource": "binance_spot",
        "originalMarketSymbol": "1INCHUSDT",
        "replacementContractSource": "okx",
        "replacementAdapterSource": "okx",
        "replacementMarketSymbol": "1INCH-USDT-SWAP",
        "priceFactor": "1",
    },
    {
        "baseSymbol": "1INCH",
        "start": "2021-04-25T04:01:00+00:00",
        "end": "2021-04-25T08:45:00+00:00",
        "originalContractSource": "binance_spot",
        "originalAdapterSource": "binance_spot",
        "originalMarketSymbol": "1INCHUSDT",
        "replacementContractSource": "okx",
        "replacementAdapterSource": "okx",
        "replacementMarketSymbol": "1INCH-USDT-SWAP",
        "priceFactor": "1",
    },
    {
        "baseSymbol": "BNT",
        "start": "2021-08-13T02:00:00+00:00",
        "end": "2021-08-13T06:30:00+00:00",
        "originalContractSource": "binance_spot",
        "originalAdapterSource": "binance_spot",
        "originalMarketSymbol": "BNTUSDT",
        "replacementContractSource": "okx_spot",
        "replacementAdapterSource": "okx",
        "replacementMarketSymbol": "BNT-USDT",
        "priceFactor": "1",
    },
)

FROZEN_FAILED_BOUNDARY_PROJECTIONS: tuple[dict[str, Any], ...] = (
    {
        "overrideId": "ae5a9b7796efe6bd7a0a0889e13f9a06199a719f36de9c169b6a5f1622122a13",
        "baseSymbol": "1INCH",
        "originalGapId": "32a9b88700d5b0fbff1b3988072e7b93c11e0c94cf2e05b072a92e0cd9c06cf0",
        "start": "2021-02-11T03:41:00+00:00",
        "end": "2021-02-11T05:00:00+00:00",
        "rejectedRule": copy.deepcopy(FROZEN_REJECTED_OVERRIDE_RULES[0]),
        "side": "previous",
        "requestId": "b2cf7c5dfe6eaceec322136c01bb8896b649e9890204bc36bb0b37cdbf18768a",
        "canonicalUrl": (
            "https://www.okx.com/api/v5/market/history-candles"
            "?instId=1INCH-USDT-SWAP&bar=1m&before=1613014799999"
            "&after=1613014800001&limit=300"
        ),
        "original": {
            "timestampMs": 1_613_014_800_000,
            "open": "4.8009", "high": "4.8009", "low": "4.8009",
            "close": "4.8009", "volume": "0",
        },
        "replacement": {
            "timestampMs": 1_613_014_800_000,
            "open": "4.875", "high": "4.875", "low": "4.866",
            "close": "4.866", "volume": "9028",
        },
        "fieldRatios": {
            "open": "0.01543460601137286758732737611697806661251015434606",
            "high": "0.01543460601137286758732737611697806661251015434606",
            "low": "0.013559957507967256139473848653377491720302443291883",
            "close": "0.013559957507967256139473848653377491720302443291883",
        },
        "maximumRatio": (
            "0.01543460601137286758732737611697806661251015434606"
        ),
        "threshold": "0.01",
        "disposition": SUPERSEDED_COLLECTION_DISPOSITION,
    },
    {
        "overrideId": "053c63a4e877af9fd08e39f09abc207c8f9bab64b948f389ffb4489f62ede8f3",
        "baseSymbol": "1INCH",
        "originalGapId": "d2b1f78a30abef2793b457a0cec7ddc9f3a0650089f60046c0032b975be51b59",
        "start": "2021-04-25T04:01:00+00:00",
        "end": "2021-04-25T08:45:00+00:00",
        "rejectedRule": copy.deepcopy(FROZEN_REJECTED_OVERRIDE_RULES[1]),
        "side": "following",
        "requestId": "32c57668c64900db58f71ad252e976bc02ea5571e282db9eadef7dd4db409403",
        "canonicalUrl": (
            "https://www.okx.com/api/v5/market/history-candles"
            "?instId=1INCH-USDT-SWAP&bar=1m&before=1619340299999"
            "&after=1619340300001&limit=300"
        ),
        "original": {
            "timestampMs": 1_619_340_300_000,
            "open": "3.8925", "high": "3.9617", "low": "3.8925",
            "close": "3.9593", "volume": "14882.53",
        },
        "replacement": {
            "timestampMs": 1_619_340_300_000,
            "open": "3.9366", "high": "3.9673", "low": "3.9346",
            "close": "3.9673", "volume": "19819",
        },
        "fieldRatios": {
            "open": "0.011329479768786127167630057803468208092485549132948",
            "high": "0.0014135345937350127470530327889542368175278289623142",
            "low": "0.010815671162491971740526653821451509312780989081567",
            "close": "0.0020205591897557649079382719167529613820624857929432",
        },
        "maximumRatio": (
            "0.011329479768786127167630057803468208092485549132948"
        ),
        "threshold": "0.01",
        "disposition": SUPERSEDED_COLLECTION_DISPOSITION,
    },
    {
        "overrideId": "761a86639c327d927b720e7af58a4ba9eb41f338af6409957849197fdeecd5f3",
        "baseSymbol": "BNT",
        "originalGapId": "08d7088c46f0be311dbe4ed34bc3109914e0621b158efd73e73d6973c40b7cf6",
        "start": "2021-08-13T02:00:00+00:00",
        "end": "2021-08-13T06:30:00+00:00",
        "rejectedRule": copy.deepcopy(FROZEN_REJECTED_OVERRIDE_RULES[2]),
        "side": "following",
        "requestId": "9ea08941f31d2ddb0f97b8610cf7ff53290ead37f2699b35bcbc4c4dd5eeea37",
        "canonicalUrl": (
            "https://www.okx.com/api/v5/market/history-candles"
            "?instId=BNT-USDT&bar=1m&before=1628836199999"
            "&after=1628836200001&limit=300"
        ),
        "original": {
            "timestampMs": 1_628_836_200_000,
            "open": "4.0207", "high": "4.0348", "low": "4.0047",
            "close": "4.0348", "volume": "941.29",
        },
        "replacement": {
            "timestampMs": 1_628_836_200_000,
            "open": "4.0659", "high": "4.072", "low": "4.0632",
            "close": "4.066", "volume": "637.977405",
        },
        "fieldRatios": {
            "open": "0.011241823563061158504737980948591041360957047280324",
            "high": "0.0092197878457420442153266580747496778031129176167344",
            "low": "0.014607835792943291632332009888381152146228181886284",
            "close": "0.0077327252899771983741449390304352136413205115495192",
        },
        "maximumRatio": (
            "0.014607835792943291632332009888381152146228181886284"
        ),
        "threshold": "0.01",
        "disposition": SUPERSEDED_COLLECTION_DISPOSITION,
    },
)


class V9OverrideEvidenceError(ValueError):
    """Fail-closed source-override evidence error."""


def _fail(message: str) -> None:
    raise V9OverrideEvidenceError(message)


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


def _parse_iso_ms(value: Any) -> int:
    if not isinstance(value, str):
        _fail("timestamp must be an ISO string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise V9OverrideEvidenceError(f"invalid ISO timestamp: {value!r}") from error
    if parsed.tzinfo is None:
        _fail("timestamp must include a timezone")
    result = int(parsed.timestamp() * 1000)
    if result % INTERVAL_MS:
        _fail("timestamp must be minute-aligned")
    return result


def _decimal(value: Any, label: str, *, positive: bool = False) -> Decimal:
    if isinstance(value, bool):
        _fail(f"{label} is not numeric")
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise V9OverrideEvidenceError(f"{label} is not decimal") from error
    if not parsed.is_finite() or (positive and parsed <= 0):
        _fail(f"{label} is outside the allowed decimal domain")
    return parsed


def _decimal_text(value: Any, label: str, *, positive: bool = False) -> str:
    parsed = _decimal(value, label, positive=positive)
    if parsed == 0:
        return "0"
    rendered = format(parsed, "f")
    if "." in rendered:
        rendered = rendered.rstrip("0").rstrip(".")
    return rendered


def _json_no_duplicate_keys(raw: bytes, label: str) -> Any:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise V9OverrideEvidenceError(f"{label} is not UTF-8 JSON") from error

    def reject_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                _fail(f"{label} contains duplicate JSON key {key!r}")
            result[key] = value
        return result

    try:
        return json.loads(text, object_pairs_hook=reject_duplicates)
    except json.JSONDecodeError as error:
        raise V9OverrideEvidenceError(f"{label} is invalid JSON: {error}") from error


def _content_media_type(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    return value.split(";", 1)[0].strip().lower()


def _rule(
    base: str,
    start: str,
    end: str,
    *,
    original_contract_source: str,
    original_adapter_source: str,
    original_symbol: str,
    replacement_contract_source: str,
    replacement_adapter_source: str,
    replacement_symbol: str,
) -> dict[str, Any]:
    return {
        "baseSymbol": base,
        "start": start,
        "end": end,
        "originalContractSource": original_contract_source,
        "originalAdapterSource": original_adapter_source,
        "originalMarketSymbol": original_symbol,
        "replacementContractSource": replacement_contract_source,
        "replacementAdapterSource": replacement_adapter_source,
        "replacementMarketSymbol": replacement_symbol,
        "priceFactor": "1",
    }


def _same_contract_rules(
    base: str,
    ranges: Sequence[tuple[str, str]],
    *,
    original: tuple[str, str, str],
    replacement: tuple[str, str, str],
) -> list[dict[str, Any]]:
    return [
        _rule(
            base,
            start,
            end,
            original_contract_source=original[0],
            original_adapter_source=original[1],
            original_symbol=original[2],
            replacement_contract_source=replacement[0],
            replacement_adapter_source=replacement[1],
            replacement_symbol=replacement[2],
        )
        for start, end in ranges
    ]


DEFAULT_OVERRIDE_RULES: tuple[dict[str, Any], ...] = tuple(
    _same_contract_rules(
        "BSV",
        (
            ("2022-01-24T17:00:00+00:00", "2022-01-24T17:01:00+00:00"),
            ("2022-10-26T03:01:00+00:00", "2022-10-26T03:02:00+00:00"),
            ("2023-06-22T22:17:00+00:00", "2023-06-22T22:19:00+00:00"),
            ("2023-07-31T16:00:00+00:00", "2023-08-20T16:00:00+00:00"),
        ),
        original=("okx_spot", "okx", "BSV-USDT"),
        replacement=("bybit", "bybit", "BSVUSDT"),
    )
    + _same_contract_rules(
        "USTC",
        (("2022-10-26T03:01:00+00:00", "2022-10-26T03:02:00+00:00"),),
        original=("okx_spot", "okx", "USTC-USDT"),
        replacement=("bybit_spot", "bybit_spot", "USTCUSDT"),
    )
    + _same_contract_rules(
        "1INCH",
        (
            ("2021-03-06T02:00:00+00:00", "2021-03-06T03:30:00+00:00"),
            ("2021-04-20T02:00:00+00:00", "2021-04-20T04:30:00+00:00"),
            ("2021-08-13T02:00:00+00:00", "2021-08-13T06:30:00+00:00"),
            ("2021-09-29T07:00:00+00:00", "2021-09-29T09:00:00+00:00"),
            ("2023-03-24T12:40:00+00:00", "2023-03-24T14:00:00+00:00"),
        ),
        original=("binance_spot", "binance_spot", "1INCHUSDT"),
        replacement=("okx", "okx", "1INCH-USDT-SWAP"),
    )
    + _same_contract_rules(
        "BNT",
        (
            ("2021-02-11T03:41:00+00:00", "2021-02-11T05:00:00+00:00"),
            ("2021-03-06T02:00:00+00:00", "2021-03-06T03:30:00+00:00"),
            ("2021-04-20T02:00:00+00:00", "2021-04-20T04:30:00+00:00"),
            ("2021-04-25T04:01:00+00:00", "2021-04-25T08:45:00+00:00"),
            ("2021-09-29T07:00:00+00:00", "2021-09-29T09:00:00+00:00"),
            ("2023-03-24T12:40:00+00:00", "2023-03-24T14:00:00+00:00"),
        ),
        original=("binance_spot", "binance_spot", "BNTUSDT"),
        replacement=("okx_spot", "okx", "BNT-USDT"),
    )
    + _same_contract_rules(
        "ANT",
        (("2023-03-24T12:40:00+00:00", "2023-03-24T14:00:00+00:00"),),
        original=("binance_spot", "binance_spot", "ANTUSDT"),
        replacement=("bybit", "bybit", "ANTUSDT"),
    )
)


DEFAULT_IDENTITY_BOUNDARIES: tuple[dict[str, Any], ...] = (
    {
        "schemaVersion": IDENTITY_BOUNDARY_SCHEMA,
        "baseSymbol": "USTC",
        "replacementContractSource": "bybit_spot",
        "replacementAdapterSource": "bybit_spot",
        "replacementMarketSymbol": "USTCUSDT",
        "boundary": "2022-05-29T04:00:00+00:00",
        "boundaryMs": 1_653_796_800_000,
        "identityBoundarySource": (
            "bootstrap-discovery-requested-start-source-segment-and-rare-research"
        ),
        "discoveryFirstSourceSegment": {
            "source": "okx_spot",
            "marketSymbol": "USTC-USDT",
            "start": "2022-05-29T04:00:00+00:00",
        },
        "researchEvidence": {
            "path": "validation/reports/rare_symbol_source_research.json",
            "sha256": (
                "e7408cf4fcea25486a797d2a482befe035431242b0850f707b6ce9d37cccb538"
            ),
            "bytes": 21_204,
            "symbolRecordSha256": (
                "ff252ce69c396e40a71ccb2825c3249fa9c9c10d2a2daf1c589e9f885338e0e6"
            ),
        },
        "identitySource": {
            "source": "bybit_spot",
            "marketSymbol": "USTCUSDT",
            "expectedStatus": "Trading",
            "identityUrl": (
                "https://api.bybit.com/v5/market/instruments-info"
                "?category=spot&symbol=USTCUSDT"
            ),
            "finding": (
                "Bybit metadata returns category spot, symbol USTCUSDT, "
                "baseCoin USTC and quoteCoin USDT."
            ),
        },
    },
)


def canonical_policy(
    rules: Sequence[Mapping[str, Any]] = DEFAULT_OVERRIDE_RULES,
    identity_boundaries: Sequence[Mapping[str, Any]] = DEFAULT_IDENTITY_BOUNDARIES,
) -> dict[str, Any]:
    normalized: list[dict[str, Any]] = []
    seen: set[tuple[str, int, int]] = set()
    for raw in rules:
        if set(raw) != {
            "baseSymbol",
            "start",
            "end",
            "originalContractSource",
            "originalAdapterSource",
            "originalMarketSymbol",
            "replacementContractSource",
            "replacementAdapterSource",
            "replacementMarketSymbol",
            "priceFactor",
        }:
            _fail("override policy rule fields are not exact")
        item = copy.deepcopy(dict(raw))
        base = str(item["baseSymbol"]).upper()
        start = _parse_iso_ms(item["start"])
        end = _parse_iso_ms(item["end"])
        if not base or end <= start:
            _fail("override policy contains invalid bounds")
        if item["start"] != _iso_ms(start) or item["end"] != _iso_ms(end):
            _fail("override policy timestamp is not canonical")
        if _decimal_text(item["priceFactor"], "policy price factor", positive=True) != "1":
            _fail("reviewed source overrides require exact factor 1")
        key = (base, start, end)
        if key in seen:
            _fail("override policy contains a duplicate range")
        seen.add(key)
        item["baseSymbol"] = base
        normalized.append(item)
    normalized.sort(key=lambda row: (row["baseSymbol"], row["start"], row["end"]))
    normalized_boundaries = [copy.deepcopy(dict(item)) for item in identity_boundaries]
    if normalized_boundaries != [copy.deepcopy(DEFAULT_IDENTITY_BOUNDARIES[0])]:
        _fail("override identity-boundary policy is not the exact frozen USTC rule")
    policy = {
        "schemaVersion": POLICY_SCHEMA,
        "priceFactor": "1",
        "maximumBoundaryRatio": "0.01",
        "identityBoundaries": normalized_boundaries,
        "rules": normalized,
    }
    policy["policySha256"] = _sha256_json(policy)
    return policy


DEFAULT_POLICY = canonical_policy()
DEFAULT_POLICY_SHA256 = "e94cccf9d70c2e4f3f9701fb837021af70eed01639487a3336134e8b5f563a63"
DEFAULT_POLICY_CANONICAL_BYTES = _canonical_bytes(DEFAULT_POLICY)
_DEFAULT_POLICY_PAYLOAD = {
    key: copy.deepcopy(value)
    for key, value in DEFAULT_POLICY.items()
    if key != "policySha256"
}
if (
    DEFAULT_POLICY["policySha256"] != DEFAULT_POLICY_SHA256
    or _sha256_json(_DEFAULT_POLICY_PAYLOAD) != DEFAULT_POLICY_SHA256
):
    raise RuntimeError("compiled v9 override policy SHA drifted")


def _adapter_for_contract(contract_source: str) -> str:
    return "okx" if contract_source == "okx_spot" else contract_source


def canonical_history_url(
    source: str, symbol: str, start_ms: int, end_inclusive_ms: int
) -> str:
    if (
        start_ms < 0
        or end_inclusive_ms < start_ms
        or start_ms % INTERVAL_MS
        or end_inclusive_ms % INTERVAL_MS
    ):
        _fail("canonical history URL bounds are invalid")
    if source == "okx":
        return (
            "https://www.okx.com/api/v5/market/history-candles"
            f"?instId={symbol}&bar=1m&before={max(0, start_ms - 1)}"
            f"&after={end_inclusive_ms + 1}&limit=300"
        )
    if source == "bybit":
        return (
            "https://api.bybit.com/v5/market/kline?category=linear"
            f"&symbol={symbol}&interval=1&start={start_ms}"
            f"&end={end_inclusive_ms}&limit=1000"
        )
    if source == "bybit_spot":
        return (
            "https://api.bybit.com/v5/market/kline?category=spot"
            f"&symbol={symbol}&interval=1&start={start_ms}"
            f"&end={end_inclusive_ms}&limit=1000"
        )
    _fail(f"unsupported replacement adapter: {source!r}")


def canonical_identity_url(contract_source: str, symbol: str) -> str:
    if contract_source == "okx":
        return (
            "https://www.okx.com/api/v5/public/instruments"
            f"?instType=SWAP&instId={symbol}"
        )
    if contract_source == "okx_spot":
        return (
            "https://www.okx.com/api/v5/public/instruments"
            f"?instType=SPOT&instId={symbol}"
        )
    if contract_source == "bybit":
        return (
            "https://api.bybit.com/v5/market/instruments-info"
            f"?category=linear&symbol={symbol}"
        )
    if contract_source == "bybit_spot":
        return (
            "https://api.bybit.com/v5/market/instruments-info"
            f"?category=spot&symbol={symbol}"
        )
    _fail(f"unsupported replacement contract source: {contract_source!r}")


def _request(core: dict[str, Any]) -> dict[str, Any]:
    result = copy.deepcopy(core)
    result["requestId"] = _sha256_json(result)
    return result


def _identity_request(rule: Mapping[str, Any], override_ids: list[str]) -> dict[str, Any]:
    contract_source = str(rule["replacementContractSource"])
    adapter = str(rule["replacementAdapterSource"])
    symbol = str(rule["replacementMarketSymbol"])
    return _request(
        {
            "kind": "identity",
            "contractSource": contract_source,
            "source": adapter,
            "marketSymbol": symbol,
            "canonicalUrl": canonical_identity_url(contract_source, symbol),
            "ownerOverrideIds": sorted(override_ids),
        }
    )


def _candle_request(
    *,
    kind: str,
    override_id: str,
    contract_source: str,
    source: str,
    symbol: str,
    page_index: int,
    start_ms: int,
    end_inclusive_ms: int,
) -> dict[str, Any]:
    return _request(
        {
            "kind": kind,
            "ownerOverrideId": override_id,
            "pageIndex": page_index,
            "contractSource": contract_source,
            "source": source,
            "marketSymbol": symbol,
            "interval": "1m",
            "startMs": start_ms,
            "endInclusiveMs": end_inclusive_ms,
            "endExclusiveMs": end_inclusive_ms + INTERVAL_MS,
            "canonicalUrl": canonical_history_url(
                source, symbol, start_ms, end_inclusive_ms
            ),
        }
    )


def _normalize_history_row(row: Any, label: str) -> dict[str, Any]:
    if not isinstance(row, dict) or set(row) != {
        "time",
        "open",
        "high",
        "low",
        "close",
        "volume",
    }:
        _fail(f"{label} history row fields are not exact")
    try:
        timestamp_seconds = int(row["time"])
    except (TypeError, ValueError) as error:
        raise V9OverrideEvidenceError(f"{label} history timestamp is invalid") from error
    if isinstance(row["time"], bool) or timestamp_seconds < 0:
        _fail(f"{label} history timestamp is invalid")
    timestamp_ms = timestamp_seconds * 1000
    if timestamp_ms % INTERVAL_MS:
        _fail(f"{label} history timestamp is not minute aligned")
    normalized = {
        "timestampMs": timestamp_ms,
        "open": _decimal_text(row["open"], f"{label} open", positive=True),
        "high": _decimal_text(row["high"], f"{label} high", positive=True),
        "low": _decimal_text(row["low"], f"{label} low", positive=True),
        "close": _decimal_text(row["close"], f"{label} close", positive=True),
        "volume": _decimal_text(row["volume"], f"{label} volume"),
    }
    if _decimal(normalized["volume"], f"{label} volume") < 0:
        _fail(f"{label} history volume is negative")
    _validate_ohlc(normalized, label)
    return normalized


def _validate_ohlc(row: Mapping[str, Any], label: str) -> None:
    open_value = _decimal(row["open"], f"{label} open", positive=True)
    high = _decimal(row["high"], f"{label} high", positive=True)
    low = _decimal(row["low"], f"{label} low", positive=True)
    close = _decimal(row["close"], f"{label} close", positive=True)
    if high < max(open_value, low, close) or low > min(open_value, high, close):
        _fail(f"{label} OHLC bounds are inconsistent")


def _validate_frozen_inputs(
    plan: Any,
    result: Any,
    plan_ref: Mapping[str, Any],
    result_ref: Mapping[str, Any],
    *,
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> None:
    if not isinstance(plan, dict) or not isinstance(result, dict):
        _fail("frozen v8 plan/result must be objects")
    for label, obj, ref, expected in (
        ("plan", plan, plan_ref, expected_plan),
        ("result", result, result_ref, expected_result),
    ):
        if set(ref) != {
            "path",
            "sha256",
            "bytes",
            "schemaVersion",
            "status",
            "contractSha256",
            *( ["executionId", "historyIndexStateCommitted", "repairPlanSha256"] if label == "result" else [] ),
        }:
            _fail(f"frozen v8 {label} binding fields are not exact")
        if (
            obj.get("schemaVersion") != expected["schemaVersion"]
            or obj.get("status") != expected["status"]
            or ref.get("schemaVersion") != expected["schemaVersion"]
            or ref.get("status") != expected["status"]
            or ref.get("sha256") != expected["sha256"]
            or ref.get("bytes") != expected["bytes"]
            or ref.get("contractSha256") != expected["contractSha256"]
            or obj.get("contractSha256") != expected["contractSha256"]
            or not isinstance(ref.get("path"), str)
            or not Path(str(ref["path"])).is_absolute()
        ):
            _fail(f"frozen v8 {label} binding drifted")
    contract = plan.get("contract")
    if not isinstance(contract, dict) or _sha256_json(contract) != plan["contractSha256"]:
        _fail("frozen v8 plan contract hash is not a canonical semantic binding")
    if (
        result.get("repairPlanSha256") != plan_ref["sha256"]
        or result.get("contractSha256") != plan.get("contractSha256")
        or result.get("executionId") != expected_result["executionId"]
        or result.get("historyIndexStateCommitted") is not False
        or ref_value(result_ref, "repairPlanSha256") != plan_ref["sha256"]
        or ref_value(result_ref, "executionId") != expected_result["executionId"]
        or ref_value(result_ref, "historyIndexStateCommitted") is not False
    ):
        _fail("frozen v8 incomplete result linkage/status drifted")


def ref_value(value: Mapping[str, Any], key: str) -> Any:
    return value.get(key)


def _history_binding_map(plan: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    contract = plan.get("contract")
    bindings = contract.get("bindings") if isinstance(contract, dict) else None
    histories = bindings.get("histories") if isinstance(bindings, dict) else None
    if not isinstance(histories, list):
        _fail("frozen v8 plan has no bound histories")
    result: dict[str, dict[str, Any]] = {}
    for raw in histories:
        if not isinstance(raw, dict):
            _fail("frozen v8 history binding is malformed")
        base = str(raw.get("baseSymbol") or "").upper()
        if base in result or not base:
            _fail("frozen v8 history binding bases are invalid")
        if (
            not isinstance(raw.get("path"), str)
            or not Path(str(raw["path"])).is_absolute()
            or not _is_sha256(raw.get("sha256"))
            or type(raw.get("bytes")) is not int
            or int(raw["bytes"]) <= 0
            or type(raw.get("count")) is not int
            or int(raw["count"]) <= 0
        ):
            _fail(f"frozen v8 history binding is invalid: {base}")
        result[base] = copy.deepcopy(raw)
    return result


def _event_minutes_by_base(plan: Mapping[str, Any]) -> dict[str, list[int]]:
    audits = plan.get("contract", {}).get("frameAudits")
    if not isinstance(audits, list):
        _fail("frozen v8 plan frame audits are missing")
    result: dict[str, list[int]] = {}
    for audit in audits:
        if not isinstance(audit, dict):
            _fail("frozen v8 frame audit is malformed")
        base = str(audit.get("baseSymbol") or "").upper()
        raw_events = audit.get("requiredEventMinutes")
        if not base or base in result or not isinstance(raw_events, list):
            _fail("frozen v8 frame audit event projection is malformed")
        events = sorted(_parse_iso_ms(value) for value in raw_events)
        if len(events) != len(set(events)):
            _fail(f"required event minutes are duplicated: {base}")
        result[base] = events
    return result


def _owner_for_rule(
    plan: Mapping[str, Any], rule: Mapping[str, Any]
) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
    contract = plan["contract"]
    base = str(rule["baseSymbol"])
    start = _parse_iso_ms(rule["start"])
    end = _parse_iso_ms(rule["end"])
    gaps = [
        item
        for item in contract.get("actionableGaps", [])
        if isinstance(item, dict)
        and item.get("baseSymbol") == base
        and item.get("startMs") == start
        and item.get("endExclusiveMs") == end
    ]
    if len(gaps) != 1:
        _fail(f"override rule is not one exact actionable v8 gap: {base}/{rule['start']}")
    gap = gaps[0]
    pieces = [
        item
        for item in contract.get("sourcePieces", [])
        if isinstance(item, dict)
        and item.get("gapId") == gap.get("gapId")
        and item.get("baseSymbol") == base
        and item.get("startMs") == start
        and item.get("endExclusiveMs") == end
    ]
    if len(pieces) != 1:
        _fail(f"override rule is not one exact original source piece: {base}/{rule['start']}")
    piece = pieces[0]
    if (
        piece.get("contractSource") != rule["originalContractSource"]
        or piece.get("source") != rule["originalAdapterSource"]
        or piece.get("marketSymbol") != rule["originalMarketSymbol"]
        or _decimal_text(piece.get("priceFactor"), "original price factor", positive=True)
        != "1"
        or gap.get("kind") != "internal"
        or piece.get("gapKind") != "internal"
    ):
        _fail(f"override original owner/source drifted: {base}/{rule['start']}")
    jobs = [
        copy.deepcopy(item)
        for item in contract.get("jobs", [])
        if isinstance(item, dict)
        and item.get("sourcePieceId") == piece.get("sourcePieceId")
    ]
    jobs.sort(key=lambda item: int(item.get("pageIndex", -1)))
    if not jobs or [item.get("pageIndex") for item in jobs] != list(range(len(jobs))):
        _fail(f"override original jobs are not a canonical owner partition: {base}")
    cursor = start
    for job in jobs:
        if (
            job.get("baseSymbol") != base
            or job.get("gapId") != gap.get("gapId")
            or job.get("start") != cursor
            or type(job.get("endExclusive")) is not int
            or int(job["endExclusive"]) <= cursor
            or int(job["endExclusive"]) > end
            or not _is_sha256(job.get("jobId"))
        ):
            _fail(f"override original job owner/range drifted: {base}")
        cursor = int(job["endExclusive"])
    if cursor != end:
        _fail(f"override original jobs do not cover the source piece: {base}")
    return copy.deepcopy(gap), copy.deepcopy(piece), jobs


def _normalized_neighbour_map(
    history_neighbours: Mapping[str, Mapping[int, Any]],
    base: str,
    required_timestamps: Iterable[int],
) -> dict[int, dict[str, Any]]:
    source = history_neighbours.get(base)
    if not isinstance(source, Mapping):
        _fail(f"bound history neighbours are missing: {base}")
    result: dict[int, dict[str, Any]] = {}
    for timestamp in sorted(set(required_timestamps)):
        row = source.get(timestamp)
        if row is None:
            _fail(f"bound history neighbour is missing: {base}/{_iso_ms(timestamp)}")
        normalized = _normalize_history_row(row, f"{base} boundary")
        if normalized["timestampMs"] != timestamp:
            _fail(f"bound history neighbour timestamp drifted: {base}")
        result[timestamp] = normalized
    return result


def _validate_identity_boundaries(
    value: Any,
) -> list[dict[str, Any]]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        _fail("identity-boundary authorities are malformed")
    boundaries = [copy.deepcopy(dict(item)) for item in value if isinstance(item, Mapping)]
    if len(boundaries) != len(value) or len(boundaries) != 1:
        _fail("identity-boundary authority must contain only the frozen USTC rule")
    item = boundaries[0]
    expected_keys = {
        "schemaVersion", "baseSymbol", "replacementContractSource",
        "replacementAdapterSource", "replacementMarketSymbol", "boundary",
        "boundaryMs", "identityBoundarySource", "discoveryPlan",
        "discoveryRequestedStart", "discoveryActionSourceSegment",
        "discoveryFrameSourceSegment", "researchEvidence", "identitySource",
    }
    if set(item) != expected_keys:
        _fail("USTC identity-boundary authority fields are not exact")
    policy = DEFAULT_IDENTITY_BOUNDARIES[0]
    for key in (
        "schemaVersion", "baseSymbol", "replacementContractSource",
        "replacementAdapterSource", "replacementMarketSymbol", "boundary",
        "boundaryMs", "identityBoundarySource",
    ):
        if item.get(key) != policy[key]:
            _fail(f"USTC identity-boundary {key} drifted")
    if item.get("discoveryRequestedStart") != policy["boundary"]:
        _fail("USTC discovery requestedStart lost the frozen identity boundary")
    for label in ("discoveryActionSourceSegment", "discoveryFrameSourceSegment"):
        segment = item.get(label)
        expected_segment = policy["discoveryFirstSourceSegment"]
        if (
            not isinstance(segment, dict)
            or set(segment) != {
                "source", "marketSymbol", "priceFactor", "start", "end",
                "archivePreferred",
            }
            or segment.get("source") != expected_segment["source"]
            or segment.get("marketSymbol") != expected_segment["marketSymbol"]
            or segment.get("start") != expected_segment["start"]
            or segment.get("priceFactor") != 1.0
            or not isinstance(segment.get("end"), str)
            or segment.get("archivePreferred") is not True
        ):
            _fail(f"USTC {label} no longer proves the identity boundary")
    if item["discoveryActionSourceSegment"] != item["discoveryFrameSourceSegment"]:
        _fail("USTC action/frame source-segment boundary projections differ")
    discovery = item.get("discoveryPlan")
    if (
        not isinstance(discovery, dict)
        or set(discovery) != {"path", "sha256", "bytes"}
        or not Path(str(discovery.get("path") or "")).is_absolute()
        or not _is_sha256(discovery.get("sha256"))
        or isinstance(discovery.get("bytes"), bool)
        or not isinstance(discovery.get("bytes"), int)
        or int(discovery["bytes"]) <= 0
    ):
        _fail("USTC identity-boundary discovery binding is malformed")
    research = item.get("researchEvidence")
    policy_research = policy["researchEvidence"]
    if (
        not isinstance(research, dict)
        or set(research) != {"path", "sha256", "bytes", "symbolRecordSha256"}
        or not Path(str(research.get("path") or "")).is_absolute()
        or not str(research["path"]).replace("\\", "/").endswith(
            "/" + policy_research["path"]
        )
        or research.get("sha256") != policy_research["sha256"]
        or research.get("bytes") != policy_research["bytes"]
        or research.get("symbolRecordSha256")
        != policy_research["symbolRecordSha256"]
    ):
        _fail("USTC identity-boundary research binding drifted")
    identity = item.get("identitySource")
    policy_identity = policy["identitySource"]
    if (
        not isinstance(identity, dict)
        or set(identity) != {
            "source", "marketSymbol", "identityUrl", "finding",
            "expectedStatus", "firstRealCandle", "startBoundary",
        }
        or any(identity.get(key) != policy_identity[key] for key in policy_identity)
        or identity.get("firstRealCandle") != policy["boundary"]
        or identity.get("startBoundary") != "asset-identity-not-before"
    ):
        _fail("USTC identity source projection drifted")
    return boundaries


def _validate_previous_superseded_collection_attempt(
    value: Any,
    *,
    production: bool,
) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        _fail("previous superseded collection attempt is missing")
    item = copy.deepcopy(dict(value))
    if set(item) != {
        "schemaVersion", "status", "manifest", "evidenceRoot",
        "closedInventory", "error", "failedRequestId", "artifactsAdopted",
    }:
        _fail("previous superseded collection attempt fields are not exact")
    manifest = item.get("manifest")
    inventory = item.get("closedInventory")
    if (
        item.get("schemaVersion") != PREVIOUS_SUPERSEDED_COLLECTION_SCHEMA
        or item.get("status") != "failed"
        or item.get("error") != PREVIOUS_SUPERSEDED_COLLECTION_ERROR
        or item.get("artifactsAdopted") is not False
        or not _is_sha256(item.get("failedRequestId"))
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
        or set(inventory) != {
            "rawFiles", "receiptFiles", "files", "bytes", "treeSha256"
        }
        or inventory.get("rawFiles") != 93
        or inventory.get("receiptFiles") != 93
        or inventory.get("files") != 186
        or type(inventory.get("bytes")) is not int
        or int(inventory["bytes"]) <= 0
        or not _is_sha256(inventory.get("treeSha256"))
    ):
        _fail("previous superseded collection attempt is malformed")
    if production:
        expected = FROZEN_PREVIOUS_FAILED_COLLECTION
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
            or any(inventory[key] != expected[key] for key in (
                "rawFiles", "receiptFiles", "files", "bytes", "treeSha256"
            ))
            or item["failedRequestId"] != expected["failedRequestId"]
        ):
            _fail("embedded retry00 collection audit drifted")
    return item


def _validate_failed_boundary_projection(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        _fail("failed boundary projection is missing")
    item = copy.deepcopy(dict(value))
    if set(item) != {
        "overrideId", "baseSymbol", "originalGapId", "start", "end", "side",
        "rejectedRule", "requestId", "canonicalUrl", "original", "replacement",
        "fieldRatios", "maximumRatio", "threshold", "disposition",
    }:
        _fail("failed boundary projection fields are not exact")
    if (
        not _is_sha256(item.get("overrideId"))
        or not _is_sha256(item.get("originalGapId"))
        or not _is_sha256(item.get("requestId"))
        or not isinstance(item.get("baseSymbol"), str)
        or not item["baseSymbol"]
        or item.get("side") not in {"previous", "following"}
        or not isinstance(item.get("canonicalUrl"), str)
        or not item["canonicalUrl"].startswith("https://")
        or item.get("threshold") != "0.01"
        or item.get("disposition") != SUPERSEDED_COLLECTION_DISPOSITION
        or _parse_iso_ms(item.get("end")) <= _parse_iso_ms(item.get("start"))
    ):
        _fail("failed boundary projection identity is malformed")
    rejected_rule = item.get("rejectedRule")
    if (
        not isinstance(rejected_rule, dict)
        or set(rejected_rule) != {
            "baseSymbol", "start", "end", "originalContractSource",
            "originalAdapterSource", "originalMarketSymbol",
            "replacementContractSource", "replacementAdapterSource",
            "replacementMarketSymbol", "priceFactor",
        }
        or rejected_rule.get("baseSymbol") != item["baseSymbol"]
        or rejected_rule.get("start") != item["start"]
        or rejected_rule.get("end") != item["end"]
        or rejected_rule.get("priceFactor") != "1"
    ):
        _fail("failed boundary rejected-rule projection drifted")
    original = item.get("original")
    replacement = item.get("replacement")
    row_keys = {"timestampMs", "open", "high", "low", "close", "volume"}
    if (
        not isinstance(original, dict)
        or set(original) != row_keys
        or not isinstance(replacement, dict)
        or set(replacement) != row_keys
    ):
        _fail("failed boundary projection rows are malformed")
    recomputed = _boundary_comparison_projection(
        original, replacement, f"{item['baseSymbol']} {item['side']}"
    )
    if (
        item.get("fieldRatios") != recomputed["fieldRatios"]
        or item.get("maximumRatio") != recomputed["maximumRatio"]
        or _decimal(item["maximumRatio"], "failed boundary maximum")
        <= MAX_BOUNDARY_RATIO
    ):
        _fail("failed boundary projection ratios are not exact or do not fail 1%")
    return item


def _validate_superseded_collection_attempt(
    value: Any,
    *,
    production: bool,
) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        _fail("superseded collection attempt is missing")
    item = copy.deepcopy(dict(value))
    if set(item) != {
        "schemaVersion", "status", "failurePhase", "manifest", "evidenceRoot",
        "closedInventory", "collectionAttemptId", "collectionCompletedRequests",
        "totalRequests", "publishedArtifacts", "error",
        "failedBoundaryProjections", "failedBoundaryProjectionsSha256",
        "supersedesPreviousCollectionAttempt", "artifactsAdopted",
    }:
        _fail("superseded collection attempt fields are not exact")
    manifest = item.get("manifest")
    inventory = item.get("closedInventory")
    published = item.get("publishedArtifacts")
    projections = item.get("failedBoundaryProjections")
    if (
        item.get("schemaVersion") != SUPERSEDED_COLLECTION_SCHEMA
        or item.get("status") != "failed"
        or item.get("failurePhase") != SUPERSEDED_COLLECTION_FAILURE_PHASE
        or item.get("error") != SUPERSEDED_COLLECTION_ERROR
        or item.get("artifactsAdopted") is not False
        or not _is_sha256(item.get("collectionAttemptId"))
        or item.get("collectionCompletedRequests") != 93
        or item.get("totalRequests") != 93
        or published != {
            "report": False, "overrideContract": False, "bundle": False
        }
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
        or set(inventory) != {
            "rawFiles", "receiptFiles", "files", "bytes", "treeSha256"
        }
        or inventory.get("rawFiles") != 93
        or inventory.get("receiptFiles") != 93
        or inventory.get("files") != 186
        or type(inventory.get("bytes")) is not int
        or int(inventory["bytes"]) <= 0
        or not _is_sha256(inventory.get("treeSha256"))
        or not isinstance(projections, list)
        or len(projections) != 3
    ):
        _fail("superseded collection attempt is malformed")
    validated_projections = [
        _validate_failed_boundary_projection(value) for value in projections
    ]
    if (
        item.get("failedBoundaryProjectionsSha256")
        != _sha256_json(validated_projections)
        or len({value["overrideId"] for value in validated_projections}) != 3
        or len({value["requestId"] for value in validated_projections}) != 3
        or validated_projections
        != [copy.deepcopy(value) for value in FROZEN_FAILED_BOUNDARY_PROJECTIONS]
    ):
        _fail("superseded failed boundary projection binding drifted")
    item["supersedesPreviousCollectionAttempt"] = (
        _validate_previous_superseded_collection_attempt(
            item.get("supersedesPreviousCollectionAttempt"),
            production=production,
        )
    )
    if production:
        expected = FROZEN_FAILED_COLLECTION
        if (
            not str(manifest["path"]).replace("\\", "/").endswith(
                "/validation/evidence/" + expected["manifestFileName"]
            )
            or manifest["sha256"] != expected["manifestSha256"]
            or manifest["bytes"] != expected["manifestBytes"]
            or manifest["manifestSha256"] != expected["manifestSemanticSha256"]
            or item["collectionAttemptId"] != expected["collectionAttemptId"]
            or not item["evidenceRoot"].replace("\\", "/").endswith(
                "/validation/evidence/" + expected["evidenceRootName"]
            )
            or any(inventory[key] != expected[key] for key in (
                "rawFiles", "receiptFiles", "files", "bytes", "treeSha256"
            ))
        ):
            _fail("superseded collection attempt is not the frozen retry01 audit")
    return item


def build_collection_manifest_core(
    plan: Mapping[str, Any],
    result: Mapping[str, Any],
    plan_ref: Mapping[str, Any],
    result_ref: Mapping[str, Any],
    history_neighbours: Mapping[str, Mapping[int, Any]],
    *,
    policy: Mapping[str, Any] = DEFAULT_POLICY,
    identity_boundaries: Sequence[Mapping[str, Any]],
    supersedes_collection_attempt: Mapping[str, Any],
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> dict[str, Any]:
    """Purely derive the exact pending collection graph."""
    _validate_frozen_inputs(
        plan,
        result,
        plan_ref,
        result_ref,
        expected_plan=expected_plan,
        expected_result=expected_result,
    )
    if not isinstance(policy, Mapping):
        _fail("frozen v9 evidence mode requires the exact compiled DEFAULT_POLICY")
    try:
        policy_bytes = _canonical_bytes(policy)
    except (TypeError, ValueError) as error:
        raise V9OverrideEvidenceError(
            "frozen v9 evidence policy is not canonical JSON"
        ) from error
    if policy_bytes != DEFAULT_POLICY_CANONICAL_BYTES:
        _fail("frozen v9 evidence mode requires the exact compiled DEFAULT_POLICY")
    if policy.get("policySha256") != DEFAULT_POLICY_SHA256:
        _fail("frozen v9 override policy SHA drifted")
    boundary_authorities = _validate_identity_boundaries(identity_boundaries)
    production = expected_plan.get("sha256") == FROZEN_PRODUCTION_V8_PLAN_SHA256
    if (
        production
        and boundary_authorities[0]["discoveryPlan"]["sha256"]
        != FROZEN_BOOTSTRAP_DISCOVERY_SHA256
    ):
        _fail("USTC identity boundary is not bound to the frozen bootstrap discovery")
    superseded_attempt = _validate_superseded_collection_attempt(
        supersedes_collection_attempt,
        production=production,
    )
    history_bindings = _history_binding_map(plan)
    events_by_base = _event_minutes_by_base(plan)

    target_bases = sorted({str(item["baseSymbol"]) for item in policy["rules"]})
    if set(target_bases) != {"1INCH", "ANT", "BNT", "BSV", "USTC"}:
        _fail("override policy base scope drifted")
    selected_histories = [copy.deepcopy(history_bindings[base]) for base in target_bases]

    preliminary: list[dict[str, Any]] = []
    for rule in policy["rules"]:
        gap, piece, jobs = _owner_for_rule(plan, rule)
        start = int(gap["startMs"])
        end = int(gap["endExclusiveMs"])
        intersecting_events = [
            _iso_ms(value)
            for value in events_by_base.get(str(rule["baseSymbol"]), [])
            if start <= value < end
        ]
        if intersecting_events:
            _fail(
                f"override range intersects required events: {rule['baseSymbol']}/{intersecting_events[0]}"
            )
        boundary_times = (start - INTERVAL_MS, end)
        neighbours = _normalized_neighbour_map(
            history_neighbours, str(rule["baseSymbol"]), boundary_times
        )
        core = {
            "baseSymbol": str(rule["baseSymbol"]),
            "originalGapId": str(gap["gapId"]),
            "originalSourcePieceId": str(piece["sourcePieceId"]),
            "originalJobIds": [str(item["jobId"]) for item in jobs],
            "originalGapKind": "internal",
            "originalSegmentIndex": int(piece["segmentIndex"]),
            "originalContractSource": str(piece["contractSource"]),
            "originalAdapterSource": str(piece["source"]),
            "originalMarketSymbol": str(piece["marketSymbol"]),
            "startMs": start,
            "endExclusiveMs": end,
            "start": _iso_ms(start),
            "end": _iso_ms(end),
            "minutes": (end - start) // INTERVAL_MS,
            "replacementContractSource": str(rule["replacementContractSource"]),
            "replacementAdapterSource": str(rule["replacementAdapterSource"]),
            "replacementMarketSymbol": str(rule["replacementMarketSymbol"]),
            "priceFactor": "1",
            "originalBoundaryRows": {
                "previous": neighbours[start - INTERVAL_MS],
                "following": neighbours[end],
            },
            "requiredEventIntersection": [],
        }
        core["overrideId"] = _sha256_json(core)
        preliminary.append(core)

    boundary = boundary_authorities[0]
    spot_overrides = [
        item for item in preliminary
        if item["replacementContractSource"] == "bybit_spot"
    ]
    if (
        len(spot_overrides) != 1
        or spot_overrides[0]["baseSymbol"] != "USTC"
        or spot_overrides[0]["replacementAdapterSource"] != "bybit_spot"
        or spot_overrides[0]["replacementMarketSymbol"] != "USTCUSDT"
        or int(spot_overrides[0]["startMs"]) <= int(boundary["boundaryMs"])
    ):
        _fail("only the exact post-boundary USTC Bybit spot override is admissible")

    identity_groups: dict[tuple[str, str, str], list[str]] = defaultdict(list)
    for item in preliminary:
        key = (
            item["replacementContractSource"],
            item["replacementAdapterSource"],
            item["replacementMarketSymbol"],
        )
        identity_groups[key].append(item["overrideId"])
    identities: list[dict[str, Any]] = []
    identity_by_key: dict[tuple[str, str, str], str] = {}
    for key in sorted(identity_groups):
        matching_rule = next(
            rule
            for rule in policy["rules"]
            if (
                rule["replacementContractSource"],
                rule["replacementAdapterSource"],
                rule["replacementMarketSymbol"],
            )
            == key
        )
        request = _identity_request(matching_rule, identity_groups[key])
        identities.append(request)
        identity_by_key[key] = request["requestId"]

    requests: list[dict[str, Any]] = list(identities)
    overrides: list[dict[str, Any]] = []
    for item in preliminary:
        source = item["replacementAdapterSource"]
        page_size = 300 if source == "okx" else 1000
        repair_ids: list[str] = []
        cursor = int(item["startMs"])
        page_index = 0
        while cursor < int(item["endExclusiveMs"]):
            end_inclusive = min(
                int(item["endExclusiveMs"]) - INTERVAL_MS,
                cursor + (page_size - 1) * INTERVAL_MS,
            )
            request = _candle_request(
                kind="repair-candles",
                override_id=item["overrideId"],
                contract_source=item["replacementContractSource"],
                source=source,
                symbol=item["replacementMarketSymbol"],
                page_index=page_index,
                start_ms=cursor,
                end_inclusive_ms=end_inclusive,
            )
            requests.append(request)
            repair_ids.append(request["requestId"])
            cursor = end_inclusive + INTERVAL_MS
            page_index += 1
        boundary_ids: dict[str, str] = {}
        for boundary_index, (name, timestamp) in enumerate(
            (
                ("previous", int(item["startMs"]) - INTERVAL_MS),
                ("following", int(item["endExclusiveMs"])),
            )
        ):
            request = _candle_request(
                kind=f"boundary-{name}",
                override_id=item["overrideId"],
                contract_source=item["replacementContractSource"],
                source=source,
                symbol=item["replacementMarketSymbol"],
                page_index=boundary_index,
                start_ms=timestamp,
                end_inclusive_ms=timestamp,
            )
            requests.append(request)
            boundary_ids[name] = request["requestId"]
        key = (
            item["replacementContractSource"],
            item["replacementAdapterSource"],
            item["replacementMarketSymbol"],
        )
        projected = copy.deepcopy(item)
        projected["identityRequestId"] = identity_by_key[key]
        projected["repairRequestIds"] = repair_ids
        projected["boundaryRequestIds"] = boundary_ids
        overrides.append(projected)

    overrides.sort(key=lambda row: (row["baseSymbol"], row["startMs"]))
    requests.sort(
        key=lambda row: (
            {"identity": 0, "repair-candles": 1, "boundary-previous": 2, "boundary-following": 3}[
                row["kind"]
            ],
            row.get("contractSource", ""),
            row.get("marketSymbol", ""),
            row.get("startMs", -1),
            row["requestId"],
        )
    )
    if len({item["requestId"] for item in requests}) != len(requests):
        _fail("collection requests are duplicated")
    if len({item["canonicalUrl"] for item in requests}) != len(requests):
        _fail("collection canonical URLs are duplicated")
    kind_counts = Counter(str(item["kind"]) for item in requests)
    counts = {
        "overrides": len(overrides),
        "identityArtifacts": kind_counts["identity"],
        "repairCandleArtifacts": kind_counts["repair-candles"],
        "boundaryCandleArtifacts": kind_counts["boundary-previous"]
        + kind_counts["boundary-following"],
        "candleArtifacts": len(requests) - kind_counts["identity"],
        "artifacts": len(requests),
        "expectedMinutes": sum(int(item["minutes"]) for item in overrides),
        "originalJobsSuperseded": sum(len(item["originalJobIds"]) for item in overrides),
    }
    if counts != {
        "overrides": 17,
        "identityArtifacts": 5,
        "repairCandleArtifacts": 45,
        "boundaryCandleArtifacts": 34,
        "candleArtifacts": 79,
        "artifacts": 84,
        "expectedMinutes": 30_398,
        "originalJobsSuperseded": 112,
    }:
        _fail(f"frozen override graph counts drifted: {counts}")
    attempt_core = {
        "schemaVersion": COLLECTION_ATTEMPT_SCHEMA,
        "frozenV8PlanSha256": plan_ref["sha256"],
        "frozenV8ResultSha256": result_ref["sha256"],
        "policySha256": policy["policySha256"],
        "identityBoundariesSha256": _sha256_json(boundary_authorities),
        "supersededCollectionAttemptSha256": _sha256_json(superseded_attempt),
        "requestIds": [item["requestId"] for item in requests],
    }
    collection_attempt_id = _sha256_json(attempt_core)
    return {
        "schemaVersion": MANIFEST_SCHEMA,
        "status": "pending-collection",
        "collectionAttemptId": collection_attempt_id,
        "bindings": {
            "frozenV8Plan": copy.deepcopy(dict(plan_ref)),
            "frozenV8IncompleteResult": copy.deepcopy(dict(result_ref)),
        },
        "policy": copy.deepcopy(dict(policy)),
        "identityBoundaries": boundary_authorities,
        "supersedesCollectionAttempt": superseded_attempt,
        "histories": selected_histories,
        "identities": identities,
        "overrides": overrides,
        "requests": requests,
        "counts": counts,
    }


def validate_collection_manifest(
    manifest: Any,
    plan: Mapping[str, Any],
    result: Mapping[str, Any],
    history_neighbours: Mapping[str, Mapping[int, Any]],
    *,
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> dict[str, Any]:
    """Purely validate a manifest by exact reconstruction."""
    if not isinstance(manifest, dict) or manifest.get("schemaVersion") != MANIFEST_SCHEMA:
        _fail("unsupported source-override manifest schema")
    if set(manifest) != {
        "schemaVersion",
        "status",
        "collectionAttemptId",
        "bindings",
        "policy",
        "identityBoundaries",
        "supersedesCollectionAttempt",
        "histories",
        "identities",
        "overrides",
        "requests",
        "counts",
    }:
        _fail("source-override manifest fields are not exact")
    bindings = manifest.get("bindings")
    if not isinstance(bindings, dict) or set(bindings) != {
        "frozenV8Plan",
        "frozenV8IncompleteResult",
    }:
        _fail("source-override manifest bindings are malformed")
    expected = build_collection_manifest_core(
        plan,
        result,
        bindings["frozenV8Plan"],
        bindings["frozenV8IncompleteResult"],
        history_neighbours,
        policy=manifest.get("policy", {}),
        identity_boundaries=manifest.get("identityBoundaries", []),
        supersedes_collection_attempt=manifest.get(
            "supersedesCollectionAttempt", {}
        ),
        expected_plan=expected_plan,
        expected_result=expected_result,
    )
    if manifest != expected:
        _fail("source-override manifest is not the exact frozen-input projection")
    return {
        "schemaVersion": MANIFEST_SCHEMA,
        "manifestSha256": _sha256_json(manifest),
        "overrideIds": [item["overrideId"] for item in manifest["overrides"]],
        "requestIds": [item["requestId"] for item in manifest["requests"]],
        "counts": copy.deepcopy(manifest["counts"]),
    }


def _parse_candle_payload(
    source: str,
    payload: Any,
    label: str,
    *,
    expected_symbol: str,
) -> list[dict[str, Any]]:
    if source == "okx":
        if not isinstance(payload, dict) or set(payload) < {"code", "msg", "data"}:
            _fail(f"{label} OKX envelope is malformed")
        if str(payload.get("code")) != "0" or not isinstance(payload.get("data"), list):
            _fail(
                f"{label} OKX business envelope failed: code={payload.get('code')!r} msg={payload.get('msg')!r}"
            )
        rows = payload["data"]
    elif source in {"bybit", "bybit_spot"}:
        if not isinstance(payload, dict) or payload.get("retCode") != 0:
            _fail(
                f"{label} Bybit business envelope failed: retCode={getattr(payload, 'get', lambda *_: None)('retCode')!r}"
            )
        result = payload.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("list"), list):
            _fail(f"{label} Bybit result.list is malformed")
        expected_category = "spot" if source == "bybit_spot" else "linear"
        if result.get("category") != expected_category:
            _fail(f"{label} Bybit category drifted")
        if result.get("symbol") != expected_symbol:
            _fail(f"{label} Bybit result symbol drifted")
        rows = result["list"]
    else:
        _fail(f"{label} unsupported candle source")
    normalized: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        if not isinstance(row, list) or len(row) < 6:
            _fail(f"{label} candle row {index} is malformed")
        if source == "okx" and (len(row) < 9 or str(row[8]) != "1"):
            _fail(f"{label} OKX candle row {index} is not a confirmed historical candle")
        try:
            timestamp = int(row[0])
        except (TypeError, ValueError) as error:
            raise V9OverrideEvidenceError(f"{label} candle timestamp is invalid") from error
        if isinstance(row[0], bool) or timestamp < 0 or timestamp % INTERVAL_MS:
            _fail(f"{label} candle timestamp is invalid")
        item = {
            "timestampMs": timestamp,
            "open": _decimal_text(row[1], f"{label} open", positive=True),
            "high": _decimal_text(row[2], f"{label} high", positive=True),
            "low": _decimal_text(row[3], f"{label} low", positive=True),
            "close": _decimal_text(row[4], f"{label} close", positive=True),
            "volume": _decimal_text(row[5], f"{label} volume"),
        }
        if _decimal(item["volume"], f"{label} volume") < 0:
            _fail(f"{label} candle volume is negative")
        _validate_ohlc(item, label)
        normalized.append(item)
    normalized.sort(key=lambda row: int(row["timestampMs"]))
    return normalized


def _identity_summary(
    request: Mapping[str, Any],
    payload: Any,
    minimum_start_ms: int,
    *,
    identity_boundary: Mapping[str, Any] | None,
) -> dict[str, Any]:
    contract_source = str(request["contractSource"])
    symbol = str(request["marketSymbol"])
    base = (
        symbol.split("-")[0]
        if "-" in symbol
        else symbol[:-4] if symbol.endswith("USDT") else ""
    )
    if contract_source in {"bybit", "bybit_spot"}:
        if not isinstance(payload, dict) or payload.get("retCode") != 0:
            _fail("Bybit identity business envelope failed")
        result = payload.get("result")
        rows = result.get("list") if isinstance(result, dict) else None
        expected_category = "spot" if contract_source == "bybit_spot" else "linear"
        if (
            not isinstance(rows, list)
            or result.get("category") != expected_category
        ):
            _fail("Bybit identity envelope/category is malformed")
        if len(rows) != 1 or not isinstance(rows[0], dict) or rows[0].get("symbol") != symbol:
            _fail("Bybit identity response does not contain one exact symbol")
        row = rows[0]
        if row.get("baseCoin") != base or row.get("quoteCoin") != "USDT":
            _fail("Bybit identity base/quote drifted")
        if contract_source == "bybit" and row.get("contractType") != "LinearPerpetual":
            _fail("Bybit linear identity contract type drifted")
        launch_value = row.get("launchTime")
        if contract_source == "bybit_spot":
            if (
                base != "USTC"
                or symbol != "USTCUSDT"
                or identity_boundary is None
            ):
                _fail("only frozen USTC Bybit spot may use an identity boundary")
            validated_boundaries = _validate_identity_boundaries([identity_boundary])
            boundary = validated_boundaries[0]
            if minimum_start_ms <= int(boundary["boundaryMs"]):
                _fail("USTC reviewed gap is not strictly after the identity boundary")
            if launch_value is None:
                launch_ms: int | None = None
                launch_availability = "not-returned"
            else:
                try:
                    launch_ms = int(launch_value)
                except (TypeError, ValueError) as error:
                    raise V9OverrideEvidenceError(
                        "Bybit identity launchTime is invalid"
                    ) from error
                if launch_ms <= 0 or launch_ms > minimum_start_ms:
                    _fail("Bybit replacement contract launched after the reviewed gap")
                launch_availability = "returned-and-valid"
        else:
            if identity_boundary is not None:
                _fail("Bybit linear identity must not use a spot identity boundary")
            try:
                launch_ms = int(launch_value)
            except (TypeError, ValueError) as error:
                raise V9OverrideEvidenceError("Bybit identity launchTime is invalid") from error
            if launch_ms <= 0 or launch_ms > minimum_start_ms:
                _fail("Bybit replacement contract launched after the reviewed gap")
            launch_availability = "returned-and-valid"
        raw_status = row.get("status")
        if contract_source == "bybit_spot" and raw_status != "Trading":
            _fail("USTC Bybit spot identity status is not exact Trading")
        status_value = str(raw_status or "")
        if not status_value:
            _fail("Bybit identity status is missing")
        summary = {
            "venue": "bybit",
            "category": expected_category,
            "marketSymbol": symbol,
            "baseAsset": base,
            "quoteAsset": "USDT",
            "contractType": row.get("contractType") if contract_source == "bybit" else "spot",
            "launchTimeMs": launch_ms,
            "launchTimeAvailability": launch_availability,
            "status": status_value,
            "identityRowSha256": _sha256_json(row),
        }
        if contract_source == "bybit_spot":
            summary["identityBoundarySource"] = {
                "schemaVersion": IDENTITY_BOUNDARY_SCHEMA,
                "boundary": boundary["boundary"],
                "boundaryMs": boundary["boundaryMs"],
                "source": boundary["identityBoundarySource"],
                "discoveryPlan": copy.deepcopy(boundary["discoveryPlan"]),
                "discoveryRequestedStart": boundary["discoveryRequestedStart"],
                "discoveryActionSourceSegment": copy.deepcopy(
                    boundary["discoveryActionSourceSegment"]
                ),
                "discoveryFrameSourceSegment": copy.deepcopy(
                    boundary["discoveryFrameSourceSegment"]
                ),
                "researchEvidence": copy.deepcopy(boundary["researchEvidence"]),
                "identitySource": copy.deepcopy(boundary["identitySource"]),
            }
    else:
        if (
            not isinstance(payload, dict)
            or str(payload.get("code")) != "0"
            or not isinstance(payload.get("data"), list)
        ):
            _fail("OKX identity business envelope failed")
        if (
            len(payload["data"]) != 1
            or not isinstance(payload["data"][0], dict)
            or payload["data"][0].get("instId") != symbol
        ):
            _fail("OKX identity response does not contain one exact instrument")
        row = payload["data"][0]
        expected_type = "SPOT" if contract_source == "okx_spot" else "SWAP"
        if row.get("instType") != expected_type:
            _fail("OKX identity instrument type drifted")
        if contract_source == "okx_spot":
            identity_base = row.get("baseCcy")
            identity_quote = row.get("quoteCcy")
        else:
            identity_base = row.get("ctValCcy") or str(row.get("uly") or "").split("-")[0]
            identity_quote = row.get("settleCcy")
        if identity_base != base or identity_quote != "USDT":
            _fail("OKX identity base/quote drifted")
        try:
            launch_ms = int(row.get("listTime"))
        except (TypeError, ValueError) as error:
            raise V9OverrideEvidenceError("OKX identity listTime is invalid") from error
        if launch_ms <= 0 or launch_ms > minimum_start_ms:
            _fail("OKX replacement instrument listed after the reviewed gap")
        status_value = str(row.get("state") or "")
        if not status_value:
            _fail("OKX identity state is missing")
        summary = {
            "venue": "okx",
            "category": expected_type.lower(),
            "marketSymbol": symbol,
            "baseAsset": base,
            "quoteAsset": "USDT",
            "contractType": expected_type,
            "launchTimeMs": launch_ms,
            "status": status_value,
            "identityRowSha256": _sha256_json(row),
        }
    return summary


def _artifact_from_raw(
    request: Mapping[str, Any],
    raw: Mapping[str, Any],
    *,
    collection_attempt_id: str,
    expected_receipt_schema: str = RAW_RECEIPT_SCHEMA,
) -> tuple[dict[str, Any], Any, list[dict[str, Any]] | None]:
    if set(raw) != {"body", "bodyPath", "receiptBytes", "receiptPath"}:
        _fail("raw artifact byte map fields are not exact")
    body = raw["body"]
    body_path = raw["bodyPath"]
    receipt_bytes = raw["receiptBytes"]
    receipt_path = raw["receiptPath"]
    if not isinstance(body, bytes) or not isinstance(receipt_bytes, bytes):
        _fail("raw artifact body/receipt snapshots must be bytes")
    if len(body) > MAX_RAW_BODY_BYTES:
        _fail("raw artifact exceeds the frozen body-size cap")
    receipt = _json_no_duplicate_keys(receipt_bytes, "raw receipt")
    if not isinstance(receipt, dict) or set(receipt) != {
        "schemaVersion",
        "collectionAttemptId",
        "requestId",
        "canonicalUrl",
        "finalUrl",
        "httpStatus",
        "contentType",
        "rawPath",
        "rawBytes",
        "rawSha256",
    }:
        _fail("raw receipt fields are not exact")
    if receipt_bytes != _canonical_bytes(receipt):
        _fail("raw receipt JSON bytes are not canonical")
    if (
        receipt.get("schemaVersion") != expected_receipt_schema
        or receipt.get("collectionAttemptId") != collection_attempt_id
        or not _is_sha256(collection_attempt_id)
        or receipt.get("requestId") != request.get("requestId")
        or receipt.get("canonicalUrl") != request.get("canonicalUrl")
        or receipt.get("finalUrl") != request.get("canonicalUrl")
        or receipt.get("httpStatus") != 200
        or _content_media_type(receipt.get("contentType")) != "application/json"
        or receipt.get("rawBytes") != len(body)
        or receipt.get("rawSha256") != _sha256_bytes(body)
        or receipt.get("rawPath") != body_path
        or not isinstance(body_path, str)
        or not isinstance(receipt_path, str)
    ):
        _fail(f"raw receipt/body binding drifted: {request.get('requestId')}")
    payload = _json_no_duplicate_keys(body, f"raw body {request['requestId']}")
    normalized: list[dict[str, Any]] | None = None
    envelope: dict[str, Any]
    if request["kind"] == "identity":
        envelope = {
            "venue": request["source"],
            "businessStatus": "success",
        }
    else:
        normalized = _parse_candle_payload(
            str(request["source"]),
            payload,
            f"request {request['requestId']}",
            expected_symbol=str(request["marketSymbol"]),
        )
        start = int(request["startMs"])
        end = int(request["endExclusiveMs"])
        timestamps = [int(row["timestampMs"]) for row in normalized]
        if any(timestamp < start or timestamp >= end for timestamp in timestamps):
            _fail(f"candle response contains an extra minute: {request['requestId']}")
        if len(timestamps) != len(set(timestamps)):
            _fail(f"candle response contains duplicate minutes: {request['requestId']}")
        expected_timestamps = list(range(start, end, INTERVAL_MS))
        if timestamps != expected_timestamps:
            missing = len(set(expected_timestamps) - set(timestamps))
            extra = len(set(timestamps) - set(expected_timestamps))
            _fail(
                "candle response does not exactly cover its canonical URL range: "
                f"{request['requestId']} missing={missing} extra={extra}"
            )
        envelope = {
            "venue": request["source"],
            "businessStatus": "success",
            "payloadRows": len(normalized),
        }
    artifact = {
        "artifactId": request["requestId"],
        "kind": request["kind"],
        "contractSource": request["contractSource"],
        "source": request["source"],
        "marketSymbol": request["marketSymbol"],
        "canonicalUrl": request["canonicalUrl"],
        "httpStatus": 200,
        "rawPath": receipt["rawPath"],
        "rawBytes": len(body),
        "rawSha256": _sha256_bytes(body),
        "receiptPath": receipt_path,
        "receiptBytes": len(receipt_bytes),
        "receiptSha256": _sha256_bytes(receipt_bytes),
        "envelope": envelope,
        "normalizedRows": 0 if normalized is None else len(normalized),
        "normalizedRowsSha256": None
        if normalized is None
        else _sha256_json(normalized),
    }
    return artifact, payload, normalized


def _boundary_comparison_projection(
    original: Mapping[str, Any], replacement: Mapping[str, Any], label: str
) -> dict[str, Any]:
    if original.get("timestampMs") != replacement.get("timestampMs"):
        _fail(f"{label} boundary timestamps do not match")
    original_ohlc = {key: str(original[key]) for key in ("open", "high", "low", "close")}
    replacement_ohlc = {
        key: _decimal_text(
            _decimal(replacement[key], f"{label} replacement {key}") * PRICE_FACTOR,
            f"{label} replacement {key}",
            positive=True,
        )
        for key in ("open", "high", "low", "close")
    }
    ratios: dict[str, str] = {}
    with localcontext() as context:
        context.prec = 50
        for key in ("open", "high", "low", "close"):
            denominator = _decimal(original_ohlc[key], f"{label} original {key}", positive=True)
            numerator = abs(
                _decimal(replacement_ohlc[key], f"{label} replacement {key}")
                - denominator
            )
            ratios[key] = _decimal_text(
                numerator / denominator, f"{label} {key} ratio"
            )
    maximum = max(_decimal(value, f"{label} ratio") for value in ratios.values())
    return {
        "timestampMs": int(original["timestampMs"]),
        "original": {
            "timestampMs": int(original["timestampMs"]),
            **original_ohlc,
            "volume": _decimal_text(original["volume"], f"{label} original volume"),
        },
        "replacement": {
            "timestampMs": int(replacement["timestampMs"]),
            **replacement_ohlc,
            "volume": _decimal_text(
                replacement["volume"], f"{label} replacement volume"
            ),
        },
        "fieldRatios": ratios,
        "maximumRatio": _decimal_text(maximum, f"{label} maximum ratio"),
    }


def _boundary_comparison(
    original: Mapping[str, Any], replacement: Mapping[str, Any], label: str
) -> dict[str, Any]:
    projection = _boundary_comparison_projection(original, replacement, label)
    if _decimal(projection["maximumRatio"], "maximum ratio") > MAX_BOUNDARY_RATIO:
        _fail(
            f"{label} boundary ratio exceeds 1%: {projection['maximumRatio']}"
        )
    return {
        "timestampMs": projection["timestampMs"],
        "original": {
            key: projection["original"][key]
            for key in ("open", "high", "low", "close")
        },
        "replacement": {
            key: projection["replacement"][key]
            for key in ("open", "high", "low", "close")
        },
        "fieldRatios": projection["fieldRatios"],
        "maximumRatio": projection["maximumRatio"],
    }


def build_verified_report_core(
    manifest: Mapping[str, Any],
    plan: Mapping[str, Any],
    result: Mapping[str, Any],
    history_neighbours: Mapping[str, Mapping[int, Any]],
    raw_artifacts: Mapping[str, Mapping[str, Any]],
    *,
    manifest_file_ref: Mapping[str, Any],
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> dict[str, Any]:
    """Purely reparse raw bodies and derive the reviewed evidence report."""
    manifest_validation = validate_collection_manifest(
        manifest,
        plan,
        result,
        history_neighbours,
        expected_plan=expected_plan,
        expected_result=expected_result,
    )
    if set(manifest_file_ref) != {"path", "sha256", "bytes", "manifestSha256"}:
        _fail("manifest file binding fields are not exact")
    if (
        manifest_file_ref.get("manifestSha256") != manifest_validation["manifestSha256"]
        or not _is_sha256(manifest_file_ref.get("sha256"))
        or type(manifest_file_ref.get("bytes")) is not int
        or int(manifest_file_ref["bytes"]) <= 0
        or not isinstance(manifest_file_ref.get("path"), str)
    ):
        _fail("manifest file binding is malformed")
    request_by_id = {item["requestId"]: item for item in manifest["requests"]}
    if set(raw_artifacts) != set(request_by_id):
        _fail("raw artifact coverage does not exactly match the manifest")
    artifacts: list[dict[str, Any]] = []
    payload_by_id: dict[str, Any] = {}
    rows_by_id: dict[str, list[dict[str, Any]]] = {}
    for request_id in [item["requestId"] for item in manifest["requests"]]:
        artifact, payload, rows = _artifact_from_raw(
            request_by_id[request_id],
            raw_artifacts[request_id],
            collection_attempt_id=str(manifest["collectionAttemptId"]),
        )
        artifacts.append(artifact)
        payload_by_id[request_id] = payload
        if rows is not None:
            rows_by_id[request_id] = rows
    artifact_by_id = {item["artifactId"]: item for item in artifacts}

    identity_minimum_starts: dict[str, int] = {}
    for override in manifest["overrides"]:
        request_id = override["identityRequestId"]
        identity_minimum_starts[request_id] = min(
            identity_minimum_starts.get(request_id, int(override["startMs"])),
            int(override["startMs"]),
        )
    boundary_by_identity_request: dict[str, Mapping[str, Any]] = {}
    for override in manifest["overrides"]:
        if override["replacementContractSource"] == "bybit_spot":
            request_id = str(override["identityRequestId"])
            boundary_by_identity_request[request_id] = manifest["identityBoundaries"][0]
    identity_summaries = {
        request_id: _identity_summary(
            request_by_id[request_id],
            payload_by_id[request_id],
            minimum_start,
            identity_boundary=boundary_by_identity_request.get(request_id),
        )
        for request_id, minimum_start in identity_minimum_starts.items()
    }

    contract_overrides: list[dict[str, Any]] = []
    evidence_overrides: list[dict[str, Any]] = []
    evidence_present_jobs: list[dict[str, Any]] = []
    for override in manifest["overrides"]:
        repair_rows: list[dict[str, Any]] = []
        seen: set[int] = set()
        duplicates: list[int] = []
        repair_artifact_refs: list[dict[str, Any]] = []
        for request_id in override["repairRequestIds"]:
            for row in rows_by_id[request_id]:
                timestamp = int(row["timestampMs"])
                if timestamp in seen:
                    duplicates.append(timestamp)
                seen.add(timestamp)
                repair_rows.append(row)
            artifact = artifact_by_id[request_id]
            repair_artifact_refs.append(
                {
                    "requestId": request_id,
                    "rawSha256": artifact["rawSha256"],
                    "normalizedRowsSha256": artifact["normalizedRowsSha256"],
                }
            )
            request = request_by_id[request_id]
            evidence_present_jobs.append(
                {
                    "evidenceStatus": "evidence-present",
                    "networkEligible": False,
                    "maximumHttpAttempts": 0,
                    "artifactId": request_id,
                    "overrideId": override["overrideId"],
                    "contractSource": request["contractSource"],
                    "source": request["source"],
                    "marketSymbol": request["marketSymbol"],
                    "priceFactor": "1",
                    "startMs": request["startMs"],
                    "endInclusiveMs": request["endInclusiveMs"],
                    "endExclusiveMs": request["endExclusiveMs"],
                    "canonicalUrl": request["canonicalUrl"],
                    "evidenceArtifact": {
                        "artifactId": request_id,
                        "path": artifact["rawPath"],
                        "sha256": artifact["rawSha256"],
                        "bytes": artifact["rawBytes"],
                        "receiptPath": artifact["receiptPath"],
                        "receiptSha256": artifact["receiptSha256"],
                        "normalizedRows": artifact["normalizedRows"],
                        "normalizedRowsSha256": artifact["normalizedRowsSha256"],
                    },
                }
            )
        repair_rows.sort(key=lambda row: int(row["timestampMs"]))
        expected_timestamps = list(
            range(
                int(override["startMs"]),
                int(override["endExclusiveMs"]),
                INTERVAL_MS,
            )
        )
        actual_timestamps = [int(row["timestampMs"]) for row in repair_rows]
        missing = sorted(set(expected_timestamps) - set(actual_timestamps))
        extras = sorted(set(actual_timestamps) - set(expected_timestamps))
        if missing or extras or duplicates or actual_timestamps != expected_timestamps:
            _fail(
                "replacement candle coverage is not exact: "
                f"{override['baseSymbol']}/{override['start']} "
                f"missing={len(missing)} extra={len(extras)} dup={len(duplicates)}"
            )
        normalized_rows_sha = _sha256_json(repair_rows)

        boundary: dict[str, Any] = {}
        boundary_refs: list[dict[str, Any]] = []
        for name in ("previous", "following"):
            request_id = override["boundaryRequestIds"][name]
            rows = rows_by_id[request_id]
            if len(rows) != 1:
                _fail(f"boundary probe did not return one exact minute: {request_id}")
            boundary[name] = _boundary_comparison(
                override["originalBoundaryRows"][name],
                rows[0],
                f"{override['baseSymbol']} {name}",
            )
            artifact = artifact_by_id[request_id]
            boundary_refs.append(
                {
                    "requestId": request_id,
                    "rawSha256": artifact["rawSha256"],
                    "normalizedRowsSha256": artifact["normalizedRowsSha256"],
                }
            )
        maximum_boundary = max(
            _decimal(boundary[name]["maximumRatio"], "boundary maximum")
            for name in ("previous", "following")
        )
        boundary["maximumRatio"] = _decimal_text(
            maximum_boundary, "override boundary maximum"
        )

        identity_id = override["identityRequestId"]
        identity_artifact = artifact_by_id[identity_id]
        identity_evidence_core = {
            "requestId": identity_id,
            "rawSha256": identity_artifact["rawSha256"],
            "summary": identity_summaries[identity_id],
        }
        identity_evidence_sha = _sha256_json(identity_evidence_core)
        candidate_evidence_core = {
            "repairArtifacts": repair_artifact_refs,
            "boundaryArtifacts": boundary_refs,
            "normalizedRows": len(repair_rows),
            "normalizedRowsSha256": normalized_rows_sha,
            "firstTimestampMs": actual_timestamps[0],
            "lastTimestampMs": actual_timestamps[-1],
            "missingMinutes": [],
            "duplicateMinutes": [],
            "extraMinutes": [],
            "boundaryEvidence": boundary,
        }
        candidate_evidence_sha = _sha256_json(candidate_evidence_core)
        contract_item = {
            key: copy.deepcopy(override[key])
            for key in (
                "overrideId",
                "baseSymbol",
                "originalGapId",
                "originalSourcePieceId",
                "originalJobIds",
                "originalGapKind",
                "originalSegmentIndex",
                "originalContractSource",
                "originalAdapterSource",
                "originalMarketSymbol",
                "startMs",
                "endExclusiveMs",
                "start",
                "end",
                "minutes",
                "replacementContractSource",
                "replacementAdapterSource",
                "replacementMarketSymbol",
                "priceFactor",
                "requiredEventIntersection",
            )
        }
        contract_item.update(
            {
                "identityEvidenceSha256": identity_evidence_sha,
                "candidateEvidenceSha256": candidate_evidence_sha,
                "boundaryEvidence": boundary,
            }
        )
        contract_overrides.append(contract_item)
        evidence_overrides.append(
            {
                "overrideId": override["overrideId"],
                "baseSymbol": override["baseSymbol"],
                "start": override["start"],
                "end": override["end"],
                "identityEvidence": identity_evidence_core,
                "identityEvidenceSha256": identity_evidence_sha,
                "candidateEvidence": candidate_evidence_core,
                "candidateEvidenceSha256": candidate_evidence_sha,
            }
        )

    override_contract = {
        "schemaVersion": CONTRACT_SCHEMA,
        "resolutionKind": "reviewed-source-override",
        "policySha256": manifest["policy"]["policySha256"],
        "overrides": contract_overrides,
        "evidencePresentJobs": evidence_present_jobs,
        "counts": {
            "overrides": len(contract_overrides),
            "minutes": sum(int(item["minutes"]) for item in contract_overrides),
            "evidencePresentJobs": len(evidence_present_jobs),
            "requiredEventIntersections": sum(
                len(item["requiredEventIntersection"]) for item in contract_overrides
            ),
        },
    }
    override_contract_sha = _sha256_json(override_contract)
    counts = {
        **copy.deepcopy(manifest["counts"]),
        "normalizedRows": sum(int(item["minutes"]) for item in contract_overrides),
        "missingMinutes": 0,
        "duplicateMinutes": 0,
        "extraMinutes": 0,
        "eventIntersections": 0,
        "maximumBoundaryRatio": _decimal_text(
            max(
                _decimal(item["boundaryEvidence"]["maximumRatio"], "maximum boundary")
                for item in contract_overrides
            ),
            "report maximum boundary",
        ),
    }
    return {
        "schemaVersion": REPORT_SCHEMA,
        "status": "verified",
        "collectionAttemptId": manifest["collectionAttemptId"],
        "manifest": copy.deepcopy(dict(manifest_file_ref)),
        "bindings": copy.deepcopy(manifest["bindings"]),
        "policy": copy.deepcopy(manifest["policy"]),
        "identityBoundaries": copy.deepcopy(manifest["identityBoundaries"]),
        "supersedesCollectionAttempt": copy.deepcopy(
            manifest["supersedesCollectionAttempt"]
        ),
        "artifacts": artifacts,
        "overrides": evidence_overrides,
        "counts": counts,
        "overrideContract": override_contract,
        "overrideContractSha256": override_contract_sha,
    }


def validate_verified_report(
    report: Any,
    manifest: Mapping[str, Any],
    plan: Mapping[str, Any],
    result: Mapping[str, Any],
    history_neighbours: Mapping[str, Mapping[int, Any]],
    raw_artifacts: Mapping[str, Mapping[str, Any]],
    *,
    manifest_file_ref: Mapping[str, Any],
    expected_plan: Mapping[str, Any] = FROZEN_V8_PLAN,
    expected_result: Mapping[str, Any] = FROZEN_V8_RESULT,
) -> dict[str, Any]:
    """Pure offline report replay; raw bodies are always reparsed."""
    if not isinstance(report, dict) or set(report) != {
        "schemaVersion",
        "status",
        "collectionAttemptId",
        "manifest",
        "bindings",
        "policy",
        "identityBoundaries",
        "supersedesCollectionAttempt",
        "artifacts",
        "overrides",
        "counts",
        "overrideContract",
        "overrideContractSha256",
    }:
        _fail("verified report fields are not exact")
    if report.get("manifest") != manifest_file_ref:
        _fail("verified report manifest binding does not match the current manifest file")
    expected = build_verified_report_core(
        manifest,
        plan,
        result,
        history_neighbours,
        raw_artifacts,
        manifest_file_ref=manifest_file_ref,
        expected_plan=expected_plan,
        expected_result=expected_result,
    )
    if report != expected:
        _fail("verified report is not the exact offline raw replay projection")
    return {
        "schemaVersion": REPORT_SCHEMA,
        "reportSha256": _sha256_json(report),
        "overrideContractSha256": report["overrideContractSha256"],
        "overrideIds": [item["overrideId"] for item in report["overrideContract"]["overrides"]],
        "counts": copy.deepcopy(report["counts"]),
    }


def report_envelope(report: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": REPORT_ENVELOPE_SCHEMA,
        "status": "verified",
        "reportSha256": _sha256_json(report),
        "report": copy.deepcopy(dict(report)),
    }


def contract_envelope(contract: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": CONTRACT_ENVELOPE_SCHEMA,
        "status": "verified",
        "contractSha256": _sha256_json(contract),
        "contract": copy.deepcopy(dict(contract)),
    }


def bundle_envelope(bundle: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": BUNDLE_ENVELOPE_SCHEMA,
        "status": "verified",
        "bundleSha256": _sha256_json(bundle),
        "bundle": copy.deepcopy(dict(bundle)),
    }


def validate_bundle_envelope(
    envelope: Any,
    *,
    manifest_ref: Mapping[str, Any],
    report_ref: Mapping[str, Any],
    contract_ref: Mapping[str, Any],
    artifacts: Sequence[Mapping[str, Any]],
    counts: Mapping[str, Any],
) -> dict[str, Any]:
    expected_bundle = {
        "schemaVersion": BUNDLE_SCHEMA,
        "manifest": copy.deepcopy(dict(manifest_ref)),
        "report": copy.deepcopy(dict(report_ref)),
        "overrideContract": copy.deepcopy(dict(contract_ref)),
        "artifacts": [
            {
                key: copy.deepcopy(item[key])
                for key in (
                    "artifactId",
                    "canonicalUrl",
                    "rawPath",
                    "rawBytes",
                    "rawSha256",
                    "receiptPath",
                    "receiptBytes",
                    "receiptSha256",
                )
            }
            for item in artifacts
        ],
        "counts": copy.deepcopy(dict(counts)),
    }
    expected = bundle_envelope(expected_bundle)
    if envelope != expected:
        _fail("evidence bundle is not the exact artifact/report projection")
    return {
        "schemaVersion": BUNDLE_SCHEMA,
        "bundleSha256": expected["bundleSha256"],
        "artifacts": len(artifacts),
    }


# ---------------------------------------------------------------------------
# Filesystem/network adapter.  No function above this line performs I/O.
# ---------------------------------------------------------------------------


def _stat_identity(value: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        int(value.st_dev),
        int(value.st_ino),
        int(stat.S_IFMT(value.st_mode)),
        int(value.st_size),
        int(value.st_mtime_ns),
        int(getattr(value, "st_file_attributes", 0)),
    )


def _object_identity(value: os.stat_result) -> tuple[int, int, int, int]:
    """Identity fields which do not change when a directory gains an entry."""
    return (
        int(value.st_dev),
        int(value.st_ino),
        int(stat.S_IFMT(value.st_mode)),
        int(getattr(value, "st_file_attributes", 0)),
    )


def _stat_is_reparse(value: Any) -> bool:
    return bool(
        stat.S_ISLNK(int(value.st_mode))
        or int(getattr(value, "st_file_attributes", 0))
        & FILE_ATTRIBUTE_REPARSE_POINT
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
        _fail(f"parent traversal is forbidden in evidence paths: {value}")
    return Path(os.path.abspath(os.fspath(value)))


def _path_prefixes(path: Path) -> Iterator[Path]:
    absolute = _absolute_lexical(path)
    parts = absolute.parts
    if not parts:
        return
    current = Path(parts[0])
    yield current
    for part in parts[1:]:
        current = current / part
        yield current


def _lstat_non_reparse(path: Path, label: str) -> os.stat_result:
    try:
        value = os.lstat(path)
    except OSError as error:
        raise V9OverrideEvidenceError(f"{label} cannot be lstat'ed: {path}") from error
    if _stat_is_reparse(value) or _path_is_junction(path):
        _fail(f"{label} is a symlink/junction/reparse point: {path}")
    return value


def _reject_reparse_components(path: Path, *, require_final: bool = False) -> Path:
    absolute = _absolute_lexical(path)
    found_missing = False
    for component in _path_prefixes(absolute):
        if not os.path.lexists(component):
            found_missing = True
            break
        value = _lstat_non_reparse(component, "path component")
        if component != absolute and not stat.S_ISDIR(value.st_mode):
            _fail(f"path parent is not a directory: {component}")
    if require_final and (found_missing or not os.path.lexists(absolute)):
        _fail(f"required evidence path is missing: {absolute}")
    return absolute


def _assert_resolved_within(
    root: Path, candidate: Path, *, candidate_must_exist: bool
) -> None:
    lexical_root = _reject_reparse_components(root, require_final=True)
    lexical_candidate = _reject_reparse_components(
        candidate, require_final=candidate_must_exist
    )
    try:
        root_target = lexical_root.resolve(strict=True)
        candidate_target = lexical_candidate.resolve(strict=candidate_must_exist)
        candidate_target.relative_to(root_target)
    except (OSError, ValueError) as error:
        raise V9OverrideEvidenceError(
            f"evidence path resolves outside its root: {lexical_candidate}"
        ) from error


def _secure_child(root: Path, *relative_parts: str, must_exist: bool = False) -> Path:
    lexical_root = _absolute_lexical(root)
    candidate = lexical_root
    for part in relative_parts:
        piece = Path(part)
        if piece.is_absolute() or piece.drive or not piece.parts or any(
            item in {"", ".", ".."} for item in piece.parts
        ):
            _fail(f"invalid evidence-relative path component: {part!r}")
        candidate = candidate.joinpath(piece)
    try:
        candidate.relative_to(lexical_root)
    except ValueError as error:
        raise V9OverrideEvidenceError("evidence path lexically escapes its root") from error
    _assert_resolved_within(
        lexical_root, candidate, candidate_must_exist=must_exist
    )
    return candidate


def _directory_snapshot(path: Path) -> tuple[Path, tuple[int, int, int, int]]:
    lexical = _reject_reparse_components(path, require_final=True)
    value = _lstat_non_reparse(lexical, "evidence directory")
    if not stat.S_ISDIR(value.st_mode):
        _fail(f"evidence directory is not a directory: {lexical}")
    return lexical, _object_identity(value)


def _capture_directory_chain(
    root: Path, directory: Path
) -> tuple[tuple[Path, tuple[int, int, int, int]], ...]:
    lexical_root = _absolute_lexical(root)
    lexical_directory = _absolute_lexical(directory)
    try:
        relative = lexical_directory.relative_to(lexical_root)
    except ValueError as error:
        raise V9OverrideEvidenceError("directory chain escapes evidence root") from error
    _assert_resolved_within(
        lexical_root, lexical_directory, candidate_must_exist=True
    )
    paths = [lexical_root]
    current = lexical_root
    for part in relative.parts:
        current = current / part
        paths.append(current)
    return tuple(_directory_snapshot(item) for item in paths)


def _recheck_directory_chain(
    root: Path,
    snapshots: Sequence[tuple[Path, tuple[int, int, int, int]]],
) -> None:
    for path, expected in snapshots:
        current = _lstat_non_reparse(path, "evidence directory")
        if not stat.S_ISDIR(current.st_mode) or _object_identity(current) != expected:
            _fail(f"evidence directory identity changed during I/O: {path}")
    if snapshots:
        _assert_resolved_within(
            root, snapshots[-1][0], candidate_must_exist=True
        )


def _ensure_secure_directory(path: Path) -> Path:
    absolute = _absolute_lexical(path)
    for component in _path_prefixes(absolute):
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
        current_parent = _lstat_non_reparse(parent, "directory parent")
        if _object_identity(current_parent) != parent_identity:
            _fail(f"directory parent changed while creating evidence tree: {parent}")
        value = _lstat_non_reparse(component, "created directory")
        if not stat.S_ISDIR(value.st_mode):
            _fail(f"created evidence path is not a directory: {component}")
    _reject_reparse_components(absolute, require_final=True)
    return absolute


def _read_stable_snapshot(
    path: Path,
    *,
    after_read: Callable[[Path], None] | None = None,
    trusted_root: Path | None = None,
    maximum_bytes: int | None = None,
) -> tuple[bytes, tuple[int, int, int, int, int, int]]:
    path = _reject_reparse_components(path, require_final=True)
    directory_chain: tuple[tuple[Path, tuple[int, int, int, int]], ...] = ()
    if trusted_root is not None:
        _assert_resolved_within(trusted_root, path, candidate_must_exist=True)
        directory_chain = _capture_directory_chain(trusted_root, path.parent)
    lexical = _lstat_non_reparse(path, "snapshot path")
    if not stat.S_ISREG(lexical.st_mode):
        _fail(f"snapshot path is not a regular non-reparse file: {path}")
    with path.open("rb") as handle:
        before = os.fstat(handle.fileno())
        if _stat_identity(before) != _stat_identity(lexical):
            _fail(f"TOCTOU detected while opening snapshot: {path}")
        raw = handle.read() if maximum_bytes is None else handle.read(maximum_bytes + 1)
        if maximum_bytes is not None and len(raw) > maximum_bytes:
            _fail(f"snapshot exceeds its frozen byte cap: {path}")
        if after_read is not None:
            after_read(path)
        after = os.fstat(handle.fileno())
    _reject_reparse_components(path, require_final=True)
    current = _lstat_non_reparse(path, "snapshot path")
    if (
        _stat_identity(before) != _stat_identity(after)
        or _stat_identity(after) != _stat_identity(current)
        or len(raw) != int(before.st_size)
    ):
        _fail(f"TOCTOU detected while reading snapshot: {path}")
    if directory_chain:
        _recheck_directory_chain(Path(trusted_root), directory_chain)
    return raw, _stat_identity(current)


def _read_stable_bytes(
    path: Path,
    *,
    after_read: Callable[[Path], None] | None = None,
    trusted_root: Path | None = None,
    maximum_bytes: int | None = None,
) -> bytes:
    return _read_stable_snapshot(
        path,
        after_read=after_read,
        trusted_root=trusted_root,
        maximum_bytes=maximum_bytes,
    )[0]


def _snapshot_json(
    path: Path, *, trusted_root: Path | None = None
) -> tuple[bytes, Any]:
    raw = _read_stable_bytes(path, trusted_root=trusted_root)
    value = _json_no_duplicate_keys(raw, str(path))
    return raw, value


def _file_ref(path: Path, raw: bytes, **semantic: Any) -> dict[str, Any]:
    return {
        "path": str(_absolute_lexical(path)),
        "sha256": _sha256_bytes(raw),
        "bytes": len(raw),
        **semantic,
    }


def _research_path_from_discovery(
    discovery_path: Path, research_path: str
) -> Path:
    relative = Path(research_path)
    if relative.is_absolute() or relative.drive or ".." in relative.parts:
        _fail("USTC rare-research path must be a frozen workspace-relative path")
    candidates: list[Path] = []
    for parent in discovery_path.parents:
        candidate = _absolute_lexical(parent / relative)
        if os.path.lexists(candidate):
            candidates.append(candidate)
    if len(candidates) != 1:
        _fail("USTC rare-research workspace root is not uniquely recoverable")
    return _reject_reparse_components(candidates[0], require_final=True)


def _identity_boundary_authority_from_discovery(
    discovery_path: Path,
    *,
    expected_sha256: str,
) -> dict[str, Any]:
    discovery_path = _reject_reparse_components(discovery_path, require_final=True)
    discovery_raw, discovery = _snapshot_json(discovery_path)
    if (
        not _is_sha256(expected_sha256)
        or _sha256_bytes(discovery_raw) != expected_sha256
        or not isinstance(discovery, dict)
        or not isinstance(discovery.get("actions"), list)
    ):
        _fail("USTC bootstrap discovery binding drifted")
    actions = [
        item
        for item in discovery["actions"]
        if isinstance(item, dict) and item.get("baseSymbol") == "USTC"
    ]
    if len(actions) != 1:
        _fail("bootstrap discovery must contain one exact USTC action")
    action = actions[0]
    frame = action.get("frameTemplate")
    action_segments = action.get("sourceSegments")
    frame_segments = frame.get("sourceSegments") if isinstance(frame, dict) else None
    if (
        not isinstance(frame, dict)
        or frame.get("requestedStart") != DEFAULT_IDENTITY_BOUNDARIES[0]["boundary"]
        or not isinstance(action_segments, list)
        or not isinstance(frame_segments, list)
        or not action_segments
        or not frame_segments
        or action_segments[0] != frame_segments[0]
    ):
        _fail("USTC bootstrap requestedStart/sourceSegments boundary drifted")
    rare = action.get("rareSourceResearch")
    if (
        not isinstance(rare, dict)
        or rare.get("status") != "available"
        or not isinstance(rare.get("path"), str)
        or rare.get("byteLength")
        != DEFAULT_IDENTITY_BOUNDARIES[0]["researchEvidence"]["bytes"]
        or rare.get("sha256")
        != DEFAULT_IDENTITY_BOUNDARIES[0]["researchEvidence"]["sha256"]
    ):
        _fail("USTC bootstrap rare-source research binding drifted")
    research_path = _research_path_from_discovery(discovery_path, rare["path"])
    research_raw, research = _snapshot_json(research_path)
    if (
        len(research_raw) != rare["byteLength"]
        or _sha256_bytes(research_raw) != rare["sha256"]
        or not isinstance(research, dict)
        or not isinstance(research.get("symbols"), dict)
        or not isinstance(research["symbols"].get("USTC"), dict)
    ):
        _fail("USTC rare-source research bytes/content drifted")
    record = research["symbols"]["USTC"]
    policy = DEFAULT_IDENTITY_BOUNDARIES[0]
    policy_identity = policy["identitySource"]
    not_before = record.get("notBefore")
    first = record.get("firstAcceptedCandle")
    if (
        _sha256_json(record)
        != policy["researchEvidence"]["symbolRecordSha256"]
        or record.get("resolution") != "resolved_with_identity_boundary"
        or record.get("source") != policy_identity["source"]
        or record.get("marketSymbol") != policy_identity["marketSymbol"]
        or record.get("priceFactor") != 1.0
        or record.get("identityUrl") != policy_identity["identityUrl"]
        or record.get("identityFinding") != policy_identity["finding"]
        or not isinstance(not_before, dict)
        or not_before.get("ts") != policy["boundaryMs"]
        or not_before.get("iso") != "2022-05-29T04:00:00Z"
        or not isinstance(first, dict)
        or first.get("ts") != policy["boundaryMs"]
        or first.get("iso") != "2022-05-29T04:00:00Z"
        or record.get("forbiddenIdentity")
        != "UST and LUNC are never substitutes for USTC."
    ):
        _fail("USTC rare-source identity-era record drifted")
    candidates = [
        item
        for item in action.get("candidateEvidence", [])
        if isinstance(item, dict)
        and item.get("source") == "bybit_spot"
        and item.get("marketSymbol") == "USTCUSDT"
        and item.get("researchOverride") is True
    ]
    if len(candidates) != 1:
        _fail("USTC bootstrap discovery lacks one exact research override")
    candidate = candidates[0]
    candidate_identity = candidate.get("identityEvidence")
    candidate_first = candidate.get("firstReal")
    if (
        candidate.get("eligibleHistory") is not True
        or not isinstance(candidate_identity, dict)
        or candidate_identity.get("finding") != policy_identity["finding"]
        or not isinstance(candidate_first, dict)
        or candidate_first.get("firstRealCandle") != policy["boundary"]
        or candidate_first.get("startBoundary") != "asset-identity-not-before"
    ):
        _fail("USTC bootstrap research-override identity projection drifted")
    authority = {
        "schemaVersion": IDENTITY_BOUNDARY_SCHEMA,
        "baseSymbol": "USTC",
        "replacementContractSource": "bybit_spot",
        "replacementAdapterSource": "bybit_spot",
        "replacementMarketSymbol": "USTCUSDT",
        "boundary": policy["boundary"],
        "boundaryMs": policy["boundaryMs"],
        "identityBoundarySource": policy["identityBoundarySource"],
        "discoveryPlan": _file_ref(discovery_path, discovery_raw),
        "discoveryRequestedStart": frame["requestedStart"],
        "discoveryActionSourceSegment": copy.deepcopy(action_segments[0]),
        "discoveryFrameSourceSegment": copy.deepcopy(frame_segments[0]),
        "researchEvidence": _file_ref(
            research_path,
            research_raw,
            symbolRecordSha256=_sha256_json(record),
        ),
        "identitySource": {
            **copy.deepcopy(policy_identity),
            "firstRealCandle": candidate_first["firstRealCandle"],
            "startBoundary": candidate_first["startBoundary"],
        },
    }
    return _validate_identity_boundaries([authority])[0]


def _derive_identity_boundary_authorities(
    plan: Mapping[str, Any],
) -> list[dict[str, Any]]:
    contract = plan.get("contract")
    bindings = contract.get("bindings") if isinstance(contract, dict) else None
    orchestration_ref = bindings.get("orchestration") if isinstance(bindings, dict) else None
    if (
        not isinstance(orchestration_ref, dict)
        or set(orchestration_ref) != {"path", "sha256"}
        or not Path(str(orchestration_ref.get("path") or "")).is_absolute()
        or not _is_sha256(orchestration_ref.get("sha256"))
    ):
        _fail("v8 plan orchestration binding is malformed")
    orchestration_path = Path(orchestration_ref["path"])
    orchestration_raw, orchestration = _snapshot_json(orchestration_path)
    if (
        _sha256_bytes(orchestration_raw) != orchestration_ref["sha256"]
        or not isinstance(orchestration, dict)
        or not isinstance(orchestration.get("bootstrapPlan"), dict)
    ):
        _fail("v8 orchestration bytes/bootstrap binding drifted")
    bootstrap = orchestration["bootstrapPlan"]
    if (
        not Path(str(bootstrap.get("path") or "")).is_absolute()
        or not _is_sha256(bootstrap.get("sha256"))
        or bootstrap.get("sha256") != bindings.get("bootstrapPlanSha256")
    ):
        _fail("orchestration bootstrap-plan binding is malformed")
    return [
        _identity_boundary_authority_from_discovery(
            Path(bootstrap["path"]), expected_sha256=str(bootstrap["sha256"])
        )
    ]


def _closed_failed_collection_inventory(root: Path) -> dict[str, Any]:
    root = _reject_reparse_components(root, require_final=True)
    root_value = _lstat_non_reparse(root, "failed collection root")
    if not stat.S_ISDIR(root_value.st_mode):
        _fail("failed collection root is not a directory")
    entries: list[dict[str, Any]] = []
    actual_directories: set[str] = set()
    pending = [root]
    while pending:
        directory = pending.pop()
        for entry in os.scandir(directory):
            path = _absolute_lexical(Path(entry.path))
            _assert_resolved_within(root, path, candidate_must_exist=True)
            value = _lstat_non_reparse(path, "failed collection inventory entry")
            relative = path.relative_to(root).as_posix()
            if stat.S_ISDIR(value.st_mode):
                actual_directories.add(relative)
                pending.append(path)
            elif stat.S_ISREG(value.st_mode):
                raw = _read_stable_bytes(path, trusted_root=root)
                entries.append(
                    {
                        "path": relative,
                        "bytes": len(raw),
                        "sha256": _sha256_bytes(raw),
                    }
                )
            else:
                _fail("failed collection contains an unsupported filesystem entry")
    entries.sort(key=lambda item: item["path"])
    if actual_directories != {"raw", "receipts"}:
        _fail("failed collection directory inventory is not closed")
    raw_files = sum(item["path"].startswith("raw/") for item in entries)
    receipt_files = sum(item["path"].startswith("receipts/") for item in entries)
    return {
        "rawFiles": raw_files,
        "receiptFiles": receipt_files,
        "files": len(entries),
        "bytes": sum(int(item["bytes"]) for item in entries),
        "treeSha256": _sha256_json(entries),
    }


def _snapshot_superseded_collection_attempt(
    manifest_path: Path, evidence_root: Path, *, production: bool
) -> dict[str, Any]:
    manifest_path = _reject_reparse_components(manifest_path, require_final=True)
    evidence_root = _reject_reparse_components(evidence_root, require_final=True)
    manifest_raw, envelope = _snapshot_json(manifest_path)
    if (
        not isinstance(envelope, dict)
        or set(envelope) != {"schemaVersion", "status", "manifestSha256", "manifest"}
        or envelope.get("schemaVersion")
        != SUPERSEDED_MANIFEST_ENVELOPE_SCHEMA
        or envelope.get("status") != "pending-collection"
        or envelope.get("manifestSha256") != _sha256_json(envelope.get("manifest"))
    ):
        _fail("superseded manifest is not the frozen retry01 collection")
    if production and (
        not str(manifest_path).replace("\\", "/").endswith(
            "/validation/evidence/" + FROZEN_FAILED_COLLECTION["manifestFileName"]
        )
        or len(manifest_raw) != FROZEN_FAILED_COLLECTION["manifestBytes"]
        or _sha256_bytes(manifest_raw) != FROZEN_FAILED_COLLECTION["manifestSha256"]
        or envelope["manifestSha256"]
        != FROZEN_FAILED_COLLECTION["manifestSemanticSha256"]
        or not str(evidence_root).replace("\\", "/").endswith(
            "/validation/evidence/" + FROZEN_FAILED_COLLECTION["evidenceRootName"]
        )
    ):
        _fail("superseded retry01 manifest/root binding drifted")
    inventory = _closed_failed_collection_inventory(evidence_root)
    manifest_inner = envelope.get("manifest")
    expected_manifest_keys = {
        "schemaVersion", "status", "collectionAttemptId", "bindings", "policy",
        "identityBoundaries", "supersedesCollectionAttempt", "histories",
        "identities", "overrides", "requests", "counts",
    }
    if (
        not isinstance(manifest_inner, dict)
        or set(manifest_inner) != expected_manifest_keys
        or manifest_inner.get("schemaVersion")
        != "v9-repair-source-override-collection-manifest-v2"
        or manifest_inner.get("status") != "pending-collection"
        or not _is_sha256(manifest_inner.get("collectionAttemptId"))
        or manifest_inner.get("policy", {}).get("policySha256")
        != "2f66cbb3c4a502a6a43ab2423b8843ac3acd99e6f523f86f47dfc4a3d5c78e06"
        or not isinstance(manifest_inner.get("requests"), list)
        or len(manifest_inner["requests"]) != 93
        or not isinstance(manifest_inner.get("overrides"), list)
        or len(manifest_inner["overrides"]) != 20
        or manifest_inner.get("counts") != {
            "overrides": 20,
            "identityArtifacts": 5,
            "repairCandleArtifacts": 48,
            "boundaryCandleArtifacts": 40,
            "candleArtifacts": 88,
            "artifacts": 93,
            "expectedMinutes": 31_031,
            "originalJobsSuperseded": 115,
        }
    ):
        _fail("superseded retry01 manifest graph is malformed")
    previous = _validate_previous_superseded_collection_attempt(
        manifest_inner.get("supersedesCollectionAttempt"), production=production
    )
    requests = manifest_inner["requests"]
    overrides = manifest_inner["overrides"]
    if (
        len({item.get("requestId") for item in requests if isinstance(item, dict)})
        != 93
        or len({item.get("overrideId") for item in overrides if isinstance(item, dict)})
        != 20
    ):
        _fail("superseded retry01 request/override IDs are not unique")
    request_by_id = {
        str(item["requestId"]): item for item in requests if isinstance(item, dict)
    }
    payload_by_id: dict[str, Any] = {}
    rows_by_id: dict[str, list[dict[str, Any]]] = {}
    for request_id, request in request_by_id.items():
        raw_path = _secure_child(
            evidence_root, "raw", f"{request_id}.json.raw", must_exist=True
        )
        receipt_path = _secure_child(
            evidence_root, "receipts", f"{request_id}.receipt.json", must_exist=True
        )
        raw = _read_stable_bytes(raw_path, trusted_root=evidence_root)
        receipt_raw, receipt = _snapshot_json(
            receipt_path, trusted_root=evidence_root
        )
        if (
            not isinstance(receipt, dict)
            or receipt.get("rawPath") != str(_absolute_lexical(raw_path))
        ):
            _fail("superseded retry01 receipt does not bind its frozen raw path")
        _, payload, normalized = _artifact_from_raw(
            request,
            {
                "body": raw,
                "bodyPath": str(_absolute_lexical(raw_path)),
                "receiptBytes": receipt_raw,
                "receiptPath": str(_absolute_lexical(receipt_path)),
            },
            collection_attempt_id=str(manifest_inner["collectionAttemptId"]),
            expected_receipt_schema=SUPERSEDED_RAW_RECEIPT_SCHEMA,
        )
        payload_by_id[request_id] = payload
        if normalized is not None:
            rows_by_id[request_id] = normalized
    minimum_by_identity: dict[str, int] = {}
    for override in overrides:
        identity_id = str(override["identityRequestId"])
        minimum_by_identity[identity_id] = min(
            minimum_by_identity.get(identity_id, int(override["startMs"])),
            int(override["startMs"]),
        )
    boundaries = manifest_inner.get("identityBoundaries")
    boundary = boundaries[0] if isinstance(boundaries, list) and boundaries else None
    for identity_id, minimum in minimum_by_identity.items():
        request = request_by_id.get(identity_id)
        if not isinstance(request, dict) or request.get("kind") != "identity":
            _fail("superseded retry01 identity ownership drifted")
        _identity_summary(
            request,
            payload_by_id[identity_id],
            minimum,
            identity_boundary=(
                boundary if request.get("contractSource") == "bybit_spot" else None
            ),
        )
    failed_projections: list[dict[str, Any]] = []
    for override in overrides:
        rejected_rule = {
            "baseSymbol": override["baseSymbol"],
            "start": override["start"],
            "end": override["end"],
            "originalContractSource": override["originalContractSource"],
            "originalAdapterSource": override["originalAdapterSource"],
            "originalMarketSymbol": override["originalMarketSymbol"],
            "replacementContractSource": override["replacementContractSource"],
            "replacementAdapterSource": override["replacementAdapterSource"],
            "replacementMarketSymbol": override["replacementMarketSymbol"],
            "priceFactor": override["priceFactor"],
        }
        for side in ("previous", "following"):
            request_id = str(override["boundaryRequestIds"][side])
            request = request_by_id.get(request_id)
            rows = rows_by_id.get(request_id)
            if (
                not isinstance(request, dict)
                or request.get("kind") != f"boundary-{side}"
                or request.get("ownerOverrideId") != override.get("overrideId")
                or not isinstance(rows, list)
                or len(rows) != 1
            ):
                _fail("superseded retry01 boundary ownership/coverage drifted")
            comparison = _boundary_comparison_projection(
                override["originalBoundaryRows"][side],
                rows[0],
                f"{override['baseSymbol']} {side}",
            )
            if (
                _decimal(comparison["maximumRatio"], "failed boundary maximum")
                > MAX_BOUNDARY_RATIO
            ):
                failed_projections.append(
                    {
                        "overrideId": override["overrideId"],
                        "baseSymbol": override["baseSymbol"],
                        "originalGapId": override["originalGapId"],
                        "start": override["start"],
                        "end": override["end"],
                        "rejectedRule": rejected_rule,
                        "side": side,
                        "requestId": request_id,
                        "canonicalUrl": request["canonicalUrl"],
                        "original": comparison["original"],
                        "replacement": comparison["replacement"],
                        "fieldRatios": comparison["fieldRatios"],
                        "maximumRatio": comparison["maximumRatio"],
                        "threshold": "0.01",
                        "disposition": SUPERSEDED_COLLECTION_DISPOSITION,
                    }
                )
    failed_projections.sort(
        key=lambda item: (item["baseSymbol"], item["start"], item["side"])
    )
    if len(failed_projections) != 3:
        _fail("superseded retry01 does not have exactly three >1% boundary failures")
    if production and (
        inventory
        != {
            key: FROZEN_FAILED_COLLECTION[key]
            for key in ("rawFiles", "receiptFiles", "files", "bytes", "treeSha256")
        }
        or failed_projections
        != [copy.deepcopy(value) for value in FROZEN_FAILED_BOUNDARY_PROJECTIONS]
    ):
        _fail("superseded retry01 closed inventory/failure projection drifted")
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
        "collectionAttemptId": manifest_inner["collectionAttemptId"],
        "collectionCompletedRequests": 93,
        "totalRequests": 93,
        "publishedArtifacts": {
            "report": False, "overrideContract": False, "bundle": False,
        },
        "error": SUPERSEDED_COLLECTION_ERROR,
        "failedBoundaryProjections": failed_projections,
        "failedBoundaryProjectionsSha256": _sha256_json(failed_projections),
        "supersedesPreviousCollectionAttempt": previous,
        "artifactsAdopted": False,
    }
    return _validate_superseded_collection_attempt(attempt, production=production)


def _replay_external_authorities(manifest: Mapping[str, Any]) -> None:
    boundaries = _validate_identity_boundaries(manifest.get("identityBoundaries"))
    boundary = boundaries[0]
    replayed = _identity_boundary_authority_from_discovery(
        Path(boundary["discoveryPlan"]["path"]),
        expected_sha256=str(boundary["discoveryPlan"]["sha256"]),
    )
    if replayed != boundary:
        _fail("USTC identity-boundary authority changed after manifest creation")
    superseded = _validate_superseded_collection_attempt(
        manifest.get("supersedesCollectionAttempt"),
        production=(
            manifest.get("bindings", {}).get("frozenV8Plan", {}).get("sha256")
            == FROZEN_PRODUCTION_V8_PLAN_SHA256
        ),
    )
    production = (
        manifest.get("bindings", {}).get("frozenV8Plan", {}).get("sha256")
        == FROZEN_PRODUCTION_V8_PLAN_SHA256
    )
    replayed_attempt = _snapshot_superseded_collection_attempt(
        Path(superseded["manifest"]["path"]),
        Path(superseded["evidenceRoot"]),
        production=production,
    )
    if replayed_attempt != superseded:
        _fail("superseded collection audit changed after manifest creation")


def _iter_json_array_text(handle: io.TextIOBase, label: str) -> Iterator[Any]:
    decoder = json.JSONDecoder(object_pairs_hook=lambda pairs: _pairs_unique(pairs, label))
    buffer = ""
    offset = 0
    eof = False

    def refill() -> bool:
        nonlocal buffer, offset, eof
        if eof:
            return False
        if offset:
            buffer = buffer[offset:]
            offset = 0
        chunk = handle.read(64 * 1024)
        if chunk:
            buffer += chunk
            return True
        eof = True
        return False

    refill()
    while True:
        while offset < len(buffer) and buffer[offset].isspace():
            offset += 1
        if offset < len(buffer):
            break
        if not refill():
            _fail(f"{label} is empty")
    if buffer[offset] != "[":
        _fail(f"{label} is not a top-level JSON array")
    offset += 1
    expect_value = True
    while True:
        while True:
            while offset < len(buffer) and buffer[offset].isspace():
                offset += 1
            if offset < len(buffer) or not refill():
                break
        if offset >= len(buffer):
            _fail(f"{label} is unterminated")
        marker = buffer[offset]
        if marker == "]":
            offset += 1
            break
        if not expect_value:
            if marker != ",":
                _fail(f"{label} has invalid array punctuation")
            offset += 1
            expect_value = True
            continue
        while True:
            try:
                value, end = decoder.raw_decode(buffer, offset)
                break
            except json.JSONDecodeError as error:
                if refill():
                    continue
                raise V9OverrideEvidenceError(f"{label} is invalid JSON: {error}") from error
        offset = end
        expect_value = False
        yield value
    while True:
        while offset < len(buffer) and buffer[offset].isspace():
            offset += 1
        if offset < len(buffer):
            _fail(f"{label} has trailing bytes")
        if not refill():
            break


def _pairs_unique(pairs: list[tuple[str, Any]], label: str) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            _fail(f"{label} contains duplicate key {key!r}")
        value[key] = item
    return value


class _HashingRaw(io.RawIOBase):
    def __init__(self, raw: io.RawIOBase, digest: Any) -> None:
        self.raw = raw
        self.digest = digest

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: bytearray) -> int:
        data = self.raw.read(len(buffer))
        if not data:
            return 0
        buffer[: len(data)] = data
        self.digest.update(data)
        return len(data)


def _read_history_neighbours(
    binding: Mapping[str, Any], required_timestamps: set[int]
) -> dict[int, dict[str, Any]]:
    path = _reject_reparse_components(
        Path(str(binding["path"])), require_final=True
    )
    lexical = _lstat_non_reparse(path, "bound history")
    if not stat.S_ISREG(lexical.st_mode):
        _fail(f"bound history is not a regular non-reparse file: {path}")
    digest = hashlib.sha256()
    rows: dict[int, dict[str, Any]] = {}
    count = 0
    first: int | None = None
    previous: int | None = None
    with path.open("rb", buffering=0) as raw_handle:
        before = os.fstat(raw_handle.fileno())
        if _stat_identity(before) != _stat_identity(lexical):
            _fail(f"TOCTOU detected while opening bound history: {path}")
        hashing = _HashingRaw(raw_handle, digest)
        buffered = io.BufferedReader(hashing)
        text = io.TextIOWrapper(buffered, encoding="utf-8", newline="")
        try:
            for row in _iter_json_array_text(text, str(path)):
                if not isinstance(row, dict) or "time" not in row:
                    _fail(f"bound history row is malformed: {path}")
                try:
                    timestamp = int(row["time"]) * 1000
                except (TypeError, ValueError) as error:
                    raise V9OverrideEvidenceError(
                        f"bound history timestamp is invalid: {path}"
                    ) from error
                if (
                    timestamp < 0
                    or timestamp % INTERVAL_MS
                    or (previous is not None and timestamp <= previous)
                ):
                    _fail(f"bound history timestamps are not strictly increasing: {path}")
                if first is None:
                    first = timestamp
                previous = timestamp
                count += 1
                if timestamp in required_timestamps:
                    rows[timestamp] = copy.deepcopy(row)
        finally:
            text.detach()
        after = os.fstat(raw_handle.fileno())
    _reject_reparse_components(path, require_final=True)
    current = _lstat_non_reparse(path, "bound history")
    if (
        _stat_identity(before) != _stat_identity(after)
        or _stat_identity(after) != _stat_identity(current)
        or int(binding["bytes"]) != int(before.st_size)
        or digest.hexdigest() != binding["sha256"]
        or count != int(binding["count"])
        or binding.get("start") != _iso_ms(int(first))
        or binding.get("end") != _iso_ms(int(previous))
    ):
        _fail(f"bound history snapshot/hash/count drifted: {path}")
    if set(rows) != required_timestamps:
        _fail(f"bound history lacks required neighbour minutes: {path}")
    return rows


def _load_frozen_and_neighbours(
    plan_path: Path, result_path: Path
) -> tuple[bytes, dict[str, Any], bytes, dict[str, Any], dict[str, dict[int, Any]]]:
    plan_raw, plan = _snapshot_json(plan_path)
    result_raw, result = _snapshot_json(result_path)
    plan_ref = _file_ref(
        plan_path,
        plan_raw,
        schemaVersion=plan.get("schemaVersion"),
        status=plan.get("status"),
        contractSha256=plan.get("contractSha256"),
    )
    result_ref = _file_ref(
        result_path,
        result_raw,
        schemaVersion=result.get("schemaVersion"),
        status=result.get("status"),
        contractSha256=result.get("contractSha256"),
        executionId=result.get("executionId"),
        historyIndexStateCommitted=result.get("historyIndexStateCommitted"),
        repairPlanSha256=result.get("repairPlanSha256"),
    )
    _validate_frozen_inputs(plan, result, plan_ref, result_ref)
    bindings = _history_binding_map(plan)
    required: dict[str, set[int]] = defaultdict(set)
    for rule in DEFAULT_POLICY["rules"]:
        start = _parse_iso_ms(rule["start"])
        end = _parse_iso_ms(rule["end"])
        required[str(rule["baseSymbol"])].update({start - INTERVAL_MS, end})
    neighbours = {
        base: _read_history_neighbours(bindings[base], timestamps)
        for base, timestamps in sorted(required.items())
    }
    return plan_raw, plan, result_raw, result, neighbours


def _publish_immutable(
    path: Path,
    raw: bytes,
    *,
    fault_after_bytes: int | None = None,
    trusted_root: Path | None = None,
    after_parent_snapshot: Callable[[Path], None] | None = None,
) -> None:
    path = _absolute_lexical(path)
    lexical_root: Path | None = None
    if trusted_root is not None:
        lexical_root = _reject_reparse_components(
            trusted_root, require_final=True
        )
        try:
            path.relative_to(lexical_root)
        except ValueError as error:
            raise V9OverrideEvidenceError(
                "immutable evidence destination escapes its evidence root"
            ) from error
        _assert_resolved_within(
            lexical_root, path, candidate_must_exist=False
        )
    _ensure_secure_directory(path.parent)
    if lexical_root is not None:
        directory_chain = _capture_directory_chain(lexical_root, path.parent)

        def recheck_parent() -> None:
            _recheck_directory_chain(lexical_root, directory_chain)

    else:
        parent_path, parent_identity = _directory_snapshot(path.parent)

        def recheck_parent() -> None:
            current = _lstat_non_reparse(parent_path, "publication parent")
            if (
                not stat.S_ISDIR(current.st_mode)
                or _object_identity(current) != parent_identity
            ):
                _fail(f"publication parent identity changed: {parent_path}")

    if after_parent_snapshot is not None:
        after_parent_snapshot(path.parent)
    recheck_parent()
    _reject_reparse_components(path)
    if os.path.lexists(path):
        existing = _read_stable_bytes(path, trusted_root=lexical_root)
        if existing != raw:
            _fail(f"refusing to overwrite different immutable evidence: {path}")
        recheck_parent()
        return
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = _absolute_lexical(temporary_name)
    published = False
    descriptor_open = True
    try:
        recheck_parent()
        temporary_lstat = _lstat_non_reparse(temporary, "temporary evidence file")
        temporary_fstat = os.fstat(descriptor)
        if (
            not stat.S_ISREG(temporary_lstat.st_mode)
            or _stat_identity(temporary_lstat) != _stat_identity(temporary_fstat)
        ):
            _fail("temporary evidence file identity drifted after creation")
        with os.fdopen(descriptor, "wb") as handle:
            descriptor_open = False
            if fault_after_bytes is None:
                handle.write(raw)
            else:
                handle.write(raw[:fault_after_bytes])
                handle.flush()
                os.fsync(handle.fileno())
                raise OSError("injected partial-write failure")
            handle.flush()
            os.fsync(handle.fileno())
            written = os.fstat(handle.fileno())
            if int(written.st_size) != len(raw):
                _fail("temporary evidence file length drifted before publication")
        recheck_parent()
        current_temporary = _lstat_non_reparse(
            temporary, "temporary evidence file"
        )
        if (
            not stat.S_ISREG(current_temporary.st_mode)
            or _stat_identity(current_temporary) != _stat_identity(written)
        ):
            _fail("temporary evidence file changed before publication")
        try:
            os.link(temporary, path)
            published = True
        except FileExistsError:
            existing = _read_stable_bytes(path, trusted_root=lexical_root)
            if existing != raw:
                _fail(f"immutable evidence publication raced with different bytes: {path}")
        recheck_parent()
        _reject_reparse_components(path, require_final=True)
        if lexical_root is not None:
            _assert_resolved_within(
                lexical_root, path, candidate_must_exist=True
            )
        target_lstat = _lstat_non_reparse(path, "published evidence file")
        if not stat.S_ISREG(target_lstat.st_mode):
            _fail(f"published evidence target is not a regular file: {path}")
        if published and _object_identity(target_lstat) != _object_identity(written):
            _fail("published evidence file identity differs from temporary file")
        if _read_stable_bytes(path, trusted_root=lexical_root) != raw:
            _fail(f"published evidence bytes drifted: {path}")
        recheck_parent()
        try:
            directory_descriptor = os.open(path.parent, os.O_RDONLY)
        except OSError:
            directory_descriptor = None
        if directory_descriptor is not None:
            try:
                os.fsync(directory_descriptor)
            except OSError:
                pass
            finally:
                os.close(directory_descriptor)
    finally:
        if descriptor_open:
            try:
                os.close(descriptor)
            except OSError:
                pass
        try:
            recheck_parent()
        except V9OverrideEvidenceError:
            # Never follow a swapped parent merely to clean up a temporary name.
            pass
        else:
            if os.path.lexists(temporary):
                temporary_value = _lstat_non_reparse(
                    temporary, "temporary evidence cleanup file"
                )
                if stat.S_ISREG(temporary_value.st_mode):
                    temporary.unlink()


def _manifest_envelope(manifest: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": MANIFEST_ENVELOPE_SCHEMA,
        "status": "pending-collection",
        "manifestSha256": _sha256_json(manifest),
        "manifest": copy.deepcopy(dict(manifest)),
    }


def _load_manifest(path: Path) -> tuple[bytes, dict[str, Any], dict[str, Any]]:
    raw, envelope = _snapshot_json(path)
    if (
        not isinstance(envelope, dict)
        or set(envelope) != {"schemaVersion", "status", "manifestSha256", "manifest"}
        or envelope.get("schemaVersion") != MANIFEST_ENVELOPE_SCHEMA
        or envelope.get("status") != "pending-collection"
        or envelope.get("manifestSha256") != _sha256_json(envelope.get("manifest"))
        or raw != _canonical_bytes(envelope)
    ):
        _fail("manifest envelope/file bytes are not canonical")
    return raw, envelope, envelope["manifest"]


def _protected_evidence_root(root: Path) -> None:
    lexical = _reject_reparse_components(root)
    if os.path.lexists(lexical):
        value = _lstat_non_reparse(lexical, "evidence root")
        if not stat.S_ISDIR(value.st_mode):
            _fail("evidence root must be a non-reparse directory")
    normalized = str(lexical).replace("/", "\\").lower()
    protected_markers = (
        "\\validation\\staging\\",
        "\\validation\\market_cache\\",
        "\\public\\data\\history\\",
        "\\public-runtime\\data\\history\\",
    )
    if any(marker in normalized + "\\" for marker in protected_markers):
        _fail("evidence root must be independent of stage/history/cache roots")


def _fetch_http_raw(url: str) -> tuple[int, str, str, bytes]:
    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": "BitLanglangV9OverrideEvidence/1.0",
            "Accept": "application/json",
        },
    )
    try:
        response = urllib.request.urlopen(request, timeout=45)
    except urllib.error.HTTPError as error:
        status = int(error.code)
        final_url = str(error.geturl())
        content_type = str(error.headers.get("Content-Type", ""))
        body = error.read(MAX_RAW_BODY_BYTES + 1)
        return status, final_url, content_type, body
    with response:
        status = int(response.getcode())
        final_url = str(response.geturl())
        content_type = str(response.headers.get("Content-Type", ""))
        body = response.read(MAX_RAW_BODY_BYTES + 1)
    return status, final_url, content_type, body


def _collect_one(
    evidence_root: Path,
    request: Mapping[str, Any],
    *,
    collection_attempt_id: str,
    fetcher: Callable[[str], tuple[int, str, str, bytes]] = _fetch_http_raw,
) -> dict[str, Any]:
    evidence_root = _ensure_secure_directory(evidence_root)
    _protected_evidence_root(evidence_root)
    raw_root = _secure_child(evidence_root, "raw")
    receipt_root = _secure_child(evidence_root, "receipts")
    _ensure_secure_directory(raw_root)
    _ensure_secure_directory(receipt_root)
    raw_chain = _capture_directory_chain(evidence_root, raw_root)
    receipt_chain = _capture_directory_chain(evidence_root, receipt_root)
    request_id = str(request["requestId"])
    raw_path = _secure_child(
        evidence_root, "raw", f"{request_id}.json.raw"
    )
    receipt_path = _secure_child(
        evidence_root, "receipts", f"{request_id}.receipt.json"
    )
    raw_exists = os.path.lexists(raw_path)
    receipt_exists = os.path.lexists(receipt_path)
    if raw_exists != receipt_exists:
        _fail(f"partial raw/receipt pair exists; use a new evidence root: {request_id}")
    if raw_exists:
        body = _read_stable_bytes(
            raw_path,
            trusted_root=evidence_root,
            maximum_bytes=MAX_RAW_BODY_BYTES,
        )
        receipt_bytes = _read_stable_bytes(
            receipt_path, trusted_root=evidence_root
        )
        _recheck_directory_chain(evidence_root, raw_chain)
        _recheck_directory_chain(evidence_root, receipt_chain)
        return {
            "body": body,
            "bodyPath": str(raw_path),
            "receiptBytes": receipt_bytes,
            "receiptPath": str(receipt_path),
        }
    status, final_url, content_type, body = fetcher(str(request["canonicalUrl"]))
    if len(body) > MAX_RAW_BODY_BYTES:
        _fail(f"HTTP response exceeds the frozen raw-body cap: {request_id}")
    # Body is published before any JSON/envelope parsing.
    _recheck_directory_chain(evidence_root, raw_chain)
    _recheck_directory_chain(evidence_root, receipt_chain)
    _publish_immutable(raw_path, body, trusted_root=evidence_root)
    _recheck_directory_chain(evidence_root, raw_chain)
    _recheck_directory_chain(evidence_root, receipt_chain)
    stable_body = _read_stable_bytes(
        raw_path,
        trusted_root=evidence_root,
        maximum_bytes=MAX_RAW_BODY_BYTES,
    )
    if stable_body != body:
        _fail(f"raw body changed immediately after publication: {request_id}")
    receipt = {
        "schemaVersion": RAW_RECEIPT_SCHEMA,
        "collectionAttemptId": collection_attempt_id,
        "requestId": request_id,
        "canonicalUrl": request["canonicalUrl"],
        "finalUrl": final_url,
        "httpStatus": status,
        "contentType": content_type,
        "rawPath": str(raw_path),
        "rawBytes": len(body),
        "rawSha256": _sha256_bytes(body),
    }
    receipt_bytes = _canonical_bytes(receipt)
    _recheck_directory_chain(evidence_root, raw_chain)
    _recheck_directory_chain(evidence_root, receipt_chain)
    _publish_immutable(
        receipt_path, receipt_bytes, trusted_root=evidence_root
    )
    _recheck_directory_chain(evidence_root, raw_chain)
    _recheck_directory_chain(evidence_root, receipt_chain)
    # Parsing is deliberately deferred to pure report construction.
    return {
        "body": stable_body,
        "bodyPath": str(raw_path),
        "receiptBytes": _read_stable_bytes(
            receipt_path, trusted_root=evidence_root
        ),
        "receiptPath": str(receipt_path),
    }


def _raw_artifacts_and_snapshot_from_disk(
    evidence_root: Path, requests: Sequence[Mapping[str, Any]]
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    file_snapshots: list[dict[str, Any]] = []
    root = _reject_reparse_components(evidence_root, require_final=True)
    _protected_evidence_root(root)
    raw_root = _secure_child(root, "raw", must_exist=True)
    receipt_root = _secure_child(root, "receipts", must_exist=True)
    raw_chain = _capture_directory_chain(root, raw_root)
    receipt_chain = _capture_directory_chain(root, receipt_root)
    for request in requests:
        request_id = str(request["requestId"])
        raw_path = _secure_child(
            root, "raw", f"{request_id}.json.raw", must_exist=True
        )
        receipt_path = _secure_child(
            root,
            "receipts",
            f"{request_id}.receipt.json",
            must_exist=True,
        )
        body, body_identity = _read_stable_snapshot(
            raw_path,
            trusted_root=root,
            maximum_bytes=MAX_RAW_BODY_BYTES,
        )
        receipt_bytes, receipt_identity = _read_stable_snapshot(
            receipt_path, trusted_root=root
        )
        result[request_id] = {
            "body": body,
            "bodyPath": str(raw_path),
            "receiptBytes": receipt_bytes,
            "receiptPath": str(receipt_path),
        }
        file_snapshots.extend(
            (
                {
                    "kind": "raw",
                    "path": raw_path,
                    "identity": body_identity,
                    "bytes": len(body),
                    "sha256": _sha256_bytes(body),
                },
                {
                    "kind": "receipt",
                    "path": receipt_path,
                    "identity": receipt_identity,
                    "bytes": len(receipt_bytes),
                    "sha256": _sha256_bytes(receipt_bytes),
                },
            )
        )
        _recheck_directory_chain(root, raw_chain)
        _recheck_directory_chain(root, receipt_chain)
    return result, {
        "root": root,
        "rawDirectoryChain": raw_chain,
        "receiptDirectoryChain": receipt_chain,
        "files": tuple(file_snapshots),
    }


def _raw_artifacts_from_disk(
    evidence_root: Path, requests: Sequence[Mapping[str, Any]]
) -> dict[str, dict[str, Any]]:
    return _raw_artifacts_and_snapshot_from_disk(evidence_root, requests)[0]


def _recheck_raw_artifact_tree_snapshot(
    evidence_root: Path, snapshot: Mapping[str, Any]
) -> None:
    """Stable-reopen the exact raw tree observed at verify start."""
    root = _reject_reparse_components(evidence_root, require_final=True)
    if snapshot.get("root") != root:
        _fail("raw artifact snapshot root drifted")
    raw_chain = snapshot.get("rawDirectoryChain")
    receipt_chain = snapshot.get("receiptDirectoryChain")
    files = snapshot.get("files")
    if (
        not isinstance(raw_chain, tuple)
        or not isinstance(receipt_chain, tuple)
        or not isinstance(files, tuple)
    ):
        _fail("raw artifact tree snapshot is malformed")
    _recheck_directory_chain(root, raw_chain)
    _recheck_directory_chain(root, receipt_chain)
    for item in files:
        if not isinstance(item, dict) or set(item) != {
            "kind",
            "path",
            "identity",
            "bytes",
            "sha256",
        }:
            _fail("raw artifact file snapshot is malformed")
        if item["kind"] not in {"raw", "receipt"}:
            _fail("raw artifact file snapshot kind drifted")
        path = item["path"]
        expected_bytes = item["bytes"]
        if (
            not isinstance(path, Path)
            or not isinstance(expected_bytes, int)
            or isinstance(expected_bytes, bool)
            or expected_bytes < 0
            or not _is_sha256(item["sha256"])
        ):
            _fail("raw artifact file snapshot values are malformed")
        _recheck_directory_chain(root, raw_chain)
        _recheck_directory_chain(root, receipt_chain)
        raw, identity = _read_stable_snapshot(
            path,
            trusted_root=root,
            maximum_bytes=expected_bytes,
        )
        if (
            identity != item["identity"]
            or len(raw) != expected_bytes
            or _sha256_bytes(raw) != item["sha256"]
        ):
            _fail(f"raw/receipt file changed across offline verify: {path}")
        _recheck_directory_chain(root, raw_chain)
        _recheck_directory_chain(root, receipt_chain)


def _verify_evidence_tree_inventory(
    evidence_root: Path, requests: Sequence[Mapping[str, Any]]
) -> None:
    """Reject every unbound entry; verification is over one closed evidence tree."""
    root = _reject_reparse_components(evidence_root, require_final=True)
    root_value = _lstat_non_reparse(root, "evidence root")
    if not stat.S_ISDIR(root_value.st_mode):
        _fail("evidence root inventory target is not a directory")
    expected_directories = {"raw", "receipts"}
    expected_files = {"report.json", "override-contract.json", "bundle.json"}
    for request in requests:
        request_id = str(request["requestId"])
        expected_files.add(f"raw/{request_id}.json.raw")
        expected_files.add(f"receipts/{request_id}.receipt.json")

    actual_directories: set[str] = set()
    actual_files: set[str] = set()
    directory_snapshots: list[tuple[Path, tuple[int, int, int, int]]] = [
        (root, _object_identity(root_value))
    ]
    pending = [root]
    while pending:
        directory = pending.pop()
        directory_value = _lstat_non_reparse(directory, "evidence directory")
        if not stat.S_ISDIR(directory_value.st_mode):
            _fail(f"evidence inventory entry is not a directory: {directory}")
        try:
            entries = list(os.scandir(directory))
        except OSError as error:
            raise V9OverrideEvidenceError(
                f"cannot enumerate evidence directory: {directory}"
            ) from error
        for entry in entries:
            path = _absolute_lexical(Path(entry.path))
            value = _lstat_non_reparse(path, "evidence inventory entry")
            _assert_resolved_within(root, path, candidate_must_exist=True)
            relative = path.relative_to(root).as_posix()
            if stat.S_ISDIR(value.st_mode):
                actual_directories.add(relative)
                directory_snapshots.append((path, _object_identity(value)))
                pending.append(path)
            elif stat.S_ISREG(value.st_mode):
                actual_files.add(relative)
            else:
                _fail(f"unsupported evidence filesystem entry: {relative}")
    if actual_directories != expected_directories:
        _fail(
            "evidence directory inventory is not exact: "
            f"missing={sorted(expected_directories - actual_directories)} "
            f"extra={sorted(actual_directories - expected_directories)}"
        )
    if actual_files != expected_files:
        _fail(
            "evidence file inventory is not exact: "
            f"missing={sorted(expected_files - actual_files)} "
            f"extra={sorted(actual_files - expected_files)}"
        )
    for directory, expected_identity in directory_snapshots:
        current = _lstat_non_reparse(directory, "evidence inventory directory")
        if (
            not stat.S_ISDIR(current.st_mode)
            or _object_identity(current) != expected_identity
        ):
            _fail(f"evidence directory changed during inventory: {directory}")


def _binding_inputs_from_manifest(
    manifest: Mapping[str, Any],
) -> tuple[bytes, dict[str, Any], bytes, dict[str, Any], dict[str, dict[int, Any]]]:
    bindings = manifest["bindings"]
    plan_path = Path(bindings["frozenV8Plan"]["path"])
    result_path = Path(bindings["frozenV8IncompleteResult"]["path"])
    plan_raw, plan = _snapshot_json(plan_path)
    result_raw, result = _snapshot_json(result_path)
    if (
        len(plan_raw) != bindings["frozenV8Plan"]["bytes"]
        or _sha256_bytes(plan_raw) != bindings["frozenV8Plan"]["sha256"]
        or len(result_raw) != bindings["frozenV8IncompleteResult"]["bytes"]
        or _sha256_bytes(result_raw) != bindings["frozenV8IncompleteResult"]["sha256"]
    ):
        _fail("frozen v8 file bytes changed after manifest creation")
    required: dict[str, set[int]] = defaultdict(set)
    for override in manifest["overrides"]:
        required[override["baseSymbol"]].update(
            {
                int(override["startMs"]) - INTERVAL_MS,
                int(override["endExclusiveMs"]),
            }
        )
    history_by_base = {item["baseSymbol"]: item for item in manifest["histories"]}
    neighbours = {
        base: _read_history_neighbours(history_by_base[base], timestamps)
        for base, timestamps in sorted(required.items())
    }
    return plan_raw, plan, result_raw, result, neighbours


def _write_verified_outputs(
    evidence_root: Path,
    manifest_path: Path,
    manifest_raw: bytes,
    manifest_envelope_value: Mapping[str, Any],
    report: Mapping[str, Any],
) -> dict[str, Any]:
    evidence_root = _ensure_secure_directory(evidence_root)
    _protected_evidence_root(evidence_root)
    root_chain = _capture_directory_chain(evidence_root, evidence_root)
    report_value = report_envelope(report)
    contract_value = contract_envelope(report["overrideContract"])
    report_path = _secure_child(evidence_root, "report.json")
    contract_path = _secure_child(evidence_root, "override-contract.json")
    report_raw = _canonical_bytes(report_value)
    contract_raw = _canonical_bytes(contract_value)
    _recheck_directory_chain(evidence_root, root_chain)
    _publish_immutable(report_path, report_raw, trusted_root=evidence_root)
    _recheck_directory_chain(evidence_root, root_chain)
    _publish_immutable(contract_path, contract_raw, trusted_root=evidence_root)
    _recheck_directory_chain(evidence_root, root_chain)
    manifest_ref = _file_ref(
        manifest_path,
        manifest_raw,
        manifestSha256=manifest_envelope_value["manifestSha256"],
    )
    report_ref = _file_ref(
        report_path,
        report_raw,
        reportSha256=report_value["reportSha256"],
    )
    contract_ref = _file_ref(
        contract_path,
        contract_raw,
        contractSha256=contract_value["contractSha256"],
    )
    bundle = {
        "schemaVersion": BUNDLE_SCHEMA,
        "manifest": manifest_ref,
        "report": report_ref,
        "overrideContract": contract_ref,
        "artifacts": [
            {
                key: copy.deepcopy(item[key])
                for key in (
                    "artifactId",
                    "canonicalUrl",
                    "rawPath",
                    "rawBytes",
                    "rawSha256",
                    "receiptPath",
                    "receiptBytes",
                    "receiptSha256",
                )
            }
            for item in report["artifacts"]
        ],
        "counts": copy.deepcopy(report["counts"]),
    }
    bundle_value = bundle_envelope(bundle)
    bundle_path = _secure_child(evidence_root, "bundle.json")
    bundle_raw = _canonical_bytes(bundle_value)
    _recheck_directory_chain(evidence_root, root_chain)
    _publish_immutable(bundle_path, bundle_raw, trusted_root=evidence_root)
    _recheck_directory_chain(evidence_root, root_chain)
    return {
        "manifest": manifest_ref,
        "report": report_ref,
        "overrideContract": contract_ref,
        "bundle": _file_ref(
            bundle_path,
            bundle_raw,
            bundleSha256=bundle_value["bundleSha256"],
        ),
    }


def command_manifest(args: argparse.Namespace) -> dict[str, Any]:
    plan_path = _reject_reparse_components(Path(args.plan), require_final=True)
    result_path = _reject_reparse_components(Path(args.result), require_final=True)
    plan_raw, plan, result_raw, result, neighbours = _load_frozen_and_neighbours(
        plan_path, result_path
    )
    plan_ref = _file_ref(
        plan_path,
        plan_raw,
        schemaVersion=plan["schemaVersion"],
        status=plan["status"],
        contractSha256=plan["contractSha256"],
    )
    result_ref = _file_ref(
        result_path,
        result_raw,
        schemaVersion=result["schemaVersion"],
        status=result["status"],
        contractSha256=result["contractSha256"],
        executionId=result["executionId"],
        historyIndexStateCommitted=result["historyIndexStateCommitted"],
        repairPlanSha256=result["repairPlanSha256"],
    )
    identity_boundaries = _derive_identity_boundary_authorities(plan)
    workspace_root = _absolute_lexical(Path(__file__).parent.parent)
    superseded_attempt = _snapshot_superseded_collection_attempt(
        workspace_root
        / "validation"
        / "evidence"
        / FROZEN_FAILED_COLLECTION["manifestFileName"],
        workspace_root
        / "validation"
        / "evidence"
        / FROZEN_FAILED_COLLECTION["evidenceRootName"],
        production=True,
    )
    manifest = build_collection_manifest_core(
        plan,
        result,
        plan_ref,
        result_ref,
        neighbours,
        identity_boundaries=identity_boundaries,
        supersedes_collection_attempt=superseded_attempt,
    )
    envelope = _manifest_envelope(manifest)
    output = _absolute_lexical(Path(args.output))
    if output.name != RETRY_MANIFEST_FILE_NAME:
        _fail(f"production retry manifest must be named {RETRY_MANIFEST_FILE_NAME}")
    _protected_evidence_root(output.parent)
    raw = _canonical_bytes(envelope)
    _publish_immutable(output, raw)
    return _file_ref(
        output, raw, manifestSha256=envelope["manifestSha256"], counts=manifest["counts"]
    )


def command_collect(args: argparse.Namespace) -> dict[str, Any]:
    if not args.allow_network:
        _fail("collect requires the explicit --allow-network gate")
    manifest_path = _reject_reparse_components(
        Path(args.manifest), require_final=True
    )
    manifest_raw, manifest_envelope_value, manifest = _load_manifest(manifest_path)
    _, plan, _, result, neighbours = _binding_inputs_from_manifest(manifest)
    _replay_external_authorities(manifest)
    validate_collection_manifest(manifest, plan, result, neighbours)
    evidence_root = _absolute_lexical(Path(args.evidence_root))
    if evidence_root.name != RETRY_EVIDENCE_ROOT_NAME:
        _fail(f"production retry evidence root must be named {RETRY_EVIDENCE_ROOT_NAME}")
    if evidence_root == Path(manifest["supersedesCollectionAttempt"]["evidenceRoot"]):
        _fail("retry evidence root must not reuse the superseded failed root")
    _protected_evidence_root(evidence_root)
    evidence_root = _ensure_secure_directory(evidence_root)
    raw_artifacts: dict[str, dict[str, Any]] = {}
    for request in manifest["requests"]:
        raw_artifacts[request["requestId"]] = _collect_one(
            evidence_root,
            request,
            collection_attempt_id=str(manifest["collectionAttemptId"]),
        )
    manifest_ref = _file_ref(
        manifest_path,
        manifest_raw,
        manifestSha256=manifest_envelope_value["manifestSha256"],
    )
    report = build_verified_report_core(
        manifest,
        plan,
        result,
        neighbours,
        raw_artifacts,
        manifest_file_ref=manifest_ref,
    )
    return _write_verified_outputs(
        evidence_root,
        manifest_path,
        manifest_raw,
        manifest_envelope_value,
        report,
    )


def command_verify(args: argparse.Namespace) -> dict[str, Any]:
    manifest_path = _reject_reparse_components(
        Path(args.manifest), require_final=True
    )
    manifest_raw, manifest_envelope_value, manifest = _load_manifest(manifest_path)
    _, plan, _, result, neighbours = _binding_inputs_from_manifest(manifest)
    _replay_external_authorities(manifest)
    evidence_root = _reject_reparse_components(
        Path(args.evidence_root), require_final=True
    )
    if evidence_root == Path(manifest["supersedesCollectionAttempt"]["evidenceRoot"]):
        _fail("offline verify must not adopt the superseded failed evidence root")
    production = (
        manifest["bindings"]["frozenV8Plan"]["sha256"]
        == FROZEN_PRODUCTION_V8_PLAN_SHA256
    )
    if production and evidence_root.name != RETRY_EVIDENCE_ROOT_NAME:
        _fail(f"production retry evidence root must be named {RETRY_EVIDENCE_ROOT_NAME}")
    _protected_evidence_root(evidence_root)
    root_chain = _capture_directory_chain(evidence_root, evidence_root)
    _verify_evidence_tree_inventory(evidence_root, manifest["requests"])
    raw_artifacts, raw_tree_snapshot = _raw_artifacts_and_snapshot_from_disk(
        evidence_root, manifest["requests"]
    )
    report_path = _secure_child(
        evidence_root, "report.json", must_exist=True
    )
    contract_path = _secure_child(
        evidence_root, "override-contract.json", must_exist=True
    )
    bundle_path = _secure_child(
        evidence_root, "bundle.json", must_exist=True
    )
    report_raw, report_value = _snapshot_json(
        report_path, trusted_root=evidence_root
    )
    contract_raw, contract_value = _snapshot_json(
        contract_path, trusted_root=evidence_root
    )
    bundle_raw, bundle_value = _snapshot_json(
        bundle_path, trusted_root=evidence_root
    )
    if (
        report_raw != _canonical_bytes(report_value)
        or contract_raw != _canonical_bytes(contract_value)
        or bundle_raw != _canonical_bytes(bundle_value)
        or report_value.get("schemaVersion") != REPORT_ENVELOPE_SCHEMA
        or report_value.get("status") != "verified"
        or report_value.get("reportSha256") != _sha256_json(report_value.get("report"))
    ):
        _fail("report envelope/file bytes are not canonical")
    report = report_value["report"]
    manifest_ref = _file_ref(
        manifest_path,
        manifest_raw,
        manifestSha256=manifest_envelope_value["manifestSha256"],
    )
    validation = validate_verified_report(
        report,
        manifest,
        plan,
        result,
        neighbours,
        raw_artifacts,
        manifest_file_ref=manifest_ref,
    )
    expected_contract_value = contract_envelope(report["overrideContract"])
    if contract_value != expected_contract_value:
        _fail("exported override contract drifted from the replayed report")
    report_ref = _file_ref(
        report_path,
        report_raw,
        reportSha256=report_value["reportSha256"],
    )
    contract_ref = _file_ref(
        contract_path,
        contract_raw,
        contractSha256=contract_value["contractSha256"],
    )
    bundle_validation = validate_bundle_envelope(
        bundle_value,
        manifest_ref=manifest_ref,
        report_ref=report_ref,
        contract_ref=contract_ref,
        artifacts=report["artifacts"],
        counts=report["counts"],
    )
    _verify_evidence_tree_inventory(evidence_root, manifest["requests"])
    _recheck_raw_artifact_tree_snapshot(evidence_root, raw_tree_snapshot)
    _recheck_directory_chain(evidence_root, root_chain)
    return {
        "status": "verified-offline",
        "manifestSha256": manifest_envelope_value["manifestSha256"],
        "reportSha256": validation["reportSha256"],
        "overrideContractSha256": validation["overrideContractSha256"],
        "bundleSha256": bundle_validation["bundleSha256"],
        "counts": validation["counts"],
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build/replay isolated v9 repair-source override evidence"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    manifest = subparsers.add_parser("manifest", help="offline manifest derivation")
    manifest.add_argument("--plan", required=True)
    manifest.add_argument("--result", required=True)
    manifest.add_argument("--output", required=True)
    manifest.set_defaults(handler=command_manifest)

    collect = subparsers.add_parser("collect", help="raw-first official HTTP collection")
    collect.add_argument("--manifest", required=True)
    collect.add_argument("--evidence-root", required=True)
    collect.add_argument("--allow-network", action="store_true")
    collect.set_defaults(handler=command_collect)

    verify = subparsers.add_parser("verify", help="strict offline bundle replay")
    verify.add_argument("--manifest", required=True)
    verify.add_argument("--evidence-root", required=True)
    verify.set_defaults(handler=command_verify)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        result = args.handler(args)
    except (OSError, V9OverrideEvidenceError) as error:
        parser.exit(2, f"ERROR: {error}\n")
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
