"""Plan a fail-closed 1-minute history expansion for all workbook trades.

This module is intentionally split into two safety domains:

* discovery writes only a report and a staging plan.  It may populate the
  existing immutable HTTP evidence cache when ``--network`` is explicit, but
  it never writes ``public/data/history`` or its index;
* ``--apply-plan`` accepts already-built 1m JSON files, revalidates every row,
  checks the input hashes frozen into the plan, and publishes the history
  files plus the index in one rollback-protected transaction.

Only exact exchange bases and aliases in :mod:`asset_identity` are eligible.
No numeric-prefix alias is inferred.  Workbook average prices are reported as
diagnostics and never decide whether a market candidate is accepted.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import importlib
import json
import math
import os
import re
import shutil
import stat
import sys
import tempfile
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence
from urllib.parse import quote


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import asset_identity  # noqa: E402
import backfill_binance_archives as binance_archive  # noqa: E402
import build_symbol_history as builder  # noqa: E402
import stream_history_merge as stream_merge  # noqa: E402
import validate_market as market  # noqa: E402
import okx_exact_duplicate_policy as okx_exact_policy  # noqa: E402


TRADES_PATH = ROOT / "src" / "data" / "trades-all.json"
INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
PLAN_PATH = ROOT / "validation" / "reports" / "full_history_bootstrap_plan.json"
REPORT_PATH = ROOT / "validation" / "reports" / "full_history_bootstrap_report.json"
JOURNAL_PATH = ROOT / "validation" / "reports" / ".full_history_bootstrap_transaction.json"
RARE_SOURCE_RESEARCH_PATH = ROOT / "validation" / "reports" / "rare_symbol_source_research.json"
SOURCE_COVERAGE_RESEARCH_PATH = (
    ROOT / "validation" / "reports" / "unresolved_source_research.json"
)

PLAN_SCHEMA = "full-history-bootstrap-plan-v1"
REPORT_SCHEMA = "full-history-bootstrap-report-v1"
APPLY_REPORT_SCHEMA = "full-history-bootstrap-apply-v1"
APPLY_TRANSACTION_SCHEMA = "full-history-bootstrap-transaction-v2"
APPLY_PUBLISH_RECEIPT_SCHEMA = "full-history-bootstrap-publish-receipt-v1"
V8_API_REPAIR_PLAN_SCHEMA = "full-history-api-repair-plan-v8"
V8_API_REPAIR_AUTHORIZATION_SCHEMA = "full-history-api-repair-authorization-v8"
V8_API_REPAIR_RESULT_SCHEMA = "full-history-api-repair-result-v8"
V8_API_REPAIR_RESOLUTION_SCHEMA = "full-history-api-repair-resolution-v8"
V8_API_GAP_EVIDENCE_SCHEMA = "full-history-api-gap-empty-evidence-v8"
V8_API_GAP_PUBLISH_SCHEMA = "full-history-api-gap-publish-v8"
V9_API_REPAIR_PLAN_SCHEMA = "full-history-api-repair-plan-v9"
V9_API_REPAIR_AUTHORIZATION_SCHEMA = "full-history-api-repair-authorization-v9"
V9_API_REPAIR_RESULT_SCHEMA = "full-history-api-repair-result-v9"
V9_API_REPAIR_RESOLUTION_SCHEMA = "full-history-api-repair-resolution-v9"
V9_API_REPAIR_EXECUTION_INTENT_SCHEMA = "full-history-api-repair-execution-intent-v9"
V9_API_REPAIR_LEDGER_SCHEMA = "full-history-api-repair-ledger-v9"
V9_API_REPAIR_JOB_LEDGER_SCHEMA = "full-history-api-repair-job-ledger-v9"
V9_API_REPAIR_LEDGER_DIRECTORY_NAME = "api-repair-ledger-v9"
V9_API_REPAIR_RESPONSE_DIRECTORY_NAME = "api-repair-responses-v9"
V9_API_REPAIR_EXECUTION_INTENT_NAME = "api-repair-execution-intent-v9.json"
V9_API_REPAIR_LEDGER_MANIFEST_NAME = "api-repair-ledger-v9.json"
V9_API_REPAIR_PUBLISH_EVIDENCE_SCHEMA = "full-history-api-repair-publish-evidence-v9"
V9_API_GAP_PUBLISH_SCHEMA = "full-history-api-gap-publish-v9"
V9_SOURCE_OVERRIDE_REPORT_SCHEMA = "v9-repair-source-override-evidence-report-v3"
V9_SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA = (
    "v9-repair-source-override-report-envelope-v3"
)
V9_BUSINESS_UNAVAILABLE_REPORT_SCHEMA = "v9-api-business-unavailable-evidence-report-v1"
TIMEFRAME = "1m"
INTERVAL_MS = 60_000
TIMEZONE_OFFSET_HOURS = 8
MAX_BOUNDED_API_PAGES = 50
MAX_EXCEPTIONAL_API_PAGES = 60
MAX_SOURCE_COVERAGE_API_PAGES = 108
SOURCE_COVERAGE_API_PAGES_AFTER_SATS_AGGREGATION = 70

# CVCUSDT Spot stopped emitting candles after 2022-12-09 and resumed in
# 2023-05.  Binance Data Vision correspondingly has no immutable monthly ZIP
# for 2023-01 through 2023-04.  The gap may be admitted only when both adjacent
# official packages still match these reviewed digests; its boundaries are
# derived by strictly parsing those packages, never copied from constants.
CVC_DOCUMENTED_GAP_ID = "cvc-binance-spot-market-hiatus-2022-12-to-2023-05-v1"
CVC_DOCUMENTED_GAP_SOURCE = "binance_spot"
CVC_DOCUMENTED_GAP_SYMBOL = "CVCUSDT"
CVC_DOCUMENTED_GAP_ADJACENT_SHA256 = {
    "2022-12": "ea30fa9fa7ab6384babc016883129062714124a0beaa024328de5801acfbd3d5",
    "2023-05": "b58fe35b1c691c2cb3e6b1a1806dbc0182f35d01b64575a2f6fe16b3621dfd9f",
}
CVC_DOCUMENTED_UNAVAILABLE_MONTHS = ("2023-01", "2023-02", "2023-03", "2023-04")
DOCUMENTED_SOURCE_GAP_POLICY = {
    "version": 1,
    "boundary": "strict-adjacent-package-candles-bound-by-reviewed-sha256",
    "negativePackages": "exact-frozen-month-and-canonical-url-only",
    "requiredEventMinutesInsideGap": "forbidden",
    "positiveNegativeConflict": "fatal",
    "continuityLabel": "documented-source-gaps",
}

OKX_SPOT_LEGACY_AUX_VOLUME_POLICY = {
    "acceptedAdditionalShape": "finite-nonnegative-vol_ccy-plus-exact-None-vol_quote",
    "normalizedVolume": "primary-vol-only-no-auxiliary-inference",
    "duplicateMinute": "ordinary-x2-collapse-only-if-byte-identical-raw-csv-tuples",
    "conflictingDuplicate": (
        "hard-package-failure-except-three-SHA-and-full-tuple-bound-reviewed-packages"
    ),
    "reviewedExceptionPolicySha256": okx_exact_policy.policy_sha256(),
    "reviewedExceptionEvidence": {
        "path": str(okx_exact_policy.EVIDENCE_PATH.relative_to(ROOT)).replace("\\", "/"),
        "sha256": okx_exact_policy.evidence_sha256(),
        "bundleSha256": okx_exact_policy.evidence_bundle_sha256(),
        "schemaVersion": okx_exact_policy.EVIDENCE_SCHEMA,
    },
    "reviewedExceptionForbidden": [
        "numeric-tolerance",
        "rounding",
        "sum-or-average",
        "generic-first-or-last-row",
        "unreviewed-package-or-timestamp",
    ],
    "unchangedHardChecks": [
        "exact-symbol-member-and-header",
        "finite-positive-ohlc-and-nonnegative-volume",
        "ohlc-bounds-minute-alignment-and-month-containment",
        "monotonic-time-and-confirm-flag",
    ],
}

# This is deliberately pinned in code as well as copied into every generated
# plan.  Changing the report therefore cannot silently broaden discovery; a
# reviewed code change and new tests are required to admit new evidence.
SOURCE_COVERAGE_RESEARCH_SHA256 = (
    "1822b9619769291f494aec4ac79d53d29832ea82ffd5684258a820d17649b650"
)

# The research report is not a generic source feed.  Each admitted symbol,
# contract, unit and time boundary is repeated here so a valid-looking report
# cannot add a market or extend an era by itself.  SATS intentionally retains
# an API segment: the current staging pipeline cannot yet reproduce Bybit
# Klines from public trade archives, so discovery must not call it an archive.
SOURCE_COVERAGE_POLICIES: dict[str, dict[str, Any]] = {
    "BSV": {
        "classification": "resolved_archive_first",
        "okxArchiveMonths": "2019-12 through 2023-10, with the switch month clipped at 2023-10-20T12:30Z",
        "probePath": ("firstArchiveProbe", "sha256"),
        "probeSha256": "49b0862e4e22062ee7d346dc13f877832f5beb871af2155b07b3e479f03b3c31",
        "segments": [
            ("okx_spot", "BSV-USDT", 1.0, "2019-12-30T16:00:00+00:00", "2023-10-20T12:30:00+00:00"),
            ("binance", "BSVUSDT", 1.0, "2023-10-20T12:30:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
    "CRO": {
        "classification": "resolved_archive_plus_bounded_api",
        "okxArchiveMonths": "2019-12 through 2026-07",
        "probePath": ("firstArchiveProbe", "sha256"),
        "probeSha256": "0ba4b90cd5162f3f5e0e60087c0880bfb48addd42fcba05e40129dc32f42995d",
        "segments": [
            ("okx_spot", "CRO-USDT", 1.0, "2019-12-30T16:00:00+00:00", "2026-07-31T16:00:00+00:00"),
            ("bybit", "CROUSDT", 1.0, "2026-07-31T16:00:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
    "FLOKI": {
        "classification": "resolved_archive_first",
        "okxArchiveMonths": "2022-12 through 2023-05, with the switch month clipped at 2023-05-05T18:00Z",
        "probePath": ("firstArchiveProbe", "sha256"),
        "probeSha256": "72792b06c2cf034b12f4d66477a174aec34b4762e1221fe8a6636f779cc60ec9",
        "segments": [
            ("okx_spot", "FLOKI-USDT", 1.0, "2022-12-16T10:00:00+00:00", "2023-05-05T18:00:00+00:00"),
            ("binance_spot", "FLOKIUSDT", 1.0, "2023-05-05T18:00:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
    "IMX": {
        "classification": "resolved_archive_first",
        "okxArchiveMonths": "2021-11 through 2022-01",
        "probePath": ("firstArchiveProbe", "sha256"),
        "probeSha256": "da9c1d2bed202c043ae96c659e97bf5bbd4957ea3f35d6f55223cedb803814d2",
        "segments": [
            ("okx_spot", "IMX-USDT", 1.0, "2021-11-05T13:00:00+00:00", "2022-01-10T10:00:00+00:00"),
            ("binance_spot", "IMXUSDT", 1.0, "2022-01-10T10:00:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
    "MINA": {
        "classification": "resolved_archive_first",
        "okxArchiveMonths": "2021-06 through 2021-08",
        "probePath": ("firstArchiveProbe", "sha256"),
        "probeSha256": "b2c71c41acb9a43bec8717126e5c10299655161a43edd4cb8c04c8c2e80f72cd",
        "segments": [
            ("okx_spot", "MINA-USDT", 1.0, "2021-06-01T00:50:00+00:00", "2021-08-10T06:00:00+00:00"),
            ("binance_spot", "MINAUSDT", 1.0, "2021-08-10T06:00:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
    "SATS": {
        "classification": "resolved_archive_first_pending_trade_aggregation_gate",
        "probePath": ("firstTradeArchiveProbe", "sha256"),
        "probeSha256": "737ba90bf869128b43ca0b4e27421131d1357cd7c8f7e94adde5d72b4e590d61",
        "reportFirstSource": "bybit_public_trades",
        "pipelineDecision": "bounded-bybit-kline-api-fallback",
        "segments": [
            ("bybit", "10000SATSUSDT", 0.0001, "2023-11-16T13:09:00+00:00", "2023-12-12T12:00:00+00:00"),
            ("binance_spot", "1000SATSUSDT", 0.001, "2023-12-12T12:00:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
    "SPELL": {
        "classification": "resolved_archive_first",
        "okxArchiveMonths": "2021-10 through 2021-12",
        "probePath": ("firstArchiveProbe", "sha256"),
        "probeSha256": "d5508b760cabdf8871cf6ea79a0677db2d10fae4e5946f15eb36caf7a07e872b",
        "segments": [
            ("okx_spot", "SPELL-USDT", 1.0, "2021-10-15T11:00:00+00:00", "2021-12-24T08:00:00+00:00"),
            ("binance_spot", "SPELLUSDT", 1.0, "2021-12-24T08:00:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
    "TON": {
        "classification": "resolved_archive_first",
        "okxArchiveMonths": "2022-04 through 2024-03, with the switch month clipped at 2024-03-01T12:31Z",
        "probePath": ("firstArchiveProbe", "sha256"),
        "probeSha256": "b3f3b8e1ed7c7898ea33db1685abe8c9d29afd8d9e2c5f89df79e49edba5a65f",
        "segments": [
            ("okx_spot", "TON-USDT", 1.0, "2022-04-29T07:00:00+00:00", "2024-03-01T12:31:00+00:00"),
            ("binance", "TONUSDT", 1.0, "2024-03-01T12:31:00+00:00", "2026-06-15T09:01:00+00:00"),
        ],
    },
    "USTC": {
        "classification": "resolved_archive_first",
        "okxArchiveMonths": "2022-05 through 2023-03, with the switch month clipped at 2023-03-10T08:00Z",
        "probePath": ("firstArchiveProbe", "sha256"),
        "probeSha256": "8833ebb5f0d70567875410d0cd2ef5404bbbb4dc20b10f489fc62708716f7064",
        "segments": [
            ("okx_spot", "USTC-USDT", 1.0, "2022-05-29T04:00:00+00:00", "2023-03-10T08:00:00+00:00"),
            ("binance_spot", "USTCUSDT", 1.0, "2023-03-10T08:00:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
    "WOO": {
        "classification": "unavoidable_bounded_api_exception",
        "okxArchiveMonths": "2021-12 through 2022-02",
        "probePath": ("firstOkxArchiveProbe", "sha256"),
        "probeSha256": "f35c8e36b2b22b19e90b40101b014bb287c0c4683b0e086bb6b2f8b421fa4b0c",
        "pipelineDecision": "explicit-52-page-bybit-prefix-exception",
        "segments": [
            ("bybit", "WOOUSDT", 1.0, "2021-11-09T08:27:00+00:00", "2021-12-15T10:00:00+00:00"),
            ("okx_spot", "WOO-USDT", 1.0, "2021-12-15T10:00:00+00:00", "2022-02-08T06:30:00+00:00"),
            ("binance_spot", "WOOUSDT", 1.0, "2022-02-08T06:30:00+00:00", "2026-08-12T12:40:00+00:00"),
        ],
    },
}

# This ordering is the project data contract.  A candidate's earlier listing
# date or lower request cost is never allowed to demote a verified OKX window.
# Spot entries are kept after their corresponding perpetual venue because they
# are reviewed exceptions, not a general replacement for the audited market.
SOURCE_PRIORITY = dict(builder.SOURCE_PRIORITY)
ARCHIVE_SOURCES = {"binance", "binance_spot", "okx", "okx_spot"}
# Generic live discovery uses these five public market APIs. ``okx_spot`` is
# admitted only through the independent archive/identity research contract
# until its inventory parser is deliberately generalized.
SOURCES = ("binance", "binance_spot", "okx", "bybit", "bybit_spot")

INVENTORY_URLS = {
    "binance": "https://fapi.binance.com/fapi/v1/exchangeInfo",
    "binance_spot": "https://api.binance.com/api/v3/exchangeInfo",
    "okx": "https://www.okx.com/api/v5/public/instruments?instType=SWAP",
    "bybit": "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000",
    "bybit_spot": "https://api.bybit.com/v5/market/instruments-info?category=spot&limit=1000",
}


class OfflineEvidenceMissing(RuntimeError):
    """Raised when an uncached request is attempted without ``--network``."""


class ApplyPlanError(RuntimeError):
    """A fail-closed plan or staged-history validation failure."""


@dataclass(frozen=True)
class EventPoint:
    source_row_id: int
    kind: str
    time_text: str
    time_ms: int
    price: float | None


@dataclass(frozen=True)
class HistoryScan:
    count: int
    first_time: int | None
    last_time: int | None
    gaps: int
    missing_minutes: int
    sha256: str
    byte_length: int
    required_events_seen: frozenset[int]
    documented_gap_contract_sha256: str | None = None
    reviewed_api_gap_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class StableFileBinding:
    """One descriptor-bound view of a regular file.

    ``identity`` includes both the filesystem identity and mutation metadata.
    It is intentionally process-local evidence; only path/SHA/bytes are ever
    serialized into a plan, receipt, or transaction journal.
    """

    path: Path
    sha256: str
    byte_length: int
    identity: tuple[int, int, int, int, int, int]


@dataclass(frozen=True)
class StableJsonBinding:
    value: Any
    file: StableFileBinding


def _absolute_lexical_path(path: Path | str) -> Path:
    return Path(os.path.abspath(os.path.normpath(os.fspath(path))))


def _lexically_confined_path(
    path_value: Path | str,
    root: Path,
    label: str,
    *,
    require_absolute: bool = True,
) -> Path:
    raw = Path(os.fspath(path_value))
    if require_absolute and not raw.is_absolute():
        raise ValueError(f"{label} path must be absolute")
    path = _absolute_lexical_path(raw)
    boundary = _absolute_lexical_path(root)
    try:
        common = os.path.commonpath((os.path.normcase(str(path)), os.path.normcase(str(boundary))))
    except ValueError as error:
        raise ValueError(f"{label} path leaves its allowed root") from error
    if os.path.normcase(common) != os.path.normcase(str(boundary)):
        raise ValueError(f"{label} path leaves its allowed root")
    return path


def _is_reparse_or_symlink(path: Path, metadata: os.stat_result) -> bool:
    attributes = int(getattr(metadata, "st_file_attributes", 0))
    reparse_flag = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    return stat.S_ISLNK(metadata.st_mode) or bool(attributes & reparse_flag)


def _identity(metadata: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        int(metadata.st_dev),
        int(metadata.st_ino),
        int(stat.S_IFMT(metadata.st_mode)),
        int(metadata.st_size),
        int(getattr(metadata, "st_mtime_ns", int(metadata.st_mtime * 1_000_000_000))),
        # Windows maps descriptor/path ctime differently (birth time versus
        # metadata-change time).  dev+ino+type+size+mtime is the portable
        # lstat/fstat identity/mutation tuple; component identities are pinned
        # separately around the read.
        0,
    )


def _component_identities(path: Path, root: Path, label: str) -> list[tuple[Path, tuple[int, int, int]]]:
    path = _lexically_confined_path(path, root, label)
    boundary = _absolute_lexical_path(root)
    try:
        relative = path.relative_to(boundary)
    except ValueError as error:
        raise ValueError(f"{label} path leaves its allowed root") from error
    components = [boundary]
    cursor = boundary
    for part in relative.parts:
        cursor = cursor / part
        components.append(cursor)
    result: list[tuple[Path, tuple[int, int, int]]] = []
    for component in components:
        metadata = os.lstat(component)
        if _is_reparse_or_symlink(component, metadata):
            raise ValueError(f"{label} traverses a symlink/reparse point: {component}")
        result.append((component, (
            int(metadata.st_dev), int(metadata.st_ino), int(stat.S_IFMT(metadata.st_mode))
        )))
    return result


def _component_security_root(allowed_root: Path) -> Path:
    workspace = _absolute_lexical_path(ROOT)
    candidate = _absolute_lexical_path(allowed_root)
    try:
        common = os.path.commonpath((
            os.path.normcase(str(candidate)), os.path.normcase(str(workspace))
        ))
    except ValueError:
        return candidate
    return workspace if os.path.normcase(common) == os.path.normcase(str(workspace)) else candidate


def _reverify_components(
    records: Sequence[tuple[Path, tuple[int, int, int]]], label: str
) -> None:
    for component, expected in records:
        metadata = os.lstat(component)
        actual = (
            int(metadata.st_dev), int(metadata.st_ino), int(stat.S_IFMT(metadata.st_mode))
        )
        if _is_reparse_or_symlink(component, metadata) or actual != expected:
            raise ValueError(f"{label} path identity changed while it was open")


@contextmanager
def _stable_open_regular(path_value: Path | str, root: Path, label: str):
    """Open once and pin lstat/fstat plus every traversed component.

    The lexical boundary check happens before any resolution.  ``O_NOFOLLOW``
    protects the leaf where the platform exposes it, while component identity
    checks also reject Windows junctions and other reparse points.
    """

    path = _lexically_confined_path(path_value, root, label)
    components = _component_identities(path, _component_security_root(root), label)
    leaf_before = os.lstat(path)
    if not stat.S_ISREG(leaf_before.st_mode):
        raise ValueError(f"{label} is not a regular file")
    flags = os.O_RDONLY | int(getattr(os, "O_BINARY", 0)) | int(getattr(os, "O_CLOEXEC", 0))
    flags |= int(getattr(os, "O_NOFOLLOW", 0))
    descriptor = os.open(path, flags)
    handle = os.fdopen(descriptor, "rb", closefd=True)
    try:
        opened = os.fstat(handle.fileno())
        if not stat.S_ISREG(opened.st_mode) or not os.path.samestat(leaf_before, opened):
            raise ValueError(f"{label} changed identity before descriptor binding")
        opened_identity = _identity(opened)
        yield handle, path, opened_identity
        after_descriptor = os.fstat(handle.fileno())
        after_leaf = os.lstat(path)
        if (
            _identity(after_descriptor) != opened_identity
            or _identity(after_leaf) != opened_identity
            or not os.path.samestat(after_leaf, after_descriptor)
        ):
            raise ValueError(f"{label} changed while it was being read")
        _reverify_components(components, label)
    finally:
        handle.close()


def _stable_hash_file(
    path_value: Path | str,
    root: Path,
    label: str,
    *,
    expected_sha256: str | None = None,
    expected_bytes: int | None = None,
) -> StableFileBinding:
    digest = hashlib.sha256()
    size = 0
    with _stable_open_regular(path_value, root, label) as (handle, path, identity):
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    actual_sha = digest.hexdigest()
    if expected_sha256 is not None and actual_sha != _require_sha256(
        expected_sha256, f"{label} SHA-256"
    ):
        raise ValueError(f"{label} path/SHA-256 drifted")
    if expected_bytes is not None and size != int(expected_bytes):
        raise ValueError(f"{label} byte length drifted")
    return StableFileBinding(path, actual_sha, size, identity)


def _stable_identity_binding(
    path_value: Path | str, root: Path, label: str
) -> StableFileBinding:
    with _stable_open_regular(path_value, root, label) as (handle, path, identity):
        size = int(os.fstat(handle.fileno()).st_size)
    return StableFileBinding(path, "", size, identity)


def _stable_read_bytes(
    path_value: Path | str,
    root: Path,
    label: str,
    *,
    expected_sha256: str | None = None,
    expected_bytes: int | None = None,
) -> tuple[bytes, StableFileBinding]:
    with _stable_open_regular(path_value, root, label) as (handle, path, identity):
        raw = handle.read()
    digest = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is not None and digest != _require_sha256(
        expected_sha256, f"{label} SHA-256"
    ):
        raise ValueError(f"{label} path/SHA-256 drifted")
    if expected_bytes is not None and len(raw) != int(expected_bytes):
        raise ValueError(f"{label} byte length drifted")
    return raw, StableFileBinding(path, digest, len(raw), identity)


def _stable_read_json(
    path_value: Path | str,
    root: Path,
    label: str,
    *,
    expected_sha256: str | None = None,
    expected_bytes: int | None = None,
) -> StableJsonBinding:
    raw, binding = _stable_read_bytes(
        path_value,
        root,
        label,
        expected_sha256=expected_sha256,
        expected_bytes=expected_bytes,
    )
    try:
        value = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ValueError(f"{label} is not valid JSON") from error
    return StableJsonBinding(value, binding)


def _strict_json_object_bytes(raw: bytes, label: str) -> dict[str, Any]:
    """Decode one UTF-8 object while rejecting duplicate member names."""

    def pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        value: dict[str, Any] = {}
        for key, item in pairs:
            if key in value:
                raise ValueError(f"{label} contains duplicate JSON key: {key}")
            value[key] = item
        return value

    try:
        parsed = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs_hook)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ValueError(f"{label} is not strict UTF-8 JSON") from error
    if not isinstance(parsed, dict):
        raise ValueError(f"{label} is not a JSON object")
    return parsed


def _reverify_stable_bindings(bindings: Sequence[StableFileBinding]) -> None:
    seen: set[tuple[str, str, int]] = set()
    for item in bindings:
        key = (os.path.normcase(str(item.path)), item.sha256, item.byte_length)
        if key in seen:
            continue
        seen.add(key)
        _stable_hash_file(
            item.path,
            ROOT,
            f"precommit bound artifact {item.path.name}",
            expected_sha256=item.sha256,
            expected_bytes=item.byte_length,
        )


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json_atomic(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_json(value: Any) -> str:
    raw = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def file_evidence(path: Path, *, url: str | None = None) -> dict[str, Any]:
    raw = path.read_bytes()
    result: dict[str, Any] = {
        "cachePath": str(path.relative_to(ROOT)).replace("\\", "/"),
        "rawByteLength": len(raw),
        "rawSha256": hashlib.sha256(raw).hexdigest(),
    }
    if url is not None:
        result.update({
            "canonicalUrl": url,
            "cacheKey": hashlib.sha256(url.encode("utf-8")).hexdigest(),
        })
    return result


def iso_ms(value: int | None) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value / 1000, timezone.utc).isoformat()


def parse_iso_ms(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def parse_trade_time(value: Any) -> int | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip())
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(
            tzinfo=timezone(timedelta(hours=TIMEZONE_OFFSET_HOURS))
        )
    return int(parsed.timestamp() * 1000)


def floor_minute(value: int) -> int:
    return value - value % INTERVAL_MS


def snapshot_endpoint_ms(snapshot: str) -> int:
    parsed = parse_iso_ms(snapshot)
    if parsed is None:
        raise ValueError("history index has an invalid historySnapshotAt")
    floored = floor_minute(parsed)
    # A snapshot taken during 12:40 proves the completed 12:39 candle.  When
    # exactly minute-aligned, the 12:39 candle is still the conservative gate.
    return floored - INTERVAL_MS


def base_symbol_from_market(source: str, symbol: str) -> str:
    normalized = symbol.upper()
    if source == "okx" and normalized.endswith("-USDT-SWAP"):
        return normalized.removesuffix("-USDT-SWAP")
    return asset_identity.market_base(normalized)


def market_symbol_for(source: str, exchange_base: str) -> str:
    return (
        f"{exchange_base}-USDT-SWAP"
        if source == "okx"
        else f"{exchange_base}USDT"
    )


def candidate_symbols(base: str) -> list[dict[str, Any]]:
    """Enumerate exact and registry aliases; never invent a numeric prefix."""
    requested = base.upper()
    exchange_bases = [requested, *asset_identity.explicit_alias_bases(requested)]
    result: list[dict[str, Any]] = []
    for source in SOURCES:
        for exchange_base in exchange_bases:
            symbol = market_symbol_for(source, exchange_base)
            factor = asset_identity.candidate_price_factor(requested, symbol)
            if factor is None:
                continue
            result.append({
                "baseSymbol": requested,
                "source": source,
                "marketSymbol": symbol,
                "exchangeBase": exchange_base,
                "priceFactor": factor,
                "identityMode": "exact" if exchange_base == requested else "explicit-unit-alias",
            })
    return result


def trade_events_by_base(trades_payload: Any) -> dict[str, list[EventPoint]]:
    if not isinstance(trades_payload, dict) or not isinstance(trades_payload.get("trades"), list):
        raise ValueError("trades-all.json must contain a trades array")
    result: dict[str, list[EventPoint]] = defaultdict(list)
    for row in trades_payload["trades"]:
        base = str(row.get("baseSymbol") or "").upper()
        try:
            source_row_id = int(row["sourceRowId"])
        except (KeyError, TypeError, ValueError):
            continue
        for kind, time_key, price_key in (
            ("entry", "entryTime", "entryPrice"),
            ("exit", "exitTime", "exitPrice"),
        ):
            time_text = row.get(time_key)
            timestamp = parse_trade_time(time_text)
            if not base or timestamp is None:
                continue
            try:
                price = float(row.get(price_key))
            except (TypeError, ValueError):
                price = None
            if price is not None and (not math.isfinite(price) or price <= 0):
                price = None
            result[base].append(EventPoint(
                source_row_id=source_row_id,
                kind=kind,
                time_text=str(time_text),
                time_ms=timestamp,
                price=price,
            ))
    for events in result.values():
        events.sort(key=lambda item: (item.time_ms, item.source_row_id, item.kind))
    return dict(result)


class EvidenceClient:
    """Read canonical cached responses and make network use explicit."""

    def __init__(self, *, allow_network: bool) -> None:
        self.allow_network = allow_network
        self.request_count = 0
        self.cache_hits = 0
        self.network_fetches = 0

    def get_json(self, url: str) -> tuple[Any, dict[str, Any]]:
        target = market.cache_key(url)
        existed = target.is_file()
        if existed:
            try:
                payload = read_json(target)
                market.validate_candle_payload_for_url(url, payload)
            except (OSError, UnicodeError, json.JSONDecodeError, market.MarketPayloadError) as error:
                if not self.allow_network:
                    raise OfflineEvidenceMissing(
                        f"invalid cached evidence for {url}: {error}"
                    ) from error
                payload = market.get_json(url)
                self.network_fetches += 1
            else:
                self.cache_hits += 1
        else:
            if not self.allow_network:
                raise OfflineEvidenceMissing(f"uncached evidence URL: {url}")
            payload = market.get_json(url)
            self.network_fetches += 1
        self.request_count += 1
        return payload, file_evidence(target, url=url)


def _safe_int(value: Any) -> int | None:
    try:
        parsed = int(str(value))
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def derive_cvc_documented_source_gap(
    cache_root: Path | None = None,
    *,
    adjacent_sha256: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Derive the frozen CVC hiatus from two checksum-bound official ZIPs.

    This is intentionally offline.  Discovery cannot turn a newly observed
    404 into a policy exception: the exact negative month keys are pinned in
    code, while the actual gap start/end come only from strict parsing of the
    reviewed adjacent packages.
    """
    root = (cache_root or binance_archive.CACHE_ROOT).resolve()
    expected_digests = adjacent_sha256 or CVC_DOCUMENTED_GAP_ADJACENT_SHA256
    if set(expected_digests) != {"2022-12", "2023-05"}:
        raise ValueError("CVC adjacent-package digest contract drifted")

    evidence: dict[str, dict[str, Any]] = {}
    boundaries: dict[str, int] = {}
    for role, month in (("previous", "2022-12"), ("following", "2023-05")):
        url = binance_archive.archive_url(
            CVC_DOCUMENTED_GAP_SOURCE,
            CVC_DOCUMENTED_GAP_SYMBOL,
            TIMEFRAME,
            month,
        )
        path = (
            root
            / CVC_DOCUMENTED_GAP_SOURCE
            / CVC_DOCUMENTED_GAP_SYMBOL
            / TIMEFRAME
            / f"{month}.zip"
        )
        payload = binance_archive._load_cached_verified_artifact(path, url)
        actual_digest = hashlib.sha256(payload).hexdigest()
        if actual_digest != expected_digests[month]:
            raise ValueError(
                f"CVC adjacent package SHA-256 drifted for {month}: "
                f"{actual_digest} != {expected_digests[month]}"
            )
        first_s: int | None = None
        last_s: int | None = None
        rows = 0
        for candle in binance_archive.iter_archive(payload, 1.0, TIMEFRAME):
            timestamp_s = int(candle["time"])
            if first_s is None:
                first_s = timestamp_s
            last_s = timestamp_s
            rows += 1
        if not rows or first_s is None or last_s is None:
            raise ValueError(f"CVC adjacent package has no strict candles: {month}")
        first_ms, last_ms = first_s * 1000, last_s * 1000
        boundaries[role] = last_ms + INTERVAL_MS if role == "previous" else first_ms
        evidence[role] = {
            "source": CVC_DOCUMENTED_GAP_SOURCE,
            "marketSymbol": CVC_DOCUMENTED_GAP_SYMBOL,
            "timeframe": TIMEFRAME,
            "month": month,
            "url": url,
            "sha256": actual_digest,
            "validatedRows": rows,
            "firstRealCandle": iso_ms(first_ms),
            "lastRealCandle": iso_ms(last_ms),
        }
    start_ms, end_ms = boundaries["previous"], boundaries["following"]
    if start_ms >= end_ms:
        raise ValueError("CVC adjacent packages do not derive a positive hiatus")
    unavailable = [
        {
            "source": CVC_DOCUMENTED_GAP_SOURCE,
            "marketSymbol": CVC_DOCUMENTED_GAP_SYMBOL,
            "timeframe": TIMEFRAME,
            "month": month,
            "url": binance_archive.archive_url(
                CVC_DOCUMENTED_GAP_SOURCE,
                CVC_DOCUMENTED_GAP_SYMBOL,
                TIMEFRAME,
                month,
            ),
            "expectedStatus": "documented-unavailable",
        }
        for month in CVC_DOCUMENTED_UNAVAILABLE_MONTHS
    ]
    return {
        "id": CVC_DOCUMENTED_GAP_ID,
        "baseSymbol": "CVC",
        "source": CVC_DOCUMENTED_GAP_SOURCE,
        "marketSymbol": CVC_DOCUMENTED_GAP_SYMBOL,
        "timeframe": TIMEFRAME,
        "start": iso_ms(start_ms),
        "end": iso_ms(end_ms),
        "reason": "official-market-hiatus-with-no-published-candles",
        "boundaryDerivation": "previous-last-real-plus-1m-to-following-first-real",
        "boundaryEvidence": evidence,
        "unavailableMonthlyPackages": unavailable,
    }


def annotate_documented_unavailable_packages(
    retrieval: dict[str, Any], gaps: Sequence[dict[str, Any]]
) -> None:
    """Bind exact negative package contracts into the archive package plan."""
    expected = {
        (item["source"], item["marketSymbol"], item["month"]): item
        for gap in gaps
        for item in gap.get("unavailableMonthlyPackages", [])
    }
    seen: set[tuple[str, str, str]] = set()
    for package in retrieval.get("archivePackages", []):
        key = (
            str(package.get("source")),
            str(package.get("marketSymbol")),
            str(package.get("month")),
        )
        contract = expected.get(key)
        if contract is None:
            continue
        package.update({
            "expectedStatus": "documented-unavailable",
            "canonicalUrl": contract["url"],
            "documentedGapId": CVC_DOCUMENTED_GAP_ID,
        })
        seen.add(key)
    if seen != set(expected):
        raise ValueError(
            "documented unavailable packages are not an exact subset of the retrieval plan"
        )


def inventory_rows(source: str, payload: Any) -> Iterator[dict[str, Any]]:
    if source == "binance":
        rows = payload.get("symbols", []) if isinstance(payload, dict) else []
        for row in rows:
            if row.get("contractType") != "PERPETUAL" or row.get("quoteAsset") != "USDT":
                continue
            yield {
                "symbol": str(row.get("symbol") or ""),
                "exchangeBase": str(row.get("baseAsset") or "").upper(),
                "active": row.get("status") == "TRADING",
                "status": row.get("status"),
                "listingTimeMs": _safe_int(row.get("onboardDate")),
            }
    elif source == "binance_spot":
        rows = payload.get("symbols", []) if isinstance(payload, dict) else []
        for row in rows:
            if row.get("quoteAsset") != "USDT":
                continue
            yield {
                "symbol": str(row.get("symbol") or ""),
                "exchangeBase": str(row.get("baseAsset") or "").upper(),
                "active": row.get("status") == "TRADING",
                "status": row.get("status"),
                "listingTimeMs": None,
            }
    elif source == "okx":
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        for row in rows:
            symbol = str(row.get("instId") or "")
            if row.get("instType") != "SWAP" or row.get("settleCcy") != "USDT":
                continue
            yield {
                "symbol": symbol,
                "exchangeBase": base_symbol_from_market(source, symbol),
                "active": row.get("state") == "live",
                "status": row.get("state"),
                "listingTimeMs": _safe_int(row.get("listTime")),
            }
    elif source in {"bybit", "bybit_spot"}:
        expected_category = "linear" if source == "bybit" else "spot"
        result = payload.get("result", {}) if isinstance(payload, dict) else {}
        if result.get("category") != expected_category:
            return
        for row in result.get("list", []) if isinstance(result.get("list"), list) else []:
            if row.get("quoteCoin") != "USDT":
                continue
            if source == "bybit" and row.get("contractType") != "LinearPerpetual":
                continue
            yield {
                "symbol": str(row.get("symbol") or ""),
                "exchangeBase": str(row.get("baseCoin") or "").upper(),
                "active": row.get("status") == "Trading",
                "status": row.get("status"),
                "listingTimeMs": _safe_int(row.get("launchTime")),
            }


def load_inventories(client: EvidenceClient) -> tuple[dict[tuple[str, str], dict[str, Any]], list[dict[str, Any]]]:
    inventory: dict[tuple[str, str], dict[str, Any]] = {}
    audits: list[dict[str, Any]] = []
    for source, url in INVENTORY_URLS.items():
        try:
            payload, evidence = client.get_json(url)
            parsed = list(inventory_rows(source, payload))
        except (RuntimeError, OfflineEvidenceMissing, ValueError) as error:
            audits.append({"source": source, "url": url, "status": "unavailable", "error": str(error)})
            continue
        for row in parsed:
            if row["symbol"]:
                inventory[(source, row["symbol"].upper())] = {
                    **row,
                    "inventoryEvidence": evidence,
                }
        audits.append({
            "source": source,
            "url": url,
            "status": "available",
            "instrumentCount": len(parsed),
            "evidence": evidence,
        })
    return inventory, audits


def direct_instrument_url(source: str, symbol: str) -> str | None:
    if source == "okx":
        return (
            "https://www.okx.com/api/v5/public/instruments"
            f"?instType=SWAP&instId={quote(symbol, safe='')}"
        )
    if source in {"bybit", "bybit_spot"}:
        category = "linear" if source == "bybit" else "spot"
        return (
            "https://api.bybit.com/v5/market/instruments-info"
            f"?category={category}&symbol={quote(symbol, safe='')}"
        )
    return None


def direct_instrument_metadata(
    candidate: dict[str, Any], client: EvidenceClient
) -> dict[str, Any] | None:
    source = str(candidate["source"])
    symbol = str(candidate["marketSymbol"])
    url = direct_instrument_url(source, symbol)
    if url is None:
        return None
    try:
        payload, evidence = client.get_json(url)
        rows = list(inventory_rows(source, payload))
    except (RuntimeError, OfflineEvidenceMissing, ValueError):
        return None
    matching = next((row for row in rows if row["symbol"].upper() == symbol.upper()), None)
    if matching is None:
        return None
    return {**matching, "inventoryEvidence": evidence, "directInstrumentProbe": True}


def first_candle_url(
    source: str, symbol: str, listing_ms: int | None
) -> str | None:
    if source in {"binance", "binance_spot"}:
        host = (
            "https://fapi.binance.com/fapi/v1/klines"
            if source == "binance"
            else "https://api.binance.com/api/v3/klines"
        )
        return f"{host}?symbol={quote(symbol, safe='')}&interval=1m&startTime=0&limit=1"
    if listing_ms is None:
        return None
    page_size = builder.OKX_USABLE_PAGE_SIZE if source == "okx" else 1000
    end_ms = listing_ms + (page_size - 1) * INTERVAL_MS
    return builder.history_query_url(source, symbol, TIMEFRAME, listing_ms, end_ms)


def exact_minute_url(source: str, symbol: str, minute_ms: int) -> str:
    return builder.history_query_url(source, symbol, TIMEFRAME, minute_ms, minute_ms)


def terminal_probe_url(source: str, symbol: str, endpoint_ms: int) -> str | None:
    if source in {"binance", "binance_spot"}:
        host = (
            "https://fapi.binance.com/fapi/v1/klines"
            if source == "binance"
            else "https://api.binance.com/api/v3/klines"
        )
        return f"{host}?symbol={quote(symbol, safe='')}&interval=1m&endTime={endpoint_ms}&limit=1"
    if source in {"bybit", "bybit_spot"}:
        category = "linear" if source == "bybit" else "spot"
        return (
            "https://api.bybit.com/v5/market/kline"
            f"?category={category}&symbol={quote(symbol, safe='')}&interval=1"
            f"&end={endpoint_ms}&limit=1"
        )
    return None


def validate_normalized_candle(row: dict[str, Any]) -> None:
    if set(("time", "open", "high", "low", "close", "volume")) - set(row):
        raise ValueError("normalized candle is missing a required field")
    try:
        timestamp = int(row["time"])
        open_value = float(row["open"])
        high = float(row["high"])
        low = float(row["low"])
        close = float(row["close"])
        volume = float(row["volume"])
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError("normalized candle contains a non-numeric field") from error
    if timestamp < 0 or timestamp * 1000 % INTERVAL_MS:
        raise ValueError("normalized candle timestamp is not an aligned minute")
    if not all(math.isfinite(value) for value in (open_value, high, low, close, volume)):
        raise ValueError("normalized candle contains a non-finite value")
    if min(open_value, high, low, close) <= 0 or volume < 0:
        raise ValueError("normalized candle contains a non-positive price or negative volume")
    if high < max(open_value, low, close) or low > min(open_value, high, close):
        raise ValueError("normalized candle has inconsistent OHLC bounds")


def normalize_candle(raw: dict[str, Any], price_factor: float) -> dict[str, Any]:
    normalized = builder.make_candle("bootstrap", raw, price_factor)
    if normalized is None:
        raise ValueError("candle could not be normalized")
    validate_normalized_candle(normalized)
    return normalized


def candle_evidence(
    *,
    url: str,
    raw: dict[str, Any],
    normalized: dict[str, Any],
    cache_evidence: dict[str, Any],
) -> dict[str, Any]:
    return {
        "status": "accepted",
        "canonicalUrl": url,
        "rawCacheEvidence": cache_evidence,
        "rawCandle": {
            "time": iso_ms(int(raw["timestamp"])),
            "open": raw["open"],
            "high": raw["high"],
            "low": raw["low"],
            "close": raw["close"],
            "volume": raw["volume"],
        },
        "normalizedCandle": {
            "time": iso_ms(int(normalized["time"]) * 1000),
            "open": normalized["open"],
            "high": normalized["high"],
            "low": normalized["low"],
            "close": normalized["close"],
            "volume": normalized["volume"],
        },
    }


def fetch_candles(
    client: EvidenceClient,
    source: str,
    url: str,
    price_factor: float,
) -> tuple[list[tuple[dict[str, Any], dict[str, Any]]], dict[str, Any]]:
    payload, cache_evidence = client.get_json(url)
    raw_rows = market.parse_candles(source, payload)
    normalized: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for raw in raw_rows:
        normalized.append((raw, normalize_candle(raw, price_factor)))
    return normalized, cache_evidence


def proof_for_first(
    candidate: dict[str, Any],
    metadata: dict[str, Any] | None,
    client: EvidenceClient,
) -> dict[str, Any]:
    listing_ms = _safe_int((metadata or {}).get("listingTimeMs"))
    url = first_candle_url(
        str(candidate["source"]), str(candidate["marketSymbol"]), listing_ms
    )
    if url is None:
        return {
            "status": "unresolved",
            "reason": "first_real_candle_requires_listing_metadata",
        }
    try:
        rows, cache_evidence = fetch_candles(
            client,
            str(candidate["source"]),
            url,
            float(candidate["priceFactor"]),
        )
    except (RuntimeError, OfflineEvidenceMissing, ValueError, market.MarketPayloadError) as error:
        return {"status": "unresolved", "canonicalUrl": url, "reason": str(error)}
    if not rows:
        return {"status": "unresolved", "canonicalUrl": url, "reason": "empty_candle_response"}
    raw, normalized = min(rows, key=lambda pair: int(pair[0]["timestamp"]))
    result = candle_evidence(
        url=url, raw=raw, normalized=normalized, cache_evidence=cache_evidence
    )
    result["firstRealCandle"] = result["normalizedCandle"]["time"]
    result["listingTime"] = iso_ms(listing_ms)
    return result


def proof_for_minute(
    candidate: dict[str, Any],
    minute_ms: int,
    client: EvidenceClient,
) -> dict[str, Any]:
    source = str(candidate["source"])
    symbol = str(candidate["marketSymbol"])
    url = exact_minute_url(source, symbol, minute_ms)
    try:
        rows, cache_evidence = fetch_candles(
            client, source, url, float(candidate["priceFactor"])
        )
    except (RuntimeError, OfflineEvidenceMissing, ValueError, market.MarketPayloadError) as error:
        return {
            "status": "unresolved",
            "canonicalUrl": url,
            "expectedMinute": iso_ms(minute_ms),
            "reason": str(error),
        }
    exact = next(
        (pair for pair in rows if int(pair[0]["timestamp"]) == minute_ms), None
    )
    if exact is None:
        return {
            "status": "unresolved",
            "canonicalUrl": url,
            "expectedMinute": iso_ms(minute_ms),
            "reason": "exact_minute_not_returned",
            "returnedMinutes": [iso_ms(int(pair[0]["timestamp"])) for pair in rows[:5]],
        }
    raw, normalized = exact
    result = candle_evidence(
        url=url, raw=raw, normalized=normalized, cache_evidence=cache_evidence
    )
    result["expectedMinute"] = iso_ms(minute_ms)
    return result


def proof_for_terminal(
    candidate: dict[str, Any], endpoint_ms: int, client: EvidenceClient
) -> dict[str, Any]:
    source = str(candidate["source"])
    symbol = str(candidate["marketSymbol"])
    url = terminal_probe_url(source, symbol, endpoint_ms)
    if url is None:
        return {"status": "unresolved", "reason": "no_bounded_terminal_probe_for_source"}
    try:
        rows, cache_evidence = fetch_candles(
            client, source, url, float(candidate["priceFactor"])
        )
    except (RuntimeError, OfflineEvidenceMissing, ValueError, market.MarketPayloadError) as error:
        return {"status": "unresolved", "canonicalUrl": url, "reason": str(error)}
    eligible = [pair for pair in rows if int(pair[0]["timestamp"]) <= endpoint_ms]
    if not eligible:
        return {"status": "unresolved", "canonicalUrl": url, "reason": "empty_terminal_probe"}
    raw, normalized = max(eligible, key=lambda pair: int(pair[0]["timestamp"]))
    timestamp = int(raw["timestamp"])
    if timestamp >= endpoint_ms:
        return {
            "status": "unresolved",
            "canonicalUrl": url,
            "reason": "probe_did_not_prove_a_pre_snapshot_terminal",
        }
    result = candle_evidence(
        url=url, raw=raw, normalized=normalized, cache_evidence=cache_evidence
    )
    result.update({
        "status": "accepted-terminal",
        "terminalBoundary": iso_ms(timestamp),
        "boundaryPolicy": "last-published-candle-before-frozen-snapshot",
    })
    return result


def price_diagnostic(proof: dict[str, Any], price: float | None) -> dict[str, Any]:
    result: dict[str, Any] = {
        "workbookAveragePrice": price,
        "usedAsEligibilityGate": False,
    }
    candle = proof.get("normalizedCandle")
    if price is None or not isinstance(candle, dict):
        result["status"] = "not_available"
        return result
    low = float(candle["low"])
    high = float(candle["high"])
    if low <= price <= high:
        distance = 0.0
    else:
        distance = min(abs(price - low), abs(price - high)) / price
    result.update({
        "status": "inside" if distance == 0 else "outside",
        "candleLow": low,
        "candleHigh": high,
        "distanceRatio": distance,
    })
    return result


def candidate_identity_evidence(candidate: dict[str, Any]) -> dict[str, Any]:
    base = str(candidate["baseSymbol"])
    symbol = str(candidate["marketSymbol"])
    factor = asset_identity.candidate_price_factor(base, symbol)
    accepted = factor is not None and factor == float(candidate["priceFactor"])
    result: dict[str, Any] = {
        "status": "accepted" if accepted else "rejected",
        "requestedBase": base,
        "exchangeBase": base_symbol_from_market(str(candidate["source"]), symbol),
        "identityMode": candidate["identityMode"],
        "priceFactor": candidate["priceFactor"],
        "numericPrefixInference": False,
        "registryPolicyVersion": asset_identity.POLICY_VERSION,
    }
    identity = asset_identity.metadata(base)
    if identity is not None:
        result["assetIdentityPolicy"] = identity
    return result


def probe_candidate(
    candidate: dict[str, Any],
    representative: EventPoint,
    endpoint_ms: int,
    inventory: dict[tuple[str, str], dict[str, Any]],
    client: EvidenceClient,
    *,
    probe: bool,
) -> dict[str, Any]:
    source = str(candidate["source"])
    symbol = str(candidate["marketSymbol"])
    metadata = inventory.get((source, symbol.upper()))
    result = {
        **candidate,
        "identityEvidence": candidate_identity_evidence(candidate),
        "inventory": copy.deepcopy(metadata),
        "directProbeEligible": True,
    }
    if not probe:
        result.update({
            "status": "unprobed",
            "firstReal": {"status": "not_probed"},
            "representativeEvent": {"status": "not_probed"},
            "endpoint": {"status": "not_probed"},
            "eligibleHistory": False,
            "eligibleTail": False,
        })
        return result
    if metadata is None:
        metadata = direct_instrument_metadata(candidate, client)
        result["inventory"] = copy.deepcopy(metadata)

    first = proof_for_first(candidate, metadata, client)
    event_minute = floor_minute(representative.time_ms)
    event = proof_for_minute(candidate, event_minute, client)
    event.update({
        "sourceRowId": representative.source_row_id,
        "event": representative.kind,
        "eventTime": representative.time_text,
        "eventTimeUtc": iso_ms(representative.time_ms),
        "priceDiagnostic": price_diagnostic(event, representative.price),
    })
    if metadata is None:
        # An exact delisted symbol must still be probed at the historical event
        # (and Binance can expose its first candle without listing metadata),
        # but an absent current inventory is already fail-closed proof that it
        # cannot own the frozen live tail.  Avoid two redundant endpoint calls
        # for every retired/nonexistent symbol during full-universe discovery.
        endpoint = {
            "status": "unresolved",
            "reason": "absent_from_current_inventory_no_active_tail",
            "frozenHistorySnapshotEndpoint": iso_ms(endpoint_ms),
            "networkRequestSkipped": True,
        }
    else:
        endpoint = proof_for_minute(candidate, endpoint_ms, client)
        endpoint["frozenHistorySnapshotEndpoint"] = iso_ms(endpoint_ms)
        if endpoint.get("status") != "accepted" and metadata.get("active") is False:
            terminal = proof_for_terminal(candidate, endpoint_ms, client)
            if terminal.get("status") == "accepted-terminal":
                terminal["frozenHistorySnapshotEndpoint"] = iso_ms(endpoint_ms)
                endpoint = terminal

    first_ms = parse_iso_ms(first.get("firstRealCandle"))
    identity_ok = result["identityEvidence"]["status"] == "accepted"
    eligible_history = (
        identity_ok
        and first.get("status") == "accepted"
        and event.get("status") == "accepted"
        and first_ms is not None
        and first_ms <= event_minute
    )
    not_before = asset_identity.not_before_ms(str(candidate["baseSymbol"]))
    if not_before is not None and first_ms is not None:
        eligible_history = eligible_history and first_ms >= not_before
    eligible_tail = identity_ok and endpoint.get("status") == "accepted"
    terminal_ms = parse_iso_ms(endpoint.get("terminalBoundary"))
    eligible_terminal = (
        identity_ok
        and eligible_history
        and endpoint.get("status") == "accepted-terminal"
        and terminal_ms is not None
        and terminal_ms >= event_minute
    )
    result.update({
        "status": "eligible" if eligible_history or eligible_tail or eligible_terminal else "unresolved",
        "firstReal": first,
        "representativeEvent": event,
        "endpoint": endpoint,
        "eligibleHistory": eligible_history,
        "eligibleTail": eligible_tail,
        "eligibleTerminal": eligible_terminal,
    })
    return result


def load_rare_source_research(path: Path = RARE_SOURCE_RESEARCH_PATH) -> tuple[dict[str, Any], dict[str, Any]]:
    if not path.is_file():
        return {}, {"status": "absent", "path": str(path)}
    payload = read_json(path)
    symbols = payload.get("symbols") if isinstance(payload, dict) else None
    if not isinstance(symbols, dict):
        raise ValueError("rare source research is missing symbols")
    evidence = {
        "status": "available",
        "path": str(path.relative_to(ROOT)).replace("\\", "/"),
        "byteLength": path.stat().st_size,
        "sha256": sha256_file(path),
        "generatedAt": payload.get("generatedAt"),
        "scope": payload.get("scope"),
    }
    return symbols, evidence


def load_okx_exact_duplicate_evidence() -> dict[str, Any]:
    """Validate and bind the narrow legacy duplicate evidence into each plan."""
    evidence_path = ROOT / "validation" / "reports" / "okx_legacy_duplicate_evidence.json"
    try:
        snapshot = _stable_read_json(
            evidence_path, ROOT, "OKX exact-duplicate evidence"
        )
        if snapshot.value != okx_exact_policy.canonical_evidence_manifest():
            raise ValueError("OKX exact-duplicate evidence drifted from code policy")
        okx_exact_policy.validate_rest_evidence()
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
        raise ValueError("OKX exact-duplicate evidence is unreadable") from error
    return {
        "status": "available",
        "path": "validation/reports/okx_legacy_duplicate_evidence.json",
        "sha256": snapshot.file.sha256,
        "bundleSha256": okx_exact_policy.evidence_bundle_sha256(),
        "schemaVersion": okx_exact_policy.EVIDENCE_SCHEMA,
        "policySha256": okx_exact_policy.policy_sha256(),
        "scope": "three-exact-reviewed-okx-spot-2021-05-packages-with-rest-replay",
    }


def validate_okx_exact_duplicate_binding(
    inputs: dict[str, Any],
    policies: dict[str, Any],
) -> None:
    """Fail closed for stale plans, evidence drift, or policy broadening."""
    expected = load_okx_exact_duplicate_evidence()
    if inputs.get("okxExactDuplicateEvidence") != expected:
        raise ValueError("OKX exact-duplicate evidence binding drifted")
    if policies.get("okxSpotLegacyAuxVolumePolicy") != OKX_SPOT_LEGACY_AUX_VOLUME_POLICY:
        raise ValueError("OKX exact-duplicate parser policy drifted")


def _nested_value(value: Any, path: Sequence[str]) -> Any:
    cursor = value
    for key in path:
        if not isinstance(cursor, dict):
            return None
        cursor = cursor.get(key)
    return cursor


def _expected_coverage_segments(policy: dict[str, Any]) -> list[dict[str, Any]]:
    result = []
    for source, symbol, factor, start, end in policy["segments"]:
        result.append({
            "source": source,
            "marketSymbol": symbol,
            "priceFactor": float(factor),
            "start": start,
            "end": end,
            "archivePreferred": source in ARCHIVE_SOURCES,
        })
    return result


def load_source_coverage_research(
    path: Path = SOURCE_COVERAGE_RESEARCH_PATH,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Load only the SHA-pinned, symbol-explicit coverage report.

    This validator intentionally repeats the reviewed contracts in code.  The
    JSON is evidence for those exact paths, not authority to invent a new path.
    """
    if not path.is_file():
        return {}, {"status": "absent", "path": str(path)}
    actual_sha = sha256_file(path)
    if actual_sha != SOURCE_COVERAGE_RESEARCH_SHA256:
        raise ValueError("source coverage research SHA-256 does not match reviewed policy")
    payload = read_json(path)
    if not isinstance(payload, dict) or payload.get("schemaVersion") != "unresolved-source-research-v1":
        raise ValueError("source coverage research has an unsupported schema")
    symbols = payload.get("symbols")
    if not isinstance(symbols, dict) or set(symbols) != set(SOURCE_COVERAGE_POLICIES):
        raise ValueError("source coverage research symbol set differs from reviewed policy")
    for base, policy in SOURCE_COVERAGE_POLICIES.items():
        record = symbols.get(base)
        if not isinstance(record, dict):
            raise ValueError(f"source coverage research lacks {base}")
        if record.get("classification") != policy["classification"]:
            raise ValueError(f"source coverage classification drifted: {base}")
        if _nested_value(record, policy["probePath"]) != policy["probeSha256"]:
            raise ValueError(f"source coverage probe SHA drifted: {base}")
        expected_okx_months = policy.get("okxArchiveMonths")
        if expected_okx_months is not None and _nested_value(
            record, ("archiveMonths", "okxSpot")
        ) != expected_okx_months:
            raise ValueError(f"source coverage OKX SPOT archive months drifted: {base}")
        reported = record.get("recommendedSegments")
        if not isinstance(reported, list) or len(reported) != len(policy["segments"]):
            raise ValueError(f"source coverage segment count drifted: {base}")
        for expected_tuple, row in zip(policy["segments"], reported):
            expected_source, symbol, factor, start, end = expected_tuple
            report_source = str(row.get("source") or "")
            if base == "SATS" and report_source == policy.get("reportFirstSource"):
                # The report recommends a trade archive only after a new
                # aggregation gate.  The explicit policy above substitutes
                # the same Bybit contract's bounded Kline API for now.
                report_source = "bybit"
            if (
                report_source != expected_source
                or row.get("marketSymbol") != symbol
                or float(row.get("priceFactor", math.nan)) != float(factor)
                or parse_iso_ms(row.get("start")) != parse_iso_ms(start)
                or parse_iso_ms(row.get("end")) != parse_iso_ms(end)
            ):
                raise ValueError(f"source coverage contract, factor or boundary drifted: {base}")
            factor_check = asset_identity.candidate_price_factor(base, symbol)
            if factor_check is None or factor_check != float(factor):
                raise ValueError(f"source coverage identity/factor conflicts with registry: {base}/{symbol}")
        first_ms = parse_iso_ms(policy["segments"][0][3])
        not_before = asset_identity.not_before_ms(base)
        if first_ms is None or (not_before is not None and first_ms < not_before):
            raise ValueError(f"source coverage starts before identity boundary: {base}")
    evidence = {
        "status": "available",
        "path": str(path.relative_to(ROOT)).replace("\\", "/")
        if path.is_relative_to(ROOT)
        else str(path),
        "byteLength": path.stat().st_size,
        "sha256": actual_sha,
        "generatedAt": payload.get("generatedAt"),
        "schemaVersion": payload.get("schemaVersion"),
        "admittedSymbols": sorted(SOURCE_COVERAGE_POLICIES),
        "contractPolicy": "sha-pinned-explicit-per-symbol-no-inference",
    }
    return symbols, evidence


def coverage_segments(
    base: str,
    record: dict[str, Any],
    endpoint_ms: int,
    terminal_ms: int | None,
) -> list[dict[str, Any]]:
    """Return the reviewed minimum-API contiguous path for one symbol."""
    policy = SOURCE_COVERAGE_POLICIES.get(base)
    if policy is None:
        return []
    # Re-check record contents at use time so a caller cannot validate one
    # payload and then pass a mutated in-memory record.
    if record.get("classification") != policy["classification"]:
        raise ValueError(f"source coverage classification drifted at use: {base}")
    segments = _expected_coverage_segments(policy)
    coverage_limit = (terminal_ms if terminal_ms is not None else endpoint_ms) + INTERVAL_MS
    if parse_iso_ms(segments[-1]["end"]) != coverage_limit:
        raise ValueError(f"source coverage exceeds or falls short of terminal: {base}")
    for left, right in zip(segments, segments[1:]):
        if parse_iso_ms(left["end"]) != parse_iso_ms(right["start"]):
            raise ValueError(f"source coverage is not contiguous: {base}")
    return segments


def coverage_contract(
    base: str,
    segment: dict[str, Any],
    *,
    research_evidence: dict[str, Any],
    terminal_boundary: str | None = None,
) -> dict[str, Any]:
    source = str(segment["source"])
    symbol = str(segment["marketSymbol"])
    factor = float(segment["priceFactor"])
    exchange_base = base_symbol_from_market("okx" if source == "okx_spot" else source, symbol)
    return {
        "source": source,
        "marketSymbol": symbol,
        "priceFactor": factor,
        "verifiedStart": segment["start"],
        "startBoundary": "research-sha-bound-explicit-source-coverage",
        "activeAtDiscovery": terminal_boundary is None,
        "archivePreferred": source in ARCHIVE_SOURCES,
        "identityMode": "exact" if exchange_base == base else "explicit-unit-alias",
        "marketType": (
            "SPOT" if source in {"okx_spot", "binance_spot"}
            else ("LINEAR" if source == "bybit" else "UM_FUTURES")
        ),
        "retrievalMode": (
            "official-monthly-and-daily-archive"
            if source in {"binance", "binance_spot"}
            else (
                "official-monthly-archive"
                if source == "okx_spot"
                else "bounded-kline-api"
            )
        ),
        "terminalBoundary": terminal_boundary,
        "researchEvidence": research_evidence,
    }


def _research_candle_proof(
    candle: dict[str, Any],
    *,
    canonical_url: str | None,
    evidence: dict[str, Any],
    status: str = "accepted",
) -> dict[str, Any]:
    values = candle.get("ohlcv")
    if not isinstance(values, list) or len(values) != 5:
        raise ValueError("research candle must contain five OHLCV values")
    timestamp = _safe_int(candle.get("ts"))
    if timestamp is None:
        raise ValueError("research candle has no timestamp")
    normalized = {
        "time": timestamp // 1000,
        "open": values[0],
        "high": values[1],
        "low": values[2],
        "close": values[3],
        "volume": values[4],
    }
    validate_normalized_candle(normalized)
    return {
        "status": status,
        "canonicalUrl": canonical_url,
        "researchEvidence": evidence,
        "normalizedCandle": {
            **normalized,
            "time": iso_ms(timestamp),
        },
    }


def research_candidate(
    base: str,
    record: dict[str, Any],
    representative: EventPoint,
    endpoint_ms: int,
    research_evidence: dict[str, Any],
) -> dict[str, Any]:
    """Convert independently verified rare-source evidence into a candidate."""
    source_name = str(record.get("source") or "")
    if source_name == "okx_archive":
        source, market_type, retrieval = "okx", "SWAP", "official-monthly-archive"
        first_row = record.get("firstPublishedCandle")
        first_boundary = (
            "verified-official-archive-service-boundary"
            if record.get("resolution") == "resolved_with_source_boundary"
            else "true-first-real-candle"
        )
        first_url = record.get("eventArchiveUrl")
        event_url = record.get("eventArchiveUrl")
        last_row = record.get("lastPublishedCandle")
        endpoint_url = record.get("eventArchiveUrl")
        active = False
    elif source_name == "okx_spot_archive_with_bounded_rest_tail":
        source, market_type = "okx_spot", "SPOT"
        retrieval = "official-monthly-archive-with-bounded-rest-tail"
        first_row = record.get("firstCandle")
        first_boundary = "true-first-real-candle"
        first_url = record.get("firstProbeUrl")
        event_url = record.get("eventUrl")
        last_row = record.get("lastCandle")
        endpoint_url = record.get("lastProbeUrl")
        active = True
    elif source_name == "bybit_spot":
        source, market_type, retrieval = "bybit_spot", "SPOT", "bounded-api-no-official-archive"
        first_row = record.get("firstAcceptedCandle")
        first_boundary = "asset-identity-not-before"
        first_url = record.get("firstProbeUrl")
        event_url = record.get("eventUrl")
        last_row = record.get("lastCandle")
        endpoint_url = record.get("lastProbeUrl")
        active = True
    elif source_name == "bybit_linear":
        source, market_type, retrieval = "bybit", "LINEAR", "bounded-api-terminal-contract"
        first_row = record.get("firstCandle")
        first_boundary = "true-first-real-candle"
        first_url = record.get("firstProbeUrl")
        event_url = record.get("eventUrl")
        last_row = record.get("lastPublishedCandle")
        endpoint_url = record.get("terminalProbeUrl")
        active = False
    else:
        raise ValueError(f"unsupported rare research source for {base}: {source_name!r}")
    if not isinstance(first_row, dict) or not isinstance(record.get("eventCandle"), dict) or not isinstance(last_row, dict):
        raise ValueError(f"rare research record lacks required candle evidence: {base}")

    first = _research_candle_proof(
        first_row, canonical_url=first_url, evidence=research_evidence
    )
    first["firstRealCandle"] = iso_ms(int(first_row["ts"]))
    first["startBoundary"] = first_boundary
    if record.get("sourceBoundary"):
        first["sourceBoundaryEvidence"] = record["sourceBoundary"]
    event = _research_candle_proof(
        record["eventCandle"], canonical_url=event_url, evidence=research_evidence
    )
    event.update({
        "sourceRowId": representative.source_row_id,
        "event": representative.kind,
        "eventTime": representative.time_text,
        "eventTimeUtc": iso_ms(representative.time_ms),
        "priceDiagnostic": price_diagnostic(event, representative.price),
    })
    last_ms = int(last_row["ts"])
    terminal = last_ms < endpoint_ms
    endpoint = _research_candle_proof(
        last_row,
        canonical_url=endpoint_url,
        evidence=research_evidence,
        status="accepted-terminal" if terminal else "accepted",
    )
    endpoint["frozenHistorySnapshotEndpoint"] = iso_ms(endpoint_ms)
    if terminal:
        endpoint.update({
            "terminalBoundary": iso_ms(last_ms),
            "boundaryPolicy": "official-published-terminal-candle",
            "terminalEvidence": record.get("terminalEvidence") or record.get("terminalBoundary") or record.get("sourceBoundary"),
        })
    symbol = str(record["marketSymbol"])
    factor = float(record.get("priceFactor", 1.0))
    candidate = {
        "baseSymbol": base,
        "source": source,
        "marketSymbol": symbol,
        "exchangeBase": base_symbol_from_market("okx" if source == "okx_spot" else source, symbol),
        "priceFactor": factor,
        "identityMode": "exact",
        "marketType": market_type,
        "retrievalMode": retrieval,
        "identityEvidence": {
            "status": "accepted",
            "requestedBase": base,
            "exchangeBase": base,
            "identityMode": "exact",
            "priceFactor": factor,
            "numericPrefixInference": False,
            "registryPolicyVersion": asset_identity.POLICY_VERSION,
            "researchEvidence": research_evidence,
            "finding": record.get("identityFinding") or record.get("identityEvidence"),
        },
        "inventory": {"active": active, "status": "research-verified"},
        "directProbeEligible": False,
        "firstReal": first,
        "representativeEvent": event,
        "endpoint": endpoint,
        "eligibleHistory": int(first_row["ts"]) <= floor_minute(representative.time_ms),
        "eligibleTail": not terminal and last_ms == endpoint_ms,
        "eligibleTerminal": terminal and last_ms >= floor_minute(representative.time_ms),
        "status": "eligible",
        "researchOverride": True,
    }
    factor_check = asset_identity.candidate_price_factor(base, symbol)
    if factor_check is None or factor_check != factor:
        raise ValueError(f"rare research identity/factor conflicts with registry: {base}/{symbol}")
    not_before = asset_identity.not_before_ms(base)
    if not_before is not None and int(first_row["ts"]) < not_before:
        raise ValueError(f"rare research begins before identity boundary: {base}")
    return candidate


def existing_1m_frame(index: dict[str, Any], base: str) -> dict[str, Any] | None:
    symbol = index.get("symbols", {}).get(base)
    if not isinstance(symbol, dict):
        return None
    frame = symbol.get("timeframes", {}).get(TIMEFRAME)
    return frame if isinstance(frame, dict) else None


def representative_event(events: Sequence[EventPoint]) -> EventPoint:
    if not events:
        raise ValueError("representative event requires at least one event")
    # The earliest event is the strongest bounded representative: proving only
    # a median event can accidentally select a contract listed after earlier
    # workbook trades (USTC was the regression case).
    return events[0]


def select_contracts(candidates: Sequence[dict[str, Any]]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    history = [
        row
        for row in candidates
        if row.get("eligibleHistory") is True
        and parse_iso_ms(row.get("firstReal", {}).get("firstRealCandle")) is not None
    ]
    tail = [
        row
        for row in candidates
        if row.get("eligibleTail") is True or row.get("eligibleTerminal") is True
    ]
    history_choice = min(
        history,
        key=lambda row: (
            SOURCE_PRIORITY.get(str(row["source"]), 99),
            parse_iso_ms(row["firstReal"]["firstRealCandle"]),
            0 if row.get("eligibleTail") is True else 1,
            0 if row["source"] in ARCHIVE_SOURCES else 1,
            str(row["marketSymbol"]),
        ),
        default=None,
    )
    tail_choice = min(
        tail,
        key=lambda row: (
            SOURCE_PRIORITY[str(row["source"])],
            str(row["marketSymbol"]),
        ),
        default=None,
    )
    return history_choice, tail_choice


def compact_contract(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    first = row.get("firstReal", {})
    endpoint = row.get("endpoint", {})
    result = {
        "source": row["source"],
        "marketSymbol": row["marketSymbol"],
        "priceFactor": float(row["priceFactor"]),
        "verifiedStart": first.get("firstRealCandle"),
        "startBoundary": first.get("startBoundary", "true-first-real-candle"),
        "activeAtDiscovery": bool((row.get("inventory") or {}).get("active")),
        "archivePreferred": row["source"] in ARCHIVE_SOURCES,
        "identityMode": row["identityMode"],
    }
    if endpoint.get("terminalBoundary"):
        result["terminalBoundary"] = endpoint["terminalBoundary"]
    if row.get("marketType"):
        result["marketType"] = row["marketType"]
    if row.get("retrievalMode"):
        result["retrievalMode"] = row["retrievalMode"]
    return result


def source_segments(
    history: dict[str, Any],
    tail: dict[str, Any] | None,
    endpoint_ms: int,
) -> list[dict[str, Any]]:
    start_ms = parse_iso_ms(history.get("firstReal", {}).get("firstRealCandle"))
    if start_ms is None:
        raise ValueError("selected history contract has no first real candle")
    tail_ms = (
        parse_iso_ms((tail or {}).get("firstReal", {}).get("firstRealCandle"))
        if tail is not None
        else None
    )
    history_key = (
        history["source"], history["marketSymbol"], float(history["priceFactor"])
    )
    tail_key = (
        tail["source"], tail["marketSymbol"], float(tail["priceFactor"])
    ) if tail is not None else None
    terminal_ms = parse_iso_ms((tail or {}).get("endpoint", {}).get("terminalBoundary"))
    if tail is None or tail_key == history_key or tail_ms is None or tail_ms <= start_ms:
        end_ms = (
            endpoint_ms + INTERVAL_MS
            if history.get("eligibleTail")
            else (terminal_ms + INTERVAL_MS if terminal_ms is not None else None)
        )
        return [{
            "source": history["source"],
            "marketSymbol": history["marketSymbol"],
            "priceFactor": float(history["priceFactor"]),
            "start": iso_ms(start_ms),
            "end": iso_ms(end_ms),
            "archivePreferred": history["source"] in ARCHIVE_SOURCES,
        }]
    return [
        {
            "source": history["source"],
            "marketSymbol": history["marketSymbol"],
            "priceFactor": float(history["priceFactor"]),
            "start": iso_ms(start_ms),
            "end": iso_ms(tail_ms),
            "archivePreferred": history["source"] in ARCHIVE_SOURCES,
        },
        {
            "source": tail["source"],
            "marketSymbol": tail["marketSymbol"],
            "priceFactor": float(tail["priceFactor"]),
            "start": iso_ms(tail_ms),
            "end": iso_ms(
                endpoint_ms + INTERVAL_MS
                if tail.get("eligibleTail")
                else (terminal_ms + INTERVAL_MS if terminal_ms is not None else None)
            ),
            "archivePreferred": tail["source"] in ARCHIVE_SOURCES,
        },
    ]


def cost_optimized_segments(
    history: dict[str, Any],
    selected_tail: dict[str, Any] | None,
    candidates: Sequence[dict[str, Any]],
    endpoint_ms: int,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """Build the strict-priority path; never trade provenance for API cost.

    The selected history contract is the highest-priority venue with verified
    history.  A lower-priority candidate may contribute only a prefix that
    predates that contract's first real candle.  It may not replace a later
    OKX interval just because its archive/API path is cheaper.  The reviewed
    SHA-bound exceptions continue to be handled separately by
    ``coverage_segments``.
    """
    original = source_segments(history, selected_tail, endpoint_ms)
    history_start = parse_iso_ms(history.get("firstReal", {}).get("firstRealCandle"))
    if history_start is None:
        raise ValueError("selected history contract has no first real candle")

    def contract_key(row: dict[str, Any]) -> tuple[str, str, float]:
        return (
            str(row["source"]),
            str(row["marketSymbol"]),
            float(row["priceFactor"]),
        )

    # Construct only the permitted earlier fallback prefix.  At each boundary
    # the best source that has actually started is selected; once the primary
    # source starts, no lower-priority candidate can cover the later range.
    prefix_candidates: list[tuple[int, int, dict[str, Any]]] = []
    seen: set[tuple[str, str, float]] = set()
    for candidate in [history, *candidates]:
        if candidate.get("eligibleHistory") is not True and candidate is not history:
            continue
        first_ms = parse_iso_ms(candidate.get("firstReal", {}).get("firstRealCandle"))
        if first_ms is None or first_ms >= history_start:
            continue
        key = contract_key(candidate)
        if key in seen:
            continue
        seen.add(key)
        prefix_candidates.append((
            SOURCE_PRIORITY.get(str(candidate["source"]), 99),
            first_ms,
            candidate,
        ))

    if not prefix_candidates:
        return original, selected_tail

    boundaries = sorted({first_ms for _, first_ms, _ in prefix_candidates} | {history_start})
    prefix: list[dict[str, Any]] = []
    for start_ms, end_ms in zip(boundaries, boundaries[1:]):
        active = [item for item in prefix_candidates if item[1] <= start_ms]
        if not active:
            continue
        _, _, chosen = min(
            active,
            key=lambda item: (item[0], item[1], str(item[2]["marketSymbol"])),
        )
        prefix.append({
            "source": chosen["source"],
            "marketSymbol": chosen["marketSymbol"],
            "priceFactor": float(chosen["priceFactor"]),
            "start": iso_ms(start_ms),
            "end": iso_ms(end_ms),
            "archivePreferred": chosen["source"] in ARCHIVE_SOURCES,
        })

    return prefix + original, selected_tail


def estimated_retrieval(segments: Sequence[dict[str, Any]], endpoint_ms: int) -> dict[str, Any]:
    archive_months: set[tuple[str, str, str]] = set()
    daily_archives: set[tuple[str, str, str]] = set()
    api_pages = 0
    unresolved_segments = 0
    api_ranges: list[dict[str, Any]] = []

    def add_api_range(source: str, symbol: str, start: int, end: int, reason: str) -> None:
        nonlocal api_pages
        if end <= start:
            return
        page_size = builder.OKX_USABLE_PAGE_SIZE if source in {"okx", "okx_spot"} else 1000
        pages = math.ceil((end - start) / INTERVAL_MS / page_size)
        api_pages += pages
        api_ranges.append({
            "source": source,
            "marketSymbol": symbol,
            "start": iso_ms(start),
            "end": iso_ms(end),
            "pageUpperBound": pages,
            "reason": reason,
        })

    for segment in segments:
        start_ms = parse_iso_ms(segment.get("start"))
        end_ms = parse_iso_ms(segment.get("end")) or (endpoint_ms + INTERVAL_MS)
        if start_ms is None or end_ms <= start_ms:
            unresolved_segments += 1
            continue
        source = str(segment["source"])
        symbol = str(segment["marketSymbol"])
        if source in ARCHIVE_SOURCES:
            if source in {"okx", "okx_spot"}:
                archive_timezone = timezone(timedelta(hours=8))
                endpoint_local = datetime.fromtimestamp(endpoint_ms / 1000, archive_timezone)
                archive_end = int(endpoint_local.replace(
                    day=1, hour=0, minute=0, second=0, microsecond=0
                ).timestamp() * 1000)
                archive_start = (
                    int(datetime(2023, 7, 1, tzinfo=archive_timezone).timestamp() * 1000)
                    if source == "okx"
                    else start_ms
                )
            else:
                archive_timezone = timezone.utc
                endpoint_utc = datetime.fromtimestamp(endpoint_ms / 1000, timezone.utc)
                archive_end = int(endpoint_utc.replace(
                    day=1, hour=0, minute=0, second=0, microsecond=0
                ).timestamp() * 1000)
                archive_start = start_ms

            covered_start = max(start_ms, archive_start)
            covered_end = min(end_ms, archive_end)
            add_api_range(source, symbol, start_ms, min(end_ms, archive_start), "before-official-archive-service-boundary")
            tail_start = max(start_ms, archive_end)
            tail_end = end_ms
            if tail_end > tail_start and source in {"binance", "binance_spot"}:
                # Data Vision publishes immutable daily 1m archives during the
                # current UTC month.  They remain archive work, not REST pages.
                cursor = datetime.fromtimestamp(tail_start / 1000, timezone.utc).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                last = datetime.fromtimestamp((tail_end - 1) / 1000, timezone.utc).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                while cursor <= last:
                    daily_archives.add((source, symbol, cursor.strftime("%Y-%m-%d")))
                    cursor += timedelta(days=1)
            else:
                add_api_range(source, symbol, tail_start, tail_end, "frozen-current-month-tail")
            if covered_end > covered_start:
                cursor = datetime.fromtimestamp(covered_start / 1000, archive_timezone).replace(
                    day=1, hour=0, minute=0, second=0, microsecond=0
                )
                last = datetime.fromtimestamp((covered_end - 1) / 1000, archive_timezone).replace(
                    day=1, hour=0, minute=0, second=0, microsecond=0
                )
                while cursor <= last:
                    archive_months.add((source, symbol, cursor.strftime("%Y-%m")))
                    cursor = (
                        cursor.replace(year=cursor.year + 1, month=1)
                        if cursor.month == 12
                        else cursor.replace(month=cursor.month + 1)
                    )
        else:
            add_api_range(source, symbol, start_ms, end_ms, "source-has-no-supported-official-archive")
    return {
        "strategy": "official-monthly-archives-first; bounded API only for archive gaps and tails",
        "archivePackageUpperBound": len(archive_months) + len(daily_archives),
        "monthlyArchivePackageUpperBound": len(archive_months),
        "dailyArchivePackageUpperBound": len(daily_archives),
        "apiPageUpperBoundForNonArchiveSegments": api_pages,
        "boundedApiRanges": api_ranges,
        "unresolvedSegmentCount": unresolved_segments,
        "archivePackages": [
            {"source": source, "marketSymbol": symbol, "month": month}
            for source, symbol, month in sorted(archive_months)
        ],
        "dailyArchivePackages": [
            {"source": source, "marketSymbol": symbol, "date": date}
            for source, symbol, date in sorted(daily_archives)
        ],
    }


def unresolved_evidence(base: str, candidates: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    evidence: list[dict[str, Any]] = []
    for row in candidates:
        reasons = []
        for key in ("firstReal", "representativeEvent", "endpoint"):
            proof = row.get(key, {})
            if proof.get("status") != "accepted":
                reasons.append({
                    "gate": key,
                    "status": proof.get("status"),
                    "reason": proof.get("reason", "not_accepted"),
                    "canonicalUrl": proof.get("canonicalUrl"),
                })
        evidence.append({
            "baseSymbol": base,
            "source": row["source"],
            "marketSymbol": row["marketSymbol"],
            "priceFactor": row["priceFactor"],
            "reasons": reasons or [{"gate": "selection", "reason": "no_eligible_history_contract"}],
        })
    return evidence or [{"baseSymbol": base, "reason": "no_candidates_enumerated"}]


def build_discovery(
    *,
    trades_path: Path,
    index_path: Path,
    client: EvidenceClient,
    bases: set[str] | None,
    probe_limit: int | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    trades = read_json(trades_path)
    index = read_json(index_path)
    events_by_base = trade_events_by_base(trades)
    all_bases = sorted(events_by_base)
    selected_bases = sorted((set(all_bases) if bases is None else set(all_bases) & bases))
    missing = {base for base in all_bases if existing_1m_frame(index, base) is None}
    early_prefix = set()
    for base, events in events_by_base.items():
        frame = existing_1m_frame(index, base)
        start_ms = parse_iso_ms((frame or {}).get("start"))
        if start_ms is not None and any(floor_minute(event.time_ms) < start_ms for event in events):
            early_prefix.add(base)
    target_bases = [base for base in selected_bases if base in missing or base in early_prefix]
    endpoint_ms = snapshot_endpoint_ms(str(index["historySnapshotAt"]))
    inventory, inventory_audit = load_inventories(client)
    rare_symbols, rare_research_evidence = load_rare_source_research()
    coverage_symbols, coverage_research_evidence = load_source_coverage_research()
    okx_exact_duplicate_evidence = load_okx_exact_duplicate_evidence()

    probe_set = set(target_bases if probe_limit is None else target_bases[:probe_limit])
    actions: list[dict[str, Any]] = []
    report_symbols: dict[str, Any] = {}
    for base in target_bases:
        events = events_by_base[base]
        representative = representative_event(events)
        candidates = [
            probe_candidate(
                candidate,
                representative,
                endpoint_ms,
                inventory,
                client,
                probe=base in probe_set,
            )
            for candidate in candidate_symbols(base)
        ]
        rare_record = rare_symbols.get(base)
        if base in probe_set and isinstance(rare_record, dict):
            rare_candidate = research_candidate(
                base,
                rare_record,
                representative,
                endpoint_ms,
                rare_research_evidence,
            )
            candidates.append(rare_candidate)
        else:
            rare_candidate = None
        history, tail = select_contracts(candidates)
        status = "ready" if history is not None and tail is not None else "unresolved"
        kind = "create_1m" if base in missing else "extend_1m_prefix"
        forced_terminal_ms = (
            parse_iso_ms((rare_candidate or {}).get("endpoint", {}).get("terminalBoundary"))
            if isinstance(rare_record, dict)
            and rare_record.get("resolution") == "resolved_with_terminal_boundary"
            else None
        )
        coverage_limit_ms = forced_terminal_ms or endpoint_ms
        coverage_record = coverage_symbols.get(base)
        coverage_override = base in probe_set and isinstance(coverage_record, dict)
        if coverage_override:
            segments = coverage_segments(
                base,
                coverage_record,
                endpoint_ms,
                forced_terminal_ms,
            )
            terminal_text = iso_ms(forced_terminal_ms) if forced_terminal_ms is not None else None
            history_contract = coverage_contract(
                base,
                segments[0],
                research_evidence=coverage_research_evidence,
            )
            tail_contract = coverage_contract(
                base,
                segments[-1],
                research_evidence=coverage_research_evidence,
                terminal_boundary=terminal_text,
            )
            # Keep evidence-rich live candidates in candidateEvidence, while
            # selecting the reviewed multi-segment path for execution.
            status = "ready"
        else:
            if status == "ready":
                segments, tail = cost_optimized_segments(
                    history, tail, candidates, coverage_limit_ms
                )
            else:
                segments = []
            history_contract = compact_contract(history)
            tail_contract = compact_contract(tail)
        retrieval = estimated_retrieval(segments, endpoint_ms)
        documented_source_gaps: list[dict[str, Any]] = []
        if status == "ready" and base == "CVC":
            documented_source_gaps = [derive_cvc_documented_source_gap()]
            annotate_documented_unavailable_packages(
                retrieval, documented_source_gaps
            )
        blocked_reason = None
        api_limit = (
            MAX_EXCEPTIONAL_API_PAGES
            if coverage_override and base == "WOO"
            else MAX_BOUNDED_API_PAGES
        )
        if (
            status == "ready"
            and int(retrieval["apiPageUpperBoundForNonArchiveSegments"])
            > api_limit
        ):
            status = "unresolved"
            blocked_reason = "large_api_pagination_forbidden"
        coverage_end_ms = (
            max(
                value
                for segment in segments
                if (value := parse_iso_ms(segment.get("end"))) is not None
            ) - INTERVAL_MS
            if segments
            else None
        )
        trade_ids = sorted({event.source_row_id for event in events})
        event_minutes = sorted({floor_minute(event.time_ms) for event in events})
        action = {
            "baseSymbol": base,
            "kind": kind,
            "status": status,
            "selectedHistoryContract": history_contract,
            "selectedTailContract": tail_contract,
            "sourceSegments": segments,
            "tradeSourceRowIds": trade_ids,
            "requiredEventMinutes": [iso_ms(value) for value in event_minutes],
            "representativeEvent": {
                "sourceRowId": representative.source_row_id,
                "event": representative.kind,
                "eventTime": representative.time_text,
                "eventTimeUtc": iso_ms(representative.time_ms),
                "workbookAveragePrice": representative.price,
                "averagePriceIsDiagnosticOnly": True,
            },
            "estimatedRetrieval": retrieval,
            "documentedSourceGaps": documented_source_gaps,
            "blockedReason": blocked_reason,
            "forcedTerminalBoundary": iso_ms(forced_terminal_ms),
            "forcedTerminalEvidence": (
                (rare_candidate or {}).get("endpoint") if forced_terminal_ms is not None else None
            ),
            "frameTemplate": ({
                "file": f"/data/history/{base}/1m.json",
                "source": segments[-1]["source"],
                "marketSymbol": segments[-1]["marketSymbol"],
                "priceFactor": float(segments[-1]["priceFactor"]),
                "sourceSelection": "full-workbook-bootstrap-archive-first-v1",
                "sourceSegments": segments,
                "documentedSourceGaps": documented_source_gaps,
                "sourceSegmentationVersion": 6,
                "requestedStart": segments[0]["start"],
                "requestedEnd": iso_ms(coverage_end_ms),
                "terminalCandidate": {
                    **tail_contract,
                    "historyCandidate": True,
                },
                "bootstrapPlanSchema": PLAN_SCHEMA,
            } if status == "ready" else None),
            # Discovery never fills these. Apply requires an external archive-
            # first builder to stage the complete validated 1m file and bind it
            # to the immutable plan by SHA-256.
            "stagedHistoryFile": None,
            "stagedHistorySha256": None,
            "candidateEvidence": candidates,
            "rareSourceResearch": rare_research_evidence if isinstance(rare_record, dict) else None,
            "sourceCoverageResearch": (
                coverage_research_evidence if coverage_override else None
            ),
            "sourceCoveragePolicy": (
                {
                    "classification": SOURCE_COVERAGE_POLICIES[base]["classification"],
                    "pipelineDecision": SOURCE_COVERAGE_POLICIES[base].get("pipelineDecision"),
                    "apiPageLimit": api_limit,
                    "okxSpotLegacyAuxVolumePolicyRequired": any(
                        segment["source"] == "okx_spot" for segment in segments
                    ),
                }
                if coverage_override
                else None
            ),
            "unresolvedEvidence": (
                [{
                    "baseSymbol": base,
                    "reason": blocked_reason,
                    "apiPageUpperBound": retrieval["apiPageUpperBoundForNonArchiveSegments"],
                    "maximumBoundedApiPages": api_limit,
                    "requiredResolution": "find a verified official archive or narrower source segment",
                }]
                if blocked_reason
                else (unresolved_evidence(base, candidates) if status != "ready" else [])
            ),
        }
        actions.append(action)
        report_symbols[base] = {
            "status": "planned" if status == "ready" else "unresolved",
            "kind": kind,
            "selectedHistoryContract": action["selectedHistoryContract"],
            "selectedTailContract": action["selectedTailContract"],
            "evidence": (
                [
                    (
                        {"status": "accepted", "sourceCoverageResearch": coverage_research_evidence}
                        if coverage_override
                        else history["firstReal"]
                    ),
                    history["representativeEvent"],
                    (
                        {"status": "accepted", "sourceCoverageResearch": coverage_research_evidence}
                        if coverage_override
                        else tail["endpoint"]
                    ),
                ]
                if status == "ready"
                else action["unresolvedEvidence"]
            ),
        }

    action_counts = Counter(action["status"] for action in actions)
    plan = {
        "schemaVersion": PLAN_SCHEMA,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "discoveryMode": "network" if client.allow_network else "cache-only",
        "inputs": {
            "tradesPath": str(trades_path.relative_to(ROOT)).replace("\\", "/"),
            "tradesSha256": sha256_file(trades_path),
            "indexPath": str(index_path.relative_to(ROOT)).replace("\\", "/"),
            "indexSha256": sha256_file(index_path),
            "historySnapshotAt": index["historySnapshotAt"],
            "historySnapshotEndpoint": iso_ms(endpoint_ms),
            "rareSourceResearch": rare_research_evidence,
            "sourceCoverageResearch": coverage_research_evidence,
            "okxExactDuplicateEvidence": okx_exact_duplicate_evidence,
        },
        "scope": {
            "allWorkbookBases": len(all_bases),
            "existingIndexBases": len(index.get("symbols", {})),
            "missingBases": sorted(missing),
            "missingBaseCount": len(missing),
            "existingPrefixExpansionBases": sorted(early_prefix),
            "targetBases": target_bases,
            "targetBaseCount": len(target_bases),
            "probedBases": sorted(probe_set),
            "probeLimit": probe_limit,
        },
        "policies": {
            "timeframe": TIMEFRAME,
            "newBasesOnlyCreate1m": True,
            "archiveFirst": True,
            "largeApiPaginationForbidden": True,
            "maximumBoundedApiPagesPerBase": MAX_BOUNDED_API_PAGES,
            "maximumExceptionalApiPagesPerApprovedRange": MAX_EXCEPTIONAL_API_PAGES,
            "exceptionalApiPolicy": {
                "WOO": "one SHA-bound exact Bybit WOOUSDT prefix range, at most 52 successful pages",
            },
            "sourceCoverageApiPageBudgetCurrentPipeline": MAX_SOURCE_COVERAGE_API_PAGES,
            "sourceCoverageApiPageBudgetAfterSatsAggregation": SOURCE_COVERAGE_API_PAGES_AFTER_SATS_AGGREGATION,
            "okxSpotLegacyAuxVolumePolicy": OKX_SPOT_LEGACY_AUX_VOLUME_POLICY,
            "documentedSourceGapPolicy": DOCUMENTED_SOURCE_GAP_POLICY,
            "workbookAveragePrice": "diagnostic-only-no-threshold-gate",
            "numericPrefixAliases": "explicit-registry-only-no-inference",
            "assetIdentityPolicyVersion": asset_identity.POLICY_VERSION,
            "assetIdentityGuards": ["LUNC!=LUNA", "USTC!=UST", "BSV!=BCH", "ticker-era-policy"],
            "snapshotFrozen": True,
            "defaultMutation": "none",
            "applyRequiresExplicitFlag": "--apply-plan",
        },
        "actions": actions,
    }
    plan_validation = validate_discovery_plan(plan)
    report = {
        "schemaVersion": REPORT_SCHEMA,
        "generatedAt": plan["generatedAt"],
        "status": "passed" if not action_counts.get("unresolved") else "needs_resolution",
        "planPath": str(PLAN_PATH.relative_to(ROOT)).replace("\\", "/"),
        "inputs": plan["inputs"],
        "scope": plan["scope"],
        "counts": dict(action_counts),
        "network": {
            "requestCount": client.request_count,
            "cacheHits": client.cache_hits,
            "networkFetches": client.network_fetches,
        },
        "inventoryEvidence": inventory_audit,
        "archivePackageUpperBound": sum(
            int(action["estimatedRetrieval"]["archivePackageUpperBound"])
            for action in actions
        ),
        "apiPageUpperBoundForNonArchiveSegments": sum(
            int(action["estimatedRetrieval"]["apiPageUpperBoundForNonArchiveSegments"])
            for action in actions
        ),
        "symbols": report_symbols,
        "acceptanceChecks": plan_validation,
        "classificationContractNote": (
            "planned is not drawable; final drawable/unavailable classification is emitted by "
            "validation/reports/full_history_classification.json only after real index/file validation"
        ),
    }
    return plan, report


def validate_documented_source_gaps(action: dict[str, Any]) -> None:
    """Require the sole reviewed source hiatus and its package annotations."""
    base = str(action.get("baseSymbol") or "").upper()
    raw = action.get("documentedSourceGaps", [])
    if not isinstance(raw, list):
        raise ValueError(f"documented source gaps must be a list: {base}")
    if base != "CVC" or action.get("status") != "ready":
        if raw:
            raise ValueError(f"unauthorized documented source gap: {base}")
        return
    expected = [derive_cvc_documented_source_gap()]
    if raw != expected:
        raise ValueError("CVC documented source gap drifted from adjacent package evidence")
    frame = action.get("frameTemplate")
    if not isinstance(frame, dict) or frame.get("documentedSourceGaps") != expected:
        raise ValueError("CVC frame template lost documented source gap evidence")
    gap = raw[0]
    start = parse_iso_ms(gap.get("start"))
    end = parse_iso_ms(gap.get("end"))
    if start is None or end is None or end <= start:
        raise ValueError("CVC documented source gap has invalid boundaries")
    owners = []
    for segment in action.get("sourceSegments", []):
        segment_start = parse_iso_ms(segment.get("start"))
        segment_end = parse_iso_ms(segment.get("end"))
        if (
            segment.get("source") == gap["source"]
            and segment.get("marketSymbol") == gap["marketSymbol"]
            and segment_start is not None
            and segment_end is not None
            and segment_start <= start < end <= segment_end
        ):
            owners.append(segment)
    if len(owners) != 1:
        raise ValueError("CVC documented source gap is not inside one exact source segment")
    required = [parse_iso_ms(value) for value in action.get("requiredEventMinutes", [])]
    if any(value is not None and start <= value < end for value in required):
        raise ValueError("CVC documented source gap contains a required event minute")

    contracts = {
        (item["source"], item["marketSymbol"], item["month"]): item
        for item in gap["unavailableMonthlyPackages"]
    }
    declared: dict[tuple[str, str, str], dict[str, Any]] = {}
    for item in action.get("estimatedRetrieval", {}).get("archivePackages", []):
        key = (
            str(item.get("source")),
            str(item.get("marketSymbol")),
            str(item.get("month")),
        )
        if item.get("expectedStatus") is None:
            continue
        declared[key] = item
    if set(declared) != set(contracts):
        raise ValueError("CVC documented unavailable package set drifted")
    for key, contract in contracts.items():
        item = declared[key]
        if item != {
            "source": contract["source"],
            "marketSymbol": contract["marketSymbol"],
            "month": contract["month"],
            "expectedStatus": "documented-unavailable",
            "canonicalUrl": contract["url"],
            "documentedGapId": CVC_DOCUMENTED_GAP_ID,
        }:
            raise ValueError(f"CVC documented unavailable package contract drifted: {key}")


_V8_API_REPAIR_EVIDENCE_KEYS = {
    "repairPlanPath",
    "repairPlanSha256",
    "repairAuthorizationPath",
    "repairAuthorizationSha256",
    "apiReportPath",
    "apiReportSha256",
    "resolutionOverlayPath",
    "resolutionOverlaySha256",
}
V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS = (
    "schemaVersion",
    "repairPlanPath", "repairPlanSha256", "repairPlanBytes",
    "repairAuthorizationPath", "repairAuthorizationSha256", "repairAuthorizationBytes",
    "apiReportPath", "apiReportSha256", "apiReportBytes",
    "resolutionOverlayPath", "resolutionOverlaySha256", "resolutionOverlayBytes",
    "sourceOverrideEvidencePath", "sourceOverrideEvidenceSha256", "sourceOverrideEvidenceBytes",
    "businessUnavailableEvidencePath", "businessUnavailableEvidenceSha256",
    "businessUnavailableEvidenceBytes",
    "supersededV8ResultPath", "supersededV8ResultSha256", "supersededV8ResultBytes",
    "contractSha256", "sourceOverrideContractSha256",
    "businessUnavailableContractSha256",
)
_V9_API_REPAIR_EVIDENCE_KEYS = set(V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS)
_V9_API_REPAIR_AUTHORIZATION_KEYS = {
    "schemaVersion", "generatedAt", "status", "reviewedBy",
    "repairPlanPath", "repairPlanSha256", "repairPlanBytes", "contractSha256",
    "approvedUnreviewedScopeSha256", "approvedSourceOverrideScopeSha256",
    "approvedBusinessProbeScopeSha256", "approvedSourcePieceIds",
    "approvedJobPolicySha256", "apiRequestJobs", "networkEligibleJobs",
    "evidencePresentJobs", "physicalHttpAttemptUpperBound",
}
_V9_API_REPAIR_RESULT_KEYS = {
    "schemaVersion", "generatedAt", "status", "failure",
    "repairPlanPath", "repairPlanSha256", "repairPlanBytes",
    "repairAuthorizationPath", "repairAuthorizationSha256",
    "repairAuthorizationBytes", "resolutionOverlayPath",
    "resolutionOverlaySha256", "resolutionOverlayBytes",
    "sourceOverrideEvidencePath", "sourceOverrideEvidenceSha256",
    "sourceOverrideEvidenceBytes", "businessUnavailableEvidencePath",
    "businessUnavailableEvidenceSha256", "businessUnavailableEvidenceBytes",
    "supersededV8ResultPath", "supersededV8ResultSha256",
    "supersededV8ResultBytes", "contractSha256", "executionId",
    "executionIntentPath", "executionIntentSha256", "executionIntentBytes",
    "ledgerManifestPath", "ledgerManifestSha256", "ledgerManifestBytes",
    "requestJobs", "networkEligibleJobs", "evidencePresentJobs", "cachedJobs",
    "successfulJobs", "strictEmptyJobs", "businessErrorJobs", "failedJobs",
    "notAttemptedJobs", "physicalHttpAttemptsConsumed",
    "physicalHttpAttemptUpperBound", "returnedRows", "jobReports",
    "residualGaps", "reviewedDocumentedGaps", "reports",
    "historyIndexStateCommitted",
}
_V9_API_REPAIR_FRAME_REPORT_KEYS = {
    "baseSymbol", "status", "requestedStart", "requestedEnd", "historyFile",
    "historySha256", "historyBytes", "count", "start", "end",
    "sourceOverrideIds", "sourceOverrideMinutes", "effectiveSourceSegments",
    "effectiveSourceSegmentsSha256", "jobIds", "successfulJobs",
    "strictEmptyJobs", "businessErrorJobs", "returnedRows", "residualGaps",
    "reviewedDocumentedGaps", "continuityAudit",
}
_V9_API_REPAIR_CONTINUITY_AUDIT_KEYS = {
    "remainingGaps", "missingCandles", "gapSamples", "leading", "trailing"
}
_V9_API_REPAIR_EXECUTION_INTENT_KEYS = {
    "schemaVersion", "status", "createdAt", "executionId", "repairPlanPath",
    "repairPlanSha256", "repairPlanBytes", "repairAuthorizationPath",
    "repairAuthorizationSha256", "repairAuthorizationBytes", "contractSha256",
    "authorizedStateSha256", "authorizedStateBytes", "bindings", "jobsSha256",
    "jobPolicySha256", "networkEligibleJobs", "evidencePresentJobs",
    "physicalHttpAttemptUpperBound", "ledgerDirectory", "ledgerIdentitySha256",
    "authoritySnapshot",
}
_V9_API_REPAIR_LEDGER_MANIFEST_KEYS = {
    "schemaVersion", "status", "executionId", "repairPlanSha256",
    "repairAuthorizationSha256", "contractSha256",
    "physicalHttpAttemptUpperBound", "physicalHttpAttemptsConsumed", "jobs",
}
_V9_API_REPAIR_LEDGER_MANIFEST_JOB_KEYS = {
    "jobId", "canonicalUrl", "networkEligible", "maximumAttempts",
    "ledgerPath", "ledgerSha256", "ledgerBytes", "status", "attemptCount",
}
_V9_API_REPAIR_JOB_LEDGER_KEYS = {
    "schemaVersion", "executionId", "repairPlanSha256", "contractSha256",
    "jobId", "canonicalUrl", "networkEligible", "maximumAttempts",
    "attemptCount", "status", "inFlightAttempt", "attemptArtifacts", "result",
}
_V9_API_REPAIR_ATTEMPT_ARTIFACT_KEYS = {
    "attemptNumber", "path", "sha256", "bytes", "bodySha256", "bodyBytes",
    "httpStatus",
}
_V8_JOB_REPORT_KEYS = {
    "jobId",
    "baseSymbol",
    "contractSource",
    "source",
    "marketSymbol",
    "start",
    "end",
    "canonicalUrl",
    "status",
    "envelope",
    "parsedPayloadRows",
    "returnedRows",
    "clippedRows",
    "returnedMinuteRanges",
    "normalizedRowsSha256",
    "cacheKey",
    "cachePath",
    "cacheStatus",
    "cacheSha256",
    "cacheBytes",
    "cachePayloadRows",
    "rawCachePath",
    "rawPayloadSha256",
    "rawPayloadBytes",
    "responseArtifactPath",
    "responseArtifactSha256",
    "responseArtifactBytes",
    "ledgerAttemptCount",
}
_V8_REVIEWED_GAP_KEYS = {
    "id",
    "baseSymbol",
    "source",
    "marketSymbol",
    "timeframe",
    "start",
    "end",
    "reason",
    "boundaryDerivation",
    "originalGapId",
    "sourcePieceId",
    "resolutionOverlaySha256",
    "resolutionEvidenceSha256",
    "emptyJobIds",
    "cacheEvidence",
}
_V8_RESOLUTION_KEYS = {
    "baseSymbol",
    "start",
    "end",
    "disposition",
    "gapKind",
    "reason",
    "evidenceSha256",
    "emptyJobIds",
}
_V8_RESIDUAL_GAP_KEYS = {
    "baseSymbol", "gapKind", "originalGapId", "sourcePieceId",
    "contractSource", "source", "marketSymbol", "start", "end",
    "startMs", "endExclusiveMs", "minutes", "emptyJobIds",
    "requiredEventMinutesWithinGap",
}


def _require_sha256(value: Any, label: str) -> str:
    text = str(value or "").lower()
    if len(text) != 64 or any(character not in "0123456789abcdef" for character in text):
        raise ValueError(f"{label} is not a SHA-256 digest")
    return text


def _read_v8_bound_json(
    path_value: Any,
    sha_value: Any,
    label: str,
    *,
    artifacts: list[StableFileBinding] | None = None,
) -> tuple[dict[str, Any], Path, str]:
    expected = _require_sha256(sha_value, f"{label} SHA-256")
    raw_path = Path(str(path_value or ""))
    snapshot = _stable_read_json(
        raw_path, ROOT, label, expected_sha256=expected
    )
    path = snapshot.file.path
    value = snapshot.value
    if not isinstance(value, dict):
        raise ValueError(f"{label} is not a JSON object")
    if artifacts is not None:
        artifacts.append(snapshot.file)
    return value, path, expected


def _read_v9_bound_json(
    evidence: dict[str, Any],
    stem: str,
    label: str,
    *,
    optional: bool = False,
    artifacts: list[StableFileBinding] | None = None,
) -> tuple[dict[str, Any] | None, Path | None, str | None, int | None]:
    """Stable-open one exact v9 path/SHA/bytes evidence triplet."""

    path_value = evidence.get(f"{stem}Path")
    sha_value = evidence.get(f"{stem}Sha256")
    bytes_value = evidence.get(f"{stem}Bytes")
    values = (path_value, sha_value, bytes_value)
    if all(value is None for value in values):
        if optional:
            return None, None, None, None
        raise ValueError(f"{label} binding is required")
    if any(value is None for value in values):
        raise ValueError(f"{label} path/SHA/bytes must be supplied together")
    if isinstance(bytes_value, bool) or not isinstance(bytes_value, int) or bytes_value <= 0:
        raise ValueError(f"{label} byte length is invalid")
    expected_sha = _require_sha256(sha_value, f"{label} SHA-256")
    raw, binding = _stable_read_bytes(
        Path(str(path_value)),
        ROOT,
        label,
        expected_sha256=expected_sha,
        expected_bytes=bytes_value,
    )
    value = _strict_json_object_bytes(raw, label)
    if artifacts is not None:
        artifacts.append(binding)
    return value, binding.path, expected_sha, int(bytes_value)


def _bind_v9_file_record(
    record: Any,
    label: str,
    artifacts: list[StableFileBinding],
    *,
    path_key: str = "path",
    sha_key: str = "sha256",
    bytes_key: str = "bytes",
    allow_empty: bool = False,
) -> StableFileBinding:
    if not isinstance(record, dict):
        raise ValueError(f"{label} binding is malformed")
    byte_length = record.get(bytes_key)
    if (
        isinstance(byte_length, bool)
        or not isinstance(byte_length, int)
        or byte_length < 0
        or (byte_length == 0 and not allow_empty)
    ):
        raise ValueError(f"{label} byte length is invalid")
    binding = _stable_hash_file(
        Path(str(record.get(path_key) or "")),
        ROOT,
        label,
        expected_sha256=record.get(sha_key),
        expected_bytes=byte_length,
    )
    artifacts.append(binding)
    return binding


def _bind_v9_contract_files(
    contract: dict[str, Any],
    source_override_report: dict[str, Any],
    business_report: dict[str, Any] | None,
    artifacts: list[StableFileBinding],
) -> None:
    """Descriptor-bind every file-bearing immutable v9 contract edge."""

    bindings = contract.get("bindings")
    if not isinstance(bindings, dict):
        raise ValueError("v9 contract bindings are malformed")

    # State, stage index and histories are pre-repair authority snapshots.  A
    # successful v9 transaction is specifically authorized to replace those
    # paths, so reopening them against their old SHA after commit would reject
    # every legitimate repair.  Preserve their exact old projection here; the
    # current state/index chain and every repaired history are independently
    # stable-opened and replayed below from the committed result.
    state = bindings.get("state")
    stage_index = bindings.get("stageIndex")
    histories = bindings.get("histories")
    if (
        not isinstance(state, dict)
        or set(state) != {"path", "prePlanSha256", "archiveProjection"}
        or not str(state.get("path") or "")
        or _require_sha256(
            state.get("prePlanSha256"), "v9 pre-plan state SHA-256"
        ) != state.get("prePlanSha256")
        or not isinstance(state.get("archiveProjection"), dict)
        or not isinstance(stage_index, dict)
        or set(stage_index) != {"path", "sha256", "bytes"}
        or not str(stage_index.get("path") or "")
        or _require_sha256(
            stage_index.get("sha256"), "v9 pre-repair stage-index SHA-256"
        ) != stage_index.get("sha256")
        or isinstance(stage_index.get("bytes"), bool)
        or not isinstance(stage_index.get("bytes"), int)
        or int(stage_index["bytes"]) <= 0
        or not isinstance(histories, list)
        or not histories
    ):
        raise ValueError("v9 pre-repair state/index/history authority is malformed")
    expected_history_keys = {
        "baseSymbol", "path", "sha256", "bytes", "count", "start", "end",
        "requestedStart", "requestedEnd",
    }
    for position, record in enumerate(histories):
        if (
            not isinstance(record, dict)
            or set(record) != expected_history_keys
            or not str(record.get("baseSymbol") or "")
            or not str(record.get("path") or "")
            or _require_sha256(
                record.get("sha256"),
                f"v9 pre-repair history SHA-256 {position}",
            ) != record.get("sha256")
            or isinstance(record.get("bytes"), bool)
            or not isinstance(record.get("bytes"), int)
            or int(record["bytes"]) <= 0
            or isinstance(record.get("count"), bool)
            or not isinstance(record.get("count"), int)
            or int(record["count"]) <= 0
            or parse_iso_ms(record.get("start")) is None
            or parse_iso_ms(record.get("end")) is None
            or parse_iso_ms(record.get("requestedStart")) is None
            or parse_iso_ms(record.get("requestedEnd")) is None
        ):
            raise ValueError(f"v9 pre-repair history authority is malformed: {position}")
    for key, label in (
        ("archiveReport", "v9 archive report"),
        ("archiveCacheLock", "v9 archive cache lock"),
    ):
        _bind_v9_file_record(bindings.get(key), label, artifacts, allow_empty=True)
    _bind_v9_file_record(
        bindings.get("reviewedSourceOverrideEvidence"),
        "v9 reviewed source-override evidence",
        artifacts,
    )
    business_binding = bindings.get("businessUnavailableEvidence")
    if business_report is None:
        if business_binding is not None:
            raise ValueError("v9 business-unavailable binding has no report")
    else:
        _bind_v9_file_record(
            business_binding,
            "v9 business-unavailable evidence",
            artifacts,
        )
        candidates = business_report.get("candidateExhaustion")
        if not isinstance(candidates, list):
            raise ValueError("v9 business-unavailable candidate evidence is malformed")
        for gap_position, candidate_set in enumerate(candidates):
            values = candidate_set.get("candidates") if isinstance(candidate_set, dict) else None
            if not isinstance(values, list) or not values:
                raise ValueError("v9 business-unavailable candidate set is malformed")
            for candidate_position, candidate in enumerate(values):
                artifact = candidate.get("responseArtifact") if isinstance(candidate, dict) else None
                _bind_v9_file_record(
                    artifact,
                    f"v9 unavailable candidate response {gap_position}/{candidate_position}",
                    artifacts,
                    allow_empty=True,
                )
    superseded = bindings.get("supersededV8")
    if not isinstance(superseded, dict):
        raise ValueError("v9 superseded-v8 bindings are malformed")
    for key, label in (
        ("frozenV8Plan", "v9 frozen superseded v8 plan"),
        ("frozenV8IncompleteResult", "v9 frozen superseded v8 result"),
    ):
        _bind_v9_file_record(superseded.get(key), label, artifacts)

    source_inner = source_override_report.get("report")
    if not isinstance(source_inner, dict):
        raise ValueError("v9 source-override outer envelope has no report")
    source_artifacts = source_inner.get("artifacts")
    if not isinstance(source_artifacts, list):
        raise ValueError("v9 source-override repair artifacts are malformed")
    for position, record in enumerate(source_artifacts):
        _bind_v9_file_record(
            record,
            f"v9 source-override raw artifact {position}",
            artifacts,
            path_key="rawPath",
            sha_key="rawSha256",
            bytes_key="rawBytes",
            allow_empty=True,
        )
        _bind_v9_file_record(
            record,
            f"v9 source-override receipt artifact {position}",
            artifacts,
            path_key="receiptPath",
            sha_key="receiptSha256",
            bytes_key="receiptBytes",
        )

    # The source-review report also carries immutable manifest/bundle/contract
    # references.  Its pure validator fixes their semantic object shape; every
    # explicit path/SHA/bytes edge must additionally remain descriptor-stable.
    def walk(value: Any, trail: tuple[str, ...]) -> None:
        if isinstance(value, dict):
            if {"path", "sha256", "bytes"}.issubset(value):
                # This one record is the frozen *policy declaration* of the
                # workspace-relative research authority, not the file edge
                # used by the verified report.  The latter is separately
                # present under report.identityBoundaries with an absolute
                # path and is descriptor-opened by this same walker.  Keep the
                # semantic policy record exact without weakening arbitrary
                # nested artifact paths to relative resolution.
                if trail == (
                    "sourceOverrideEvidence", "report", "policy",
                    "identityBoundaries", "0", "researchEvidence",
                ):
                    if value != {
                        "path": "validation/reports/rare_symbol_source_research.json",
                        "sha256": (
                            "e7408cf4fcea25486a797d2a482befe035431242b0850f707"
                            "b6ce9d37cccb538"
                        ),
                        "bytes": 21_204,
                        "symbolRecordSha256": (
                            "ff252ce69c396e40a71ccb2825c3249fa9c9c10d2a2daf1"
                            "c589e9f885338e0e6"
                        ),
                    }:
                        raise ValueError(
                            "v9 USTC policy research declaration drifted"
                        )
                else:
                    _bind_v9_file_record(
                        value,
                        "v9 source-override nested artifact " + "/".join(trail),
                        artifacts,
                        allow_empty=True,
                    )
            for key, nested in value.items():
                walk(nested, (*trail, str(key)))
        elif isinstance(value, list):
            for position, nested in enumerate(value):
                walk(nested, (*trail, str(position)))

    walk(source_inner, ("sourceOverrideEvidence", "report"))


def api_gap_empty_evidence_sha256(
    prior_incomplete_result_sha256: str,
    residual_gap: dict[str, Any],
    empty_job_evidence: Sequence[dict[str, Any]],
) -> str:
    """Canonical digest reviewed before an empty API result may become a gap."""
    jobs = sorted(
        [copy.deepcopy(item) for item in empty_job_evidence],
        key=lambda item: str(item.get("jobId") or ""),
    )
    return sha256_json({
        "priorIncompleteResultSha256": prior_incomplete_result_sha256,
        "residualGap": copy.deepcopy(residual_gap),
        "emptyResponseArtifacts": jobs,
    })


def _validate_v8_job_and_payload(
    job: dict[str, Any],
    report: dict[str, Any],
    market_cache_root: Path,
    stage_root: Path,
    maximum_attempts: int,
    artifacts: list[StableFileBinding] | None = None,
) -> dict[str, Any]:
    job_id = str(job.get("jobId") or "")
    if not job_id or set(report) != _V8_JOB_REPORT_KEYS:
        raise ValueError(f"v8 API job report shape drifted: {job_id!r}")
    source = str(job.get("source") or "")
    contract_source = str(job.get("contractSource") or "")
    symbol = str(job.get("marketSymbol") or "")
    base = str(job.get("baseSymbol") or "").upper()
    try:
        factor = float(job.get("priceFactor"))
        start = int(job.get("start"))
        end = int(job.get("end"))
        end_exclusive = int(job.get("endExclusive"))
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError(f"v8 API job bounds/factor are invalid: {job_id}") from error
    if (
        not base
        or not symbol
        or not math.isfinite(factor)
        or factor <= 0
        or start < 0
        or end < start
        or start % INTERVAL_MS
        or end % INTERVAL_MS
        or end_exclusive != end + INTERVAL_MS
    ):
        raise ValueError(f"v8 API job contract is invalid: {job_id}")
    try:
        canonical_url = builder.history_query_url(source, symbol, TIMEFRAME, start, end)
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"v8 API job adapter is unsupported: {job_id}") from error
    if not canonical_url.startswith("https://") or job.get("canonicalUrl") != canonical_url:
        raise ValueError(f"v8 API job canonical URL drifted: {job_id}")
    expected_identity = {
        "jobId": job_id,
        "baseSymbol": base,
        "contractSource": contract_source,
        "source": source,
        "marketSymbol": symbol,
        "start": start,
        "end": end,
        "canonicalUrl": canonical_url,
    }
    if any(report.get(key) != value for key, value in expected_identity.items()):
        raise ValueError(f"v8 API result identity drifted: {job_id}")

    expected_cache_path = _lexically_confined_path(
        market.cache_key(canonical_url), market_cache_root,
        f"v8 API cache path {job_id}",
    )
    declared_cache_path = _lexically_confined_path(
        Path(str(job.get("cachePath") or "")), market_cache_root,
        f"v8 planned cache path {job_id}",
    )
    report_cache_path = _lexically_confined_path(
        Path(str(report.get("cachePath") or "")), market_cache_root,
        f"v8 reported cache path {job_id}",
    )
    raw_cache_path = _lexically_confined_path(
        Path(str(report.get("rawCachePath") or "")), market_cache_root,
        f"v8 reported raw cache path {job_id}",
    )
    response_path = _lexically_confined_path(
        Path(str(report.get("responseArtifactPath") or "")), stage_root,
        f"v8 response artifact {job_id}",
    )
    expected_response_path = (
        stage_root / "api-repair-responses" / f"{job_id}.json"
    )
    if (
        declared_cache_path != expected_cache_path
        or report_cache_path != expected_cache_path
        or raw_cache_path != expected_cache_path
        or job.get("cacheKey") != expected_cache_path.stem
        or report.get("cacheKey") != expected_cache_path.stem
        or report.get("cacheStatus") != "present-valid"
        or response_path != expected_response_path
    ):
        raise ValueError(f"v8 API cache/artifact identity drifted: {job_id}")
    raw, response_binding = _stable_read_bytes(
        response_path,
        stage_root,
        f"v8 API response artifact {job_id}",
        expected_sha256=report.get("responseArtifactSha256"),
        expected_bytes=report.get("responseArtifactBytes"),
    )
    if artifacts is not None:
        artifacts.append(response_binding)
    raw_sha = response_binding.sha256
    if (
        report.get("cacheSha256") != raw_sha
        or report.get("cacheBytes") != len(raw)
        or report.get("rawPayloadSha256") != raw_sha
        or report.get("rawPayloadBytes") != len(raw)
        or report.get("responseArtifactSha256") != raw_sha
        or report.get("responseArtifactBytes") != len(raw)
    ):
        raise ValueError(f"v8 API stable payload SHA/length drifted: {job_id}")
    if job.get("cacheStatus") == "present-valid" and (
        job.get("cacheSha256") != raw_sha or job.get("cacheBytes") != len(raw)
    ):
        raise ValueError(f"v8 API planned cache evidence drifted: {job_id}")
    if job.get("cacheStatus") not in {"absent", "present-valid"}:
        raise ValueError(f"v8 API planned cache status is unsupported: {job_id}")
    try:
        payload = json.loads(raw)
        market.validate_candle_payload_for_url(canonical_url, payload)
        parsed = market.parse_candles(source, payload)
    except (UnicodeError, json.JSONDecodeError, RuntimeError, TypeError, ValueError) as error:
        raise ValueError(f"v8 API raw payload envelope is invalid: {job_id}") from error
    if (
        int(report.get("parsedPayloadRows", -1)) != len(parsed)
        or int(report.get("cachePayloadRows", -1)) != len(parsed)
    ):
        raise ValueError(f"v8 API payload row count drifted: {job_id}")
    if job.get("cacheStatus") == "present-valid" and int(
        job.get("cachePayloadRows", -1)
    ) != len(parsed):
        raise ValueError(f"v8 API planned payload row count drifted: {job_id}")
    rows: list[dict[str, Any]] = []
    clipped = 0
    previous: int | None = None
    for raw_candle in parsed:
        candle = builder.make_candle(source, raw_candle, factor)
        if candle is None:
            raise ValueError(f"v8 API candle normalization failed: {job_id}")
        validate_normalized_candle(candle)
        timestamp = int(candle["time"]) * 1000
        if previous is not None and timestamp <= previous:
            raise ValueError(f"v8 API payload order drifted: {job_id}")
        previous = timestamp
        if start <= timestamp <= end:
            rows.append(candle)
        else:
            clipped += 1
    status = "empty" if not parsed else "success"
    returned_ranges: list[dict[str, Any]] = []
    returned_minutes = [int(row["time"]) * 1000 for row in rows]
    if returned_minutes:
        range_start = previous_timestamp = returned_minutes[0]
        for timestamp in returned_minutes[1:]:
            if timestamp == previous_timestamp + INTERVAL_MS:
                previous_timestamp = timestamp
                continue
            returned_ranges.append({
                "start": iso_ms(range_start),
                "end": iso_ms(previous_timestamp + INTERVAL_MS),
                "minutes": (previous_timestamp + INTERVAL_MS - range_start) // INTERVAL_MS,
            })
            range_start = previous_timestamp = timestamp
        returned_ranges.append({
            "start": iso_ms(range_start),
            "end": iso_ms(previous_timestamp + INTERVAL_MS),
            "minutes": (previous_timestamp + INTERVAL_MS - range_start) // INTERVAL_MS,
        })
    if source == "okx":
        business_code: Any = str(payload.get("code"))
    elif source in {"bybit", "bybit_spot"}:
        business_code = payload.get("retCode")
    else:
        business_code = "list-payload"
    attempts = report.get("ledgerAttemptCount")
    if (
        report.get("status") != status
        or int(report.get("returnedRows", -1)) != len(rows)
        or int(report.get("clippedRows", -1)) != clipped
        or clipped != 0
        or report.get("returnedMinuteRanges") != returned_ranges
        or report.get("normalizedRowsSha256") != sha256_json(rows)
        or report.get("envelope") != {
            "status": "valid",
            "source": source,
            "businessCode": business_code,
            "parsedRows": len(parsed),
        }
        or type(attempts) is not int
        or attempts < (1 if job.get("cacheStatus") == "absent" else 0)
        or attempts > maximum_attempts
    ):
        raise ValueError(f"v8 API normalized result evidence drifted: {job_id}")
    return {
        "jobId": job_id,
        "canonicalUrl": canonical_url,
        "status": status,
        "envelope": copy.deepcopy(report["envelope"]),
        "parsedPayloadRows": len(parsed),
        "clippedRows": clipped,
        "returnedRows": len(rows),
        "returnedMinuteRanges": copy.deepcopy(returned_ranges),
        "normalizedRowsSha256": sha256_json(rows),
        "rawPayloadSha256": raw_sha,
        "rawPayloadBytes": len(raw),
        "responseArtifactPath": str(response_path),
        "responseArtifactSha256": raw_sha,
        "responseArtifactBytes": len(raw),
    }


def _validate_v8_bound_plan_delta(
    bound_plan: dict[str, Any],
    discovery_plan: dict[str, Any],
    reviewed_by_base: dict[str, list[dict[str, Any]]],
) -> None:
    if discovery_plan.get("schemaVersion") != PLAN_SCHEMA or "apiRepairEvidence" in discovery_plan:
        raise ValueError("v8 API repair is not bound to a canonical discovery plan")
    candidate = copy.deepcopy(bound_plan)
    candidate.pop("apiRepairEvidence", None)
    bound_actions = candidate.get("actions")
    original_actions = discovery_plan.get("actions")
    if not isinstance(bound_actions, list) or not isinstance(original_actions, list):
        raise ValueError("v8 bound/discovery actions are malformed")
    if [item.get("baseSymbol") for item in bound_actions] != [
        item.get("baseSymbol") for item in original_actions
    ]:
        raise ValueError("v8 bound plan action order/coverage drifted")
    for bound, original in zip(bound_actions, original_actions):
        base = str(original.get("baseSymbol") or "").upper()
        legacy = copy.deepcopy(original.get("documentedSourceGaps", []))
        reviewed = reviewed_by_base.get(base, [])
        if bound.get("documentedSourceGaps", []) != [*legacy, *reviewed]:
            raise ValueError(f"v8 bound plan has a non-canonical documented-gap delta: {base}")
        for key in ("stagedHistoryFile", "stagedHistorySha256", "documentedSourceGaps"):
            if key in original:
                bound[key] = copy.deepcopy(original[key])
            else:
                bound.pop(key, None)
    if candidate != discovery_plan:
        raise ValueError("v8 bound plan differs from discovery beyond exact staged/gap evidence")


def _validate_v9_bound_plan_delta(
    bound_plan: dict[str, Any],
    discovery_plan: dict[str, Any],
    context: dict[str, Any],
) -> None:
    """Replay the sole v9 action delta and then recover the discovery bytes."""

    if discovery_plan.get("schemaVersion") != PLAN_SCHEMA or any(
        key in discovery_plan for key in ("apiRepairEvidence", "apiRepairV9Evidence")
    ):
        raise ValueError("v9 API repair is not bound to a canonical discovery plan")
    candidate = copy.deepcopy(bound_plan)
    candidate.pop("apiRepairV9Evidence", None)
    bound_actions = candidate.get("actions")
    original_actions = discovery_plan.get("actions")
    reviewed_by_base = context.get("reviewedGapsByBase")
    effective_by_base = context.get("effectiveSourceSegmentsByBase")
    overrides_by_base = context.get("sourceOverridesByBase")
    if (
        not isinstance(bound_actions, list)
        or not isinstance(original_actions, list)
        or not isinstance(reviewed_by_base, dict)
        or not isinstance(effective_by_base, dict)
        or not isinstance(overrides_by_base, dict)
    ):
        raise ValueError("v9 bound/discovery projection context is malformed")
    if [item.get("baseSymbol") for item in bound_actions] != [
        item.get("baseSymbol") for item in original_actions
    ]:
        raise ValueError("v9 bound plan action order/coverage drifted")

    ready_bases: list[str] = []
    for bound, original in zip(bound_actions, original_actions):
        if not isinstance(bound, dict) or not isinstance(original, dict):
            raise ValueError("v9 bound/discovery action is malformed")
        base = str(original.get("baseSymbol") or "").upper()
        if original.get("status") != "ready":
            raise ValueError(f"v9 discovery action is not ready: {base}")
        ready_bases.append(base)
        reviewed = reviewed_by_base.get(base, [])
        overrides = overrides_by_base.get(base, [])
        effective = effective_by_base.get(base)
        if (
            not isinstance(reviewed, list)
            or not isinstance(overrides, list)
            or not isinstance(effective, list)
            or not effective
        ):
            raise ValueError(f"v9 action projection is malformed: {base}")
        legacy = copy.deepcopy(original.get("documentedSourceGaps", []))
        if bound.get("documentedSourceGaps", []) != [*legacy, *reviewed]:
            raise ValueError(f"v9 bound plan has a non-canonical documented-gap delta: {base}")
        bound_frame = bound.get("frameTemplate")
        original_frame = original.get("frameTemplate")
        if not isinstance(bound_frame, dict) or not isinstance(original_frame, dict):
            raise ValueError(f"v9 action has no frame template: {base}")
        if (
            bound.get("sourceSegments") != effective
            or bound_frame.get("sourceSegments") != effective
        ):
            raise ValueError(f"v9 effective source-segment projection drifted: {base}")

        cursor = parse_iso_ms(effective[0].get("start"))
        envelope_end: int | None = None
        override_ids: list[str] = []
        for position, segment in enumerate(effective):
            if not isinstance(segment, dict):
                raise ValueError(f"v9 effective source segment is malformed: {base}")
            start = parse_iso_ms(segment.get("start"))
            end = parse_iso_ms(segment.get("end"))
            if (
                start is None
                or end is None
                or cursor is None
                or start != cursor
                or end <= start
                or start % INTERVAL_MS
                or end % INTERVAL_MS
                or segment.get("effectiveSegmentIndex") != position
            ):
                raise ValueError(f"v9 effective source segments have a hole/overlap: {base}")
            provenance = segment.get("provenance")
            if not isinstance(provenance, dict):
                raise ValueError(f"v9 effective source segment lost provenance: {base}")
            if provenance.get("kind") == "reviewed-source-override":
                override_id = str(provenance.get("sourceOverrideId") or "")
                if not override_id:
                    raise ValueError(f"v9 replacement segment lost its override ID: {base}")
                override_ids.append(override_id)
            elif provenance.get("kind") != "discovery":
                raise ValueError(f"v9 effective source segment provenance is unsupported: {base}")
            cursor = end
            envelope_end = end
        expected_override_ids = [str(item.get("overrideId") or "") for item in overrides]
        if override_ids != expected_override_ids or any(not value for value in expected_override_ids):
            raise ValueError(f"v9 replacement segment/override coverage drifted: {base}")
        if (
            parse_iso_ms(bound_frame.get("requestedStart"))
            != parse_iso_ms(effective[0].get("start"))
            or envelope_end is None
            or parse_iso_ms(bound_frame.get("requestedEnd")) != envelope_end - INTERVAL_MS
        ):
            raise ValueError(f"v9 effective source segments do not cover the frame: {base}")

        for key in ("stagedHistoryFile", "stagedHistorySha256", "documentedSourceGaps"):
            if key in original:
                bound[key] = copy.deepcopy(original[key])
            else:
                bound.pop(key, None)
        bound["sourceSegments"] = copy.deepcopy(original.get("sourceSegments"))
        restored_frame = copy.deepcopy(bound_frame)
        restored_frame["sourceSegments"] = copy.deepcopy(original_frame.get("sourceSegments"))
        bound["frameTemplate"] = restored_frame

    if set(effective_by_base) != set(ready_bases) or not set(overrides_by_base).issubset(
        ready_bases
    ) or not set(reviewed_by_base).issubset(ready_bases):
        raise ValueError("v9 projection base coverage drifted")
    if candidate != discovery_plan:
        raise ValueError(
            "v9 bound plan differs from discovery beyond exact staged/gap/override evidence"
        )


def _v9_override_summary(
    source_overrides_by_base: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    """Recompute canonical global/per-base v9 override cardinality and hashes."""

    ordered_all: list[dict[str, Any]] = []
    by_base: dict[str, dict[str, Any]] = {}
    for base in sorted(source_overrides_by_base):
        values = source_overrides_by_base[base]
        if not isinstance(values, list):
            raise ValueError(f"v9 source override projection is malformed: {base}")
        ordered = sorted(
            [copy.deepcopy(item) for item in values],
            key=lambda item: (
                str(item.get("baseSymbol") or "").upper(),
                int(item.get("startMs", -1)),
                int(item.get("endExclusiveMs", -1)),
                str(item.get("overrideId") or ""),
            ),
        )
        if values != ordered or any(
            str(item.get("baseSymbol") or "").upper() != base
            or not str(item.get("overrideId") or "")
            or type(item.get("minutes")) is not int
            or int(item["minutes"]) <= 0
            for item in ordered
        ):
            raise ValueError(f"v9 source overrides are not canonical: {base}")
        projection = {
            "count": len(ordered),
            "minutes": sum(int(item["minutes"]) for item in ordered),
            "ids": [str(item["overrideId"]) for item in ordered],
            "sha256": sha256_json(ordered),
        }
        if len(projection["ids"]) != len(set(projection["ids"])):
            raise ValueError(f"v9 source override IDs are duplicated: {base}")
        if ordered:
            by_base[base] = projection
        ordered_all.extend(ordered)
    summary = {
        "count": len(ordered_all),
        "minutes": sum(int(item["minutes"]) for item in ordered_all),
        "ids": [str(item["overrideId"]) for item in ordered_all],
        "sha256": sha256_json(ordered_all),
        "byBase": by_base,
    }
    if len(summary["ids"]) != len(set(summary["ids"])):
        raise ValueError("v9 source override IDs are duplicated across bases")
    return summary


def _v9_frame_override_projection(
    api_context: dict[str, Any] | None,
    base: str,
) -> dict[str, Any]:
    if not isinstance(api_context, dict) or api_context.get("schemaVersion") != V9_API_GAP_PUBLISH_SCHEMA:
        return {}
    overrides_by_base = api_context.get("sourceOverridesByBase")
    effective_by_base = api_context.get("effectiveSourceSegmentsByBase")
    if not isinstance(overrides_by_base, dict) or not isinstance(effective_by_base, dict):
        raise ValueError("v9 source override frame context is malformed")
    overrides = overrides_by_base.get(base, [])
    effective = effective_by_base.get(base)
    if not isinstance(overrides, list) or not isinstance(effective, list) or not effective:
        raise ValueError(f"v9 source override frame projection is malformed: {base}")
    ordered = sorted(
        [copy.deepcopy(item) for item in overrides],
        key=lambda item: (
            str(item.get("baseSymbol") or "").upper(),
            int(item.get("startMs", -1)),
            int(item.get("endExclusiveMs", -1)),
            str(item.get("overrideId") or ""),
        ),
    )
    if ordered != overrides:
        raise ValueError(f"v9 frame source overrides are not canonical: {base}")
    summary = {
        "count": len(ordered),
        "minutes": sum(int(item.get("minutes", 0)) for item in ordered),
        "ids": [str(item.get("overrideId") or "") for item in ordered],
        "sha256": sha256_json(ordered),
    }
    return {
        "sourceOverrideIds": copy.deepcopy(summary["ids"]),
        "sourceOverrideCount": int(summary["count"]),
        "sourceOverrideMinutes": int(summary["minutes"]),
        "sourceOverridesSha256": str(summary["sha256"]),
        "effectiveSourceSegmentsSha256": sha256_json(effective),
    }


def validate_v8_api_repair_evidence(plan: dict[str, Any]) -> dict[str, Any] | None:
    """Validate the independent formal-publish contract for v8 API evidence."""
    evidence = plan.get("apiRepairEvidence")
    if evidence is None:
        return None
    if not isinstance(evidence, dict) or set(evidence) != _V8_API_REPAIR_EVIDENCE_KEYS:
        raise ValueError("v8 API repair top-level evidence shape drifted")
    stable_artifacts: list[StableFileBinding] = []
    repair_plan, repair_plan_path, repair_plan_sha = _read_v8_bound_json(
        evidence.get("repairPlanPath"), evidence.get("repairPlanSha256"),
        "v8 API repair plan", artifacts=stable_artifacts,
    )
    authorization, authorization_path, authorization_sha = _read_v8_bound_json(
        evidence.get("repairAuthorizationPath"),
        evidence.get("repairAuthorizationSha256"),
        "v8 API repair authorization",
        artifacts=stable_artifacts,
    )
    result, result_path, result_sha = _read_v8_bound_json(
        evidence.get("apiReportPath"), evidence.get("apiReportSha256"),
        "v8 API repair result", artifacts=stable_artifacts,
    )
    overlay_path_value = evidence.get("resolutionOverlayPath")
    overlay_sha_value = evidence.get("resolutionOverlaySha256")
    if (overlay_path_value is None) != (overlay_sha_value is None):
        raise ValueError("v8 API resolution overlay path/SHA must be supplied together")
    overlay: dict[str, Any] | None = None
    overlay_path: Path | None = None
    overlay_sha: str | None = None
    if overlay_path_value is not None:
        overlay, overlay_path, overlay_sha = _read_v8_bound_json(
            overlay_path_value, overlay_sha_value, "v8 API repair resolution overlay",
            artifacts=stable_artifacts,
        )

    contract = repair_plan.get("contract")
    if (
        repair_plan.get("schemaVersion") != V8_API_REPAIR_PLAN_SCHEMA
        or repair_plan.get("status") not in {"review-required", "reviewed-scope-only"}
        or not isinstance(contract, dict)
        or contract.get("schemaVersion") != V8_API_REPAIR_PLAN_SCHEMA
        or repair_plan.get("contractSha256") != sha256_json(contract)
    ):
        raise ValueError("v8 API repair plan contract drifted")
    contract_sha = sha256_json(contract)
    bindings = contract.get("bindings")
    orchestration_binding = bindings.get("orchestration") if isinstance(bindings, dict) else None
    if not isinstance(orchestration_binding, dict):
        raise ValueError("v8 API repair plan lost its orchestration binding")
    orchestration, orchestration_path, _orchestration_sha = _read_v8_bound_json(
        orchestration_binding.get("path"),
        orchestration_binding.get("sha256"),
        "v8 staging orchestration",
        artifacts=stable_artifacts,
    )
    if orchestration.get("schemaVersion") != "full-history-stage-orchestration-v1":
        raise ValueError("v8 staging orchestration schema drifted")
    stage_root = _lexically_confined_path(
        Path(str(orchestration.get("staging", {}).get("root") or "")),
        ROOT,
        "v8 staging root",
    )
    for artifact_path in (
        orchestration_path,
        repair_plan_path,
        authorization_path,
        result_path,
        overlay_path,
    ):
        if artifact_path is None:
            continue
        try:
            artifact_path.relative_to(stage_root)
        except ValueError as error:
            raise ValueError("v8 API repair artifact leaves the bound staging root") from error
    bootstrap_binding = orchestration.get("bootstrapPlan")
    if not isinstance(bootstrap_binding, dict):
        raise ValueError("v8 orchestration lost its discovery-plan binding")
    discovery_plan, _discovery_path, discovery_sha = _read_v8_bound_json(
        bootstrap_binding.get("path"),
        bootstrap_binding.get("sha256"),
        "v8 discovery plan",
        artifacts=stable_artifacts,
    )
    if bindings.get("bootstrapPlanSha256") != discovery_sha:
        raise ValueError("v8 repair contract uses another discovery plan")
    try:
        shared_contract = importlib.import_module("api_repair_v8_contract")
    except ModuleNotFoundError as error:
        if error.name != "api_repair_v8_contract":
            raise
    else:
        validator = getattr(shared_contract, "validate_v8_contract_graph", None)
        if not callable(validator):
            raise ValueError("shared v8 contract graph validator is unavailable")
        validator(
            contract,
            discovery_plan,
            orchestration_binding=orchestration,
        )

    scope = contract.get("scope")
    counts = contract.get("counts")
    jobs = contract.get("jobs")
    pieces = contract.get("sourcePieces")
    actionable = contract.get("actionableGaps")
    raw_gaps = contract.get("rawGaps")
    frame_audits = contract.get("frameAudits")
    if not all(isinstance(value, list) for value in (jobs, pieces, actionable, raw_gaps, frame_audits)):
        raise ValueError("v8 API repair plan coverage arrays are malformed")
    if not isinstance(scope, dict) or not isinstance(counts, dict):
        raise ValueError("v8 API repair scope/counts are malformed")
    job_ids = [str(item.get("jobId") or "") for item in jobs]
    if not all(job_ids) or len(job_ids) != len(set(job_ids)):
        raise ValueError("v8 API repair jobs are duplicate/malformed")
    maximum_attempts = int(counts.get("maximumHttpAttemptsPerJob", -1))
    exact_attempts = len(jobs) * maximum_attempts
    if (
        maximum_attempts <= 0
        or int(counts.get("apiRequestJobs", -1)) != len(jobs)
        or int(counts.get("physicalHttpAttemptUpperBound", -1)) != exact_attempts
    ):
        raise ValueError("v8 API repair request budget drifted")
    unreviewed_scope = scope.get("unreviewedSourcePieces")
    if not isinstance(unreviewed_scope, list) or any(
        not isinstance(item, dict) or not item.get("sourcePieceId")
        for item in unreviewed_scope
    ):
        raise ValueError("v8 API repair unreviewed scope is malformed")
    if scope.get("unreviewedScopeSha256") != sha256_json(unreviewed_scope):
        raise ValueError("v8 API repair unreviewed scope digest drifted")
    expected_unreviewed = [
        item.get("sourcePieceId")
        for item in unreviewed_scope
    ]
    if (
        authorization.get("schemaVersion") != V8_API_REPAIR_AUTHORIZATION_SCHEMA
        or authorization.get("status") != "approved"
        or authorization.get("repairPlanPath") != str(repair_plan_path)
        or authorization.get("repairPlanSha256") != repair_plan_sha
        or authorization.get("contractSha256") != contract_sha
        or authorization.get("approvedUnreviewedScopeSha256")
        != scope.get("unreviewedScopeSha256")
        or authorization.get("approvedSourcePieceIds") != expected_unreviewed
        or int(authorization.get("apiRequestJobs", -1)) != len(jobs)
        or int(authorization.get("physicalHttpAttemptUpperBound", -1)) != exact_attempts
        or int(authorization.get("maximumHttpAttemptsPerJob", -1)) != maximum_attempts
        or not str(authorization.get("reviewedBy") or "").strip()
    ):
        raise ValueError("v8 API repair authorization drifted")
    if (
        result.get("schemaVersion") != V8_API_REPAIR_RESULT_SCHEMA
        or result.get("status") != "complete"
        or result.get("repairPlanPath") != str(repair_plan_path)
        or result.get("repairPlanSha256") != repair_plan_sha
        or result.get("repairAuthorizationPath") != str(authorization_path)
        or result.get("repairAuthorizationSha256") != authorization_sha
        or result.get("resolutionOverlayPath") != (str(overlay_path) if overlay_path else None)
        or result.get("resolutionOverlaySha256") != overlay_sha
        or result.get("contractSha256") != contract_sha
        or result.get("historyIndexStateCommitted") is not True
        or int(result.get("requestJobs", -1)) != len(jobs)
        or int(result.get("physicalHttpAttemptUpperBound", -1)) != exact_attempts
        or int(result.get("maximumHttpAttemptsPerJob", -1)) != maximum_attempts
    ):
        raise ValueError("v8 API repair completed result drifted")

    intent, intent_path, intent_sha = _read_v8_bound_json(
        result.get("executionIntentPath"),
        result.get("executionIntentSha256"),
        "v8 API execution intent",
        artifacts=stable_artifacts,
    )
    manifest, manifest_path, manifest_sha = _read_v8_bound_json(
        result.get("ledgerManifestPath"),
        result.get("ledgerManifestSha256"),
        "v8 API ledger manifest",
        artifacts=stable_artifacts,
    )
    for execution_artifact in (intent_path, manifest_path):
        try:
            execution_artifact.relative_to(stage_root)
        except ValueError as error:
            raise ValueError("v8 API execution evidence leaves the stage") from error
    authorized_state_sha = _require_sha256(
        intent.get("authorizedStateSha256"), "v8 authorized execution state"
    )
    expected_execution_id = sha256_json({
        "repairPlanSha256": repair_plan_sha,
        "repairAuthorizationSha256": authorization_sha,
        "authorizedStateSha256": authorized_state_sha,
        "contractSha256": contract_sha,
    })
    if (
        intent.get("schemaVersion") != "full-history-api-repair-execution-intent-v8"
        or intent.get("status") != "running-authority"
        or intent.get("executionId") != expected_execution_id
        or result.get("executionId") != expected_execution_id
        or intent.get("repairPlanSha256") != repair_plan_sha
        or intent.get("repairAuthorizationSha256") != authorization_sha
        or intent.get("contractSha256") != contract_sha
        or intent.get("bindings") != bindings
        or intent.get("jobsSha256") != sha256_json(jobs)
        or intent.get("ledgerManifestPath") != str(manifest_path)
        or intent.get("ledgerManifestSha256") != manifest_sha
        or manifest.get("schemaVersion") != "full-history-api-repair-ledger-v8"
        or manifest.get("executionId") != intent.get("executionId")
        or manifest.get("repairPlanSha256") != repair_plan_sha
        or manifest.get("repairAuthorizationSha256") != authorization_sha
        or manifest.get("contractSha256") != contract_sha
        or int(manifest.get("maximumAttemptsPerJob", -1)) != maximum_attempts
        or int(manifest.get("physicalHttpAttemptUpperBound", -1)) != exact_attempts
        or not isinstance(manifest.get("jobs"), list)
        or len(manifest["jobs"]) != len(jobs)
    ):
        raise ValueError("v8 API execution intent/ledger contract drifted")

    cache_lock = bindings.get("archiveCacheLock")
    if not isinstance(cache_lock, dict):
        raise ValueError("v8 API repair contract lost the archive cache lock")
    cache_lock_path = _lexically_confined_path(
        Path(str(cache_lock.get("path") or "")), stage_root,
        "v8 archive cache lock",
    )
    cache_lock_snapshot = _stable_read_json(
        cache_lock_path,
        stage_root,
        "v8 archive cache lock",
        expected_sha256=cache_lock.get("sha256"),
        expected_bytes=cache_lock.get("bytes"),
    )
    if not isinstance(cache_lock_snapshot.value, dict):
        raise ValueError("v8 archive cache lock is not a JSON object")
    stable_artifacts.append(cache_lock_snapshot.file)

    cache_root = _lexically_confined_path(
        Path(str(bindings.get("marketCacheRoot") or "")), ROOT,
        "v8 API repair market-cache root",
    )
    expected_market_cache_root = _absolute_lexical_path(market.CACHE)
    if cache_root != expected_market_cache_root:
        raise ValueError("v8 API repair market-cache root drifted")
    reports = result.get("jobReports")
    if not isinstance(reports, list):
        raise ValueError("v8 API repair result has no job reports")
    reports_by_id = {
        str(item.get("jobId") or ""): item
        for item in reports
        if isinstance(item, dict)
    }
    if len(reports_by_id) != len(reports) or set(reports_by_id) != set(job_ids):
        raise ValueError("v8 API repair result job coverage drifted")
    jobs_by_id = {str(item["jobId"]): item for item in jobs}
    job_evidence = {
        job_id: _validate_v8_job_and_payload(
            jobs_by_id[job_id], reports_by_id[job_id], cache_root,
            stage_root, maximum_attempts, stable_artifacts,
        )
        for job_id in job_ids
    }
    manifest_rows = {
        str(item.get("jobId")): item
        for item in manifest["jobs"]
        if isinstance(item, dict) and item.get("jobId")
    }
    if set(manifest_rows) != set(job_ids):
        raise ValueError("v8 API ledger manifest job coverage drifted")
    for job_id in job_ids:
        row = manifest_rows[job_id]
        ledger_path = _lexically_confined_path(
            Path(str(row.get("ledgerPath") or "")), stage_root,
            f"v8 API job ledger {job_id}",
        )
        response_path = _lexically_confined_path(
            Path(str(row.get("responseArtifactPath") or "")), stage_root,
            f"v8 API job response {job_id}",
        )
        if (
            row.get("canonicalUrl") != jobs_by_id[job_id].get("canonicalUrl")
            or ledger_path != (stage_root / "api-repair-ledger" / f"{job_id}.json")
            or response_path
            != (stage_root / "api-repair-responses" / f"{job_id}.json")
        ):
            raise ValueError(f"v8 API job ledger identity drifted: {job_id}")
        ledger_snapshot = _stable_read_json(
            ledger_path, stage_root, f"v8 API job ledger {job_id}"
        )
        stable_artifacts.append(ledger_snapshot.file)
        ledger = ledger_snapshot.value
        if not isinstance(ledger, dict):
            raise ValueError(f"v8 API job ledger is not an object: {job_id}")
        expected_ledger_result = copy.deepcopy(reports_by_id[job_id])
        expected_ledger_result.pop("ledgerAttemptCount", None)
        if (
            ledger.get("schemaVersion") != "full-history-api-repair-job-ledger-v8"
            or ledger.get("executionId") != intent.get("executionId")
            or ledger.get("repairPlanSha256") != repair_plan_sha
            or ledger.get("contractSha256") != contract_sha
            or ledger.get("jobId") != job_id
            or ledger.get("canonicalUrl") != jobs_by_id[job_id].get("canonicalUrl")
            or ledger.get("status") != "complete"
            or int(ledger.get("attemptCount", -1))
            != int(reports_by_id[job_id]["ledgerAttemptCount"])
            or ledger.get("result") != expected_ledger_result
        ):
            raise ValueError(f"v8 API job ledger/result drifted: {job_id}")
    if (
        int(result.get("successfulJobs", -1))
        != sum(item["status"] == "success" for item in job_evidence.values())
        or int(result.get("emptySuccessfulJobs", -1))
        != sum(item["status"] == "empty" for item in job_evidence.values())
        or int(result.get("returnedRows", -1))
        != sum(int(item["returnedRows"]) for item in job_evidence.values())
        or int(result.get("physicalHttpAttemptsConsumed", -1))
        != sum(int(item["ledgerAttemptCount"]) for item in reports_by_id.values())
        or int(result.get("physicalHttpAttemptsConsumed", -1)) > exact_attempts
    ):
        raise ValueError("v8 API repair result aggregates drifted")

    reviewed = result.get("reviewedDocumentedGaps")
    result_frame_reports = result.get("reports")
    if not isinstance(reviewed, list) or not isinstance(result_frame_reports, list):
        raise ValueError("v8 API repair result frame/gap coverage is malformed")
    reviewed_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for gap in reviewed:
        if not isinstance(gap, dict) or set(gap) != _V8_REVIEWED_GAP_KEYS:
            raise ValueError("v8 reviewed documented-gap shape drifted")
        reviewed_by_base[str(gap.get("baseSymbol") or "").upper()].append(gap)
    resolutions = overlay.get("resolutions") if overlay is not None else []
    if reviewed and overlay is None:
        raise ValueError("v8 reviewed gaps have no resolution overlay")
    if not reviewed and overlay is not None:
        raise ValueError("v8 resolution overlay has no reviewed residual gap")
    if overlay is not None and (
        overlay.get("schemaVersion") != V8_API_REPAIR_RESOLUTION_SCHEMA
        or overlay.get("status") != "reviewed"
        or overlay.get("repairPlanSha256") != repair_plan_sha
        or overlay.get("repairAuthorizationSha256") != authorization_sha
        or overlay.get("priorIncompleteResultSha256")
        != result.get("priorIncompleteResultSha256")
        or overlay.get("priorIncompleteResultPath")
        != result.get("priorIncompleteResultPath")
        or overlay.get("priorIncompleteResultBytes")
        != result.get("priorIncompleteResultBytes")
        or not str(overlay.get("reviewedBy") or "").strip()
        or not str(overlay.get("reviewedAt") or "").strip()
        or not isinstance(resolutions, list)
        or not resolutions
    ):
        raise ValueError("v8 API repair resolution overlay drifted")
    if overlay is not None:
        prior_sha = _require_sha256(
            overlay.get("priorIncompleteResultSha256"),
            "v8 prior incomplete API result",
        )
        prior_path = _lexically_confined_path(
            Path(str(overlay.get("priorIncompleteResultPath") or "")),
            stage_root,
            "v8 frozen prior incomplete result",
        )
        expected_prior_path = (
            stage_root / "api-repair-evidence" / f"prior-result-{prior_sha}.json"
        )
        if prior_path != expected_prior_path:
            raise ValueError("v8 frozen prior incomplete result artifact drifted")
        prior_snapshot = _stable_read_json(
            prior_path,
            stage_root,
            "v8 frozen prior incomplete result",
            expected_sha256=prior_sha,
            expected_bytes=overlay.get("priorIncompleteResultBytes"),
        )
        stable_artifacts.append(prior_snapshot.file)
        prior_result = prior_snapshot.value
        if not isinstance(prior_result, dict):
            raise ValueError("v8 frozen prior incomplete result is not an object")
        if (
            prior_result.get("schemaVersion") != V8_API_REPAIR_RESULT_SCHEMA
            or prior_result.get("status") != "incomplete"
            or prior_result.get("repairPlanSha256") != repair_plan_sha
            or prior_result.get("repairAuthorizationSha256") != authorization_sha
            or prior_result.get("contractSha256") != contract_sha
            or not isinstance(prior_result.get("residualGaps"), list)
            or result.get("residualGaps") != prior_result.get("residualGaps")
        ):
            raise ValueError("v8 frozen prior residual contract drifted")
    else:
        prior_result = None
        if any(result.get(key) is not None for key in (
            "priorIncompleteResultPath", "priorIncompleteResultSha256",
            "priorIncompleteResultBytes",
        )) or result.get("residualGaps") not in ([], None):
            raise ValueError("v8 complete result has unreviewed prior/residual evidence")
    resolution_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    for resolution in resolutions:
        if not isinstance(resolution, dict) or set(resolution) != _V8_RESOLUTION_KEYS:
            raise ValueError("v8 API gap resolution shape drifted")
        key = (
            str(resolution.get("baseSymbol") or "").upper(),
            str(resolution.get("start") or ""),
            str(resolution.get("end") or ""),
        )
        if key in resolution_by_key:
            raise ValueError("v8 API gap resolutions are duplicate")
        resolution_by_key[key] = resolution
    residual_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    for residual in result.get("residualGaps", []):
        if not isinstance(residual, dict) or set(residual) != _V8_RESIDUAL_GAP_KEYS:
            raise ValueError("v8 residual-gap shape drifted")
        key = (
            str(residual.get("baseSymbol") or "").upper(),
            str(residual.get("start") or ""),
            str(residual.get("end") or ""),
        )
        start = parse_iso_ms(residual.get("start"))
        end = parse_iso_ms(residual.get("end"))
        if (
            key in residual_by_key
            or start is None or end is None or end <= start
            or residual.get("startMs") != start
            or residual.get("endExclusiveMs") != end
            or residual.get("minutes") != (end - start) // INTERVAL_MS
            or residual.get("gapKind") != "internal"
            or residual.get("requiredEventMinutesWithinGap") != []
            or not isinstance(residual.get("emptyJobIds"), list)
            or not residual["emptyJobIds"]
        ):
            raise ValueError("v8 residual-gap contract is non-canonical")
        residual_by_key[key] = residual
    if set(residual_by_key) != set(resolution_by_key):
        raise ValueError("v8 residual/result resolution coverage drifted")

    action_by_base = {
        str(item.get("baseSymbol") or "").upper(): item
        for item in plan.get("actions", [])
        if isinstance(item, dict) and item.get("status") == "ready"
    }
    ready_actions = [
        item for item in plan.get("actions", [])
        if isinstance(item, dict) and item.get("status") == "ready"
    ]
    expected_ready_bases = {
        str(item).upper() for item in orchestration.get("readyBases", [])
    }
    if len(action_by_base) != len(ready_actions) or set(action_by_base) != expected_ready_bases:
        raise ValueError("v8 bound plan ready coverage drifted from orchestration")
    audits_by_base = {
        str(item.get("baseSymbol") or "").upper(): item for item in frame_audits
    }
    if len(audits_by_base) != len(frame_audits) or set(audits_by_base) != set(action_by_base):
        raise ValueError("v8 API repair frame-audit coverage drifted")
    claimed_empty_jobs: set[str] = set()
    reviewed_ids: set[str] = set()
    for base, gaps in reviewed_by_base.items():
        action = action_by_base.get(base)
        audit = audits_by_base.get(base)
        if action is None or not isinstance(audit, dict):
            raise ValueError(f"v8 reviewed gap has no action/frame audit: {base}")
        action_required = {
            value
            for raw in action.get("requiredEventMinutes", [])
            if (value := parse_iso_ms(raw)) is not None
        }
        audit_required = {
            value
            for raw in audit.get("requiredEventMinutes", [])
            if (value := parse_iso_ms(raw)) is not None
        }
        if action_required != audit_required:
            raise ValueError(f"v8 reviewed gap event contract drifted: {base}")
        segments = action.get("sourceSegments")
        if not isinstance(segments, list):
            raise ValueError(f"v8 reviewed gap has no source segments: {base}")
        requested_start = parse_iso_ms(action.get("frameTemplate", {}).get("requestedStart"))
        requested_end = parse_iso_ms(action.get("frameTemplate", {}).get("requestedEnd"))
        for gap in gaps:
            gap_id = str(gap.get("id") or "")
            start = parse_iso_ms(gap.get("start"))
            end = parse_iso_ms(gap.get("end"))
            expected_gap_id = (
                f"api-empty-{sha256_json({'base': base, 'start': start, 'end': end})[:20]}"
                if start is not None and end is not None
                else ""
            )
            if (
                not gap_id
                or gap_id != expected_gap_id
                or gap_id in reviewed_ids
                or start is None
                or end is None
                or requested_start is None
                or requested_end is None
                or not requested_start < start < end <= requested_end
                or start % INTERVAL_MS
                or end % INTERVAL_MS
                or gap.get("timeframe") != TIMEFRAME
                or gap.get("boundaryDerivation") != "reviewed-exact-valid-empty-api-jobs"
                or gap.get("resolutionOverlaySha256") != overlay_sha
                or any(start <= value < end for value in action_required)
            ):
                raise ValueError(f"v8 reviewed gap is not an exact internal residual: {base}")
            reviewed_ids.add(gap_id)
            residual = residual_by_key.get((base, str(gap["start"]), str(gap["end"])))
            matching_actionable = [
                item for item in actionable
                if str(item.get("baseSymbol") or "").upper() == base
                and item.get("kind") == "internal"
                and item.get("gapId") == gap.get("originalGapId")
                and parse_iso_ms(item.get("start")) <= start
                and end <= parse_iso_ms(item.get("end"))
            ]
            if residual is None or len(matching_actionable) != 1:
                raise ValueError(f"v8 reviewed gap is not one exact planned residual: {base}")
            planned_gap_id = str(matching_actionable[0].get("gapId") or "")
            if len([
                item for item in raw_gaps
                if item.get("gapId") == planned_gap_id and item.get("kind") == "internal"
            ]) != 1:
                raise ValueError(f"v8 reviewed gap lost its raw-gap lineage: {base}")
            owners = []
            for segment in segments:
                segment_start = parse_iso_ms(segment.get("start"))
                segment_end = parse_iso_ms(segment.get("end"))
                if (
                    segment_start is not None
                    and segment_end is not None
                    and segment_start <= start < end <= segment_end
                    and segment.get("source") == gap.get("source")
                    and segment.get("marketSymbol") == gap.get("marketSymbol")
                ):
                    owners.append(segment)
            piece_owners = []
            for item in pieces:
                piece_start = parse_iso_ms(item.get("start"))
                piece_end = parse_iso_ms(item.get("end"))
                if (
                    item.get("gapId") == planned_gap_id
                    and item.get("sourcePieceId") == gap.get("sourcePieceId")
                    and piece_start is not None
                    and piece_end is not None
                    and piece_start <= start < end <= piece_end
                    and item.get("contractSource") == gap.get("source")
                    and item.get("marketSymbol") == gap.get("marketSymbol")
                ):
                    piece_owners.append(item)
            if len(owners) != 1 or len(piece_owners) != 1:
                raise ValueError(f"v8 reviewed gap is not owned by one exact source segment: {base}")
            resolution = resolution_by_key.get((base, str(gap["start"]), str(gap["end"])))
            if (
                resolution is None
                or resolution.get("disposition") != "documented-source-gap"
                or resolution.get("gapKind") != "internal"
                or resolution.get("reason") != gap.get("reason")
            ):
                raise ValueError(f"v8 reviewed gap has no exact reviewed resolution: {base}")
            expected_empty_ids = [str(item) for item in residual["emptyJobIds"]]
            declared_empty_ids = [str(item) for item in gap.get("emptyJobIds", [])]
            if (
                residual.get("originalGapId") != gap.get("originalGapId")
                or residual.get("sourcePieceId") != gap.get("sourcePieceId")
                or residual.get("contractSource") != gap.get("source")
                or residual.get("marketSymbol") != gap.get("marketSymbol")
                or not expected_empty_ids
                or declared_empty_ids != expected_empty_ids
                or [str(item) for item in resolution.get("emptyJobIds", [])]
                != expected_empty_ids
                or claimed_empty_jobs.intersection(expected_empty_ids)
                or any(
                    job_evidence[item]["status"] != "empty"
                    or int(job_evidence[item]["parsedPayloadRows"]) != 0
                    or int(job_evidence[item]["clippedRows"]) != 0
                    for item in expected_empty_ids
                )
            ):
                raise ValueError(f"v8 reviewed gap empty-job coverage drifted: {base}")
            coverage_cursor = start
            for job_id in sorted(
                expected_empty_ids, key=lambda value: int(jobs_by_id[value]["start"])
            ):
                job = jobs_by_id.get(job_id)
                if (
                    not isinstance(job, dict)
                    or job.get("sourcePieceId") != gap.get("sourcePieceId")
                ):
                    raise ValueError(f"v8 residual empty job ownership drifted: {base}")
                clipped_start = max(start, int(job["start"]))
                clipped_end = min(end, int(job["endExclusive"]))
                if clipped_start != coverage_cursor or clipped_end <= clipped_start:
                    raise ValueError(f"v8 residual empty jobs have a hole/overlap: {base}")
                coverage_cursor = clipped_end
            if coverage_cursor != end:
                raise ValueError(f"v8 residual empty jobs do not cover the gap: {base}")
            claimed_empty_jobs.update(expected_empty_ids)
            evidence_keys = (
                "jobId", "canonicalUrl", "envelope", "parsedPayloadRows",
                "clippedRows", "returnedRows", "returnedMinuteRanges",
                "normalizedRowsSha256", "rawPayloadSha256", "rawPayloadBytes",
                "responseArtifactPath", "responseArtifactSha256",
                "responseArtifactBytes",
            )
            gap_job_evidence = [
                {key_name: copy.deepcopy(job_evidence[item][key_name]) for key_name in evidence_keys}
                for item in expected_empty_ids
            ]
            evidence_sha = api_gap_empty_evidence_sha256(
                str(result["priorIncompleteResultSha256"]), residual, gap_job_evidence
            )
            if (
                resolution.get("evidenceSha256") != evidence_sha
                or gap.get("resolutionEvidenceSha256") != evidence_sha
            ):
                raise ValueError(f"v8 reviewed gap evidence digest drifted: {base}")
            expected_cache_evidence = [{
                "jobId": item,
                "canonicalUrl": reports_by_id[item]["canonicalUrl"],
                "cacheSha256": reports_by_id[item]["cacheSha256"],
                "cacheBytes": reports_by_id[item]["cacheBytes"],
                "envelope": copy.deepcopy(reports_by_id[item]["envelope"]),
                "parsedPayloadRows": 0,
                "clippedRows": 0,
                "returnedRows": 0,
                "rawPayloadSha256": reports_by_id[item]["rawPayloadSha256"],
                "rawPayloadBytes": reports_by_id[item]["rawPayloadBytes"],
                "responseArtifactPath": reports_by_id[item]["responseArtifactPath"],
                "responseArtifactSha256": reports_by_id[item]["responseArtifactSha256"],
                "responseArtifactBytes": reports_by_id[item]["responseArtifactBytes"],
            } for item in expected_empty_ids]
            if gap.get("cacheEvidence") != expected_cache_evidence:
                raise ValueError(f"v8 reviewed gap raw cache evidence drifted: {base}")
    if set(resolution_by_key) != {
        (base, str(gap["start"]), str(gap["end"]))
        for base, gaps in reviewed_by_base.items()
        for gap in gaps
    }:
        raise ValueError("v8 resolution overlay has stale/unobserved residual gaps")
    if claimed_empty_jobs != {
        job_id for job_id, item in job_evidence.items() if item["status"] == "empty"
    }:
        raise ValueError("v8 valid-empty API jobs are not exactly reviewed")

    frame_reports_by_base = {
        str(item.get("baseSymbol") or "").upper(): item
        for item in result_frame_reports
        if isinstance(item, dict)
    }
    if len(frame_reports_by_base) != len(result_frame_reports) or set(frame_reports_by_base) != set(action_by_base):
        raise ValueError("v8 API repair result frame coverage drifted")
    for base, item in frame_reports_by_base.items():
        if (
            item.get("status") != "complete"
            or item.get("reviewedDocumentedGaps") != reviewed_by_base.get(base, [])
            or item.get("residualGaps") != [
                residual for residual in result.get("residualGaps", [])
                if str(residual.get("baseSymbol") or "").upper() == base
            ]
        ):
            raise ValueError(f"v8 API repair frame result drifted: {base}")

    _validate_v8_bound_plan_delta(plan, discovery_plan, reviewed_by_base)
    return {
        "schemaVersion": V8_API_GAP_PUBLISH_SCHEMA,
        "repairPlanPath": str(repair_plan_path),
        "repairPlanSha256": repair_plan_sha,
        "repairAuthorizationPath": str(authorization_path),
        "repairAuthorizationSha256": authorization_sha,
        "apiReportPath": str(result_path),
        "apiReportSha256": result_sha,
        "resolutionOverlayPath": str(overlay_path) if overlay_path else None,
        "resolutionOverlaySha256": overlay_sha,
        "contractSha256": contract_sha,
        "stageRoot": str(stage_root),
        "reviewedGapsByBase": copy.deepcopy(dict(reviewed_by_base)),
        "frameReportsByBase": copy.deepcopy(frame_reports_by_base),
        "_stableArtifacts": tuple(stable_artifacts),
    }


def validate_v9_api_repair_evidence(plan: dict[str, Any]) -> dict[str, Any] | None:
    """Stable-open and semantically replay the independent v9 publish graph."""

    evidence = plan.get("apiRepairV9Evidence")
    if evidence is None:
        return None
    if "apiRepairEvidence" in plan:
        raise ValueError("v8 and v9 API repair evidence are mutually exclusive")
    if (
        not isinstance(evidence, dict)
        or set(evidence) != _V9_API_REPAIR_EVIDENCE_KEYS
        or evidence.get("schemaVersion") != V9_API_REPAIR_PUBLISH_EVIDENCE_SCHEMA
    ):
        raise ValueError("v9 API repair top-level evidence shape/schema drifted")
    stable_artifacts: list[StableFileBinding] = []
    repair_plan, repair_plan_path, repair_plan_sha, repair_plan_bytes = _read_v9_bound_json(
        evidence, "repairPlan", "v9 API repair plan", artifacts=stable_artifacts
    )
    authorization, authorization_path, authorization_sha, authorization_bytes = _read_v9_bound_json(
        evidence, "repairAuthorization", "v9 API repair authorization",
        artifacts=stable_artifacts,
    )
    result, result_path, result_sha, result_bytes = _read_v9_bound_json(
        evidence, "apiReport", "v9 API repair result", artifacts=stable_artifacts
    )
    overlay, overlay_path, overlay_sha, overlay_bytes = _read_v9_bound_json(
        evidence, "resolutionOverlay", "v9 API repair resolution overlay",
        optional=True, artifacts=stable_artifacts,
    )
    source_report, source_report_path, source_report_sha, source_report_bytes = _read_v9_bound_json(
        evidence, "sourceOverrideEvidence", "v9 source-override evidence",
        artifacts=stable_artifacts,
    )
    business_report, business_report_path, business_report_sha, business_report_bytes = _read_v9_bound_json(
        evidence, "businessUnavailableEvidence", "v9 business-unavailable evidence",
        optional=True, artifacts=stable_artifacts,
    )
    superseded_result, superseded_path, superseded_sha, superseded_bytes = _read_v9_bound_json(
        evidence, "supersededV8Result", "v9 superseded v8 result lineage",
        artifacts=stable_artifacts,
    )
    required_snapshots = (
        repair_plan, repair_plan_path, repair_plan_sha, repair_plan_bytes,
        authorization, authorization_path, authorization_sha, authorization_bytes,
        result, result_path, result_sha, result_bytes,
        source_report, source_report_path, source_report_sha, source_report_bytes,
        superseded_result, superseded_path, superseded_sha, superseded_bytes,
    )
    if any(value is None for value in required_snapshots) or not all(
        isinstance(value, dict)
        for value in (
            repair_plan, authorization, result, source_report, superseded_result
        )
    ):
        raise ValueError("v9 required publish evidence did not stable-open")

    contract = repair_plan.get("contract")
    contract_sha = sha256_json(contract) if isinstance(contract, dict) else ""
    if (
        set(repair_plan) != {
            "schemaVersion", "generatedAt", "status", "contractSha256", "contract"
        }
        or repair_plan.get("schemaVersion") != V9_API_REPAIR_PLAN_SCHEMA
        or repair_plan.get("status") not in {"review-required", "reviewed-scope-only"}
        or parse_iso_ms(repair_plan.get("generatedAt")) is None
        or not isinstance(contract, dict)
        or contract.get("schemaVersion") != V9_API_REPAIR_PLAN_SCHEMA
        or repair_plan.get("contractSha256") != contract_sha
        or evidence.get("contractSha256") != contract_sha
    ):
        raise ValueError("v9 API repair plan contract drifted")
    bindings = contract.get("bindings")
    orchestration_record = bindings.get("orchestration") if isinstance(bindings, dict) else None
    if not isinstance(orchestration_record, dict):
        raise ValueError("v9 API repair plan lost its orchestration binding")
    orchestration_snapshot = _stable_read_json(
        Path(str(orchestration_record.get("path") or "")),
        ROOT,
        "v9 staging orchestration",
        expected_sha256=orchestration_record.get("sha256"),
    )
    if not isinstance(orchestration_snapshot.value, dict):
        raise ValueError("v9 staging orchestration is malformed")
    stable_artifacts.append(orchestration_snapshot.file)
    orchestration = orchestration_snapshot.value
    if orchestration.get("schemaVersion") != "full-history-stage-orchestration-v1":
        raise ValueError("v9 staging orchestration schema drifted")
    stage_root = _lexically_confined_path(
        Path(str(orchestration.get("staging", {}).get("root") or "")),
        ROOT,
        "v9 staging root",
    )
    for artifact_path in (
        orchestration_snapshot.file.path,
        repair_plan_path,
        authorization_path,
        result_path,
        overlay_path,
    ):
        if artifact_path is None:
            continue
        try:
            artifact_path.relative_to(stage_root)
        except ValueError as error:
            raise ValueError("v9 API repair artifact leaves the bound staging root") from error
    bootstrap_binding = orchestration.get("bootstrapPlan")
    if not isinstance(bootstrap_binding, dict):
        raise ValueError("v9 orchestration lost its discovery-plan binding")
    discovery_snapshot = _stable_read_json(
        Path(str(bootstrap_binding.get("path") or "")),
        ROOT,
        "v9 discovery plan",
        expected_sha256=bootstrap_binding.get("sha256"),
    )
    if not isinstance(discovery_snapshot.value, dict):
        raise ValueError("v9 discovery plan is malformed")
    stable_artifacts.append(discovery_snapshot.file)
    discovery_plan = discovery_snapshot.value

    source_inner = source_report.get("report")
    if not isinstance(source_inner, dict):
        raise ValueError("v9 source-override outer envelope lost its report")
    source_contract_sha = str(source_inner.get("overrideContractSha256") or "")
    if (
        evidence.get("sourceOverrideContractSha256") != source_contract_sha
        or source_report.get("schemaVersion")
        != V9_SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA
        or source_inner.get("schemaVersion") != V9_SOURCE_OVERRIDE_REPORT_SCHEMA
    ):
        raise ValueError("v9 source-override contract/evidence schema drifted")
    if business_report is None:
        if evidence.get("businessUnavailableContractSha256") is not None:
            raise ValueError("v9 business-unavailable contract exists without evidence")
    elif (
        business_report.get("schemaVersion") != V9_BUSINESS_UNAVAILABLE_REPORT_SCHEMA
        or evidence.get("businessUnavailableContractSha256")
        != business_report.get("policyContractSha256")
    ):
        raise ValueError("v9 business-unavailable contract/evidence schema drifted")

    try:
        source_replay_module = importlib.import_module(
            "build_v9_repair_source_override_evidence"
        )
    except ModuleNotFoundError as error:
        if error.name == "build_v9_repair_source_override_evidence":
            raise ValueError("v9 source-override offline replay is unavailable") from error
        raise
    source_replay = getattr(source_replay_module, "command_verify", None)
    if not callable(source_replay):
        raise ValueError("v9 source-override offline replay is unavailable")
    if source_report_path != source_report_path.parent / "report.json":
        raise ValueError("v9 source-override evidence path is non-canonical")
    manifest_record = source_inner.get("manifest")
    if not isinstance(manifest_record, dict):
        raise ValueError("v9 source-override evidence lost its collection manifest")
    try:
        replayed_source = source_replay(argparse.Namespace(
            manifest=Path(str(manifest_record.get("path") or "")),
            evidence_root=source_report_path.parent,
        ))
    except (OSError, RuntimeError, TypeError, ValueError) as error:
        raise ValueError(f"v9 source-override raw/bundle replay failed: {error}") from error
    if (
        not isinstance(replayed_source, dict)
        or replayed_source.get("reportSha256") != source_report.get("reportSha256")
        or replayed_source.get("overrideContractSha256") != source_contract_sha
    ):
        raise ValueError("v9 source-override offline replay returned another contract")
    for name in ("override-contract.json", "bundle.json"):
        stable_artifacts.append(_stable_hash_file(
            source_report_path.parent / name,
            source_report_path.parent,
            f"v9 source-override {name}",
        ))
    if business_report is not None:
        try:
            business_replay_module = importlib.import_module(
                "build_v9_ton_business_unavailable_evidence"
            )
        except ModuleNotFoundError as error:
            if error.name == "build_v9_ton_business_unavailable_evidence":
                raise ValueError(
                    "v9 TON business-unavailable offline replay is unavailable"
                ) from error
            raise
        business_replay = getattr(business_replay_module, "command_verify", None)
        business_bindings = business_report.get("bindings")
        collection_manifest = (
            business_bindings.get("collectionManifest")
            if isinstance(business_bindings, dict)
            else None
        )
        if (
            not callable(business_replay)
            or business_report_path != business_report_path.parent / "report.json"
            or not isinstance(collection_manifest, dict)
            or not isinstance(collection_manifest.get("path"), str)
        ):
            raise ValueError(
                "v9 TON business-unavailable replay authority is malformed"
            )
        try:
            replayed_business = business_replay(
                argparse.Namespace(
                    manifest=Path(collection_manifest["path"]),
                    evidence_root=business_report_path.parent,
                )
            )
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            raise ValueError(
                f"v9 TON business-unavailable raw/bundle replay failed: {error}"
            ) from error
        if (
            not isinstance(replayed_business, dict)
            or replayed_business.get("reportSha256") != sha256_json(business_report)
            or replayed_business.get("reportFileSha256") != business_report_sha
            or replayed_business.get("policyContractSha256")
            != business_report.get("policyContractSha256")
        ):
            raise ValueError(
                "v9 TON business-unavailable offline replay returned another contract"
            )
        for name in ("policy-contract.json", "bundle.json"):
            stable_artifacts.append(
                _stable_hash_file(
                    business_report_path.parent / name,
                    business_report_path.parent,
                    f"v9 TON business-unavailable {name}",
                )
            )
    if (
        superseded_result.get("schemaVersion") != V8_API_REPAIR_RESULT_SCHEMA
        or superseded_result.get("status") != "incomplete"
        or superseded_result.get("historyIndexStateCommitted") is not False
    ):
        raise ValueError("v9 superseded v8 result is not uncommitted incomplete lineage")

    source_binding = bindings.get("reviewedSourceOverrideEvidence")
    business_binding = bindings.get("businessUnavailableEvidence")
    superseded_binding = bindings.get("supersededV8")
    frozen_result_binding = (
        superseded_binding.get("frozenV8IncompleteResult")
        if isinstance(superseded_binding, dict) else None
    )
    if (
        not isinstance(source_binding, dict)
        or source_binding.get("path") != str(source_report_path)
        or source_binding.get("sha256") != source_report_sha
        or source_binding.get("bytes") != source_report_bytes
        or source_binding.get("schemaVersion")
        != V9_SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA
        or source_binding.get("reportSha256") != source_report.get("reportSha256")
        or source_binding.get("overrideContractSha256") != source_contract_sha
        or not isinstance(frozen_result_binding, dict)
        or frozen_result_binding.get("path") != str(superseded_path)
        or frozen_result_binding.get("sha256") != superseded_sha
        or frozen_result_binding.get("bytes") != superseded_bytes
    ):
        raise ValueError("v9 source/superseded immutable bindings drifted")
    if business_report is None:
        if business_binding is not None:
            raise ValueError("v9 business-unavailable contract binding is stale")
    elif (
        not isinstance(business_binding, dict)
        or business_binding.get("path") != str(business_report_path)
        or business_binding.get("sha256") != business_report_sha
        or business_binding.get("bytes") != business_report_bytes
        or business_binding.get("policyContractSha256")
        != evidence.get("businessUnavailableContractSha256")
    ):
        raise ValueError("v9 business-unavailable immutable binding drifted")

    try:
        shared_contract = importlib.import_module("api_repair_v9_contract")
    except ModuleNotFoundError as error:
        if error.name == "api_repair_v9_contract":
            raise ValueError("shared v9 contract graph validator is unavailable") from error
        raise
    graph_validator = getattr(shared_contract, "validate_v9_contract_graph", None)
    resolution_validator = getattr(shared_contract, "validate_v9_resolution_graph", None)
    job_artifact_validator = getattr(shared_contract, "validate_v9_job_artifact", None)
    raw_attempt_receipt_validator = getattr(
        shared_contract, "validate_v9_raw_attempt_receipt", None
    )
    business_candidate_validator = getattr(
        shared_contract, "validate_v9_business_candidate_artifact", None
    )
    if (
        not callable(graph_validator)
        or not callable(resolution_validator)
        or not callable(job_artifact_validator)
        or not callable(raw_attempt_receipt_validator)
        or not callable(business_candidate_validator)
    ):
        raise ValueError(
            "shared v9 contract/resolution/raw-artifact validators are unavailable"
        )
    if business_report is not None:
        candidate_sets = business_report.get("candidateExhaustion")
        if not isinstance(candidate_sets, list):
            raise ValueError("v9 business-unavailable candidate evidence is malformed")
        for gap_position, candidate_set in enumerate(candidate_sets):
            candidates = (
                candidate_set.get("candidates")
                if isinstance(candidate_set, dict) else None
            )
            if not isinstance(candidates, list) or not candidates:
                raise ValueError("v9 business-unavailable candidate set is malformed")
            for candidate_position, candidate in enumerate(candidates):
                artifact = (
                    candidate.get("responseArtifact")
                    if isinstance(candidate, dict) else None
                )
                if not isinstance(artifact, dict):
                    raise ValueError("v9 business candidate response artifact is malformed")
                raw, binding = _stable_read_bytes(
                    Path(str(artifact.get("path") or "")),
                    ROOT,
                    f"v9 unavailable candidate response {gap_position}/{candidate_position}",
                    expected_sha256=artifact.get("sha256"),
                    expected_bytes=artifact.get("bytes"),
                )
                stable_artifacts.append(binding)
                replayed = business_candidate_validator(candidate, raw)
                if not isinstance(replayed, dict):
                    raise ValueError(
                        "v9 business candidate raw replay returned no context"
                    )
    graph_context = graph_validator(
        contract,
        discovery_plan,
        orchestration,
        source_report,
        business_unavailable_evidence=business_report,
    )
    if not isinstance(graph_context, dict) or graph_context.get("contractSha256") != contract_sha:
        raise ValueError("shared v9 contract graph returned a stale context")
    recomputed_override_summary = _v9_override_summary(
        graph_context.get("sourceOverridesByBase", {})
    )
    if graph_context.get("overrideSummary") != recomputed_override_summary:
        raise ValueError("v9 source override summary/hash drifted")

    _bind_v9_contract_files(
        contract,
        source_report,
        business_report,
        stable_artifacts,
    )
    graph_scope = graph_context.get("scope")
    graph_counts = graph_context.get("counts")
    graph_job_ids = graph_context.get("jobIds")
    graph_jobs_by_id = graph_context.get("jobsById")
    if (
        not isinstance(graph_scope, dict)
        or not isinstance(graph_counts, dict)
        or not isinstance(graph_job_ids, list)
        or not isinstance(graph_jobs_by_id, dict)
    ):
        raise ValueError("v9 shared graph authorization projections are malformed")
    job_policy: list[dict[str, Any]] = []
    for job_id in graph_job_ids:
        job = graph_jobs_by_id.get(job_id)
        if not isinstance(job, dict):
            raise ValueError(f"v9 graph lost an authorized job: {job_id}")
        job_policy.append({
            "jobId": job["jobId"],
            "networkEligible": job["networkEligible"],
            "maximumAttempts": job["maximumAttempts"],
            "cacheStatus": job["cacheStatus"],
            "evidenceStatus": job["evidenceStatus"],
        })
    if (
        set(authorization) != _V9_API_REPAIR_AUTHORIZATION_KEYS
        or authorization.get("schemaVersion") != V9_API_REPAIR_AUTHORIZATION_SCHEMA
        or authorization.get("status") != "approved"
        or parse_iso_ms(authorization.get("generatedAt")) is None
        or not str(authorization.get("reviewedBy") or "").strip()
        or authorization.get("repairPlanPath") != str(repair_plan_path)
        or authorization.get("repairPlanSha256") != repair_plan_sha
        or authorization.get("repairPlanBytes") != repair_plan_bytes
        or authorization.get("contractSha256") != contract_sha
        or authorization.get("approvedUnreviewedScopeSha256")
        != graph_scope.get("unreviewedScopeSha256")
        or authorization.get("approvedSourceOverrideScopeSha256")
        != graph_scope.get("sourceOverrideScopeSha256")
        or authorization.get("approvedBusinessProbeScopeSha256")
        != graph_scope.get("businessProbeScopeSha256")
        or authorization.get("approvedSourcePieceIds")
        != graph_context.get("sourcePieceIds")
        or authorization.get("approvedJobPolicySha256") != sha256_json(job_policy)
        or authorization.get("apiRequestJobs") != graph_counts.get("apiRequestJobs")
        or authorization.get("networkEligibleJobs")
        != graph_counts.get("networkEligibleJobs")
        or authorization.get("evidencePresentJobs")
        != graph_counts.get("evidencePresentJobs")
        or authorization.get("physicalHttpAttemptUpperBound")
        != graph_counts.get("physicalHttpAttemptUpperBound")
    ):
        raise ValueError("v9 API repair authorization drifted")
    if (
        set(result) != _V9_API_REPAIR_RESULT_KEYS
        or result.get("schemaVersion") != V9_API_REPAIR_RESULT_SCHEMA
        or result.get("status") != "complete"
        or result.get("failure") is not None
        or parse_iso_ms(result.get("generatedAt")) is None
        or result.get("repairPlanPath") != str(repair_plan_path)
        or result.get("repairPlanSha256") != repair_plan_sha
        or result.get("repairPlanBytes") != repair_plan_bytes
        or result.get("repairAuthorizationPath") != str(authorization_path)
        or result.get("repairAuthorizationSha256") != authorization_sha
        or result.get("repairAuthorizationBytes") != authorization_bytes
        or result.get("contractSha256") != contract_sha
        or result.get("historyIndexStateCommitted") is not True
        or result.get("sourceOverrideEvidencePath") != str(source_report_path)
        or result.get("sourceOverrideEvidenceSha256") != source_report_sha
        or result.get("sourceOverrideEvidenceBytes") != source_report_bytes
        or result.get("businessUnavailableEvidencePath")
        != (str(business_report_path) if business_report_path else None)
        or result.get("businessUnavailableEvidenceSha256") != business_report_sha
        or result.get("businessUnavailableEvidenceBytes") != business_report_bytes
        or result.get("supersededV8ResultPath") != str(superseded_path)
        or result.get("supersededV8ResultSha256") != superseded_sha
        or result.get("supersededV8ResultBytes") != superseded_bytes
        or result.get("requestJobs") != graph_counts.get("apiRequestJobs")
        or result.get("networkEligibleJobs") != graph_counts.get("networkEligibleJobs")
        or result.get("evidencePresentJobs") != graph_counts.get("evidencePresentJobs")
        or result.get("cachedJobs") != graph_counts.get("globalCachePresentJobs")
        or result.get("physicalHttpAttemptUpperBound")
        != graph_counts.get("physicalHttpAttemptUpperBound")
        or result.get("failedJobs") != 0
        or result.get("notAttemptedJobs") != 0
        or not str(result.get("executionId") or "")
    ):
        raise ValueError("v9 API repair completed result drifted")
    expected_overlay_path = str(overlay_path) if overlay_path is not None else None
    if (
        result.get("resolutionOverlayPath") != expected_overlay_path
        or result.get("resolutionOverlaySha256") != overlay_sha
        or result.get("resolutionOverlayBytes") != overlay_bytes
    ):
        raise ValueError("v9 result/overlay binding drifted")

    # The contract binds the state/index/history bytes *before* the authorized
    # repair transaction.  Reopen the same state and index paths as current
    # post-commit authority and require the mutable state to bind the exact v9
    # result and repaired index now being published.
    state_record = bindings.get("state")
    stage_index_record = bindings.get("stageIndex")
    if not isinstance(state_record, dict) or not isinstance(stage_index_record, dict):
        raise ValueError("v9 committed state/index authority is missing")
    committed_state_path = _lexically_confined_path(
        Path(str(state_record.get("path") or "")),
        stage_root,
        "v9 committed orchestration state",
    )
    committed_index_path = _lexically_confined_path(
        Path(str(stage_index_record.get("path") or "")),
        stage_root,
        "v9 committed stage index",
    )
    expected_index_path = _lexically_confined_path(
        Path(str(orchestration.get("staging", {}).get("indexPath") or "")),
        stage_root,
        "v9 orchestration stage index",
    )
    if committed_index_path != expected_index_path:
        raise ValueError("v9 committed stage-index path drifted")
    committed_state_raw, committed_state_binding = _stable_read_bytes(
        committed_state_path,
        stage_root,
        "v9 committed orchestration state",
    )
    committed_index_raw, committed_index_binding = _stable_read_bytes(
        committed_index_path,
        stage_root,
        "v9 committed stage index",
    )
    committed_state = _strict_json_object_bytes(
        committed_state_raw, "v9 committed orchestration state"
    )
    committed_stage_index = _strict_json_object_bytes(
        committed_index_raw, "v9 committed stage index"
    )
    allowed_committed_phases = {
        "api-v9-repaired", "bound-plan-ready", "formal-publish-incomplete",
        "formal-published",
    }
    if (
        committed_state.get("schemaVersion") != "full-history-stage-state-v1"
        or committed_state.get("phase") not in allowed_committed_phases
        or committed_state.get("orchestrationPath")
        != str(orchestration_snapshot.file.path)
        or committed_state.get("orchestrationSha256")
        != orchestration_snapshot.file.sha256
        or committed_state.get("lastStageIndexSha256")
        != committed_index_binding.sha256
        or committed_state.get("pendingStageIndexSha256") is not None
        or committed_state.get("pendingStageIndexPhase") is not None
        or committed_state.get("v9RepairPlanPath") != str(repair_plan_path)
        or committed_state.get("v9RepairPlanSha256") != repair_plan_sha
        or committed_state.get("v9RepairPlanBytes") != repair_plan_bytes
        or committed_state.get("v9RepairAuthorizationPath")
        != str(authorization_path)
        or committed_state.get("v9RepairAuthorizationSha256")
        != authorization_sha
        or committed_state.get("v9RepairAuthorizationBytes")
        != authorization_bytes
        or committed_state.get("v9ApiReportPath") != str(result_path)
        or committed_state.get("v9ApiReportSha256") != result_sha
        or committed_state.get("v9ApiReportBytes") != result_bytes
        or committed_state.get("v9RepairResolutionOverlayPath")
        != expected_overlay_path
        or committed_state.get("v9RepairResolutionOverlaySha256") != overlay_sha
        or committed_state.get("v9RepairResolutionOverlayBytes") != overlay_bytes
        or committed_state.get("completedV9ApiBases")
        != graph_context.get("readyBases")
        or committed_stage_index.get("version") != "history-v1"
    ):
        raise ValueError("v9 committed state/index/result authority drifted")
    stable_artifacts.extend((committed_state_binding, committed_index_binding))

    intent_path = _lexically_confined_path(
        Path(str(result.get("executionIntentPath") or "")),
        stage_root,
        "v9 API execution intent",
    )
    manifest_path = _lexically_confined_path(
        Path(str(result.get("ledgerManifestPath") or "")),
        stage_root,
        "v9 API ledger manifest",
    )
    if (
        intent_path != stage_root / V9_API_REPAIR_EXECUTION_INTENT_NAME
        or manifest_path != stage_root / V9_API_REPAIR_LEDGER_MANIFEST_NAME
    ):
        raise ValueError("v9 execution intent/ledger manifest path is non-canonical")
    intent_raw, intent_binding = _stable_read_bytes(
        intent_path,
        stage_root,
        "v9 API execution intent",
        expected_sha256=result.get("executionIntentSha256"),
        expected_bytes=result.get("executionIntentBytes"),
    )
    manifest_raw, manifest_binding = _stable_read_bytes(
        manifest_path,
        stage_root,
        "v9 API ledger manifest",
        expected_sha256=result.get("ledgerManifestSha256"),
        expected_bytes=result.get("ledgerManifestBytes"),
    )
    intent = _strict_json_object_bytes(intent_raw, "v9 API execution intent")
    manifest = _strict_json_object_bytes(manifest_raw, "v9 API ledger manifest")
    if (
        set(intent) != _V9_API_REPAIR_EXECUTION_INTENT_KEYS
        or intent.get("schemaVersion") != V9_API_REPAIR_EXECUTION_INTENT_SCHEMA
        or intent.get("status") != "running-authority"
        or parse_iso_ms(intent.get("createdAt")) is None
        or intent.get("executionId") != result.get("executionId")
        or intent.get("repairPlanPath") != str(repair_plan_path)
        or intent.get("repairPlanSha256") != repair_plan_sha
        or intent.get("repairPlanBytes") != repair_plan_bytes
        or intent.get("repairAuthorizationPath") != str(authorization_path)
        or intent.get("repairAuthorizationSha256") != authorization_sha
        or intent.get("repairAuthorizationBytes") != authorization_bytes
        or intent.get("contractSha256") != contract_sha
        or intent.get("bindings") != contract.get("bindings")
        or intent.get("jobsSha256") != sha256_json(contract.get("jobs"))
        or intent.get("jobPolicySha256") != sha256_json(job_policy)
        or intent.get("networkEligibleJobs")
        != graph_counts.get("networkEligibleJobs")
        or intent.get("evidencePresentJobs")
        != graph_counts.get("evidencePresentJobs")
        or intent.get("physicalHttpAttemptUpperBound")
        != graph_counts.get("physicalHttpAttemptUpperBound")
        or set(manifest) != _V9_API_REPAIR_LEDGER_MANIFEST_KEYS
        or manifest.get("schemaVersion") != V9_API_REPAIR_LEDGER_SCHEMA
        or manifest.get("status") != "complete"
        or manifest.get("executionId") != result.get("executionId")
        or manifest.get("repairPlanSha256") != repair_plan_sha
        or manifest.get("repairAuthorizationSha256") != authorization_sha
        or manifest.get("contractSha256") != contract_sha
        or manifest.get("physicalHttpAttemptUpperBound")
        != graph_counts.get("physicalHttpAttemptUpperBound")
        or manifest.get("physicalHttpAttemptsConsumed")
        != result.get("physicalHttpAttemptsConsumed")
    ):
        raise ValueError("v9 execution intent/ledger authority drifted")
    stable_artifacts.extend((intent_binding, manifest_binding))

    expected_authority_snapshot = {
        key: copy.deepcopy(contract["bindings"][key])
        for key in (
            "orchestration", "state", "stageIndex", "archiveReport",
            "archiveCacheLock", "histories",
        )
    }
    if (
        intent.get("authoritySnapshot") != expected_authority_snapshot
        or _require_sha256(
            intent.get("authorizedStateSha256"), "v9 authorized state SHA-256"
        ) != intent.get("authorizedStateSha256")
        or isinstance(intent.get("authorizedStateBytes"), bool)
        or not isinstance(intent.get("authorizedStateBytes"), int)
        or int(intent["authorizedStateBytes"]) <= 0
    ):
        raise ValueError("v9 execution authority snapshot drifted")
    expected_ledger_directory = _lexically_confined_path(
        stage_root / V9_API_REPAIR_LEDGER_DIRECTORY_NAME,
        stage_root,
        "v9 canonical API ledger directory",
    )
    ledger_directory = _lexically_confined_path(
        Path(str(intent.get("ledgerDirectory") or "")),
        stage_root,
        "v9 API ledger directory",
    )
    if ledger_directory != expected_ledger_directory:
        raise ValueError("v9 API ledger directory is non-canonical")
    ledger_identity = [{
        "jobId": graph_jobs_by_id[job_id]["jobId"],
        "canonicalUrl": graph_jobs_by_id[job_id]["canonicalUrl"],
        "ledgerPath": str(ledger_directory / f"{job_id}.json"),
        "networkEligible": graph_jobs_by_id[job_id]["networkEligible"],
        "maximumAttempts": graph_jobs_by_id[job_id]["maximumAttempts"],
        "evidenceStatus": graph_jobs_by_id[job_id]["evidenceStatus"],
        "cacheStatus": graph_jobs_by_id[job_id]["cacheStatus"],
    } for job_id in graph_job_ids]
    if intent.get("ledgerIdentitySha256") != sha256_json(ledger_identity):
        raise ValueError("v9 API ledger identity digest drifted")
    expected_execution_id = sha256_json({
        "repairPlanSha256": repair_plan_sha,
        "repairAuthorizationSha256": authorization_sha,
        "authorizedStateSha256": intent["authorizedStateSha256"],
        "contractSha256": contract_sha,
        "ledgerIdentitySha256": intent["ledgerIdentitySha256"],
    })
    if result.get("executionId") != expected_execution_id:
        raise ValueError("v9 execution ID is not the immutable authority projection")
    manifest_jobs = manifest.get("jobs")
    if not isinstance(manifest_jobs, list) or [
        str(item.get("jobId") or "") if isinstance(item, dict) else ""
        for item in manifest_jobs
    ] != graph_job_ids:
        raise ValueError("v9 final ledger manifest job coverage/order drifted")
    ledger_attempts_by_job_id: dict[str, int] = {}
    ledgers_by_job_id: dict[str, dict[str, Any]] = {}
    attempt_bodies_by_job_id: dict[str, dict[int, bytes]] = {}
    for position, (job_id, row) in enumerate(zip(graph_job_ids, manifest_jobs)):
        job = graph_jobs_by_id[job_id]
        if (
            not isinstance(row, dict)
            or set(row) != _V9_API_REPAIR_LEDGER_MANIFEST_JOB_KEYS
            or row.get("jobId") != job_id
            or row.get("canonicalUrl") != job.get("canonicalUrl")
            or row.get("networkEligible") is not job.get("networkEligible")
            or row.get("maximumAttempts") != job.get("maximumAttempts")
            or row.get("status") != "complete"
            or isinstance(row.get("attemptCount"), bool)
            or not isinstance(row.get("attemptCount"), int)
            or int(row["attemptCount"]) < 0
            or int(row["attemptCount"]) > int(job.get("maximumAttempts", -1))
        ):
            raise ValueError(f"v9 final ledger row drifted: {job_id}")
        expected_ledger_path = ledger_directory / f"{job_id}.json"
        if row.get("ledgerPath") != str(expected_ledger_path):
            raise ValueError(f"v9 final ledger path is non-canonical: {job_id}")
        ledger_raw, ledger_binding = _stable_read_bytes(
            Path(str(row.get("ledgerPath") or "")),
            ledger_directory,
            f"v9 final job ledger {position}/{job_id}",
            expected_sha256=row.get("ledgerSha256"),
            expected_bytes=row.get("ledgerBytes"),
        )
        ledger = _strict_json_object_bytes(
            ledger_raw, f"v9 final job ledger {position}/{job_id}"
        )
        if set(ledger) != _V9_API_REPAIR_JOB_LEDGER_KEYS:
            raise ValueError(f"v9 final job ledger shape drifted: {job_id}")
        attempt_artifacts = ledger.get("attemptArtifacts")
        if (
            ledger.get("schemaVersion") != V9_API_REPAIR_JOB_LEDGER_SCHEMA
            or ledger.get("executionId") != result.get("executionId")
            or ledger.get("repairPlanSha256") != repair_plan_sha
            or ledger.get("contractSha256") != contract_sha
            or ledger.get("jobId") != job_id
            or ledger.get("canonicalUrl") != job.get("canonicalUrl")
            or ledger.get("networkEligible") is not job.get("networkEligible")
            or ledger.get("maximumAttempts") != job.get("maximumAttempts")
            or ledger.get("attemptCount") != row.get("attemptCount")
            or ledger.get("status") != "complete"
            or ledger.get("inFlightAttempt") is not None
            or not isinstance(attempt_artifacts, list)
            or len(attempt_artifacts) > int(row["attemptCount"])
        ):
            raise ValueError(f"v9 final job ledger authority drifted: {job_id}")
        attempt_bodies: dict[int, bytes] = {}
        previous_attempt_number = 0
        for artifact_position, attempt in enumerate(attempt_artifacts):
            attempt_number = (
                attempt.get("attemptNumber") if isinstance(attempt, dict) else None
            )
            if (
                not isinstance(attempt, dict)
                or set(attempt) != _V9_API_REPAIR_ATTEMPT_ARTIFACT_KEYS
                or isinstance(attempt_number, bool)
                or not isinstance(attempt_number, int)
                or not previous_attempt_number < attempt_number <= int(row["attemptCount"])
            ):
                raise ValueError(
                    f"v9 attempt artifact contract drifted: {job_id}/{artifact_position}"
                )
            previous_attempt_number = int(attempt_number)
            expected_receipt_path = (
                stage_root / V9_API_REPAIR_RESPONSE_DIRECTORY_NAME / job_id
                / f"attempt-{attempt_number:02d}.json"
            )
            if attempt.get("path") != str(expected_receipt_path):
                raise ValueError(
                    f"v9 job attempt receipt path is non-canonical: {job_id}/{attempt_number}"
                )
            receipt_raw, attempt_binding = _stable_read_bytes(
                Path(str(attempt.get("path") or "")),
                stage_root,
                f"v9 job attempt artifact {job_id}/{attempt_number}",
                expected_sha256=attempt.get("sha256"),
                expected_bytes=attempt.get("bytes"),
            )
            receipt = _strict_json_object_bytes(
                receipt_raw, f"v9 job attempt receipt {job_id}/{attempt_number}"
            )
            body = raw_attempt_receipt_validator(
                job,
                receipt,
                execution_id=str(result["executionId"]),
                repair_plan_sha256=str(repair_plan_sha),
                contract_sha256=str(contract_sha),
            )
            if (
                not isinstance(body, bytes)
                or attempt.get("bodySha256") != hashlib.sha256(body).hexdigest()
                or attempt.get("bodyBytes") != len(body)
                or attempt.get("httpStatus") != receipt.get("httpStatus")
            ):
                raise ValueError(
                    f"v9 job attempt receipt/body projection drifted: {job_id}/{attempt_number}"
                )
            stable_artifacts.append(attempt_binding)
            attempt_bodies[int(attempt_number)] = body
        stable_artifacts.append(ledger_binding)
        ledger_attempts_by_job_id[job_id] = int(row["attemptCount"])
        ledgers_by_job_id[job_id] = ledger
        attempt_bodies_by_job_id[job_id] = attempt_bodies
    if sum(ledger_attempts_by_job_id.values()) != result.get(
        "physicalHttpAttemptsConsumed"
    ):
        raise ValueError("v9 final ledger attempt total drifted")

    job_reports = result.get("jobReports")
    if not isinstance(job_reports, list):
        raise ValueError("v9 API repair result has no job reports")
    job_evidence_by_id = {
        str(item.get("jobId") or ""): item
        for item in job_reports if isinstance(item, dict)
    }
    if (
        len(job_evidence_by_id) != len(job_reports)
        or "" in job_evidence_by_id
        or [str(item.get("jobId") or "") for item in job_reports]
        != graph_job_ids
    ):
        raise ValueError("v9 API repair job reports are duplicate/malformed")
    jobs_by_id = graph_context.get("jobsById")
    if not isinstance(jobs_by_id, dict):
        raise ValueError("v9 graph job context is malformed")
    raw_artifact_bytes_by_job_id: dict[str, bytes] = {}
    for job_id, job_evidence in job_evidence_by_id.items():
        artifact = job_evidence.get("rawArtifact")
        if not isinstance(artifact, dict):
            raise ValueError(f"v9 raw job artifact binding is malformed: {job_id}")
        job = jobs_by_id.get(job_id)
        if not isinstance(job, dict):
            raise ValueError(f"v9 result has evidence for an unknown job: {job_id}")
        ledger = ledgers_by_job_id.get(job_id)
        attempt_count = ledger_attempts_by_job_id.get(job_id)
        if (
            not isinstance(ledger, dict)
            or ledger.get("result") != job_evidence
            or job_evidence.get("ledgerAttemptCount") != attempt_count
        ):
            raise ValueError(f"v9 job report/final ledger binding drifted: {job_id}")
        attempt_artifacts = ledger["attemptArtifacts"]
        raw_artifact = job_evidence.get("rawArtifact")
        if not isinstance(raw_artifact, dict):
            raise ValueError(f"v9 job report raw artifact is malformed: {job_id}")
        if int(attempt_count) > 0:
            selected_attempt = raw_artifact.get("attemptNumber")
            if (
                isinstance(selected_attempt, bool)
                or not isinstance(selected_attempt, int)
                or selected_attempt < 1
                or selected_attempt > int(attempt_count)
            ):
                raise ValueError(f"v9 network result lost its attempt owner: {job_id}")
            owners = [
                item for item in attempt_artifacts
                if item.get("attemptNumber") == selected_attempt
            ]
            if len(owners) != 1 or selected_attempt not in attempt_bodies_by_job_id[job_id]:
                raise ValueError(f"v9 network result lost its durable receipt: {job_id}")
            owner = owners[0]
            if any(
                raw_artifact.get(key) != owner.get(key)
                for key in (
                    "path", "sha256", "bytes", "bodySha256", "bodyBytes",
                    "httpStatus", "attemptNumber",
                )
            ):
                raise ValueError(f"v9 network result raw artifact drifted: {job_id}")
            raw = attempt_bodies_by_job_id[job_id][selected_attempt]
        elif attempt_artifacts:
            raise ValueError(f"v9 zero-attempt job has network attempt artifacts: {job_id}")
        else:
            raw, binding = _stable_read_bytes(
                Path(str(artifact.get("path") or "")),
                ROOT,
                f"v9 raw job artifact {job_id}",
                expected_sha256=artifact.get("sha256"),
                expected_bytes=artifact.get("bytes"),
            )
            stable_artifacts.append(binding)
        raw_artifact_bytes_by_job_id[job_id] = raw
        validated = job_artifact_validator(job, job_evidence, raw)
        if not isinstance(validated, dict):
            raise ValueError(f"v9 raw job artifact did not validate: {job_id}")
    for job_id, job in jobs_by_id.items():
        if not isinstance(job, dict):
            raise ValueError("v9 graph job is malformed")
        if job.get("cacheStatus") == "present-valid":
            _bind_v9_file_record(
                {
                    "path": job.get("cachePath"),
                    "sha256": job.get("cacheSha256"),
                    "bytes": job.get("cacheBytes"),
                },
                f"v9 bound market-cache evidence {job_id}",
                stable_artifacts,
                allow_empty=True,
            )

    classifications = Counter(
        str(job_evidence_by_id[job_id].get("classification") or "")
        for job_id in graph_job_ids
    )
    returned_rows = sum(
        int(job_evidence_by_id[job_id].get("returnedRows", -1))
        for job_id in graph_job_ids
    )
    if (
        result.get("successfulJobs") != classifications.get("success", 0)
        or result.get("strictEmptyJobs") != classifications.get("strict-empty", 0)
        or result.get("businessErrorJobs") != classifications.get("business-error", 0)
        or result.get("returnedRows") != returned_rows
    ):
        raise ValueError("v9 result job classification/row counts drifted")

    resolution_context = resolution_validator(
        graph_context,
        result,
        overlay,
        job_evidence_by_id=job_evidence_by_id,
        raw_artifact_bytes_by_job_id=raw_artifact_bytes_by_job_id,
        business_unavailable_evidence=business_report,
    )
    if not isinstance(resolution_context, dict):
        raise ValueError("shared v9 resolution graph returned no context")
    reviewed_by_base = resolution_context.get("reviewedGapsByBase")
    if not isinstance(reviewed_by_base, dict):
        raise ValueError("v9 reviewed-gap projection is malformed")
    reviewed_flat = [
        copy.deepcopy(item)
        for base in graph_context["readyBases"]
        for item in reviewed_by_base.get(base, [])
    ]
    if result.get("reviewedDocumentedGaps") != reviewed_flat:
        raise ValueError("v9 result reviewed-gap projection drifted")
    if overlay is not None:
        if (
            overlay.get("repairPlanSha256") != repair_plan_sha
            or overlay.get("repairAuthorizationSha256") != authorization_sha
        ):
            raise ValueError("v9 resolution overlay plan/authorization binding drifted")
        prior_raw, prior_binding = _stable_read_bytes(
            Path(str(overlay.get("priorIncompleteResultPath") or "")),
            stage_root,
            "v9 prior incomplete result",
            expected_sha256=overlay.get("priorIncompleteResultSha256"),
            expected_bytes=overlay.get("priorIncompleteResultBytes"),
        )
        prior_result = _strict_json_object_bytes(prior_raw, "v9 prior incomplete result")
        if (
            set(prior_result) != _V9_API_REPAIR_RESULT_KEYS
            or prior_result.get("schemaVersion") != V9_API_REPAIR_RESULT_SCHEMA
            or prior_result.get("status") != "incomplete"
            or prior_result.get("historyIndexStateCommitted") is not False
            or prior_result.get("residualGaps") != result.get("residualGaps")
            or prior_result.get("repairPlanPath") != str(repair_plan_path)
            or prior_result.get("repairPlanSha256") != repair_plan_sha
            or prior_result.get("repairPlanBytes") != repair_plan_bytes
            or prior_result.get("repairAuthorizationPath")
            != str(authorization_path)
            or prior_result.get("repairAuthorizationSha256")
            != authorization_sha
            or prior_result.get("repairAuthorizationBytes")
            != authorization_bytes
            or prior_result.get("contractSha256") != contract_sha
            or prior_result.get("executionId") != result.get("executionId")
            or prior_result.get("jobReports") != result.get("jobReports")
        ):
            raise ValueError("v9 frozen prior residual result drifted")
        stable_artifacts.append(prior_binding)

    frame_reports = result.get("reports")
    if not isinstance(frame_reports, list):
        raise ValueError("v9 API repair result frame reports are missing")
    frame_reports_by_base = {
        str(item.get("baseSymbol") or "").upper(): item
        for item in frame_reports if isinstance(item, dict)
    }
    if (
        len(frame_reports_by_base) != len(frame_reports)
        or list(frame_reports_by_base) != graph_context.get("readyBases")
    ):
        raise ValueError("v9 API repair result frame coverage/order drifted")
    committed_symbols = committed_stage_index.get("symbols")
    if not isinstance(committed_symbols, dict):
        raise ValueError("v9 committed stage index lost its symbol map")
    action_by_base = {
        str(item.get("baseSymbol") or "").upper(): item
        for item in plan.get("actions", [])
        if isinstance(item, dict) and item.get("status") == "ready"
    }
    if set(action_by_base) != set(graph_context["readyBases"]):
        raise ValueError("v9 result frame actions drifted from the graph")
    try:
        repair_module = importlib.import_module("repair_history_gaps")
    except ModuleNotFoundError as error:
        if error.name == "repair_history_gaps":
            raise ValueError("v9 continuity replay implementation is unavailable") from error
        raise
    continuity_scan = getattr(repair_module, "stream_continuity_scan", None)
    if not callable(continuity_scan):
        raise ValueError("v9 continuity replay implementation is unavailable")
    for base in graph_context["readyBases"]:
        frame_report = frame_reports_by_base[base]
        action = action_by_base[base]
        frame_template = action.get("frameTemplate")
        effective = graph_context["effectiveSourceSegmentsByBase"].get(base)
        overrides = graph_context["sourceOverridesByBase"].get(base, [])
        committed_frame = (
            committed_symbols.get(base, {}).get("timeframes", {}).get(TIMEFRAME)
            if isinstance(committed_symbols.get(base), dict) else None
        )
        base_job_ids = [
            job_id for job_id in graph_job_ids
            if graph_jobs_by_id[job_id].get("baseSymbol") == base
        ]
        base_reports = [job_evidence_by_id[job_id] for job_id in base_job_ids]
        base_residuals = [
            item for item in result.get("residualGaps", [])
            if str(item.get("baseSymbol") or "").upper() == base
        ]
        history_file = _lexically_confined_path(
            Path(str(action.get("stagedHistoryFile") or "")),
            stage_root,
            f"v9 repaired staged history {base}",
        )
        if (
            not isinstance(frame_template, dict)
            or not isinstance(effective, list)
            or not isinstance(committed_frame, dict)
            or committed_frame.get("count") != frame_report.get("count")
            or committed_frame.get("start") != frame_report.get("start")
            or committed_frame.get("end") != frame_report.get("end")
            or committed_frame.get("sourceSegments") != effective
        ):
            raise ValueError(f"v9 result frame projection is malformed: {base}")
        history_binding = _stable_hash_file(
            history_file,
            stage_root,
            f"v9 repaired staged history {base}",
            expected_sha256=action.get("stagedHistorySha256"),
            expected_bytes=frame_report.get("historyBytes")
            if isinstance(frame_report, dict) else None,
        )
        stable_artifacts.append(history_binding)
        requested_start = parse_iso_ms(frame_template.get("requestedStart"))
        requested_end = parse_iso_ms(frame_template.get("requestedEnd"))
        if requested_start is None or requested_end is None:
            raise ValueError(f"v9 result frame bounds are invalid: {base}")
        continuity_stats, _missing, continuity_audit = continuity_scan(
            history_file, INTERVAL_MS, requested_start, requested_end
        )
        if continuity_stats.first_time is None or continuity_stats.last_time is None:
            raise ValueError(f"v9 repaired staged history is empty: {base}")
        expected_override_ids = [str(item["overrideId"]) for item in overrides]
        expected_override_minutes = sum(int(item["minutes"]) for item in overrides)
        expected_frame = {
            "baseSymbol": base,
            "status": "complete",
            "requestedStart": frame_template.get("requestedStart"),
            "requestedEnd": frame_template.get("requestedEnd"),
            "historyFile": str(history_file),
            "historySha256": history_binding.sha256,
            "historyBytes": history_binding.byte_length,
            "count": int(continuity_stats.count),
            "start": iso_ms(int(continuity_stats.first_time) * 1000),
            "end": iso_ms(int(continuity_stats.last_time) * 1000),
            "sourceOverrideIds": expected_override_ids,
            "sourceOverrideMinutes": expected_override_minutes,
            "effectiveSourceSegments": copy.deepcopy(effective),
            "effectiveSourceSegmentsSha256": sha256_json(effective),
            "jobIds": base_job_ids,
            "successfulJobs": sum(item.get("classification") == "success" for item in base_reports),
            "strictEmptyJobs": sum(
                item.get("classification") == "strict-empty" for item in base_reports
            ),
            "businessErrorJobs": sum(
                item.get("classification") == "business-error" for item in base_reports
            ),
            "returnedRows": sum(int(item.get("returnedRows", -1)) for item in base_reports),
            "residualGaps": copy.deepcopy(base_residuals),
            "reviewedDocumentedGaps": copy.deepcopy(reviewed_by_base.get(base, [])),
            "continuityAudit": copy.deepcopy(continuity_audit),
        }
        if (
            not isinstance(frame_report, dict)
            or set(frame_report) != _V9_API_REPAIR_FRAME_REPORT_KEYS
            or not isinstance(frame_report.get("continuityAudit"), dict)
            or set(frame_report["continuityAudit"])
            != _V9_API_REPAIR_CONTINUITY_AUDIT_KEYS
            or frame_report != expected_frame
        ):
            raise ValueError(f"v9 API repair result frame drifted: {base}")

    combined_context = {
        "reviewedGapsByBase": copy.deepcopy(reviewed_by_base),
        "sourceOverridesByBase": copy.deepcopy(graph_context["sourceOverridesByBase"]),
        "effectiveSourceSegmentsByBase": copy.deepcopy(
            graph_context["effectiveSourceSegmentsByBase"]
        ),
    }
    _validate_v9_bound_plan_delta(plan, discovery_plan, combined_context)
    publish_evidence = {
        key: copy.deepcopy(evidence[key]) for key in V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
    }
    return {
        "schemaVersion": V9_API_GAP_PUBLISH_SCHEMA,
        "publishEvidence": publish_evidence,
        "stageRoot": str(stage_root),
        "reviewedGapsByBase": copy.deepcopy(reviewed_by_base),
        "sourceOverridesByBase": copy.deepcopy(graph_context["sourceOverridesByBase"]),
        "effectiveSourceSegmentsByBase": copy.deepcopy(
            graph_context["effectiveSourceSegmentsByBase"]
        ),
        "frameReportsByBase": copy.deepcopy(frame_reports_by_base),
        "contractGraph": copy.deepcopy(graph_context),
        "resolutionGraph": copy.deepcopy(resolution_context),
        "overrideSummary": copy.deepcopy(recomputed_override_summary),
        "reviewedSummary": copy.deepcopy(resolution_context.get("reviewedSummary")),
        "_stableArtifacts": tuple(stable_artifacts),
    }


def validate_api_repair_evidence(plan: dict[str, Any]) -> dict[str, Any] | None:
    """Dispatch exactly one legacy/v8/v9 repair evidence schema."""

    if "apiRepairEvidence" in plan and "apiRepairV9Evidence" in plan:
        raise ValueError("v8 and v9 API repair evidence cannot coexist")
    if "apiRepairV9Evidence" in plan:
        return validate_v9_api_repair_evidence(plan)
    return validate_v8_api_repair_evidence(plan)


def validate_published_documented_source_gaps(
    action: dict[str, Any],
    api_context: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Preserve the legacy CVC contract and admit only exact v8 reviewed deltas."""
    if api_context is None:
        validate_documented_source_gaps(action)
        return copy.deepcopy(action.get("documentedSourceGaps", [])), []
    base = str(action.get("baseSymbol") or "").upper()
    reviewed = copy.deepcopy(api_context["reviewedGapsByBase"].get(base, []))
    frame = action.get("frameTemplate")
    if not isinstance(frame, dict):
        raise ValueError(f"v8 published action has no frame template: {base}")
    legacy = copy.deepcopy(frame.get("documentedSourceGaps", []))
    canonical = copy.deepcopy(action)
    canonical["documentedSourceGaps"] = legacy
    canonical_frame = copy.deepcopy(frame)
    canonical_frame["documentedSourceGaps"] = legacy
    canonical["frameTemplate"] = canonical_frame
    validate_documented_source_gaps(canonical)
    combined = [*legacy, *reviewed]
    if action.get("documentedSourceGaps", []) != combined:
        raise ValueError(f"v8 published documented gaps differ from their exact evidence: {base}")
    return combined, reviewed


def validate_discovery_plan(plan: dict[str, Any]) -> dict[str, bool]:
    """Fail closed on an internally inconsistent discovery artifact."""
    if plan.get("policies", {}).get("documentedSourceGapPolicy") != DOCUMENTED_SOURCE_GAP_POLICY:
        raise ValueError("documented source-gap policy drifted")
    actions = plan.get("actions")
    if not isinstance(actions, list):
        raise ValueError("bootstrap plan actions must be a list")
    bases = [str(action.get("baseSymbol") or "") for action in actions]
    if len(bases) != len(set(bases)) or any(not base for base in bases):
        raise ValueError("bootstrap plan base symbols must be unique and nonempty")
    if len(actions) != int(plan.get("scope", {}).get("targetBaseCount", -1)):
        raise ValueError("bootstrap action count does not match scope")
    coverage_api_pages = 0
    for action in actions:
        base = str(action["baseSymbol"])
        status = action.get("status")
        validate_documented_source_gaps(action)
        if action.get("kind") not in {"create_1m", "extend_1m_prefix"}:
            raise ValueError(f"unsupported action kind: {base}")
        if action.get("stagedHistoryFile") is not None or action.get("stagedHistorySha256") is not None:
            raise ValueError(f"discovery plan must not pre-bind staged history: {base}")
        if status == "ready":
            frame = action.get("frameTemplate")
            segments = action.get("sourceSegments")
            if not isinstance(frame, dict) or not isinstance(segments, list) or not segments:
                raise ValueError(f"ready action lacks a 1m frame/segments: {base}")
            if any(key in frame for key in ("5m", "15m", "1h", "4h", "1d")):
                raise ValueError(f"bootstrap must create only a 1m frame: {base}")
            policy = action.get("sourceCoveragePolicy")
            api_limit = (
                int(policy.get("apiPageLimit"))
                if isinstance(policy, dict) and policy.get("apiPageLimit") is not None
                else MAX_BOUNDED_API_PAGES
            )
            if api_limit not in {MAX_BOUNDED_API_PAGES, MAX_EXCEPTIONAL_API_PAGES}:
                raise ValueError(f"ready action has an unsupported API limit: {base}")
            if api_limit == MAX_EXCEPTIONAL_API_PAGES and not (
                base == "WOO"
                and isinstance(policy, dict)
                and policy.get("classification") == "unavoidable_bounded_api_exception"
                and policy.get("pipelineDecision") == "explicit-52-page-bybit-prefix-exception"
            ):
                raise ValueError(f"ready action has an unauthorized API exception: {base}")
            retrieval = action["estimatedRetrieval"]
            if int(retrieval["apiPageUpperBoundForNonArchiveSegments"]) > api_limit:
                raise ValueError(f"ready action exceeds bounded API policy: {base}")
            ranges = retrieval.get("boundedApiRanges")
            if not isinstance(ranges, list) or any(
                int(item.get("pageUpperBound", api_limit + 1)) > api_limit
                for item in ranges
            ):
                raise ValueError(f"ready action has an oversized API range: {base}")
            if isinstance(policy, dict):
                reviewed = SOURCE_COVERAGE_POLICIES.get(base)
                if reviewed is None or segments != _expected_coverage_segments(reviewed):
                    raise ValueError(f"ready action drifted from reviewed source coverage: {base}")
                coverage_api_pages += int(
                    retrieval["apiPageUpperBoundForNonArchiveSegments"]
                )
                expected_legacy_policy = any(
                    segment["source"] == "okx_spot" for segment in segments
                )
                if policy.get("okxSpotLegacyAuxVolumePolicyRequired") is not expected_legacy_policy:
                    raise ValueError(f"ready action lost OKX legacy parser requirement: {base}")
                if base == "WOO":
                    if len(ranges) != 1 or ranges[0] != {
                        "source": "bybit",
                        "marketSymbol": "WOOUSDT",
                        "start": "2021-11-09T08:27:00+00:00",
                        "end": "2021-12-15T10:00:00+00:00",
                        "pageUpperBound": 52,
                        "reason": "source-has-no-supported-official-archive",
                    }:
                        raise ValueError("WOO API exception range drifted")
            ordered: list[tuple[int, int]] = []
            for segment in segments:
                start = parse_iso_ms(segment.get("start"))
                end = parse_iso_ms(segment.get("end"))
                if start is None or end is None or end <= start:
                    raise ValueError(f"ready action has an invalid source segment: {base}")
                ordered.append((start, end))
            for left, right in zip(ordered, ordered[1:]):
                if left[1] != right[0]:
                    raise ValueError(f"ready action source segments are not contiguous: {base}")
            envelope_start, envelope_end = ordered[0][0], ordered[-1][1]
            required = [parse_iso_ms(value) for value in action.get("requiredEventMinutes", [])]
            if any(value is None or not envelope_start <= value < envelope_end for value in required):
                raise ValueError(f"ready action does not cover every trade event minute: {base}")
            if parse_iso_ms(frame.get("requestedStart")) != envelope_start:
                raise ValueError(f"ready action requestedStart mismatch: {base}")
            if parse_iso_ms(frame.get("requestedEnd")) != envelope_end - INTERVAL_MS:
                raise ValueError(f"ready action requestedEnd mismatch: {base}")
            terminal = parse_iso_ms(action.get("forcedTerminalBoundary"))
            if terminal is None:
                terminal = parse_iso_ms(
                    (action.get("selectedTailContract") or {}).get("terminalBoundary")
                )
            expected_end = (terminal if terminal is not None else parse_iso_ms(
                plan.get("inputs", {}).get("historySnapshotEndpoint")
            ))
            if expected_end is not None and envelope_end != expected_end + INTERVAL_MS:
                raise ValueError(f"ready action exceeds or falls short of terminal: {base}")
        elif status == "unresolved":
            if action.get("frameTemplate") is not None:
                raise ValueError(f"unresolved action must not have a stageable frame: {base}")
            if not isinstance(action.get("unresolvedEvidence"), list) or not action["unresolvedEvidence"]:
                raise ValueError(f"unresolved action lacks evidence: {base}")
        else:
            raise ValueError(f"unsupported action status: {base}/{status}")
    if coverage_api_pages > MAX_SOURCE_COVERAGE_API_PAGES:
        raise ValueError("source coverage API budget exceeds reviewed global ceiling")
    if coverage_api_pages:
        policies = plan.get("policies")
        if not isinstance(policies, dict) or policies.get(
            "sourceCoverageApiPageBudgetCurrentPipeline"
        ) != MAX_SOURCE_COVERAGE_API_PAGES:
            raise ValueError("source coverage global API policy is missing")
        if policies.get(
            "sourceCoverageApiPageBudgetAfterSatsAggregation"
        ) != SOURCE_COVERAGE_API_PAGES_AFTER_SATS_AGGREGATION:
            raise ValueError("source coverage SATS aggregation budget is missing")
        if policies.get("okxSpotLegacyAuxVolumePolicy") != OKX_SPOT_LEGACY_AUX_VOLUME_POLICY:
            raise ValueError("OKX SPOT legacy auxiliary-volume policy drifted")
    return {
        "uniqueTargetBases": True,
        "onlyOneMinuteFrames": True,
        "readySegmentsContinuous": True,
        "allReadyTradeMinutesCovered": True,
        "largeApiPlansFailClosed": True,
        "exceptionalApiRangesExplicitlyBounded": True,
        "readyCoverageDoesNotExceedTerminal": True,
        "sourceCoverageGlobalApiBudgetBounded": True,
        "okxSpotLegacyAuxVolumePolicyPinned": True,
        "documentedSourceGapsEvidenceBound": True,
        "unresolvedEvidenceNonempty": True,
        "discoveryDoesNotBindStagedFiles": True,
    }


def staging_paths(staging_root: Path) -> tuple[Path, Path, Path]:
    public_history = staging_root / "public" / "data" / "history"
    return (
        public_history,
        public_history / "index.json",
        staging_root / "bootstrap-staging-manifest.json",
    )


def _safe_staging_root(value: Path) -> Path:
    resolved = value.resolve()
    if resolved in {ROOT.resolve(), ROOT.parent.resolve(), Path(resolved.anchor)}:
        raise ApplyPlanError("staging root must be a dedicated child directory")
    try:
        resolved.relative_to(ROOT.resolve())
    except ValueError as error:
        raise ApplyPlanError("staging root must stay inside the workspace") from error
    return resolved


def _copy_history_within_frame_bounds(
    source: Path,
    destination: Path,
    frame: dict[str, Any],
) -> stream_merge.HistoryStats:
    """Stream one inherited history into a new stage, clipped to its contract.

    Prefix-extension actions are allowed to inherit formal rows, but the new
    frozen plan may narrow either edge (for example, an independently verified
    terminal boundary).  Never hard-link that formal file into the stage: a
    bounded, fully validated copy both preserves the formal inode and prevents
    stale out-of-contract rows from winning a later archive merge.
    """
    requested_start = parse_iso_ms(frame.get("requestedStart"))
    requested_end = parse_iso_ms(frame.get("requestedEnd"))
    if (
        requested_start is None
        or requested_end is None
        or requested_start % INTERVAL_MS
        or requested_end % INTERVAL_MS
        or requested_end < requested_start
    ):
        raise ApplyPlanError("inherited staging frame has invalid requested bounds")

    destination.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(
        dir=destination.parent,
        prefix=f".{destination.name}.",
        suffix=".bounded-copy.tmp",
    )
    temporary = Path(name)
    count = 0
    first_time: int | None = None
    last_time: int | None = None
    previous_source_time: int | None = None
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            handle.write("[")
            first_output = True
            for row in stream_merge.iter_json_array(source):
                try:
                    validate_normalized_candle(row)
                    timestamp = stream_merge.candle_timestamp(
                        row, "inherited formal history"
                    )
                except (TypeError, ValueError) as error:
                    raise ApplyPlanError(
                        f"invalid inherited formal history row: {source}"
                    ) from error
                if previous_source_time is not None and timestamp <= previous_source_time:
                    raise ApplyPlanError(
                        f"inherited formal history is not strictly ordered: {source}"
                    )
                previous_source_time = timestamp
                timestamp_ms = timestamp * 1000
                if timestamp_ms < requested_start or timestamp_ms > requested_end:
                    continue
                if not first_output:
                    handle.write(",")
                json.dump(row, handle, ensure_ascii=False, separators=(",", ":"))
                first_output = False
                if first_time is None:
                    first_time = timestamp
                last_time = timestamp
                count += 1
            handle.write("]")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, destination)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    return stream_merge.HistoryStats(count, first_time, last_time)


def prepare_staging(plan_path: Path, staging_root: Path) -> dict[str, Any]:
    """Create an isolated v1 index plus empty 1m files from a ready plan.

    Existing nonempty staging content is never overwritten.  The generated
    index is directly consumable by ``prefetch_*`` function APIs and by
    ``apply_cached_archives.run(root=..., index_path=...)``.
    """
    staging_root = _safe_staging_root(staging_root)
    public_history, staging_index_path, manifest_path = staging_paths(staging_root)
    if staging_root.exists() and any(staging_root.iterdir()):
        raise ApplyPlanError(f"staging root is not empty: {staging_root}")
    plan = read_json(plan_path)
    if plan.get("schemaVersion") != PLAN_SCHEMA:
        raise ApplyPlanError("unsupported bootstrap plan schema")
    inputs = plan.get("inputs", {})
    if sha256_file(TRADES_PATH) != inputs.get("tradesSha256"):
        raise ApplyPlanError("trades-all input drifted after discovery")
    if sha256_file(INDEX_PATH) != inputs.get("indexSha256"):
        raise ApplyPlanError("formal history index drifted after discovery")
    formal_index = read_json(INDEX_PATH)
    if formal_index.get("historySnapshotAt") != inputs.get("historySnapshotAt"):
        raise ApplyPlanError("historySnapshotAt drifted after discovery")
    research = inputs.get("rareSourceResearch")
    if isinstance(research, dict) and research.get("status") == "available":
        if not RARE_SOURCE_RESEARCH_PATH.is_file() or sha256_file(RARE_SOURCE_RESEARCH_PATH) != research.get("sha256"):
            raise ApplyPlanError("rare source research drifted after discovery")
    coverage = inputs.get("sourceCoverageResearch")
    if isinstance(coverage, dict) and coverage.get("status") == "available":
        if (
            not SOURCE_COVERAGE_RESEARCH_PATH.is_file()
            or coverage.get("sha256") != SOURCE_COVERAGE_RESEARCH_SHA256
            or sha256_file(SOURCE_COVERAGE_RESEARCH_PATH) != coverage.get("sha256")
        ):
            raise ApplyPlanError("source coverage research drifted after discovery")
    try:
        validate_okx_exact_duplicate_binding(inputs, plan.get("policies", {}))
    except (OSError, ValueError) as error:
        raise ApplyPlanError(str(error)) from error
    ready = [action for action in plan.get("actions", []) if action.get("status") == "ready"]
    if not ready:
        raise ApplyPlanError("plan contains no ready actions")
    symbols: dict[str, Any] = {}
    created_files: list[str] = []
    public_history.mkdir(parents=True, exist_ok=False)
    try:
        staging_modes: dict[str, str] = {}
        for action in ready:
            base = str(action["baseSymbol"])
            frame = copy.deepcopy(action.get("frameTemplate"))
            if not isinstance(frame, dict):
                raise ApplyPlanError(f"ready action has no frame template: {base}")
            symbol_root = public_history / base
            symbol_root.mkdir(parents=True, exist_ok=False)
            history_path = symbol_root / "1m.json"
            if action.get("kind") == "create_1m":
                frame["count"] = 0
                frame.pop("start", None)
                frame.pop("end", None)
                history_path.write_text("[]", encoding="utf-8", newline="")
                staging_modes[base] = "empty-new-frame"
            elif action.get("kind") == "extend_1m_prefix":
                formal_frame = existing_1m_frame(formal_index, base)
                if not isinstance(formal_frame, dict):
                    raise ApplyPlanError(f"prefix action lost its formal 1m frame: {base}")
                file_value = formal_frame.get("file")
                formal_history = (
                    ROOT / "public" / str(file_value).lstrip("/")
                    if file_value
                    else ROOT / "public" / "data" / "history" / base / "1m.json"
                ).resolve()
                formal_history.relative_to((ROOT / "public" / "data" / "history").resolve())
                if not formal_history.is_file():
                    raise ApplyPlanError(f"prefix formal history is missing: {formal_history}")
                stats = _copy_history_within_frame_bounds(
                    formal_history, history_path, frame
                )
                frame["count"] = stats.count
                if stats.count:
                    frame["start"] = iso_ms(int(stats.first_time) * 1000)
                    frame["end"] = iso_ms(int(stats.last_time) * 1000)
                else:
                    frame.pop("start", None)
                    frame.pop("end", None)
                staging_modes[base] = "stream-clipped-existing-prefix-base"
            else:
                raise ApplyPlanError(f"unsupported bootstrap action kind: {action.get('kind')!r}")
            created_files.append(str(history_path.relative_to(staging_root)).replace("\\", "/"))
            symbols[base] = {
                "source": frame["source"],
                "marketSymbol": frame["marketSymbol"],
                "requestedStart": frame["requestedStart"],
                "requestedEnd": frame["requestedEnd"],
                "timeframes": {TIMEFRAME: frame},
            }
        if not symbols:
            raise ApplyPlanError("ready plan contains no stageable 1m actions")
        staging_index = {
            "generatedAt": datetime.now(timezone.utc).isoformat(),
            "historySnapshotAt": inputs["historySnapshotAt"],
            "timeframes": [TIMEFRAME],
            "symbols": symbols,
            "bootstrap": {
                "schemaVersion": PLAN_SCHEMA,
                "planPath": str(plan_path.resolve()),
                "planSha256": sha256_file(plan_path),
                "formalIndexSha256": inputs["indexSha256"],
                "tradesSha256": inputs["tradesSha256"],
                "isolated": True,
            },
        }
        write_json_atomic(staging_index_path, staging_index)
        manifest = {
            "schemaVersion": "full-history-bootstrap-staging-v1",
            "generatedAt": datetime.now(timezone.utc).isoformat(),
            "stagingRoot": str(staging_root),
            "indexPath": str(staging_index_path),
            "indexSha256": sha256_file(staging_index_path),
            "symbols": sorted(symbols),
            "stagedHistoryFiles": created_files,
            "stagingModes": staging_modes,
            "nextSteps": [
                "Use prefetch_binance_archives.build_jobs(staging_index, symbols=...) to cache official Binance monthly packages.",
                "Use prefetch_okx_archives.build_plan(staging_index, requested_symbols) to cache official OKX monthly packages.",
                "Run apply_cached_archives.run(root=staging_root, index_path=staging_index_path, report_path=<stage report>, journal_path=<stage journal>, symbols=...) offline.",
                "Fill archive edge/tail gaps with bounded API requests only; validate every event minute and frozen endpoint.",
                "Bind each completed staged 1m file into a copy of the discovery plan using stagedHistoryFile and stagedHistorySha256; then invoke --apply-plan explicitly.",
            ],
            "prohibited": [
                "Do not pass the formal public/data/history/index.json to a staging apply.",
                "Do not derive higher timeframes until the formal 1m apply and validation succeed.",
                "Do not use large historical API pagination when an official archive is available.",
            ],
        }
        write_json_atomic(manifest_path, manifest)
        return manifest
    except BaseException:
        if staging_root.exists():
            shutil.rmtree(staging_root)
        raise


def scan_staged_history(
    path: Path,
    required_minutes_ms: set[int],
    expected_start_ms: int,
    expected_endpoint_ms: int,
    documented_gaps: Sequence[dict[str, Any]] | None = None,
    *,
    reviewed_api_gaps: Sequence[dict[str, Any]] | None = None,
) -> HistoryScan:
    candidate = _absolute_lexical_path(path)
    workspace = _absolute_lexical_path(ROOT)
    try:
        inside_workspace = os.path.normcase(os.path.commonpath((
            os.path.normcase(str(candidate)), os.path.normcase(str(workspace))
        ))) == os.path.normcase(str(workspace))
    except ValueError:
        inside_workspace = False
    scan_root = ROOT if inside_workspace else candidate.parent
    try:
        scan_identity = _stable_identity_binding(
            path, scan_root, "staged history scan input"
        )
    except (OSError, ValueError) as error:
        raise ApplyPlanError(f"staged history is missing/unsafe: {path}") from error
    count = 0
    first: int | None = None
    last: int | None = None
    gaps = 0
    missing_minutes = 0
    actual_gaps: list[tuple[int, int]] = []
    seen: set[int] = set()
    for row in stream_merge.iter_json_array(path):
        if not isinstance(row, dict):
            raise ApplyPlanError(f"staged history row is not an object: {path}")
        validate_normalized_candle(row)
        timestamp = int(row["time"]) * 1000
        if last is not None:
            if timestamp <= last:
                raise ApplyPlanError(f"staged history is not strictly ordered: {path}")
            delta = timestamp - last
            if delta > INTERVAL_MS:
                gaps += 1
                missing_minutes += delta // INTERVAL_MS - 1
                actual_gaps.append((last + INTERVAL_MS, timestamp))
        if first is None:
            first = timestamp
        last = timestamp
        if timestamp in required_minutes_ms:
            seen.add(timestamp)
        count += 1
    if not count or first is None or last is None:
        raise ApplyPlanError(f"staged history is empty: {path}")
    if first != expected_start_ms:
        raise ApplyPlanError(
            f"staged first candle mismatch: {path}: {iso_ms(first)} != {iso_ms(expected_start_ms)}"
        )
    if last != expected_endpoint_ms:
        raise ApplyPlanError(
            f"staged endpoint mismatch: {path}: {iso_ms(last)} != {iso_ms(expected_endpoint_ms)}"
        )
    missing_events = required_minutes_ms - seen
    if missing_events:
        raise ApplyPlanError(
            f"staged history misses {len(missing_events)} trade event minutes: {path}"
        )
    expected_gaps: list[tuple[int, int]] = []
    for gap in documented_gaps or []:
        start = parse_iso_ms(gap.get("start")) if isinstance(gap, dict) else None
        end = parse_iso_ms(gap.get("end")) if isinstance(gap, dict) else None
        if (
            start is None
            or end is None
            or end <= start
            or start % INTERVAL_MS
            or end % INTERVAL_MS
        ):
            raise ApplyPlanError(f"invalid documented source gap: {path}: {gap!r}")
        expected_gaps.append((start, end))
    if len(expected_gaps) != len(set(expected_gaps)):
        raise ApplyPlanError(f"duplicate documented source gaps: {path}")
    expected_gaps.sort()
    for left, right in zip(expected_gaps, expected_gaps[1:]):
        if right[0] < left[1]:
            raise ApplyPlanError(f"overlapping documented source gaps: {path}")
    # A reviewed/API residual may be split at a request-page boundary even
    # when the staged bytes contain no candle at that boundary.  Preserve the
    # exact per-job documented/reviewed ranges above, but compare coverage
    # after coalescing adjacent half-open ranges so a page split cannot make a
    # semantically identical gap fail closed.
    def _coalesce_adjacent(ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
        merged: list[tuple[int, int]] = []
        for start, end in sorted(ranges):
            if merged and start <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(merged[-1][1], end))
            else:
                merged.append((start, end))
        return merged

    if _coalesce_adjacent(actual_gaps) != _coalesce_adjacent(expected_gaps):
        expected_text = [(iso_ms(start), iso_ms(end)) for start, end in expected_gaps]
        actual_text = [(iso_ms(start), iso_ms(end)) for start, end in actual_gaps]
        raise ApplyPlanError(
            f"staged history gap contract mismatch: {path}: "
            f"expected={expected_text}, actual={actual_text}"
        )
    reviewed_bounds: list[tuple[int, int]] = []
    reviewed_ids: list[str] = []
    for gap in reviewed_api_gaps or []:
        start = parse_iso_ms(gap.get("start")) if isinstance(gap, dict) else None
        end = parse_iso_ms(gap.get("end")) if isinstance(gap, dict) else None
        gap_id = str(gap.get("id") or "") if isinstance(gap, dict) else ""
        if (
            start is None
            or end is None
            or not gap_id
            or (start, end) not in expected_gaps
            or gap_id in reviewed_ids
        ):
            raise ApplyPlanError(f"reviewed API gap is not an exact documented residual: {path}")
        reviewed_bounds.append((start, end))
        reviewed_ids.append(gap_id)
    if len(reviewed_bounds) != len(set(reviewed_bounds)):
        raise ApplyPlanError(f"duplicate reviewed API residual gap: {path}")
    gap_contract_sha = sha256_json(list(documented_gaps or []))
    try:
        scanned_binding = _stable_hash_file(
            path, scan_root, "staged history scan input"
        )
    except (OSError, ValueError) as error:
        raise ApplyPlanError(f"staged history changed during scan: {path}") from error
    if scanned_binding.identity != scan_identity.identity:
        raise ApplyPlanError(f"staged history changed during scan: {path}")
    return HistoryScan(
        count=count,
        first_time=first,
        last_time=last,
        gaps=gaps,
        missing_minutes=missing_minutes,
        sha256=scanned_binding.sha256,
        byte_length=scanned_binding.byte_length,
        required_events_seen=frozenset(seen),
        documented_gap_contract_sha256=gap_contract_sha,
        reviewed_api_gap_ids=tuple(reviewed_ids),
    )


def _ensure_no_reparse_in_existing_path(path: Path, root: Path, label: str) -> Path:
    path = _lexically_confined_path(path, root, label)
    boundary = _component_security_root(root)
    cursor = boundary
    components = [boundary]
    for part in path.relative_to(boundary).parts:
        cursor = cursor / part
        components.append(cursor)
    for component in components:
        try:
            metadata = os.lstat(component)
        except FileNotFoundError:
            break
        if _is_reparse_or_symlink(component, metadata):
            raise ValueError(f"{label} traverses a symlink/reparse point: {component}")
    return path


def _write_json_temp(
    destination: Path,
    value: Any,
    *,
    temp_root: Path | None = None,
    tag: str | None = None,
) -> Path:
    directory = temp_root or destination.parent
    _ensure_no_reparse_in_existing_path(directory, ROOT, "bootstrap private temp root")
    directory.mkdir(parents=True, exist_ok=True)
    _ensure_no_reparse_in_existing_path(directory, ROOT, "bootstrap private temp root")
    descriptor, name = tempfile.mkstemp(
        dir=directory,
        prefix=f".{tag or destination.name}.",
        suffix=".bootstrap.tmp",
    )
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            json.dump(value, handle, ensure_ascii=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        return temporary
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _copy_to_temp(
    source: Path,
    destination: Path,
    *,
    temp_root: Path | None = None,
    source_root: Path | None = None,
    expected_sha256: str | None = None,
    expected_bytes: int | None = None,
    tag: str | None = None,
) -> Path:
    """Create an inode-independent private copy from one pinned descriptor."""

    directory = temp_root or destination.parent
    _ensure_no_reparse_in_existing_path(directory, ROOT, "bootstrap private temp root")
    directory.mkdir(parents=True, exist_ok=True)
    _ensure_no_reparse_in_existing_path(directory, ROOT, "bootstrap private temp root")
    descriptor, name = tempfile.mkstemp(
        dir=directory,
        prefix=f".{tag or destination.name}.",
        suffix=".bootstrap.tmp",
    )
    temporary = Path(name)
    try:
        digest = hashlib.sha256()
        byte_length = 0
        with (
            _stable_open_regular(
                source,
                source_root or ROOT,
                f"bootstrap copy source {source.name}",
            ) as (source_handle, source_path, source_identity),
            os.fdopen(descriptor, "wb", closefd=True) as destination_handle,
        ):
            while True:
                chunk = source_handle.read(1024 * 1024)
                if not chunk:
                    break
                destination_handle.write(chunk)
                digest.update(chunk)
                byte_length += len(chunk)
            destination_handle.flush()
            os.fsync(destination_handle.fileno())
        actual_sha = digest.hexdigest()
        if expected_sha256 is not None and actual_sha != _require_sha256(
            expected_sha256, "bootstrap copy source SHA-256"
        ):
            raise ValueError("bootstrap copy source SHA-256 drifted")
        if expected_bytes is not None and byte_length != int(expected_bytes):
            raise ValueError("bootstrap copy source byte length drifted")
        copied = _stable_hash_file(
            temporary,
            ROOT,
            f"bootstrap private copy {temporary.name}",
            expected_sha256=actual_sha,
            expected_bytes=byte_length,
        )
        source_metadata = os.lstat(source_path)
        copied_metadata = os.lstat(copied.path)
        if os.path.samestat(source_metadata, copied_metadata):
            raise ValueError("bootstrap private copy must not be a hard link")
        return temporary
    except BaseException:
        try:
            os.close(descriptor)
        except OSError:
            pass
        temporary.unlink(missing_ok=True)
        raise


def _backup(
    destination: Path,
    private_root: Path,
    *,
    ordinal: int,
) -> tuple[Path | None, bool, StableFileBinding | None]:
    destination = _ensure_no_reparse_in_existing_path(
        destination, ROOT, "bootstrap rollback destination"
    )
    try:
        os.lstat(destination)
    except FileNotFoundError:
        return None, False, None
    backup = _copy_to_temp(
        destination,
        destination,
        temp_root=private_root,
        source_root=ROOT,
        tag=f"backup-{ordinal:04d}",
    )
    binding = _stable_hash_file(backup, ROOT, f"bootstrap rollback backup {ordinal}")
    return backup, True, binding


_SAFE_BASE_RE = re.compile(r"^[A-Z0-9][A-Z0-9._-]{0,63}$")
_TRANSACTION_PERMISSION_KEYS = {
    "schemaVersion", "transactionId", "plan", "formalIndexBefore",
    "reportPath", "historyDestinations", "apiRepairContractSha256",
    "privateRoot",
}
_TRANSACTION_FILE_KEYS = {
    "destination", "temporary", "backup", "existed",
    "beforeSha256", "beforeBytes", "stagedSha256", "stagedBytes",
    "backupSha256", "backupBytes",
}


def _ready_history_destinations(plan: dict[str, Any]) -> list[Path]:
    actions = plan.get("actions")
    if not isinstance(actions, list):
        raise ApplyPlanError("bootstrap plan actions are malformed")
    destinations: list[Path] = []
    seen: set[str] = set()
    for action in actions:
        if not isinstance(action, dict) or action.get("status") != "ready":
            continue
        base = str(action.get("baseSymbol") or "")
        if not _SAFE_BASE_RE.fullmatch(base) or base in seen:
            raise ApplyPlanError(f"unsafe/duplicate bootstrap base symbol: {base!r}")
        seen.add(base)
        destination = _lexically_confined_path(
            ROOT / "public" / "data" / "history" / base / "1m.json",
            ROOT / "public" / "data" / "history",
            f"bootstrap history destination {base}",
        )
        destinations.append(destination)
    if not destinations:
        raise ApplyPlanError("plan contains no ready bootstrap destinations")
    return destinations


def _safe_report_destination(path: Path) -> Path:
    reports_root = ROOT / "validation" / "reports"
    destination = _lexically_confined_path(path, reports_root, "bootstrap apply report")
    if destination == _absolute_lexical_path(JOURNAL_PATH):
        raise ApplyPlanError("bootstrap report must not alias its transaction journal")
    return destination


def _build_apply_permission(
    plan: dict[str, Any],
    plan_binding: StableFileBinding,
    index_binding: StableFileBinding,
    report_path: Path,
    api_context: dict[str, Any] | None,
    journal_path: Path,
) -> dict[str, Any]:
    report_destination = _safe_report_destination(report_path)
    histories = _ready_history_destinations(plan)
    index_path = _lexically_confined_path(INDEX_PATH, ROOT, "formal history index")
    if index_binding.path != index_path:
        raise ApplyPlanError("formal index identity differs from its permission binding")
    destinations = [*histories, index_path, report_destination]
    if len(destinations) != len(set(destinations)):
        raise ApplyPlanError("bootstrap publish destinations overlap")
    journal = _lexically_confined_path(
        journal_path, ROOT / "validation" / "reports", "bootstrap transaction journal"
    )
    _ensure_no_reparse_in_existing_path(
        journal.parent, ROOT, "bootstrap transaction journal parent"
    )
    seed = {
        "schemaVersion": "full-history-bootstrap-permission-v1",
        "plan": {
            "path": str(plan_binding.path),
            "sha256": plan_binding.sha256,
            "bytes": plan_binding.byte_length,
        },
        "formalIndexBefore": {
            "path": str(index_path),
            "sha256": index_binding.sha256,
            "bytes": index_binding.byte_length,
        },
        "reportPath": str(report_destination),
        "historyDestinations": [str(item) for item in histories],
        "apiRepairContractSha256": (
            api_context.get("contractSha256") if api_context is not None else None
        ),
    }
    transaction_id = sha256_json(seed)
    private_root = journal.parent / ".full-history-bootstrap-publish" / transaction_id
    return {
        **seed,
        "transactionId": transaction_id,
        "privateRoot": str(private_root),
    }


def _validate_apply_permission(
    permission: Any,
    journal_path: Path,
) -> tuple[dict[str, Any], list[Path], Path]:
    if not isinstance(permission, dict) or set(permission) != _TRANSACTION_PERMISSION_KEYS:
        raise ApplyPlanError("bootstrap transaction permission shape drifted")
    transaction_id = _require_sha256(
        permission.get("transactionId"), "bootstrap transaction id"
    )
    seed = {
        key: copy.deepcopy(permission[key])
        for key in (
            "schemaVersion", "plan", "formalIndexBefore", "reportPath",
            "historyDestinations", "apiRepairContractSha256",
        )
    }
    if (
        seed["schemaVersion"] != "full-history-bootstrap-permission-v1"
        or sha256_json(seed) != transaction_id
    ):
        raise ApplyPlanError("bootstrap transaction permission digest drifted")
    plan_evidence = permission.get("plan")
    index_evidence = permission.get("formalIndexBefore")
    if not isinstance(plan_evidence, dict) or set(plan_evidence) != {"path", "sha256", "bytes"}:
        raise ApplyPlanError("bootstrap transaction plan permission drifted")
    if not isinstance(index_evidence, dict) or set(index_evidence) != {"path", "sha256", "bytes"}:
        raise ApplyPlanError("bootstrap transaction index permission drifted")
    plan_snapshot = _stable_read_json(
        Path(str(plan_evidence["path"])),
        ROOT,
        "bootstrap transaction authorized plan",
        expected_sha256=plan_evidence["sha256"],
        expected_bytes=plan_evidence["bytes"],
    )
    if not isinstance(plan_snapshot.value, dict) or plan_snapshot.value.get("schemaVersion") != PLAN_SCHEMA:
        raise ApplyPlanError("bootstrap transaction authorized plan is invalid")
    api_evidence = plan_snapshot.value.get("apiRepairEvidence")
    expected_contract_sha: str | None = None
    if api_evidence is not None:
        if not isinstance(api_evidence, dict):
            raise ApplyPlanError("bootstrap transaction v8 evidence is malformed")
        repair_plan, _repair_path, _repair_sha = _read_v8_bound_json(
            api_evidence.get("repairPlanPath"),
            api_evidence.get("repairPlanSha256"),
            "bootstrap transaction v8 repair plan",
        )
        contract = repair_plan.get("contract")
        if not isinstance(contract, dict):
            raise ApplyPlanError("bootstrap transaction v8 contract is malformed")
        expected_contract_sha = sha256_json(contract)
    if permission.get("apiRepairContractSha256") != expected_contract_sha:
        raise ApplyPlanError("bootstrap transaction v8 authority drifted")
    histories = _ready_history_destinations(plan_snapshot.value)
    if permission.get("historyDestinations") != [str(item) for item in histories]:
        raise ApplyPlanError("bootstrap transaction history permission drifted")
    report = _safe_report_destination(Path(str(permission.get("reportPath") or "")))
    index_path = _lexically_confined_path(INDEX_PATH, ROOT, "formal history index")
    if (
        Path(str(index_evidence.get("path") or "")) != index_path
        or _require_sha256(index_evidence.get("sha256"), "formal index before SHA-256")
        != str(plan_snapshot.value.get("inputs", {}).get("indexSha256") or "").lower()
        or int(index_evidence.get("bytes", -1)) < 0
    ):
        raise ApplyPlanError("bootstrap transaction formal-index authority drifted")
    journal = _lexically_confined_path(
        journal_path, ROOT / "validation" / "reports", "bootstrap transaction journal"
    )
    expected_private = journal.parent / ".full-history-bootstrap-publish" / transaction_id
    _ensure_no_reparse_in_existing_path(
        journal.parent, ROOT, "bootstrap transaction journal parent"
    )
    private_root = _lexically_confined_path(
        Path(str(permission.get("privateRoot") or "")),
        journal.parent / ".full-history-bootstrap-publish",
        "bootstrap transaction private root",
    )
    if private_root != expected_private:
        raise ApplyPlanError("bootstrap transaction private-root authority drifted")
    return plan_snapshot.value, [*histories, index_path, report], private_root


def _optional_stable_binding(
    path: Path,
    label: str,
    sha: Any,
    byte_length: Any,
) -> StableFileBinding | None:
    try:
        os.lstat(path)
    except FileNotFoundError:
        return None
    return _stable_hash_file(
        path,
        ROOT,
        label,
        expected_sha256=sha,
        expected_bytes=byte_length,
    )


def _validate_transaction_files(
    files: Any,
    expected_destinations: Sequence[Path],
    private_root: Path,
) -> list[dict[str, Any]]:
    if not isinstance(files, list) or len(files) != len(expected_destinations):
        raise ApplyPlanError("invalid bootstrap transaction file set")
    checked: list[dict[str, Any]] = []
    for ordinal, (item, expected_destination) in enumerate(zip(files, expected_destinations)):
        if not isinstance(item, dict) or set(item) != _TRANSACTION_FILE_KEYS:
            raise ApplyPlanError("bootstrap transaction file binding shape drifted")
        destination = _lexically_confined_path(
            Path(str(item.get("destination") or "")), ROOT,
            f"bootstrap transaction destination {ordinal}",
        )
        temporary = _lexically_confined_path(
            Path(str(item.get("temporary") or "")), private_root,
            f"bootstrap transaction temporary {ordinal}",
        )
        backup_value = item.get("backup")
        backup = (
            _lexically_confined_path(
                Path(str(backup_value)), private_root,
                f"bootstrap transaction backup {ordinal}",
            )
            if backup_value is not None
            else None
        )
        existed = item.get("existed") is True
        if destination != expected_destination:
            raise ApplyPlanError("bootstrap transaction destination set drifted")
        staged_sha = _require_sha256(item.get("stagedSha256"), "staged file SHA-256")
        staged_bytes = int(item.get("stagedBytes", -1))
        if staged_bytes < 0:
            raise ApplyPlanError("bootstrap staged byte length drifted")
        if existed:
            before_sha = _require_sha256(item.get("beforeSha256"), "before file SHA-256")
            backup_sha = _require_sha256(item.get("backupSha256"), "backup file SHA-256")
            before_bytes = int(item.get("beforeBytes", -1))
            backup_bytes = int(item.get("backupBytes", -1))
            if (
                backup is None or before_sha != backup_sha
                or before_bytes < 0 or backup_bytes != before_bytes
            ):
                raise ApplyPlanError("bootstrap rollback binding drifted")
        else:
            before_sha = backup_sha = None
            before_bytes = backup_bytes = None
            if any(item.get(key) is not None for key in (
                "beforeSha256", "beforeBytes", "backup", "backupSha256", "backupBytes"
            )):
                raise ApplyPlanError("absent bootstrap destination has rollback evidence")
        checked.append({
            **item,
            "destinationPath": destination,
            "temporaryPath": temporary,
            "backupPath": backup,
            "stagedSha256": staged_sha,
            "stagedBytes": staged_bytes,
            "beforeSha256": before_sha,
            "beforeBytes": before_bytes,
        })
    return checked


def _binding_matches(path: Path, sha: str, byte_length: int, label: str) -> bool:
    try:
        binding = _optional_stable_binding(path, label, sha, byte_length)
    except ValueError:
        return False
    return binding is not None


def _cleanup_transaction_artifacts(
    rows: Sequence[dict[str, Any]], private_root: Path, journal_path: Path
) -> None:
    for item in rows:
        item["temporaryPath"].unlink(missing_ok=True)
        backup = item["backupPath"]
        if backup is not None:
            backup.unlink(missing_ok=True)
    journal_path.unlink(missing_ok=True)
    try:
        private_root.rmdir()
    except FileNotFoundError:
        pass
    except OSError:
        # Only bound files are deleted; an unexpected occupant is never swept.
        pass
    try:
        private_root.parent.rmdir()
    except (FileNotFoundError, OSError):
        pass


def recover_apply_transaction(journal_path: Path | None = None) -> None:
    journal_path = journal_path or JOURNAL_PATH
    try:
        os.lstat(journal_path)
    except FileNotFoundError:
        return
    try:
        snapshot = _stable_read_json(
            journal_path, ROOT, "bootstrap transaction journal"
        )
        journal = snapshot.value
        if (
            not isinstance(journal, dict)
            or set(journal) != {"schemaVersion", "status", "permission", "files"}
            or journal.get("schemaVersion") != APPLY_TRANSACTION_SCHEMA
            or journal.get("status") not in {
                "prepared", "rolled-back-cleanup", "committed-cleanup"
            }
        ):
            raise ApplyPlanError(f"invalid bootstrap transaction journal: {journal_path}")
        _plan, expected_destinations, private_root = _validate_apply_permission(
            journal.get("permission"), journal_path
        )
        rows = _validate_transaction_files(
            journal.get("files"), expected_destinations, private_root
        )
        status = str(journal["status"])
        if status == "prepared":
            for item in rows:
                destination = item["destinationPath"]
                if item["existed"]:
                    already_restored = _binding_matches(
                        destination, item["beforeSha256"], item["beforeBytes"],
                        "bootstrap already-restored destination",
                    )
                    if not already_restored:
                        if not _binding_matches(
                            destination, item["stagedSha256"], item["stagedBytes"],
                            "bootstrap prepared destination",
                        ):
                            raise ApplyPlanError(
                                f"bootstrap rollback destination has unknown bytes: {destination}"
                            )
                        backup = item["backupPath"]
                        if backup is None or not _binding_matches(
                            backup, item["beforeSha256"], item["beforeBytes"],
                            "bootstrap rollback backup",
                        ):
                            raise ApplyPlanError(
                                f"bootstrap rollback backup is missing: {destination}"
                            )
                        _ensure_no_reparse_in_existing_path(
                            destination.parent, ROOT, "bootstrap rollback parent"
                        )
                        os.replace(backup, destination)
                else:
                    try:
                        os.lstat(destination)
                    except FileNotFoundError:
                        pass
                    else:
                        if not _binding_matches(
                            destination, item["stagedSha256"], item["stagedBytes"],
                            "bootstrap created destination",
                        ):
                            raise ApplyPlanError(
                                f"bootstrap rollback refuses unknown created file: {destination}"
                            )
                        destination.unlink()
            for item in rows:
                destination = item["destinationPath"]
                if item["existed"]:
                    if not _binding_matches(
                        destination, item["beforeSha256"], item["beforeBytes"],
                        "bootstrap restored destination",
                    ):
                        raise ApplyPlanError(f"bootstrap rollback verification failed: {destination}")
                else:
                    try:
                        os.lstat(destination)
                    except FileNotFoundError:
                        pass
                    else:
                        raise ApplyPlanError(f"bootstrap rollback left a created file: {destination}")
            journal = {**journal, "status": "rolled-back-cleanup"}
            write_json_atomic(journal_path, journal)
            status = "rolled-back-cleanup"
        if status == "committed-cleanup":
            for item in rows:
                if not _binding_matches(
                    item["destinationPath"], item["stagedSha256"], item["stagedBytes"],
                    "bootstrap committed destination",
                ):
                    raise ApplyPlanError(
                        f"bootstrap committed destination drifted: {item['destinationPath']}"
                    )
        elif status == "rolled-back-cleanup":
            for item in rows:
                destination = item["destinationPath"]
                if item["existed"]:
                    if not _binding_matches(
                        destination, item["beforeSha256"], item["beforeBytes"],
                        "bootstrap rolled-back destination",
                    ):
                        raise ApplyPlanError(
                            f"bootstrap rolled-back destination drifted: {destination}"
                        )
                else:
                    try:
                        os.lstat(destination)
                    except FileNotFoundError:
                        pass
                    else:
                        raise ApplyPlanError(
                            f"bootstrap rolled-back created destination reappeared: {destination}"
                        )
        _cleanup_transaction_artifacts(rows, private_root, journal_path)
    except ApplyPlanError:
        raise
    except (OSError, TypeError, ValueError) as error:
        raise ApplyPlanError(f"invalid bootstrap transaction journal: {journal_path}") from error


def commit_apply_files(
    replacements: Sequence[tuple[Path, Path]],
    journal_path: Path | None = None,
    *,
    permission: dict[str, Any] | None = None,
    staged_authority: Sequence[dict[str, Any]] | None = None,
) -> None:
    journal_path = journal_path or JOURNAL_PATH
    if permission is None:
        raise ApplyPlanError("bootstrap commit requires an explicit publish permission")
    _plan, expected_destinations, private_root = _validate_apply_permission(
        permission, journal_path
    )
    normalized_replacements = [
        (
            _lexically_confined_path(destination, ROOT, "bootstrap commit destination"),
            _lexically_confined_path(temporary, private_root, "bootstrap commit temporary"),
        )
        for destination, temporary in replacements
    ]
    if [item[0] for item in normalized_replacements] != expected_destinations:
        raise ApplyPlanError("bootstrap commit replacement set exceeds its permission")
    if not isinstance(staged_authority, Sequence) or len(staged_authority) != len(
        normalized_replacements
    ):
        raise ApplyPlanError("bootstrap commit lost its staged-file authority")
    staged_bindings: list[StableFileBinding] = []
    for ordinal, ((destination, temporary), authority) in enumerate(zip(
        normalized_replacements, staged_authority
    )):
        if not isinstance(authority, dict) or set(authority) != {
            "destination", "temporary", "sha256", "bytes"
        }:
            raise ApplyPlanError("bootstrap staged-file authority shape drifted")
        if (
            authority.get("destination") != str(destination)
            or authority.get("temporary") != str(temporary)
        ):
            raise ApplyPlanError("bootstrap staged-file authority path drifted")
        staged_bindings.append(_stable_hash_file(
            temporary,
            ROOT,
            f"bootstrap staged transaction file {ordinal}",
            expected_sha256=authority.get("sha256"),
            expected_bytes=authority.get("bytes"),
        ))
    backups: list[tuple[Path | None, bool, StableFileBinding | None]] = []
    journal_written = False
    rows: list[dict[str, Any]] = []
    try:
        for ordinal, (destination, _temporary) in enumerate(normalized_replacements):
            backups.append(_backup(destination, private_root, ordinal=ordinal))
        for (destination, temporary), staged, (backup, existed, before) in zip(
            normalized_replacements, staged_bindings, backups
        ):
            rows.append({
                "destination": str(destination),
                "temporary": str(temporary),
                "backup": str(backup) if backup is not None else None,
                "existed": existed,
                "beforeSha256": before.sha256 if before is not None else None,
                "beforeBytes": before.byte_length if before is not None else None,
                "stagedSha256": staged.sha256,
                "stagedBytes": staged.byte_length,
                "backupSha256": before.sha256 if before is not None else None,
                "backupBytes": before.byte_length if before is not None else None,
            })
        index_before = permission["formalIndexBefore"]
        index_row = rows[-2]
        if (
            index_row["beforeSha256"] != index_before["sha256"]
            or index_row["beforeBytes"] != int(index_before["bytes"])
        ):
            raise ApplyPlanError("formal index drifted before bootstrap commit")
        checked = _validate_transaction_files(rows, expected_destinations, private_root)
        for item in checked:
            if item["existed"]:
                if not _binding_matches(
                    item["destinationPath"], item["beforeSha256"], item["beforeBytes"],
                    "bootstrap precommit destination",
                ):
                    raise ApplyPlanError(
                        f"bootstrap destination drifted before journal: {item['destinationPath']}"
                    )
            else:
                try:
                    os.lstat(item["destinationPath"])
                except FileNotFoundError:
                    pass
                else:
                    raise ApplyPlanError(
                        f"bootstrap destination appeared before journal: {item['destinationPath']}"
                    )
            _stable_hash_file(
                item["temporaryPath"], ROOT, "bootstrap precommit private file",
                expected_sha256=item["stagedSha256"],
                expected_bytes=item["stagedBytes"],
            )
        journal = {
            "schemaVersion": APPLY_TRANSACTION_SCHEMA,
            "status": "prepared",
            "permission": copy.deepcopy(permission),
            "files": rows,
        }
        write_json_atomic(journal_path, journal)
        journal_written = True
        for item in checked:
            _stable_hash_file(
                item["temporaryPath"], ROOT, "bootstrap commit private file",
                expected_sha256=item["stagedSha256"],
                expected_bytes=item["stagedBytes"],
            )
            _ensure_no_reparse_in_existing_path(
                item["destinationPath"].parent, ROOT, "bootstrap commit parent"
            )
            item["destinationPath"].parent.mkdir(parents=True, exist_ok=True)
            _ensure_no_reparse_in_existing_path(
                item["destinationPath"].parent, ROOT, "bootstrap commit parent"
            )
            os.replace(item["temporaryPath"], item["destinationPath"])
        for item in checked:
            if not _binding_matches(
                item["destinationPath"], item["stagedSha256"], item["stagedBytes"],
                "bootstrap committed destination",
            ):
                raise ApplyPlanError(
                    f"bootstrap committed destination verification failed: {item['destinationPath']}"
                )
        journal = {**journal, "status": "committed-cleanup"}
        write_json_atomic(journal_path, journal)
        _cleanup_transaction_artifacts(checked, private_root, journal_path)
    except BaseException:
        if journal_written:
            recover_apply_transaction(journal_path)
        else:
            for backup, _existed, _binding in backups:
                if backup is not None:
                    backup.unlink(missing_ok=True)
        raise


def _try_adopt_completed_publish(
    plan_snapshot: StableJsonBinding,
    report_path: Path,
) -> dict[str, Any] | None:
    """Return a prior exact commit after a crash before orchestrator adoption.

    The apply report is committed in the same rollback transaction as every
    history file and the formal index.  Therefore a descriptor-stable report
    plus exact current output bytes is a durable checkpoint; no staging or API
    artifact needs to remain available merely to adopt an already-finished
    formal publish.
    """

    report_destination = _safe_report_destination(report_path)
    try:
        os.lstat(report_destination)
    except FileNotFoundError:
        return None
    try:
        report_snapshot = _stable_read_json(
            report_destination, ROOT, "bootstrap committed publish report"
        )
    except (OSError, ValueError) as error:
        raise ApplyPlanError("existing bootstrap publish report is unsafe") from error
    report = report_snapshot.value
    if not isinstance(report, dict):
        return None
    if (
        report.get("schemaVersion") != APPLY_REPORT_SCHEMA
        or report.get("status") != "complete"
        or report.get("planSha256") != plan_snapshot.file.sha256
    ):
        return None
    commit = report.get("publishCommit")
    expected_commit_keys = {
        "schemaVersion", "status", "transactionId", "plan",
        "formalIndexBefore", "formalIndexAfter", "reportPath",
        "publishedHistoryFiles", "apiRepairContractSha256", "adoption",
    }
    if not isinstance(commit, dict) or set(commit) != expected_commit_keys:
        raise ApplyPlanError("matching bootstrap report has no exact publishCommit")
    if (
        commit.get("schemaVersion") != APPLY_PUBLISH_RECEIPT_SCHEMA
        or commit.get("status") != "committed"
        or commit.get("reportPath") != str(report_destination)
        or commit.get("plan") != {
            "path": str(plan_snapshot.file.path),
            "sha256": plan_snapshot.file.sha256,
            "bytes": plan_snapshot.file.byte_length,
        }
        or report.get("planPath") != str(plan_snapshot.file.path)
    ):
        raise ApplyPlanError("bootstrap publishCommit authority drifted")
    histories = commit.get("publishedHistoryFiles")
    if not isinstance(histories, list):
        raise ApplyPlanError("bootstrap publishCommit history set is malformed")
    expected_history_paths = _ready_history_destinations(plan_snapshot.value)
    declared_history_paths: list[Path] = []
    seen_bases: set[str] = set()
    for item in histories:
        if not isinstance(item, dict) or set(item) != {
            "baseSymbol", "path", "sha256", "bytes"
        }:
            raise ApplyPlanError("bootstrap publishCommit history binding is malformed")
        base = str(item.get("baseSymbol") or "")
        if base in seen_bases:
            raise ApplyPlanError("bootstrap publishCommit history base is duplicated")
        seen_bases.add(base)
        path = _lexically_confined_path(
            Path(str(item.get("path") or "")),
            ROOT / "public" / "data" / "history",
            f"bootstrap adopted history {base}",
        )
        declared_history_paths.append(path)
        _stable_hash_file(
            path,
            ROOT,
            f"bootstrap adopted history {base}",
            expected_sha256=item.get("sha256"),
            expected_bytes=item.get("bytes"),
        )
    if declared_history_paths != expected_history_paths:
        raise ApplyPlanError("bootstrap publishCommit history destination set drifted")
    before = commit.get("formalIndexBefore")
    after = commit.get("formalIndexAfter")
    if (
        not isinstance(before, dict)
        or set(before) != {"path", "sha256", "bytes"}
        or not isinstance(after, dict)
        or set(after) != {"path", "sha256", "bytes"}
        or before.get("path") != str(_absolute_lexical_path(INDEX_PATH))
        or before.get("sha256")
        != str(plan_snapshot.value.get("inputs", {}).get("indexSha256") or "")
        or after.get("path") != str(_absolute_lexical_path(INDEX_PATH))
    ):
        raise ApplyPlanError("bootstrap publishCommit formal-index authority drifted")
    index_snapshot = _stable_read_json(
        INDEX_PATH,
        ROOT,
        "bootstrap adopted formal index",
        expected_sha256=after.get("sha256"),
        expected_bytes=after.get("bytes"),
    )
    if not isinstance(index_snapshot.value, dict):
        raise ApplyPlanError("bootstrap adopted formal index is malformed")
    seed = {
        "schemaVersion": "full-history-bootstrap-permission-v1",
        "plan": copy.deepcopy(commit["plan"]),
        "formalIndexBefore": copy.deepcopy(before),
        "reportPath": str(report_destination),
        "historyDestinations": [str(item) for item in expected_history_paths],
        "apiRepairContractSha256": commit.get("apiRepairContractSha256"),
    }
    if commit.get("transactionId") != sha256_json(seed):
        raise ApplyPlanError("bootstrap publishCommit transaction authority drifted")
    expected_api_contract = (
        report.get("apiRepairEvidence", {}).get("contractSha256")
        if isinstance(report.get("apiRepairEvidence"), dict)
        else None
    )
    if commit.get("apiRepairContractSha256") != expected_api_contract:
        raise ApplyPlanError("bootstrap publishCommit API authority drifted")
    for item in histories:
        frame = (
            index_snapshot.value.get("symbols", {})
            .get(item["baseSymbol"], {})
            .get("timeframes", {})
            .get(TIMEFRAME)
        )
        if not isinstance(frame, dict) or (
            frame.get("bootstrapApply", {}).get("transactionId")
            != commit.get("transactionId")
            or frame.get("bootstrapApply", {}).get("publishReceiptPath")
            != str(report_destination)
        ):
            raise ApplyPlanError("bootstrap publishCommit/formal frame binding drifted")
    return copy.deepcopy(report)


def apply_plan(
    plan_path: Path,
    report_path: Path,
    *,
    expected_plan_sha256: str | None = None,
) -> dict[str, Any]:
    """Publish fully built staged 1m files only after every fail-closed gate."""
    recover_apply_transaction()
    try:
        plan_snapshot = _stable_read_json(
            plan_path, ROOT, "bootstrap bound publish plan"
        )
    except (OSError, ValueError) as error:
        raise ApplyPlanError(f"bootstrap publish plan is unreadable: {error}") from error
    plan = plan_snapshot.value
    if expected_plan_sha256 is not None:
        normalized_expected = str(expected_plan_sha256).strip().lower()
        if (
            len(normalized_expected) != 64
            or any(character not in "0123456789abcdef" for character in normalized_expected)
            or plan_snapshot.file.sha256 != normalized_expected
        ):
            raise ApplyPlanError(
                "bootstrap publish plan bytes differ from the explicitly authorized SHA-256"
            )
    if not isinstance(plan, dict):
        raise ApplyPlanError("bootstrap publish plan is not a JSON object")
    if plan.get("schemaVersion") != PLAN_SCHEMA:
        raise ApplyPlanError("unsupported bootstrap plan schema")
    adopted = _try_adopt_completed_publish(plan_snapshot, report_path)
    if adopted is not None:
        return adopted
    inputs = plan.get("inputs", {})
    stable_inputs: list[StableFileBinding] = [plan_snapshot.file]
    try:
        trades_binding = _stable_hash_file(
            TRADES_PATH,
            ROOT,
            "formal trades input",
            expected_sha256=inputs.get("tradesSha256"),
        )
    except (OSError, ValueError) as error:
        raise ApplyPlanError("trades-all input drifted after discovery") from error
    stable_inputs.append(trades_binding)
    if trades_binding.sha256 != inputs.get("tradesSha256"):
        raise ApplyPlanError("trades-all input drifted after discovery")
    try:
        index_snapshot = _stable_read_json(
            INDEX_PATH,
            ROOT,
            "formal history index",
            expected_sha256=inputs.get("indexSha256"),
        )
    except (OSError, ValueError) as error:
        raise ApplyPlanError("formal history index drifted after discovery") from error
    stable_inputs.append(index_snapshot.file)
    if index_snapshot.file.sha256 != inputs.get("indexSha256"):
        raise ApplyPlanError("formal history index drifted after discovery")
    index = index_snapshot.value
    if not isinstance(index, dict):
        raise ApplyPlanError("formal history index is not a JSON object")
    if index.get("historySnapshotAt") != inputs.get("historySnapshotAt"):
        raise ApplyPlanError("historySnapshotAt drifted after discovery")
    research = inputs.get("rareSourceResearch")
    if isinstance(research, dict) and research.get("status") == "available":
        try:
            rare_binding = _stable_hash_file(
                RARE_SOURCE_RESEARCH_PATH,
                ROOT,
                "rare source research input",
                expected_sha256=research.get("sha256"),
            )
        except (OSError, ValueError) as error:
            raise ApplyPlanError("rare source research drifted after discovery") from error
        stable_inputs.append(rare_binding)
        if rare_binding.sha256 != research.get("sha256"):
            raise ApplyPlanError("rare source research drifted after discovery")
    coverage = inputs.get("sourceCoverageResearch")
    if isinstance(coverage, dict) and coverage.get("status") == "available":
        try:
            coverage_binding = _stable_hash_file(
                SOURCE_COVERAGE_RESEARCH_PATH,
                ROOT,
                "source coverage research input",
                expected_sha256=coverage.get("sha256"),
            )
        except (OSError, ValueError) as error:
            raise ApplyPlanError("source coverage research drifted after discovery") from error
        stable_inputs.append(coverage_binding)
        if coverage.get("sha256") != SOURCE_COVERAGE_RESEARCH_SHA256:
            raise ApplyPlanError("source coverage research drifted after discovery")
    try:
        validate_okx_exact_duplicate_binding(inputs, plan.get("policies", {}))
    except (OSError, ValueError) as error:
        raise ApplyPlanError(str(error)) from error
    okx_input = inputs.get("okxExactDuplicateEvidence")
    if isinstance(okx_input, dict):
        try:
            okx_binding = _stable_hash_file(
                ROOT / "validation" / "reports" / "okx_legacy_duplicate_evidence.json",
                ROOT,
                "OKX exact-duplicate formal input",
                expected_sha256=okx_input.get("sha256"),
            )
        except (OSError, ValueError) as error:
            raise ApplyPlanError("OKX exact-duplicate evidence drifted") from error
        stable_inputs.append(okx_binding)
    endpoint_ms = parse_iso_ms(inputs.get("historySnapshotEndpoint"))
    if endpoint_ms is None:
        raise ApplyPlanError("plan has no valid frozen snapshot endpoint")
    try:
        api_context = validate_api_repair_evidence(plan)
    except (OSError, UnicodeError, json.JSONDecodeError, RuntimeError, TypeError, ValueError) as error:
        raise ApplyPlanError(f"API repair publish contract failed: {error}") from error
    if api_context is not None:
        stable_inputs.extend(api_context.get("_stableArtifacts", ()))
    if api_context is None:
        api_publish_binding = None
    elif api_context.get("schemaVersion") == V9_API_GAP_PUBLISH_SCHEMA:
        api_publish_binding = copy.deepcopy(api_context.get("publishEvidence"))
        if (
            not isinstance(api_publish_binding, dict)
            or tuple(api_publish_binding) != V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        ):
            raise ApplyPlanError("v9 API repair publish evidence projection drifted")
    else:
        api_publish_binding = {
            key: copy.deepcopy(api_context[key])
            for key in (
                "schemaVersion",
                "repairPlanPath",
                "repairPlanSha256",
                "repairAuthorizationPath",
                "repairAuthorizationSha256",
                "apiReportPath",
                "apiReportSha256",
                "resolutionOverlayPath",
                "resolutionOverlaySha256",
                "contractSha256",
            )
        }

    permission = _build_apply_permission(
        plan,
        plan_snapshot.file,
        index_snapshot.file,
        report_path,
        api_context,
        JOURNAL_PATH,
    )
    private_root = Path(permission["privateRoot"])
    if private_root.exists():
        raise ApplyPlanError(
            f"bootstrap private transaction root already exists: {private_root}"
        )
    _ensure_no_reparse_in_existing_path(
        private_root.parent, ROOT, "bootstrap private transaction parent"
    )
    private_root.mkdir(parents=True, exist_ok=False)
    _ensure_no_reparse_in_existing_path(
        private_root, ROOT, "bootstrap private transaction root"
    )

    new_index = copy.deepcopy(index)
    reports: list[dict[str, Any]] = []
    replacements: list[tuple[Path, Path]] = []
    private_temporaries: list[Path] = []
    claimed_destinations: set[Path] = set()
    try:
        for action in plan.get("actions", []):
            if action.get("status") != "ready":
                continue
            base = str(action["baseSymbol"])
            try:
                documented_gaps, reviewed_api_gaps = validate_published_documented_source_gaps(
                    action, api_context
                )
            except (OSError, RuntimeError, ValueError) as error:
                raise ApplyPlanError(
                    f"documented source-gap contract failed at apply: {base}: {error}"
                ) from error
            staged_value = action.get("stagedHistoryFile")
            staged_sha = action.get("stagedHistorySha256")
            if not staged_value or not staged_sha:
                raise ApplyPlanError(f"ready action is not bound to staged history: {base}")
            try:
                staged = _lexically_confined_path(
                    Path(str(staged_value)), ROOT, f"staged history {base}"
                )
            except ValueError as error:
                raise ApplyPlanError(f"staged history path is unsafe: {base}") from error
            if api_context is not None:
                expected_staged = (
                    Path(api_context["stageRoot"])
                    / "public"
                    / "data"
                    / "history"
                    / base
                    / "1m.json"
                )
                if staged != expected_staged:
                    raise ApplyPlanError(
                        f"API-repaired history is not the canonical bound stage file: {base}"
                    )
            frame = copy.deepcopy(action.get("frameTemplate"))
            segments = action.get("sourceSegments")
            if not isinstance(frame, dict) or not isinstance(segments, list) or not segments:
                raise ApplyPlanError(f"ready action has an invalid frame contract: {base}")
            expected_start = parse_iso_ms(segments[0].get("start"))
            if expected_start is None:
                raise ApplyPlanError(f"ready action has no valid start: {base}")
            expected_end = parse_iso_ms(frame.get("requestedEnd"))
            if expected_end is None or expected_end > endpoint_ms:
                raise ApplyPlanError(f"ready action has an invalid frozen/terminal end: {base}")
            required = {
                value
                for item in action.get("requiredEventMinutes", [])
                if (value := parse_iso_ms(item)) is not None
            }
            destination = _lexically_confined_path(
                ROOT / "public" / "data" / "history" / base / "1m.json",
                ROOT / "public" / "data" / "history",
                f"formal history destination {base}",
            )
            try:
                private_history = _copy_to_temp(
                    staged,
                    destination,
                    temp_root=private_root,
                    source_root=(
                        Path(api_context["stageRoot"])
                        if api_context is not None
                        else ROOT
                    ),
                    expected_sha256=str(staged_sha).lower(),
                    tag=f"history-{len(replacements):04d}-{base}",
                )
                private_temporaries.append(private_history)
            except (OSError, ValueError) as error:
                raise ApplyPlanError(
                    f"staged history stable-copy contract failed: {base}: {error}"
                ) from error
            stats = scan_staged_history(
                private_history,
                required,
                expected_start,
                expected_end,
                documented_gaps,
                reviewed_api_gaps=reviewed_api_gaps,
            )
            if stats.sha256 != str(staged_sha).lower():
                raise ApplyPlanError(f"staged history SHA-256 mismatch: {base}")
            override_projection = _v9_frame_override_projection(api_context, base)
            if api_context is not None:
                result_frame = api_context["frameReportsByBase"].get(base)
                is_v9_result = (
                    api_context.get("schemaVersion") == V9_API_GAP_PUBLISH_SCHEMA
                )
                if not isinstance(result_frame, dict) or (
                    int(result_frame.get("count", -1)) != stats.count
                    or result_frame.get("start") != iso_ms(stats.first_time)
                    or result_frame.get("end") != iso_ms(stats.last_time)
                    or result_frame.get(
                        "historySha256" if is_v9_result else "sha256"
                    ) != stats.sha256
                    or int(result_frame.get(
                        "historyBytes" if is_v9_result else "bytes", -1
                    )) != stats.byte_length
                    or result_frame.get("reviewedDocumentedGaps") != reviewed_api_gaps
                    or (
                        is_v9_result
                        and (
                            result_frame.get("sourceOverrideIds")
                            != override_projection.get("sourceOverrideIds")
                            or result_frame.get("sourceOverrideMinutes")
                            != override_projection.get("sourceOverrideMinutes")
                            or result_frame.get("effectiveSourceSegments")
                            != api_context["effectiveSourceSegmentsByBase"].get(base)
                            or result_frame.get("effectiveSourceSegmentsSha256")
                            != override_projection.get("effectiveSourceSegmentsSha256")
                        )
                    )
                ):
                    raise ApplyPlanError(f"API-repaired frame result/staged bytes drifted: {base}")
            if destination in claimed_destinations:
                raise ApplyPlanError(f"duplicate bootstrap destination: {destination}")
            claimed_destinations.add(destination)
            if action.get("kind") == "create_1m" and base in new_index.get("symbols", {}):
                raise ApplyPlanError(f"create_1m base already exists in formal index: {base}")
            if action.get("kind") == "extend_1m_prefix" and base not in new_index.get("symbols", {}):
                raise ApplyPlanError(f"extend_1m_prefix base disappeared from formal index: {base}")

            documented_gaps = copy.deepcopy(documented_gaps)
            gap_samples = [
                {
                    "after": iso_ms(parse_iso_ms(item["start"]) - INTERVAL_MS),
                    "before": item["end"],
                    "missingCandles": (
                        parse_iso_ms(item["end"]) - parse_iso_ms(item["start"])
                    ) // INTERVAL_MS,
                }
                for item in documented_gaps
            ]
            continuity = "documented-source-gaps" if documented_gaps else "continuous"
            frame.update({
                "count": stats.count,
                "start": iso_ms(stats.first_time),
                "end": iso_ms(stats.last_time),
                "requestedEnd": iso_ms(expected_end),
                "bootstrapApply": {
                    "schemaVersion": APPLY_REPORT_SCHEMA,
                    "planSha256": plan_snapshot.file.sha256,
                    "transactionId": permission["transactionId"],
                    "publishReceiptPath": permission["reportPath"],
                    "stagedHistorySha256": stats.sha256,
                    "stagedHistoryByteLength": stats.byte_length,
                    "validatedEventMinutes": len(stats.required_events_seen),
                    "continuity": continuity,
                    "documentedGapContractSha256": stats.documented_gap_contract_sha256,
                    "reviewedApiGapIds": list(stats.reviewed_api_gap_ids),
                    **copy.deepcopy(override_projection),
                    **(
                        {"apiRepairEvidence": copy.deepcopy(api_publish_binding)}
                        if api_publish_binding is not None
                        else {}
                    ),
                    "snapshotFrozen": True,
                },
                "coverageAudit": {
                    "remainingGaps": stats.gaps,
                    "missingCandles": stats.missing_minutes,
                    "gapSamples": gap_samples,
                    "leading": None,
                    "trailing": None,
                    "status": "complete",
                    "continuity": continuity,
                    "documentedSourceGaps": documented_gaps,
                    "documentedGapContractSha256": stats.documented_gap_contract_sha256,
                    "reviewedApiGapIds": list(stats.reviewed_api_gap_ids),
                    **copy.deepcopy(override_projection),
                    "bootstrapPublishTransactionId": permission["transactionId"],
                    "bootstrapPublishReceiptPath": permission["reportPath"],
                    **(
                        {"apiRepairEvidence": copy.deepcopy(api_publish_binding)}
                        if api_publish_binding is not None
                        else {}
                    ),
                },
            })
            if action.get("kind") == "create_1m":
                new_index.setdefault("symbols", {})[base] = {
                    "source": frame["source"],
                    "marketSymbol": frame["marketSymbol"],
                    "requestedStart": frame["requestedStart"],
                    "requestedEnd": frame["requestedEnd"],
                    "timeframes": {TIMEFRAME: frame},
                }
            else:
                new_index["symbols"][base]["timeframes"][TIMEFRAME] = frame
                new_index["symbols"][base]["requestedStart"] = frame["requestedStart"]
            replacements.append((destination, private_history))
            reports.append({
                "baseSymbol": base,
                "kind": action["kind"],
                "status": "prepared",
                "count": stats.count,
                "start": iso_ms(stats.first_time),
                "end": iso_ms(stats.last_time),
                "sha256": stats.sha256,
                "bytes": stats.byte_length,
                "validatedEventMinutes": len(stats.required_events_seen),
                "documentedGapContractSha256": stats.documented_gap_contract_sha256,
                "reviewedApiGapIds": list(stats.reviewed_api_gap_ids),
                **copy.deepcopy(override_projection),
                **(
                    {"apiRepairEvidence": copy.deepcopy(api_publish_binding)}
                    if api_publish_binding is not None
                    else {}
                ),
            })
        if not replacements:
            raise ApplyPlanError("plan contains no ready bound staged history")
        new_index["generatedAt"] = datetime.now(timezone.utc).isoformat()
        index_temp = _write_json_temp(
            INDEX_PATH,
            new_index,
            temp_root=private_root,
            tag="formal-index",
        )
        private_temporaries.append(index_temp)
        index_output = _stable_read_json(
            index_temp, ROOT, "bootstrap private formal index"
        )
        if index_output.value != new_index:
            raise ApplyPlanError("bootstrap private formal index serialization drifted")
        published_histories = [
            {
                "baseSymbol": report["baseSymbol"],
                "path": str(destination),
                "sha256": report["sha256"],
                "bytes": report["bytes"],
            }
            for report, (destination, _temporary) in zip(reports, replacements)
        ]
        publish_receipt = {
            "schemaVersion": APPLY_PUBLISH_RECEIPT_SCHEMA,
            "status": "committed",
            "transactionId": permission["transactionId"],
            "plan": copy.deepcopy(permission["plan"]),
            "formalIndexBefore": copy.deepcopy(permission["formalIndexBefore"]),
            "formalIndexAfter": {
                "path": str(_absolute_lexical_path(INDEX_PATH)),
                "sha256": index_output.file.sha256,
                "bytes": index_output.file.byte_length,
            },
            "reportPath": permission["reportPath"],
            "publishedHistoryFiles": published_histories,
            "apiRepairContractSha256": permission["apiRepairContractSha256"],
            "adoption": {
                "authority": "same-transaction-formal-index-history-and-report",
                "requiredStateTransition": "api-repaired-to-formal-published-adopted",
                "replayRule": "reopen-receipt-and-all-published-paths-by-sha256-and-bytes",
            },
        }
        apply_report = {
            "schemaVersion": APPLY_REPORT_SCHEMA,
            "generatedAt": new_index["generatedAt"],
            "status": "complete",
            "planPath": str(plan_snapshot.file.path),
            "planSha256": plan_snapshot.file.sha256,
            "formalIndexInputSha256": inputs["indexSha256"],
            "historySnapshotAt": inputs["historySnapshotAt"],
            "historySnapshotEndpoint": inputs["historySnapshotEndpoint"],
            "appliedFrames": len(reports),
            **(
                {"apiRepairEvidence": copy.deepcopy(api_publish_binding)}
                if api_publish_binding is not None
                else {}
            ),
            "publishCommit": publish_receipt,
            "reports": reports,
        }
        report_destination = Path(permission["reportPath"])
        report_temp = _write_json_temp(
            report_destination,
            apply_report,
            temp_root=private_root,
            tag="publish-receipt-report",
        )
        private_temporaries.append(report_temp)
        report_output = _stable_read_json(
            report_temp, ROOT, "bootstrap private publish receipt/report"
        )
        if report_output.value != apply_report:
            raise ApplyPlanError("bootstrap private publish report serialization drifted")
        replacements.extend([
            (_absolute_lexical_path(INDEX_PATH), index_temp),
            (report_destination, report_temp),
        ])
        _reverify_stable_bindings(stable_inputs)
        expected_private_bindings = {
            temp: (str(report["sha256"]), int(report["bytes"]))
            for report, (_destination, temp) in zip(reports, replacements)
        }
        expected_private_bindings[index_temp] = (
            index_output.file.sha256, index_output.file.byte_length
        )
        expected_private_bindings[report_temp] = (
            report_output.file.sha256, report_output.file.byte_length
        )
        staged_authority: list[dict[str, Any]] = []
        for destination, temporary in replacements:
            expected = expected_private_bindings.get(temporary)
            if expected is None:
                raise ApplyPlanError(f"bootstrap private file lost its binding: {temporary}")
            _stable_hash_file(
                temporary,
                ROOT,
                f"bootstrap final private file {destination.name}",
                expected_sha256=expected[0],
                expected_bytes=expected[1],
            )
            staged_authority.append({
                "destination": str(destination),
                "temporary": str(temporary),
                "sha256": expected[0],
                "bytes": expected[1],
            })
        commit_apply_files(
            replacements,
            permission=permission,
            staged_authority=staged_authority,
        )
        return apply_report
    except BaseException:
        for temporary in private_temporaries:
            temporary.unlink(missing_ok=True)
        try:
            private_root.rmdir()
        except (FileNotFoundError, OSError):
            pass
        try:
            private_root.parent.rmdir()
        except (FileNotFoundError, OSError):
            pass
        raise


def parse_bases(values: Sequence[str] | None) -> set[str] | None:
    if not values:
        return None
    return {str(value).strip().upper() for value in values if str(value).strip()}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Discover and stage fail-closed 1m history expansion plans."
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--apply-plan", action="store_true", help="publish only SHA-bound complete staged 1m files")
    modes.add_argument("--prepare-staging", action="store_true", help="create an isolated archive-first staging index")
    parser.add_argument("--plan", type=Path, default=PLAN_PATH)
    parser.add_argument("--report", type=Path, default=REPORT_PATH)
    parser.add_argument("--staging-root", type=Path, default=ROOT / "validation" / "staging" / "full-history-bootstrap")
    parser.add_argument("--bases", nargs="*", help="bounded base-symbol selection")
    parser.add_argument("--probe-limit", type=int, help="probe only the first N target bases; omit for all")
    parser.add_argument("--network", action="store_true", help="allow uncached public evidence requests")
    parser.add_argument("--no-write", action="store_true", help="print discovery summary without writing plan/report")
    args = parser.parse_args(argv)
    if args.probe_limit is not None and args.probe_limit < 0:
        parser.error("--probe-limit must be non-negative")
    if args.apply_plan:
        result = apply_plan(args.plan.resolve(), args.report.resolve())
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if args.prepare_staging:
        result = prepare_staging(args.plan.resolve(), args.staging_root)
        print(json.dumps(result, ensure_ascii=False))
        return 0
    client = EvidenceClient(allow_network=args.network)
    plan, report = build_discovery(
        trades_path=TRADES_PATH,
        index_path=INDEX_PATH,
        client=client,
        bases=parse_bases(args.bases),
        probe_limit=args.probe_limit,
    )
    if not args.no_write:
        write_json_atomic(args.plan.resolve(), plan)
        write_json_atomic(args.report.resolve(), report)
    output = {
        "status": report["status"],
        "planPath": str(args.plan.resolve()),
        "reportPath": str(args.report.resolve()),
        "scope": report["scope"],
        "counts": report["counts"],
        "network": report["network"],
        "archivePackageUpperBound": report["archivePackageUpperBound"],
        "apiPageUpperBoundForNonArchiveSegments": report["apiPageUpperBoundForNonArchiveSegments"],
        "wrote": not args.no_write,
    }
    print(json.dumps(output, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
