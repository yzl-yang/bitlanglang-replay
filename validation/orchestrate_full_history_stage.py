"""Fail-closed orchestration for the full-history bootstrap staging area.

This module deliberately keeps discovery, cache population, archive merge,
bounded REST repair, and formal publication as separate phases.  The formal
``public/data/history`` tree is never a write target here.  A completed run
only emits a SHA-bound copy of the bootstrap plan; publishing that copy still
requires the explicit ``bootstrap_full_history.py --apply-plan`` command.

The existing archive helpers are reused through their function APIs.  Their
CLIs are not used because several of them still default to the formal index.
Network phases require ``--allow-network`` and an exact request budget.
"""

from __future__ import annotations

import argparse
import base64
import copy
import hashlib
import json
import math
import os
import re
import shutil
import stat
import sys
import threading
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import wraps
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import apply_cached_archives as combined  # noqa: E402
import api_repair_v8_contract as api_v8_contract  # noqa: E402
import api_repair_v9_contract as api_v9_contract  # noqa: E402
import backfill_binance_archives as binance  # noqa: E402
import backfill_okx_archives as okx  # noqa: E402
import bootstrap_full_history as bootstrap  # noqa: E402
import build_symbol_history as builder  # noqa: E402
import build_v9_repair_source_override_evidence as v9_override_builder  # noqa: E402
import prefetch_binance_archives as prefetch_binance  # noqa: E402
import repair_history_gaps as repair  # noqa: E402
import stream_history_merge as stream_merge  # noqa: E402


ORCHESTRATION_SCHEMA = "full-history-stage-orchestration-v1"
STATE_SCHEMA = "full-history-stage-state-v1"
TOOLCHAIN_BINDING_SCHEMA = "full-history-orchestration-toolchain-v1"
# This is an intentionally closed, workspace-relative source allowlist.  It
# contains the orchestrator itself, every archive/bootstrap helper named by the
# security contract, and the transitive repair/market/merge policy modules that
# the orchestrator actually calls.  Generated reports, plans, evidence JSON,
# caches, and staged/formal history bytes are deliberately excluded.
TOOLCHAIN_SOURCE_PATHS = (
    "validation/api_repair_v8_contract.py",
    "validation/api_repair_v9_contract.py",
    "validation/apply_cached_archives.py",
    "validation/asset_identity.py",
    "validation/backfill_binance_archives.py",
    "validation/backfill_okx_archives.py",
    "validation/bootstrap_full_history.py",
    "validation/build_symbol_history.py",
    "validation/build_v9_repair_source_override_evidence.py",
    "validation/build_v9_ton_business_unavailable_evidence.py",
    "validation/okx_exact_duplicate_policy.py",
    "validation/orchestrate_full_history_stage.py",
    "validation/prefetch_binance_archives.py",
    "validation/prefetch_okx_archives.py",
    "validation/repair_history_gaps.py",
    "validation/stream_history_merge.py",
    "validation/validate_market.py",
)
CACHE_LOCK_SCHEMA = "full-history-archive-cache-lock-v1"
BOUND_PLAN_NAME = "bound-bootstrap-plan.json"
ORCHESTRATION_NAME = "orchestration-plan.json"
STATE_NAME = "orchestration-state.json"
CACHE_LOCK_NAME = "archive-cache-lock.json"
ARCHIVE_REPORT_NAME = "archive-apply-report.json"
PREFETCH_REPORT_NAME = "archive-prefetch-audit.json"
ARCHIVE_JOURNAL_NAME = ".archive-apply-transaction.json"
API_REPORT_NAME = "bounded-api-repair-report.json"
API_REPAIR_PLAN_NAME = "api-repair-plan.json"
API_REPAIR_PLAN_REPORT_NAME = "api-repair-plan-report.json"
API_REPAIR_AUTHORIZATION_NAME = "api-repair-authorization.json"
API_REPAIR_JOURNAL_NAME = ".api-repair-transaction.json"
API_REPAIR_EXECUTION_LOCK_NAME = ".api-repair-execution.lock"
API_REPAIR_EXECUTION_INTENT_NAME = "api-repair-execution-intent.json"
API_REPAIR_LEDGER_MANIFEST_NAME = "api-repair-ledger.json"
API_REPAIR_LEDGER_DIRECTORY_NAME = "api-repair-ledger"
API_REPAIR_RESPONSE_DIRECTORY_NAME = "api-repair-responses"
API_REPAIR_EVIDENCE_DIRECTORY_NAME = "api-repair-evidence"
API_REPAIR_PLAN_SCHEMA = "full-history-api-repair-plan-v8"
API_REPAIR_PLAN_REPORT_SCHEMA = "full-history-api-repair-plan-report-v8"
API_REPAIR_AUTHORIZATION_SCHEMA = "full-history-api-repair-authorization-v8"
API_REPAIR_RESULT_SCHEMA = "full-history-api-repair-result-v8"
API_REPAIR_RESOLUTION_SCHEMA = "full-history-api-repair-resolution-v8"
API_REPAIR_TRANSACTION_SCHEMA = "full-history-api-repair-transaction-v8"
API_REPAIR_EXECUTION_INTENT_SCHEMA = "full-history-api-repair-execution-intent-v8"
API_REPAIR_LEDGER_SCHEMA = "full-history-api-repair-ledger-v8"
API_REPAIR_JOB_LEDGER_SCHEMA = "full-history-api-repair-job-ledger-v8"
V9_API_REPORT_NAME = "bounded-api-repair-report-v9.json"
V9_API_REPAIR_PLAN_NAME = "api-repair-plan-v9.json"
V9_API_REPAIR_PLAN_REPORT_NAME = "api-repair-plan-report-v9.json"
V9_API_REPAIR_AUTHORIZATION_NAME = "api-repair-authorization-v9.json"
V9_API_REPAIR_JOURNAL_NAME = ".api-repair-transaction-v9.json"
# V8 and V9 journals share one fixed OS mutex.  A versioned lock would permit
# mutually unaware recovery/commit processes to mutate the same histories.
V9_API_REPAIR_EXECUTION_LOCK_NAME = API_REPAIR_EXECUTION_LOCK_NAME
V9_API_REPAIR_EXECUTION_INTENT_NAME = "api-repair-execution-intent-v9.json"
V9_API_REPAIR_LEDGER_MANIFEST_NAME = "api-repair-ledger-v9.json"
V9_API_REPAIR_LEDGER_DIRECTORY_NAME = "api-repair-ledger-v9"
V9_API_REPAIR_RESPONSE_DIRECTORY_NAME = "api-repair-responses-v9"
V9_API_REPAIR_EVIDENCE_DIRECTORY_NAME = "api-repair-evidence-v9"
V9_API_REPAIR_PLAN_SCHEMA = "full-history-api-repair-plan-v9"
V9_API_REPAIR_PLAN_REPORT_SCHEMA = "full-history-api-repair-plan-report-v9"
V9_API_REPAIR_AUTHORIZATION_SCHEMA = "full-history-api-repair-authorization-v9"
V9_API_REPAIR_RESULT_SCHEMA = "full-history-api-repair-result-v9"
V9_API_REPAIR_RESOLUTION_SCHEMA = "full-history-api-repair-resolution-v9"
V9_API_REPAIR_TRANSACTION_SCHEMA = "full-history-api-repair-transaction-v9"
V9_API_REPAIR_EXECUTION_INTENT_SCHEMA = "full-history-api-repair-execution-intent-v9"
V9_API_REPAIR_LEDGER_SCHEMA = "full-history-api-repair-ledger-v9"
V9_API_REPAIR_JOB_LEDGER_SCHEMA = "full-history-api-repair-job-ledger-v9"
V9_API_REPAIR_RAW_ATTEMPT_RECEIPT_SCHEMA = (
    "full-history-api-repair-raw-attempt-receipt-v9"
)
FORMAL_APPLY_REPORT_NAME = "full_history_bootstrap_apply.json"
TIMEFRAME = "1m"
INTERVAL_MS = 60_000
DAY_MS = 86_400_000
LOGICAL_PAGE_SIZE = 1_000
GLOBAL_LOGICAL_API_PAGE_CAP = 6_500
MAX_SINGLE_LOGICAL_API_RANGE = 1_000
MAX_HTTP_ATTEMPTS_PER_API_JOB = int(builder.market.REQUEST_MAX_ATTEMPTS)
SUPPORTED_ARCHIVE_SOURCES = {"binance", "binance_spot", "okx", "okx_spot"}
OKX_SOURCES = {"okx", "okx_spot"}
BASE_SYMBOL_PATTERN = re.compile(r"^[A-Z0-9]+$")


class OrchestrationError(RuntimeError):
    """A fail-closed staging gate was not satisfied."""


class _ApiMutexCapability:
    """Unforgeable-in-process proof that the fixed stage mutex is held."""

    __slots__ = ("path", "_nonce", "active")

    def __init__(self, path: Path) -> None:
        self.path = path
        self._nonce = object()
        self.active = True


_API_MUTEX_CAPABILITIES: dict[int, _ApiMutexCapability] = {}
_API_MUTEX_CAPABILITIES_GUARD = threading.RLock()


def _serialized_mutating_command(function: Any) -> Any:
    """Hold the stage API mutex for a complete mutating public operation."""

    @wraps(function)
    def wrapped(orchestration_path: Path, state_path: Path, *args: Any, **kwargs: Any) -> Any:
        existing = kwargs.get("_api_mutex_capability")
        if existing is not None:
            return function(orchestration_path, state_path, *args, **kwargs)
        if function.__name__ == "prefetch_archives" and not kwargs.get("allow_network"):
            # Explicit network authority is validated before any filesystem I/O.
            kwargs["_api_mutex_capability"] = object()
            return function(orchestration_path, state_path, *args, **kwargs)
        mutex_path = _api_mutex_path_for_orchestration(orchestration_path)
        if not mutex_path.is_file():
            # Preserve the old-stage fail-closed contract: immutable toolchain
            # drift is detected without creating even the mutex byte.  A valid
            # v8 init always creates the fixed mutex before any mutable command.
            orchestration = read_json(orchestration_path)
            if orchestration.get("schemaVersion") != ORCHESTRATION_SCHEMA:
                raise OrchestrationError("unsupported staging orchestration schema")
            verify_toolchain_binding(orchestration.get("toolchain"))
            raise OrchestrationError("initialized v8 stage is missing its fixed API mutex")
        with _api_execution_mutex(mutex_path, create=False) as capability:
            kwargs["_api_mutex_capability"] = capability
            return function(orchestration_path, state_path, *args, **kwargs)

    return wrapped


def _stable_file_metadata_equal(*values: os.stat_result) -> bool:
    # Windows reports creation time through ``lstat().st_ctime_ns`` but a
    # different change-time value through ``fstat()``.  Device/inode/mode,
    # size, and mtime are the portable same-object/read-stability identity.
    fields = ("st_dev", "st_ino", "st_mode", "st_size", "st_mtime_ns")
    first = values[0]
    return all(
        getattr(first, field, None) == getattr(value, field, None)
        for value in values[1:]
        for field in fields
    )


def _stable_opened_bytes(
    path: Path,
    *,
    label: str,
    root: Path | None = None,
) -> bytes:
    """Read one regular non-reparse file from a single descriptor snapshot."""

    lexical = _absolute_lexical(path)
    chain_root = _absolute_lexical(root) if root is not None else Path(lexical.anchor)
    _reject_reparse_chain(chain_root, lexical, label)
    if root is not None:
        try:
            lexical.relative_to(chain_root)
        except ValueError as error:
            raise OrchestrationError(f"{label} escapes its lexical authority root") from error
    try:
        before = lexical.lstat()
    except FileNotFoundError as error:
        raise OrchestrationError(f"{label} is missing: {lexical}") from error
    if not stat.S_ISREG(before.st_mode) or _path_is_reparse_point(lexical):
        raise OrchestrationError(f"{label} is not a regular non-reparse file")
    with lexical.open("rb") as handle:
        opened_before = os.fstat(handle.fileno())
        raw = handle.read()
        opened_after = os.fstat(handle.fileno())
    try:
        after = lexical.lstat()
    except FileNotFoundError as error:
        raise OrchestrationError(f"{label} disappeared while being read") from error
    if (
        not _stable_file_metadata_equal(before, opened_before, opened_after, after)
        or len(raw) != int(opened_before.st_size)
    ):
        raise OrchestrationError(f"{label} changed while its bytes were being read")
    return raw


def _stable_read_json_binding(
    path: Path,
    *,
    label: str,
    root: Path | None = None,
    expected_sha256: str | None = None,
    expected_bytes: int | None = None,
) -> tuple[Any, str, int]:
    raw = _stable_opened_bytes(path, label=label, root=root)
    digest = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is not None and digest != _require_sha(expected_sha256, label):
        raise OrchestrationError(f"{label} SHA-256 mismatch")
    if expected_bytes is not None and len(raw) != int(expected_bytes):
        raise OrchestrationError(f"{label} byte length drifted")
    try:
        value = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise OrchestrationError(f"{label} is not valid UTF-8 JSON") from error
    return value, digest, len(raw)


def _stable_read_json_authority_binding(
    path: Path,
    *,
    label: str,
    root: Path,
    expected_sha256: str | None = None,
    expected_bytes: int | None = None,
) -> tuple[Any, str, int, tuple[int, int, int, int, int]]:
    """Stable-open one authority JSON file and retain its object identity.

    Ordinary content bindings intentionally expose only SHA/bytes.  Execution
    authority is stricter: replacing a reviewed file with byte-identical bytes
    must still invalidate the running permission.  Keep the single-descriptor
    metadata tuple so later gates can detect both atomic replacement and an
    in-place rewrite that restores the original bytes.
    """

    lexical = _absolute_lexical(path)
    chain_root = _absolute_lexical(root)
    _reject_reparse_chain(chain_root, lexical, label)
    try:
        lexical.relative_to(chain_root)
    except ValueError as error:
        raise OrchestrationError(f"{label} escapes its lexical authority root") from error
    try:
        before = lexical.lstat()
    except FileNotFoundError as error:
        raise OrchestrationError(f"{label} is missing: {lexical}") from error
    if not stat.S_ISREG(before.st_mode) or _path_is_reparse_point(lexical):
        raise OrchestrationError(f"{label} is not a regular non-reparse file")
    with lexical.open("rb") as handle:
        opened_before = os.fstat(handle.fileno())
        raw = handle.read()
        opened_after = os.fstat(handle.fileno())
    try:
        after = lexical.lstat()
    except FileNotFoundError as error:
        raise OrchestrationError(f"{label} disappeared while being read") from error
    if (
        not _stable_file_metadata_equal(before, opened_before, opened_after, after)
        or len(raw) != int(opened_before.st_size)
    ):
        raise OrchestrationError(f"{label} changed while its bytes were being read")
    digest = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is not None and digest != _require_sha(expected_sha256, label):
        raise OrchestrationError(f"{label} SHA-256 mismatch")
    if expected_bytes is not None and len(raw) != int(expected_bytes):
        raise OrchestrationError(f"{label} byte length drifted")
    try:
        value = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise OrchestrationError(f"{label} is not valid UTF-8 JSON") from error
    identity = tuple(
        int(getattr(opened_before, field))
        for field in ("st_dev", "st_ino", "st_mode", "st_size", "st_mtime_ns")
    )
    return value, digest, len(raw), identity


def read_json(path: Path) -> Any:
    value, _digest, _bytes = _stable_read_json_binding(
        path,
        label=f"JSON input {path}",
    )
    return value


def write_json_atomic(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = __import__("tempfile").mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            json.dump(value, handle, ensure_ascii=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _stable_hash_binding(
    path: Path,
    *,
    label: str,
    root: Path | None = None,
    chunk_size: int = 1024 * 1024,
) -> tuple[str, int]:
    lexical = _absolute_lexical(path)
    chain_root = _absolute_lexical(root) if root is not None else Path(lexical.anchor)
    _reject_reparse_chain(chain_root, lexical, label)
    if root is not None:
        try:
            lexical.relative_to(chain_root)
        except ValueError as error:
            raise OrchestrationError(f"{label} escapes its lexical authority root") from error
    try:
        before = lexical.lstat()
    except FileNotFoundError as error:
        raise OrchestrationError(f"{label} is missing: {lexical}") from error
    if not stat.S_ISREG(before.st_mode) or _path_is_reparse_point(lexical):
        raise OrchestrationError(f"{label} is not a regular non-reparse file: {lexical}")
    digest = hashlib.sha256()
    total = 0
    with lexical.open("rb") as handle:
        opened_before = os.fstat(handle.fileno())
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
            total += len(chunk)
        opened_after = os.fstat(handle.fileno())
    try:
        after = lexical.lstat()
    except FileNotFoundError as error:
        raise OrchestrationError(f"{label} disappeared while hashing: {lexical}") from error
    if (
        not _stable_file_metadata_equal(before, opened_before, opened_after, after)
        or total != int(opened_before.st_size)
    ):
        raise OrchestrationError(f"{label} changed while hashing: {lexical}")
    return digest.hexdigest(), total


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest, _bytes = _stable_hash_binding(
        path,
        label=f"SHA-256 input {path}",
        chunk_size=chunk_size,
    )
    return digest


def sha256_json(value: Any) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


def _read_toolchain_source(path: Path, workspace_root: Path, label: str) -> bytes:
    """Read one regular source file without accepting links or path races."""
    lexical_root = _absolute_lexical(workspace_root)
    lexical_path = _absolute_lexical(path)
    _reject_reparse_chain(lexical_root, lexical_path, label)
    _inside(lexical_root, lexical_path, label)
    try:
        before = lexical_path.lstat()
    except FileNotFoundError as error:
        raise OrchestrationError(f"{label} is missing: {lexical_path}") from error
    if not stat.S_ISREG(before.st_mode) or _path_is_reparse_point(lexical_path):
        raise OrchestrationError(f"{label} is not a regular non-symlink source file")
    with lexical_path.open("rb") as handle:
        opened_before = os.fstat(handle.fileno())
        raw = handle.read()
        opened_after = os.fstat(handle.fileno())
    after = lexical_path.lstat()
    stable_fields = ("st_dev", "st_ino", "st_size", "st_mtime_ns")
    if any(
        getattr(before, field, None) != getattr(opened_before, field, None)
        or getattr(opened_before, field, None) != getattr(opened_after, field, None)
        or getattr(opened_before, field, None) != getattr(after, field, None)
        for field in stable_fields
    ) or len(raw) != int(opened_before.st_size):
        raise OrchestrationError(f"{label} changed while its bytes were being bound")
    return raw


def _toolchain_bundle_sha256(files: list[dict[str, Any]]) -> str:
    return sha256_json({
        "schemaVersion": TOOLCHAIN_BINDING_SCHEMA,
        "files": files,
    })


def build_toolchain_binding(*, workspace_root: Path = ROOT) -> dict[str, Any]:
    """Capture the exact byte identity of the closed orchestration toolchain."""
    root = _absolute_lexical(workspace_root)
    files: list[dict[str, Any]] = []
    for relative in TOOLCHAIN_SOURCE_PATHS:
        raw = _read_toolchain_source(
            root / Path(relative), root, f"toolchain source {relative}"
        )
        files.append({
            "path": relative,
            "byteLength": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
        })
    return {
        "schemaVersion": TOOLCHAIN_BINDING_SCHEMA,
        "files": files,
        "bundleSha256": _toolchain_bundle_sha256(files),
    }


def verify_toolchain_binding(
    binding: Any, *, workspace_root: Path = ROOT
) -> str:
    """Fail unless a stored binding exactly equals the current closed bundle."""
    if not isinstance(binding, dict) or set(binding) != {
        "schemaVersion", "files", "bundleSha256"
    }:
        raise OrchestrationError("orchestration toolchain binding is missing or malformed")
    if binding.get("schemaVersion") != TOOLCHAIN_BINDING_SCHEMA:
        raise OrchestrationError("unsupported orchestration toolchain binding schema")
    files = binding.get("files")
    if not isinstance(files, list) or len(files) != len(TOOLCHAIN_SOURCE_PATHS):
        raise OrchestrationError("orchestration toolchain file allowlist count drifted")
    expected_paths = list(TOOLCHAIN_SOURCE_PATHS)
    actual_paths: list[str] = []
    for index, entry in enumerate(files):
        if not isinstance(entry, dict) or set(entry) != {"path", "byteLength", "sha256"}:
            raise OrchestrationError(
                f"orchestration toolchain file entry {index} is malformed"
            )
        path = entry.get("path")
        byte_length = entry.get("byteLength")
        if not isinstance(path, str):
            raise OrchestrationError(f"orchestration toolchain file path {index} is invalid")
        actual_paths.append(path)
        if (
            isinstance(byte_length, bool)
            or not isinstance(byte_length, int)
            or byte_length < 0
        ):
            raise OrchestrationError(f"orchestration toolchain byte length is invalid: {path}")
        _require_sha(str(entry.get("sha256", "")), f"toolchain SHA-256 for {path}")
    if actual_paths != expected_paths:
        raise OrchestrationError(
            "orchestration toolchain file paths/order drifted from the closed allowlist"
        )
    stored_bundle_sha = _require_sha(
        str(binding.get("bundleSha256", "")), "toolchain bundle SHA-256"
    )
    canonical_sha = _toolchain_bundle_sha256(files)
    if stored_bundle_sha != canonical_sha:
        raise OrchestrationError("orchestration toolchain canonical bundle SHA-256 drifted")
    current = build_toolchain_binding(workspace_root=workspace_root)
    if current != binding:
        raise OrchestrationError(
            "orchestration toolchain bytes drifted after stage initialization"
        )
    return stored_bundle_sha


def serialized_json_sha256(value: Any) -> str:
    """Digest the exact compact byte format produced by ``write_json_atomic``."""
    raw = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _require_sha(value: str, label: str) -> str:
    normalized = str(value).strip().lower()
    if len(normalized) != 64 or any(char not in "0123456789abcdef" for char in normalized):
        raise OrchestrationError(f"{label} must be an exact lowercase/uppercase SHA-256")
    return normalized


def _inside(root: Path, candidate: Path, label: str) -> Path:
    resolved_root = root.resolve()
    resolved = candidate.resolve()
    try:
        resolved.relative_to(resolved_root)
    except ValueError as error:
        raise OrchestrationError(f"{label} escapes {resolved_root}: {resolved}") from error
    return resolved


def _absolute_lexical(path: Path) -> Path:
    """Return an absolute path without resolving symlinks or junctions."""
    return Path(os.path.abspath(os.fspath(path)))


def _path_is_reparse_point(path: Path) -> bool:
    """Recognize POSIX symlinks and Windows reparse points/junctions."""
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return False
    attributes = int(getattr(metadata, "st_file_attributes", 0))
    reparse_flag = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    is_junction = getattr(path, "is_junction", None)
    return bool(
        path.is_symlink()
        or (callable(is_junction) and is_junction())
        or attributes & reparse_flag
    )


def _reject_reparse_chain(root: Path, candidate: Path, label: str) -> None:
    """Reject every existing descendant component that is a reparse point.

    The lexical containment check is intentional: resolving first would erase
    evidence that a path traversed a symlink or Windows junction.
    """
    lexical_root = _absolute_lexical(root)
    lexical_candidate = _absolute_lexical(candidate)
    try:
        relative = lexical_candidate.relative_to(lexical_root)
    except ValueError as error:
        raise OrchestrationError(
            f"{label} is not lexically contained by {lexical_root}: {lexical_candidate}"
        ) from error
    cursor = lexical_root
    if _path_is_reparse_point(cursor):
        raise OrchestrationError(f"{label} root is a symlink/reparse point: {cursor}")
    for component in relative.parts:
        cursor = cursor / component
        if _path_is_reparse_point(cursor):
            raise OrchestrationError(f"{label} crosses a symlink/reparse point: {cursor}")


def confined_stage_path(stage_root: Path, candidate: Path, label: str) -> Path:
    """Resolve one stage path only after lexical and reparse-point checks."""
    resolved_root = stage_root.resolve()
    lexical = _absolute_lexical(candidate)
    _reject_reparse_chain(resolved_root, lexical, label)
    return _inside(resolved_root, lexical, label)


def safe_stage_root(value: Path, workspace_root: Path = ROOT) -> Path:
    allowed_parent = _absolute_lexical(workspace_root / "validation" / "staging")
    lexical = _absolute_lexical(value)
    try:
        relative = lexical.relative_to(allowed_parent)
    except ValueError as error:
        raise OrchestrationError(
            f"staging root must be a child of {allowed_parent}"
        ) from error
    if not relative.parts:
        raise OrchestrationError("staging root must be a dedicated child, not the staging parent")
    _reject_reparse_chain(allowed_parent, lexical, "staging root")
    resolved = _inside(workspace_root, lexical, "staging root")
    return resolved


def safe_auxiliary_output(value: Path, workspace_root: Path = ROOT) -> Path:
    """Allow reports/plans in the workspace, never inside the formal public tree."""
    resolved = _inside(workspace_root, value, "auxiliary output")
    public_root = (workspace_root / "public").resolve()
    try:
        resolved.relative_to(public_root)
    except ValueError:
        return resolved
    raise OrchestrationError(f"auxiliary output cannot be written under public/: {resolved}")


def _input_path(workspace_root: Path, raw: Any, label: str) -> Path:
    if not isinstance(raw, str) or not raw.strip():
        raise OrchestrationError(f"bootstrap plan has no {label} path")
    return _inside(workspace_root, workspace_root / raw, label)


def validate_bootstrap_plan(
    plan_path: Path,
    expected_plan_sha256: str,
    *,
    workspace_root: Path = ROOT,
) -> tuple[dict[str, Any], str]:
    """Validate the immutable plan and every discovery input before staging."""
    expected = _require_sha(expected_plan_sha256, "expected plan SHA-256")
    plan, actual, _plan_bytes = _stable_read_json_binding(
        plan_path,
        label="bootstrap discovery plan",
        root=workspace_root,
        expected_sha256=expected,
    )
    if not isinstance(plan, dict) or plan.get("schemaVersion") != bootstrap.PLAN_SCHEMA:
        raise OrchestrationError("unsupported bootstrap plan schema")
    inputs = plan.get("inputs")
    policies = plan.get("policies")
    actions = plan.get("actions")
    if not isinstance(inputs, dict) or not isinstance(policies, dict) or not isinstance(actions, list):
        raise OrchestrationError("bootstrap plan is missing inputs/policies/actions")
    if policies.get("archiveFirst") is not True or policies.get("largeApiPaginationForbidden") is not True:
        raise OrchestrationError("bootstrap plan does not enforce archive-first bounded retrieval")
    if policies.get("snapshotFrozen") is not True:
        raise OrchestrationError("bootstrap plan snapshot is not frozen")
    if policies.get("documentedSourceGapPolicy") != bootstrap.DOCUMENTED_SOURCE_GAP_POLICY:
        raise OrchestrationError("bootstrap documented source-gap policy drifted")
    if policies.get("okxSpotLegacyAuxVolumePolicy") != bootstrap.OKX_SPOT_LEGACY_AUX_VOLUME_POLICY:
        raise OrchestrationError("bootstrap OKX exact-duplicate policy drifted")
    exact_evidence = inputs.get("okxExactDuplicateEvidence")
    if not isinstance(exact_evidence, dict):
        raise OrchestrationError("bootstrap plan has no OKX exact-duplicate evidence binding")
    if (
        exact_evidence.get("status") != "available"
        or exact_evidence.get("schemaVersion") != bootstrap.okx_exact_policy.EVIDENCE_SCHEMA
        or exact_evidence.get("policySha256") != bootstrap.okx_exact_policy.policy_sha256()
        or exact_evidence.get("scope")
        != "three-exact-reviewed-okx-spot-2021-05-packages-with-rest-replay"
        or exact_evidence.get("bundleSha256")
        != bootstrap.okx_exact_policy.evidence_bundle_sha256()
    ):
        raise OrchestrationError("bootstrap OKX exact-duplicate evidence contract drifted")
    exact_evidence_path = _input_path(
        workspace_root, exact_evidence.get("path"), "OKX exact-duplicate evidence"
    )
    try:
        exact_payload, _exact_sha, _exact_bytes = _stable_read_json_binding(
            exact_evidence_path,
            label="OKX exact-duplicate evidence",
            root=workspace_root,
            expected_sha256=str(exact_evidence.get("sha256", "")),
        )
    except OrchestrationError as error:
        raise OrchestrationError("OKX exact-duplicate evidence drifted") from error
    if (
        exact_payload != bootstrap.okx_exact_policy.canonical_evidence_manifest()
    ):
        raise OrchestrationError("OKX exact-duplicate evidence drifted")

    for path_key, sha_key, label in (
        ("tradesPath", "tradesSha256", "trades input"),
        ("indexPath", "indexSha256", "formal history index"),
    ):
        path = _input_path(workspace_root, inputs.get(path_key), label)
        if not path.is_file():
            raise OrchestrationError(f"{label} is missing: {path}")
        digest, _byte_length = _stable_hash_binding(
            path,
            label=label,
            root=workspace_root,
        )
        if digest != str(inputs.get(sha_key, "")).lower():
            raise OrchestrationError(f"{label} drifted after bootstrap discovery")
    formal_index_path = _input_path(workspace_root, inputs["indexPath"], "formal history index")
    formal_index, _formal_sha, _formal_bytes = _stable_read_json_binding(
        formal_index_path,
        label="formal history index",
        root=workspace_root,
        expected_sha256=str(inputs.get("indexSha256", "")),
    )
    if formal_index.get("historySnapshotAt") != inputs.get("historySnapshotAt"):
        raise OrchestrationError("formal history snapshot drifted after bootstrap discovery")
    research = inputs.get("rareSourceResearch")
    if isinstance(research, dict) and research.get("status") == "available":
        research_path = _input_path(workspace_root, research.get("path"), "rare-source research")
        research_sha, _research_bytes = _stable_hash_binding(
            research_path,
            label="rare-source research",
            root=workspace_root,
        )
        if research_sha != str(research.get("sha256", "")).lower():
            raise OrchestrationError("rare-source research evidence drifted")

    bases: set[str] = set()
    ready_count = 0
    for action in actions:
        if not isinstance(action, dict):
            raise OrchestrationError("bootstrap action is not an object")
        base = str(action.get("baseSymbol") or "").upper()
        if not BASE_SYMBOL_PATTERN.fullmatch(base) or base in bases:
            raise OrchestrationError(f"duplicate/empty bootstrap base: {base!r}")
        bases.add(base)
        status = action.get("status")
        if status not in {"ready", "unresolved"}:
            raise OrchestrationError(f"unsupported bootstrap action status for {base}: {status!r}")
        if action.get("kind") not in {"create_1m", "extend_1m_prefix"}:
            raise OrchestrationError(f"unsupported bootstrap action kind for {base}")
        if status == "ready":
            ready_count += 1
            if not isinstance(action.get("frameTemplate"), dict):
                raise OrchestrationError(f"ready action has no frame template: {base}")
            retrieval = action.get("estimatedRetrieval")
            if not isinstance(retrieval, dict) or int(retrieval.get("unresolvedSegmentCount", -1)) != 0:
                raise OrchestrationError(f"ready action has unresolved retrieval segments: {base}")
        elif action.get("frameTemplate") is not None:
            raise OrchestrationError(f"unresolved action unexpectedly has a stageable frame: {base}")
        try:
            bootstrap.validate_documented_source_gaps(action)
        except (OSError, RuntimeError, ValueError) as error:
            raise OrchestrationError(
                f"documented source-gap contract failed for {base}: {error}"
            ) from error
    if not ready_count:
        raise OrchestrationError("bootstrap plan has no ready actions")
    return plan, actual


def _source_for_okx_job(job: dict[str, Any]) -> str:
    return "okx_spot" if str(job.get("instType", "SWAP")) == "SPOT" else "okx"


def _normalize_clips(raw: Iterable[dict[str, Any]]) -> list[dict[str, int]]:
    clips = okx.merge_clip_ranges(
        {"start": int(item["start"]), "end": int(item["end"])} for item in raw
    )
    if not clips or any(item["end"] <= item["start"] for item in clips):
        raise OrchestrationError("archive job has an invalid/empty clip range")
    return clips


def _archive_jobs_for_action(
    action: dict[str, Any],
    snapshot_ms: int,
) -> list[dict[str, Any]]:
    base = str(action["baseSymbol"]).upper()
    frame = copy.deepcopy(action["frameTemplate"])
    declared_packages = {
        (str(item["source"]), str(item["marketSymbol"]), str(item["month"])): item
        for item in action["estimatedRetrieval"]["archivePackages"]
    }
    computed: list[dict[str, Any]] = []
    for job in binance.archive_jobs({**frame, "timeframe": TIMEFRAME}, snapshot_ms):
        source = str(job["source"])
        symbol = str(job["marketSymbol"])
        month = str(job["month"])
        record = {
            "baseSymbol": base,
            "source": source,
            "marketSymbol": symbol,
            "month": month,
            "priceFactor": float(job["priceFactor"]),
            "clipRanges": _normalize_clips(job["clipRanges"]),
            "url": binance.archive_url(source, symbol, TIMEFRAME, month),
            "cacheRelativePath": f"{source}/{symbol}/{TIMEFRAME}/{month}.zip",
            "checksumRelativePath": f"{source}/{symbol}/{TIMEFRAME}/{month}.zip.sha256.json",
        }
        declared = declared_packages.get((source, symbol, month), {})
        if declared.get("expectedStatus") is not None:
            if declared.get("expectedStatus") != "documented-unavailable":
                raise OrchestrationError(
                    f"unsupported archive expected status: {base}/{source}/{symbol}/{month}"
                )
            record.update({
                "expectedStatus": "documented-unavailable",
                "documentedGapId": str(declared.get("documentedGapId")),
                "url": str(declared.get("canonicalUrl")),
                "unavailableRelativePath": (
                    f"{source}/{symbol}/{TIMEFRAME}/{month}.zip.unavailable.json"
                ),
            })
        computed.append(record)
    for job in okx.archive_jobs_for_frame(base, frame, snapshot_ms):
        source = _source_for_okx_job(job)
        symbol = str(job["marketSymbol"])
        month = str(job["month"])
        filename = f"{symbol}-candlesticks-{month}.zip"
        computed.append({
            "baseSymbol": base,
            "source": source,
            "marketSymbol": symbol,
            "month": month,
            "priceFactor": float(job["priceFactor"]),
            "clipRanges": _normalize_clips(job["clipRanges"]),
            "instType": str(job.get("instType", "SWAP")),
            "instFamily": str(job["instFamily"]),
            "expectedFilename": filename,
            "cacheRelativePath": f"{symbol}/{filename}",
        })

    expected = set(declared_packages)
    actual = {
        (item["source"], item["marketSymbol"], item["month"])
        for item in computed
    }
    if actual != expected:
        missing, extra = sorted(expected - actual), sorted(actual - expected)
        raise OrchestrationError(
            f"archive planner drift for {base}: missing={missing[:5]}, extra={extra[:5]}"
        )
    if len(actual) != len(computed):
        raise OrchestrationError(f"duplicate archive jobs were not merged for {base}")
    return sorted(computed, key=lambda item: (item["source"], item["marketSymbol"], item["month"]))


def _day_floor_ms(value: int) -> int:
    return value - value % DAY_MS


def _month_floor_ms(value: int) -> int:
    parsed = datetime.fromtimestamp(value / 1000, timezone.utc)
    return int(datetime(parsed.year, parsed.month, 1, tzinfo=timezone.utc).timestamp() * 1000)


def _binance_daily_archive_url(source: str, symbol: str, date: str) -> str:
    if source not in {"binance", "binance_spot"}:
        raise OrchestrationError(f"unsupported Binance daily archive source: {source}")
    market_path = "spot" if source == "binance_spot" else "futures/um"
    filename = f"{symbol}-{TIMEFRAME}-{date}.zip"
    return (
        f"https://data.binance.vision/data/{market_path}/daily/klines/"
        f"{symbol}/{TIMEFRAME}/{filename}"
    )


def _binance_daily_cache_path(
    cache_root: Path, source: str, symbol: str, date: str
) -> Path:
    return cache_root / source / symbol / TIMEFRAME / "daily" / f"{date}.zip"


def _daily_archive_jobs_for_action(
    action: dict[str, Any], snapshot_ms: int
) -> list[dict[str, Any]]:
    """Independently validate current-month daily archive coverage."""
    base = str(action["baseSymbol"]).upper()
    current_month_start = _month_floor_ms(snapshot_ms)
    expected: set[tuple[str, str, str]] = set()
    segment_contracts: dict[tuple[str, str, str], dict[str, Any]] = {}
    for segment in action.get("sourceSegments", []):
        if not isinstance(segment, dict) or segment.get("source") not in {
            "binance", "binance_spot"
        }:
            continue
        source = str(segment["source"])
        symbol = str(segment["marketSymbol"])
        factor = float(segment.get("priceFactor", 1.0))
        start = bootstrap.parse_iso_ms(segment.get("start"))
        end = bootstrap.parse_iso_ms(segment.get("end"))
        if (
            start is None
            or end is None
            or end <= start
            or not math.isfinite(factor)
            or factor <= 0
        ):
            raise OrchestrationError(f"invalid Binance daily source segment: {base}/{segment!r}")
        coverage_end = min(end, snapshot_ms + INTERVAL_MS)
        cursor = _day_floor_ms(max(start, current_month_start))
        while cursor < coverage_end:
            day_end = cursor + DAY_MS
            clip_start = max(start, cursor)
            clip_end = min(coverage_end, day_end)
            if clip_end > clip_start:
                date = datetime.fromtimestamp(cursor / 1000, timezone.utc).strftime("%Y-%m-%d")
                key = (source, symbol, date)
                if key in segment_contracts:
                    raise OrchestrationError(f"overlapping Binance daily source ownership: {base}/{key}")
                expected.add(key)
                segment_contracts[key] = {
                    "priceFactor": factor,
                    "clipRanges": [{"start": clip_start, "end": clip_end}],
                }
            cursor = day_end

    declared_rows = action.get("estimatedRetrieval", {}).get("dailyArchivePackages", [])
    declared = {
        (str(item.get("source")), str(item.get("marketSymbol")), str(item.get("date")))
        for item in declared_rows
        if isinstance(item, dict)
    }
    if len(declared) != len(declared_rows) or declared != expected:
        raise OrchestrationError(
            f"Binance current-daily archive planner drift for {base}: "
            f"missing={sorted(expected-declared)[:5]}, extra={sorted(declared-expected)[:5]}"
        )
    jobs: list[dict[str, Any]] = []
    for source, symbol, date in sorted(declared):
        contract = segment_contracts[(source, symbol, date)]
        jobs.append({
            "baseSymbol": base,
            "source": source,
            "marketSymbol": symbol,
            "date": date,
            "priceFactor": float(contract["priceFactor"]),
            "clipRanges": _normalize_clips(contract["clipRanges"]),
            "url": _binance_daily_archive_url(source, symbol, date),
            "cacheRelativePath": f"{source}/{symbol}/{TIMEFRAME}/daily/{date}.zip",
            "checksumRelativePath": f"{source}/{symbol}/{TIMEFRAME}/daily/{date}.zip.sha256.json",
        })
    return jobs


def _api_source(source: str) -> str:
    return "okx" if source == "okx_spot" else source


def partition_api_range(
    source: str,
    market_symbol: str,
    start_ms: int,
    end_exclusive_ms: int,
    price_factor: float,
) -> list[dict[str, Any]]:
    if end_exclusive_ms <= start_ms:
        return []
    api_source = _api_source(source)
    if api_source not in {"okx", "binance", "binance_spot", "bybit", "bybit_spot"}:
        raise OrchestrationError(f"unsupported bounded API source: {source}")
    page_size = builder.OKX_USABLE_PAGE_SIZE if api_source == "okx" else LOGICAL_PAGE_SIZE
    jobs: list[dict[str, Any]] = []
    cursor = start_ms
    last = end_exclusive_ms - INTERVAL_MS
    while cursor <= last:
        request_end = min(last, cursor + (page_size - 1) * INTERVAL_MS)
        jobs.append({
            "contractSource": source,
            "source": api_source,
            "marketSymbol": market_symbol,
            "priceFactor": price_factor,
            "start": cursor,
            "end": request_end,
            "canonicalUrl": builder.history_query_url(
                api_source, market_symbol, TIMEFRAME, cursor, request_end
            ),
        })
        cursor = request_end + INTERVAL_MS
    return jobs


def _api_ranges_for_action(action: dict[str, Any]) -> list[dict[str, Any]]:
    base = str(action["baseSymbol"]).upper()
    segments: list[dict[str, Any]] = []
    for item in action.get("sourceSegments", []):
        if not isinstance(item, dict):
            raise OrchestrationError(f"invalid source segment for {base}: {item!r}")
        segment_start = bootstrap.parse_iso_ms(item.get("start"))
        segment_end = bootstrap.parse_iso_ms(item.get("end"))
        factor = float(item.get("priceFactor", 1.0))
        if (
            segment_start is None
            or segment_end is None
            or segment_end <= segment_start
            or not math.isfinite(factor)
            or factor <= 0
        ):
            raise OrchestrationError(f"invalid source segment bounds/factor for {base}: {item!r}")
        segments.append({
            "source": str(item.get("source")),
            "marketSymbol": str(item.get("marketSymbol")),
            "priceFactor": factor,
            "start": segment_start,
            "end": segment_end,
        })
    ranges: list[dict[str, Any]] = []
    for raw in action["estimatedRetrieval"].get("boundedApiRanges", []):
        source, symbol = str(raw["source"]), str(raw["marketSymbol"])
        start = bootstrap.parse_iso_ms(raw.get("start"))
        end = bootstrap.parse_iso_ms(raw.get("end"))
        if (
            start is None
            or end is None
            or end <= start
            or start % INTERVAL_MS
            or end % INTERVAL_MS
        ):
            raise OrchestrationError(f"invalid API repair range for {base}: {raw!r}")
        owners = [
            item for item in segments
            if item["source"] == source
            and item["marketSymbol"] == symbol
            and item["start"] <= start
            and end <= item["end"]
        ]
        if len(owners) != 1:
            raise OrchestrationError(
                f"API range is not an exact subset of one source segment: {base}/{raw!r}"
            )
        factor = float(owners[0]["priceFactor"])
        minutes = (end - start) // INTERVAL_MS
        logical_pages = math.ceil(minutes / LOGICAL_PAGE_SIZE)
        declared = int(raw.get("pageUpperBound", -1))
        if logical_pages != declared:
            raise OrchestrationError(
                f"logical API page estimate drift for {base}: declared {declared}, computed {logical_pages}"
            )
        jobs = partition_api_range(source, symbol, start, end, factor)
        ranges.append({
            "baseSymbol": base,
            "source": source,
            "marketSymbol": symbol,
            "priceFactor": factor,
            "start": bootstrap.iso_ms(start),
            "end": bootstrap.iso_ms(end),
            "reason": str(raw.get("reason") or "bounded-repair"),
            "logicalPageUpperBound": logical_pages,
            "requestJobUpperBound": len(jobs),
            "physicalRequestUpperBound": len(jobs) * MAX_HTTP_ATTEMPTS_PER_API_JOB,
            "maximumHttpAttemptsPerJob": MAX_HTTP_ATTEMPTS_PER_API_JOB,
            "physicalPageSize": builder.OKX_USABLE_PAGE_SIZE if _api_source(source) == "okx" else LOGICAL_PAGE_SIZE,
            "requestContractSha256": sha256_json(jobs),
            "firstCanonicalUrl": jobs[0]["canonicalUrl"] if jobs else None,
            "lastCanonicalUrl": jobs[-1]["canonicalUrl"] if jobs else None,
        })
    ordered = sorted(ranges, key=lambda item: bootstrap.parse_iso_ms(item["start"]) or -1)
    for previous, following in zip(ordered, ordered[1:]):
        previous_end = bootstrap.parse_iso_ms(previous["end"])
        following_start = bootstrap.parse_iso_ms(following["start"])
        if previous_end is None or following_start is None or following_start < previous_end:
            raise OrchestrationError(f"overlapping/invalid API repair ranges for {base}")
    return ranges


def _okx_manifest_requests(archive_jobs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_contract: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    for job in archive_jobs:
        if job["source"] not in OKX_SOURCES:
            continue
        key = (str(job["marketSymbol"]), str(job["instType"]), str(job["instFamily"]))
        by_contract[key].add(str(job["month"]))
    requests: list[dict[str, Any]] = []
    for (symbol, inst_type, family), months in sorted(by_contract.items()):
        for batch in okx.month_batches(months):
            payload = okx.download_payload(
                family, batch, inst_type=inst_type, market_symbol=symbol
            )
            key = sha256_json(payload)
            requests.append({
                "method": "POST",
                "url": okx.DOWNLOAD_LINK_URL,
                "marketSymbol": symbol,
                "instType": inst_type,
                "instFamily": family,
                "months": batch,
                "payload": payload,
                "canonicalPayloadSha256": key,
                "manifestCacheRelativePath": f"manifests/{key}.json",
            })
    return requests


def _blocked_action(action: dict[str, Any]) -> dict[str, Any]:
    retrieval = action.get("estimatedRetrieval", {})
    return {
        "baseSymbol": str(action["baseSymbol"]).upper(),
        "kind": action.get("kind"),
        "status": action.get("status"),
        "blockedReason": action.get("blockedReason"),
        "sourceSegments": action.get("sourceSegments", []),
        "logicalApiPageUpperBound": int(retrieval.get("apiPageUpperBoundForNonArchiveSegments", 0)),
        "boundedApiRanges": retrieval.get("boundedApiRanges", []),
        "archivePackageUpperBound": int(retrieval.get("archivePackageUpperBound", 0)),
        "requiredResolution": action.get("unresolvedEvidence", []),
    }


def audit_existing_tools() -> dict[str, Any]:
    """Document the exact safe function boundary used by this orchestrator."""
    return {
        "prefetch_binance_archives.py": {
            "stageIndexFunction": "build_jobs(index, symbols=..., now_ms=...)",
            "cliStageSafe": False,
            "reason": "CLI reads the formal INDEX_PATH; function API accepts a supplied index",
        },
        "prefetch_okx_archives.py": {
            "stageIndexFunction": "build_plan(index, requested_symbols)",
            "cliStageSafe": False,
            "offlinePlanSafe": False,
            "reason": "build_plan resolves live instrument/download manifests",
        },
        "backfill_binance_archives.py": {
            "customRootApply": False,
            "planningFunction": "archive_jobs(frame, now_ms)",
            "reason": "CLI/cache defaults are formal/global; orchestrator patches only the cache root in-process",
        },
        "backfill_okx_archives.py": {
            "customRootApply": True,
            "supports": ["SWAP", "SPOT"],
            "planningFunction": "archive_jobs_for_frame(base, frame, now_ms)",
        },
        "apply_cached_archives.py": {
            "customStageRoot": True,
            "customStageIndex": True,
            "offline": True,
            "wrapperHardening": "unavailable/missing packages are rejected by the SHA lock before apply",
        },
        "repair_history_gaps.py": {
            "customStageRoot": False,
            "reusedFunctions": ["stream_continuity_scan", "fetch_jobs_to_store"],
            "wrapperHardening": "stage paths and allowed ranges are supplied here; formal ROOT is never passed",
        },
    }


def build_orchestration(
    plan_path: Path,
    expected_plan_sha256: str,
    *,
    workspace_root: Path = ROOT,
    stage_root: Path | None = None,
    binance_cache_root: Path = binance.CACHE_ROOT,
    okx_cache_root: Path = okx.CACHE_ROOT,
    manifest_root: Path = okx.MANIFEST_CACHE_ROOT,
) -> dict[str, Any]:
    toolchain = build_toolchain_binding(workspace_root=workspace_root)
    plan, plan_sha = validate_bootstrap_plan(
        plan_path, expected_plan_sha256, workspace_root=workspace_root
    )
    endpoint_ms = bootstrap.parse_iso_ms(plan["inputs"].get("historySnapshotEndpoint"))
    if endpoint_ms is None:
        raise OrchestrationError("bootstrap plan has no frozen snapshot endpoint")
    ready = [item for item in plan["actions"] if item.get("status") == "ready"]
    unresolved = [item for item in plan["actions"] if item.get("status") != "ready"]
    documented_source_gaps = [
        copy.deepcopy(gap)
        for action in ready
        for gap in action.get("documentedSourceGaps", [])
    ]
    archive_jobs: list[dict[str, Any]] = []
    daily_archive_jobs: list[dict[str, Any]] = []
    api_ranges: list[dict[str, Any]] = []
    for action in ready:
        archive_jobs.extend(_archive_jobs_for_action(action, endpoint_ms))
        daily_archive_jobs.extend(_daily_archive_jobs_for_action(action, endpoint_ms))
        api_ranges.extend(_api_ranges_for_action(action))
    logical_pages = sum(int(item["logicalPageUpperBound"]) for item in api_ranges)
    max_range = max((int(item["logicalPageUpperBound"]) for item in api_ranges), default=0)
    if logical_pages > GLOBAL_LOGICAL_API_PAGE_CAP:
        raise OrchestrationError(
            f"ready API plan exceeds global logical cap: {logical_pages}>{GLOBAL_LOGICAL_API_PAGE_CAP}"
        )
    if max_range > MAX_SINGLE_LOGICAL_API_RANGE:
        raise OrchestrationError(
            f"ready API range exceeds single-range logical cap: {max_range}>{MAX_SINGLE_LOGICAL_API_RANGE}"
        )

    # Historic delistings are complete only if their terminal calendar package
    # remains explicitly planned.  This guards the three rare archive tails
    # against a generic "completed months only" filter dropping the last file.
    archive_keys = {
        (item["baseSymbol"], item["source"], item["marketSymbol"], item["month"])
        for item in archive_jobs
    }
    terminal_expectations = {
        "AIDOGE": ("okx", "AIDOGE-USDT-SWAP", "2025-08"),
        "STARL": ("okx", "STARL-USDT-SWAP", "2024-05"),
        "MSN": ("okx", "MSN-USDT-SWAP", "2024-08"),
    }
    ready_bases = {str(item["baseSymbol"]).upper() for item in ready}
    for base, (source, symbol, month) in terminal_expectations.items():
        if base in ready_bases and (base, source, symbol, month) not in archive_keys:
            raise OrchestrationError(f"terminal archive package was omitted: {base}/{month}")

    stage_index_path: Path | None = None
    stage_index_sha: str | None = None
    resolved_stage: Path | None = None
    if stage_root is not None:
        resolved_stage = safe_stage_root(stage_root, workspace_root)
        stage_index_path = confined_stage_path(
            resolved_stage,
            resolved_stage / "public" / "data" / "history" / "index.json",
            "staging index",
        )
        if not stage_index_path.is_file():
            raise OrchestrationError(f"staging index is missing: {stage_index_path}")
        stage_index = read_json(stage_index_path)
        bootstrap_binding = stage_index.get("bootstrap", {})
        if (
            bootstrap_binding.get("isolated") is not True
            or str(bootstrap_binding.get("planSha256", "")).lower() != plan_sha
            or str(bootstrap_binding.get("formalIndexSha256", "")).lower()
            != str(plan["inputs"]["indexSha256"]).lower()
        ):
            raise OrchestrationError("staging index is not bound to this bootstrap plan")
        staged_bases = set(stage_index.get("symbols", {}))
        if staged_bases != ready_bases:
            raise OrchestrationError(
                f"staging ready-base coverage mismatch: missing={sorted(ready_bases-staged_bases)}, "
                f"extra={sorted(staged_bases-ready_bases)}"
            )
        stage_index_sha = sha256_file(stage_index_path)

    manifest_requests = _okx_manifest_requests(archive_jobs)
    blocked = [_blocked_action(item) for item in unresolved]
    prefix_actions = [
        {
            "baseSymbol": str(item["baseSymbol"]).upper(),
            "status": item.get("status"),
            "blockedReason": item.get("blockedReason"),
        }
        for item in plan["actions"]
        if item.get("kind") == "extend_1m_prefix"
    ]
    prefix_bases = {item["baseSymbol"] for item in prefix_actions}
    for required in ("TON", "USTC"):
        if required in {str(item["baseSymbol"]).upper() for item in plan["actions"]} and required not in prefix_bases:
            raise OrchestrationError(f"required prefix action disappeared from coverage: {required}")

    monthly_by_source = Counter(item["source"] for item in archive_jobs)
    daily_by_source = Counter(item["source"] for item in daily_archive_jobs)
    by_source = monthly_by_source + daily_by_source
    request_jobs = sum(int(item["requestJobUpperBound"]) for item in api_ranges)
    physical_requests = sum(int(item["physicalRequestUpperBound"]) for item in api_ranges)
    return {
        "schemaVersion": ORCHESTRATION_SCHEMA,
        "generatedAt": utc_now(),
        "toolchain": toolchain,
        "bootstrapPlan": {
            "path": str(plan_path.resolve()),
            "sha256": plan_sha,
            "schemaVersion": plan["schemaVersion"],
            "generatedAt": plan.get("generatedAt"),
        },
        "frozenInputs": copy.deepcopy(plan["inputs"]),
        "formalHistory": {
            "indexPath": str(_input_path(workspace_root, plan["inputs"]["indexPath"], "formal index")),
            "indexSha256": str(plan["inputs"]["indexSha256"]).lower(),
            "mutationAllowed": False,
        },
        "staging": {
            "root": str(resolved_stage) if resolved_stage else None,
            "indexPath": str(stage_index_path) if stage_index_path else None,
            "initialIndexSha256": stage_index_sha,
            "isolated": True,
        },
        "cacheRoots": {
            "binance": str(binance_cache_root.resolve()),
            "okx": str(okx_cache_root.resolve()),
            "okxManifests": str(manifest_root.resolve()),
        },
        "policies": {
            "archiveFirst": True,
            "missingCache": "fatal",
            "negativeArchiveEvidence": "fatal-unless-exact-frozen-documented-unavailable",
            "documentedSourceGapPolicySha256": sha256_json(
                plan["policies"].get("documentedSourceGapPolicy")
            ),
            "okxExactDuplicatePolicySha256": bootstrap.okx_exact_policy.policy_sha256(),
            "okxExactDuplicateEvidenceSha256": plan["inputs"]["okxExactDuplicateEvidence"]["sha256"],
            "okxExactDuplicateEvidenceBundleSha256": (
                plan["inputs"]["okxExactDuplicateEvidence"]["bundleSha256"]
            ),
            "cacheIntegrity": "SHA-256 lock plus strict archive parser",
            "archiveMerge": "offline-existing-row-wins",
            "apiRepair": "only explicitly declared half-open ranges",
            "logicalApiPageSize": LOGICAL_PAGE_SIZE,
            "maximumSingleLogicalApiRange": MAX_SINGLE_LOGICAL_API_RANGE,
            "maximumGlobalLogicalApiPages": GLOBAL_LOGICAL_API_PAGE_CAP,
            "physicalOkxRequestPageSize": builder.OKX_USABLE_PAGE_SIZE,
            "formalPublish": "prohibited; emit bound plan only",
        },
        "readyBases": sorted(ready_bases),
        "archiveJobs": archive_jobs,
        "dailyArchiveJobs": daily_archive_jobs,
        "okxManifestRequests": manifest_requests,
        "boundedApiRepairs": api_ranges,
        "documentedSourceGaps": documented_source_gaps,
        "blockedActions": blocked,
        "coverage": {
            "allActionBases": sorted(str(item["baseSymbol"]).upper() for item in plan["actions"]),
            "readyActionBases": sorted(ready_bases),
            "blockedActionBases": sorted(item["baseSymbol"] for item in blocked),
            "prefixActions": prefix_actions,
            "rareTerminalPackages": terminal_expectations,
        },
        "cost": {
            "readyFrames": len(ready),
            "blockedFrames": len(unresolved),
            "archivePackages": len(archive_jobs) + len(daily_archive_jobs),
            "monthlyArchivePackages": len(archive_jobs),
            "dailyArchivePackages": len(daily_archive_jobs),
            "archivePackagesBySource": dict(sorted(by_source.items())),
            "monthlyArchivePackagesBySource": dict(sorted(monthly_by_source.items())),
            "dailyArchivePackagesBySource": dict(sorted(daily_by_source.items())),
            "okxManifestRequests": len(manifest_requests),
            "logicalApiPages": logical_pages,
            "apiRequestJobs": request_jobs,
            "physicalApiRequests": physical_requests,
            "maximumHttpAttemptsPerApiJob": MAX_HTTP_ATTEMPTS_PER_API_JOB,
            "documentedUnavailableMonthlyPackages": sum(
                len(item.get("unavailableMonthlyPackages", []))
                for item in documented_source_gaps
            ),
            "downloadBytes": "unknown-until-verified-manifests-and-responses",
        },
        "toolAudit": audit_existing_tools(),
        "phaseOrder": [
            "init-stage",
            "prefetch-archives-explicit-network",
            "lock-cache-offline",
            "apply-archives-offline",
            "repair-declared-api-ranges-explicit-network",
            "validate-and-bind-plan",
            "separate-explicit-formal-apply",
        ],
    }


def _initial_state(orchestration_path: Path, orchestration: dict[str, Any]) -> dict[str, Any]:
    toolchain_sha = verify_toolchain_binding(orchestration.get("toolchain"))
    stage_index = Path(orchestration["staging"]["indexPath"])
    return {
        "schemaVersion": STATE_SCHEMA,
        "updatedAt": utc_now(),
        "phase": "initialized",
        "orchestrationPath": str(orchestration_path.resolve()),
        "orchestrationSha256": sha256_file(orchestration_path),
        "toolchainBundleSha256": toolchain_sha,
        "bootstrapPlanSha256": orchestration["bootstrapPlan"]["sha256"],
        "formalIndexSha256": orchestration["formalHistory"]["indexSha256"],
        "lastStageIndexSha256": sha256_file(stage_index),
        "cacheLockPath": None,
        "cacheLockSha256": None,
        "prefetchReportPath": None,
        "prefetchReportSha256": None,
        "archiveReportPath": None,
        "archiveReportSha256": None,
        "archiveSummary": None,
        "repairPlanPath": None,
        "repairPlanSha256": None,
        "repairPlanReportPath": None,
        "repairPlanReportSha256": None,
        "repairAuthorizationPath": None,
        "repairAuthorizationSha256": None,
        "repairExecutionId": None,
        "repairAuthorizedStateSha256": None,
        "repairExecutionIntentPath": None,
        "repairExecutionIntentSha256": None,
        "repairLedgerManifestPath": None,
        "repairLedgerManifestSha256": None,
        "repairResolutionOverlayPath": None,
        "repairResolutionOverlaySha256": None,
        "apiReportPath": None,
        "apiReportSha256": None,
        "completedApiBases": [],
        "boundPlanPath": None,
        "boundPlanSha256": None,
        "pendingStageIndexSha256": None,
        "pendingStageIndexPhase": None,
    }


def init_stage(
    plan_path: Path,
    expected_plan_sha256: str,
    stage_root: Path,
    *,
    workspace_root: Path = ROOT,
) -> dict[str, Any]:
    """Create a new bootstrap stage, immutable orchestration, and mutable state."""
    resolved_stage = safe_stage_root(stage_root, workspace_root)
    initial_toolchain = build_toolchain_binding(workspace_root=workspace_root)
    validate_bootstrap_plan(plan_path, expected_plan_sha256, workspace_root=workspace_root)
    bootstrap.prepare_staging(plan_path.resolve(), resolved_stage)
    orchestration = build_orchestration(
        plan_path,
        expected_plan_sha256,
        workspace_root=workspace_root,
        stage_root=resolved_stage,
    )
    if orchestration.get("toolchain") != initial_toolchain:
        raise OrchestrationError("orchestration toolchain changed while stage was initialized")
    verify_toolchain_binding(orchestration["toolchain"], workspace_root=workspace_root)
    orchestration_path = resolved_stage / ORCHESTRATION_NAME
    state_path = resolved_stage / STATE_NAME
    write_json_atomic(orchestration_path, orchestration)
    write_json_atomic(state_path, _initial_state(orchestration_path, orchestration))
    _write_bytes_atomic(
        resolved_stage / API_REPAIR_EXECUTION_LOCK_NAME,
        b"\0",
    )
    return {
        "stageRoot": str(resolved_stage),
        "orchestrationPath": str(orchestration_path),
        "orchestrationSha256": sha256_file(orchestration_path),
        "statePath": str(state_path),
        "readyFrames": len(orchestration["readyBases"]),
    }


def _validate_stage_index_contract(
    orchestration: dict[str, Any],
    stage_index: dict[str, Any],
    *,
    expected_source_segments_by_base: dict[str, list[dict[str, Any]]] | None = None,
) -> None:
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    records = stage_index.get("symbols")
    if not isinstance(records, dict) or set(records) != set(orchestration["readyBases"]):
        raise OrchestrationError("staging index ready-base contract drifted")
    plan = read_json(Path(orchestration["bootstrapPlan"]["path"]))
    ready = {
        str(action["baseSymbol"]).upper(): action
        for action in plan.get("actions", [])
        if action.get("status") == "ready"
    }
    if set(ready) != set(records):
        raise OrchestrationError("staging index no longer covers the frozen ready plan")
    bound_keys = (
        "file", "source", "marketSymbol", "priceFactor", "requestedStart",
        "requestedEnd", "sourceSegmentationVersion",
        "documentedSourceGaps",
    )
    if (
        expected_source_segments_by_base is not None
        and set(expected_source_segments_by_base) != set(records)
    ):
        raise OrchestrationError(
            "v9 effective source-segment authority lost ready-base coverage"
        )
    for base, action in ready.items():
        if not BASE_SYMBOL_PATTERN.fullmatch(base):
            raise OrchestrationError(f"unsafe staging base symbol: {base!r}")
        record = records[base]
        frame = record.get("timeframes", {}).get(TIMEFRAME) if isinstance(record, dict) else None
        template = action.get("frameTemplate")
        if not isinstance(frame, dict) or not isinstance(template, dict):
            raise OrchestrationError(f"staging frame disappeared: {base}")
        for key in bound_keys:
            if frame.get(key) != template.get(key):
                raise OrchestrationError(f"staging frame contract drifted: {base}/{key}")
        expected_source_segments = (
            template.get("sourceSegments")
            if expected_source_segments_by_base is None
            else expected_source_segments_by_base[base]
        )
        if frame.get("sourceSegments") != expected_source_segments:
            raise OrchestrationError(
                f"staging frame contract drifted: {base}/sourceSegments"
            )
        history = okx.history_path(base, frame, stage_root)
        confined_stage_path(stage_root, history, f"staging history for {base}")


def _validate_stage_history_bounds(
    orchestration: dict[str, Any], stage_index: dict[str, Any]
) -> dict[str, Any]:
    """Stream every ready frame and reject any row outside its frozen bounds.

    Archive application is allowed to leave a leading or trailing gap for an
    explicitly planned API repair.  It is never allowed to retain rows before
    ``requestedStart`` or after ``requestedEnd``.  Checking every row here is
    deliberate: first/last metadata alone must not authorize a malformed or
    unsorted history body.
    """
    _validate_stage_index_contract(orchestration, stage_index)
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    audits: list[dict[str, Any]] = []
    total_rows = 0
    for base in orchestration["readyBases"]:
        frame = stage_index["symbols"][base]["timeframes"][TIMEFRAME]
        requested_start = bootstrap.parse_iso_ms(frame.get("requestedStart"))
        requested_end = bootstrap.parse_iso_ms(frame.get("requestedEnd"))
        if (
            requested_start is None
            or requested_end is None
            or requested_start % INTERVAL_MS
            or requested_end % INTERVAL_MS
            or requested_end < requested_start
        ):
            raise OrchestrationError(f"stage frame has invalid requested bounds: {base}")
        history_path = confined_stage_path(
            stage_root,
            okx.history_path(base, frame, stage_root),
            f"staging history bounds for {base}",
        )
        if not history_path.is_file():
            raise OrchestrationError(f"stage history is missing before boundary gate: {base}")
        count = 0
        first_ms: int | None = None
        last_ms: int | None = None
        try:
            for row in stream_merge.iter_json_array(history_path):
                bootstrap.validate_normalized_candle(row)
                timestamp_ms = (
                    stream_merge.candle_timestamp(row, f"staging history {base}") * 1000
                )
                if last_ms is not None and timestamp_ms <= last_ms:
                    raise ValueError("timestamps are not strictly increasing")
                if timestamp_ms < requested_start or timestamp_ms > requested_end:
                    raise OrchestrationError(
                        f"stage history row is outside requested bounds: {base}: "
                        f"{bootstrap.iso_ms(timestamp_ms)} not in "
                        f"[{bootstrap.iso_ms(requested_start)}, "
                        f"{bootstrap.iso_ms(requested_end)}]"
                    )
                if first_ms is None:
                    first_ms = timestamp_ms
                last_ms = timestamp_ms
                count += 1
        except OrchestrationError:
            raise
        except (OSError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise OrchestrationError(
                f"stage history failed strict boundary/order validation: {base}"
            ) from error
        if not count or first_ms is None or last_ms is None:
            raise OrchestrationError(f"stage history is empty before boundary gate: {base}")
        if (
            frame.get("count") != count
            or bootstrap.parse_iso_ms(frame.get("start")) != first_ms
            or bootstrap.parse_iso_ms(frame.get("end")) != last_ms
        ):
            raise OrchestrationError(
                f"stage history index metadata does not match its body: {base}"
            )
        total_rows += count
        audits.append({
            "baseSymbol": base,
            "count": count,
            "start": bootstrap.iso_ms(first_ms),
            "end": bootstrap.iso_ms(last_ms),
        })
    return {
        "validatedFrames": len(audits),
        "validatedRows": total_rows,
        "reports": audits,
    }


def _validate_archive_journal_confinement(
    journal_path: Path,
    stage_root: Path,
    stage_index_path: Path,
    report_path: Path,
) -> dict[str, Any] | None:
    """Validate all rollback paths before the generic recovery helper sees them."""
    journal_path = confined_stage_path(stage_root, journal_path, "archive transaction journal")
    if not journal_path.is_file():
        return None
    journal = read_json(journal_path)
    files = journal.get("files") if isinstance(journal, dict) else None
    if (
        journal.get("version") != 1
        or journal.get("status") not in {"prepared", "committed"}
        or not isinstance(files, list)
        or len(files) != 3
    ):
        raise OrchestrationError(f"invalid archive recovery journal: {journal_path}")

    expected_index = confined_stage_path(stage_root, stage_index_path, "staging index")
    expected_report = confined_stage_path(stage_root, report_path, "archive report")
    history_root = confined_stage_path(
        stage_root,
        stage_root / "public" / "data" / "history",
        "staging history root",
    )
    destinations: set[Path] = set()
    history_destinations: list[Path] = []
    for item in files:
        if not isinstance(item, dict) or set(item) != {
            "destination", "staged", "backup", "existed"
        }:
            raise OrchestrationError(f"invalid archive rollback entry: {journal_path}")
        destination = confined_stage_path(
            stage_root, Path(str(item["destination"])), "archive rollback destination"
        )
        staged = confined_stage_path(
            stage_root, Path(str(item["staged"])), "archive rollback staged file"
        )
        backup_value = item.get("backup")
        backup = (
            confined_stage_path(
                stage_root, Path(str(backup_value)), "archive rollback backup"
            )
            if backup_value
            else None
        )
        if destination in destinations:
            raise OrchestrationError(f"duplicate archive rollback destination: {destination}")
        destinations.add(destination)
        if staged.parent != destination.parent:
            raise OrchestrationError("archive rollback staged file left its destination directory")
        if backup is not None and backup.parent != destination.parent:
            raise OrchestrationError("archive rollback backup left its destination directory")
        if destination not in {expected_index, expected_report}:
            try:
                relative = destination.relative_to(history_root)
            except ValueError as error:
                raise OrchestrationError(
                    f"archive rollback destination is not an authorized stage file: {destination}"
                ) from error
            if (
                len(relative.parts) != 2
                or relative.parts[1] != "1m.json"
                or not BASE_SYMBOL_PATTERN.fullmatch(relative.parts[0])
            ):
                raise OrchestrationError(
                    f"archive rollback history destination is malformed: {destination}"
                )
            history_destinations.append(destination)
    if destinations != {expected_index, expected_report, *history_destinations} or len(history_destinations) != 1:
        raise OrchestrationError("archive rollback journal does not contain one history/index/report checkpoint")
    return journal


def _recover_state_index_commit(
    state_path: Path,
    state: dict[str, Any],
    stage_index_path: Path,
) -> dict[str, Any]:
    actual = sha256_file(stage_index_path)
    last = str(state.get("lastStageIndexSha256", "")).lower()
    pending = state.get("pendingStageIndexSha256")
    if pending:
        pending = str(pending).lower()
        if actual == pending:
            state["lastStageIndexSha256"] = actual
            state["phase"] = state.get("pendingStageIndexPhase") or state.get("phase")
        elif actual != last:
            raise OrchestrationError("staging index matches neither committed nor pending SHA")
        state["pendingStageIndexSha256"] = None
        state["pendingStageIndexPhase"] = None
        state["updatedAt"] = utc_now()
        write_json_atomic(state_path, state)
        return state
    if actual != last:
        raise OrchestrationError("staging index drifted outside the recoverable orchestrator")
    return state


def _commit_stage_index(
    stage_index_path: Path,
    new_index: dict[str, Any],
    state_path: Path,
    state: dict[str, Any],
    *,
    next_phase: str,
    state_updates: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Two-document recovery protocol: authorize index SHA before replacement."""
    expected = serialized_json_sha256(new_index)
    pending_state = copy.deepcopy(state)
    pending_state.update(state_updates or {})
    pending_state.update({
        "updatedAt": utc_now(),
        "pendingStageIndexSha256": expected,
        "pendingStageIndexPhase": next_phase,
    })
    write_json_atomic(state_path, pending_state)
    write_json_atomic(stage_index_path, new_index)
    actual = sha256_file(stage_index_path)
    if actual != expected:
        raise OrchestrationError(
            f"staging index serialization SHA mismatch: expected {expected}, got {actual}"
        )
    pending_state.update({
        "updatedAt": utc_now(),
        "phase": next_phase,
        "lastStageIndexSha256": actual,
        "pendingStageIndexSha256": None,
        "pendingStageIndexPhase": None,
    })
    write_json_atomic(state_path, pending_state)
    return pending_state


def _load_runtime(
    orchestration_path: Path,
    state_path: Path,
    *,
    read_only: bool = False,
    allow_formal_publish_adoption: bool = False,
    api_mutex_capability: _ApiMutexCapability | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    if api_mutex_capability is None:
        if not read_only:
            preflight = read_json(orchestration_path)
            if preflight.get("schemaVersion") != ORCHESTRATION_SCHEMA:
                raise OrchestrationError("unsupported staging orchestration schema")
            verify_toolchain_binding(preflight.get("toolchain"))
            raise OrchestrationError(
                "mutating runtime entry requires a held API mutex capability"
            )
        mutex_path = _api_mutex_path_for_orchestration(orchestration_path)
        if not mutex_path.is_file():
            preflight = read_json(orchestration_path)
            if preflight.get("schemaVersion") != ORCHESTRATION_SCHEMA:
                raise OrchestrationError("unsupported staging orchestration schema")
            verify_toolchain_binding(preflight.get("toolchain"))
            raise OrchestrationError("initialized v8 stage is missing its fixed API mutex")
        with _api_execution_mutex(mutex_path, create=False) as capability:
            return _load_runtime(
                orchestration_path,
                state_path,
                read_only=True,
                allow_formal_publish_adoption=allow_formal_publish_adoption,
                api_mutex_capability=capability,
            )
    orchestration, orchestration_sha, _orchestration_bytes = _stable_read_json_binding(
        orchestration_path,
        label="staging orchestration plan",
        root=ROOT,
    )
    if orchestration.get("schemaVersion") != ORCHESTRATION_SCHEMA:
        raise OrchestrationError("unsupported staging orchestration schema")
    # This must run before the mutable state is read and before any recovery,
    # network, cache, stage, or formal write can occur.  Older stages without a
    # source bundle therefore fail closed under newer toolchain bytes.
    toolchain_sha = verify_toolchain_binding(orchestration.get("toolchain"))
    provisional_stage_root = safe_stage_root(
        Path(orchestration["staging"]["root"]), ROOT
    )
    state, _state_sha, _state_bytes = _stable_read_json_binding(
        state_path,
        label="staging orchestration state",
        root=provisional_stage_root,
    )
    if state.get("schemaVersion") != STATE_SCHEMA:
        raise OrchestrationError("unsupported staging state schema")
    if str(state.get("orchestrationSha256", "")).lower() != orchestration_sha:
        raise OrchestrationError("mutable state is not bound to this orchestration plan")
    if str(state.get("toolchainBundleSha256", "")).lower() != toolchain_sha:
        raise OrchestrationError("mutable state is not bound to this toolchain bundle")
    # Close the state-read window before any recoverable state/index mutation.
    verify_toolchain_binding(orchestration["toolchain"])
    stage_root = provisional_stage_root
    _require_api_mutex_capability(api_mutex_capability, stage_root)
    orchestration_path = confined_stage_path(
        stage_root, orchestration_path, "orchestration plan"
    )
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    if str(state.get("orchestrationPath")) != str(orchestration_path):
        raise OrchestrationError("mutable state points at another orchestration plan")
    stage_index = confined_stage_path(
        stage_root, Path(orchestration["staging"]["indexPath"]), "staging index"
    )
    canonical_stage_index = confined_stage_path(
        stage_root,
        stage_root / "public" / "data" / "history" / "index.json",
        "canonical staging index",
    )
    if stage_index != canonical_stage_index:
        raise OrchestrationError("staging index is not the canonical isolated index")
    if not stage_index.is_file():
        raise OrchestrationError(f"staging index is missing: {stage_index}")
    journal_path = confined_stage_path(
        stage_root, stage_root / ARCHIVE_JOURNAL_NAME, "archive transaction journal"
    )
    archive_report = confined_stage_path(
        stage_root, stage_root / ARCHIVE_REPORT_NAME, "archive apply report"
    )
    journal = _validate_archive_journal_confinement(
        journal_path, stage_root, stage_index, archive_report
    )
    if journal is not None:
        if read_only:
            raise OrchestrationError(
                "read-only runtime entry refuses a pending archive recovery journal"
            )
        if journal.get("status") == "prepared" and state.get("phase") != "archive-apply-running":
            raise OrchestrationError(
                "prepared archive rollback journal is inconsistent with orchestration state"
            )
        combined.recover_pending_transaction(journal_path)
    api_journal_path = confined_stage_path(
        stage_root, stage_root / API_REPAIR_JOURNAL_NAME, "API repair transaction journal"
    )
    if api_journal_path.is_file():
        if read_only:
            raise OrchestrationError(
                "read-only runtime entry refuses a pending API repair transaction journal"
            )
        _recover_api_repair_transaction(
            api_journal_path,
            orchestration,
            state_path,
            stage_index,
            api_mutex_capability=api_mutex_capability,
        )
        # The transaction includes the state document.  Always reload and
        # re-check its immutable bindings after a rollback or committed cleanup.
        state, _state_sha, _state_bytes = _stable_read_json_binding(
            state_path,
            label="recovered API repair orchestration state",
            root=stage_root,
        )
        if (
            state.get("schemaVersion") != STATE_SCHEMA
            or str(state.get("orchestrationSha256", "")).lower() != orchestration_sha
            or str(state.get("toolchainBundleSha256", "")).lower() != toolchain_sha
        ):
            raise OrchestrationError("recovered API repair state binding is invalid")
    v9_api_journal_path = confined_stage_path(
        stage_root,
        stage_root / V9_API_REPAIR_JOURNAL_NAME,
        "v9 API repair transaction journal",
    )
    if v9_api_journal_path.is_file():
        if read_only:
            raise OrchestrationError(
                "read-only runtime entry refuses a pending v9 API repair transaction journal"
            )
        _recover_v9_api_repair_transaction(
            v9_api_journal_path,
            orchestration,
            state_path,
            stage_index,
            api_mutex_capability=api_mutex_capability,
        )
        state, _state_sha, _state_bytes = _stable_read_json_binding(
            state_path,
            label="recovered v9 API repair orchestration state",
            root=stage_root,
        )
        if (
            state.get("schemaVersion") != STATE_SCHEMA
            or str(state.get("orchestrationSha256", "")).lower() != orchestration_sha
            or str(state.get("toolchainBundleSha256", "")).lower() != toolchain_sha
        ):
            raise OrchestrationError("recovered v9 API repair state binding is invalid")
    if state.get("phase") == "archive-apply-running":
        if read_only:
            raise OrchestrationError(
                "read-only runtime entry refuses archive-apply recovery"
            )
        # The combined apply has its own rollback journal and per-frame atomic
        # checkpoints.  Finish any rollback first, then adopt only an index
        # whose immutable frame contracts still match the frozen plan.
        recovered_index, _recovered_index_sha, _recovered_index_bytes = (
            _stable_read_json_binding(
                stage_index,
                label="archive-recovered staging index",
                root=stage_root,
            )
        )
        _validate_stage_index_contract(orchestration, recovered_index)
        state.update({
            "updatedAt": utc_now(),
            "phase": "archive-apply-incomplete",
            "lastStageIndexSha256": _recovered_index_sha,
        })
        write_json_atomic(state_path, state)
    if read_only:
        if state.get("pendingStageIndexSha256") is not None:
            raise OrchestrationError(
                "read-only runtime entry refuses a pending stage-index commit"
            )
        stable_stage_index, _stable_stage_index_sha, _stable_stage_index_bytes = (
            _stable_read_json_binding(
                stage_index,
                label="read-only staging index",
                root=stage_root,
                expected_sha256=str(state.get("lastStageIndexSha256", "")),
            )
        )
    else:
        state = _recover_state_index_commit(state_path, state, stage_index)
        stable_stage_index, _stable_stage_index_sha, _stable_stage_index_bytes = (
            _stable_read_json_binding(
                stage_index,
                label="mutable staging index",
                root=stage_root,
                expected_sha256=str(state.get("lastStageIndexSha256", "")),
            )
        )
    expected_v9_source_segments: dict[str, list[dict[str, Any]]] | None = None
    if state.get("v9RepairPlanPath") and state.get("phase") in {
        "api-v9-repaired",
        "bound-plan-ready",
        "formal-publish-incomplete",
        "formal-published",
    }:
        if state.get("repairPlanPath"):
            raise OrchestrationError("stage cannot mix v8 and v9 repair authority")
        # A successful v9 transaction intentionally replaces discovery source
        # segments with the reviewed effective segmentation.  Rebuild that
        # authority from the completed plan/result/evidence graph before the
        # generic index contract gate; never accept the mutable index as its own
        # source-segment authority.
        (
            _v9_plan,
            _v9_result,
            _v9_overlay,
            _v9_publish_evidence,
            v9_graph_context,
        ) = _verify_completed_v9_api_repair_artifacts(orchestration, state)
        expected_v9_source_segments = v9_graph_context.get(
            "effectiveSourceSegmentsByBase"
        )
        if not isinstance(expected_v9_source_segments, dict):
            raise OrchestrationError(
                "completed v9 repair lost effective source-segment authority"
            )
    _validate_stage_index_contract(
        orchestration,
        stable_stage_index,
        expected_source_segments_by_base=expected_v9_source_segments,
    )
    formal_index = Path(orchestration["formalHistory"]["indexPath"])
    plan_path = Path(orchestration["bootstrapPlan"]["path"])
    validate_bootstrap_plan(
        plan_path,
        orchestration["bootstrapPlan"]["sha256"],
        workspace_root=ROOT,
    )
    formal_index_sha, _formal_index_bytes = _stable_hash_binding(
        formal_index,
        label="formal history index",
        root=ROOT,
    )
    formal_index_drifted = (
        formal_index_sha != orchestration["formalHistory"]["indexSha256"]
    )
    adoption_phase = state.get("phase") in {
        "bound-plan-ready",
        "formal-publish-incomplete",
    }
    if formal_index_drifted and not (
        allow_formal_publish_adoption and adoption_phase
    ):
        raise OrchestrationError("formal index drifted; frozen bootstrap plan must be regenerated")
    return orchestration, state


@contextmanager
def _binance_cache_root(cache_root: Path) -> Iterator[None]:
    """Temporarily route legacy helper globals to one explicit cache root."""
    previous = binance.CACHE_ROOT
    binance.CACHE_ROOT = cache_root.resolve()
    try:
        yield
    finally:
        binance.CACHE_ROOT = previous


@contextmanager
def _okx_manifest_root(manifest_root: Path) -> Iterator[None]:
    previous = okx.MANIFEST_CACHE_ROOT
    okx.MANIFEST_CACHE_ROOT = manifest_root.resolve()
    try:
        yield
    finally:
        okx.MANIFEST_CACHE_ROOT = previous


def _unique_archive_jobs(orchestration: dict[str, Any]) -> list[dict[str, Any]]:
    unique: dict[tuple[str, str, str], dict[str, Any]] = {}
    for job in orchestration["archiveJobs"]:
        key = (str(job["source"]), str(job["marketSymbol"]), str(job["month"]))
        previous = unique.setdefault(key, job)
        if (
            float(previous["priceFactor"]) != float(job["priceFactor"])
            or previous.get("expectedStatus") != job.get("expectedStatus")
            or previous.get("documentedGapId") != job.get("documentedGapId")
            or str(previous.get("url")) != str(job.get("url"))
        ):
            raise OrchestrationError(f"conflicting archive contracts: {key}")
    return [unique[key] for key in sorted(unique)]


def _unique_daily_archive_jobs(orchestration: dict[str, Any]) -> list[dict[str, Any]]:
    unique: dict[tuple[str, str, str], dict[str, Any]] = {}
    for job in orchestration.get("dailyArchiveJobs", []):
        key = (str(job["source"]), str(job["marketSymbol"]), str(job["date"]))
        previous = unique.setdefault(key, job)
        if (
            float(previous["priceFactor"]) != float(job["priceFactor"])
            or str(previous.get("url")) != str(job.get("url"))
        ):
            raise OrchestrationError(f"conflicting daily archive contract: {key}")
    return [unique[key] for key in sorted(unique)]


def _daily_bounds_ms(date: str) -> tuple[int, int]:
    try:
        parsed = datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except (TypeError, ValueError) as error:
        raise OrchestrationError(f"invalid Binance daily archive date: {date!r}") from error
    start = int(parsed.timestamp() * 1000)
    if parsed.strftime("%Y-%m-%d") != date:
        raise OrchestrationError(f"non-canonical Binance daily archive date: {date!r}")
    return start, start + DAY_MS


def _validated_daily_rows(
    payload: bytes, job: dict[str, Any]
) -> Iterator[dict[str, Any]]:
    """Parse one exact daily ZIP and reject rows outside its UTC date key."""
    start, end = _daily_bounds_ms(str(job["date"]))
    count = 0
    for row in binance.iter_archive(payload, float(job["priceFactor"]), TIMEFRAME):
        timestamp_ms = int(row["time"]) * 1000
        if not start <= timestamp_ms < end:
            raise OrchestrationError(
                f"Binance daily archive row escapes {job['date']}: {timestamp_ms}"
            )
        count += 1
        yield row
    if count < 1:
        raise OrchestrationError(f"Binance daily archive contains no rows: {job!r}")


def _load_cached_daily_payload(job: dict[str, Any], cache_root: Path) -> bytes:
    path = cache_root / str(job["cacheRelativePath"])
    expected = _binance_daily_cache_path(
        cache_root,
        str(job["source"]),
        str(job["marketSymbol"]),
        str(job["date"]),
    )
    if path.resolve() != expected.resolve():
        raise OrchestrationError(f"daily archive cache path drifted: {job!r}")
    try:
        return binance._load_cached_verified_artifact(path, str(job["url"]))
    except (OSError, RuntimeError, ValueError) as error:
        raise OrchestrationError(
            f"Binance daily cache failed strict verification: "
            f"{job['source']}/{job['marketSymbol']}/{job['date']}: {error}"
        ) from error


def _documented_unavailable_contracts(
    orchestration: dict[str, Any],
) -> dict[tuple[str, str, str], dict[str, Any]]:
    contracts: dict[tuple[str, str, str], dict[str, Any]] = {}
    for gap in orchestration.get("documentedSourceGaps", []):
        for item in gap.get("unavailableMonthlyPackages", []):
            key = (
                str(item.get("source")),
                str(item.get("marketSymbol")),
                str(item.get("month")),
            )
            expected_url = binance.archive_url(*key[:2], TIMEFRAME, key[2])
            if (
                item.get("timeframe") != TIMEFRAME
                or item.get("expectedStatus") != "documented-unavailable"
                or item.get("url") != expected_url
                or key in contracts
            ):
                raise OrchestrationError(
                    f"invalid/duplicate documented unavailable contract: {item!r}"
                )
            contracts[key] = {
                **item,
                "baseSymbol": str(gap.get("baseSymbol")).upper(),
                "documentedGapId": gap.get("id"),
            }
    return contracts


def _read_archive_report_snapshot(report_path: Path) -> tuple[dict[str, Any], str]:
    try:
        raw = report_path.read_bytes()
        payload = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise OrchestrationError("archive apply report is missing or invalid") from error
    if not isinstance(payload, dict):
        raise OrchestrationError("archive apply report is not an object")
    return payload, hashlib.sha256(raw).hexdigest()


def _validate_complete_archive_report(
    orchestration: dict[str, Any],
    payload: dict[str, Any],
    *,
    expected_summary: dict[str, Any] | None = None,
) -> None:
    reports = payload.get("reports")
    summary = payload.get("summary")
    ready = list(orchestration["readyBases"])
    if payload.get("status") != "complete":
        raise OrchestrationError("archive apply report is not marked complete")
    if not isinstance(reports, list) or not isinstance(summary, dict):
        raise OrchestrationError("archive apply report dropped reports/summary")
    bases = [str(item.get("base")) for item in reports if isinstance(item, dict)]
    if len(reports) != len(ready) or bases != ready or len(set(bases)) != len(ready):
        raise OrchestrationError("archive apply report does not cover ready bases exactly")
    unavailable_by_base: Counter[str] = Counter(
        str(item["baseSymbol"])
        for item in _documented_unavailable_contracts(orchestration).values()
    )
    for base, item in zip(ready, reports):
        if (
            not isinstance(item, dict)
            or item.get("status") != "complete"
            or item.get("errors") != []
            or int(item.get("missingPackages", -1)) != 0
            or int(item.get("unavailablePackages", -1)) != unavailable_by_base[base]
        ):
            raise OrchestrationError(f"archive apply report is not complete: {base}")
    try:
        recomputed = combined.summarize(reports, dry_run=False)
    except (KeyError, TypeError, ValueError) as error:
        raise OrchestrationError("archive apply report summary inputs are invalid") from error
    if summary != recomputed:
        raise OrchestrationError("archive apply report summary does not match its reports")
    if expected_summary is not None and summary != expected_summary:
        raise OrchestrationError("archive apply report does not match apply result summary")
    if (
        int(summary.get("plannedFrames", -1)) != len(ready)
        or int(summary.get("appliedFrames", -1)) != len(ready)
        or int(summary.get("failedFrames", -1)) != 0
        or int(summary.get("errors", -1)) != 0
        or int(summary.get("missingPackages", -1)) != 0
    ):
        raise OrchestrationError("archive apply report summary is not complete")


def _verify_archive_report_binding(
    orchestration: dict[str, Any], state: dict[str, Any]
) -> dict[str, Any]:
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    canonical = confined_stage_path(
        stage_root, stage_root / ARCHIVE_REPORT_NAME, "archive apply report"
    )
    if str(state.get("archiveReportPath")) != str(canonical.resolve()):
        raise OrchestrationError("state does not bind the canonical archive apply report")
    expected_sha = _require_sha(
        str(state.get("archiveReportSha256", "")), "archive apply report SHA-256"
    )
    payload, actual_sha = _read_archive_report_snapshot(canonical)
    if actual_sha != expected_sha:
        raise OrchestrationError("archive apply report drifted after archive application")
    _validate_complete_archive_report(
        orchestration, payload, expected_summary=state.get("archiveSummary")
    )
    return payload


def _write_prefetch_audit(
    report_path: Path,
    report: dict[str, Any],
    state_path: Path,
    state: dict[str, Any],
    *,
    phase: str,
) -> None:
    report["generatedAt"] = utc_now()
    write_json_atomic(report_path, report)
    state.update({
        "updatedAt": utc_now(),
        "phase": phase,
        "prefetchReportPath": str(report_path.resolve()),
        "prefetchReportSha256": sha256_file(report_path),
    })
    write_json_atomic(state_path, state)


@_serialized_mutating_command
def prefetch_archives(
    orchestration_path: Path,
    state_path: Path,
    *,
    allow_network: bool,
    workers: int,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Populate caches and atomically retain every per-job outcome on failure."""
    if not allow_network:
        raise OrchestrationError("archive prefetch requires --allow-network")
    if workers < 1 or workers > 8:
        raise OrchestrationError("archive prefetch workers must be 1..8")
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    cache_roots = orchestration["cacheRoots"]
    binance_root = Path(cache_roots["binance"])
    okx_root = Path(cache_roots["okx"])
    manifest_root = Path(cache_roots["okxManifests"])
    report_path = confined_stage_path(
        stage_root, stage_root / PREFETCH_REPORT_NAME, "archive prefetch audit"
    )
    report: dict[str, Any] = {
        "schemaVersion": "full-history-archive-prefetch-audit-v1",
        "generatedAt": utc_now(),
        "status": "running",
        "orchestrationSha256": sha256_file(orchestration_path),
        "okxExactDuplicatePolicySha256": bootstrap.okx_exact_policy.policy_sha256(),
        "okxExactDuplicateEvidenceReportSha256": (
            bootstrap.okx_exact_policy.evidence_sha256()
        ),
        "okxExactDuplicateEvidenceBundleSha256": (
            bootstrap.okx_exact_policy.evidence_bundle_sha256()
        ),
        "phases": {
            "binanceMonthly": {"status": "not-started", "results": []},
            "binanceCurrentDaily": {"status": "not-started", "results": []},
            "okxManifests": {"status": "not-started", "results": []},
            "okxMonthly": {"status": "not-started", "results": []},
        },
    }
    persisted_failure = False

    def fail(error: BaseException | str) -> None:
        nonlocal persisted_failure
        report["status"] = "incomplete"
        report["fatalError"] = str(error)
        _write_prefetch_audit(
            report_path,
            report,
            state_path,
            state,
            phase="cache-populate-incomplete",
        )
        persisted_failure = True

    unique = _unique_archive_jobs(orchestration)
    binance_jobs: list[prefetch_binance.PrefetchJob] = []
    for job in unique:
        if job["source"] not in {"binance", "binance_spot"}:
            continue
        binance_jobs.append(prefetch_binance.PrefetchJob(
            source=job["source"],
            market_symbol=job["marketSymbol"],
            month=job["month"],
            price_factors={float(job["priceFactor"])},
            bases={job["baseSymbol"]},
        ))
    try:
        with _binance_cache_root(binance_root):
            binance_results, counts = prefetch_binance.run_prefetch(
                binance_jobs, TIMEFRAME, workers, progress_every=25
            )
            contracts = _documented_unavailable_contracts(orchestration)
            accepted: set[tuple[str, str, str]] = set()
            for item in binance_results:
                key = (
                    str(item.get("source")),
                    str(item.get("marketSymbol")),
                    str(item.get("month")),
                )
                contract = contracts.get(key)
                if item.get("status") == "unavailable" and contract is not None:
                    cached = binance.load_cached_archive_status(*key[:2], TIMEFRAME, key[2])
                    if cached.get("status") != "unavailable" or cached.get("url") != contract["url"]:
                        raise OrchestrationError(
                            f"documented unavailable evidence identity drifted: {key}"
                        )
                    item["acceptedDocumentedUnavailable"] = True
                    item["documentedGapId"] = contract["documentedGapId"]
                    item["url"] = cached["url"]
                    accepted.add(key)
            missing_contracts = set(contracts) - accepted
            positive_conflicts = [
                item for item in binance_results
                if (
                    str(item.get("source")),
                    str(item.get("marketSymbol")),
                    str(item.get("month")),
                ) in missing_contracts
                and item.get("status") in {"cached", "downloaded"}
            ]
            bad_binance = [
                item for item in binance_results
                if item.get("status") not in {"cached", "downloaded"}
                and item.get("acceptedDocumentedUnavailable") is not True
            ]
            if positive_conflicts:
                bad_binance.insert(0, {
                    "status": "fatal",
                    "error": "positive package conflicts with frozen documented-unavailable contract",
                    "package": positive_conflicts[0],
                })
        report["phases"]["binanceMonthly"] = {
            "status": "incomplete" if bad_binance else "complete",
            "requestedPackages": len(binance_jobs),
            "counts": dict(counts),
            "acceptedDocumentedUnavailablePackages": len(accepted),
            "results": binance_results,
        }
        if bad_binance:
            error = OrchestrationError(
                f"Binance prefetch is incomplete; first failure={bad_binance[0]!r}"
            )
            fail(error)
            raise error

        daily_jobs = _unique_daily_archive_jobs(orchestration)
        daily_results: list[dict[str, Any]] = []

        def fetch_daily(job: dict[str, Any]) -> int:
            path = _binance_daily_cache_path(
                binance_root,
                str(job["source"]),
                str(job["marketSymbol"]),
                str(job["date"]),
            )
            try:
                payload = binance._load_verified_artifact(path, str(job["url"]))
                return sum(1 for _ in _validated_daily_rows(payload, job))
            except (OSError, RuntimeError, ValueError) as error:
                raise OrchestrationError(
                    f"Binance current-daily prefetch failed for "
                    f"{job['source']}/{job['marketSymbol']}/{job['date']}: {error}"
                ) from error

        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(fetch_daily, job): job for job in daily_jobs}
            for future in as_completed(futures):
                job = futures[future]
                identity = {
                    "source": job["source"],
                    "marketSymbol": job["marketSymbol"],
                    "date": job["date"],
                    "url": job["url"],
                }
                try:
                    rows = future.result()
                    daily_results.append({**identity, "status": "cached", "candleRows": rows})
                except (OSError, RuntimeError, ValueError) as error:
                    daily_results.append({
                        **identity,
                        "status": "fatal",
                        "errorType": type(error).__name__,
                        "error": str(error),
                    })
        daily_results.sort(key=lambda item: (item["source"], item["marketSymbol"], item["date"]))
        daily_errors = [item for item in daily_results if item["status"] != "cached"]
        report["phases"]["binanceCurrentDaily"] = {
            "status": "incomplete" if daily_errors else "complete",
            "requestedPackages": len(daily_jobs),
            "results": daily_results,
        }
        if daily_errors:
            error = OrchestrationError(
                f"Binance current-daily prefetch is incomplete: {daily_errors[0]!r}"
            )
            fail(error)
            raise error

        packages: dict[tuple[str, str], okx.Package] = {}
        manifest_results: list[dict[str, Any]] = []
        with _okx_manifest_root(manifest_root):
            for request in orchestration["okxManifestRequests"]:
                try:
                    response = okx.request_manifest_cached(request["url"], request["payload"])
                    returned = okx.parse_download_response(
                        response,
                        expected_family=request["instFamily"],
                        expected_market_symbol=request["marketSymbol"],
                        allowed_months=request["months"],
                        expected_inst_type=request["instType"],
                    )
                    if {item.month for item in returned} != set(request["months"]):
                        raise OrchestrationError(
                            f"OKX manifest omitted packages: {request['marketSymbol']}/{request['months']}"
                        )
                    for package in returned:
                        key = (package.market_symbol, package.month)
                        previous = packages.setdefault(key, package)
                        if previous != package:
                            raise OrchestrationError(f"conflicting OKX package manifest: {key}")
                    manifest_results.append({
                        "marketSymbol": request["marketSymbol"],
                        "instType": request["instType"],
                        "months": request["months"],
                        "canonicalPayloadSha256": request["canonicalPayloadSha256"],
                        "status": "cached",
                    })
                except (OSError, RuntimeError, ValueError) as error:
                    manifest_results.append({
                        "marketSymbol": request["marketSymbol"],
                        "instType": request["instType"],
                        "months": request["months"],
                        "canonicalPayloadSha256": request["canonicalPayloadSha256"],
                        "status": "fatal",
                        "errorType": type(error).__name__,
                        "error": str(error),
                    })
        manifest_errors = [item for item in manifest_results if item["status"] != "cached"]
        report["phases"]["okxManifests"] = {
            "status": "incomplete" if manifest_errors else "complete",
            "requestedManifests": len(orchestration["okxManifestRequests"]),
            "results": manifest_results,
        }
        if manifest_errors:
            error = OrchestrationError(f"OKX manifest prefetch is incomplete: {manifest_errors[0]!r}")
            fail(error)
            raise error

        factors = {
            (job["marketSymbol"], job["month"]): float(job["priceFactor"])
            for job in unique if job["source"] in OKX_SOURCES
        }
        okx_results: list[dict[str, Any]] = []

        def fetch_okx_package(
            package: okx.Package, factor: float
        ) -> dict[str, Any]:
            stats: dict[str, Any] = {}
            payload, published = okx.load_validated_archive_payload(
                package, factor, okx_root, stats
            )
            return {
                "rawZipByteLength": len(payload),
                "rawZipSha256": hashlib.sha256(payload).hexdigest(),
                "published": published,
                **okx.strict_audit_stats(stats),
            }

        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {
                executor.submit(fetch_okx_package, package, factors[key]): key
                for key, package in packages.items()
            }
            for future in as_completed(futures):
                key = futures[future]
                try:
                    audit = future.result()
                    okx_results.append({
                        "marketSymbol": key[0], "month": key[1], "status": "cached",
                        **audit,
                    })
                except (OSError, RuntimeError, ValueError) as error:
                    okx_results.append({
                        "marketSymbol": key[0],
                        "month": key[1],
                        "status": "fatal",
                        "errorType": type(error).__name__,
                        "error": str(error),
                    })
        okx_results.sort(key=lambda item: (item["marketSymbol"], item["month"]))
        okx_errors = [item for item in okx_results if item["status"] != "cached"]
        report["phases"]["okxMonthly"] = {
            "status": "incomplete" if okx_errors else "complete",
            "requestedPackages": len(packages),
            "results": okx_results,
            "exactReviewedPolicySha256": bootstrap.okx_exact_policy.policy_sha256(),
            "exactReviewedEvidenceReportSha256": (
                bootstrap.okx_exact_policy.evidence_sha256()
            ),
            "exactReviewedEvidenceBundleSha256": (
                bootstrap.okx_exact_policy.evidence_bundle_sha256()
            ),
        }
        if okx_errors:
            error = OrchestrationError(f"OKX prefetch is incomplete: {okx_errors[0]!r}")
            fail(error)
            raise error

        report["status"] = "complete"
        report.pop("fatalError", None)
        _write_prefetch_audit(
            report_path, report, state_path, state, phase="cache-populated"
        )
        return {
            "status": "complete",
            "binancePackages": len(binance_jobs),
            "binanceCounts": dict(counts),
            "acceptedDocumentedUnavailablePackages": len(accepted),
            "binanceDailyPackages": len(daily_jobs),
            "okxPackages": len(packages),
            "prefetchReportPath": str(report_path.resolve()),
            "prefetchReportSha256": sha256_file(report_path),
        }
    except BaseException as error:
        if not persisted_failure:
            fail(error)
        raise


def _artifact(path: Path, role: str) -> dict[str, Any]:
    if not path.is_file():
        raise OrchestrationError(f"required {role} cache is missing: {path}")
    return {
        "path": str(path.resolve()),
        "role": role,
        "byteLength": path.stat().st_size,
        "sha256": sha256_file(path),
    }


def build_cache_lock(
    orchestration: dict[str, Any],
    orchestration_sha256: str,
    *,
    binance_cache_root: Path,
    okx_cache_root: Path,
    manifest_root: Path,
) -> dict[str, Any]:
    """Strictly parse every cached package and bind every raw byte by SHA-256."""
    artifacts: dict[str, dict[str, Any]] = {}
    package_records: list[dict[str, Any]] = []

    def remember(path: Path, role: str) -> dict[str, Any]:
        key = str(path.resolve())
        record = _artifact(path, role)
        previous = artifacts.setdefault(key, record)
        if previous["sha256"] != record["sha256"]:
            raise OrchestrationError(f"cache artifact changed during lock: {path}")
        return previous

    unique = _unique_archive_jobs(orchestration)
    documented_unavailable = _documented_unavailable_contracts(orchestration)
    documented_jobs = {
        (job["source"], job["marketSymbol"], job["month"])
        for job in unique
        if job.get("expectedStatus") == "documented-unavailable"
    }
    if documented_jobs != set(documented_unavailable):
        raise OrchestrationError(
            "documented unavailable archive jobs drifted from source-gap contract"
        )
    with _binance_cache_root(binance_cache_root):
        for job in unique:
            if job["source"] not in {"binance", "binance_spot"}:
                continue
            try:
                status = binance.load_cached_archive_status(
                    job["source"], job["marketSymbol"], TIMEFRAME, job["month"]
                )
            except (OSError, RuntimeError, ValueError) as error:
                raise OrchestrationError(
                    f"Binance cache failed strict verification: {job['source']}/"
                    f"{job['marketSymbol']}/{job['month']}: {error}"
                ) from error
            key = (job["source"], job["marketSymbol"], job["month"])
            contract = documented_unavailable.get(key)
            if status.get("status") == "unavailable":
                if contract is None or status.get("url") != contract["url"]:
                    raise OrchestrationError(
                        f"ready archive has unauthorized unavailable evidence: "
                        f"{job['source']}/{job['marketSymbol']}/{job['month']}"
                    )
                monthly = binance_cache_root / job["cacheRelativePath"]
                negative = binance.unavailable_sidecar_path(monthly)
                negative_record = remember(
                    negative, "binance-documented-unavailable-sidecar"
                )
                package_records.append({
                    "source": job["source"],
                    "marketSymbol": job["marketSymbol"],
                    "month": job["month"],
                    "url": contract["url"],
                    "status": "documented-unavailable",
                    "documentedGapId": contract["documentedGapId"],
                    "evidencePath": str(negative.resolve()),
                    "evidenceSha256": negative_record["sha256"],
                    "validatedRows": 0,
                })
                continue
            if contract is not None and status.get("status") == "available":
                raise OrchestrationError(
                    "positive package conflicts with frozen documented-unavailable contract: "
                    f"{job['source']}/{job['marketSymbol']}/{job['month']}"
                )
            if status.get("status") != "available" or not isinstance(status.get("payload"), bytes):
                raise OrchestrationError(
                    f"ready archive is unavailable: {job['source']}/{job['marketSymbol']}/{job['month']}"
                )
            row_count = sum(
                1 for _ in binance.iter_archive(
                    status["payload"], float(job["priceFactor"]), TIMEFRAME
                )
            )
            if row_count < 1:
                raise OrchestrationError(f"Binance archive contains no rows: {job!r}")
            monthly = binance_cache_root / job["cacheRelativePath"]
            monthly_record = remember(monthly, "binance-monthly-zip")
            remember(monthly.with_name(f"{monthly.name}.sha256.json"), "binance-checksum-sidecar")
            fallback = status.get("fallbackManifest")
            fallback_sha = None
            if fallback:
                fallback_path = Path(str(fallback))
                fallback_sha = remember(fallback_path, "binance-daily-fallback-manifest")["sha256"]
                manifest = read_json(fallback_path)
                for day in manifest["days"]:
                    day_path = binance_cache_root / job["source"] / job["marketSymbol"] / TIMEFRAME / "daily" / f"{day['date']}.zip"
                    remember(day_path, "binance-daily-zip")
                    remember(day_path.with_name(f"{day_path.name}.sha256.json"), "binance-daily-checksum-sidecar")
            package_records.append({
                "source": job["source"],
                "marketSymbol": job["marketSymbol"],
                "month": job["month"],
                "cachePath": str(monthly.resolve()),
                "rawSha256": monthly_record["sha256"],
                "effectivePayloadSha256": hashlib.sha256(status["payload"]).hexdigest(),
                "fallbackManifestSha256": fallback_sha,
                "validatedRows": row_count,
            })

    unique_daily = _unique_daily_archive_jobs(orchestration)
    for job in unique_daily:
        payload = _load_cached_daily_payload(job, binance_cache_root)
        row_count = sum(1 for _ in _validated_daily_rows(payload, job))
        path = _binance_daily_cache_path(
            binance_cache_root,
            str(job["source"]),
            str(job["marketSymbol"]),
            str(job["date"]),
        )
        record = remember(path, "binance-current-daily-zip")
        remember(
            path.with_name(f"{path.name}.sha256.json"),
            "binance-current-daily-checksum-sidecar",
        )
        package_records.append({
            "source": job["source"],
            "marketSymbol": job["marketSymbol"],
            "date": job["date"],
            "url": job["url"],
            "cachePath": str(path.resolve()),
            "rawByteLength": path.stat().st_size,
            "rawSha256": record["sha256"],
            "validatedRows": row_count,
        })

    resolved_okx: dict[tuple[str, str], okx.Package] = {}
    for request in orchestration["okxManifestRequests"]:
        manifest_path = manifest_root / Path(request["manifestCacheRelativePath"]).name
        remember(manifest_path, "okx-download-link-manifest")
        try:
            response = read_json(manifest_path)
            returned = okx.parse_download_response(
                response,
                expected_family=request["instFamily"],
                expected_market_symbol=request["marketSymbol"],
                allowed_months=request["months"],
                expected_inst_type=request["instType"],
            )
        except (OSError, RuntimeError, ValueError, json.JSONDecodeError) as error:
            raise OrchestrationError(f"OKX manifest failed strict parsing: {manifest_path}") from error
        if {item.month for item in returned} != set(request["months"]):
            raise OrchestrationError(
                f"OKX manifest lacks requested months: {request['marketSymbol']}/{request['months']}"
            )
        for package in returned:
            key = (package.market_symbol, package.month)
            previous = resolved_okx.setdefault(key, package)
            if previous != package:
                raise OrchestrationError(f"conflicting OKX package manifests: {key}")

    for job in unique:
        if job["source"] not in OKX_SOURCES:
            continue
        key = (job["marketSymbol"], job["month"])
        package = resolved_okx.get(key)
        if package is None:
            raise OrchestrationError(f"OKX package is unresolved from cache: {key}")
        path = okx.cache_path(package, okx_cache_root)
        record = remember(path, "okx-monthly-zip")
        try:
            stats: dict[str, Any] = {}
            row_count = sum(
                1 for _ in okx.iter_archive(
                    path.read_bytes(), package, float(job["priceFactor"]), stats
                )
            )
        except (OSError, RuntimeError, ValueError) as error:
            raise OrchestrationError(f"OKX package failed strict parsing: {key}") from error
        if row_count < 1:
            raise OrchestrationError(f"OKX archive contains no rows: {key}")
        strict_stats = okx.strict_audit_stats(stats)
        package_records.append({
            "source": job["source"],
            "marketSymbol": job["marketSymbol"],
            "month": job["month"],
            "instType": package.inst_type,
            "instFamily": package.inst_family,
            "filename": package.filename,
            "sizeMB": package.size_mb,
            "priceFactor": float(job["priceFactor"]),
            "url": package.url,
            "cachePath": str(path.resolve()),
            "rawByteLength": path.stat().st_size,
            "rawSha256": record["sha256"],
            "validatedRows": row_count,
            **strict_stats,
        })

    expected_packages = len(unique) + len(unique_daily)
    if len(package_records) != expected_packages:
        raise OrchestrationError(
            f"cache lock package coverage mismatch: "
            f"{len(package_records)} != {expected_packages}"
        )
    return {
        "schemaVersion": CACHE_LOCK_SCHEMA,
        "generatedAt": utc_now(),
        "status": "complete",
        "orchestrationSha256": _require_sha(orchestration_sha256, "orchestration SHA-256"),
        "okxExactDuplicatePolicySha256": bootstrap.okx_exact_policy.policy_sha256(),
        "okxExactDuplicateEvidenceReportSha256": (
            bootstrap.okx_exact_policy.evidence_sha256()
        ),
        "okxExactDuplicateEvidenceBundleSha256": (
            bootstrap.okx_exact_policy.evidence_bundle_sha256()
        ),
        "archivePackageCount": expected_packages,
        "artifacts": sorted(artifacts.values(), key=lambda item: item["path"]),
        "packages": sorted(
            package_records,
            key=lambda item: (
                item["source"],
                item["marketSymbol"],
                str(item.get("month") or item.get("date")),
            ),
        ),
    }


@_serialized_mutating_command
def lock_cache(
    orchestration_path: Path,
    state_path: Path,
    lock_path: Path,
    *,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if state.get("phase") != "cache-populated":
        raise OrchestrationError("complete archive prefetch audit is required before cache lock")
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    lock_path = confined_stage_path(stage_root, lock_path, "cache lock")
    prefetch_path = confined_stage_path(
        stage_root,
        Path(str(state.get("prefetchReportPath") or "")),
        "archive prefetch audit",
    )
    expected_prefetch_path = confined_stage_path(
        stage_root, stage_root / PREFETCH_REPORT_NAME, "canonical archive prefetch audit"
    )
    if prefetch_path != expected_prefetch_path or not prefetch_path.is_file():
        raise OrchestrationError("archive prefetch audit path/SHA/status drifted")
    prefetch_audit, _prefetch_sha, _prefetch_bytes = _stable_read_json_binding(
        prefetch_path,
        label="archive prefetch audit",
        root=stage_root,
        expected_sha256=str(state.get("prefetchReportSha256", "")),
    )
    if prefetch_audit.get("status") != "complete":
        raise OrchestrationError("archive prefetch audit path/SHA/status drifted")
    if (
        prefetch_audit.get("okxExactDuplicatePolicySha256")
        != orchestration["policies"]["okxExactDuplicatePolicySha256"]
        or prefetch_audit.get("okxExactDuplicateEvidenceReportSha256")
        != orchestration["policies"]["okxExactDuplicateEvidenceSha256"]
        or prefetch_audit.get("okxExactDuplicateEvidenceBundleSha256")
        != orchestration["policies"]["okxExactDuplicateEvidenceBundleSha256"]
    ):
        raise OrchestrationError("archive prefetch OKX policy/evidence audit drifted")
    roots = orchestration["cacheRoots"]
    lock = build_cache_lock(
        orchestration,
        str(state["orchestrationSha256"]),
        binance_cache_root=Path(roots["binance"]),
        okx_cache_root=Path(roots["okx"]),
        manifest_root=Path(roots["okxManifests"]),
    )
    prefetch_okx = {
        (str(item.get("marketSymbol")), str(item.get("month"))): item
        for item in prefetch_audit.get("phases", {}).get("okxMonthly", {}).get("results", [])
        if isinstance(item, dict) and item.get("status") == "cached"
    }
    locked_okx = {
        (str(item.get("marketSymbol")), str(item.get("month"))): item
        for item in lock["packages"]
        if item.get("source") in OKX_SOURCES
    }
    if set(prefetch_okx) != set(locked_okx):
        raise OrchestrationError("prefetch/cache-lock OKX package audit coverage drifted")
    for key in sorted(locked_okx):
        prefetch_record = prefetch_okx[key]
        lock_record = locked_okx[key]
        if (
            {name: prefetch_record.get(name) for name in okx.OKX_AUDIT_STAT_KEYS}
            != {name: lock_record.get(name) for name in okx.OKX_AUDIT_STAT_KEYS}
            or prefetch_record.get("rawZipByteLength") != lock_record.get("rawByteLength")
            or prefetch_record.get("rawZipSha256") != lock_record.get("rawSha256")
        ):
            raise OrchestrationError(f"prefetch/cache-lock OKX parser audit drifted: {key}")
    write_json_atomic(lock_path, lock)
    persisted_lock, lock_sha, _lock_bytes = _stable_read_json_binding(
        lock_path,
        label="persisted archive cache lock",
        root=stage_root,
    )
    if persisted_lock != lock:
        raise OrchestrationError("persisted archive cache lock serialization drifted")
    state.update({
        "updatedAt": utc_now(),
        "phase": "cache-locked",
        "cacheLockPath": str(lock_path.resolve()),
        "cacheLockSha256": lock_sha,
    })
    write_json_atomic(state_path, state)
    return {
        "status": "complete",
        "lockPath": str(lock_path.resolve()),
        "lockSha256": lock_sha,
        "archivePackages": lock["archivePackageCount"],
        "artifacts": len(lock["artifacts"]),
    }


def verify_cache_lock(
    lock_path: Path,
    orchestration: dict[str, Any],
    orchestration_sha256: str,
    *,
    expected_lock_sha256: str | None = None,
) -> dict[str, Any]:
    lock, _lock_sha, _lock_bytes = _stable_read_json_binding(
        lock_path,
        label="archive cache lock",
        root=lock_path.parent,
        expected_sha256=expected_lock_sha256,
    )
    if (
        lock.get("schemaVersion") != CACHE_LOCK_SCHEMA
        or lock.get("status") != "complete"
        or str(lock.get("orchestrationSha256", "")).lower() != orchestration_sha256
    ):
        raise OrchestrationError("archive cache lock is invalid or belongs to another plan")
    expected_count = (
        len(_unique_archive_jobs(orchestration))
        + len(_unique_daily_archive_jobs(orchestration))
    )
    if int(lock.get("archivePackageCount", -1)) != expected_count:
        raise OrchestrationError("archive cache lock package count drifted")
    if (
        lock.get("okxExactDuplicatePolicySha256")
        != orchestration["policies"]["okxExactDuplicatePolicySha256"]
        or lock.get("okxExactDuplicateEvidenceReportSha256")
        != orchestration["policies"]["okxExactDuplicateEvidenceSha256"]
        or lock.get("okxExactDuplicateEvidenceBundleSha256")
        != orchestration["policies"]["okxExactDuplicateEvidenceBundleSha256"]
    ):
        raise OrchestrationError("archive cache lock OKX policy/evidence drifted")
    try:
        bootstrap.okx_exact_policy.validate_evidence()
    except (OSError, ValueError) as error:
        raise OrchestrationError("offline OKX exact evidence replay failed") from error
    for artifact in lock.get("artifacts", []):
        path = Path(str(artifact.get("path")))
        if not path.is_file() or sha256_file(path) != str(artifact.get("sha256", "")).lower():
            raise OrchestrationError(f"SHA-locked cache artifact drifted: {path}")
        if path.stat().st_size != int(artifact.get("byteLength", -1)):
            raise OrchestrationError(f"SHA-locked cache artifact size drifted: {path}")
    package_records = lock.get("packages")
    if not isinstance(package_records, list) or len(package_records) != expected_count:
        raise OrchestrationError("archive cache lock package audit coverage drifted")
    okx_jobs = {
        (str(job["source"]), str(job["marketSymbol"]), str(job["month"])): job
        for job in _unique_archive_jobs(orchestration)
        if job["source"] in OKX_SOURCES
    }
    seen_okx: set[tuple[str, str, str]] = set()
    for record in package_records:
        if not isinstance(record, dict) or record.get("source") not in OKX_SOURCES:
            continue
        key = (
            str(record.get("source")),
            str(record.get("marketSymbol")),
            str(record.get("month")),
        )
        job = okx_jobs.get(key)
        if job is None or key in seen_okx:
            raise OrchestrationError(f"archive cache lock has unknown/duplicate OKX audit: {key}")
        seen_okx.add(key)
        package = okx.Package(
            market_symbol=key[1],
            inst_family=str(record.get("instFamily")),
            month=key[2],
            filename=str(record.get("filename")),
            url=str(record.get("url")),
            size_mb=float(record.get("sizeMB")),
            inst_type=str(record.get("instType")),
        )
        expected_path = okx.cache_path(package, Path(orchestration["cacheRoots"]["okx"]))
        if Path(str(record.get("cachePath"))).resolve() != expected_path.resolve():
            raise OrchestrationError(f"archive cache lock OKX path drifted: {key}")
        try:
            raw = expected_path.read_bytes()
            stats: dict[str, Any] = {}
            rows = sum(
                1 for _ in okx.iter_archive(raw, package, float(job["priceFactor"]), stats)
            )
            strict_stats = okx.strict_audit_stats(stats)
        except (OSError, RuntimeError, ValueError) as error:
            raise OrchestrationError(f"archive cache lock OKX replay failed: {key}") from error
        expected_audit = {name: record.get(name) for name in okx.OKX_AUDIT_STAT_KEYS}
        if (
            rows != int(record.get("validatedRows", -1))
            or strict_stats != expected_audit
            or len(raw) != int(record.get("rawByteLength", -1))
            or hashlib.sha256(raw).hexdigest() != str(record.get("rawSha256", ""))
        ):
            raise OrchestrationError(f"archive cache lock OKX parser audit drifted: {key}")
    if seen_okx != set(okx_jobs):
        raise OrchestrationError("archive cache lock OKX replay coverage drifted")
    return lock


def _apply_current_daily_archives(
    orchestration: dict[str, Any],
    reports: list[dict[str, Any]],
    *,
    stage_root: Path,
    stage_index_path: Path,
    report_path: Path,
    journal_path: Path,
    binance_cache_root: Path,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Merge frozen current-month Binance daily packages transactionally."""
    by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for job in orchestration.get("dailyArchiveJobs", []):
        by_base[str(job["baseSymbol"]).upper()].append(job)
    if not by_base:
        return combined.summarize(reports, dry_run=False), reports

    index = read_json(stage_index_path)
    report_bases = {str(item.get("base")) for item in reports}
    if report_bases != set(orchestration["readyBases"]):
        raise OrchestrationError("monthly archive reports are incomplete before daily merge")

    for base in sorted(by_base):
        record = index.get("symbols", {}).get(base)
        frame = record.get("timeframes", {}).get(TIMEFRAME) if isinstance(record, dict) else None
        if not isinstance(frame, dict):
            raise OrchestrationError(f"stage has no 1m frame for daily merge: {base}")
        history_path = confined_stage_path(
            stage_root,
            okx.history_path(base, frame, stage_root),
            f"staging history for daily merge {base}",
        )
        jobs = sorted(by_base[base], key=lambda item: str(item["date"]))
        staged_history: Path | None = None
        try:
            candidate_rows = 0
            with stream_merge.candidate_store(history_path) as candidates:
                candidates.execute("ALTER TABLE candidates ADD COLUMN source_identity TEXT")
                candidates.execute("ALTER TABLE candidates ADD COLUMN provenance TEXT")
                for job in jobs:
                    payload = _load_cached_daily_payload(job, binance_cache_root)
                    candidate_rows += combined.stage_candidates_strict(
                        candidates,
                        _validated_daily_rows(payload, job),
                        job["clipRanges"],
                        source_identity=combined._source_identity(job, str(job["source"])),
                        provenance=(
                            f"{job['source']}:{job['marketSymbol']}:{job['date']}"
                        ),
                    )
                staged_history = combined._new_staged_history(history_path)
                merged = stream_merge.merge_history_file(staged_history, candidates)

            working = copy.deepcopy(frame)
            working.update({
                "file": str(working.get("file") or f"/data/history/{base}/1m.json"),
                "count": merged.total,
            })
            if merged.total:
                working.update({
                    "start": bootstrap.iso_ms(int(merged.first_time) * 1000),
                    "end": bootstrap.iso_ms(int(merged.last_time) * 1000),
                })
            else:
                working.pop("start", None)
                working.pop("end", None)
            working["currentDailyArchiveBackfill"] = {
                "status": "complete",
                "generatedAt": utc_now(),
                "packageCount": len(jobs),
                "firstDate": str(jobs[0]["date"]),
                "lastDate": str(jobs[-1]["date"]),
                "added": merged.added,
                "mergePolicy": "existing-row-wins",
                "errors": [],
            }
            if merged.added:
                working.pop("coverageAudit", None)

            previous_report = next(
                item for item in reports if str(item.get("base")) == base
            )
            daily_report = copy.deepcopy(previous_report)
            daily_report.update({
                "status": "complete",
                "currentDailyArchivesRequested": len(jobs),
                "currentDailyCandidateRows": candidate_rows,
                "currentDailyAddedRows": merged.added,
                "candidateRows": int(previous_report.get("candidateRows", 0)) + candidate_rows,
                "addedRows": int(previous_report.get("addedRows", 0)) + merged.added,
                "mergedRows": merged.total,
            })
            next_reports = [
                daily_report if str(item.get("base")) == base else item
                for item in reports
            ]
            next_index = copy.deepcopy(index)
            next_index["symbols"][base]["timeframes"][TIMEFRAME] = working
            next_index["generatedAt"] = utc_now()
            prepared = combined.PreparedFrame(
                base, history_path, staged_history, working, daily_report
            )
            combined.commit_checkpoint(
                prepared,
                stage_index_path,
                next_index,
                report_path,
                combined.report_payload(next_reports),
                journal_path,
            )
            staged_history = None
            index, reports = next_index, next_reports
        except BaseException:
            if staged_history is not None:
                staged_history.unlink(missing_ok=True)
            raise
    return combined.summarize(reports, dry_run=False), reports


def _verify_apply_okx_audits(
    reports: list[dict[str, Any]],
    lock: dict[str, Any],
    stage_index_path: Path,
) -> None:
    """Require prefetch/cache-lock/apply/frame audit fields to agree exactly."""
    expected: dict[tuple[str, str, str], dict[str, Any]] = {}
    for item in lock.get("packages", []):
        if item.get("source") not in OKX_SOURCES:
            continue
        key = (str(item["source"]), str(item["marketSymbol"]), str(item["month"]))
        try:
            expected[key] = okx.strict_audit_stats(item)
        except okx.ArchiveValidationError as error:
            raise OrchestrationError(
                f"cache lock dropped/forged OKX parser audit: {key}"
            ) from error
    actual: dict[tuple[str, str, str], dict[str, Any]] = {}
    index = read_json(stage_index_path)
    for report in reports:
        base = str(report.get("base"))
        audits = report.get("okxPackageAudits")
        if not isinstance(audits, list):
            raise OrchestrationError(f"apply report dropped OKX package audits: {base}")
        for item in audits:
            key = (str(item.get("source")), str(item.get("marketSymbol")), str(item.get("month")))
            if key in actual:
                raise OrchestrationError(f"apply report duplicated OKX package audit: {key}")
            try:
                actual[key] = okx.strict_audit_stats(item)
            except okx.ArchiveValidationError as error:
                raise OrchestrationError(
                    f"apply report dropped/forged OKX parser audit: {key}"
                ) from error
        try:
            totals = combined.okx_audit_aggregates(audits)
        except okx.ArchiveValidationError as error:
            raise OrchestrationError(
                f"apply report OKX aggregate inputs drifted: {base}"
            ) from error
        expected_report = {
            "okxPackagesRequested": totals["okxPackageCount"],
            "validatedPhysicalRows": totals["validatedPhysicalRows"],
            "validatedUniqueMinutes": totals["validatedUniqueMinutes"],
            "timestampMultiplicityHistogram": totals[
                "timestampMultiplicityHistogram"
            ],
            "exactDuplicateRows": totals["exactDuplicateRows"],
            "exactReviewedConflictGroups": totals["exactReviewedConflictGroups"],
            "exactReviewedConflictRowsCollapsed": totals[
                "exactReviewedConflictRowsCollapsed"
            ],
            "exactReviewedExceptionPackages": totals[
                "exactReviewedExceptionPackages"
            ],
            "legacyMissingAuxVolumeRows": totals["legacyMissingAuxVolumeRows"],
            "legacySpotMissingQuoteVolumeRows": totals[
                "legacySpotMissingQuoteVolumeRows"
            ],
            "exactReviewedPolicySha256": bootstrap.okx_exact_policy.policy_sha256(),
            "exactReviewedEvidenceReportSha256": (
                bootstrap.okx_exact_policy.evidence_sha256()
            ),
            "exactReviewedEvidenceBundleSha256": (
                bootstrap.okx_exact_policy.evidence_bundle_sha256()
            ),
        }
        if any(report.get(name) != value for name, value in expected_report.items()):
            raise OrchestrationError(f"apply report OKX aggregates drifted: {base}")
        frame = (
            index.get("symbols", {}).get(base, {}).get("timeframes", {}).get(TIMEFRAME, {})
        )
        metadata = frame.get("okxArchiveBackfill")
        if audits:
            if not isinstance(metadata, dict):
                raise OrchestrationError(f"frame dropped OKX audit metadata: {base}")
            expected_metadata = {
                "packageCount": totals["okxPackageCount"],
                "validatedPhysicalRows": totals["validatedPhysicalRows"],
                "validatedUniqueMinutes": totals["validatedUniqueMinutes"],
                "timestampMultiplicityHistogram": totals[
                    "timestampMultiplicityHistogram"
                ],
                "exactDuplicateRows": totals["exactDuplicateRows"],
                "exactReviewedConflictGroups": totals[
                    "exactReviewedConflictGroups"
                ],
                "exactReviewedConflictRowsCollapsed": totals[
                    "exactReviewedConflictRowsCollapsed"
                ],
                "exactReviewedExceptionPackages": totals[
                    "exactReviewedExceptionPackages"
                ],
                "legacyMissingAuxVolumeRows": totals["legacyMissingAuxVolumeRows"],
                "legacySpotMissingQuoteVolumeRows": totals[
                    "legacySpotMissingQuoteVolumeRows"
                ],
                "exactReviewedPolicySha256": (
                    bootstrap.okx_exact_policy.policy_sha256()
                ),
                "exactReviewedEvidenceReportSha256": (
                    bootstrap.okx_exact_policy.evidence_sha256()
                ),
                "exactReviewedEvidenceBundleSha256": (
                    bootstrap.okx_exact_policy.evidence_bundle_sha256()
                ),
            }
            if (
                metadata.get("version") != 3
                or metadata.get("packageAudits") != audits
                or any(
                    metadata.get(name) != value
                    for name, value in expected_metadata.items()
                )
            ):
                raise OrchestrationError(f"frame/apply OKX audit metadata drifted: {base}")
    if actual != expected:
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        raise OrchestrationError(
            f"cache-lock/apply OKX parser audit drifted: missing={missing}, extra={extra}"
        )


@_serialized_mutating_command
def apply_archives(
    orchestration_path: Path,
    state_path: Path,
    lock_path: Path,
    *,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Apply SHA-locked archives only to the isolated staging root."""
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if state.get("phase") not in {"cache-locked", "archive-apply-incomplete"}:
        raise OrchestrationError("cache lock must complete before offline archive apply")
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    lock_path = confined_stage_path(stage_root, lock_path, "cache lock")
    orchestration_sha = str(state["orchestrationSha256"])
    if str(state.get("cacheLockPath")) != str(lock_path.resolve()):
        raise OrchestrationError("state does not authorize this cache lock")
    lock = verify_cache_lock(
        lock_path,
        orchestration,
        orchestration_sha,
        expected_lock_sha256=str(state.get("cacheLockSha256", "")),
    )

    stage_index = confined_stage_path(
        stage_root, Path(orchestration["staging"]["indexPath"]), "staging index"
    )
    formal_index = Path(orchestration["formalHistory"]["indexPath"])
    formal_before = sha256_file(formal_index)
    roots = orchestration["cacheRoots"]
    report_path = confined_stage_path(
        stage_root, stage_root / ARCHIVE_REPORT_NAME, "archive apply report"
    )
    journal_path = confined_stage_path(
        stage_root, stage_root / ARCHIVE_JOURNAL_NAME, "archive transaction journal"
    )
    snapshot_ms = bootstrap.parse_iso_ms(
        orchestration["frozenInputs"]["historySnapshotEndpoint"]
    )
    state.update({
        "updatedAt": utc_now(),
        "phase": "archive-apply-running",
        "archiveReportPath": None,
        "archiveReportSha256": None,
        "archiveSummary": None,
    })
    write_json_atomic(state_path, state)
    try:
        with _binance_cache_root(Path(roots["binance"])):
            summary, reports = combined.run(
                symbols=orchestration["readyBases"],
                dry_run=False,
                root=stage_root,
                index_path=stage_index,
                report_path=report_path,
                journal_path=journal_path,
                okx_cache_root=Path(roots["okx"]),
                manifest_root=Path(roots["okxManifests"]),
                now_ms=snapshot_ms,
            )
        _verify_apply_okx_audits(reports, lock, stage_index)
        monthly_failures = [
            report for report in reports
            if report.get("status") != "complete"
            or int(report.get("unavailablePackages", 0))
            != sum(
                1 for item in _documented_unavailable_contracts(orchestration).values()
                if item.get("baseSymbol") == report.get("base")
            )
            or int(report.get("missingPackages", 0))
            or bool(report.get("errors"))
        ]
        if not monthly_failures:
            summary, reports = _apply_current_daily_archives(
                orchestration,
                reports,
                stage_root=stage_root,
                stage_index_path=stage_index,
                report_path=report_path,
                journal_path=journal_path,
                binance_cache_root=Path(roots["binance"]),
            )
            _verify_apply_okx_audits(reports, lock, stage_index)
    except BaseException:
        state.update({
            "updatedAt": utc_now(),
            "phase": "archive-apply-incomplete",
            "lastStageIndexSha256": sha256_file(stage_index),
            "archiveReportPath": None,
            "archiveReportSha256": None,
            "archiveSummary": None,
        })
        write_json_atomic(state_path, state)
        raise
    formal_after = sha256_file(formal_index)
    if formal_after != formal_before or formal_after != orchestration["formalHistory"]["indexSha256"]:
        state.update({
            "updatedAt": utc_now(),
            "phase": "archive-apply-incomplete",
            "lastStageIndexSha256": sha256_file(stage_index),
            "archiveReportPath": None,
            "archiveReportSha256": None,
            "archiveSummary": None,
        })
        write_json_atomic(state_path, state)
        raise OrchestrationError("critical invariant failed: formal index changed during stage apply")
    # Recheck every artifact after consumption as a TOCTOU tripwire.  Cache
    # publishers in this repository use atomic replacement, so ordinary
    # concurrent refreshes either leave the consumed inode intact or are
    # detected here before the stage can advance to API repair/finalization.
    try:
        verify_cache_lock(
            lock_path,
            orchestration,
            orchestration_sha,
            expected_lock_sha256=str(state.get("cacheLockSha256", "")),
        )
    except (OSError, ValueError, OrchestrationError, json.JSONDecodeError):
        state.update({
            "updatedAt": utc_now(),
            "phase": "archive-apply-poisoned-discard-stage",
            "lastStageIndexSha256": sha256_file(stage_index),
            "archiveReportPath": None,
            "archiveReportSha256": None,
            "archiveSummary": None,
        })
        write_json_atomic(state_path, state)
        raise
    failures = [
        report for report in reports
        if report.get("status") != "complete"
        or int(report.get("unavailablePackages", 0))
        != sum(
            1 for item in _documented_unavailable_contracts(orchestration).values()
            if item.get("baseSymbol") == report.get("base")
        )
        or int(report.get("missingPackages", 0))
        or bool(report.get("errors"))
    ]
    covered = {str(item.get("base")) for item in reports}
    expected = set(orchestration["readyBases"])
    if covered != expected:
        failures.append({
            "base": "<coverage>",
            "status": "failed",
            "missing": sorted(expected - covered),
            "extra": sorted(covered - expected),
        })
    if failures:
        state.update({
            "updatedAt": utc_now(),
            "phase": "archive-apply-incomplete",
            "lastStageIndexSha256": sha256_file(stage_index),
            "archiveReportPath": None,
            "archiveReportSha256": None,
            "archiveSummary": None,
            "pendingStageIndexSha256": None,
            "pendingStageIndexPhase": None,
        })
        write_json_atomic(state_path, state)
        raise OrchestrationError(f"offline archive apply is incomplete: {failures[0]!r}")

    try:
        bounds_audit = _validate_stage_history_bounds(
            orchestration, read_json(stage_index)
        )
        report_payload, _ = _read_archive_report_snapshot(report_path)
        # The shared archive helper checkpoints the summary and reports but
        # deliberately has no orchestration-level terminal status.  Add that
        # marker only after every frame has passed the offline bounds gate,
        # then bind the exact final report bytes into state.
        report_payload["status"] = "complete"
        _validate_complete_archive_report(
            orchestration, report_payload, expected_summary=summary
        )
        write_json_atomic(report_path, report_payload)
        report_payload, report_sha = _read_archive_report_snapshot(report_path)
        _validate_complete_archive_report(
            orchestration, report_payload, expected_summary=summary
        )
    except BaseException:
        state.update({
            "updatedAt": utc_now(),
            "phase": "archive-apply-incomplete",
            "lastStageIndexSha256": sha256_file(stage_index),
            "archiveReportPath": None,
            "archiveReportSha256": None,
            "archiveSummary": None,
            "pendingStageIndexSha256": None,
            "pendingStageIndexPhase": None,
        })
        write_json_atomic(state_path, state)
        raise
    state.update({
        "updatedAt": utc_now(),
        "phase": "archives-applied",
        "lastStageIndexSha256": sha256_file(stage_index),
        "archiveReportPath": str(report_path.resolve()),
        "archiveReportSha256": report_sha,
        "archiveSummary": summary,
        "pendingStageIndexSha256": None,
        "pendingStageIndexPhase": None,
    })
    write_json_atomic(state_path, state)
    return {
        "status": "complete",
        "summary": summary,
        "reportPath": str(report_path),
        "reportSha256": report_sha,
        "boundsAudit": bounds_audit,
    }


def _ranges_for_base(orchestration: dict[str, Any], base: str) -> list[dict[str, Any]]:
    return sorted(
        [item for item in orchestration["boundedApiRepairs"] if item["baseSymbol"] == base],
        key=lambda item: bootstrap.parse_iso_ms(item["start"]) or -1,
    )


def _documented_gaps_for_base(
    orchestration: dict[str, Any], base: str
) -> list[dict[str, Any]]:
    return sorted(
        [
            item for item in orchestration.get("documentedSourceGaps", [])
            if str(item.get("baseSymbol")).upper() == base
        ],
        key=lambda item: bootstrap.parse_iso_ms(item.get("start")) or -1,
    )


def _exclude_documented_gaps(
    missing_ranges: list[tuple[int, int]],
    documented: list[dict[str, Any]],
    base: str,
) -> list[tuple[int, int]]:
    """Remove only exact observed half-open gaps frozen as documented gaps."""
    expected = []
    for item in documented:
        start = bootstrap.parse_iso_ms(item.get("start"))
        end = bootstrap.parse_iso_ms(item.get("end"))
        if start is None or end is None or end <= start:
            raise OrchestrationError(f"invalid documented gap for {base}: {item!r}")
        expected.append((start, end))
    observed = set(missing_ranges)
    missing_expected = [item for item in expected if item not in observed]
    if missing_expected:
        raise OrchestrationError(
            f"{base} documented source gap does not exactly match staged candles: "
            f"{missing_expected!r}"
        )
    expected_set = set(expected)
    return [item for item in missing_ranges if item not in expected_set]


def _missing_jobs(
    missing_ranges: list[tuple[int, int]],
    allowed: list[dict[str, Any]],
    base: str,
) -> list[dict[str, Any]]:
    jobs: list[dict[str, Any]] = []
    normalized = [
        (bootstrap.parse_iso_ms(item["start"]), bootstrap.parse_iso_ms(item["end"]), item)
        for item in allowed
    ]
    if any(start is None or end is None for start, end, _ in normalized):
        raise OrchestrationError(f"invalid allowed repair range for {base}")
    for missing_start, missing_end_exclusive in missing_ranges:
        cursor = missing_start
        required_end = missing_end_exclusive
        for start, end, item in normalized:
            assert start is not None and end is not None
            if end <= cursor or start >= required_end:
                continue
            if start > cursor:
                raise OrchestrationError(
                    f"{base} has a gap outside its declared API repair contract at {bootstrap.iso_ms(cursor)}"
                )
            clip_end = min(required_end, end)
            jobs.extend(partition_api_range(
                item["source"], item["marketSymbol"], cursor, clip_end, float(item["priceFactor"])
            ))
            cursor = clip_end
            if cursor >= required_end:
                break
        if cursor < required_end:
            raise OrchestrationError(
                f"{base} has an archive/interior gap not authorized for API repair: "
                f"{bootstrap.iso_ms(cursor)}..{bootstrap.iso_ms(required_end)}"
            )
    return jobs


def _canonical_missing_ranges(
    stats: Any,
    raw_missing_ranges: list[tuple[int, int]],
    requested_start: int,
    requested_end_inclusive: int,
    base: str,
) -> list[dict[str, Any]]:
    """Translate the legacy scanner's boundary pairs into strict half-open gaps.

    ``stream_continuity_scan`` intentionally reports neighbouring observed
    timestamps, not missing intervals.  Every consumer must pass through this
    one translation point; adding a minute anywhere else is forbidden.
    """
    if (
        requested_start % INTERVAL_MS
        or requested_end_inclusive % INTERVAL_MS
        or requested_end_inclusive < requested_start
    ):
        raise OrchestrationError(f"invalid requested continuity bounds for {base}")
    count = int(getattr(stats, "count", 0))
    first = getattr(stats, "first_time", None)
    last = getattr(stats, "last_time", None)
    first_ms = int(first) * 1000 if first is not None else None
    last_ms = int(last) * 1000 if last is not None else None
    canonical: list[dict[str, Any]] = []
    for raw_previous, raw_following in raw_missing_ranges:
        if raw_previous % INTERVAL_MS or raw_following % INTERVAL_MS:
            raise OrchestrationError(f"unaligned raw continuity gap for {base}")
        if count == 0:
            if (
                len(raw_missing_ranges) != 1
                or first_ms is not None
                or last_ms is not None
                or (raw_previous, raw_following)
                != (requested_start, requested_end_inclusive)
            ):
                raise OrchestrationError(f"invalid empty-frame continuity audit for {base}")
            kind = "empty"
            start, end = requested_start, requested_end_inclusive + INTERVAL_MS
        elif (
            first_ms is not None
            and first_ms > requested_start
            and (raw_previous, raw_following) == (requested_start, first_ms)
        ):
            kind = "leading"
            start, end = requested_start, first_ms
        elif (
            last_ms is not None
            and last_ms < requested_end_inclusive
            and (raw_previous, raw_following) == (last_ms, requested_end_inclusive)
        ):
            kind = "trailing"
            start, end = last_ms + INTERVAL_MS, requested_end_inclusive + INTERVAL_MS
        else:
            kind = "internal"
            start, end = raw_previous + INTERVAL_MS, raw_following
            if (
                first_ms is None
                or last_ms is None
                or raw_previous < first_ms
                or raw_following > last_ms
            ):
                raise OrchestrationError(f"raw internal continuity pair is outside frame for {base}")
        if end <= start or start % INTERVAL_MS or end % INTERVAL_MS:
            raise OrchestrationError(f"non-positive canonical continuity gap for {base}")
        canonical.append({
            "kind": kind,
            "startMs": start,
            "endExclusiveMs": end,
            "start": bootstrap.iso_ms(start),
            "end": bootstrap.iso_ms(end),
            "minutes": (end - start) // INTERVAL_MS,
            "rawPreviousMs": raw_previous,
            "rawFollowingMs": raw_following,
            "rawPrevious": bootstrap.iso_ms(raw_previous),
            "rawFollowing": bootstrap.iso_ms(raw_following),
        })
    canonical.sort(key=lambda item: (int(item["startMs"]), int(item["endExclusiveMs"])))
    for left, right in zip(canonical, canonical[1:]):
        if int(right["startMs"]) < int(left["endExclusiveMs"]):
            raise OrchestrationError(f"overlapping canonical continuity gaps for {base}")
    return canonical


def plan_missing_api_repairs(
    orchestration: dict[str, Any],
    stage_index: dict[str, Any],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    planned: dict[str, list[dict[str, Any]]] = {}
    audits: list[dict[str, Any]] = []
    stage_root = Path(orchestration["staging"]["root"])
    for base in orchestration["readyBases"]:
        frame = stage_index["symbols"][base]["timeframes"][TIMEFRAME]
        path = confined_stage_path(
            stage_root,
            okx.history_path(base, frame, stage_root),
            f"staging history for {base}",
        )
        requested_start = bootstrap.parse_iso_ms(frame.get("requestedStart"))
        requested_end = bootstrap.parse_iso_ms(frame.get("requestedEnd"))
        if requested_start is None or requested_end is None:
            raise OrchestrationError(f"stage frame has invalid requested bounds: {base}")
        stats, raw_missing, audit = repair.stream_continuity_scan(
            path, INTERVAL_MS, requested_start, requested_end
        )
        missing_records = _canonical_missing_ranges(
            stats, raw_missing, requested_start, requested_end, base
        )
        missing = [
            (int(item["startMs"]), int(item["endExclusiveMs"]))
            for item in missing_records
        ]
        documented = _documented_gaps_for_base(orchestration, base)
        repairable_missing = _exclude_documented_gaps(missing, documented, base)
        jobs = _missing_jobs(
            repairable_missing, _ranges_for_base(orchestration, base), base
        )
        planned[base] = jobs
        audits.append({
            "baseSymbol": base,
            "existingRows": stats.count,
            "rawMissingPairs": len(raw_missing),
            "missingRanges": len(missing),
            "canonicalMissingRanges": missing_records,
            "documentedSourceGaps": len(documented),
            "repairableMissingRanges": len(repairable_missing),
            "physicalRequests": len(jobs),
            "audit": audit,
        })
    return planned, audits


def _normalized_source_segments(frame: dict[str, Any], base: str) -> list[dict[str, Any]]:
    segments: list[dict[str, Any]] = []
    raw_segments = frame.get("sourceSegments")
    if not isinstance(raw_segments, list) or not raw_segments:
        raise OrchestrationError(f"stage frame has no frozen source segments: {base}")
    for index, raw in enumerate(raw_segments):
        if not isinstance(raw, dict):
            raise OrchestrationError(f"invalid source segment for {base}: {raw!r}")
        start = bootstrap.parse_iso_ms(raw.get("start"))
        end = bootstrap.parse_iso_ms(raw.get("end"))
        source = str(raw.get("source") or "")
        symbol = str(raw.get("marketSymbol") or "")
        try:
            factor = float(raw.get("priceFactor", 1.0))
        except (TypeError, ValueError) as error:
            raise OrchestrationError(f"invalid source segment factor for {base}") from error
        if (
            start is None
            or end is None
            or end <= start
            or start % INTERVAL_MS
            or end % INTERVAL_MS
            or not symbol
            or not math.isfinite(factor)
            or factor <= 0
        ):
            raise OrchestrationError(f"invalid source segment for {base}: {raw!r}")
        # Validate the adapter without issuing a request.
        if _api_source(source) not in {"okx", "binance", "binance_spot", "bybit", "bybit_spot"}:
            raise OrchestrationError(f"unsupported source segment for {base}: {source!r}")
        segments.append({
            "segmentIndex": index,
            "source": source,
            "adapterSource": _api_source(source),
            "marketSymbol": symbol,
            "priceFactor": factor,
            "startMs": start,
            "endExclusiveMs": end,
            "start": bootstrap.iso_ms(start),
            "end": bootstrap.iso_ms(end),
        })
    segments.sort(key=lambda item: (int(item["startMs"]), int(item["endExclusiveMs"])))
    for left, right in zip(segments, segments[1:]):
        if int(right["startMs"]) < int(left["endExclusiveMs"]):
            raise OrchestrationError(f"overlapping source segments for {base}")
    return segments


def _split_gap_by_source_segments(
    base: str,
    gap: dict[str, Any],
    segments: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Intersect one canonical gap with frozen ownership, rejecting holes/overlap."""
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
            relation = "overlap" if start < cursor else "hole"
            raise OrchestrationError(
                f"{base} canonical gap crosses a source-segment {relation} at "
                f"{bootstrap.iso_ms(cursor)}"
            )
        core = {
            "baseSymbol": base,
            "gapId": str(gap["gapId"]),
            "gapKind": str(gap["kind"]),
            "segmentIndex": int(segment["segmentIndex"]),
            "contractSource": str(segment["source"]),
            "source": str(segment["adapterSource"]),
            "marketSymbol": str(segment["marketSymbol"]),
            "priceFactor": float(segment["priceFactor"]),
            "startMs": start,
            "endExclusiveMs": end,
            "start": bootstrap.iso_ms(start),
            "end": bootstrap.iso_ms(end),
            "minutes": (end - start) // INTERVAL_MS,
        }
        core["sourcePieceId"] = sha256_json(core)
        pieces.append(core)
        cursor = end
    if cursor != gap_end:
        raise OrchestrationError(
            f"{base} canonical gap is not fully owned by source segments: "
            f"{bootstrap.iso_ms(cursor)}..{bootstrap.iso_ms(gap_end)}"
        )
    return pieces


def _piece_is_previously_authorized(
    orchestration: dict[str, Any], piece: dict[str, Any]
) -> bool:
    cursor = int(piece["startMs"])
    end = int(piece["endExclusiveMs"])
    ranges: list[tuple[int, int]] = []
    for item in _ranges_for_base(orchestration, str(piece["baseSymbol"])):
        if (
            str(item.get("source")) != str(piece["contractSource"])
            or str(item.get("marketSymbol")) != str(piece["marketSymbol"])
        ):
            continue
        start = bootstrap.parse_iso_ms(item.get("start"))
        following = bootstrap.parse_iso_ms(item.get("end"))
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


def _inspect_api_cache(url: str) -> dict[str, Any]:
    path = _absolute_lexical(builder.market.cache_key(url))
    cache_root = _absolute_lexical(builder.market.CACHE)
    _inside(cache_root, path, "API response cache")
    evidence: dict[str, Any] = {
        "cacheKey": path.stem,
        "cachePath": str(path),
    }
    if not path.exists():
        evidence["cacheStatus"] = "absent"
        return evidence
    try:
        raw = _stable_opened_bytes(
            path,
            label="API response cache",
            root=cache_root,
        )
        payload = json.loads(raw)
        builder.market.validate_candle_payload_for_url(url, payload)
        source = builder.market.candle_source_for_url(url)
        parsed_rows = builder.market.parse_candles(source, payload) if source else []
    except (OSError, UnicodeError, json.JSONDecodeError, RuntimeError, TypeError, ValueError) as error:
        raise OrchestrationError(f"invalid pre-existing API response cache: {path}") from error
    evidence.update({
        "cacheStatus": "present-valid",
        "cacheSha256": hashlib.sha256(raw).hexdigest(),
        "cacheBytes": len(raw),
        "cachePayloadRows": len(parsed_rows),
    })
    return evidence


def _history_plan_snapshot(
    path: Path,
    frame: dict[str, Any],
    base: str,
) -> tuple[Any, list[tuple[int, int]], dict[str, Any], dict[str, Any]]:
    requested_start = bootstrap.parse_iso_ms(frame.get("requestedStart"))
    requested_end = bootstrap.parse_iso_ms(frame.get("requestedEnd"))
    if requested_start is None or requested_end is None:
        raise OrchestrationError(f"stage frame has invalid requested bounds: {base}")
    before = path.stat()
    stats, raw_missing, audit = repair.stream_continuity_scan(
        path, INTERVAL_MS, requested_start, requested_end
    )
    digest = sha256_file(path)
    after = path.stat()
    if (
        before.st_size != after.st_size
        or before.st_mtime_ns != after.st_mtime_ns
        or getattr(before, "st_ino", None) != getattr(after, "st_ino", None)
    ):
        raise OrchestrationError(f"stage history changed while repair plan was scanned: {base}")
    first_ms = int(stats.first_time) * 1000 if stats.first_time is not None else None
    last_ms = int(stats.last_time) * 1000 if stats.last_time is not None else None
    if (
        int(frame.get("count", -1)) != int(stats.count)
        or bootstrap.parse_iso_ms(frame.get("start")) != first_ms
        or bootstrap.parse_iso_ms(frame.get("end")) != last_ms
    ):
        raise OrchestrationError(f"stage history metadata drifted while planning: {base}")
    binding = {
        "baseSymbol": base,
        "path": str(path),
        "sha256": digest,
        "bytes": int(after.st_size),
        "count": int(stats.count),
        "start": bootstrap.iso_ms(first_ms) if first_ms is not None else None,
        "end": bootstrap.iso_ms(last_ms) if last_ms is not None else None,
        "requestedStart": bootstrap.iso_ms(requested_start),
        "requestedEnd": bootstrap.iso_ms(requested_end),
    }
    return stats, raw_missing, audit, binding


def _archive_state_projection(state: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "schemaVersion", "orchestrationPath", "orchestrationSha256",
        "toolchainBundleSha256", "bootstrapPlanSha256", "formalIndexSha256",
        "lastStageIndexSha256", "pendingStageIndexSha256", "pendingStageIndexPhase",
        "cacheLockPath", "cacheLockSha256", "prefetchReportPath",
        "prefetchReportSha256", "archiveReportPath", "archiveReportSha256",
        "archiveSummary",
    )
    return {key: copy.deepcopy(state.get(key)) for key in keys}


def _build_api_repair_contract(
    orchestration: dict[str, Any],
    state: dict[str, Any],
    state_path: Path,
    stage_index: dict[str, Any],
    *,
    pre_plan_state_sha256: str,
) -> dict[str, Any]:
    """Derive the deterministic offline contract consumed by the network phase."""
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    stage_index_path = confined_stage_path(
        stage_root, Path(orchestration["staging"]["indexPath"]), "staging index"
    )
    archive_path = confined_stage_path(
        stage_root, Path(str(state.get("archiveReportPath"))), "archive apply report"
    )
    cache_lock_path = confined_stage_path(
        stage_root, Path(str(state.get("cacheLockPath"))), "archive cache lock"
    )
    if not cache_lock_path.is_file():
        raise OrchestrationError("archive cache lock path/SHA drifted before API planning")
    _cache_lock_payload, _cache_lock_sha, _cache_lock_bytes = (
        _stable_read_json_binding(
            cache_lock_path,
            label="API planning archive cache lock",
            root=stage_root,
            expected_sha256=str(state.get("cacheLockSha256", "")),
        )
    )
    bootstrap_plan, _bootstrap_sha, _bootstrap_bytes = _stable_read_json_binding(
        Path(orchestration["bootstrapPlan"]["path"]),
        label="API planning discovery plan",
        root=ROOT,
        expected_sha256=str(orchestration["bootstrapPlan"]["sha256"]),
    )
    actions = {
        str(action["baseSymbol"]).upper(): action
        for action in bootstrap_plan.get("actions", [])
        if isinstance(action, dict) and action.get("status") == "ready"
    }
    if set(actions) != set(orchestration["readyBases"]):
        raise OrchestrationError("repair plan action coverage drifted from orchestration")

    histories: list[dict[str, Any]] = []
    frame_audits: list[dict[str, Any]] = []
    raw_gaps: list[dict[str, Any]] = []
    documented_exclusions: list[dict[str, Any]] = []
    actionable_gaps: list[dict[str, Any]] = []
    source_pieces: list[dict[str, Any]] = []
    jobs: list[dict[str, Any]] = []
    continuation_splits = [
        item for item in state.get("v9RepairContinuationSplits", [])
        if isinstance(item, dict)
    ]
    for base in sorted(orchestration["readyBases"]):
        frame = stage_index["symbols"][base]["timeframes"][TIMEFRAME]
        path = confined_stage_path(
            stage_root,
            okx.history_path(base, frame, stage_root),
            f"staging history for {base}",
        )
        stats, raw_missing, audit, history_binding = _history_plan_snapshot(path, frame, base)
        histories.append(history_binding)
        requested_start = bootstrap.parse_iso_ms(frame["requestedStart"])
        requested_end = bootstrap.parse_iso_ms(frame["requestedEnd"])
        assert requested_start is not None and requested_end is not None
        canonical = _canonical_missing_ranges(
            stats, raw_missing, requested_start, requested_end, base
        )
        for gap in canonical:
            gap_core = {
                "baseSymbol": base,
                "kind": gap["kind"],
                "startMs": gap["startMs"],
                "endExclusiveMs": gap["endExclusiveMs"],
                "start": gap["start"],
                "end": gap["end"],
                "minutes": gap["minutes"],
                "rawPreviousMs": gap["rawPreviousMs"],
                "rawFollowingMs": gap["rawFollowingMs"],
                "rawPrevious": gap["rawPrevious"],
                "rawFollowing": gap["rawFollowing"],
            }
            gap_core["gapId"] = sha256_json(gap_core)
            raw_gaps.append(gap_core)
        documented = _documented_gaps_for_base(orchestration, base)
        canonical_pairs = [
            (int(item["startMs"]), int(item["endExclusiveMs"])) for item in canonical
        ]
        actionable_pairs = _exclude_documented_gaps(canonical_pairs, documented, base)
        actionable_set = set(actionable_pairs)
        by_pair = {
            (int(item["startMs"]), int(item["endExclusiveMs"])): item
            for item in raw_gaps if item["baseSymbol"] == base
        }
        documented_pairs = set(canonical_pairs) - actionable_set
        for item in documented:
            start = bootstrap.parse_iso_ms(item.get("start"))
            end = bootstrap.parse_iso_ms(item.get("end"))
            assert start is not None and end is not None
            gap = by_pair[(start, end)]
            documented_exclusions.append({
                "baseSymbol": base,
                "gapId": gap["gapId"],
                "start": gap["start"],
                "end": gap["end"],
                "minutes": gap["minutes"],
                "documentedGap": copy.deepcopy(item),
            })
        if documented_pairs != {
            (
                bootstrap.parse_iso_ms(item.get("start")),
                bootstrap.parse_iso_ms(item.get("end")),
            )
            for item in documented
        }:
            raise OrchestrationError(f"documented exclusion accounting drifted for {base}")
        segments = _normalized_source_segments(frame, base)
        for pair in sorted(actionable_set):
            gap = copy.deepcopy(by_pair[pair])
            actionable_gaps.append(gap)
            for piece in _split_gap_by_source_segments(base, gap, segments):
                previously_authorized = _piece_is_previously_authorized(orchestration, piece)
                piece["authorizationStatus"] = (
                    "preauthorized-bounded-range" if previously_authorized else "review-required"
                )
                logical_pages = math.ceil(int(piece["minutes"]) / LOGICAL_PAGE_SIZE)
                piece["logicalPages"] = logical_pages
                piece_jobs = partition_api_range(
                    str(piece["contractSource"]),
                    str(piece["marketSymbol"]),
                    int(piece["startMs"]),
                    int(piece["endExclusiveMs"]),
                    float(piece["priceFactor"]),
                )
                split_points = sorted({
                    int(item["splitMs"])
                    for item in continuation_splits
                    if str(item.get("baseSymbol") or "").upper() == base
                    and str(item.get("contractSource") or "") == str(piece["contractSource"])
                    and str(item.get("source") or "") == str(piece["source"])
                    and str(item.get("marketSymbol") or "") == str(piece["marketSymbol"])
                    and int(item.get("gapStartMs", -1)) == int(piece["startMs"])
                    and int(item.get("gapEndMs", -1)) == int(piece["endExclusiveMs"])
                    and int(piece["startMs"]) < int(item.get("splitMs", -1)) < int(piece["endExclusiveMs"])
                })
                if split_points:
                    boundaries = [int(piece["startMs"]), *split_points, int(piece["endExclusiveMs"])]
                    piece_jobs = []
                    for left, right in zip(boundaries, boundaries[1:]):
                        piece_jobs.extend(partition_api_range(
                            str(piece["contractSource"]),
                            str(piece["marketSymbol"]),
                            left,
                            right,
                            float(piece["priceFactor"]),
                        ))
                    if len(piece_jobs) <= 1:
                        raise OrchestrationError(
                            f"continuation split did not create multiple jobs: {base}"
                        )
                    piece["continuationSplitMs"] = split_points
                piece["requestJobs"] = len(piece_jobs)
                source_pieces.append(copy.deepcopy(piece))
                for page_index, raw_job in enumerate(piece_jobs):
                    job_core = {
                        "baseSymbol": base,
                        "gapId": gap["gapId"],
                        "gapKind": gap["kind"],
                        "sourcePieceId": piece["sourcePieceId"],
                        "pageIndex": page_index,
                        "contractSource": raw_job["contractSource"],
                        "source": raw_job["source"],
                        "marketSymbol": raw_job["marketSymbol"],
                        "priceFactor": raw_job["priceFactor"],
                        "start": int(raw_job["start"]),
                        "end": int(raw_job["end"]),
                        "startIso": bootstrap.iso_ms(int(raw_job["start"])),
                        "endInclusiveIso": bootstrap.iso_ms(int(raw_job["end"])),
                        "endExclusive": int(raw_job["end"]) + INTERVAL_MS,
                        "endExclusiveIso": bootstrap.iso_ms(int(raw_job["end"]) + INTERVAL_MS),
                        "canonicalUrl": raw_job["canonicalUrl"],
                        "authorizationStatus": piece["authorizationStatus"],
                    }
                    job_core["jobId"] = sha256_json(job_core)
                    job_core.update(_inspect_api_cache(str(raw_job["canonicalUrl"])))
                    jobs.append(job_core)
        action = actions[base]
        frame_audits.append({
            "baseSymbol": base,
            "existingRows": int(stats.count),
            "rawGapRanges": len(canonical),
            "rawGapMinutes": sum(int(item["minutes"]) for item in canonical),
            "documentedGapRanges": len(documented),
            "actionableGapRanges": len(actionable_set),
            "requiredEventMinutes": sorted(str(item) for item in action.get("requiredEventMinutes", [])),
            "sourceSegments": segments,
            "continuityAudit": audit,
        })

    raw_gaps.sort(key=lambda item: (item["baseSymbol"], int(item["startMs"])))
    documented_exclusions.sort(key=lambda item: (item["baseSymbol"], item["start"]))
    actionable_gaps.sort(key=lambda item: (item["baseSymbol"], int(item["startMs"])))
    source_pieces.sort(key=lambda item: (item["baseSymbol"], int(item["startMs"])))
    jobs.sort(key=lambda item: (item["baseSymbol"], int(item["start"]), int(item["pageIndex"])))
    if len({str(item["jobId"]) for item in jobs}) != len(jobs):
        raise OrchestrationError("duplicate canonical API repair job id")
    if len({str(item["canonicalUrl"]) for item in jobs}) != len(jobs):
        raise OrchestrationError("duplicate canonical API repair URL")
    if any(int(item["logicalPages"]) > MAX_SINGLE_LOGICAL_API_RANGE for item in source_pieces):
        raise OrchestrationError("one API repair source piece exceeds the single-range page cap")
    if sum(int(item["logicalPages"]) for item in source_pieces) > GLOBAL_LOGICAL_API_PAGE_CAP:
        raise OrchestrationError("API repair plan exceeds the global logical page cap")
    unreviewed_scope = [
        {
            key: copy.deepcopy(piece[key])
            for key in (
                "sourcePieceId", "baseSymbol", "gapId", "gapKind", "contractSource",
                "source", "marketSymbol", "priceFactor", "start", "end", "minutes",
                "logicalPages", "requestJobs",
            )
        }
        for piece in source_pieces
        if piece["authorizationStatus"] == "review-required"
    ]
    source_job_counts = Counter(str(item["contractSource"]) for item in jobs)
    adapter_job_counts = Counter(str(item["source"]) for item in jobs)
    cache_counts = Counter(str(item["cacheStatus"]) for item in jobs)
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    stage_index_sha, stage_index_bytes = _stable_hash_binding(
        stage_index_path,
        label="API planning staging index binding",
        root=stage_root,
    )
    archive_sha, archive_bytes = _stable_hash_binding(
        archive_path,
        label="API planning archive report binding",
        root=stage_root,
    )
    cache_lock_sha, cache_lock_bytes = _stable_hash_binding(
        cache_lock_path,
        label="API planning cache lock binding",
        root=stage_root,
    )
    contract = {
        "schemaVersion": API_REPAIR_PLAN_SCHEMA,
        "bindings": {
            "orchestration": {
                "path": str(Path(state["orchestrationPath"])),
                "sha256": str(state["orchestrationSha256"]).lower(),
            },
            "toolchainBundleSha256": str(state["toolchainBundleSha256"]).lower(),
            "bootstrapPlanSha256": str(state["bootstrapPlanSha256"]).lower(),
            "formalIndexSha256": str(state["formalIndexSha256"]).lower(),
            "state": {
                "path": str(state_path),
                "prePlanSha256": pre_plan_state_sha256,
                "archiveProjection": _archive_state_projection(state),
            },
            "stageIndex": {
                "path": str(stage_index_path),
                "sha256": stage_index_sha,
                "bytes": stage_index_bytes,
            },
            "archiveReport": {
                "path": str(archive_path),
                "sha256": archive_sha,
                "bytes": archive_bytes,
            },
            "archiveCacheLock": {
                "path": str(cache_lock_path),
                "sha256": cache_lock_sha,
                "bytes": cache_lock_bytes,
            },
            "histories": histories,
            "marketCacheRoot": str(_absolute_lexical(builder.market.CACHE)),
        },
        "frameAudits": frame_audits,
        "rawGaps": raw_gaps,
        "documentedExclusions": documented_exclusions,
        "actionableGaps": actionable_gaps,
        "sourcePieces": source_pieces,
        "jobs": jobs,
        "scope": {
            "reviewRequired": bool(unreviewed_scope),
            "preauthorizedSourcePieces": sum(
                item["authorizationStatus"] == "preauthorized-bounded-range"
                for item in source_pieces
            ),
            "unreviewedSourcePieces": unreviewed_scope,
            "unreviewedScopeSha256": sha256_json(unreviewed_scope),
        },
        "counts": {
            "historyFrames": len(histories),
            "historyBytes": sum(int(item["bytes"]) for item in histories),
            "historyRows": sum(int(item["count"]) for item in histories),
            "rawGapRanges": len(raw_gaps),
            "rawGapMinutes": sum(int(item["minutes"]) for item in raw_gaps),
            "documentedGapRanges": len(documented_exclusions),
            "documentedGapMinutes": sum(int(item["minutes"]) for item in documented_exclusions),
            "actionableGapRanges": len(actionable_gaps),
            "actionableGapMinutes": sum(int(item["minutes"]) for item in actionable_gaps),
            "sourcePieces": len(source_pieces),
            "logicalApiPages": sum(int(item["logicalPages"]) for item in source_pieces),
            "apiRequestJobs": len(jobs),
            "maximumHttpAttemptsPerJob": MAX_HTTP_ATTEMPTS_PER_API_JOB,
            "physicalHttpAttemptUpperBound": len(jobs) * MAX_HTTP_ATTEMPTS_PER_API_JOB,
            "jobsByContractSource": dict(sorted(source_job_counts.items())),
            "jobsByAdapterSource": dict(sorted(adapter_job_counts.items())),
            "jobsByCacheStatus": dict(sorted(cache_counts.items())),
        },
    }
    try:
        api_v8_contract.validate_v8_contract_graph(
            contract, bootstrap_plan, orchestration
        )
    except api_v8_contract.V8ContractGraphError as error:
        raise OrchestrationError(
            f"built API repair contract failed its semantic graph: {error}"
        ) from error
    return contract


def _repair_contract_static_view(contract: dict[str, Any]) -> dict[str, Any]:
    value = copy.deepcopy(contract)
    for job in value.get("jobs", []):
        for key in ("cacheStatus", "cacheSha256", "cacheBytes", "cachePayloadRows"):
            job.pop(key, None)
    counts = value.get("counts")
    if isinstance(counts, dict):
        counts.pop("jobsByCacheStatus", None)
    return value


def _validate_repair_plan_document(
    plan: Any,
    *,
    orchestration: dict[str, Any],
    discovery_plan: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if not isinstance(plan, dict) or plan.get("schemaVersion") != API_REPAIR_PLAN_SCHEMA:
        raise OrchestrationError("unsupported API repair plan schema")
    contract = plan.get("contract")
    if not isinstance(contract, dict) or contract.get("schemaVersion") != API_REPAIR_PLAN_SCHEMA:
        raise OrchestrationError("API repair plan has no canonical contract")
    actual = sha256_json(contract)
    if str(plan.get("contractSha256", "")).lower() != actual:
        raise OrchestrationError("API repair plan canonical contract SHA-256 drifted")
    if discovery_plan is None:
        discovery_plan, _discovery_sha, _discovery_bytes = _stable_read_json_binding(
            Path(orchestration["bootstrapPlan"]["path"]),
            label="API repair contract discovery plan",
            root=ROOT,
            expected_sha256=str(orchestration["bootstrapPlan"]["sha256"]),
        )
    try:
        context = api_v8_contract.validate_v8_contract_graph(
            contract, discovery_plan, orchestration
        )
    except api_v8_contract.V8ContractGraphError as error:
        raise OrchestrationError(
            f"API repair plan semantic contract graph drifted: {error}"
        ) from error
    if context["contractSha256"] != actual:
        raise OrchestrationError("API repair plan semantic contract SHA-256 drifted")
    counts = contract.get("counts")
    jobs = contract.get("jobs")
    if (
        not isinstance(counts, dict)
        or not isinstance(jobs, list)
        or int(counts.get("apiRequestJobs", -1)) != len(jobs)
        or int(counts.get("physicalHttpAttemptUpperBound", -1))
        != len(jobs) * MAX_HTTP_ATTEMPTS_PER_API_JOB
    ):
        raise OrchestrationError("API repair plan request budget is internally inconsistent")
    return contract


def _require_exact_api_repair_budget(
    contract: dict[str, Any], authorized_attempts: int
) -> int:
    jobs = contract.get("jobs")
    counts = contract.get("counts")
    if not isinstance(jobs, list) or not isinstance(counts, dict):
        raise OrchestrationError("API repair contract has no canonical jobs/budget")
    exact = len(jobs) * MAX_HTTP_ATTEMPTS_PER_API_JOB
    if (
        int(counts.get("apiRequestJobs", -1)) != len(jobs)
        or int(counts.get("physicalHttpAttemptUpperBound", -1)) != exact
        or int(counts.get("maximumHttpAttemptsPerJob", -1))
        != MAX_HTTP_ATTEMPTS_PER_API_JOB
    ):
        raise OrchestrationError("API repair plan request budget is internally inconsistent")
    if authorized_attempts != exact:
        raise OrchestrationError(
            f"exact physical HTTP-attempt budget mismatch: planned {exact} "
            f"({len(jobs)} jobs x {MAX_HTTP_ATTEMPTS_PER_API_JOB}), "
            f"authorized {authorized_attempts}"
        )
    return exact


def _read_prior_api_failure_report(
    stage_root: Path,
    expected_plan_sha256: str,
    expected_report_sha256: str | None,
) -> dict[str, Any] | None:
    if expected_report_sha256 is None:
        return None
    expected_report = _require_sha(
        expected_report_sha256, "expected prior API repair result SHA-256"
    )
    path = _prior_api_result_artifact_path(stage_root, expected_report)
    if not path.is_file():
        raise OrchestrationError("frozen prior API repair result path/SHA drifted")
    try:
        report, _report_sha, _report_bytes = _stable_read_json_binding(
            path,
            label="frozen prior API repair result",
            root=stage_root,
            expected_sha256=expected_report,
        )
    except OrchestrationError:
        return None
    if (
        not isinstance(report, dict)
        or report.get("schemaVersion") != API_REPAIR_RESULT_SCHEMA
        or report.get("status") != "incomplete"
        or str(report.get("repairPlanSha256", "")).lower() != expected_plan_sha256
        or not isinstance(report.get("jobReports"), list)
    ):
        return None
    return report


def _prior_api_result_artifact_path(stage_root: Path, result_sha256: str) -> Path:
    expected = _require_sha(result_sha256, "prior API repair result SHA-256")
    evidence_root = _execution_evidence_paths(stage_root)["evidenceRoot"]
    return confined_stage_path(
        stage_root,
        evidence_root / f"prior-result-{expected}.json",
        "frozen prior API repair result",
    )


def _freeze_api_result_artifact(
    stage_root: Path, payload: dict[str, Any]
) -> tuple[Path, str, int]:
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    path = _prior_api_result_artifact_path(stage_root, digest)
    if path.exists():
        if _stable_opened_bytes(
            path,
            label="frozen prior API repair result artifact",
            root=stage_root,
        ) != raw:
            raise OrchestrationError("frozen prior API repair result artifact conflicts")
    else:
        _write_bytes_atomic(path, raw)
        if _stable_opened_bytes(
            path,
            label="persisted frozen prior API repair result artifact",
            root=stage_root,
        ) != raw:
            raise OrchestrationError("frozen prior API repair result artifact drifted")
    return path, digest, len(raw)


def _api_mutex_path_for_orchestration(orchestration_path: Path) -> Path:
    lexical = _absolute_lexical(orchestration_path)
    if lexical.name != ORCHESTRATION_NAME:
        raise OrchestrationError(
            "orchestration plan must use the canonical fixed filename before mutex acquisition"
        )
    stage_root = safe_stage_root(lexical.parent, ROOT)
    return confined_stage_path(
        stage_root,
        stage_root / API_REPAIR_EXECUTION_LOCK_NAME,
        "API repair mutex",
    )


def _require_api_mutex_capability(
    capability: _ApiMutexCapability | None,
    stage_root: Path,
) -> _ApiMutexCapability:
    expected = confined_stage_path(
        stage_root,
        stage_root / API_REPAIR_EXECUTION_LOCK_NAME,
        "API repair mutex",
    )
    with _API_MUTEX_CAPABILITIES_GUARD:
        if (
            not isinstance(capability, _ApiMutexCapability)
            or not capability.active
            or capability.path != expected
            or _API_MUTEX_CAPABILITIES.get(id(capability)) is not capability
        ):
            raise OrchestrationError(
                "API journal inspection/recovery requires the held stage mutex capability"
            )
    return capability


@contextmanager
def _api_execution_mutex(
    path: Path, *, create: bool = True
) -> Iterator[_ApiMutexCapability]:
    """Hold one OS-backed, crash-released mutex at the fixed stage path."""
    if create:
        path.parent.mkdir(parents=True, exist_ok=True)
    try:
        handle = path.open("a+b" if create else "r+b")
    except FileNotFoundError as error:
        raise OrchestrationError(
            "read-only runtime refuses a missing fixed API mutex file"
        ) from error
    locked = False
    try:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
            os.fsync(handle.fileno())
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            locked = True
        except (OSError, BlockingIOError) as error:
            raise OrchestrationError("another API repair executor holds the stage mutex") from error
        capability = _ApiMutexCapability(_absolute_lexical(path))
        with _API_MUTEX_CAPABILITIES_GUARD:
            _API_MUTEX_CAPABILITIES[id(capability)] = capability
        try:
            yield capability
        finally:
            with _API_MUTEX_CAPABILITIES_GUARD:
                capability.active = False
                _API_MUTEX_CAPABILITIES.pop(id(capability), None)
    finally:
        if locked:
            try:
                handle.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        handle.close()


def _write_bytes_atomic(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = __import__("tempfile").mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _execution_evidence_paths(stage_root: Path) -> dict[str, Path]:
    return {
        "mutex": confined_stage_path(
            stage_root, stage_root / API_REPAIR_EXECUTION_LOCK_NAME, "API repair mutex"
        ),
        "intent": confined_stage_path(
            stage_root,
            stage_root / API_REPAIR_EXECUTION_INTENT_NAME,
            "API repair execution intent",
        ),
        "manifest": confined_stage_path(
            stage_root,
            stage_root / API_REPAIR_LEDGER_MANIFEST_NAME,
            "API repair ledger manifest",
        ),
        "ledgerRoot": confined_stage_path(
            stage_root,
            stage_root / API_REPAIR_LEDGER_DIRECTORY_NAME,
            "API repair ledger directory",
        ),
        "responseRoot": confined_stage_path(
            stage_root,
            stage_root / API_REPAIR_RESPONSE_DIRECTORY_NAME,
            "API repair response directory",
        ),
        "evidenceRoot": confined_stage_path(
            stage_root,
            stage_root / API_REPAIR_EVIDENCE_DIRECTORY_NAME,
            "API repair frozen evidence directory",
        ),
    }


def _job_ledger_identity(
    execution_id: str,
    repair_plan_sha256: str,
    contract_sha256: str,
    job: dict[str, Any],
) -> dict[str, Any]:
    return {
        "schemaVersion": API_REPAIR_JOB_LEDGER_SCHEMA,
        "executionId": execution_id,
        "repairPlanSha256": repair_plan_sha256,
        "contractSha256": contract_sha256,
        "jobId": job["jobId"],
        "baseSymbol": job["baseSymbol"],
        "contractSource": job["contractSource"],
        "source": job["source"],
        "marketSymbol": job["marketSymbol"],
        "start": job["start"],
        "end": job["end"],
        "canonicalUrl": job["canonicalUrl"],
        "maximumAttempts": MAX_HTTP_ATTEMPTS_PER_API_JOB,
    }


def _initial_job_ledger(identity: dict[str, Any]) -> dict[str, Any]:
    return {
        **copy.deepcopy(identity),
        "updatedAt": utc_now(),
        "status": "pending",
        "attemptCount": 0,
        "attempts": [],
        "result": None,
        "lastError": None,
    }


def _validate_job_ledger(
    ledger: Any,
    identity: dict[str, Any],
    path: Path,
) -> dict[str, Any]:
    if not isinstance(ledger, dict):
        raise OrchestrationError(f"invalid API repair job ledger: {path}")
    for key, value in identity.items():
        if ledger.get(key) != value:
            raise OrchestrationError(f"API repair job ledger identity drifted: {path}/{key}")
    attempts = ledger.get("attempts")
    count = ledger.get("attemptCount")
    if (
        type(count) is not int
        or count < 0
        or count > MAX_HTTP_ATTEMPTS_PER_API_JOB
        or not isinstance(attempts, list)
        or len(attempts) != count
        or ledger.get("status") not in {"pending", "in-flight", "complete", "failed"}
    ):
        raise OrchestrationError(f"API repair job ledger attempt/status drifted: {path}")
    for number, attempt in enumerate(attempts, start=1):
        if (
            not isinstance(attempt, dict)
            or attempt.get("number") != number
            or not str(attempt.get("startedAt") or "")
        ):
            raise OrchestrationError(f"API repair job ledger attempt order drifted: {path}")
    if ledger["status"] == "complete" and not isinstance(ledger.get("result"), dict):
        raise OrchestrationError(f"complete API repair ledger has no result: {path}")
    return ledger


def _build_execution_intent_documents(
    stage_root: Path,
    state: dict[str, Any],
    state_sha256: str,
    contract: dict[str, Any],
    repair_plan_sha256: str,
    authorization_sha256: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, dict[str, Any]]]:
    paths = _execution_evidence_paths(stage_root)
    contract_sha = sha256_json(contract)
    execution_id = sha256_json({
        "repairPlanSha256": repair_plan_sha256,
        "repairAuthorizationSha256": authorization_sha256,
        "authorizedStateSha256": state_sha256,
        "contractSha256": contract_sha,
    })
    ledger_entries: list[dict[str, Any]] = []
    ledgers: dict[str, dict[str, Any]] = {}
    for job in contract["jobs"]:
        job_id = str(job["jobId"])
        ledger_path = confined_stage_path(
            stage_root,
            paths["ledgerRoot"] / f"{job_id}.json",
            f"API repair job ledger for {job_id}",
        )
        response_path = confined_stage_path(
            stage_root,
            paths["responseRoot"] / f"{job_id}.json",
            f"API repair response artifact for {job_id}",
        )
        identity = _job_ledger_identity(
            execution_id, repair_plan_sha256, contract_sha, job
        )
        ledgers[job_id] = _initial_job_ledger(identity)
        ledger_entries.append({
            "jobId": job_id,
            "canonicalUrl": job["canonicalUrl"],
            "ledgerPath": str(ledger_path),
            "responseArtifactPath": str(response_path),
        })
    manifest = {
        "schemaVersion": API_REPAIR_LEDGER_SCHEMA,
        "executionId": execution_id,
        "repairPlanSha256": repair_plan_sha256,
        "repairAuthorizationSha256": authorization_sha256,
        "contractSha256": contract_sha,
        "maximumAttemptsPerJob": MAX_HTTP_ATTEMPTS_PER_API_JOB,
        "physicalHttpAttemptUpperBound": len(ledger_entries) * MAX_HTTP_ATTEMPTS_PER_API_JOB,
        "jobs": ledger_entries,
    }
    intent = {
        "schemaVersion": API_REPAIR_EXECUTION_INTENT_SCHEMA,
        "createdAt": utc_now(),
        "status": "running-authority",
        "executionId": execution_id,
        "repairPlanSha256": repair_plan_sha256,
        "repairAuthorizationSha256": authorization_sha256,
        "authorizedStateSha256": state_sha256,
        "archiveStateProjection": _archive_state_projection(state),
        "contractSha256": contract_sha,
        "bindings": copy.deepcopy(contract["bindings"]),
        "jobsSha256": sha256_json(contract["jobs"]),
        "apiRequestJobs": len(contract["jobs"]),
        "physicalHttpAttemptUpperBound": len(contract["jobs"])
        * MAX_HTTP_ATTEMPTS_PER_API_JOB,
        "ledgerManifestPath": str(paths["manifest"]),
        "ledgerManifestSha256": serialized_json_sha256(manifest),
        "responseArtifactRoot": str(paths["responseRoot"]),
    }
    return intent, manifest, ledgers


def _validate_execution_intent_and_manifest(
    stage_root: Path,
    state: dict[str, Any],
    contract: dict[str, Any],
    repair_plan_sha256: str,
    authorization_sha256: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, dict[str, Any]]]:
    paths = _execution_evidence_paths(stage_root)
    intent_path = paths["intent"]
    manifest_path = paths["manifest"]
    if not intent_path.is_file() or not manifest_path.is_file():
        raise OrchestrationError("API repair running state lost its intent/ledger manifest")
    intent, intent_sha, _intent_bytes = _stable_read_json_binding(
        intent_path,
        label="API repair execution intent",
        root=stage_root,
    )
    manifest, manifest_sha, _manifest_bytes = _stable_read_json_binding(
        manifest_path,
        label="API repair ledger manifest",
        root=stage_root,
    )
    if (
        str(state.get("repairExecutionIntentPath")) != str(intent_path)
        or str(state.get("repairExecutionIntentSha256", "")).lower() != intent_sha
        or str(state.get("repairLedgerManifestPath")) != str(manifest_path)
        or str(state.get("repairLedgerManifestSha256", "")).lower() != manifest_sha
    ):
        raise OrchestrationError("API repair running state intent/manifest binding drifted")
    contract_sha = sha256_json(contract)
    if (
        intent.get("schemaVersion") != API_REPAIR_EXECUTION_INTENT_SCHEMA
        or intent.get("status") != "running-authority"
        or intent.get("repairPlanSha256") != repair_plan_sha256
        or intent.get("repairAuthorizationSha256") != authorization_sha256
        or intent.get("contractSha256") != contract_sha
        or intent.get("bindings") != contract["bindings"]
        or intent.get("jobsSha256") != sha256_json(contract["jobs"])
        or int(intent.get("apiRequestJobs", -1)) != len(contract["jobs"])
        or int(intent.get("physicalHttpAttemptUpperBound", -1))
        != len(contract["jobs"]) * MAX_HTTP_ATTEMPTS_PER_API_JOB
        or intent.get("ledgerManifestPath") != str(manifest_path)
        or intent.get("ledgerManifestSha256") != manifest_sha
        or str(state.get("repairExecutionId") or "") != str(intent.get("executionId") or "")
        or str(state.get("repairAuthorizedStateSha256") or "").lower()
        != str(intent.get("authorizedStateSha256") or "").lower()
        or intent.get("archiveStateProjection") != contract["bindings"]["state"]["archiveProjection"]
        or manifest.get("schemaVersion") != API_REPAIR_LEDGER_SCHEMA
        or manifest.get("executionId") != intent.get("executionId")
        or manifest.get("repairPlanSha256") != repair_plan_sha256
        or manifest.get("repairAuthorizationSha256") != authorization_sha256
        or manifest.get("contractSha256") != contract_sha
        or int(manifest.get("maximumAttemptsPerJob", -1))
        != MAX_HTTP_ATTEMPTS_PER_API_JOB
        or int(manifest.get("physicalHttpAttemptUpperBound", -1))
        != len(contract["jobs"]) * MAX_HTTP_ATTEMPTS_PER_API_JOB
        or not isinstance(manifest.get("jobs"), list)
        or len(manifest["jobs"]) != len(contract["jobs"])
    ):
        raise OrchestrationError("API repair execution intent/manifest contract drifted")
    expected_jobs = {str(item["jobId"]): item for item in contract["jobs"]}
    ledger_rows = {str(item.get("jobId")): item for item in manifest["jobs"]}
    if set(ledger_rows) != set(expected_jobs):
        raise OrchestrationError("API repair ledger job coverage drifted")
    ledgers: dict[str, dict[str, Any]] = {}
    for job_id, job in expected_jobs.items():
        row = ledger_rows[job_id]
        expected_ledger_path = paths["ledgerRoot"] / f"{job_id}.json"
        expected_response_path = paths["responseRoot"] / f"{job_id}.json"
        if (
            row.get("canonicalUrl") != job["canonicalUrl"]
            or row.get("ledgerPath") != str(expected_ledger_path)
            or row.get("responseArtifactPath") != str(expected_response_path)
            or not expected_ledger_path.is_file()
        ):
            raise OrchestrationError(f"API repair ledger manifest path drifted: {job_id}")
        identity = _job_ledger_identity(
            str(intent["executionId"]), repair_plan_sha256, contract_sha, job
        )
        ledgers[job_id] = _validate_job_ledger(
            read_json(expected_ledger_path), identity, expected_ledger_path
        )
    total_attempts = sum(int(item["attemptCount"]) for item in ledgers.values())
    if total_attempts > len(contract["jobs"]) * MAX_HTTP_ATTEMPTS_PER_API_JOB:
        raise OrchestrationError("API repair cumulative HTTP-attempt budget exceeded")
    return intent, manifest, ledgers


def _create_or_resume_execution_evidence(
    stage_root: Path,
    state_path: Path,
    state: dict[str, Any],
    contract: dict[str, Any],
    repair_plan_sha256: str,
    authorization_sha256: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, dict[str, Any]]]:
    paths = _execution_evidence_paths(stage_root)
    if state.get("phase") == "repair-running":
        intent, manifest, ledgers = _validate_execution_intent_and_manifest(
            stage_root,
            state,
            contract,
            repair_plan_sha256,
            authorization_sha256,
        )
        return state, intent, manifest, ledgers
    if state.get("phase") != "repair-authorized":
        raise OrchestrationError("API repair execution requires repair-authorized/running state")
    persisted_state, authorized_state_sha, _state_bytes = _stable_read_json_binding(
        state_path,
        label="repair-authorized orchestration state",
        root=stage_root,
    )
    if persisted_state != state:
        raise OrchestrationError(
            "repair-authorized state bytes differ from the loaded runtime state"
        )
    intent, manifest, initial_ledgers = _build_execution_intent_documents(
        stage_root,
        state,
        authorized_state_sha,
        contract,
        repair_plan_sha256,
        authorization_sha256,
    )
    intent_path, manifest_path = paths["intent"], paths["manifest"]
    if intent_path.exists():
        existing_intent = read_json(intent_path)
        comparable = copy.deepcopy(existing_intent)
        candidate = copy.deepcopy(intent)
        comparable.pop("createdAt", None)
        candidate.pop("createdAt", None)
        if (
            comparable != candidate
            or not str(existing_intent.get("createdAt") or "")
            or str(existing_intent.get("authorizedStateSha256") or "").lower()
            != authorized_state_sha
        ):
            raise OrchestrationError(
                "orphan API execution intent is not bound to the authorized state"
            )
        intent = existing_intent
    else:
        write_json_atomic(intent_path, intent)
    if manifest_path.exists():
        if read_json(manifest_path) != manifest:
            raise OrchestrationError("orphan API ledger manifest contract drifted")
    else:
        write_json_atomic(manifest_path, manifest)
    paths["ledgerRoot"].mkdir(parents=True, exist_ok=True)
    paths["responseRoot"].mkdir(parents=True, exist_ok=True)
    expected_ledger_names = {f"{job_id}.json" for job_id in initial_ledgers}
    actual_ledger_names = {
        item.name for item in paths["ledgerRoot"].iterdir() if item.is_file()
    }
    if not actual_ledger_names.issubset(expected_ledger_names):
        raise OrchestrationError("orphan API repair ledger set contains unknown jobs")
    if any(paths["responseRoot"].iterdir()):
        raise OrchestrationError(
            "response artifacts exist before repair-running authority was committed"
        )
    for job_id, ledger in initial_ledgers.items():
        ledger_path = paths["ledgerRoot"] / f"{job_id}.json"
        if ledger_path.exists():
            identity = _job_ledger_identity(
                str(intent["executionId"]), repair_plan_sha256, sha256_json(contract),
                next(item for item in contract["jobs"] if str(item["jobId"]) == job_id),
            )
            existing = _validate_job_ledger(read_json(ledger_path), identity, ledger_path)
            if (
                existing.get("status") != "pending"
                or int(existing.get("attemptCount", -1)) != 0
                or existing.get("result") is not None
            ):
                raise OrchestrationError(
                    f"orphan API repair ledger shows unauthorized execution: {ledger_path}"
                )
        else:
            write_json_atomic(ledger_path, ledger)
    intent_persisted, intent_sha, _intent_bytes = _stable_read_json_binding(
        intent_path,
        label="persisted API repair execution intent",
        root=stage_root,
    )
    manifest_persisted, manifest_sha, _manifest_bytes = _stable_read_json_binding(
        manifest_path,
        label="persisted API repair ledger manifest",
        root=stage_root,
    )
    if intent_persisted != intent or manifest_persisted != manifest:
        raise OrchestrationError("persisted API repair execution authority drifted")
    running = copy.deepcopy(state)
    running.update({
        "updatedAt": utc_now(),
        "phase": "repair-running",
        "repairExecutionId": intent["executionId"],
        "repairAuthorizedStateSha256": authorized_state_sha,
        "repairExecutionIntentPath": str(intent_path),
        "repairExecutionIntentSha256": intent_sha,
        "repairLedgerManifestPath": str(manifest_path),
        "repairLedgerManifestSha256": manifest_sha,
    })
    write_json_atomic(state_path, running)
    intent, manifest, ledgers = _validate_execution_intent_and_manifest(
        stage_root,
        running,
        contract,
        repair_plan_sha256,
        authorization_sha256,
    )
    return running, intent, manifest, ledgers


def _ledger_paths_by_job(manifest: dict[str, Any]) -> dict[str, tuple[Path, Path]]:
    return {
        str(item["jobId"]): (
            Path(str(item["ledgerPath"])),
            Path(str(item["responseArtifactPath"])),
        )
        for item in manifest["jobs"]
    }


def _increment_job_attempt(
    path: Path,
    identity: dict[str, Any],
    process_lock: threading.Lock,
) -> int:
    with process_lock:
        ledger = _validate_job_ledger(read_json(path), identity, path)
        if ledger["status"] == "complete":
            raise OrchestrationError(f"cannot request a completed API repair job: {identity['jobId']}")
        count = int(ledger["attemptCount"])
        if count >= MAX_HTTP_ATTEMPTS_PER_API_JOB:
            raise OrchestrationError(
                f"API repair job exhausted its cumulative attempt budget: {identity['jobId']}"
            )
        number = count + 1
        ledger["attemptCount"] = number
        ledger["attempts"].append({"number": number, "startedAt": utc_now()})
        ledger["status"] = "in-flight"
        ledger["lastError"] = None
        ledger["updatedAt"] = utc_now()
        write_json_atomic(path, ledger)
        return number


def _mark_job_ledger_failed(
    path: Path,
    identity: dict[str, Any],
    error: BaseException,
    process_lock: threading.Lock,
) -> dict[str, Any]:
    with process_lock:
        ledger = _validate_job_ledger(read_json(path), identity, path)
        ledger["status"] = "failed"
        ledger["lastError"] = f"{type(error).__name__}: {error}"
        ledger["updatedAt"] = utc_now()
        write_json_atomic(path, ledger)
        return ledger


def _mark_job_ledger_complete(
    path: Path,
    identity: dict[str, Any],
    result: dict[str, Any],
    process_lock: threading.Lock,
) -> dict[str, Any]:
    with process_lock:
        ledger = _validate_job_ledger(read_json(path), identity, path)
        ledger["status"] = "complete"
        ledger["result"] = copy.deepcopy(result)
        ledger["lastError"] = None
        ledger["updatedAt"] = utc_now()
        write_json_atomic(path, ledger)
        return ledger


def _authorized_cache_transition_jobs(
    ledgers: dict[str, dict[str, Any]],
) -> set[str]:
    return {
        job_id
        for job_id, ledger in ledgers.items()
        if int(ledger.get("attemptCount", 0)) > 0
        and ledger.get("status") in {"in-flight", "failed", "complete"}
    }


def _reverify_running_execution_authority(
    orchestration: dict[str, Any],
    stage_root: Path,
    state_path: Path,
    expected_state_sha256: str,
    contract: dict[str, Any],
    repair_plan_sha256: str,
    authorization_sha256: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, dict[str, Any]]]:
    if not state_path.is_file():
        raise OrchestrationError("repair-running state changed during API execution")
    current, current_sha, _current_bytes = _stable_read_json_binding(
        state_path,
        label="repair-running orchestration state",
        root=stage_root,
        expected_sha256=expected_state_sha256,
    )
    if current_sha != expected_state_sha256:
        raise OrchestrationError("repair-running state changed during API execution")
    if current.get("phase") != "repair-running":
        raise OrchestrationError("API execution lost repair-running authority")
    _reverify_repair_contract_files(orchestration, current, contract)
    intent, manifest, ledgers = _validate_execution_intent_and_manifest(
        stage_root,
        current,
        contract,
        repair_plan_sha256,
        authorization_sha256,
    )
    if verify_toolchain_binding(orchestration.get("toolchain")) != contract["bindings"]["toolchainBundleSha256"]:
        raise OrchestrationError("toolchain changed during API repair execution")
    return intent, manifest, ledgers


def _validate_cache_snapshots(
    planned_contract: dict[str, Any],
    live_contract: dict[str, Any],
    *,
    prior_failure_report: dict[str, Any] | None,
    authorized_transition_job_ids: set[str] | None = None,
) -> None:
    planned_jobs = {str(item["jobId"]): item for item in planned_contract["jobs"]}
    live_jobs = {str(item["jobId"]): item for item in live_contract["jobs"]}
    if set(planned_jobs) != set(live_jobs):
        raise OrchestrationError("live API cache job coverage drifted from repair plan")
    for job_id in sorted(planned_jobs):
        planned, live = planned_jobs[job_id], live_jobs[job_id]
        for key in ("cacheKey", "cachePath"):
            if planned.get(key) != live.get(key):
                raise OrchestrationError(f"API cache identity drifted for job {job_id}")
        planned_status = planned.get("cacheStatus")
        live_status = live.get("cacheStatus")
        if planned_status == live_status == "absent":
            continue
        evidence_keys = ("cacheSha256", "cacheBytes", "cachePayloadRows")
        if planned_status == live_status == "present-valid":
            if any(planned.get(key) != live.get(key) for key in evidence_keys):
                raise OrchestrationError(f"planned API cache evidence drifted for job {job_id}")
            continue
        if planned_status == "absent" and live_status == "present-valid":
            if job_id in (authorized_transition_job_ids or set()):
                continue
            raise OrchestrationError(
                f"unbound absent-to-present API cache transition for job {job_id}"
            )
        raise OrchestrationError(
            f"API cache status drifted for job {job_id}: {planned_status!r} -> {live_status!r}"
        )


def _reverify_repair_contract_files(
    orchestration: dict[str, Any],
    state: dict[str, Any],
    contract: dict[str, Any],
) -> None:
    bindings = contract["bindings"]
    if _archive_state_projection(state) != bindings["state"]["archiveProjection"]:
        raise OrchestrationError("archive-state projection drifted from API repair plan")
    if verify_toolchain_binding(orchestration.get("toolchain")) != bindings["toolchainBundleSha256"]:
        raise OrchestrationError("API repair plan toolchain binding drifted")
    checks = [
        bindings["stageIndex"],
        bindings["archiveReport"],
        bindings["archiveCacheLock"],
        *bindings["histories"],
    ]
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    for item in checks:
        path = Path(str(item["path"]))
        try:
            digest, byte_length = _stable_hash_binding(
                path,
                label=f"API repair bound input {path}",
                root=stage_root,
            )
        except OrchestrationError:
            raise
        if byte_length != int(item["bytes"]) or digest != str(item["sha256"]).lower():
            raise OrchestrationError(f"API repair input path/SHA drifted: {path}")


def _validate_repair_plan_current(
    orchestration: dict[str, Any],
    state: dict[str, Any],
    state_path: Path,
    plan: dict[str, Any],
    expected_plan_sha256: str,
    *,
    allow_resume_cache: bool,
    expected_prior_result_sha256: str | None = None,
    authorized_transition_job_ids: set[str] | None = None,
) -> dict[str, Any]:
    planned_contract = _validate_repair_plan_document(
        plan, orchestration=orchestration
    )
    _verify_archive_report_binding(orchestration, state)
    stage_index_path = Path(orchestration["staging"]["indexPath"])
    stage_index = read_json(stage_index_path)
    _validate_stage_history_bounds(orchestration, stage_index)
    live_contract = _build_api_repair_contract(
        orchestration,
        state,
        state_path,
        stage_index,
        pre_plan_state_sha256=str(planned_contract["bindings"]["state"]["prePlanSha256"]),
    )
    if _repair_contract_static_view(live_contract) != _repair_contract_static_view(planned_contract):
        raise OrchestrationError("live repair scan/URL contract drifted from canonical API repair plan")
    stage_root = Path(orchestration["staging"]["root"])
    prior = (
        _read_prior_api_failure_report(
            stage_root, expected_plan_sha256, expected_prior_result_sha256
        )
        if allow_resume_cache
        else None
    )
    _validate_cache_snapshots(
        planned_contract,
        live_contract,
        prior_failure_report=prior,
        authorized_transition_job_ids=authorized_transition_job_ids,
    )
    _reverify_repair_contract_files(orchestration, state, planned_contract)
    return live_contract


@_serialized_mutating_command
def plan_api_repair(
    orchestration_path: Path,
    state_path: Path,
    plan_path: Path,
    report_path: Path,
    *,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Create the SHA-bound v8 API repair plan without touching the network."""
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if state.get("phase") != "archives-applied":
        raise OrchestrationError("API repair planning requires phase archives-applied")
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    plan_path = confined_stage_path(stage_root, plan_path, "API repair plan")
    report_path = confined_stage_path(stage_root, report_path, "API repair plan report")
    if len({plan_path, report_path, state_path}) != 3:
        raise OrchestrationError("API repair plan/report/state paths must be distinct")
    persisted_state, state_before, _state_bytes = _stable_read_json_binding(
        state_path,
        label="API repair planning state",
        root=stage_root,
    )
    if persisted_state != state:
        raise OrchestrationError("orchestration state changed before API repair planning")
    _verify_archive_report_binding(orchestration, state)
    stage_index, _stage_index_sha, _stage_index_bytes = _stable_read_json_binding(
        Path(orchestration["staging"]["indexPath"]),
        label="API repair planning stage index",
        root=stage_root,
    )
    _validate_stage_history_bounds(orchestration, stage_index)
    contract = _build_api_repair_contract(
        orchestration,
        state,
        state_path,
        stage_index,
        pre_plan_state_sha256=state_before,
    )
    _reverify_repair_contract_files(orchestration, state, contract)
    state_after_scan, state_after_sha, _state_after_bytes = _stable_read_json_binding(
        state_path,
        label="API repair planning state recheck",
        root=stage_root,
    )
    if state_after_sha != state_before or state_after_scan != state:
        raise OrchestrationError("orchestration state changed while API repair plan was built")
    plan = {
        "schemaVersion": API_REPAIR_PLAN_SCHEMA,
        "generatedAt": utc_now(),
        "status": "review-required" if contract["scope"]["reviewRequired"] else "reviewed-scope-only",
        "contractSha256": sha256_json(contract),
        "contract": contract,
    }
    write_json_atomic(plan_path, plan)
    persisted_plan, plan_sha, _plan_bytes = _stable_read_json_binding(
        plan_path,
        label="persisted API repair plan",
        root=stage_root,
    )
    if persisted_plan != plan:
        raise OrchestrationError("persisted API repair plan serialization drifted")
    _validate_repair_plan_document(
        persisted_plan, orchestration=orchestration
    )
    report = {
        "schemaVersion": API_REPAIR_PLAN_REPORT_SCHEMA,
        "generatedAt": utc_now(),
        "status": plan["status"],
        "repairPlanPath": str(plan_path),
        "repairPlanSha256": plan_sha,
        "contractSha256": plan["contractSha256"],
        "counts": copy.deepcopy(contract["counts"]),
        "scope": copy.deepcopy(contract["scope"]),
        "networkUsed": False,
        "stageHistoryMutated": False,
    }
    write_json_atomic(report_path, report)
    persisted_report, report_sha, _report_bytes = _stable_read_json_binding(
        report_path,
        label="persisted API repair plan report",
        root=stage_root,
    )
    if persisted_report != report:
        raise OrchestrationError("persisted API repair plan report serialization drifted")
    next_state = copy.deepcopy(state)
    next_state.update({
        "updatedAt": utc_now(),
        "phase": "repair-planned",
        "repairPlanPath": str(plan_path),
        "repairPlanSha256": plan_sha,
        "repairPlanReportPath": str(report_path),
        "repairPlanReportSha256": report_sha,
        "repairAuthorizationPath": None,
        "repairAuthorizationSha256": None,
        "repairExecutionId": None,
        "repairAuthorizedStateSha256": None,
        "repairExecutionIntentPath": None,
        "repairExecutionIntentSha256": None,
        "repairLedgerManifestPath": None,
        "repairLedgerManifestSha256": None,
        "repairResolutionOverlayPath": None,
        "repairResolutionOverlaySha256": None,
        "apiReportPath": None,
        "apiReportSha256": None,
        "completedApiBases": [],
    })
    write_json_atomic(state_path, next_state)
    return report


@_serialized_mutating_command
def authorize_api_repair(
    orchestration_path: Path,
    state_path: Path,
    repair_plan_path: Path,
    expected_repair_plan_sha256: str,
    expected_unreviewed_scope_sha256: str,
    max_physical_requests: int,
    authorization_path: Path,
    *,
    reviewed_by: str,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Approve exactly one frozen plan/scope; never derive or widen the scope."""
    expected_plan = _require_sha(expected_repair_plan_sha256, "expected API repair plan SHA-256")
    expected_scope = _require_sha(expected_unreviewed_scope_sha256, "expected API repair scope SHA-256")
    if not reviewed_by.strip():
        raise OrchestrationError("API repair authorization requires a non-empty reviewer")
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if state.get("phase") != "repair-planned":
        raise OrchestrationError("API repair authorization requires phase repair-planned")
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    repair_plan_path = confined_stage_path(
        stage_root, repair_plan_path, "API repair plan"
    )
    authorization_path = confined_stage_path(
        stage_root, authorization_path, "API repair authorization"
    )
    if (
        str(state.get("repairPlanPath")) != str(repair_plan_path)
        or str(state.get("repairPlanSha256", "")).lower() != expected_plan
        or not repair_plan_path.is_file()
    ):
        raise OrchestrationError("state/path does not authorize this API repair plan")
    plan, _plan_sha, _plan_bytes = _stable_read_json_binding(
        repair_plan_path,
        label="authorized API repair plan",
        root=stage_root,
        expected_sha256=expected_plan,
    )
    contract = _validate_repair_plan_document(plan, orchestration=orchestration)
    scope = contract["scope"]
    if str(scope.get("unreviewedScopeSha256", "")).lower() != expected_scope:
        raise OrchestrationError("exact unreviewed API repair scope SHA-256 mismatch")
    exact_budget = _require_exact_api_repair_budget(contract, max_physical_requests)
    _validate_repair_plan_current(
        orchestration,
        state,
        state_path,
        plan,
        expected_plan,
        allow_resume_cache=False,
    )
    authorization = {
        "schemaVersion": API_REPAIR_AUTHORIZATION_SCHEMA,
        "generatedAt": utc_now(),
        "status": "approved",
        "reviewedBy": reviewed_by.strip(),
        "repairPlanPath": str(repair_plan_path),
        "repairPlanSha256": expected_plan,
        "contractSha256": plan["contractSha256"],
        "approvedUnreviewedScopeSha256": expected_scope,
        "approvedSourcePieceIds": [
            item["sourcePieceId"] for item in scope["unreviewedSourcePieces"]
        ],
        "apiRequestJobs": int(contract["counts"]["apiRequestJobs"]),
        "physicalHttpAttemptUpperBound": exact_budget,
        "maximumHttpAttemptsPerJob": MAX_HTTP_ATTEMPTS_PER_API_JOB,
    }
    write_json_atomic(authorization_path, authorization)
    persisted_authorization, authorization_sha, _authorization_bytes = (
        _stable_read_json_binding(
            authorization_path,
            label="persisted API repair authorization",
            root=stage_root,
        )
    )
    if persisted_authorization != authorization:
        raise OrchestrationError("persisted API repair authorization serialization drifted")
    next_state = copy.deepcopy(state)
    next_state.update({
        "updatedAt": utc_now(),
        "phase": "repair-authorized",
        "repairAuthorizationPath": str(authorization_path),
        "repairAuthorizationSha256": authorization_sha,
    })
    write_json_atomic(state_path, next_state)
    return {
        "status": "approved",
        "repairPlanSha256": expected_plan,
        "approvedUnreviewedScopeSha256": expected_scope,
        "authorizationPath": str(authorization_path),
        "authorizationSha256": authorization_sha,
        "apiRequestJobs": authorization["apiRequestJobs"],
        "physicalHttpAttemptUpperBound": exact_budget,
    }


def _validate_api_repair_transaction_journal(
    journal_path: Path,
    orchestration: dict[str, Any],
    state_path: Path,
    stage_index_path: Path,
    *,
    api_mutex_capability: _ApiMutexCapability | None,
) -> dict[str, Any]:
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    _require_api_mutex_capability(api_mutex_capability, stage_root)
    journal_path = confined_stage_path(
        stage_root, journal_path, "API repair transaction journal"
    )
    journal = read_json(journal_path)
    files = journal.get("files") if isinstance(journal, dict) else None
    expected_top_keys = {
        "schemaVersion", "version", "status", "repairPlanSha256",
        "repairAuthorizationSha256", "contractSha256", "stateBeforeSha256",
        "stateAfterSha256", "historyBases", "files",
    }
    if (
        not isinstance(journal, dict)
        or set(journal) != expected_top_keys
        or journal.get("schemaVersion") != API_REPAIR_TRANSACTION_SCHEMA
        or journal.get("version") != 2
        or journal.get("status") not in {
            "prepared", "rolled-back-cleanup", "committed-cleanup"
        }
        or not isinstance(files, list)
        or len(files) < 3
        or not isinstance(journal.get("historyBases"), list)
        or len(set(journal["historyBases"])) != len(journal["historyBases"])
    ):
        raise OrchestrationError(f"invalid API repair recovery journal: {journal_path}")
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    stage_index_path = confined_stage_path(stage_root, stage_index_path, "staging index")
    report_path = confined_stage_path(
        stage_root, stage_root / API_REPORT_NAME, "API repair report"
    )
    history_root = confined_stage_path(
        stage_root, stage_root / "public" / "data" / "history", "staging history root"
    )
    required = {state_path, stage_index_path, report_path}
    destinations: set[Path] = set()
    normalized_entries: dict[Path, dict[str, Any]] = {}
    entry_keys = {
        "destination", "staged", "backup", "existed",
        "destinationSha256Before", "destinationBytesBefore",
        "stagedSha256", "stagedBytes", "backupSha256", "backupBytes",
    }
    for item in files:
        if not isinstance(item, dict) or set(item) != entry_keys:
            raise OrchestrationError(f"invalid API repair rollback entry: {journal_path}")
        destination = confined_stage_path(
            stage_root, Path(str(item["destination"])), "API repair rollback destination"
        )
        staged = confined_stage_path(
            stage_root, Path(str(item["staged"])), "API repair rollback staged file"
        )
        backup_value = item.get("backup")
        backup = (
            confined_stage_path(
                stage_root, Path(str(backup_value)), "API repair rollback backup"
            )
            if backup_value
            else None
        )
        before_sha = item.get("destinationSha256Before")
        before_bytes = item.get("destinationBytesBefore")
        staged_sha = str(item.get("stagedSha256") or "").lower()
        staged_bytes = item.get("stagedBytes")
        backup_sha = item.get("backupSha256")
        backup_bytes = item.get("backupBytes")
        if (
            destination in destinations
            or staged.parent != destination.parent
            or not staged.name.startswith(f".{destination.name}.")
            or type(item.get("existed")) is not bool
            or (bool(item["existed"]) != (backup is not None))
            or not re.fullmatch(r"[0-9a-f]{64}", staged_sha)
            or type(staged_bytes) is not int or staged_bytes < 0
            or (
                bool(item["existed"])
                and (
                    not isinstance(before_sha, str)
                    or not re.fullmatch(r"[0-9a-f]{64}", before_sha.lower())
                    or type(before_bytes) is not int or before_bytes < 0
                    or not isinstance(backup_sha, str)
                    or backup_sha.lower() != before_sha.lower()
                    or backup_bytes != before_bytes
                )
            )
            or (
                not bool(item["existed"])
                and any(value is not None for value in (
                    before_sha, before_bytes, backup_sha, backup_bytes
                ))
            )
            or (
                backup is not None
                and (
                    backup.parent != destination.parent
                    or not backup.name.startswith(f".{destination.name}.")
                    or not backup.name.endswith(".rollback")
                )
            )
        ):
            raise OrchestrationError(f"unsafe API repair rollback entry: {journal_path}")
        if destination not in required:
            try:
                relative = destination.relative_to(history_root)
            except ValueError as error:
                raise OrchestrationError(
                    f"unauthorized API repair rollback destination: {destination}"
                ) from error
            if (
                len(relative.parts) != 2
                or relative.parts[1] != "1m.json"
                or relative.parts[0] not in set(orchestration["readyBases"])
            ):
                raise OrchestrationError(
                    f"malformed API repair history destination: {destination}"
                )
        destinations.add(destination)
        normalized_entries[destination] = item
    if not required.issubset(destinations):
        raise OrchestrationError("API repair journal lacks index/state/result destinations")
    history_destinations = destinations - required
    history_bases = sorted(path.parent.name for path in history_destinations)
    if history_bases != sorted(str(item) for item in journal["historyBases"]):
        raise OrchestrationError("API repair journal history destination set drifted")
    expected_destinations = {
        *required,
        *(
            history_root / base / "1m.json"
            for base in journal["historyBases"]
        ),
    }
    if destinations != expected_destinations:
        raise OrchestrationError("API repair journal destination coverage is not exact")

    for destination, item in normalized_entries.items():
        staged = Path(str(item["staged"]))
        backup = Path(str(item["backup"])) if item["backup"] else None
        before_sha = str(item["destinationSha256Before"] or "").lower()
        staged_sha = str(item["stagedSha256"]).lower()
        status = str(journal["status"])
        if staged.exists():
            staged_digest, staged_length = _stable_hash_binding(
                staged,
                label="API repair staged transaction file",
                root=stage_root,
            )
            if staged_length != int(item["stagedBytes"]) or staged_digest != staged_sha:
                raise OrchestrationError(
                    f"API repair staged transaction bytes drifted: {staged}"
                )
        if backup is not None and backup.exists():
            backup_digest, backup_length = _stable_hash_binding(
                backup,
                label="API repair rollback backup",
                root=stage_root,
            )
            if (
                backup_length != int(item["backupBytes"])
                or backup_digest != str(item["backupSha256"]).lower()
            ):
                raise OrchestrationError(f"API repair rollback backup drifted: {backup}")
        if status == "prepared" and item["existed"] and (
            backup is None or not backup.is_file()
        ):
            raise OrchestrationError(f"prepared API rollback backup is missing: {destination}")
        destination_exists = destination.is_file()
        if destination_exists:
            destination_sha, destination_bytes = _stable_hash_binding(
                destination,
                label="API repair transaction destination",
                root=stage_root,
            )
        else:
            destination_sha, destination_bytes = None, None
        before_matches = (
            destination_exists
            and bool(item["existed"])
            and destination_sha == before_sha
            and destination_bytes == int(item["destinationBytesBefore"])
        ) or (not destination_exists and not bool(item["existed"]))
        staged_matches = (
            destination_exists
            and destination_sha == staged_sha
            and destination_bytes == int(item["stagedBytes"])
        )
        if status == "prepared" and not (before_matches or staged_matches):
            raise OrchestrationError(f"prepared API destination bytes are unrecognized: {destination}")
        if status == "rolled-back-cleanup" and not before_matches:
            raise OrchestrationError(f"rolled-back API destination drifted: {destination}")
        if status == "committed-cleanup" and not staged_matches:
            raise OrchestrationError(f"committed API destination drifted: {destination}")

    state_entry = normalized_entries[state_path]
    if (
        str(state_entry["destinationSha256Before"]).lower()
        != _require_sha(str(journal["stateBeforeSha256"]), "transaction state-before SHA")
        or str(state_entry["stagedSha256"]).lower()
        != _require_sha(str(journal["stateAfterSha256"]), "transaction state-after SHA")
    ):
        raise OrchestrationError("API repair journal state SHA authority drifted")
    current_state, _current_state_sha, _current_state_bytes = _stable_read_json_binding(
        state_path,
        label="API repair transaction authority state",
        root=stage_root,
    )
    plan_sha = _require_sha(str(journal["repairPlanSha256"]), "transaction repair plan SHA")
    authorization_sha = _require_sha(
        str(journal["repairAuthorizationSha256"]), "transaction authorization SHA"
    )
    contract_sha = _require_sha(str(journal["contractSha256"]), "transaction contract SHA")
    if (
        str(current_state.get("repairPlanSha256") or "").lower() != plan_sha
        or str(current_state.get("repairAuthorizationSha256") or "").lower()
        != authorization_sha
    ):
        raise OrchestrationError("API repair journal is not authorized by current state")
    intent_path = confined_stage_path(
        stage_root,
        Path(str(current_state.get("repairExecutionIntentPath") or "")),
        "API repair execution intent",
    )
    intent_sha = _require_sha(
        str(current_state.get("repairExecutionIntentSha256") or ""),
        "state execution intent SHA",
    )
    if not intent_path.is_file():
        raise OrchestrationError("API repair journal execution authority drifted")
    intent, _intent_actual_sha, _intent_bytes = _stable_read_json_binding(
        intent_path,
        label="API repair transaction execution intent",
        root=stage_root,
        expected_sha256=intent_sha,
    )
    if intent.get("contractSha256") != contract_sha:
        raise OrchestrationError("API repair journal execution authority drifted")
    history_bindings = {
        Path(str(item["path"])): item for item in intent["bindings"]["histories"]
    }
    for destination in history_destinations:
        binding = history_bindings.get(destination)
        item = normalized_entries[destination]
        if (
            binding is None
            or str(item["destinationSha256Before"]).lower()
            != str(binding["sha256"]).lower()
            or int(item["destinationBytesBefore"]) != int(binding["bytes"])
        ):
            raise OrchestrationError(f"API repair history rollback authority drifted: {destination}")
    index_binding = intent["bindings"]["stageIndex"]
    index_entry = normalized_entries[stage_index_path]
    if (
        str(index_entry["destinationSha256Before"]).lower()
        != str(index_binding["sha256"]).lower()
        or int(index_entry["destinationBytesBefore"]) != int(index_binding["bytes"])
    ):
        raise OrchestrationError("API repair index rollback authority drifted")
    return journal


def _recover_api_repair_transaction(
    journal_path: Path,
    orchestration: dict[str, Any],
    state_path: Path,
    stage_index_path: Path,
    *,
    api_mutex_capability: _ApiMutexCapability | None,
) -> None:
    """Roll back a prepared v8 transaction, or finish committed cleanup."""
    if not journal_path.is_file():
        return
    journal = _validate_api_repair_transaction_journal(
        journal_path,
        orchestration,
        state_path,
        stage_index_path,
        api_mutex_capability=api_mutex_capability,
    )
    entries = journal["files"]
    if journal["status"] == "prepared":
        for item in entries:
            combined._restore(
                Path(item["destination"]),
                Path(item["backup"]) if item["backup"] else None,
                bool(item["existed"]),
            )
        for item in entries:
            destination = Path(item["destination"])
            if item["existed"]:
                if (
                    not destination.is_file()
                    or destination.stat().st_size != int(item["destinationBytesBefore"])
                    or sha256_file(destination)
                    != str(item["destinationSha256Before"]).lower()
                ):
                    raise OrchestrationError(
                        f"API repair rollback verification failed: {destination}"
                    )
            elif destination.exists():
                raise OrchestrationError(
                    f"API repair rollback failed to remove new destination: {destination}"
                )
        journal = copy.deepcopy(journal)
        journal["status"] = "rolled-back-cleanup"
        write_json_atomic(journal_path, journal)
    for item in entries:
        if item["backup"]:
            Path(item["backup"]).unlink(missing_ok=True)
        Path(item["staged"]).unlink(missing_ok=True)
    journal_path.unlink(missing_ok=True)


def _commit_api_repair_transaction(
    orchestration: dict[str, Any],
    state_path: Path,
    stage_index_path: Path,
    staged_files: list[tuple[Path, Path]],
    journal_path: Path,
    repair_plan_sha256: str,
    repair_authorization_sha256: str,
    contract_sha256: str,
    *,
    api_mutex_capability: _ApiMutexCapability | None,
) -> None:
    """Atomically publish all repaired histories plus index/result/state."""
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    _require_api_mutex_capability(api_mutex_capability, stage_root)
    if journal_path.exists():
        raise OrchestrationError("pending API repair journal must be recovered before commit")
    backups: list[tuple[Path | None, bool]] = []
    entries: list[dict[str, Any]] = []
    try:
        for destination, staged in staged_files:
            destination.parent.mkdir(parents=True, exist_ok=True)
            backup, existed = combined._copy_backup(destination)
            backups.append((backup, existed))
            staged_sha, staged_bytes = _stable_hash_binding(
                staged,
                label="API repair transaction staged input",
                root=stage_root,
            )
            if existed:
                before_sha, before_bytes = _stable_hash_binding(
                    destination,
                    label="API repair transaction original destination",
                    root=stage_root,
                )
            else:
                before_sha, before_bytes = None, None
            if backup:
                backup_sha, backup_bytes = _stable_hash_binding(
                    backup,
                    label="API repair transaction rollback backup",
                    root=stage_root,
                )
            else:
                backup_sha, backup_bytes = None, None
            entries.append({
                "destination": str(destination),
                "staged": str(staged),
                "backup": str(backup) if backup else None,
                "existed": existed,
                "destinationSha256Before": before_sha,
                "destinationBytesBefore": before_bytes,
                "stagedSha256": staged_sha,
                "stagedBytes": staged_bytes,
                "backupSha256": backup_sha,
                "backupBytes": backup_bytes,
            })
        state_entry = next(
            item for item in entries if Path(item["destination"]) == state_path
        )
        history_root = stage_index_path.parent
        history_bases = sorted(
            Path(item["destination"]).parent.name
            for item in entries
            if Path(item["destination"]).parent.parent == history_root
            and Path(item["destination"]).name == "1m.json"
        )
        prepared = {
            "schemaVersion": API_REPAIR_TRANSACTION_SCHEMA,
            "version": 2,
            "status": "prepared",
            "repairPlanSha256": repair_plan_sha256,
            "repairAuthorizationSha256": repair_authorization_sha256,
            "contractSha256": contract_sha256,
            "stateBeforeSha256": state_entry["destinationSha256Before"],
            "stateAfterSha256": state_entry["stagedSha256"],
            "historyBases": history_bases,
            "files": entries,
        }
        write_json_atomic(journal_path, prepared)
        _validate_api_repair_transaction_journal(
            journal_path,
            orchestration,
            state_path,
            stage_index_path,
            api_mutex_capability=api_mutex_capability,
        )
        try:
            for destination, staged in staged_files:
                os.replace(staged, destination)
            for item in entries:
                destination = Path(item["destination"])
                destination_sha, destination_bytes = _stable_hash_binding(
                    destination,
                    label="API repair committed transaction destination",
                    root=stage_root,
                )
                if (
                    destination_bytes != int(item["stagedBytes"])
                    or destination_sha != str(item["stagedSha256"]).lower()
                ):
                    raise OrchestrationError(
                        f"API repair transaction replacement verification failed: {destination}"
                    )
            committed = copy.deepcopy(prepared)
            committed["status"] = "committed-cleanup"
            write_json_atomic(journal_path, committed)
        except BaseException:
            # If synchronous rollback itself fails, preserve every backup and
            # the prepared journal for deterministic recovery on the next run.
            try:
                current = read_json(journal_path)
                if current.get("status") == "prepared":
                    _recover_api_repair_transaction(
                        journal_path,
                        orchestration,
                        state_path,
                        stage_index_path,
                        api_mutex_capability=api_mutex_capability,
                    )
            except BaseException:
                pass
            raise
        try:
            _recover_api_repair_transaction(
                journal_path,
                orchestration,
                state_path,
                stage_index_path,
                api_mutex_capability=api_mutex_capability,
            )
        except BaseException:
            # A committed journal is safe to leave for cleanup on the next
            # command; committed files must never be rolled back.
            pass
    except BaseException:
        if not journal_path.exists():
            for backup, _existed in backups:
                if backup:
                    backup.unlink(missing_ok=True)
            for _destination, staged in staged_files:
                staged.unlink(missing_ok=True)
        raise


def _validate_api_repair_authorization(
    state: dict[str, Any],
    stage_root: Path,
    contract: dict[str, Any],
    expected_plan_sha256: str,
    exact_budget: int,
) -> tuple[Path, str, dict[str, Any]]:
    value = state.get("repairAuthorizationPath")
    expected_sha = _require_sha(
        str(state.get("repairAuthorizationSha256") or ""),
        "state API repair authorization SHA-256",
    )
    if not value:
        raise OrchestrationError("state has no reviewed API repair authorization")
    path = confined_stage_path(
        stage_root, Path(str(value)), "API repair authorization"
    )
    if not path.is_file():
        raise OrchestrationError("API repair authorization path/SHA drifted")
    authorization, _authorization_sha, _authorization_bytes = _stable_read_json_binding(
        path,
        label="API repair authorization",
        root=stage_root,
        expected_sha256=expected_sha,
    )
    expected_piece_ids = [
        item["sourcePieceId"] for item in contract["scope"]["unreviewedSourcePieces"]
    ]
    if (
        not isinstance(authorization, dict)
        or authorization.get("schemaVersion") != API_REPAIR_AUTHORIZATION_SCHEMA
        or authorization.get("status") != "approved"
        or str(authorization.get("repairPlanSha256", "")).lower() != expected_plan_sha256
        or authorization.get("contractSha256") != sha256_json(contract)
        or authorization.get("approvedUnreviewedScopeSha256")
        != contract["scope"]["unreviewedScopeSha256"]
        or authorization.get("approvedSourcePieceIds") != expected_piece_ids
        or int(authorization.get("apiRequestJobs", -1)) != len(contract["jobs"])
        or int(authorization.get("physicalHttpAttemptUpperBound", -1)) != exact_budget
        or int(authorization.get("maximumHttpAttemptsPerJob", -1))
        != MAX_HTTP_ATTEMPTS_PER_API_JOB
        or not str(authorization.get("reviewedBy") or "").strip()
    ):
        raise OrchestrationError("API repair authorization contract drifted")
    return path, expected_sha, authorization


def _load_api_resolution_overlay(
    stage_root: Path,
    path: Path | None,
    expected_sha256: str | None,
    expected_plan_sha256: str,
    authorization_sha256: str,
    contract: dict[str, Any],
    expected_prior_result_sha256: str | None,
) -> tuple[dict[str, Any] | None, Path | None, str | None]:
    if path is None and expected_sha256 is None:
        return None, None, None
    if path is None or expected_sha256 is None:
        raise OrchestrationError(
            "resolution overlay path and expected SHA-256 must be supplied together"
        )
    expected = _require_sha(expected_sha256, "expected API repair resolution overlay SHA-256")
    if expected_prior_result_sha256 is None:
        raise OrchestrationError(
            "a reviewed resolution overlay requires the exact prior incomplete result SHA-256"
        )
    expected_prior = _require_sha(
        expected_prior_result_sha256, "expected prior API repair result SHA-256"
    )
    prior_path = _prior_api_result_artifact_path(stage_root, expected_prior)
    if not prior_path.is_file():
        raise OrchestrationError("reviewed overlay lost its frozen prior result artifact")
    _prior_payload, _prior_sha, prior_bytes = _stable_read_json_binding(
        prior_path,
        label="reviewed overlay frozen prior result",
        root=stage_root,
        expected_sha256=expected_prior,
    )
    prior = _read_prior_api_failure_report(
        stage_root, expected_plan_sha256, expected_prior
    )
    if (
        prior is None
        or str(prior.get("repairAuthorizationSha256", "")).lower()
        != authorization_sha256
        or prior.get("contractSha256") != sha256_json(contract)
        or not isinstance(prior.get("residualGaps"), list)
    ):
        raise OrchestrationError("frozen prior API repair result contract drifted")
    path = confined_stage_path(stage_root, path, "API repair resolution overlay")
    if not path.is_file():
        raise OrchestrationError("API repair resolution overlay path/SHA drifted")
    overlay, _overlay_sha, _overlay_bytes = _stable_read_json_binding(
        path,
        label="API repair resolution overlay",
        root=stage_root,
        expected_sha256=expected,
    )
    resolutions = overlay.get("resolutions") if isinstance(overlay, dict) else None
    if (
        overlay.get("schemaVersion") != API_REPAIR_RESOLUTION_SCHEMA
        or overlay.get("status") != "reviewed"
        or str(overlay.get("repairPlanSha256", "")).lower() != expected_plan_sha256
        or str(overlay.get("repairAuthorizationSha256", "")).lower()
        != authorization_sha256
        or str(overlay.get("priorIncompleteResultSha256", "")).lower()
        != expected_prior
        or overlay.get("priorIncompleteResultPath") != str(prior_path)
        or int(overlay.get("priorIncompleteResultBytes", -1)) != prior_bytes
        or not str(overlay.get("reviewedBy") or "").strip()
        or not str(overlay.get("reviewedAt") or "").strip()
        or not isinstance(resolutions, list)
    ):
        raise OrchestrationError("API repair resolution overlay contract drifted")
    known_job_ids = {str(item["jobId"]) for item in contract["jobs"]}
    prior_jobs = {
        str(item.get("jobId")): item
        for item in prior["jobReports"]
        if isinstance(item, dict) and item.get("jobId")
    }
    prior_residuals = {
        (
            str(item.get("baseSymbol") or "").upper(),
            bootstrap.parse_iso_ms(item.get("start")),
            bootstrap.parse_iso_ms(item.get("end")),
        ): item
        for item in prior["residualGaps"]
        if isinstance(item, dict)
    }
    normalized_keys: set[tuple[str, int, int]] = set()
    for resolution in resolutions:
        if not isinstance(resolution, dict):
            raise OrchestrationError("API repair resolution entry is not an object")
        base = str(resolution.get("baseSymbol") or "").upper()
        start = bootstrap.parse_iso_ms(resolution.get("start"))
        end = bootstrap.parse_iso_ms(resolution.get("end"))
        empty_jobs = resolution.get("emptyJobIds")
        key = (base, start if start is not None else -1, end if end is not None else -1)
        evidence_sha = str(resolution.get("evidenceSha256") or "")
        prior_residual = prior_residuals.get(key)
        empty_job_ids = sorted(str(item) for item in (empty_jobs or []))
        response_evidence: list[dict[str, Any]] = []
        for job_id in empty_job_ids:
            report = prior_jobs.get(job_id)
            if report is None:
                raise OrchestrationError(
                    f"reviewed resolution references a job absent from prior evidence: {job_id}"
                )
            response_path = confined_stage_path(
                stage_root,
                Path(str(report.get("responseArtifactPath") or "")),
                f"API repair response artifact for {job_id}",
            )
            response_sha = str(report.get("responseArtifactSha256") or "").lower()
            response_bytes = int(report.get("responseArtifactBytes", -1))
            try:
                response_digest, response_length = _stable_hash_binding(
                    response_path,
                    label=f"reviewed empty API response artifact {job_id}",
                    root=stage_root,
                )
            except OrchestrationError:
                raise
            if (
                report.get("status") != "empty"
                or int(report.get("parsedPayloadRows", -1)) != 0
                or int(report.get("clippedRows", -1)) != 0
                or int(report.get("returnedRows", -1)) != 0
                or report.get("returnedMinuteRanges") != []
                or report.get("normalizedRowsSha256") != sha256_json([])
                or report.get("envelope", {}).get("status") != "valid"
                or int(report.get("envelope", {}).get("parsedRows", -1)) != 0
                or response_path
                != _execution_evidence_paths(stage_root)["responseRoot"] / f"{job_id}.json"
                or response_length != response_bytes
                or response_digest != response_sha
                or str(report.get("rawPayloadSha256") or "").lower() != response_sha
                or int(report.get("rawPayloadBytes", -1)) != response_bytes
            ):
                raise OrchestrationError(
                    f"reviewed resolution lacks a strict raw-empty response artifact: {job_id}"
                )
            response_evidence.append({
                key_name: copy.deepcopy(report[key_name])
                for key_name in (
                    "jobId", "canonicalUrl", "envelope", "parsedPayloadRows",
                    "clippedRows", "returnedRows", "returnedMinuteRanges",
                    "normalizedRowsSha256", "rawPayloadSha256", "rawPayloadBytes",
                    "responseArtifactPath", "responseArtifactSha256",
                    "responseArtifactBytes",
                )
            })
        expected_evidence_sha = sha256_json({
            "priorIncompleteResultSha256": expected_prior,
            "residualGap": copy.deepcopy(prior_residual),
            "emptyResponseArtifacts": response_evidence,
        })
        if (
            not BASE_SYMBOL_PATTERN.fullmatch(base)
            or start is None
            or end is None
            or end <= start
            or start % INTERVAL_MS
            or end % INTERVAL_MS
            or resolution.get("disposition") != "documented-source-gap"
            or resolution.get("gapKind") != "internal"
            or not str(resolution.get("reason") or "").strip()
            or not re.fullmatch(r"[0-9a-f]{64}", evidence_sha.lower())
            or not isinstance(empty_jobs, list)
            or not empty_jobs
            or len(set(str(item) for item in empty_jobs)) != len(empty_jobs)
            or not set(str(item) for item in empty_jobs).issubset(known_job_ids)
            or prior_residual is None
            or resolution.get("emptyJobIds") != prior_residual.get("emptyJobIds")
            or evidence_sha.lower() != expected_evidence_sha
            or key in normalized_keys
        ):
            raise OrchestrationError(f"invalid reviewed API gap resolution: {resolution!r}")
        normalized_keys.add(key)
    if normalized_keys != set(prior_residuals):
        raise OrchestrationError("reviewed overlay does not exactly cover prior residual gaps")
    overlay = copy.deepcopy(overlay)
    overlay["_frozenPriorResiduals"] = copy.deepcopy(prior["residualGaps"])
    return overlay, path, expected


def _compress_minute_ranges(timestamps_ms: Iterable[int]) -> list[dict[str, Any]]:
    ordered = sorted(set(int(item) for item in timestamps_ms))
    ranges: list[dict[str, Any]] = []
    if not ordered:
        return ranges
    start = previous = ordered[0]
    for timestamp in ordered[1:]:
        if timestamp == previous + INTERVAL_MS:
            previous = timestamp
            continue
        ranges.append({
            "start": bootstrap.iso_ms(start),
            "end": bootstrap.iso_ms(previous + INTERVAL_MS),
            "minutes": (previous + INTERVAL_MS - start) // INTERVAL_MS,
        })
        start = previous = timestamp
    ranges.append({
        "start": bootstrap.iso_ms(start),
        "end": bootstrap.iso_ms(previous + INTERVAL_MS),
        "minutes": (previous + INTERVAL_MS - start) // INTERVAL_MS,
    })
    return ranges


def _parse_and_lock_api_response(
    job: dict[str, Any],
    raw: bytes,
    response_path: Path,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    try:
        payload = json.loads(raw)
        builder.market.validate_candle_payload_for_url(str(job["canonicalUrl"]), payload)
        parsed = builder.market.parse_candles(str(job["source"]), payload)
    except (UnicodeError, json.JSONDecodeError, RuntimeError, TypeError, ValueError) as error:
        raise OrchestrationError(f"invalid raw API payload for job {job['jobId']}") from error
    rows: list[dict[str, Any]] = []
    previous: int | None = None
    clipped_rows = 0
    returned_minutes: list[int] = []
    for item in parsed:
        candle = builder.make_candle(
            str(job["source"]), item, float(job["priceFactor"])
        )
        if candle is None:
            raise OrchestrationError(f"API payload row could not be normalized for job {job['jobId']}")
        bootstrap.validate_normalized_candle(candle)
        timestamp_ms = int(candle["time"]) * 1000
        if previous is not None and timestamp_ms <= previous:
            raise OrchestrationError(f"API payload timestamps are not strictly increasing for {job['jobId']}")
        previous = timestamp_ms
        if int(job["start"]) <= timestamp_ms <= int(job["end"]):
            rows.append(candle)
            returned_minutes.append(timestamp_ms)
        else:
            clipped_rows += 1
    if clipped_rows:
        raise OrchestrationError(
            f"API payload returned rows outside its exact canonical job: {job['jobId']}"
        )
    raw_sha = hashlib.sha256(raw).hexdigest()
    if response_path.exists():
        persisted_raw = _stable_opened_bytes(
            response_path,
            label=f"stage-local API response artifact {job['jobId']}",
            root=response_path.parent,
        )
        if persisted_raw != raw:
            raise OrchestrationError(
                f"stage-local API response artifact conflicts for job {job['jobId']}"
            )
    else:
        _write_bytes_atomic(response_path, raw)
    persisted_raw = _stable_opened_bytes(
        response_path,
        label=f"persisted stage-local API response artifact {job['jobId']}",
        root=response_path.parent,
    )
    if persisted_raw != raw or hashlib.sha256(persisted_raw).hexdigest() != raw_sha:
        raise OrchestrationError(f"stage-local response artifact SHA drifted for {job['jobId']}")
    if job["source"] == "okx":
        business_code: Any = str(payload.get("code"))
    elif job["source"] in {"bybit", "bybit_spot"}:
        business_code = payload.get("retCode")
    else:
        business_code = "list-payload"
    report = {
        "jobId": job["jobId"],
        "baseSymbol": job["baseSymbol"],
        "contractSource": job["contractSource"],
        "source": job["source"],
        "marketSymbol": job["marketSymbol"],
        "start": job["start"],
        "end": job["end"],
        "canonicalUrl": job["canonicalUrl"],
        "status": "empty" if not parsed else "success",
        "envelope": {
            "status": "valid",
            "source": job["source"],
            "businessCode": business_code,
            "parsedRows": len(parsed),
        },
        "parsedPayloadRows": len(parsed),
        "returnedRows": len(rows),
        "clippedRows": clipped_rows,
        "returnedMinuteRanges": _compress_minute_ranges(returned_minutes),
        "normalizedRowsSha256": sha256_json(rows),
        "cacheKey": job["cacheKey"],
        "cachePath": str(job["cachePath"]),
        "cacheStatus": "present-valid",
        "rawCachePath": str(job["cachePath"]),
        "rawPayloadSha256": raw_sha,
        "rawPayloadBytes": len(raw),
        "cacheSha256": raw_sha,
        "cacheBytes": len(raw),
        "cachePayloadRows": len(parsed),
        "responseArtifactPath": str(response_path),
        "responseArtifactSha256": raw_sha,
        "responseArtifactBytes": len(raw),
    }
    return rows, report


def _fetch_one_api_job(
    job: dict[str, Any],
    intent: dict[str, Any],
    manifest: dict[str, Any],
    process_lock: threading.Lock,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    url = builder.history_query_url(
        str(job["source"]),
        str(job["marketSymbol"]),
        TIMEFRAME,
        int(job["start"]),
        int(job["end"]),
    )
    if url != job["canonicalUrl"]:
        raise OrchestrationError(f"canonical URL adapter drifted for job {job['jobId']}")
    paths = _ledger_paths_by_job(manifest)
    ledger_path, response_path = paths[str(job["jobId"])]
    identity = _job_ledger_identity(
        str(intent["executionId"]),
        str(intent["repairPlanSha256"]),
        str(intent["contractSha256"]),
        job,
    )
    ledger = _validate_job_ledger(read_json(ledger_path), identity, ledger_path)
    if ledger["status"] == "complete":
        if not response_path.is_file():
            raise OrchestrationError(f"completed API job lost response artifact: {job['jobId']}")
        raw = _stable_opened_bytes(
            response_path,
            label=f"completed API job response {job['jobId']}",
            root=response_path.parent,
        )
        rows, report = _parse_and_lock_api_response(job, raw, response_path)
        if ledger.get("result") != report:
            raise OrchestrationError(f"completed API job ledger result drifted: {job['jobId']}")
        report["ledgerAttemptCount"] = int(ledger["attemptCount"])
        return rows, report
    cache_path = Path(str(job["cachePath"]))
    if cache_path.is_file():
        planned_status = str(job.get("cacheStatus"))
        if planned_status == "present-valid":
            live = _inspect_api_cache(str(job["canonicalUrl"]))
            if any(
                live.get(key) != job.get(key)
                for key in ("cacheStatus", "cacheSha256", "cacheBytes", "cachePayloadRows")
            ):
                raise OrchestrationError(
                    f"planned API cache bytes drifted before use: {job['jobId']}"
                )
        elif not (
            planned_status == "absent"
            and int(ledger["attemptCount"]) > 0
            and ledger["status"] in {"in-flight", "failed"}
        ):
            raise OrchestrationError(
                f"API cache appeared without a durable request attempt: {job['jobId']}"
            )
        raw = _stable_opened_bytes(
            cache_path,
            label=f"API job cache payload {job['jobId']}",
            root=_absolute_lexical(builder.market.CACHE),
        )
    else:
        def observe(_attempt_number: int) -> None:
            _increment_job_attempt(ledger_path, identity, process_lock)

        try:
            builder.market.get_json(url, attempt_observer=observe)
        except BaseException as error:
            _mark_job_ledger_failed(ledger_path, identity, error, process_lock)
            raise
        observed_ledger = _validate_job_ledger(
            read_json(ledger_path), identity, ledger_path
        )
        if (
            int(observed_ledger["attemptCount"]) <= 0
            or observed_ledger["status"] != "in-flight"
        ):
            error = OrchestrationError(
                f"API transport returned cache bytes without a durable attempt: {job['jobId']}"
            )
            _mark_job_ledger_failed(ledger_path, identity, error, process_lock)
            raise error
        if not cache_path.is_file():
            error = OrchestrationError(
                f"successful API transport did not publish stable cache bytes: {job['jobId']}"
            )
            _mark_job_ledger_failed(ledger_path, identity, error, process_lock)
            raise error
        raw = _stable_opened_bytes(
            cache_path,
            label=f"new API job cache payload {job['jobId']}",
            root=_absolute_lexical(builder.market.CACHE),
        )
    try:
        rows, report = _parse_and_lock_api_response(job, raw, response_path)
        completed = _mark_job_ledger_complete(
            ledger_path, identity, report, process_lock
        )
    except BaseException as error:
        _mark_job_ledger_failed(ledger_path, identity, error, process_lock)
        raise
    report["ledgerAttemptCount"] = int(completed["attemptCount"])
    return rows, report


def _fetch_jobs_to_candidate_store_v8(
    connection: Any,
    jobs: list[dict[str, Any]],
    workers: int,
    job_reports: dict[str, dict[str, Any]],
    intent: dict[str, Any],
    manifest: dict[str, Any],
    process_lock: threading.Lock,
) -> list[str]:
    """Fetch with bounded in-flight work; stage rows only in the caller thread."""
    errors: list[str] = []
    iterator = iter(jobs)
    pending: dict[Any, dict[str, Any]] = {}
    aborted = False

    def submit(executor: ThreadPoolExecutor, job: dict[str, Any]) -> None:
        pending[
            executor.submit(_fetch_one_api_job, job, intent, manifest, process_lock)
        ] = job

    with ThreadPoolExecutor(max_workers=workers) as executor:
        for _ in range(workers * 2):
            item = next(iterator, None)
            if item is None:
                break
            submit(executor, item)
        while pending:
            future = next(as_completed(tuple(pending)))
            job = pending.pop(future)
            job_id = str(job["jobId"])
            try:
                rows, report = future.result()
                stream_merge.stage_candidates(
                    connection,
                    rows,
                    [{"start": int(job["start"]), "end": int(job["end"])}],
                    end_inclusive=True,
                )
                job_reports[job_id] = report
            except BaseException as error:
                aborted = True
                message = f"{type(error).__name__}: {error}"
                failed = copy.deepcopy(job_reports[job_id])
                failed.update({"status": "failed", "error": message})
                try:
                    failed.update(_inspect_api_cache(str(job["canonicalUrl"])))
                except OrchestrationError:
                    pass
                job_reports[job_id] = failed
                errors.append(message)
            following = None if aborted else next(iterator, None)
            if following is not None:
                submit(executor, following)
    return errors


def _merge_half_open_ranges(
    ranges: Iterable[tuple[int, int]],
) -> list[tuple[int, int]]:
    merged: list[tuple[int, int]] = []
    for start, end in sorted((int(a), int(b)) for a, b in ranges if int(b) > int(a)):
        if not merged or start > merged[-1][1]:
            merged.append((start, end))
        else:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
    return merged


def _subtract_half_open_ranges(
    start: int,
    end: int,
    returned: Iterable[tuple[int, int]],
) -> list[tuple[int, int]]:
    cursor = start
    residual: list[tuple[int, int]] = []
    for item_start, item_end in _merge_half_open_ranges(returned):
        item_start = max(start, item_start)
        item_end = min(end, item_end)
        if item_end <= cursor:
            continue
        if item_start > cursor:
            residual.append((cursor, item_start))
        cursor = max(cursor, item_end)
        if cursor >= end:
            break
    if cursor < end:
        residual.append((cursor, end))
    return residual


def _report_minute_ranges(report: dict[str, Any]) -> list[tuple[int, int]]:
    parsed: list[tuple[int, int]] = []
    for item in report.get("returnedMinuteRanges", []):
        start = bootstrap.parse_iso_ms(item.get("start")) if isinstance(item, dict) else None
        end = bootstrap.parse_iso_ms(item.get("end")) if isinstance(item, dict) else None
        if (
            start is None or end is None or end <= start
            or start % INTERVAL_MS or end % INTERVAL_MS
            or int(item.get("minutes", -1)) != (end - start) // INTERVAL_MS
        ):
            raise OrchestrationError("API job report has malformed returned-minute ranges")
        parsed.append((start, end))
    if parsed != _merge_half_open_ranges(parsed):
        raise OrchestrationError("API job report minute ranges are not canonical")
    return parsed


def _residual_gaps_for_base(
    base: str,
    contract: dict[str, Any],
    job_reports: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    jobs = [item for item in contract["jobs"] if item["baseSymbol"] == base]
    jobs_by_gap: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for job in jobs:
        jobs_by_gap[str(job["gapId"])].append(job)
    pieces = [item for item in contract["sourcePieces"] if item["baseSymbol"] == base]
    residuals: list[dict[str, Any]] = []
    for original in [
        item for item in contract["actionableGaps"] if item["baseSymbol"] == base
    ]:
        gap_start = int(original["startMs"])
        gap_end = int(original["endExclusiveMs"])
        returned: list[tuple[int, int]] = []
        gap_jobs = jobs_by_gap[str(original["gapId"])]
        for job in gap_jobs:
            report = job_reports[str(job["jobId"])]
            for start, end in _report_minute_ranges(report):
                if start < int(job["start"]) or end > int(job["endExclusive"]):
                    raise OrchestrationError(
                        f"API job report exceeds its canonical range: {job['jobId']}"
                    )
                returned.append((start, end))
        for missing_start, missing_end in _subtract_half_open_ranges(
            gap_start, gap_end, returned
        ):
            owners = [
                item for item in pieces
                if int(item["endExclusiveMs"]) > missing_start
                and int(item["startMs"]) < missing_end
                and item["gapId"] == original["gapId"]
            ]
            boundaries = sorted({
                missing_start, missing_end,
                *(
                    max(missing_start, int(item["startMs"]))
                    for item in owners
                ),
                *(
                    min(missing_end, int(item["endExclusiveMs"]))
                    for item in owners
                ),
            })
            for start, end in zip(boundaries, boundaries[1:]):
                if end <= start:
                    continue
                exact_owners = [
                    item for item in owners
                    if int(item["startMs"]) <= start
                    and end <= int(item["endExclusiveMs"])
                ]
                if len(exact_owners) != 1:
                    raise OrchestrationError(
                        f"residual API gap is not owned by one source piece: {base}"
                    )
                owner = exact_owners[0]
                empty_jobs = sorted(
                    str(job["jobId"])
                    for job in gap_jobs
                    if job["sourcePieceId"] == owner["sourcePieceId"]
                    and int(job["endExclusive"]) > start
                    and int(job["start"]) < end
                    and job_reports[str(job["jobId"])].get("status") == "empty"
                )
                covered = _merge_half_open_ranges(
                    (
                        max(start, int(job["start"])),
                        min(end, int(job["endExclusive"])),
                    )
                    for job in gap_jobs
                    if str(job["jobId"]) in set(empty_jobs)
                )
                residuals.append({
                    "baseSymbol": base,
                    "gapKind": original["kind"],
                    "originalGapId": original["gapId"],
                    "sourcePieceId": owner["sourcePieceId"],
                    "contractSource": owner["contractSource"],
                    "source": owner["source"],
                    "marketSymbol": owner["marketSymbol"],
                    "start": bootstrap.iso_ms(start),
                    "end": bootstrap.iso_ms(end),
                    "startMs": start,
                    "endExclusiveMs": end,
                    "minutes": (end - start) // INTERVAL_MS,
                    "emptyJobIds": empty_jobs if covered == [(start, end)] else [],
                })
    return residuals


def _reviewed_resolutions_for_base(
    base: str,
    residuals: list[dict[str, Any]],
    overlay: dict[str, Any] | None,
    overlay_sha256: str | None,
    contract: dict[str, Any],
    job_reports: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    resolutions = [
        item for item in (overlay or {}).get("resolutions", [])
        if str(item.get("baseSymbol") or "").upper() == base
    ]
    by_bounds = {
        (
            bootstrap.parse_iso_ms(item.get("start")),
            bootstrap.parse_iso_ms(item.get("end")),
        ): item
        for item in resolutions
    }
    prior_by_bounds = {
        (
            bootstrap.parse_iso_ms(item.get("start")),
            bootstrap.parse_iso_ms(item.get("end")),
        ): item
        for item in (overlay or {}).get("_frozenPriorResiduals", [])
        if isinstance(item, dict)
    }
    accepted: list[dict[str, Any]] = []
    required_events = {
        value
        for frame in contract["frameAudits"]
        if frame["baseSymbol"] == base
        for raw in frame["requiredEventMinutes"]
        if (value := bootstrap.parse_iso_ms(raw)) is not None
    }
    used_keys: set[tuple[int, int]] = set()
    for gap in residuals:
        start, end = int(gap["startMs"]), int(gap["endExclusiveMs"])
        key = (start, end)
        resolution = by_bounds.get(key)
        if resolution is None:
            raise OrchestrationError(
                f"API repair left an unresolved gap for {base}: "
                f"{bootstrap.iso_ms(start)}..{bootstrap.iso_ms(end)}"
            )
        if gap["gapKind"] != "internal" or resolution.get("gapKind") != "internal":
            raise OrchestrationError(
                f"leading/trailing/empty API gaps require a separate boundary review: {base}"
            )
        owners = [
            item for item in contract["sourcePieces"]
            if item["sourcePieceId"] == gap["sourcePieceId"]
            and item["baseSymbol"] == base
            and int(item["startMs"]) <= start and end <= int(item["endExclusiveMs"])
        ]
        empty_ids = list(gap["emptyJobIds"])
        if (
            prior_by_bounds.get(key) != gap
            or
            len(owners) != 1
            or any(start <= event < end for event in required_events)
            or resolution.get("emptyJobIds") != empty_ids
            or not empty_ids
            or any(
                job_reports[item].get("status") != "empty"
                or int(job_reports[item].get("parsedPayloadRows", -1)) != 0
                or int(job_reports[item].get("clippedRows", -1)) != 0
                or int(job_reports[item].get("returnedRows", -1)) != 0
                for item in empty_ids
            )
        ):
            raise OrchestrationError(
                f"reviewed empty-response resolution is not exact/evidence-complete for {base}"
            )
        accepted.append({
            "id": f"api-empty-{sha256_json({'base': base, 'start': start, 'end': end})[:20]}",
            "baseSymbol": base,
            "source": owners[0]["contractSource"],
            "marketSymbol": owners[0]["marketSymbol"],
            "timeframe": TIMEFRAME,
            "start": bootstrap.iso_ms(start),
            "end": bootstrap.iso_ms(end),
            "reason": str(resolution["reason"]),
            "boundaryDerivation": "reviewed-exact-valid-empty-api-jobs",
            "originalGapId": gap["originalGapId"],
            "sourcePieceId": gap["sourcePieceId"],
            "resolutionOverlaySha256": overlay_sha256,
            "resolutionEvidenceSha256": str(resolution["evidenceSha256"]).lower(),
            "emptyJobIds": empty_ids,
            "cacheEvidence": [
                {
                    "jobId": item,
                    "canonicalUrl": job_reports[item]["canonicalUrl"],
                    "cacheSha256": job_reports[item]["cacheSha256"],
                    "cacheBytes": job_reports[item]["cacheBytes"],
                    "envelope": copy.deepcopy(job_reports[item]["envelope"]),
                    "parsedPayloadRows": 0,
                    "clippedRows": 0,
                    "returnedRows": 0,
                    "rawPayloadSha256": job_reports[item]["rawPayloadSha256"],
                    "rawPayloadBytes": job_reports[item]["rawPayloadBytes"],
                    "responseArtifactPath": job_reports[item]["responseArtifactPath"],
                    "responseArtifactSha256": job_reports[item]["responseArtifactSha256"],
                    "responseArtifactBytes": job_reports[item]["responseArtifactBytes"],
                }
                for item in empty_ids
            ],
        })
        used_keys.add(key)
    if used_keys != set(by_bounds):
        raise OrchestrationError(f"resolution overlay contains stale/unobserved gaps for {base}")
    return accepted


def _full_job_report_list(
    contract: dict[str, Any], job_reports: dict[str, dict[str, Any]]
) -> list[dict[str, Any]]:
    return [copy.deepcopy(job_reports[str(job["jobId"])]) for job in contract["jobs"]]


def _write_api_failure_report(
    stage_root: Path,
    repair_plan_sha256: str,
    authorization_sha256: str,
    contract: dict[str, Any],
    job_reports: dict[str, dict[str, Any]],
    reason: str,
    *,
    intent: dict[str, Any] | None = None,
    manifest: dict[str, Any] | None = None,
    residual_gaps: list[dict[str, Any]] | None = None,
    base_reports: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    report_path = confined_stage_path(
        stage_root, stage_root / API_REPORT_NAME, "API repair report"
    )
    reports = _full_job_report_list(contract, job_reports)
    payload = {
        "schemaVersion": API_REPAIR_RESULT_SCHEMA,
        "generatedAt": utc_now(),
        "status": "incomplete",
        "repairPlanSha256": repair_plan_sha256,
        "repairAuthorizationSha256": authorization_sha256,
        "contractSha256": sha256_json(contract),
        "executionId": (intent or {}).get("executionId"),
        "executionIntentPath": (
            str(_execution_evidence_paths(stage_root)["intent"]) if intent else None
        ),
        "executionIntentSha256": (
            sha256_file(_execution_evidence_paths(stage_root)["intent"]) if intent else None
        ),
        "ledgerManifestPath": (
            str(_execution_evidence_paths(stage_root)["manifest"]) if manifest else None
        ),
        "ledgerManifestSha256": (
            sha256_file(_execution_evidence_paths(stage_root)["manifest"])
            if manifest else None
        ),
        "failure": reason,
        "requestJobs": len(reports),
        "successfulJobs": sum(item.get("status") == "success" for item in reports),
        "emptySuccessfulJobs": sum(item.get("status") == "empty" for item in reports),
        "failedJobs": sum(item.get("status") == "failed" for item in reports),
        "notAttemptedJobs": sum(item.get("status") == "not-attempted" for item in reports),
        "jobReports": reports,
        "residualGaps": copy.deepcopy(residual_gaps or []),
        "reports": copy.deepcopy(base_reports or []),
        "historyIndexStateCommitted": False,
    }
    write_json_atomic(report_path, payload)
    persisted, _report_sha, _report_bytes = _stable_read_json_binding(
        report_path,
        label="incomplete API repair result",
        root=stage_root,
    )
    if persisted != payload:
        raise OrchestrationError("incomplete API repair result serialization drifted")
    _freeze_api_result_artifact(stage_root, payload)
    return payload


def repair_stage_api(
    orchestration_path: Path,
    state_path: Path,
    **kwargs: Any,
) -> dict[str, Any]:
    """Serialize every recovery/network/commit action for one isolated stage."""
    if not kwargs.get("allow_network"):
        raise OrchestrationError("bounded API repair requires --allow-network")
    workers = kwargs.get("workers", 2)
    if type(workers) is not int or workers < 1 or workers > 2:
        raise OrchestrationError("API repair workers must be 1..2")
    if kwargs.get("repair_plan_path") is None or kwargs.get(
        "expected_repair_plan_sha256"
    ) is None:
        raise OrchestrationError(
            "repair-api requires an explicit plan path and expected plan SHA-256"
        )
    orchestration = read_json(orchestration_path)
    if orchestration.get("schemaVersion") != ORCHESTRATION_SCHEMA:
        raise OrchestrationError("unsupported staging orchestration schema")
    verify_toolchain_binding(orchestration.get("toolchain"))
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    mutex_path = _execution_evidence_paths(stage_root)["mutex"]
    if not mutex_path.is_file():
        raise OrchestrationError("initialized v8 stage is missing its fixed API mutex")
    with _api_execution_mutex(mutex_path, create=False) as capability:
        return _repair_stage_api_locked(
            orchestration_path,
            state_path,
            _api_mutex_capability=capability,
            **kwargs,
        )


def _repair_stage_api_locked(
    orchestration_path: Path,
    state_path: Path,
    *,
    allow_network: bool,
    max_physical_requests: int,
    workers: int = 2,
    repair_plan_path: Path | None = None,
    expected_repair_plan_sha256: str | None = None,
    resolution_overlay_path: Path | None = None,
    expected_resolution_overlay_sha256: str | None = None,
    expected_prior_result_sha256: str | None = None,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Execute one authorized v8 plan and publish only a fully validated transaction."""
    if not allow_network:
        raise OrchestrationError("bounded API repair requires --allow-network")
    if workers < 1 or workers > 2:
        raise OrchestrationError("API repair workers must be 1..2")
    if repair_plan_path is None or expected_repair_plan_sha256 is None:
        raise OrchestrationError(
            "repair-api requires an explicit plan path and expected plan SHA-256"
        )
    expected_plan = _require_sha(
        expected_repair_plan_sha256, "expected API repair plan SHA-256"
    )
    # Non-read-only entry exists only so a prior prepared/committed API journal
    # can be recovered before all ordinary read-only preflight gates run.
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if state.get("phase") not in {"repair-authorized", "repair-running"}:
        raise OrchestrationError(
            "API repair execution requires phase repair-authorized/repair-running"
        )
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    repair_plan_path = confined_stage_path(
        stage_root, repair_plan_path, "API repair plan"
    )
    if (
        str(state.get("repairPlanPath")) != str(repair_plan_path)
        or str(state.get("repairPlanSha256", "")).lower() != expected_plan
        or not repair_plan_path.is_file()
    ):
        raise OrchestrationError("state/path does not authorize this API repair plan")
    plan_report_path = confined_stage_path(
        stage_root,
        Path(str(state.get("repairPlanReportPath"))),
        "API repair plan report",
    )
    if not plan_report_path.is_file():
        raise OrchestrationError("API repair plan report path/SHA drifted")
    plan_report, _plan_report_sha, _plan_report_bytes = _stable_read_json_binding(
        plan_report_path,
        label="API repair plan report",
        root=stage_root,
        expected_sha256=str(state.get("repairPlanReportSha256", "")),
    )
    if (
        plan_report.get("schemaVersion") != API_REPAIR_PLAN_REPORT_SCHEMA
        or str(plan_report.get("repairPlanSha256", "")).lower() != expected_plan
    ):
        raise OrchestrationError("API repair plan report binding drifted")
    plan, _plan_sha, _plan_bytes = _stable_read_json_binding(
        repair_plan_path,
        label="authorized API repair execution plan",
        root=stage_root,
        expected_sha256=expected_plan,
    )
    contract = _validate_repair_plan_document(plan, orchestration=orchestration)
    exact_budget = _require_exact_api_repair_budget(contract, max_physical_requests)
    authorization_path, authorization_sha, _authorization = (
        _validate_api_repair_authorization(
            state, stage_root, contract, expected_plan, exact_budget
        )
    )
    overlay, overlay_path, overlay_sha = _load_api_resolution_overlay(
        stage_root,
        resolution_overlay_path,
        expected_resolution_overlay_sha256,
        expected_plan,
        authorization_sha,
        contract,
        expected_prior_result_sha256,
    )
    stage_index_path = confined_stage_path(
        stage_root, Path(orchestration["staging"]["indexPath"]), "staging index"
    )
    report_path = confined_stage_path(
        stage_root, stage_root / API_REPORT_NAME, "API repair report"
    )
    journal_path = confined_stage_path(
        stage_root, stage_root / API_REPAIR_JOURNAL_NAME, "API repair transaction journal"
    )

    # The long scan is deterministic and compared item-for-item to the frozen
    # contract.  A durable intent/ledger authority is committed before the
    # first transport attempt, and is the only permission to adopt a cache
    # file that was absent from the reviewed plan.
    transition_jobs: set[str] = set()
    if state.get("phase") == "repair-running":
        intent, manifest, ledgers = _validate_execution_intent_and_manifest(
            stage_root, state, contract, expected_plan, authorization_sha
        )
        transition_jobs = _authorized_cache_transition_jobs(ledgers)
    persisted_state, state_before, _state_bytes = _stable_read_json_binding(
        state_path,
        label="API repair preflight state",
        root=stage_root,
    )
    if persisted_state != state:
        raise OrchestrationError("loaded API repair state differs from stable state bytes")
    live_contract = _validate_repair_plan_current(
        orchestration,
        state,
        state_path,
        plan,
        expected_plan,
        allow_resume_cache=True,
        expected_prior_result_sha256=expected_prior_result_sha256,
        authorized_transition_job_ids=transition_jobs,
    )
    preflight_state, preflight_state_sha, _preflight_state_bytes = (
        _stable_read_json_binding(
            state_path,
            label="API repair post-scan state",
            root=stage_root,
        )
    )
    if preflight_state_sha != state_before or preflight_state != state:
        raise OrchestrationError("orchestration state changed during repair preflight")
    _reverify_repair_contract_files(orchestration, state, contract)
    state, intent, manifest, ledgers = _create_or_resume_execution_evidence(
        stage_root,
        state_path,
        state,
        contract,
        expected_plan,
        authorization_sha,
    )
    running_state, running_state_sha, _running_state_bytes = _stable_read_json_binding(
        state_path,
        label="API repair running state",
        root=stage_root,
    )
    if running_state != state:
        raise OrchestrationError("repair-running state serialization drifted")
    transition_jobs = _authorized_cache_transition_jobs(ledgers)
    live_contract = _validate_repair_plan_current(
        orchestration,
        state,
        state_path,
        plan,
        expected_plan,
        allow_resume_cache=True,
        expected_prior_result_sha256=expected_prior_result_sha256,
        authorized_transition_job_ids=transition_jobs,
    )
    post_intent_state, post_intent_sha, _post_intent_bytes = _stable_read_json_binding(
        state_path,
        label="API repair post-intent state",
        root=stage_root,
    )
    if post_intent_sha != running_state_sha or post_intent_state != state:
        raise OrchestrationError("orchestration state changed after execution intent commit")
    _reverify_repair_contract_files(orchestration, state, contract)
    for live_job in live_contract["jobs"]:
        now = _inspect_api_cache(str(live_job["canonicalUrl"]))
        if any(live_job.get(key) != now.get(key) for key in set(live_job) | set(now) if key.startswith("cache")):
            raise OrchestrationError(
                f"API cache changed between preflight and network for job {live_job['jobId']}"
            )
    if verify_toolchain_binding(orchestration.get("toolchain")) != contract["bindings"]["toolchainBundleSha256"]:
        raise OrchestrationError("toolchain changed before API repair network entry")

    stage_index, _stage_index_sha, _stage_index_bytes = _stable_read_json_binding(
        stage_index_path,
        label="API repair execution stage index",
        root=stage_root,
        expected_sha256=str(contract["bindings"]["stageIndex"]["sha256"]),
        expected_bytes=int(contract["bindings"]["stageIndex"]["bytes"]),
    )
    new_index = copy.deepcopy(stage_index)
    jobs_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    job_reports: dict[str, dict[str, Any]] = {}
    for job in contract["jobs"]:
        jobs_by_base[str(job["baseSymbol"])].append(job)
        job_reports[str(job["jobId"])] = {
            "jobId": job["jobId"],
            "baseSymbol": job["baseSymbol"],
            "contractSource": job["contractSource"],
            "source": job["source"],
            "marketSymbol": job["marketSymbol"],
            "start": job["start"],
            "end": job["end"],
            "canonicalUrl": job["canonicalUrl"],
            "status": "not-attempted",
        }
    staged_histories: dict[str, tuple[Path, Path]] = {}
    base_reports: list[dict[str, Any]] = []
    reviewed_gaps: list[dict[str, Any]] = []
    residual_gaps: list[dict[str, Any]] = []
    network_started = False
    ledger_process_lock = threading.Lock()
    try:
        for base in sorted(orchestration["readyBases"]):
            frame = new_index["symbols"][base]["timeframes"][TIMEFRAME]
            original_path = confined_stage_path(
                stage_root,
                okx.history_path(base, frame, stage_root),
                f"staging history for {base}",
            )
            jobs = jobs_by_base.get(base, [])
            candidate_path = original_path
            added_rows = 0
            if jobs:
                network_started = True
                staged_path = combined._new_staged_history(original_path)
                staged_histories[base] = (original_path, staged_path)
                with stream_merge.candidate_store(original_path) as candidates:
                    errors = _fetch_jobs_to_candidate_store_v8(
                        candidates,
                        jobs,
                        workers,
                        job_reports,
                        intent,
                        manifest,
                        ledger_process_lock,
                    )
                    if errors:
                        raise OrchestrationError(
                            f"API repair fetch failed for {base}: {errors[0]}"
                        )
                    candidate_count = int(
                        candidates.execute("SELECT COUNT(*) FROM candidates").fetchone()[0]
                    )
                    if candidate_count:
                        merged = stream_merge.merge_history_file(staged_path, candidates)
                        added_rows = int(merged.added)
                candidate_path = staged_path
            requested_start = bootstrap.parse_iso_ms(frame["requestedStart"])
            requested_end = bootstrap.parse_iso_ms(frame["requestedEnd"])
            assert requested_start is not None and requested_end is not None
            final_stats, raw_remaining, continuity_audit = repair.stream_continuity_scan(
                candidate_path, INTERVAL_MS, requested_start, requested_end
            )
            remaining_records = _canonical_missing_ranges(
                final_stats, raw_remaining, requested_start, requested_end, base
            )
            documented = _documented_gaps_for_base(orchestration, base)
            remaining_pairs = _exclude_documented_gaps(
                [
                    (int(item["startMs"]), int(item["endExclusiveMs"]))
                    for item in remaining_records
                ],
                documented,
                base,
            )
            base_residuals = _residual_gaps_for_base(base, contract, job_reports)
            actual_residual_union = _merge_half_open_ranges(remaining_pairs)
            derived_residual_union = _merge_half_open_ranges(
                (int(item["startMs"]), int(item["endExclusiveMs"]))
                for item in base_residuals
            )
            if actual_residual_union != derived_residual_union:
                raise OrchestrationError(
                    f"actual staged residuals drifted from returned API minutes: {base}"
                )
            frame_audit = next(
                item for item in contract["frameAudits"] if item["baseSymbol"] == base
            )
            required_events = {
                value
                for raw in frame_audit["requiredEventMinutes"]
                if (value := bootstrap.parse_iso_ms(raw)) is not None
            }
            for item in base_residuals:
                start = int(item["startMs"])
                end = int(item["endExclusiveMs"])
                item["requiredEventMinutesWithinGap"] = [
                    bootstrap.iso_ms(event)
                    for event in sorted(required_events)
                    if start <= event < end
                ]
            residual_gaps.extend(copy.deepcopy(base_residuals))
            if overlay is None and base_residuals:
                base_reports.append({
                    "baseSymbol": base,
                    "status": "incomplete-residual-review-required",
                    "requestJobs": len(jobs),
                    "addedRows": added_rows,
                    "count": final_stats.count,
                    "start": (
                        bootstrap.iso_ms(int(final_stats.first_time) * 1000)
                        if final_stats.first_time is not None else None
                    ),
                    "end": (
                        bootstrap.iso_ms(int(final_stats.last_time) * 1000)
                        if final_stats.last_time is not None else None
                    ),
                    "residualGaps": copy.deepcopy(base_residuals),
                    "reviewedDocumentedGaps": [],
                })
                continue
            reviewed = _reviewed_resolutions_for_base(
                base,
                base_residuals,
                overlay,
                overlay_sha,
                contract,
                job_reports,
            )
            reviewed_gaps.extend(reviewed)
            final_documented = [*copy.deepcopy(documented), *reviewed]
            strict = bootstrap.scan_staged_history(
                candidate_path,
                required_events,
                requested_start,
                requested_end,
                final_documented,
            )
            frame.update({
                "count": strict.count,
                "start": bootstrap.iso_ms(strict.first_time),
                "end": bootstrap.iso_ms(strict.last_time),
                "coverageAudit": {
                    **continuity_audit,
                    "status": "complete",
                    "continuity": "documented-source-gaps" if final_documented else "continuous",
                    "documentedSourceGaps": final_documented,
                    "documentedGapContractSha256": sha256_json(final_documented),
                    "reviewedApiGapIds": [item["id"] for item in reviewed],
                    "jobsQueried": len(jobs),
                    "repairPlanSha256": expected_plan,
                    "repairAuthorizationSha256": authorization_sha,
                    "resolutionOverlaySha256": overlay_sha,
                    "contractSha256": sha256_json(contract),
                },
            })
            base_reports.append({
                "baseSymbol": base,
                "status": "complete",
                "requestJobs": len(jobs),
                "addedRows": added_rows,
                "count": strict.count,
                "start": bootstrap.iso_ms(strict.first_time),
                "end": bootstrap.iso_ms(strict.last_time),
                "sha256": strict.sha256,
                "bytes": strict.byte_length,
                "reviewedDocumentedGaps": reviewed,
                "residualGaps": copy.deepcopy(base_residuals),
            })
        intent, manifest, ledgers = _reverify_running_execution_authority(
            orchestration,
            stage_root,
            state_path,
            running_state_sha,
            contract,
            expected_plan,
            authorization_sha,
        )
        if sum(int(item["attemptCount"]) for item in ledgers.values()) > exact_budget:
            raise OrchestrationError("cumulative API attempt budget exceeded after network")
        if overlay is None and residual_gaps:
            raise OrchestrationError(
                "API repair has exact residual gaps; a reviewed frozen-result overlay is required"
            )
        if overlay is not None and len(reviewed_gaps) != len(overlay["resolutions"]):
            raise OrchestrationError("resolution overlay coverage did not exactly match residual gaps")
        empty_job_ids = {
            job_id for job_id, item in job_reports.items() if item.get("status") == "empty"
        }
        resolved_empty_ids = {
            str(job_id) for gap in reviewed_gaps for job_id in gap["emptyJobIds"]
        }
        if empty_job_ids != resolved_empty_ids:
            raise OrchestrationError(
                "valid-empty API responses remain unresolved; a reviewed exact overlay is required"
            )
        if any(item.get("status") not in {"success", "empty"} for item in job_reports.values()):
            raise OrchestrationError("API repair did not complete every canonical job")

        _reverify_running_execution_authority(
            orchestration,
            stage_root,
            state_path,
            running_state_sha,
            contract,
            expected_plan,
            authorization_sha,
        )

        new_index["generatedAt"] = utc_now()
        job_report_list = _full_job_report_list(contract, job_reports)
        prior_result_sha = (
            _require_sha(
                expected_prior_result_sha256,
                "expected prior API repair result SHA-256",
            )
            if expected_prior_result_sha256 is not None else None
        )
        prior_result_path = (
            _prior_api_result_artifact_path(stage_root, prior_result_sha)
            if prior_result_sha else None
        )
        report_payload = {
            "schemaVersion": API_REPAIR_RESULT_SCHEMA,
            "generatedAt": utc_now(),
            "status": "complete",
            "repairPlanPath": str(repair_plan_path),
            "repairPlanSha256": expected_plan,
            "repairAuthorizationPath": str(authorization_path),
            "repairAuthorizationSha256": authorization_sha,
            "resolutionOverlayPath": str(overlay_path) if overlay_path else None,
            "resolutionOverlaySha256": overlay_sha,
            "priorIncompleteResultPath": str(prior_result_path) if prior_result_path else None,
            "priorIncompleteResultSha256": prior_result_sha,
            "priorIncompleteResultBytes": (
                _stable_hash_binding(
                    prior_result_path,
                    label="complete repair prior result",
                    root=stage_root,
                )[1]
                if prior_result_path else None
            ),
            "contractSha256": sha256_json(contract),
            "executionId": intent["executionId"],
            "executionIntentPath": str(_execution_evidence_paths(stage_root)["intent"]),
            "executionIntentSha256": str(state["repairExecutionIntentSha256"]),
            "ledgerManifestPath": str(_execution_evidence_paths(stage_root)["manifest"]),
            "ledgerManifestSha256": str(state["repairLedgerManifestSha256"]),
            "requestJobs": len(job_report_list),
            "physicalHttpAttemptUpperBound": exact_budget,
            "maximumHttpAttemptsPerJob": MAX_HTTP_ATTEMPTS_PER_API_JOB,
            "successfulJobs": sum(item["status"] == "success" for item in job_report_list),
            "emptySuccessfulJobs": sum(item["status"] == "empty" for item in job_report_list),
            "returnedRows": sum(int(item.get("returnedRows", 0)) for item in job_report_list),
            "physicalHttpAttemptsConsumed": sum(
                int(item["attemptCount"]) for item in ledgers.values()
            ),
            "jobReports": job_report_list,
            "residualGaps": copy.deepcopy(residual_gaps),
            "reviewedDocumentedGaps": reviewed_gaps,
            "reports": base_reports,
            "historyIndexStateCommitted": True,
        }
        index_temp = combined._json_temp(stage_index_path, new_index)
        report_temp = combined._json_temp(report_path, report_payload)
        index_sha, _index_bytes = _stable_hash_binding(
            index_temp,
            label="staged repaired index",
            root=stage_root,
        )
        report_sha, _report_bytes = _stable_hash_binding(
            report_temp,
            label="staged API repair result",
            root=stage_root,
        )
        next_state = copy.deepcopy(state)
        next_state.update({
            "updatedAt": utc_now(),
            "phase": "api-repaired",
            "lastStageIndexSha256": index_sha,
            "pendingStageIndexSha256": None,
            "pendingStageIndexPhase": None,
            "apiReportPath": str(report_path),
            "apiReportSha256": report_sha,
            "repairResolutionOverlayPath": str(overlay_path) if overlay_path else None,
            "repairResolutionOverlaySha256": overlay_sha,
            "completedApiBases": sorted(orchestration["readyBases"]),
        })
        state_temp = combined._json_temp(state_path, next_state)
        transaction_files = [
            staged_histories[base] for base in sorted(staged_histories)
        ] + [
            (stage_index_path, index_temp),
            (report_path, report_temp),
            (state_path, state_temp),
        ]
        _reverify_running_execution_authority(
            orchestration,
            stage_root,
            state_path,
            running_state_sha,
            contract,
            expected_plan,
            authorization_sha,
        )
        _commit_api_repair_transaction(
            orchestration,
            state_path,
            stage_index_path,
            transaction_files,
            journal_path,
            expected_plan,
            authorization_sha,
            sha256_json(contract),
            api_mutex_capability=_api_mutex_capability,
        )
        committed_index, committed_index_sha, _committed_index_bytes = (
            _stable_read_json_binding(
                stage_index_path,
                label="committed repaired index",
                root=stage_root,
                expected_sha256=index_sha,
            )
        )
        committed_report, committed_report_sha, _committed_report_bytes = (
            _stable_read_json_binding(
                report_path,
                label="committed API repair result",
                root=stage_root,
                expected_sha256=report_sha,
            )
        )
        committed_state, _committed_state_sha, _committed_state_bytes = (
            _stable_read_json_binding(
                state_path,
                label="committed API repair state",
                root=stage_root,
            )
        )
        if (
            committed_index_sha != index_sha
            or committed_report_sha != report_sha
            or committed_state.get("phase") != "api-repaired"
            or committed_index != new_index
            or committed_report != report_payload
        ):
            raise OrchestrationError("API repair transaction post-commit verification failed")
        return committed_report
    except BaseException as error:
        for _destination, staged in staged_histories.values():
            staged.unlink(missing_ok=True)
        failure_report_sha: str | None = None
        if network_started and not journal_path.exists():
            try:
                _write_api_failure_report(
                    stage_root,
                    expected_plan,
                    authorization_sha,
                    contract,
                    job_reports,
                    f"{type(error).__name__}: {error}",
                    intent=intent,
                    manifest=manifest,
                    residual_gaps=residual_gaps,
                    base_reports=base_reports,
                )
                failure_report_sha = sha256_file(report_path)
            except BaseException:
                pass
        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            raise
        if isinstance(error, OrchestrationError):
            if failure_report_sha:
                raise OrchestrationError(
                    f"{error}; incomplete result SHA-256={failure_report_sha}"
                ) from error
            raise
        raise OrchestrationError(f"API repair execution failed: {error}") from error


def _verify_completed_api_repair_artifacts(
    orchestration: dict[str, Any], state: dict[str, Any]
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None, dict[str, Any]]:
    stage_root = Path(orchestration["staging"]["root"])

    def bound_file(
        path_key: str,
        sha_key: str,
        label: str,
    ) -> tuple[Path, str, dict[str, Any], int]:
        value = state.get(path_key)
        if not value:
            raise OrchestrationError(f"state has no {label} path")
        expected = _require_sha(str(state.get(sha_key) or ""), f"state {label} SHA-256")
        path = confined_stage_path(stage_root, Path(str(value)), label)
        if not path.is_file():
            raise OrchestrationError(f"{label} path/SHA drifted")
        payload, _actual, byte_length = _stable_read_json_binding(
            path,
            label=label,
            root=stage_root,
            expected_sha256=expected,
        )
        if not isinstance(payload, dict):
            raise OrchestrationError(f"{label} is not a JSON object")
        return path, expected, payload, byte_length

    plan_path, plan_sha, plan, _plan_bytes = bound_file(
        "repairPlanPath", "repairPlanSha256", "API repair plan"
    )
    authorization_path, authorization_sha, authorization, _authorization_bytes = bound_file(
        "repairAuthorizationPath", "repairAuthorizationSha256", "API repair authorization"
    )
    report_path, report_sha, report, _report_bytes = bound_file(
        "apiReportPath", "apiReportSha256", "API repair result"
    )
    contract = _validate_repair_plan_document(plan, orchestration=orchestration)
    _validate_api_repair_authorization(
        state,
        stage_root,
        contract,
        plan_sha,
        int(contract["counts"]["physicalHttpAttemptUpperBound"]),
    )
    intent, manifest, ledgers = _validate_execution_intent_and_manifest(
        stage_root, state, contract, plan_sha, authorization_sha
    )
    overlay: dict[str, Any] | None = None
    overlay_path_value = state.get("repairResolutionOverlayPath")
    overlay_sha_value = state.get("repairResolutionOverlaySha256")
    if overlay_path_value or overlay_sha_value:
        overlay, _overlay_path, _overlay_sha = _load_api_resolution_overlay(
            stage_root,
            Path(str(overlay_path_value)) if overlay_path_value else None,
            str(overlay_sha_value) if overlay_sha_value else None,
            plan_sha,
            authorization_sha,
            contract,
            str(report.get("priorIncompleteResultSha256") or "") or None,
        )
    if (
        report.get("schemaVersion") != API_REPAIR_RESULT_SCHEMA
        or report.get("status") != "complete"
        or str(report.get("repairPlanSha256", "")).lower() != plan_sha
        or str(report.get("repairAuthorizationSha256", "")).lower() != authorization_sha
        or report.get("resolutionOverlaySha256") != overlay_sha_value
        or (
            overlay is not None
            and any(
                report.get(key) != overlay.get(key)
                for key in (
                    "priorIncompleteResultPath",
                    "priorIncompleteResultSha256",
                    "priorIncompleteResultBytes",
                )
            )
        )
        or report.get("contractSha256") != sha256_json(contract)
        or report.get("executionId") != intent.get("executionId")
        or report.get("executionIntentPath") != str(
            _execution_evidence_paths(stage_root)["intent"]
        )
        or report.get("executionIntentSha256") != sha256_file(
            _execution_evidence_paths(stage_root)["intent"]
        )
        or report.get("ledgerManifestPath") != str(
            _execution_evidence_paths(stage_root)["manifest"]
        )
        or report.get("ledgerManifestSha256") != sha256_file(
            _execution_evidence_paths(stage_root)["manifest"]
        )
        or not report.get("historyIndexStateCommitted")
    ):
        raise OrchestrationError("completed API repair result binding drifted")
    report_jobs = {
        str(item.get("jobId")): item
        for item in report.get("jobReports", [])
        if isinstance(item, dict) and item.get("jobId")
    }
    contract_jobs = {str(item["jobId"]): item for item in contract["jobs"]}
    if set(report_jobs) != set(contract_jobs):
        raise OrchestrationError("completed API repair job evidence coverage drifted")
    response_paths = _ledger_paths_by_job(manifest)
    for job_id, job in contract_jobs.items():
        ledger = ledgers[job_id]
        if ledger.get("status") != "complete":
            raise OrchestrationError(f"completed repair has a non-complete ledger: {job_id}")
        response_path = response_paths[job_id][1]
        if not response_path.is_file():
            raise OrchestrationError(f"completed repair lost response artifact: {job_id}")
        raw = _stable_opened_bytes(
            response_path,
            label=f"completed API response artifact {job_id}",
            root=stage_root,
        )
        _rows, rebuilt = _parse_and_lock_api_response(job, raw, response_path)
        if ledger.get("result") != rebuilt:
            raise OrchestrationError(f"completed repair ledger/artifact drifted: {job_id}")
        expected_report = {**rebuilt, "ledgerAttemptCount": int(ledger["attemptCount"])}
        if report_jobs[job_id] != expected_report:
            raise OrchestrationError(f"completed repair result/artifact drifted: {job_id}")
    prior_sha = report.get("priorIncompleteResultSha256")
    prior_path_value = report.get("priorIncompleteResultPath")
    prior_bytes = report.get("priorIncompleteResultBytes")
    if any(value is not None for value in (prior_sha, prior_path_value, prior_bytes)):
        if not all(value is not None for value in (prior_sha, prior_path_value, prior_bytes)):
            raise OrchestrationError("completed repair prior-result binding is partial")
        prior_path = _prior_api_result_artifact_path(stage_root, str(prior_sha))
        prior_digest, prior_length = _stable_hash_binding(
            prior_path,
            label="completed repair frozen prior result",
            root=stage_root,
        )
        if (
            str(prior_path) != str(prior_path_value)
            or prior_length != int(prior_bytes)
            or prior_digest != str(prior_sha).lower()
        ):
            raise OrchestrationError("completed repair frozen prior result drifted")
    evidence = {
        "repairPlanPath": str(plan_path),
        "repairPlanSha256": plan_sha,
        "repairAuthorizationPath": str(authorization_path),
        "repairAuthorizationSha256": authorization_sha,
        "apiReportPath": str(report_path),
        "apiReportSha256": report_sha,
        "resolutionOverlayPath": str(overlay_path_value) if overlay_path_value else None,
        "resolutionOverlaySha256": overlay_sha_value,
    }
    return plan, report, overlay, evidence


def _verify_completed_v9_api_repair_artifacts(
    orchestration: dict[str, Any], state: dict[str, Any]
) -> tuple[
    dict[str, Any],
    dict[str, Any],
    dict[str, Any] | None,
    dict[str, Any],
    dict[str, Any],
]:
    """Reopen one committed v9 result and rebuild its exact publish authority.

    The repair contract intentionally binds the *pre-repair* state/index/history
    projection.  Those mutable paths therefore are not reopened through their old
    SHA values here.  The committed index is instead authorized by the live state,
    while every repaired history is rebound by the result frame and subsequently
    replayed by ``bootstrap.validate_v9_api_repair_evidence`` against the bound
    action.
    """

    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    if state.get("phase") not in {
        "api-v9-repaired", "bound-plan-ready", "formal-publish-incomplete",
        "formal-published",
    }:
        raise OrchestrationError("completed v9 repair is not in a publishable phase")

    def state_file(
        path_key: str,
        sha_key: str,
        bytes_key: str,
        label: str,
    ) -> tuple[Path, dict[str, Any], str, int]:
        raw_path = state.get(path_key)
        if not raw_path:
            raise OrchestrationError(f"state has no {label} path")
        path = confined_stage_path(stage_root, Path(str(raw_path)), label)
        value, digest, byte_length = _stable_read_json_binding(
            path,
            label=label,
            root=stage_root,
            expected_sha256=_require_sha(
                str(state.get(sha_key) or ""), f"state {label} SHA-256"
            ),
            expected_bytes=int(state.get(bytes_key, -1)),
        )
        if not isinstance(value, dict):
            raise OrchestrationError(f"{label} is not a JSON object")
        return path, value, digest, byte_length

    plan_path, plan, plan_sha, plan_bytes = state_file(
        "v9RepairPlanPath", "v9RepairPlanSha256", "v9RepairPlanBytes",
        "v9 API repair plan",
    )
    authorization_path, authorization, authorization_sha, authorization_bytes = state_file(
        "v9RepairAuthorizationPath", "v9RepairAuthorizationSha256",
        "v9RepairAuthorizationBytes", "v9 API repair authorization",
    )
    result_path, result, result_sha, result_bytes = state_file(
        "v9ApiReportPath", "v9ApiReportSha256", "v9ApiReportBytes",
        "v9 API repair result",
    )
    contract = plan.get("contract")
    if (
        plan.get("schemaVersion") != V9_API_REPAIR_PLAN_SCHEMA
        or not isinstance(contract, dict)
        or plan.get("contractSha256") != sha256_json(contract)
    ):
        raise OrchestrationError("completed v9 repair plan contract drifted")
    _validate_v9_authorization_document(
        authorization,
        contract,
        repair_plan_path=plan_path,
        repair_plan_sha256=plan_sha,
        repair_plan_bytes=plan_bytes,
    )
    _discovery, source_evidence, business_evidence, graph_context = (
        _load_v9_graph_inputs(orchestration, contract)
    )
    bindings = contract["bindings"]
    source_binding = bindings["reviewedSourceOverrideEvidence"]
    business_binding = bindings["businessUnavailableEvidence"]
    superseded_binding = bindings["supersededV8"]["frozenV8IncompleteResult"]
    overlay_path_value = result.get("resolutionOverlayPath")
    overlay_sha_value = result.get("resolutionOverlaySha256")
    overlay_bytes_value = result.get("resolutionOverlayBytes")
    if (overlay_path_value is None) != (overlay_sha_value is None) or (
        overlay_path_value is None
    ) != (overlay_bytes_value is None):
        raise OrchestrationError("completed v9 overlay binding is partial")
    overlay: dict[str, Any] | None = None
    if overlay_path_value is not None:
        overlay_path = confined_stage_path(
            stage_root, Path(str(overlay_path_value)), "v9 repair resolution overlay"
        )
        overlay, actual_overlay_sha, actual_overlay_bytes = _stable_read_json_binding(
            overlay_path,
            label="v9 repair resolution overlay",
            root=stage_root,
            expected_sha256=str(overlay_sha_value),
            expected_bytes=int(overlay_bytes_value),
        )
        if (
            not isinstance(overlay, dict)
            or actual_overlay_sha != overlay_sha_value
            or actual_overlay_bytes != overlay_bytes_value
        ):
            raise OrchestrationError("completed v9 resolution overlay drifted")
    expected_result_bindings = _v9_result_binding_fields(
        contract,
        overlay_path=(Path(str(overlay_path_value)) if overlay_path_value else None),
        overlay_sha=(str(overlay_sha_value) if overlay_sha_value else None),
        overlay_bytes=(int(overlay_bytes_value) if overlay_bytes_value is not None else None),
    )
    result_frames = result.get("reports")
    if (
        result.get("schemaVersion") != V9_API_REPAIR_RESULT_SCHEMA
        or result.get("status") != "complete"
        or result.get("failure") is not None
        or result.get("historyIndexStateCommitted") is not True
        or result.get("repairPlanPath") != str(plan_path)
        or result.get("repairPlanSha256") != plan_sha
        or result.get("repairPlanBytes") != plan_bytes
        or result.get("repairAuthorizationPath") != str(authorization_path)
        or result.get("repairAuthorizationSha256") != authorization_sha
        or result.get("repairAuthorizationBytes") != authorization_bytes
        or result.get("contractSha256") != sha256_json(contract)
        or any(result.get(key) != value for key, value in expected_result_bindings.items())
        or not isinstance(result_frames, list)
    ):
        raise OrchestrationError("completed v9 API repair result authority drifted")
    frame_bases = [
        str(item.get("baseSymbol") or "").upper()
        for item in result_frames if isinstance(item, dict)
    ]
    if (
        len(frame_bases) != len(result_frames)
        or frame_bases != graph_context["readyBases"]
        or state.get("completedV9ApiBases") != graph_context["readyBases"]
    ):
        raise OrchestrationError("completed v9 API repair frame coverage drifted")
    stage_index_path = confined_stage_path(
        stage_root, Path(orchestration["staging"]["indexPath"]),
        "completed v9 stage index",
    )
    _stage_index, stage_index_sha, _stage_index_bytes = _stable_read_json_binding(
        stage_index_path,
        label="completed v9 stage index",
        root=stage_root,
        expected_sha256=str(state.get("lastStageIndexSha256") or ""),
    )
    if stage_index_sha != state.get("lastStageIndexSha256"):
        raise OrchestrationError("completed v9 stage index authority drifted")

    evidence = {
        "schemaVersion": bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_SCHEMA,
        "repairPlanPath": str(plan_path),
        "repairPlanSha256": plan_sha,
        "repairPlanBytes": plan_bytes,
        "repairAuthorizationPath": str(authorization_path),
        "repairAuthorizationSha256": authorization_sha,
        "repairAuthorizationBytes": authorization_bytes,
        "apiReportPath": str(result_path),
        "apiReportSha256": result_sha,
        "apiReportBytes": result_bytes,
        "resolutionOverlayPath": str(overlay_path_value) if overlay_path_value else None,
        "resolutionOverlaySha256": overlay_sha_value,
        "resolutionOverlayBytes": overlay_bytes_value,
        "sourceOverrideEvidencePath": source_binding["path"],
        "sourceOverrideEvidenceSha256": source_binding["sha256"],
        "sourceOverrideEvidenceBytes": source_binding["bytes"],
        "businessUnavailableEvidencePath": (
            business_binding["path"] if business_binding else None
        ),
        "businessUnavailableEvidenceSha256": (
            business_binding["sha256"] if business_binding else None
        ),
        "businessUnavailableEvidenceBytes": (
            business_binding["bytes"] if business_binding else None
        ),
        "supersededV8ResultPath": superseded_binding["path"],
        "supersededV8ResultSha256": superseded_binding["sha256"],
        "supersededV8ResultBytes": superseded_binding["bytes"],
        "contractSha256": sha256_json(contract),
        "sourceOverrideContractSha256": source_binding["overrideContractSha256"],
        "businessUnavailableContractSha256": (
            business_binding["policyContractSha256"] if business_binding else None
        ),
    }
    if tuple(evidence) != bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS:
        raise OrchestrationError("rebuilt v9 publish evidence key order drifted")
    return plan, result, overlay, evidence, graph_context


@_serialized_mutating_command
def finalize_bound_plan(
    orchestration_path: Path,
    state_path: Path,
    output_path: Path,
    *,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Validate continuous stage files and emit, but never publish, a bound plan."""
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if orchestration.get("blockedActions"):
        blocked = sorted(str(item.get("baseSymbol")) for item in orchestration["blockedActions"])
        raise OrchestrationError(
            f"cannot finalize a partial full-history plan; blocked actions remain: {blocked}"
        )
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    output_path = confined_stage_path(
        stage_root, output_path, "bound plan output"
    )
    has_v8_repair = bool(state.get("repairPlanPath"))
    has_v9_repair = bool(state.get("v9RepairPlanPath"))
    if has_v8_repair and has_v9_repair:
        raise OrchestrationError("stage cannot mix v8 and v9 repair authority")
    required_phase = (
        "api-v9-repaired" if has_v9_repair
        else "api-repaired" if has_v8_repair
        else "archives-applied"
    )
    if state.get("phase") != required_phase:
        raise OrchestrationError(f"stage is not ready to bind; required phase={required_phase}")
    repair_report: dict[str, Any] | None = None
    repair_evidence: dict[str, Any] | None = None
    v9_repair_report: dict[str, Any] | None = None
    v9_repair_evidence: dict[str, Any] | None = None
    v9_graph_context: dict[str, Any] | None = None
    if required_phase == "api-repaired":
        _repair_plan, repair_report, _overlay, repair_evidence = (
            _verify_completed_api_repair_artifacts(orchestration, state)
        )
    elif required_phase == "api-v9-repaired":
        (
            _v9_repair_plan,
            v9_repair_report,
            _v9_overlay,
            v9_repair_evidence,
            v9_graph_context,
        ) = _verify_completed_v9_api_repair_artifacts(orchestration, state)
    plan_path = Path(orchestration["bootstrapPlan"]["path"])
    plan, _discovery_sha, _discovery_bytes = _stable_read_json_binding(
        plan_path,
        label="finalize discovery plan",
        root=ROOT,
        expected_sha256=str(orchestration["bootstrapPlan"]["sha256"]),
    )
    stage_index_path = confined_stage_path(
        stage_root, Path(orchestration["staging"]["indexPath"]), "staging index"
    )
    stage_index, _stage_index_sha, _stage_index_bytes = _stable_read_json_binding(
        stage_index_path,
        label="finalize staging index",
        root=stage_root,
        expected_sha256=str(state["lastStageIndexSha256"]),
    )
    reports: list[dict[str, Any]] = []
    for action in plan["actions"]:
        if action.get("status") != "ready":
            continue
        base = str(action["baseSymbol"]).upper()
        frame = action["frameTemplate"]
        if v9_graph_context is not None:
            effective_segments = copy.deepcopy(
                v9_graph_context["effectiveSourceSegmentsByBase"][base]
            )
            action["sourceSegments"] = copy.deepcopy(effective_segments)
            frame["sourceSegments"] = copy.deepcopy(effective_segments)
        expected_start = bootstrap.parse_iso_ms(action["sourceSegments"][0]["start"])
        expected_end = bootstrap.parse_iso_ms(frame["requestedEnd"])
        if expected_start is None or expected_end is None:
            raise OrchestrationError(f"invalid final frame bounds: {base}")
        required_events = {
            value for raw in action.get("requiredEventMinutes", [])
            if (value := bootstrap.parse_iso_ms(raw)) is not None
        }
        stage_frame = stage_index["symbols"][base]["timeframes"][TIMEFRAME]
        path = confined_stage_path(
            stage_root,
            okx.history_path(base, stage_frame, stage_root),
            f"staging history for {base}",
        )
        active_repair_report = v9_repair_report or repair_report
        reviewed_gaps = [
            copy.deepcopy(item)
            for item in (active_repair_report or {}).get("reviewedDocumentedGaps", [])
            if str(item.get("baseSymbol")).upper() == base
        ]
        final_documented = [
            *copy.deepcopy(action.get("documentedSourceGaps", [])),
            *reviewed_gaps,
        ]
        stats = bootstrap.scan_staged_history(
            path,
            required_events,
            expected_start,
            expected_end,
            final_documented,
            reviewed_api_gaps=reviewed_gaps,
        )
        if repair_report is not None:
            coverage = stage_frame.get("coverageAudit")
            if (
                not isinstance(coverage, dict)
                or coverage.get("status") != "complete"
                or coverage.get("documentedSourceGaps") != final_documented
                or coverage.get("documentedGapContractSha256")
                != sha256_json(final_documented)
                or coverage.get("reviewedApiGapIds")
                != [item["id"] for item in reviewed_gaps]
                or coverage.get("repairPlanSha256")
                != repair_evidence["repairPlanSha256"]
                or coverage.get("repairAuthorizationSha256")
                != repair_evidence["repairAuthorizationSha256"]
                or coverage.get("resolutionOverlaySha256")
                != repair_evidence["resolutionOverlaySha256"]
                or coverage.get("contractSha256")
                != repair_report.get("contractSha256")
            ):
                raise OrchestrationError(
                    f"staged v8 coverage evidence drifted before finalize: {base}"
                )
        action["documentedSourceGaps"] = final_documented
        action["stagedHistoryFile"] = str(path.resolve())
        action["stagedHistorySha256"] = stats.sha256
        reports.append({
            "baseSymbol": base,
            "count": stats.count,
            "start": bootstrap.iso_ms(stats.first_time),
            "end": bootstrap.iso_ms(stats.last_time),
            "sha256": stats.sha256,
            "validatedEventMinutes": len(stats.required_events_seen),
        })
    if len(reports) != len(orchestration["readyBases"]):
        raise OrchestrationError("bound plan lost ready action coverage")
    if repair_evidence is not None:
        plan["apiRepairEvidence"] = repair_evidence
    if v9_repair_evidence is not None:
        plan["apiRepairV9Evidence"] = v9_repair_evidence
        try:
            replayed_v9_context = bootstrap.validate_v9_api_repair_evidence(plan)
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            raise OrchestrationError(
                f"finalized v9 publish evidence failed full replay: {error}"
            ) from error
        if (
            not isinstance(replayed_v9_context, dict)
            or replayed_v9_context.get("publishEvidence") != v9_repair_evidence
            or replayed_v9_context.get("effectiveSourceSegmentsByBase")
            != v9_graph_context.get("effectiveSourceSegmentsByBase")
        ):
            raise OrchestrationError("finalized v9 publish context differs from repair authority")
    write_json_atomic(output_path, plan)
    persisted_bound_plan, bound_sha, _bound_bytes = _stable_read_json_binding(
        output_path,
        label="persisted finalized bound plan",
        root=stage_root,
    )
    if persisted_bound_plan != plan:
        raise OrchestrationError("persisted bound plan serialization drifted")
    state.update({
        "updatedAt": utc_now(),
        "phase": "bound-plan-ready",
        "boundPlanPath": str(output_path.resolve()),
        "boundPlanSha256": bound_sha,
    })
    write_json_atomic(state_path, state)
    return {
        "status": "complete",
        "formalHistoryMutated": False,
        "boundPlanPath": str(output_path.resolve()),
        "boundPlanSha256": bound_sha,
        "readyFrames": len(reports),
        "reports": reports,
        "nextExplicitCommand": " ".join((
            "python validation/orchestrate_full_history_stage.py publish",
            f"--orchestration {json.dumps(str(orchestration_path.resolve()), ensure_ascii=False)}",
            f"--state {json.dumps(str(state_path.resolve()), ensure_ascii=False)}",
            f"--bound-plan {json.dumps(str(output_path.resolve()), ensure_ascii=False)}",
            f"--expected-bound-plan-sha256 {bound_sha}",
            f"--report {json.dumps(str((ROOT / 'validation' / 'reports' / FORMAL_APPLY_REPORT_NAME).resolve()), ensure_ascii=False)}",
        )),
    }


def _validate_bound_plan_for_publish(
    plan: Any,
    orchestration: dict[str, Any],
    stage_root: Path,
) -> None:
    if not isinstance(plan, dict) or plan.get("schemaVersion") != bootstrap.PLAN_SCHEMA:
        raise OrchestrationError("bound plan has an unsupported schema")
    actions = plan.get("actions")
    if not isinstance(actions, list) or not actions:
        raise OrchestrationError("bound plan has no actions")
    expected_bases = set(orchestration["readyBases"])
    actual_bases: set[str] = set()
    for action in actions:
        if not isinstance(action, dict) or action.get("status") != "ready":
            raise OrchestrationError("bound plan contains a non-ready/blocked action")
        base = str(action.get("baseSymbol") or "").upper()
        if not BASE_SYMBOL_PATTERN.fullmatch(base) or base in actual_bases:
            raise OrchestrationError(f"unsafe/duplicate bound-plan base: {base!r}")
        actual_bases.add(base)
        staged_value = action.get("stagedHistoryFile")
        staged_sha = _require_sha(
            str(action.get("stagedHistorySha256") or ""),
            f"staged history SHA-256 for {base}",
        )
        if not staged_value:
            raise OrchestrationError(f"bound plan has no staged history path for {base}")
        staged = confined_stage_path(
            stage_root, Path(str(staged_value)), f"bound staged history for {base}"
        )
        expected = confined_stage_path(
            stage_root,
            stage_root / "public" / "data" / "history" / base / "1m.json",
            f"canonical bound staged history for {base}",
        )
        if staged != expected or not staged.is_file() or sha256_file(staged) != staged_sha:
            raise OrchestrationError(f"bound staged history path/SHA drifted for {base}")
    if actual_bases != expected_bases:
        raise OrchestrationError(
            f"bound plan ready coverage drifted: missing={sorted(expected_bases-actual_bases)}, "
            f"extra={sorted(actual_bases-expected_bases)}"
        )


@contextmanager
def _verified_bootstrap_plan_reader(plan_path: Path, expected_sha256: str) -> Iterator[None]:
    """Make bootstrap.apply_plan parse the exact byte sequence authorized here."""
    expected = _require_sha(expected_sha256, "expected bound plan SHA-256")
    verified_path = plan_path.resolve()
    original = bootstrap.read_json

    def verified_read(path: Path) -> Any:
        candidate = Path(path).resolve()
        if candidate != verified_path:
            return original(path)
        raw = candidate.read_bytes()
        actual = hashlib.sha256(raw).hexdigest()
        if actual != expected:
            raise bootstrap.ApplyPlanError(
                f"bound plan SHA-256 mismatch at publisher read: expected {expected}, got {actual}"
            )
        return json.loads(raw)

    bootstrap.read_json = verified_read
    try:
        yield
    finally:
        bootstrap.read_json = original


def _canonical_formal_apply_report_path() -> Path:
    return _absolute_lexical(
        ROOT / "validation" / "reports" / FORMAL_APPLY_REPORT_NAME
    )


def _stable_completed_bootstrap_report(
    report_path: Path,
    returned_report: Any,
    expected_plan_sha256: str,
) -> tuple[str, int]:
    """Bind the exact committed report bytes returned by the formal publisher."""

    try:
        snapshot = bootstrap._stable_read_json(  # noqa: SLF001 - same closed toolchain
            report_path,
            ROOT,
            "orchestrator formal apply report",
        )
    except (OSError, ValueError, bootstrap.ApplyPlanError) as error:
        raise OrchestrationError("formal apply report is not a stable regular file") from error
    report = snapshot.value
    commit = report.get("publishCommit") if isinstance(report, dict) else None
    plan_binding = commit.get("plan") if isinstance(commit, dict) else None
    if (
        report != returned_report
        or report.get("schemaVersion") != bootstrap.APPLY_REPORT_SCHEMA
        or report.get("status") != "complete"
        or report.get("planSha256") != expected_plan_sha256
        or not isinstance(commit, dict)
        or commit.get("schemaVersion") != bootstrap.APPLY_PUBLISH_RECEIPT_SCHEMA
        or commit.get("status") != "committed"
        or not isinstance(plan_binding, dict)
        or plan_binding.get("sha256") != expected_plan_sha256
    ):
        raise OrchestrationError(
            "formal publisher result does not match its stable committed report bytes"
        )
    return snapshot.file.sha256, snapshot.file.byte_length


@_serialized_mutating_command
def publish_bound_plan(
    orchestration_path: Path,
    state_path: Path,
    bound_plan_path: Path,
    expected_bound_plan_sha256: str,
    report_path: Path,
    *,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Explicitly publish only an all-ready plan whose exact SHA is authorized."""
    expected = _require_sha(expected_bound_plan_sha256, "expected bound plan SHA-256")
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        allow_formal_publish_adoption=True,
        api_mutex_capability=_api_mutex_capability,
    )
    if orchestration.get("blockedActions"):
        raise OrchestrationError("formal publish is forbidden while blocked actions remain")
    if state.get("phase") not in {"bound-plan-ready", "formal-publish-incomplete"}:
        raise OrchestrationError("formal publish requires a finalized bound plan")
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "orchestration state")
    bound_plan_path = confined_stage_path(
        stage_root, bound_plan_path, "bound plan input"
    )
    if str(state.get("boundPlanPath")) != str(bound_plan_path):
        raise OrchestrationError("state does not authorize this bound plan path")
    if str(state.get("boundPlanSha256", "")).lower() != expected:
        raise OrchestrationError("state does not authorize this bound plan SHA-256")
    bound_plan, actual, _bound_bytes = _stable_read_json_binding(
        bound_plan_path,
        label="authorized bound publish plan",
        root=stage_root,
        expected_sha256=expected,
    )
    _validate_bound_plan_for_publish(bound_plan, orchestration, stage_root)
    if state.get("repairPlanPath") and state.get("v9RepairPlanPath"):
        raise OrchestrationError("formal publish cannot mix v8 and v9 repair authority")
    if state.get("repairPlanPath"):
        _repair_plan, _repair_report, _overlay, repair_evidence = (
            _verify_completed_api_repair_artifacts(orchestration, state)
        )
        if bound_plan.get("apiRepairEvidence") != repair_evidence:
            raise OrchestrationError("bound plan lost its API repair plan/result/overlay binding")
        if bound_plan.get("apiRepairV9Evidence") is not None:
            raise OrchestrationError("v8 formal publish contains unbound v9 repair evidence")
    elif state.get("v9RepairPlanPath"):
        (
            _v9_plan,
            _v9_result,
            _v9_overlay,
            v9_repair_evidence,
            v9_graph_context,
        ) = _verify_completed_v9_api_repair_artifacts(orchestration, state)
        if (
            bound_plan.get("apiRepairV9Evidence") != v9_repair_evidence
            or bound_plan.get("apiRepairEvidence") is not None
        ):
            raise OrchestrationError(
                "bound plan lost its exact v9 plan/result/overlay/source authority"
            )
        try:
            replayed_v9_context = bootstrap.validate_v9_api_repair_evidence(bound_plan)
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            raise OrchestrationError(
                f"v9 repair publish evidence failed final replay: {error}"
            ) from error
        if (
            not isinstance(replayed_v9_context, dict)
            or replayed_v9_context.get("publishEvidence") != v9_repair_evidence
            or replayed_v9_context.get("effectiveSourceSegmentsByBase")
            != v9_graph_context.get("effectiveSourceSegmentsByBase")
        ):
            raise OrchestrationError("v9 publish replay returned another authority graph")
    elif bound_plan.get("apiRepairEvidence") is not None:
        raise OrchestrationError("bound plan contains unbound API repair evidence")
    elif bound_plan.get("apiRepairV9Evidence") is not None:
        raise OrchestrationError("bound plan contains unbound v9 API repair evidence")
    canonical_report = _canonical_formal_apply_report_path()
    if _absolute_lexical(report_path) != canonical_report:
        raise OrchestrationError(
            "formal publish report must use the canonical receipt-bound path"
        )
    report_path = safe_auxiliary_output(canonical_report, ROOT)

    try:
        with _verified_bootstrap_plan_reader(bound_plan_path, expected):
            report = bootstrap.apply_plan(
                bound_plan_path,
                report_path,
                expected_plan_sha256=expected,
            )
    except BaseException:
        state.update({"phase": "formal-publish-incomplete", "updatedAt": utc_now()})
        write_json_atomic(state_path, state)
        raise
    if (
        report.get("status") != "complete"
        or int(report.get("appliedFrames", -1)) != len(orchestration["readyBases"])
    ):
        state.update({"phase": "formal-publish-incomplete", "updatedAt": utc_now()})
        write_json_atomic(state_path, state)
        raise OrchestrationError("formal publisher returned incomplete ready-frame coverage")
    report_sha256, report_bytes = _stable_completed_bootstrap_report(
        report_path,
        report,
        expected,
    )
    state.update({
        "phase": "formal-published",
        "updatedAt": utc_now(),
        "formalApplyReportPath": str(report_path.resolve()),
        "formalApplyReportSha256": report_sha256,
        "formalApplyReportBytes": report_bytes,
    })
    write_json_atomic(state_path, state)
    return {
        "status": "complete",
        "boundPlanSha256": expected,
        "formalApplyReportPath": str(report_path.resolve()),
        "formalApplyReportSha256": report_sha256,
        "formalApplyReportBytes": report_bytes,
        "appliedFrames": int(report["appliedFrames"]),
    }


def _default_stage_file(orchestration_path: Path, name: str) -> Path:
    return _absolute_lexical(orchestration_path).parent / name


def _v9_bound_evidence(
    path: Path,
    expected_sha256: str,
    *,
    label: str,
    expected_schema: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    lexical = _absolute_lexical(path)
    try:
        lexical.relative_to(_absolute_lexical(ROOT))
    except ValueError as error:
        raise OrchestrationError(f"{label} leaves the workspace evidence authority") from error
    value, digest, byte_length = _stable_read_json_binding(
        lexical,
        label=label,
        root=ROOT,
        expected_sha256=_require_sha(expected_sha256, f"{label} SHA-256"),
    )
    if not isinstance(value, dict) or value.get("schemaVersion") != expected_schema:
        raise OrchestrationError(f"{label} schema drifted")
    return value, {
        "path": str(lexical),
        "sha256": digest,
        "bytes": byte_length,
    }


def _build_v9_contract_current(
    orchestration: dict[str, Any],
    state: dict[str, Any],
    state_path: Path,
    stage_index: dict[str, Any],
    *,
    pre_plan_state_sha256: str,
    source_override_evidence: dict[str, Any],
    source_override_file: dict[str, Any],
    business_unavailable_evidence: dict[str, Any] | None,
    business_unavailable_file: dict[str, Any] | None,
) -> dict[str, Any]:
    fresh_projection = _build_api_repair_contract(
        orchestration,
        state,
        state_path,
        stage_index,
        pre_plan_state_sha256=pre_plan_state_sha256,
    )
    source_report = source_override_evidence.get("report")
    if not isinstance(source_report, dict):
        raise OrchestrationError("v9 source override envelope lost its semantic report")
    source_binding = {
        **copy.deepcopy(source_override_file),
        "schemaVersion": api_v9_contract.SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA,
        "reportSha256": str(source_override_evidence.get("reportSha256") or ""),
        "overrideContractSha256": str(
            source_report.get("overrideContractSha256") or ""
        ),
    }
    business_binding: dict[str, Any] | None = None
    if business_unavailable_evidence is not None:
        if business_unavailable_file is None:
            raise OrchestrationError("v9 business evidence file binding is missing")
        business_binding = {
            **copy.deepcopy(business_unavailable_file),
            "schemaVersion": api_v9_contract.BUSINESS_UNAVAILABLE_REPORT_SCHEMA,
            "policyContractSha256": str(
                business_unavailable_evidence.get("policyContractSha256") or ""
            ),
        }
    try:
        return api_v9_contract.build_v9_contract_from_v8_projection(
            fresh_projection,
            read_json(Path(orchestration["bootstrapPlan"]["path"])),
            orchestration,
            source_override_evidence,
            source_binding,
            business_unavailable_evidence=business_unavailable_evidence,
            business_unavailable_binding=business_binding,
        )
    except api_v9_contract.V9ContractGraphError as error:
        raise OrchestrationError(
            f"built v9 API repair graph failed semantic validation: {error}"
        ) from error


def _validate_v9_plan_document(
    plan: Any,
    *,
    discovery_plan: dict[str, Any],
    orchestration: dict[str, Any],
    source_override_evidence: dict[str, Any],
    business_unavailable_evidence: dict[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    if not isinstance(plan, dict) or set(plan) != {
        "schemaVersion", "generatedAt", "status", "contractSha256", "contract"
    }:
        raise OrchestrationError("v9 API repair plan fields are not exact")
    contract = plan.get("contract")
    if (
        plan.get("schemaVersion") != V9_API_REPAIR_PLAN_SCHEMA
        or plan.get("status") not in {"review-required", "reviewed-scope-only"}
        or not isinstance(contract, dict)
        or plan.get("contractSha256") != sha256_json(contract)
    ):
        raise OrchestrationError("v9 API repair plan contract binding drifted")
    try:
        context = api_v9_contract.validate_v9_contract_graph(
            contract,
            discovery_plan,
            orchestration,
            source_override_evidence,
            business_unavailable_evidence,
        )
    except api_v9_contract.V9ContractGraphError as error:
        raise OrchestrationError(f"invalid v9 API repair graph: {error}") from error
    return contract, context


@_serialized_mutating_command
def plan_api_repair_v9(
    orchestration_path: Path,
    state_path: Path,
    plan_path: Path,
    report_path: Path,
    source_override_evidence_path: Path,
    expected_source_override_evidence_sha256: str,
    *,
    business_unavailable_evidence_path: Path | None = None,
    expected_business_unavailable_evidence_sha256: str | None = None,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Offline-only construction of one new v9 plan; never resumes v8."""
    if (business_unavailable_evidence_path is None) != (
        expected_business_unavailable_evidence_sha256 is None
    ):
        raise OrchestrationError("v9 business evidence path/SHA must be supplied together")
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if state.get("phase") != "archives-applied":
        raise OrchestrationError(
            "v9 planning requires a fresh archives-applied stage; v8 state cannot be continued"
        )
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "v9 orchestration state")
    plan_path = confined_stage_path(stage_root, plan_path, "v9 API repair plan")
    report_path = confined_stage_path(stage_root, report_path, "v9 API plan report")
    if plan_path != confined_stage_path(
        stage_root, stage_root / V9_API_REPAIR_PLAN_NAME, "canonical v9 API repair plan"
    ):
        raise OrchestrationError("v9 repair plan must use its fixed canonical filename")
    if len({state_path, plan_path, report_path}) != 3:
        raise OrchestrationError("v9 plan/report/state paths must be distinct")
    source_evidence, source_file = _v9_bound_evidence(
        source_override_evidence_path,
        expected_source_override_evidence_sha256,
        label="v9 reviewed source override evidence",
        expected_schema=api_v9_contract.SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA,
    )
    business_evidence: dict[str, Any] | None = None
    business_file: dict[str, Any] | None = None
    if business_unavailable_evidence_path is not None:
        business_evidence, business_file = _v9_bound_evidence(
            business_unavailable_evidence_path,
            str(expected_business_unavailable_evidence_sha256),
            label="v9 reviewed business-unavailable evidence",
            expected_schema=api_v9_contract.BUSINESS_UNAVAILABLE_REPORT_SCHEMA,
        )
    persisted_state, state_sha, _state_bytes = _stable_read_json_binding(
        state_path, label="v9 planning state", root=stage_root
    )
    if persisted_state != state:
        raise OrchestrationError("v9 orchestration state changed before planning")
    _verify_archive_report_binding(orchestration, state)
    stage_index, _index_sha, _index_bytes = _stable_read_json_binding(
        Path(orchestration["staging"]["indexPath"]),
        label="v9 planning stage index",
        root=stage_root,
    )
    _validate_stage_history_bounds(orchestration, stage_index)
    contract = _build_v9_contract_current(
        orchestration,
        state,
        state_path,
        stage_index,
        pre_plan_state_sha256=state_sha,
        source_override_evidence=source_evidence,
        source_override_file=source_file,
        business_unavailable_evidence=business_evidence,
        business_unavailable_file=business_file,
    )
    _reverify_v9_external_evidence(contract, source_evidence, business_evidence)
    _reverify_repair_contract_files(orchestration, state, contract)
    if _stable_read_json_binding(
        state_path, label="v9 planning state recheck", root=stage_root
    )[1] != state_sha:
        raise OrchestrationError("v9 orchestration state changed while planning")
    plan = {
        "schemaVersion": V9_API_REPAIR_PLAN_SCHEMA,
        "generatedAt": utc_now(),
        "status": (
            "review-required" if contract["scope"]["reviewRequired"]
            else "reviewed-scope-only"
        ),
        "contractSha256": sha256_json(contract),
        "contract": contract,
    }
    write_json_atomic(plan_path, plan)
    persisted_plan, plan_sha, plan_bytes = _stable_read_json_binding(
        plan_path, label="persisted v9 API repair plan", root=stage_root
    )
    discovery, _disc_sha, _disc_bytes = _stable_read_json_binding(
        Path(orchestration["bootstrapPlan"]["path"]),
        label="v9 discovery plan replay",
        root=ROOT,
        expected_sha256=orchestration["bootstrapPlan"]["sha256"],
    )
    _validate_v9_plan_document(
        persisted_plan,
        discovery_plan=discovery,
        orchestration=orchestration,
        source_override_evidence=source_evidence,
        business_unavailable_evidence=business_evidence,
    )
    report = {
        "schemaVersion": V9_API_REPAIR_PLAN_REPORT_SCHEMA,
        "generatedAt": utc_now(),
        "status": plan["status"],
        "repairPlanPath": str(plan_path),
        "repairPlanSha256": plan_sha,
        "repairPlanBytes": plan_bytes,
        "contractSha256": plan["contractSha256"],
        "counts": copy.deepcopy(contract["counts"]),
        "scope": copy.deepcopy(contract["scope"]),
        "sourceOverrideEvidence": copy.deepcopy(
            contract["bindings"]["reviewedSourceOverrideEvidence"]
        ),
        "businessUnavailableEvidence": copy.deepcopy(
            contract["bindings"]["businessUnavailableEvidence"]
        ),
        "supersededV8": copy.deepcopy(contract["bindings"]["supersededV8"]),
        "networkUsed": False,
        "stageHistoryMutated": False,
    }
    write_json_atomic(report_path, report)
    persisted_report, report_sha, report_bytes = _stable_read_json_binding(
        report_path, label="persisted v9 API plan report", root=stage_root
    )
    if persisted_report != report:
        raise OrchestrationError("persisted v9 API plan report drifted")
    next_state = copy.deepcopy(state)
    next_state.update({
        "updatedAt": utc_now(),
        "phase": "repair-v9-planned",
        "v9RepairPlanPath": str(plan_path),
        "v9RepairPlanSha256": plan_sha,
        "v9RepairPlanBytes": plan_bytes,
        "v9RepairPlanReportPath": str(report_path),
        "v9RepairPlanReportSha256": report_sha,
        "v9RepairPlanReportBytes": report_bytes,
        "v9RepairAuthorizationPath": None,
        "v9RepairAuthorizationSha256": None,
        "v9ApiReportPath": None,
        "v9ApiReportSha256": None,
    })
    write_json_atomic(state_path, next_state)
    return report


@_serialized_mutating_command
def authorize_api_repair_v9(
    orchestration_path: Path,
    state_path: Path,
    repair_plan_path: Path,
    expected_repair_plan_sha256: str,
    expected_unreviewed_scope_sha256: str,
    expected_source_override_scope_sha256: str,
    expected_business_probe_scope_sha256: str,
    max_physical_requests: int,
    authorization_path: Path,
    *,
    reviewed_by: str,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Approve one exact v9 graph and its dynamic per-job attempt budget."""
    expected_plan = _require_sha(expected_repair_plan_sha256, "v9 plan SHA-256")
    expected_unreviewed = _require_sha(
        expected_unreviewed_scope_sha256, "v9 unreviewed scope SHA-256"
    )
    expected_overrides = _require_sha(
        expected_source_override_scope_sha256, "v9 override scope SHA-256"
    )
    expected_business = _require_sha(
        expected_business_probe_scope_sha256, "v9 business scope SHA-256"
    )
    if not reviewed_by.strip():
        raise OrchestrationError("v9 authorization requires a reviewer")
    orchestration, state = _load_runtime(
        orchestration_path,
        state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if state.get("phase") != "repair-v9-planned":
        raise OrchestrationError("v9 authorization requires phase repair-v9-planned")
    stage_root = Path(orchestration["staging"]["root"])
    state_path = confined_stage_path(stage_root, state_path, "v9 orchestration state")
    repair_plan_path = confined_stage_path(stage_root, repair_plan_path, "v9 repair plan")
    authorization_path = confined_stage_path(
        stage_root, authorization_path, "v9 repair authorization"
    )
    if repair_plan_path != confined_stage_path(
        stage_root, stage_root / V9_API_REPAIR_PLAN_NAME, "canonical v9 repair plan"
    ):
        raise OrchestrationError("v9 repair plan must use its fixed canonical filename")
    if authorization_path != confined_stage_path(
        stage_root,
        stage_root / V9_API_REPAIR_AUTHORIZATION_NAME,
        "canonical v9 repair authorization",
    ):
        raise OrchestrationError(
            "v9 repair authorization must use its fixed canonical filename"
        )
    if (
        state.get("v9RepairPlanPath") != str(repair_plan_path)
        or state.get("v9RepairPlanSha256") != expected_plan
    ):
        raise OrchestrationError("v9 state does not authorize this exact plan")
    plan, _sha, plan_bytes = _stable_read_json_binding(
        repair_plan_path,
        label="v9 authorized repair plan",
        root=stage_root,
        expected_sha256=expected_plan,
        expected_bytes=state.get("v9RepairPlanBytes"),
    )
    contract = plan.get("contract") if isinstance(plan, dict) else None
    if not isinstance(contract, dict) or plan.get("contractSha256") != sha256_json(contract):
        raise OrchestrationError("v9 authorized plan contract drifted")
    _load_v9_graph_inputs(orchestration, contract)
    scope = contract.get("scope")
    counts = contract.get("counts")
    if not isinstance(scope, dict) or not isinstance(counts, dict):
        raise OrchestrationError("v9 authorized plan scope/counts are malformed")
    if (
        scope.get("unreviewedScopeSha256") != expected_unreviewed
        or scope.get("sourceOverrideScopeSha256") != expected_overrides
        or scope.get("businessProbeScopeSha256") != expected_business
    ):
        raise OrchestrationError("v9 authorization scope digest mismatch")
    exact_budget = int(counts.get("physicalHttpAttemptUpperBound", -1))
    if type(max_physical_requests) is not int or max_physical_requests != exact_budget:
        raise OrchestrationError("v9 authorization requires the exact dynamic request budget")
    job_policy = [{
        "jobId": item["jobId"],
        "networkEligible": item["networkEligible"],
        "maximumAttempts": item["maximumAttempts"],
        "cacheStatus": item["cacheStatus"],
        "evidenceStatus": item["evidenceStatus"],
    } for item in contract.get("jobs", [])]
    authorization = {
        "schemaVersion": V9_API_REPAIR_AUTHORIZATION_SCHEMA,
        "generatedAt": utc_now(),
        "status": "approved",
        "reviewedBy": reviewed_by.strip(),
        "repairPlanPath": str(repair_plan_path),
        "repairPlanSha256": expected_plan,
        "repairPlanBytes": plan_bytes,
        "contractSha256": plan["contractSha256"],
        "approvedUnreviewedScopeSha256": expected_unreviewed,
        "approvedSourceOverrideScopeSha256": expected_overrides,
        "approvedBusinessProbeScopeSha256": expected_business,
        "approvedSourcePieceIds": [
            item["sourcePieceId"] for item in contract["sourcePieces"]
        ],
        "approvedJobPolicySha256": sha256_json(job_policy),
        "apiRequestJobs": int(counts["apiRequestJobs"]),
        "networkEligibleJobs": int(counts["networkEligibleJobs"]),
        "evidencePresentJobs": int(counts["evidencePresentJobs"]),
        "physicalHttpAttemptUpperBound": exact_budget,
    }
    write_json_atomic(authorization_path, authorization)
    persisted, authorization_sha, authorization_bytes = _stable_read_json_binding(
        authorization_path,
        label="persisted v9 repair authorization",
        root=stage_root,
    )
    if persisted != authorization:
        raise OrchestrationError("persisted v9 repair authorization drifted")
    next_state = copy.deepcopy(state)
    next_state.update({
        "updatedAt": utc_now(),
        "phase": "repair-v9-authorized",
        "v9RepairAuthorizationPath": str(authorization_path),
        "v9RepairAuthorizationSha256": authorization_sha,
        "v9RepairAuthorizationBytes": authorization_bytes,
    })
    write_json_atomic(state_path, next_state)
    return {
        "status": "approved",
        "repairPlanSha256": expected_plan,
        "authorizationPath": str(authorization_path),
        "authorizationSha256": authorization_sha,
        "networkEligibleJobs": authorization["networkEligibleJobs"],
        "evidencePresentJobs": authorization["evidencePresentJobs"],
        "physicalHttpAttemptUpperBound": exact_budget,
    }


def _v9_attempt_paths(
    stage_root: Path, job_id: str, attempt_number: int
) -> tuple[Path, Path]:
    if not re.fullmatch(r"[0-9a-f]{64}", job_id) or attempt_number < 1:
        raise OrchestrationError("v9 attempt path owner is malformed")
    ledger = confined_stage_path(
        stage_root,
        stage_root / V9_API_REPAIR_LEDGER_DIRECTORY_NAME / f"{job_id}.json",
        "v9 job ledger",
    )
    receipt = confined_stage_path(
        stage_root,
        stage_root / V9_API_REPAIR_RESPONSE_DIRECTORY_NAME / job_id
        / f"attempt-{attempt_number:02d}.json",
        "v9 raw attempt receipt",
    )
    return ledger, receipt


def execute_v9_offline_job(
    job: dict[str, Any],
    intent: dict[str, Any],
    stage_root: Path,
) -> dict[str, Any]:
    """Replay one plan-bound global-cache or reviewed-evidence job with zero I/O."""
    stage_root = safe_stage_root(stage_root, ROOT)
    if job.get("networkEligible") is not False or job.get("maximumAttempts") != 0:
        raise OrchestrationError("v9 offline executor refuses a network-eligible job")
    ledger_path, _unused = _v9_attempt_paths(stage_root, str(job["jobId"]), 1)
    if job.get("evidenceStatus") == "evidence-present":
        binding = job.get("evidenceArtifact")
        if not isinstance(binding, dict):
            raise OrchestrationError("v9 evidence-present job lost its raw binding")
        raw_path = _absolute_lexical(Path(str(binding["path"])))
        raw = _stable_opened_bytes(
            raw_path,
            label=f"v9 reviewed raw evidence {job['jobId']}",
            root=ROOT,
        )
        if (
            hashlib.sha256(raw).hexdigest() != binding.get("sha256")
            or len(raw) != binding.get("bytes")
        ):
            raise OrchestrationError("v9 reviewed raw evidence SHA/length drifted")
        capture_kind = "reviewed-evidence-replay"
    elif job.get("cacheStatus") == "present-valid":
        raw_path = _absolute_lexical(Path(str(job["cachePath"])))
        raw = _stable_opened_bytes(
            raw_path,
            label=f"v9 bound global cache {job['jobId']}",
            root=_absolute_lexical(builder.market.CACHE),
        )
        if (
            hashlib.sha256(raw).hexdigest() != job.get("cacheSha256")
            or len(raw) != job.get("cacheBytes")
        ):
            raise OrchestrationError("v9 bound global cache SHA/length drifted")
        capture_kind = "bound-cache-replay"
    else:
        raise OrchestrationError("v9 offline job has neither cache nor reviewed evidence")
    artifact = {
        "path": str(raw_path),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "bytes": len(raw),
        "bodySha256": hashlib.sha256(raw).hexdigest(),
        "bodyBytes": len(raw),
        "httpStatus": 200,
        "captureKind": capture_kind,
        "attemptNumber": 0,
    }
    report = _derive_v9_job_evidence(job, raw, artifact, 0)
    if ledger_path.exists():
        ledger = _stable_read_json_binding(
            ledger_path, label="existing v9 offline job ledger", root=stage_root
        )[0]
        _validate_v9_job_ledger(ledger, job, intent)
        if ledger.get("status") == "complete":
            if ledger.get("result") != report:
                raise OrchestrationError("completed v9 offline ledger result drifted")
            return copy.deepcopy(report)
        if ledger.get("status") != "pending" or ledger.get("attemptCount") != 0:
            raise OrchestrationError("v9 offline ledger has an impossible active state")
    else:
        ledger = _v9_new_job_ledger(job, intent)
    ledger["status"] = "complete"
    ledger["result"] = copy.deepcopy(report)
    write_json_atomic(ledger_path, ledger)
    persisted, _ledger_sha, _ledger_bytes = _stable_read_json_binding(
        ledger_path, label="persisted v9 offline job ledger", root=stage_root
    )
    if persisted != ledger:
        raise OrchestrationError("v9 offline job ledger serialization drifted")
    return report


def finalize_v9_ledger_manifest(
    contract: dict[str, Any],
    intent: dict[str, Any],
    stage_root: Path,
) -> tuple[dict[str, Any], Path, str, int]:
    """SHA-bind every durable per-job ledger after all jobs have terminated."""
    stage_root = safe_stage_root(stage_root, ROOT)
    rows: list[dict[str, Any]] = []
    attempts = 0
    for job in contract.get("jobs", []):
        ledger_path, _unused = _v9_attempt_paths(stage_root, str(job["jobId"]), 1)
        ledger, ledger_sha, ledger_bytes = _stable_read_json_binding(
            ledger_path, label=f"final v9 job ledger {job['jobId']}", root=stage_root
        )
        _validate_v9_job_ledger(ledger, job, intent)
        rows.append({
            "jobId": job["jobId"],
            "canonicalUrl": job["canonicalUrl"],
            "networkEligible": job["networkEligible"],
            "maximumAttempts": job["maximumAttempts"],
            "ledgerPath": str(ledger_path),
            "ledgerSha256": ledger_sha,
            "ledgerBytes": ledger_bytes,
            "status": ledger["status"],
            "attemptCount": ledger["attemptCount"],
        })
        attempts += int(ledger["attemptCount"])
    manifest = {
        "schemaVersion": V9_API_REPAIR_LEDGER_SCHEMA,
        "status": "complete" if all(item["status"] == "complete" for item in rows) else "incomplete",
        "executionId": intent["executionId"],
        "repairPlanSha256": intent["repairPlanSha256"],
        "repairAuthorizationSha256": intent["repairAuthorizationSha256"],
        "contractSha256": intent["contractSha256"],
        "physicalHttpAttemptUpperBound": contract["counts"]["physicalHttpAttemptUpperBound"],
        "physicalHttpAttemptsConsumed": attempts,
        "jobs": rows,
    }
    if attempts > int(manifest["physicalHttpAttemptUpperBound"]):
        raise OrchestrationError("v9 cumulative ledger attempts exceed the plan budget")
    path = confined_stage_path(
        stage_root,
        stage_root / V9_API_REPAIR_LEDGER_MANIFEST_NAME,
        "v9 final ledger manifest",
    )
    write_json_atomic(path, manifest)
    persisted, digest, byte_length = _stable_read_json_binding(
        path, label="persisted v9 final ledger manifest", root=stage_root
    )
    if persisted != manifest:
        raise OrchestrationError("v9 final ledger manifest serialization drifted")
    return manifest, path, digest, byte_length


def build_v9_execution_intent(
    contract: dict[str, Any],
    stage_root: Path,
    *,
    repair_plan_path: Path,
    repair_plan_sha256: str,
    repair_plan_bytes: int,
    repair_authorization_path: Path,
    repair_authorization_sha256: str,
    repair_authorization_bytes: int,
    authorized_state_sha256: str,
    authorized_state_bytes: int,
) -> dict[str, Any]:
    """Build the immutable authority that must exist before the first socket."""
    stage_root = safe_stage_root(stage_root, ROOT)
    ledger_directory = confined_stage_path(
        stage_root,
        stage_root / V9_API_REPAIR_LEDGER_DIRECTORY_NAME,
        "v9 ledger directory",
    )
    identities = []
    for job in contract.get("jobs", []):
        ledger_path, _unused = _v9_attempt_paths(stage_root, str(job["jobId"]), 1)
        identities.append({
            "jobId": job["jobId"],
            "canonicalUrl": job["canonicalUrl"],
            "ledgerPath": str(ledger_path),
            "networkEligible": job["networkEligible"],
            "maximumAttempts": job["maximumAttempts"],
            "evidenceStatus": job["evidenceStatus"],
            "cacheStatus": job["cacheStatus"],
        })
    authority = {
        key: copy.deepcopy(contract["bindings"][key])
        for key in (
            "orchestration", "state", "stageIndex", "archiveReport",
            "archiveCacheLock", "histories",
        )
    }
    job_policy = [{
        "jobId": item["jobId"],
        "networkEligible": item["networkEligible"],
        "maximumAttempts": item["maximumAttempts"],
        "cacheStatus": item["cacheStatus"],
        "evidenceStatus": item["evidenceStatus"],
    } for item in contract["jobs"]]
    execution_id = sha256_json({
        "repairPlanSha256": repair_plan_sha256,
        "repairAuthorizationSha256": repair_authorization_sha256,
        "authorizedStateSha256": authorized_state_sha256,
        "contractSha256": sha256_json(contract),
        "ledgerIdentitySha256": sha256_json(identities),
    })
    return {
        "schemaVersion": V9_API_REPAIR_EXECUTION_INTENT_SCHEMA,
        "status": "running-authority",
        "createdAt": utc_now(),
        "executionId": execution_id,
        "repairPlanPath": str(repair_plan_path),
        "repairPlanSha256": repair_plan_sha256,
        "repairPlanBytes": repair_plan_bytes,
        "repairAuthorizationPath": str(repair_authorization_path),
        "repairAuthorizationSha256": repair_authorization_sha256,
        "repairAuthorizationBytes": repair_authorization_bytes,
        "contractSha256": sha256_json(contract),
        "authorizedStateSha256": authorized_state_sha256,
        "authorizedStateBytes": authorized_state_bytes,
        "bindings": copy.deepcopy(contract["bindings"]),
        "jobsSha256": sha256_json(contract["jobs"]),
        "jobPolicySha256": sha256_json(job_policy),
        "networkEligibleJobs": contract["counts"]["networkEligibleJobs"],
        "evidencePresentJobs": contract["counts"]["evidencePresentJobs"],
        "physicalHttpAttemptUpperBound": contract["counts"]["physicalHttpAttemptUpperBound"],
        "ledgerDirectory": str(ledger_directory),
        "ledgerIdentitySha256": sha256_json(identities),
        "authoritySnapshot": authority,
    }


def _v9_new_job_ledger(
    job: dict[str, Any], intent: dict[str, Any]
) -> dict[str, Any]:
    return {
        "schemaVersion": V9_API_REPAIR_JOB_LEDGER_SCHEMA,
        "executionId": intent["executionId"],
        "repairPlanSha256": intent["repairPlanSha256"],
        "contractSha256": intent["contractSha256"],
        "jobId": job["jobId"],
        "canonicalUrl": job["canonicalUrl"],
        "networkEligible": job["networkEligible"],
        "maximumAttempts": job["maximumAttempts"],
        "attemptCount": 0,
        "status": "pending",
        "inFlightAttempt": None,
        "attemptArtifacts": [],
        "result": None,
    }


def _validate_v9_job_ledger(
    ledger: Any, job: dict[str, Any], intent: dict[str, Any]
) -> dict[str, Any]:
    expected_keys = {
        "schemaVersion", "executionId", "repairPlanSha256", "contractSha256",
        "jobId", "canonicalUrl", "networkEligible", "maximumAttempts",
        "attemptCount", "status", "inFlightAttempt", "attemptArtifacts", "result",
    }
    if not isinstance(ledger, dict) or set(ledger) != expected_keys:
        raise OrchestrationError("v9 job ledger fields are not exact")
    if (
        ledger.get("schemaVersion") != V9_API_REPAIR_JOB_LEDGER_SCHEMA
        or ledger.get("executionId") != intent.get("executionId")
        or ledger.get("repairPlanSha256") != intent.get("repairPlanSha256")
        or ledger.get("contractSha256") != intent.get("contractSha256")
        or ledger.get("jobId") != job.get("jobId")
        or ledger.get("canonicalUrl") != job.get("canonicalUrl")
        or ledger.get("networkEligible") is not job.get("networkEligible")
        or ledger.get("maximumAttempts") != job.get("maximumAttempts")
        or type(ledger.get("attemptCount")) is not int
        or not 0 <= int(ledger["attemptCount"]) <= int(job["maximumAttempts"])
        or ledger.get("status") not in {"pending", "requesting", "complete", "failed"}
        or not isinstance(ledger.get("attemptArtifacts"), list)
    ):
        raise OrchestrationError("v9 job ledger authority/budget drifted")
    artifacts = ledger["attemptArtifacts"]
    if len(artifacts) > int(ledger["attemptCount"]):
        raise OrchestrationError("v9 job ledger has more responses than attempts")
    return ledger


def _derive_v9_job_evidence(
    job: dict[str, Any],
    raw: bytes,
    raw_artifact: dict[str, Any],
    attempt_count: int,
) -> dict[str, Any]:
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise OrchestrationError(f"v9 raw API payload is not JSON: {job['jobId']}") from error
    source = str(job["source"])
    business_error: dict[str, Any] | None = None
    if source == "okx":
        if not isinstance(payload, dict):
            raise OrchestrationError("v9 OKX business envelope is malformed")
        code, message = str(payload.get("code")), str(payload.get("msg") or "")
        if code != "0":
            business_error = {"venue": "okx", "code": code, "message": message}
        envelope = {"status": "success", "venue": "okx", "code": code, "message": message}
    elif source in {"bybit", "bybit_spot"}:
        if not isinstance(payload, dict):
            raise OrchestrationError("v9 Bybit business envelope is malformed")
        code, message = str(payload.get("retCode")), str(payload.get("retMsg") or "")
        if payload.get("retCode") != 0:
            business_error = {"venue": source, "code": code, "message": message}
        envelope = {"status": "success", "venue": source, "code": code, "message": message}
    else:
        if isinstance(payload, dict):
            business_error = {
                "venue": source,
                "code": str(payload.get("code")),
                "message": str(payload.get("msg") or ""),
            }
        envelope = {
            "status": "success", "venue": source,
            "code": "list-payload", "message": "",
        }
    rows: list[dict[str, Any]] = []
    returned_minutes: list[int] = []
    parsed_count = 0
    clipped = 0
    if business_error is not None:
        classification = "business-error"
        envelope = business_error
    else:
        try:
            builder.market.validate_candle_payload_for_url(job["canonicalUrl"], payload)
            parsed = builder.market.parse_candles(source, payload)
        except (RuntimeError, TypeError, ValueError) as error:
            raise OrchestrationError(f"invalid v9 API payload: {job['jobId']}") from error
        parsed_count = len(parsed)
        previous: int | None = None
        for item in parsed:
            candle = builder.make_candle(source, item, float(job["priceFactor"]))
            if not isinstance(candle, dict):
                raise OrchestrationError(f"v9 API row normalization failed: {job['jobId']}")
            timestamp = int(candle["time"]) * 1000
            if previous is not None and timestamp <= previous:
                raise OrchestrationError(f"v9 API rows are not strictly ordered: {job['jobId']}")
            previous = timestamp
            if int(job["start"]) <= timestamp < int(job["endExclusive"]):
                rows.append(candle)
                returned_minutes.append(timestamp)
            else:
                clipped += 1
        if clipped:
            raise OrchestrationError(f"v9 API payload has out-of-range rows: {job['jobId']}")
        classification = "success" if parsed_count else "strict-empty"
    report = {
        "jobId": job["jobId"],
        "canonicalUrl": job["canonicalUrl"],
        "classification": classification,
        "ledgerAttemptCount": attempt_count,
        "parsedPayloadRows": parsed_count,
        "clippedRows": clipped,
        "returnedRows": len(rows),
        "returnedMinuteRanges": _compress_minute_ranges(returned_minutes),
        "normalizedRowsSha256": sha256_json(rows),
        "businessEnvelope": envelope,
        "rawArtifact": copy.deepcopy(raw_artifact),
    }
    try:
        api_v9_contract.validate_v9_job_artifact(job, report, raw)
    except api_v9_contract.V9ContractGraphError as error:
        raise OrchestrationError(f"v9 raw artifact classification failed: {error}") from error
    return report


def execute_v9_network_job(
    job: dict[str, Any],
    intent: dict[str, Any],
    stage_root: Path,
    transport: Any,
    *,
    authority_gate: Any | None = None,
) -> dict[str, Any]:
    """Durable one-job executor used by v9 repair and crash/replay tests.

    ``transport`` receives the canonical URL and returns ``(http_status,
    body_bytes)``.  The ledger consumes an attempt before the call; the complete
    status/body receipt is atomically persisted before any JSON/business parse.
    """
    stage_root = safe_stage_root(stage_root, ROOT)
    if job.get("networkEligible") is not True or int(job.get("maximumAttempts", 0)) <= 0:
        raise OrchestrationError("v9 network executor refuses cached/evidence-present jobs")
    ledger_path, _unused = _v9_attempt_paths(stage_root, str(job["jobId"]), 1)
    if ledger_path.exists():
        ledger = _stable_read_json_binding(
            ledger_path, label="v9 job ledger", root=stage_root
        )[0]
    else:
        ledger = _v9_new_job_ledger(job, intent)
        write_json_atomic(ledger_path, ledger)
    ledger = _validate_v9_job_ledger(ledger, job, intent)
    if ledger["status"] == "complete":
        result = ledger.get("result")
        if not isinstance(result, dict):
            raise OrchestrationError("completed v9 ledger lost its result")
        artifact_path = confined_stage_path(
            stage_root, Path(result["rawArtifact"]["path"]), "v9 completed raw receipt"
        )
        receipt, _sha, _bytes = _stable_read_json_binding(
            artifact_path,
            label="v9 completed raw attempt receipt",
            root=stage_root,
            expected_sha256=result["rawArtifact"]["sha256"],
            expected_bytes=result["rawArtifact"]["bytes"],
        )
        body = api_v9_contract.validate_v9_raw_attempt_receipt(
            job,
            receipt,
            execution_id=intent["executionId"],
            repair_plan_sha256=intent["repairPlanSha256"],
            contract_sha256=intent["contractSha256"],
        )
        api_v9_contract.validate_v9_job_artifact(job, result, body)
        return copy.deepcopy(result)

    # A hard kill may leave the final authorized attempt in-flight after its
    # raw receipt was durably written.  Replaying that exact attempt consumes
    # no new budget, so it must remain reachable even when attemptCount == max.
    while (
        isinstance(ledger.get("inFlightAttempt"), dict)
        or int(ledger["attemptCount"]) < int(job["maximumAttempts"])
    ):
        in_flight = ledger.get("inFlightAttempt")
        receipt_path: Path | None = None
        attempt_number: int
        if isinstance(in_flight, dict):
            attempt_number = int(in_flight.get("attemptNumber", -1))
            _ledger_again, receipt_path = _v9_attempt_paths(
                stage_root, str(job["jobId"]), attempt_number
            )
            if in_flight.get("receiptPath") != str(receipt_path):
                raise OrchestrationError("v9 in-flight receipt path drifted")
        else:
            attempt_number = int(ledger["attemptCount"]) + 1
            _ledger_again, receipt_path = _v9_attempt_paths(
                stage_root, str(job["jobId"]), attempt_number
            )
            ledger["attemptCount"] = attempt_number
            ledger["status"] = "requesting"
            ledger["inFlightAttempt"] = {
                "attemptNumber": attempt_number,
                "receiptPath": str(receipt_path),
            }
            write_json_atomic(ledger_path, ledger)

        if receipt_path.is_file():
            receipt, receipt_sha, receipt_bytes = _stable_read_json_binding(
                receipt_path,
                label="v9 orphan/replay raw attempt receipt",
                root=stage_root,
            )
            body = api_v9_contract.validate_v9_raw_attempt_receipt(
                job,
                receipt,
                execution_id=intent["executionId"],
                repair_plan_sha256=intent["repairPlanSha256"],
                contract_sha256=intent["contractSha256"],
            )
        else:
            # The ledger has durably consumed this attempt, but no socket has
            # opened yet.  Reopen the complete fixed-path plan/auth/state/intent
            # authority at the narrowest possible network boundary.
            if authority_gate is not None:
                authority_gate()
            try:
                http_status, body = transport(str(job["canonicalUrl"]))
            except OSError:
                ledger["inFlightAttempt"] = None
                ledger["status"] = "pending"
                write_json_atomic(ledger_path, ledger)
                continue
            if type(http_status) is not int or not isinstance(body, bytes):
                raise OrchestrationError("v9 transport did not return status/body bytes")
            receipt = {
                "schemaVersion": V9_API_REPAIR_RAW_ATTEMPT_RECEIPT_SCHEMA,
                "executionId": intent["executionId"],
                "repairPlanSha256": intent["repairPlanSha256"],
                "contractSha256": intent["contractSha256"],
                "jobId": job["jobId"],
                "canonicalUrl": job["canonicalUrl"],
                "attemptNumber": attempt_number,
                "httpStatus": http_status,
                "bodyBase64": base64.b64encode(body).decode("ascii"),
                "bodySha256": hashlib.sha256(body).hexdigest(),
                "bodyBytes": len(body),
                "capturedAt": utc_now(),
            }
            write_json_atomic(receipt_path, receipt)
            # This stable-open is the durability boundary.  No envelope parser
            # runs before the exact status/body receipt is on disk.
            persisted, receipt_sha, receipt_bytes = _stable_read_json_binding(
                receipt_path,
                label="persisted v9 raw attempt receipt",
                root=stage_root,
            )
            if persisted != receipt:
                raise OrchestrationError("v9 raw attempt receipt serialization drifted")
            body = api_v9_contract.validate_v9_raw_attempt_receipt(
                job,
                persisted,
                execution_id=intent["executionId"],
                repair_plan_sha256=intent["repairPlanSha256"],
                contract_sha256=intent["contractSha256"],
            )
        raw_artifact = {
            "path": str(receipt_path),
            "sha256": receipt_sha,
            "bytes": receipt_bytes,
            "bodySha256": hashlib.sha256(body).hexdigest(),
            "bodyBytes": len(body),
            "httpStatus": int(receipt["httpStatus"]),
            "captureKind": "network-attempt",
            "attemptNumber": attempt_number,
        }
        result = _derive_v9_job_evidence(
            job, body, raw_artifact, int(ledger["attemptCount"])
        )
        ledger["attemptArtifacts"].append({
            "attemptNumber": attempt_number,
            "path": str(receipt_path),
            "sha256": receipt_sha,
            "bytes": receipt_bytes,
            "bodySha256": raw_artifact["bodySha256"],
            "bodyBytes": raw_artifact["bodyBytes"],
            "httpStatus": raw_artifact["httpStatus"],
        })
        ledger["inFlightAttempt"] = None
        ledger["status"] = "complete"
        ledger["result"] = copy.deepcopy(result)
        write_json_atomic(ledger_path, ledger)
        return result
    ledger["status"] = "failed"
    ledger["inFlightAttempt"] = None
    write_json_atomic(ledger_path, ledger)
    raise OrchestrationError(f"v9 job exhausted its exact attempt budget: {job['jobId']}")


def _v9_http_transport(url: str) -> tuple[int, bytes]:
    """Perform one physical request without parsing or touching global cache."""
    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": "BitLanglangValidation/1.0",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(
            request, timeout=builder.market.REQUEST_TIMEOUT_SECONDS
        ) as response:
            return int(response.status), response.read()
    except urllib.error.HTTPError as error:
        # HTTP failures are still immutable venue evidence.  Persist their body
        # before deciding whether the result is retryable/business-invalid.
        return int(error.code), error.read()
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as error:
        raise OSError(f"v9 transport failed: {url}: {error}") from error


def _v9_external_binding_bytes(
    binding: dict[str, Any], *, label: str, root: Path
) -> bytes:
    path = _absolute_lexical(Path(str(binding.get("path") or "")))
    raw = _stable_opened_bytes(path, label=label, root=root)
    if (
        hashlib.sha256(raw).hexdigest() != str(binding.get("sha256") or "").lower()
        or len(raw) != binding.get("bytes")
    ):
        raise OrchestrationError(f"{label} SHA/length drifted")
    return raw


def _reverify_v9_external_evidence(
    contract: dict[str, Any],
    source_evidence: dict[str, Any],
    business_evidence: dict[str, Any] | None,
) -> None:
    """Stable-open every raw/receipt/lineage artifact named by reviewed evidence."""
    source_report = source_evidence.get("report")
    if not isinstance(source_report, dict):
        raise OrchestrationError("v9 reviewed source evidence lost its semantic report")
    artifacts = source_report.get("artifacts")
    if not isinstance(artifacts, list):
        raise OrchestrationError("v9 reviewed source evidence artifacts are malformed")
    for item in artifacts:
        if not isinstance(item, dict):
            raise OrchestrationError("v9 reviewed source evidence artifact is malformed")
        for prefix, label in (("raw", "raw"), ("receipt", "receipt")):
            path_key = f"{prefix}Path"
            sha_key = f"{prefix}Sha256"
            bytes_key = f"{prefix}Bytes"
            if path_key not in item:
                raise OrchestrationError("v9 reviewed source evidence artifact binding is partial")
            binding = {
                "path": item[path_key],
                "sha256": item[sha_key],
                "bytes": item[bytes_key],
            }
            _v9_external_binding_bytes(
                binding,
                label=f"v9 source override {label} artifact {item.get('artifactId')}",
                root=ROOT,
            )
    source_bindings = source_report.get("bindings")
    if not isinstance(source_bindings, dict):
        raise OrchestrationError("v9 source override lineage bindings are malformed")
    for key in ("frozenV8Plan", "frozenV8IncompleteResult"):
        binding = source_bindings.get(key)
        if not isinstance(binding, dict):
            raise OrchestrationError(f"v9 source override lost {key}")
        _v9_external_binding_bytes(binding, label=f"v9 {key}", root=ROOT)
    source_binding = contract.get("bindings", {}).get(
        "reviewedSourceOverrideEvidence"
    )
    manifest_binding = source_report.get("manifest")
    if not isinstance(source_binding, dict) or not isinstance(manifest_binding, dict):
        raise OrchestrationError("v9 source override replay authority is malformed")
    source_path = _absolute_lexical(Path(str(source_binding.get("path") or "")))
    if source_path != source_path.parent / "report.json":
        raise OrchestrationError("v9 source override report path is non-canonical")
    try:
        replayed = v9_override_builder.command_verify(argparse.Namespace(
            manifest=Path(str(manifest_binding.get("path") or "")),
            evidence_root=source_path.parent,
        ))
    except (OSError, RuntimeError, TypeError, ValueError) as error:
        raise OrchestrationError(
            f"v9 source override raw/bundle replay failed: {error}"
        ) from error
    if (
        not isinstance(replayed, dict)
        or replayed.get("reportSha256")
        != source_evidence.get("reportSha256")
        or replayed.get("overrideContractSha256")
        != source_report.get("overrideContractSha256")
    ):
        raise OrchestrationError("v9 source override replay returned another contract")
    if business_evidence is not None:
        values = business_evidence.get("candidateExhaustion")
        if not isinstance(values, list):
            raise OrchestrationError("v9 business candidate evidence is malformed")
        for gap in values:
            for candidate in gap.get("candidates", []):
                artifact = candidate.get("responseArtifact")
                if not isinstance(artifact, dict):
                    raise OrchestrationError("v9 business candidate artifact is malformed")
                raw = _v9_external_binding_bytes(
                    artifact,
                    label=f"v9 business candidate {candidate.get('canonicalUrl')}",
                    root=ROOT,
                )
                try:
                    api_v9_contract.validate_v9_business_candidate_artifact(candidate, raw)
                except api_v9_contract.V9ContractGraphError as error:
                    raise OrchestrationError(
                        f"v9 business candidate raw replay failed: {error}"
                    ) from error


def _load_v9_graph_inputs(
    orchestration: dict[str, Any], contract: dict[str, Any]
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None, dict[str, Any]]:
    bindings = contract.get("bindings")
    if not isinstance(bindings, dict):
        raise OrchestrationError("v9 contract bindings are malformed")
    discovery, _sha, _bytes = _stable_read_json_binding(
        Path(orchestration["bootstrapPlan"]["path"]),
        label="v9 bound discovery plan",
        root=ROOT,
        expected_sha256=orchestration["bootstrapPlan"]["sha256"],
    )
    source_binding = bindings.get("reviewedSourceOverrideEvidence")
    if not isinstance(source_binding, dict):
        raise OrchestrationError("v9 contract lost reviewed source evidence binding")
    source_evidence, _source_sha, _source_bytes = _stable_read_json_binding(
        Path(str(source_binding["path"])),
        label="v9 reviewed source override evidence",
        root=ROOT,
        expected_sha256=str(source_binding["sha256"]),
        expected_bytes=int(source_binding["bytes"]),
    )
    business_binding = bindings.get("businessUnavailableEvidence")
    business_evidence: dict[str, Any] | None = None
    if business_binding is not None:
        if not isinstance(business_binding, dict):
            raise OrchestrationError("v9 business-unavailable binding is malformed")
        business_evidence, _business_sha, _business_bytes = _stable_read_json_binding(
            Path(str(business_binding["path"])),
            label="v9 reviewed business-unavailable evidence",
            root=ROOT,
            expected_sha256=str(business_binding["sha256"]),
            expected_bytes=int(business_binding["bytes"]),
        )
    try:
        context = api_v9_contract.validate_v9_contract_graph(
            contract,
            discovery,
            orchestration,
            source_evidence,
            business_evidence,
        )
    except api_v9_contract.V9ContractGraphError as error:
        raise OrchestrationError(f"v9 contract graph replay failed: {error}") from error
    _reverify_v9_external_evidence(contract, source_evidence, business_evidence)
    return discovery, source_evidence, business_evidence, context


def _validate_v9_authorization_document(
    authorization: Any,
    contract: dict[str, Any],
    *,
    repair_plan_path: Path,
    repair_plan_sha256: str,
    repair_plan_bytes: int,
) -> None:
    expected_keys = {
        "schemaVersion", "generatedAt", "status", "reviewedBy",
        "repairPlanPath", "repairPlanSha256", "repairPlanBytes", "contractSha256",
        "approvedUnreviewedScopeSha256", "approvedSourceOverrideScopeSha256",
        "approvedBusinessProbeScopeSha256", "approvedSourcePieceIds",
        "approvedJobPolicySha256", "apiRequestJobs", "networkEligibleJobs",
        "evidencePresentJobs", "physicalHttpAttemptUpperBound",
    }
    scope = contract["scope"]
    counts = contract["counts"]
    job_policy = [{
        "jobId": item["jobId"],
        "networkEligible": item["networkEligible"],
        "maximumAttempts": item["maximumAttempts"],
        "cacheStatus": item["cacheStatus"],
        "evidenceStatus": item["evidenceStatus"],
    } for item in contract["jobs"]]
    if (
        not isinstance(authorization, dict)
        or set(authorization) != expected_keys
        or authorization.get("schemaVersion") != V9_API_REPAIR_AUTHORIZATION_SCHEMA
        or authorization.get("status") != "approved"
        or not str(authorization.get("reviewedBy") or "").strip()
        or authorization.get("repairPlanPath") != str(repair_plan_path)
        or authorization.get("repairPlanSha256") != repair_plan_sha256
        or authorization.get("repairPlanBytes") != repair_plan_bytes
        or authorization.get("contractSha256") != sha256_json(contract)
        or authorization.get("approvedUnreviewedScopeSha256")
        != scope["unreviewedScopeSha256"]
        or authorization.get("approvedSourceOverrideScopeSha256")
        != scope["sourceOverrideScopeSha256"]
        or authorization.get("approvedBusinessProbeScopeSha256")
        != scope["businessProbeScopeSha256"]
        or authorization.get("approvedSourcePieceIds")
        != [item["sourcePieceId"] for item in contract["sourcePieces"]]
        or authorization.get("approvedJobPolicySha256") != sha256_json(job_policy)
        or authorization.get("apiRequestJobs") != counts["apiRequestJobs"]
        or authorization.get("networkEligibleJobs") != counts["networkEligibleJobs"]
        or authorization.get("evidencePresentJobs") != counts["evidencePresentJobs"]
        or authorization.get("physicalHttpAttemptUpperBound")
        != counts["physicalHttpAttemptUpperBound"]
    ):
        raise OrchestrationError("v9 repair authorization is not an exact plan projection")


def _validate_v9_execution_intent(
    intent: Any,
    contract: dict[str, Any],
    *,
    stage_root: Path,
    plan_path: Path,
    plan_sha: str,
    plan_bytes: int,
    authorization_path: Path,
    authorization_sha: str,
    authorization_bytes: int,
) -> None:
    expected_keys = {
        "schemaVersion", "status", "createdAt", "executionId",
        "repairPlanPath", "repairPlanSha256", "repairPlanBytes",
        "repairAuthorizationPath", "repairAuthorizationSha256",
        "repairAuthorizationBytes", "contractSha256", "authorizedStateSha256",
        "authorizedStateBytes", "bindings", "jobsSha256", "jobPolicySha256",
        "networkEligibleJobs", "evidencePresentJobs",
        "physicalHttpAttemptUpperBound", "ledgerDirectory",
        "ledgerIdentitySha256", "authoritySnapshot",
    }
    identities = []
    for job in contract["jobs"]:
        ledger_path, _unused = _v9_attempt_paths(stage_root, job["jobId"], 1)
        identities.append({
            "jobId": job["jobId"], "canonicalUrl": job["canonicalUrl"],
            "ledgerPath": str(ledger_path),
            "networkEligible": job["networkEligible"],
            "maximumAttempts": job["maximumAttempts"],
            "evidenceStatus": job["evidenceStatus"],
            "cacheStatus": job["cacheStatus"],
        })
    policy = [{
        "jobId": item["jobId"], "networkEligible": item["networkEligible"],
        "maximumAttempts": item["maximumAttempts"],
        "cacheStatus": item["cacheStatus"], "evidenceStatus": item["evidenceStatus"],
    } for item in contract["jobs"]]
    authority = {
        key: copy.deepcopy(contract["bindings"][key])
        for key in (
            "orchestration", "state", "stageIndex", "archiveReport",
            "archiveCacheLock", "histories",
        )
    }
    expected_execution_id = sha256_json({
        "repairPlanSha256": plan_sha,
        "repairAuthorizationSha256": authorization_sha,
        "authorizedStateSha256": intent.get("authorizedStateSha256")
        if isinstance(intent, dict) else None,
        "contractSha256": sha256_json(contract),
        "ledgerIdentitySha256": sha256_json(identities),
    })
    if (
        not isinstance(intent, dict)
        or set(intent) != expected_keys
        or intent.get("schemaVersion") != V9_API_REPAIR_EXECUTION_INTENT_SCHEMA
        or intent.get("status") != "running-authority"
        or not re.fullmatch(r"[0-9a-f]{64}", str(intent.get("authorizedStateSha256") or ""))
        or type(intent.get("authorizedStateBytes")) is not int
        or int(intent["authorizedStateBytes"]) <= 0
        or intent.get("executionId") != expected_execution_id
        or intent.get("repairPlanPath") != str(plan_path)
        or intent.get("repairPlanSha256") != plan_sha
        or intent.get("repairPlanBytes") != plan_bytes
        or intent.get("repairAuthorizationPath") != str(authorization_path)
        or intent.get("repairAuthorizationSha256") != authorization_sha
        or intent.get("repairAuthorizationBytes") != authorization_bytes
        or intent.get("contractSha256") != sha256_json(contract)
        or intent.get("bindings") != contract["bindings"]
        or intent.get("jobsSha256") != sha256_json(contract["jobs"])
        or intent.get("jobPolicySha256") != sha256_json(policy)
        or intent.get("networkEligibleJobs") != contract["counts"]["networkEligibleJobs"]
        or intent.get("evidencePresentJobs") != contract["counts"]["evidencePresentJobs"]
        or intent.get("physicalHttpAttemptUpperBound")
        != contract["counts"]["physicalHttpAttemptUpperBound"]
        or intent.get("ledgerDirectory")
        != str(stage_root / V9_API_REPAIR_LEDGER_DIRECTORY_NAME)
        or intent.get("ledgerIdentitySha256") != sha256_json(identities)
        or intent.get("authoritySnapshot") != authority
    ):
        raise OrchestrationError("v9 execution intent authority drifted")


def _stable_open_v9_repair_authority(
    orchestration: dict[str, Any],
    state_path: Path,
    *,
    repair_plan_path: Path,
    expected_repair_plan_sha256: str,
    max_physical_requests: int,
    allow_network: bool,
    require_intent: bool,
    api_mutex_capability: _ApiMutexCapability | None,
    expected_state: dict[str, Any] | None = None,
    expected_snapshot: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Reopen the complete v9 execution authority from fixed stage paths.

    This is the only plan/authorization/intent gate used by the v9 executor.
    Its returned snapshot includes full documents and stable file identities;
    callers compare that snapshot before intent publication, immediately before
    every physical socket, after requests, and immediately before commit.
    """

    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    _require_api_mutex_capability(api_mutex_capability, stage_root)
    canonical_state_path = confined_stage_path(
        stage_root, stage_root / STATE_NAME, "canonical v9 orchestration state"
    )
    supplied_state_path = confined_stage_path(
        stage_root, state_path, "v9 orchestration state authority"
    )
    if supplied_state_path != canonical_state_path:
        raise OrchestrationError("v9 execution state must use its fixed canonical filename")
    canonical_plan_path = confined_stage_path(
        stage_root, stage_root / V9_API_REPAIR_PLAN_NAME, "canonical v9 repair plan"
    )
    supplied_plan_path = confined_stage_path(
        stage_root, repair_plan_path, "v9 repair plan authority"
    )
    if supplied_plan_path != canonical_plan_path:
        raise OrchestrationError("v9 execution plan must use its fixed canonical filename")
    canonical_authorization_path = confined_stage_path(
        stage_root,
        stage_root / V9_API_REPAIR_AUTHORIZATION_NAME,
        "canonical v9 repair authorization",
    )

    state, state_sha, state_bytes, state_identity = (
        _stable_read_json_authority_binding(
            canonical_state_path,
            label="v9 execution state authority",
            root=stage_root,
        )
    )
    if not isinstance(state, dict) or state.get("schemaVersion") != STATE_SCHEMA:
        raise OrchestrationError("v9 execution state schema drifted")
    if expected_state is not None and state != expected_state:
        raise OrchestrationError("v9 execution state document changed across authority gate")
    expected_phase = "repair-v9-running" if require_intent else "repair-v9-authorized"
    if state.get("phase") != expected_phase:
        raise OrchestrationError(
            f"v9 execution authority requires phase {expected_phase}"
        )

    expected_plan_sha = _require_sha(
        expected_repair_plan_sha256, "v9 repair plan SHA-256"
    )
    if (
        state.get("v9RepairPlanPath") != str(canonical_plan_path)
        or state.get("v9RepairPlanSha256") != expected_plan_sha
        or type(state.get("v9RepairPlanBytes")) is not int
        or int(state["v9RepairPlanBytes"]) <= 0
    ):
        raise OrchestrationError("v9 state plan path/SHA/bytes authority drifted")
    plan, plan_sha, plan_bytes, plan_identity = _stable_read_json_authority_binding(
        canonical_plan_path,
        label="v9 repair plan authority",
        root=stage_root,
        expected_sha256=expected_plan_sha,
        expected_bytes=int(state["v9RepairPlanBytes"]),
    )
    if not isinstance(plan, dict) or set(plan) != {
        "schemaVersion", "generatedAt", "status", "contractSha256", "contract"
    }:
        raise OrchestrationError("v9 repair plan authority fields are not exact")
    contract = plan.get("contract")
    if (
        plan.get("schemaVersion") != V9_API_REPAIR_PLAN_SCHEMA
        or plan.get("status") not in {"review-required", "reviewed-scope-only"}
        or not isinstance(contract, dict)
        or plan.get("contractSha256") != sha256_json(contract)
    ):
        raise OrchestrationError("v9 repair plan authority contract drifted")
    scope = contract.get("scope")
    counts = contract.get("counts")
    jobs = contract.get("jobs")
    if not isinstance(scope, dict) or not isinstance(counts, dict) or not isinstance(jobs, list):
        raise OrchestrationError("v9 repair plan authority scope/counts/jobs are malformed")
    exact_budget = counts.get("physicalHttpAttemptUpperBound")
    if (
        type(exact_budget) is not int
        or type(max_physical_requests) is not int
        or max_physical_requests != exact_budget
    ):
        raise OrchestrationError("v9 execution authority budget drifted")
    if type(counts.get("networkEligibleJobs")) is not int:
        raise OrchestrationError("v9 execution authority network count is malformed")
    if int(counts["networkEligibleJobs"]) and not allow_network:
        raise OrchestrationError("v9 network-eligible plan requires --allow-network")

    if (
        state.get("v9RepairAuthorizationPath") != str(canonical_authorization_path)
        or not isinstance(state.get("v9RepairAuthorizationSha256"), str)
        or type(state.get("v9RepairAuthorizationBytes")) is not int
        or int(state["v9RepairAuthorizationBytes"]) <= 0
    ):
        raise OrchestrationError("v9 state authorization path/SHA/bytes authority drifted")
    authorization, authorization_sha, authorization_bytes, authorization_identity = (
        _stable_read_json_authority_binding(
            canonical_authorization_path,
            label="v9 repair authorization authority",
            root=stage_root,
            expected_sha256=str(state["v9RepairAuthorizationSha256"]),
            expected_bytes=int(state["v9RepairAuthorizationBytes"]),
        )
    )
    _validate_v9_authorization_document(
        authorization,
        contract,
        repair_plan_path=canonical_plan_path,
        repair_plan_sha256=plan_sha,
        repair_plan_bytes=plan_bytes,
    )

    def bound_file(
        path: Path,
        document: Any,
        digest: str,
        byte_length: int,
        identity: tuple[int, int, int, int, int],
    ) -> dict[str, Any]:
        return {
            "path": str(path),
            "sha256": digest,
            "bytes": byte_length,
            "identity": identity,
            "document": copy.deepcopy(document),
        }

    intent_binding: dict[str, Any] | None = None
    if require_intent:
        canonical_intent_path = confined_stage_path(
            stage_root,
            stage_root / V9_API_REPAIR_EXECUTION_INTENT_NAME,
            "canonical v9 execution intent",
        )
        if (
            state.get("v9RepairExecutionIntentPath") != str(canonical_intent_path)
            or not isinstance(state.get("v9RepairExecutionIntentSha256"), str)
            or type(state.get("v9RepairExecutionIntentBytes")) is not int
            or int(state["v9RepairExecutionIntentBytes"]) <= 0
        ):
            raise OrchestrationError("v9 state intent path/SHA/bytes authority drifted")
        intent, intent_sha, intent_bytes, intent_identity = (
            _stable_read_json_authority_binding(
                canonical_intent_path,
                label="v9 execution intent authority",
                root=stage_root,
                expected_sha256=str(state["v9RepairExecutionIntentSha256"]),
                expected_bytes=int(state["v9RepairExecutionIntentBytes"]),
            )
        )
        _validate_v9_execution_intent(
            intent,
            contract,
            stage_root=stage_root,
            plan_path=canonical_plan_path,
            plan_sha=plan_sha,
            plan_bytes=plan_bytes,
            authorization_path=canonical_authorization_path,
            authorization_sha=authorization_sha,
            authorization_bytes=authorization_bytes,
        )
        if state.get("v9RepairExecutionId") != intent.get("executionId"):
            raise OrchestrationError("v9 state execution ID authority drifted")
        intent_binding = bound_file(
            canonical_intent_path,
            intent,
            intent_sha,
            intent_bytes,
            intent_identity,
        )

    snapshot = {
        "schemaVersion": "v9-repair-execution-authority-snapshot-v1",
        "state": bound_file(
            canonical_state_path, state, state_sha, state_bytes, state_identity
        ),
        "plan": bound_file(
            canonical_plan_path, plan, plan_sha, plan_bytes, plan_identity
        ),
        "authorization": bound_file(
            canonical_authorization_path,
            authorization,
            authorization_sha,
            authorization_bytes,
            authorization_identity,
        ),
        "intent": intent_binding,
        "contractSha256": sha256_json(contract),
        "scopeSha256": sha256_json(scope),
        "countsSha256": sha256_json(counts),
        "physicalHttpAttemptUpperBound": exact_budget,
    }
    if expected_snapshot is not None:
        for key in (
            "plan", "authorization", "contractSha256", "scopeSha256",
            "countsSha256", "physicalHttpAttemptUpperBound",
        ):
            if snapshot[key] != expected_snapshot.get(key):
                raise OrchestrationError(
                    f"v9 execution authority changed across gate: {key}"
                )
        prior_intent = expected_snapshot.get("intent")
        if prior_intent is not None:
            if snapshot["state"] != expected_snapshot.get("state"):
                raise OrchestrationError(
                    "v9 execution state path/SHA/bytes/identity changed across gate"
                )
            if snapshot["intent"] != prior_intent:
                raise OrchestrationError(
                    "v9 execution intent path/SHA/bytes/identity changed across gate"
                )
        elif intent_binding is not None:
            authorized_state = expected_snapshot.get("state")
            if not isinstance(authorized_state, dict) or (
                intent_binding["document"].get("authorizedStateSha256")
                != authorized_state.get("sha256")
                or intent_binding["document"].get("authorizedStateBytes")
                != authorized_state.get("bytes")
            ):
                raise OrchestrationError(
                    "v9 execution intent is not bound to the gated authorized state"
                )
    return snapshot


def _validate_v9_transaction_journal(
    journal_path: Path,
    orchestration: dict[str, Any],
    state_path: Path,
    stage_index_path: Path,
    *,
    api_mutex_capability: _ApiMutexCapability | None,
) -> dict[str, Any]:
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    _require_api_mutex_capability(api_mutex_capability, stage_root)
    expected_journal = confined_stage_path(
        stage_root, stage_root / V9_API_REPAIR_JOURNAL_NAME,
        "v9 API repair transaction journal",
    )
    if confined_stage_path(stage_root, journal_path, "v9 transaction journal") != expected_journal:
        raise OrchestrationError("v9 transaction journal path is not canonical")
    journal, _journal_sha, _journal_bytes = _stable_read_json_binding(
        expected_journal, label="v9 API repair transaction journal", root=stage_root
    )
    expected_top = {
        "schemaVersion", "version", "status", "repairPlanSha256",
        "repairAuthorizationSha256", "contractSha256", "executionId",
        "stateBeforeSha256", "stateAfterSha256", "historyBases", "files",
    }
    if (
        not isinstance(journal, dict)
        or set(journal) != expected_top
        or journal.get("schemaVersion") != V9_API_REPAIR_TRANSACTION_SCHEMA
        or journal.get("version") != 1
        or journal.get("status") not in {
            "prepared", "rolled-back-cleanup", "committed-cleanup"
        }
        or not re.fullmatch(r"[0-9a-f]{64}", str(journal.get("repairPlanSha256") or ""))
        or not re.fullmatch(r"[0-9a-f]{64}", str(journal.get("repairAuthorizationSha256") or ""))
        or not re.fullmatch(r"[0-9a-f]{64}", str(journal.get("contractSha256") or ""))
        or not re.fullmatch(r"[0-9a-f]{64}", str(journal.get("executionId") or ""))
        or not isinstance(journal.get("historyBases"), list)
        or journal["historyBases"] != sorted(set(journal["historyBases"]))
        or not set(journal["historyBases"]).issubset(set(orchestration["readyBases"]))
        or not isinstance(journal.get("files"), list)
    ):
        raise OrchestrationError("v9 API repair transaction journal is malformed")
    state_path = confined_stage_path(stage_root, state_path, "v9 orchestration state")
    stage_index_path = confined_stage_path(stage_root, stage_index_path, "v9 stage index")
    report_path = confined_stage_path(
        stage_root, stage_root / V9_API_REPORT_NAME, "v9 API repair result"
    )
    history_root = confined_stage_path(
        stage_root, stage_root / "public" / "data" / "history",
        "v9 stage history root",
    )
    required = {state_path, stage_index_path, report_path}
    required.update(
        confined_stage_path(
            stage_root, history_root / base / "1m.json", f"v9 history {base}"
        )
        for base in journal["historyBases"]
    )
    entries = journal["files"]
    entry_keys = {
        "destination", "staged", "backup", "existed",
        "destinationSha256Before", "destinationBytesBefore",
        "stagedSha256", "stagedBytes", "backupSha256", "backupBytes",
    }
    destinations: set[Path] = set()
    for item in entries:
        if not isinstance(item, dict) or set(item) != entry_keys:
            raise OrchestrationError("v9 transaction entry fields are not exact")
        destination = confined_stage_path(
            stage_root, Path(str(item["destination"])), "v9 transaction destination"
        )
        staged = confined_stage_path(
            stage_root, Path(str(item["staged"])), "v9 transaction staged file"
        )
        backup = (
            confined_stage_path(
                stage_root, Path(str(item["backup"])), "v9 transaction backup"
            )
            if item.get("backup") else None
        )
        existed = item.get("existed")
        if (
            destination in destinations
            or staged.parent != destination.parent
            or not staged.name.startswith(f".{destination.name}.")
            or type(existed) is not bool
            or bool(existed) != (backup is not None)
            or not re.fullmatch(r"[0-9a-f]{64}", str(item.get("stagedSha256") or ""))
            or type(item.get("stagedBytes")) is not int
            or int(item["stagedBytes"]) < 0
        ):
            raise OrchestrationError("v9 transaction entry path/shape is unsafe")
        if existed:
            if (
                not re.fullmatch(r"[0-9a-f]{64}", str(item.get("destinationSha256Before") or ""))
                or type(item.get("destinationBytesBefore")) is not int
                or item.get("backupSha256") != item.get("destinationSha256Before")
                or item.get("backupBytes") != item.get("destinationBytesBefore")
                or backup is None
                or backup.parent != destination.parent
                or not backup.name.startswith(f".{destination.name}.")
                or not backup.name.endswith(".rollback")
            ):
                raise OrchestrationError("v9 transaction rollback authority is malformed")
        elif any(item.get(key) is not None for key in (
            "destinationSha256Before", "destinationBytesBefore", "backupSha256",
            "backupBytes",
        )):
            raise OrchestrationError("new v9 transaction destination has forged prior bytes")
        destinations.add(destination)
    if destinations != required:
        raise OrchestrationError("v9 transaction destination set is not exact")
    state_entry = next(item for item in entries if Path(item["destination"]) == state_path)
    if (
        state_entry.get("destinationSha256Before") != journal.get("stateBeforeSha256")
        or state_entry.get("stagedSha256") != journal.get("stateAfterSha256")
    ):
        raise OrchestrationError("v9 transaction state authority drifted")
    return journal


def _recover_v9_api_repair_transaction(
    journal_path: Path,
    orchestration: dict[str, Any],
    state_path: Path,
    stage_index_path: Path,
    *,
    api_mutex_capability: _ApiMutexCapability | None,
) -> None:
    if not journal_path.is_file():
        return
    journal = _validate_v9_transaction_journal(
        journal_path, orchestration, state_path, stage_index_path,
        api_mutex_capability=api_mutex_capability,
    )
    entries = journal["files"]
    if journal["status"] == "prepared":
        # Validate the complete rollback authority before mutating the first
        # destination.  A forged/corrupt later backup must never leave an
        # earlier destination restored from an otherwise valid backup.
        for item in entries:
            if not item["existed"]:
                continue
            backup = Path(item["backup"])
            digest, byte_length = _stable_hash_binding(
                backup,
                label="v9 transaction rollback backup",
                root=Path(orchestration["staging"]["root"]),
            )
            if digest != item["backupSha256"] or byte_length != item["backupBytes"]:
                raise OrchestrationError("v9 transaction rollback backup drifted")
        for item in entries:
            combined._restore(
                Path(item["destination"]),
                Path(item["backup"]) if item["backup"] else None,
                bool(item["existed"]),
            )
        for item in entries:
            destination = Path(item["destination"])
            if item["existed"]:
                digest, byte_length = _stable_hash_binding(
                    destination,
                    label="v9 rolled-back destination",
                    root=Path(orchestration["staging"]["root"]),
                )
                if (
                    digest != item["destinationSha256Before"]
                    or byte_length != item["destinationBytesBefore"]
                ):
                    raise OrchestrationError("v9 transaction rollback verification failed")
            elif destination.exists():
                raise OrchestrationError("v9 rollback failed to remove new destination")
        journal = copy.deepcopy(journal)
        journal["status"] = "rolled-back-cleanup"
        write_json_atomic(journal_path, journal)
    if journal["status"] == "committed-cleanup":
        for item in entries:
            digest, byte_length = _stable_hash_binding(
                Path(item["destination"]),
                label="v9 committed cleanup destination",
                root=Path(orchestration["staging"]["root"]),
            )
            if digest != item["stagedSha256"] or byte_length != item["stagedBytes"]:
                raise OrchestrationError("v9 committed transaction destination drifted")
    elif journal["status"] == "rolled-back-cleanup":
        for item in entries:
            destination = Path(item["destination"])
            if item["existed"]:
                digest, byte_length = _stable_hash_binding(
                    destination,
                    label="v9 rolled-back cleanup destination",
                    root=Path(orchestration["staging"]["root"]),
                )
                if (
                    digest != item["destinationSha256Before"]
                    or byte_length != item["destinationBytesBefore"]
                ):
                    raise OrchestrationError("v9 rolled-back transaction destination drifted")
            elif destination.exists():
                raise OrchestrationError("v9 rolled-back new destination reappeared")
    # Cleanup is deliberately repeatable.  The authority journal changes state
    # before any backup is deleted, so a second hard kill cannot demand a
    # backup that the first cleanup pass already consumed.
    for item in entries:
        if item["backup"]:
            Path(item["backup"]).unlink(missing_ok=True)
        Path(item["staged"]).unlink(missing_ok=True)
    journal_path.unlink(missing_ok=True)


def _commit_v9_api_repair_transaction(
    orchestration: dict[str, Any],
    state_path: Path,
    stage_index_path: Path,
    staged_files: list[tuple[Path, Path]],
    *,
    plan_sha: str,
    authorization_sha: str,
    contract_sha: str,
    execution_id: str,
    api_mutex_capability: _ApiMutexCapability | None,
) -> None:
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    _require_api_mutex_capability(api_mutex_capability, stage_root)
    journal_path = confined_stage_path(
        stage_root, stage_root / V9_API_REPAIR_JOURNAL_NAME,
        "v9 API repair transaction journal",
    )
    if journal_path.exists():
        raise OrchestrationError("pending v9 transaction must be recovered before commit")
    entries: list[dict[str, Any]] = []
    backups: list[Path] = []
    try:
        for destination, staged in staged_files:
            destination = confined_stage_path(
                stage_root, destination, "v9 transaction destination"
            )
            staged = confined_stage_path(stage_root, staged, "v9 transaction staged file")
            backup, existed = combined._copy_backup(destination)
            if backup is not None:
                backups.append(backup)
            staged_sha, staged_bytes = _stable_hash_binding(
                staged, label="v9 transaction staged input", root=stage_root
            )
            if existed:
                before_sha, before_bytes = _stable_hash_binding(
                    destination, label="v9 transaction original", root=stage_root
                )
                backup_sha, backup_bytes = _stable_hash_binding(
                    backup, label="v9 transaction rollback backup", root=stage_root
                )
            else:
                before_sha = before_bytes = backup_sha = backup_bytes = None
            entries.append({
                "destination": str(destination), "staged": str(staged),
                "backup": str(backup) if backup else None, "existed": existed,
                "destinationSha256Before": before_sha,
                "destinationBytesBefore": before_bytes,
                "stagedSha256": staged_sha, "stagedBytes": staged_bytes,
                "backupSha256": backup_sha, "backupBytes": backup_bytes,
            })
        state_entry = next(
            item for item in entries if Path(item["destination"]) == state_path
        )
        history_root = stage_index_path.parent
        history_bases = sorted(
            Path(item["destination"]).parent.name for item in entries
            if Path(item["destination"]).parent.parent == history_root
            and Path(item["destination"]).name == "1m.json"
        )
        journal = {
            "schemaVersion": V9_API_REPAIR_TRANSACTION_SCHEMA,
            "version": 1, "status": "prepared",
            "repairPlanSha256": plan_sha,
            "repairAuthorizationSha256": authorization_sha,
            "contractSha256": contract_sha,
            "executionId": execution_id,
            "stateBeforeSha256": state_entry["destinationSha256Before"],
            "stateAfterSha256": state_entry["stagedSha256"],
            "historyBases": history_bases,
            "files": entries,
        }
        write_json_atomic(journal_path, journal)
        _validate_v9_transaction_journal(
            journal_path, orchestration, state_path, stage_index_path,
            api_mutex_capability=api_mutex_capability,
        )
        try:
            for destination, staged in staged_files:
                os.replace(staged, destination)
            for item in entries:
                digest, byte_length = _stable_hash_binding(
                    Path(item["destination"]),
                    label="v9 transaction committed destination",
                    root=stage_root,
                )
                if digest != item["stagedSha256"] or byte_length != item["stagedBytes"]:
                    raise OrchestrationError("v9 transaction replacement verification failed")
            journal["status"] = "committed-cleanup"
            write_json_atomic(journal_path, journal)
        except BaseException:
            try:
                if read_json(journal_path).get("status") == "prepared":
                    _recover_v9_api_repair_transaction(
                        journal_path, orchestration, state_path, stage_index_path,
                        api_mutex_capability=api_mutex_capability,
                    )
            except BaseException:
                pass
            raise
        try:
            _recover_v9_api_repair_transaction(
                journal_path, orchestration, state_path, stage_index_path,
                api_mutex_capability=api_mutex_capability,
            )
        except BaseException:
            pass
    except BaseException:
        if not journal_path.exists():
            for backup in backups:
                backup.unlink(missing_ok=True)
            for _destination, staged in staged_files:
                staged.unlink(missing_ok=True)
        raise


def _v9_raw_body_for_job_report(
    job: dict[str, Any],
    report: dict[str, Any],
    intent: dict[str, Any],
    stage_root: Path,
) -> bytes:
    artifact = report.get("rawArtifact")
    if not isinstance(artifact, dict):
        raise OrchestrationError("v9 job result lost raw artifact binding")
    capture = artifact.get("captureKind")
    path = Path(str(artifact.get("path") or ""))
    if capture == "network-attempt":
        receipt, _sha, _bytes = _stable_read_json_binding(
            confined_stage_path(stage_root, path, "v9 network attempt receipt"),
            label="v9 network attempt receipt replay",
            root=stage_root,
            expected_sha256=str(artifact["sha256"]),
            expected_bytes=int(artifact["bytes"]),
        )
        try:
            return api_v9_contract.validate_v9_raw_attempt_receipt(
                job,
                receipt,
                execution_id=intent["executionId"],
                repair_plan_sha256=intent["repairPlanSha256"],
                contract_sha256=intent["contractSha256"],
            )
        except api_v9_contract.V9ContractGraphError as error:
            raise OrchestrationError(f"v9 raw receipt replay failed: {error}") from error
    if capture == "reviewed-evidence-replay":
        root = ROOT
    elif capture == "bound-cache-replay":
        root = _absolute_lexical(builder.market.CACHE)
    else:
        raise OrchestrationError("v9 job result capture kind is unsupported")
    return _v9_external_binding_bytes(
        {
            "path": str(path),
            "sha256": artifact.get("bodySha256"),
            "bytes": artifact.get("bodyBytes"),
        },
        label=f"v9 offline raw job {job['jobId']}",
        root=root,
    )


def _v9_rows_from_raw_job(job: dict[str, Any], raw: bytes) -> list[dict[str, Any]]:
    if job.get("evidenceOnly"):
        return []
    try:
        payload = json.loads(raw.decode("utf-8"))
        builder.market.validate_candle_payload_for_url(job["canonicalUrl"], payload)
        parsed = builder.market.parse_candles(job["source"], payload)
    except (UnicodeError, json.JSONDecodeError, RuntimeError, TypeError, ValueError) as error:
        raise OrchestrationError(f"v9 job raw replay cannot build rows: {job['jobId']}") from error
    rows: list[dict[str, Any]] = []
    previous: int | None = None
    for item in parsed:
        candle = builder.make_candle(job["source"], item, float(job["priceFactor"]))
        if not isinstance(candle, dict):
            raise OrchestrationError(f"v9 job row normalization failed: {job['jobId']}")
        bootstrap.validate_normalized_candle(candle)
        timestamp = int(candle["time"]) * 1000
        if previous is not None and timestamp <= previous:
            raise OrchestrationError(f"v9 job rows are not strictly ordered: {job['jobId']}")
        previous = timestamp
        if not int(job["start"]) <= timestamp < int(job["endExclusive"]):
            raise OrchestrationError(f"v9 job rows escape their exact range: {job['jobId']}")
        rows.append(candle)
    return rows


def _persist_or_resume_v9_intent(
    orchestration: dict[str, Any],
    state: dict[str, Any],
    state_path: Path,
    contract: dict[str, Any],
    *,
    plan_path: Path,
    plan_sha: str,
    plan_bytes: int,
    authorization_path: Path,
    authorization_sha: str,
    authorization_bytes: int,
) -> tuple[dict[str, Any], dict[str, Any], str, int]:
    stage_root = Path(orchestration["staging"]["root"])
    intent_path = confined_stage_path(
        stage_root, stage_root / V9_API_REPAIR_EXECUTION_INTENT_NAME,
        "v9 execution intent",
    )
    if state.get("phase") == "repair-v9-authorized":
        authorized, state_sha, state_bytes = _stable_read_json_binding(
            state_path, label="v9 authorized state", root=stage_root
        )
        if authorized != state:
            raise OrchestrationError("v9 authorized state changed before intent")
        expected = build_v9_execution_intent(
            contract,
            stage_root,
            repair_plan_path=plan_path,
            repair_plan_sha256=plan_sha,
            repair_plan_bytes=plan_bytes,
            repair_authorization_path=authorization_path,
            repair_authorization_sha256=authorization_sha,
            repair_authorization_bytes=authorization_bytes,
            authorized_state_sha256=state_sha,
            authorized_state_bytes=state_bytes,
        )
        if intent_path.exists():
            existing, _sha, _bytes = _stable_read_json_binding(
                intent_path, label="existing v9 execution intent", root=stage_root
            )
            # createdAt is part of the persisted evidence but not permission.
            if {k: v for k, v in existing.items() if k != "createdAt"} != {
                k: v for k, v in expected.items() if k != "createdAt"
            }:
                raise OrchestrationError("existing v9 execution intent conflicts")
            intent = existing
        else:
            intent = expected
            write_json_atomic(intent_path, intent)
        intent, intent_sha, intent_bytes = _stable_read_json_binding(
            intent_path, label="persisted v9 execution intent", root=stage_root
        )
        _validate_v9_execution_intent(
            intent, contract, stage_root=stage_root,
            plan_path=plan_path, plan_sha=plan_sha, plan_bytes=plan_bytes,
            authorization_path=authorization_path,
            authorization_sha=authorization_sha,
            authorization_bytes=authorization_bytes,
        )
        next_state = copy.deepcopy(state)
        next_state.update({
            "updatedAt": utc_now(), "phase": "repair-v9-running",
            "v9RepairExecutionIntentPath": str(intent_path),
            "v9RepairExecutionIntentSha256": intent_sha,
            "v9RepairExecutionIntentBytes": intent_bytes,
            "v9RepairExecutionId": intent["executionId"],
        })
        write_json_atomic(state_path, next_state)
        return next_state, intent, intent_sha, intent_bytes
    if state.get("phase") != "repair-v9-running":
        raise OrchestrationError("v9 intent resume requires authorized/running state")
    if state.get("v9RepairExecutionIntentPath") != str(intent_path):
        raise OrchestrationError("v9 running state points at another intent")
    intent, intent_sha, intent_bytes = _stable_read_json_binding(
        intent_path,
        label="resumed v9 execution intent",
        root=stage_root,
        expected_sha256=str(state.get("v9RepairExecutionIntentSha256") or ""),
        expected_bytes=int(state.get("v9RepairExecutionIntentBytes", -1)),
    )
    _validate_v9_execution_intent(
        intent, contract, stage_root=stage_root,
        plan_path=plan_path, plan_sha=plan_sha, plan_bytes=plan_bytes,
        authorization_path=authorization_path,
        authorization_sha=authorization_sha,
        authorization_bytes=authorization_bytes,
    )
    if state.get("v9RepairExecutionId") != intent.get("executionId"):
        raise OrchestrationError("v9 running state execution ID drifted")
    return state, intent, intent_sha, intent_bytes


def _v9_freeze_result(
    stage_root: Path, payload: dict[str, Any]
) -> tuple[Path, str, int]:
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    path = confined_stage_path(
        stage_root,
        stage_root / V9_API_REPAIR_EVIDENCE_DIRECTORY_NAME
        / f"prior-result-{digest}.json",
        "v9 frozen prior result",
    )
    if path.exists():
        existing = _stable_opened_bytes(
            path, label="existing v9 frozen prior result", root=stage_root
        )
        if existing != raw:
            raise OrchestrationError("v9 frozen prior result artifact conflicts")
    else:
        _write_bytes_atomic(path, raw)
    if _stable_opened_bytes(
        path, label="persisted v9 frozen prior result", root=stage_root
    ) != raw:
        raise OrchestrationError("v9 frozen prior result persistence drifted")
    return path, digest, len(raw)


def _load_v9_resolution_overlay(
    stage_root: Path,
    overlay_path: Path | None,
    expected_overlay_sha: str | None,
    *,
    plan_sha: str,
    authorization_sha: str,
) -> tuple[dict[str, Any] | None, Path | None, str | None, int | None, dict[str, Any] | None]:
    if (overlay_path is None) != (expected_overlay_sha is None):
        raise OrchestrationError("v9 resolution overlay path/SHA must be supplied together")
    if overlay_path is None:
        return None, None, None, None, None
    path = confined_stage_path(stage_root, overlay_path, "v9 resolution overlay")
    expected = _require_sha(str(expected_overlay_sha), "v9 resolution overlay SHA-256")
    overlay, digest, byte_length = _stable_read_json_binding(
        path, label="v9 resolution overlay", root=stage_root,
        expected_sha256=expected,
    )
    if (
        not isinstance(overlay, dict)
        or overlay.get("schemaVersion") != V9_API_REPAIR_RESOLUTION_SCHEMA
        or overlay.get("repairPlanSha256") != plan_sha
        or overlay.get("repairAuthorizationSha256") != authorization_sha
    ):
        raise OrchestrationError("v9 resolution overlay authority drifted")
    prior_path = confined_stage_path(
        stage_root, Path(str(overlay.get("priorIncompleteResultPath") or "")),
        "v9 frozen prior incomplete result",
    )
    prior, prior_sha, prior_bytes = _stable_read_json_binding(
        prior_path,
        label="v9 frozen prior incomplete result",
        root=stage_root,
        expected_sha256=str(overlay.get("priorIncompleteResultSha256") or ""),
        expected_bytes=int(overlay.get("priorIncompleteResultBytes", -1)),
    )
    if (
        prior.get("schemaVersion") != V9_API_REPAIR_RESULT_SCHEMA
        or prior.get("status") != "incomplete"
        or prior.get("historyIndexStateCommitted") is not False
        or prior.get("repairPlanSha256") != plan_sha
        or prior.get("repairAuthorizationSha256") != authorization_sha
        or prior_sha != overlay.get("priorIncompleteResultSha256")
        or prior_bytes != overlay.get("priorIncompleteResultBytes")
    ):
        raise OrchestrationError("v9 overlay prior-result binding is not frozen incomplete evidence")
    return overlay, path, digest, byte_length, prior


def _new_v9_private_history_copy(
    original: Path, *, expected_sha: str, expected_bytes: int
) -> Path:
    descriptor, name = __import__("tempfile").mkstemp(
        dir=original.parent, prefix=f".{original.name}.", suffix=".v9-repair.tmp"
    )
    os.close(descriptor)
    staged = Path(name)
    try:
        shutil.copyfile(original, staged)
        original_sha, original_bytes = _stable_hash_binding(
            original, label="v9 original history copy source", root=original.parents[4]
        )
        staged_sha, staged_bytes = _stable_hash_binding(
            staged, label="v9 private history copy", root=original.parents[4]
        )
        if (
            original_sha != expected_sha
            or original_bytes != expected_bytes
            or staged_sha != original_sha
            or staged_bytes != original_bytes
        ):
            raise OrchestrationError("v9 private history copy/source drifted")
        try:
            if original.stat().st_ino and original.stat().st_ino == staged.stat().st_ino:
                raise OrchestrationError("v9 history candidate must not be a hardlink")
        except AttributeError:
            pass
        return staged
    except BaseException:
        staged.unlink(missing_ok=True)
        raise


def _v9_result_binding_fields(
    contract: dict[str, Any],
    *,
    overlay_path: Path | None,
    overlay_sha: str | None,
    overlay_bytes: int | None,
) -> dict[str, Any]:
    bindings = contract["bindings"]
    source = bindings["reviewedSourceOverrideEvidence"]
    business = bindings["businessUnavailableEvidence"]
    superseded = bindings["supersededV8"]["frozenV8IncompleteResult"]
    return {
        "resolutionOverlayPath": str(overlay_path) if overlay_path else None,
        "resolutionOverlaySha256": overlay_sha,
        "resolutionOverlayBytes": overlay_bytes,
        "sourceOverrideEvidencePath": source["path"],
        "sourceOverrideEvidenceSha256": source["sha256"],
        "sourceOverrideEvidenceBytes": source["bytes"],
        "businessUnavailableEvidencePath": business["path"] if business else None,
        "businessUnavailableEvidenceSha256": business["sha256"] if business else None,
        "businessUnavailableEvidenceBytes": business["bytes"] if business else None,
        "supersededV8ResultPath": superseded["path"],
        "supersededV8ResultSha256": superseded["sha256"],
        "supersededV8ResultBytes": superseded["bytes"],
    }


def _write_v9_incomplete_result(
    stage_root: Path,
    state_path: Path,
    state: dict[str, Any],
    payload: dict[str, Any],
) -> dict[str, Any]:
    report_path = confined_stage_path(
        stage_root, stage_root / V9_API_REPORT_NAME, "v9 incomplete API result"
    )
    write_json_atomic(report_path, payload)
    persisted, report_sha, report_bytes = _stable_read_json_binding(
        report_path, label="persisted v9 incomplete API result", root=stage_root
    )
    if persisted != payload:
        raise OrchestrationError("v9 incomplete result serialization drifted")
    frozen_path, frozen_sha, frozen_bytes = _v9_freeze_result(stage_root, payload)
    next_state = copy.deepcopy(state)
    next_state.update({
        "updatedAt": utc_now(), "phase": "repair-v9-running",
        "v9ApiReportPath": str(report_path), "v9ApiReportSha256": report_sha,
        "v9ApiReportBytes": report_bytes,
        "v9PriorIncompleteResultPath": str(frozen_path),
        "v9PriorIncompleteResultSha256": frozen_sha,
        "v9PriorIncompleteResultBytes": frozen_bytes,
    })
    write_json_atomic(state_path, next_state)
    return persisted


def repair_stage_api_v9(
    orchestration_path: Path,
    state_path: Path,
    **kwargs: Any,
) -> dict[str, Any]:
    workers = kwargs.get("workers", 2)
    if type(workers) is not int or not 1 <= workers <= 2:
        raise OrchestrationError("v9 API repair workers must be 1..2")
    if kwargs.get("repair_plan_path") is None or kwargs.get(
        "expected_repair_plan_sha256"
    ) is None:
        raise OrchestrationError("repair-api-v9 requires explicit plan path/SHA")
    _require_sha(str(kwargs["expected_repair_plan_sha256"]), "v9 repair plan SHA-256")
    if type(kwargs.get("max_physical_requests")) is not int or int(
        kwargs["max_physical_requests"]
    ) < 0:
        raise OrchestrationError("v9 exact physical request budget is malformed")
    orchestration = read_json(orchestration_path)
    if orchestration.get("schemaVersion") != ORCHESTRATION_SCHEMA:
        raise OrchestrationError("unsupported staging orchestration schema")
    verify_toolchain_binding(orchestration.get("toolchain"))
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    mutex_path = confined_stage_path(
        stage_root, stage_root / API_REPAIR_EXECUTION_LOCK_NAME,
        "shared API repair mutex",
    )
    if not mutex_path.is_file():
        raise OrchestrationError("initialized stage is missing its fixed API mutex")
    with _api_execution_mutex(mutex_path, create=False) as capability:
        return _repair_stage_api_v9_locked(
            orchestration_path, state_path,
            _api_mutex_capability=capability,
            **kwargs,
        )


def _repair_stage_api_v9_locked(
    orchestration_path: Path,
    state_path: Path,
    *,
    repair_plan_path: Path,
    expected_repair_plan_sha256: str,
    max_physical_requests: int,
    allow_network: bool = False,
    workers: int = 2,
    resolution_overlay_path: Path | None = None,
    expected_resolution_overlay_sha256: str | None = None,
    transport: Any | None = None,
    _api_mutex_capability: _ApiMutexCapability | None = None,
) -> dict[str, Any]:
    """Execute one independent v9 graph; commit histories/index/state together."""
    if type(workers) is not int or not 1 <= workers <= 2:
        raise OrchestrationError("v9 API repair workers must be 1..2")
    expected_plan = _require_sha(expected_repair_plan_sha256, "v9 repair plan SHA-256")
    orchestration, state = _load_runtime(
        orchestration_path, state_path,
        api_mutex_capability=_api_mutex_capability,
    )
    if state.get("phase") not in {"repair-v9-authorized", "repair-v9-running"}:
        raise OrchestrationError("v9 repair requires phase repair-v9-authorized/running")
    stage_root = safe_stage_root(Path(orchestration["staging"]["root"]), ROOT)
    state_path = confined_stage_path(stage_root, state_path, "v9 orchestration state")
    plan_path = confined_stage_path(stage_root, repair_plan_path, "v9 repair plan")
    initial_authority = _stable_open_v9_repair_authority(
        orchestration,
        state_path,
        repair_plan_path=plan_path,
        expected_repair_plan_sha256=expected_plan,
        max_physical_requests=max_physical_requests,
        allow_network=allow_network,
        require_intent=state.get("phase") == "repair-v9-running",
        api_mutex_capability=_api_mutex_capability,
        expected_state=state,
    )
    plan = initial_authority["plan"]["document"]
    plan_sha = initial_authority["plan"]["sha256"]
    plan_bytes = initial_authority["plan"]["bytes"]
    contract = plan["contract"]
    exact_budget = initial_authority["physicalHttpAttemptUpperBound"]
    authorization_path = Path(initial_authority["authorization"]["path"])
    authorization_sha = initial_authority["authorization"]["sha256"]
    authorization_bytes = initial_authority["authorization"]["bytes"]
    discovery, source_evidence, business_evidence, context = _load_v9_graph_inputs(
        orchestration, contract
    )
    _reverify_repair_contract_files(orchestration, state, contract)
    stage_index_path = confined_stage_path(
        stage_root, Path(orchestration["staging"]["indexPath"]), "v9 stage index"
    )
    stage_index, _index_sha, _index_bytes = _stable_read_json_binding(
        stage_index_path,
        label="v9 execution stage index",
        root=stage_root,
        expected_sha256=contract["bindings"]["stageIndex"]["sha256"],
        expected_bytes=contract["bindings"]["stageIndex"]["bytes"],
    )
    live_contract = _build_v9_contract_current(
        orchestration, state, state_path, stage_index,
        pre_plan_state_sha256=contract["bindings"]["state"]["prePlanSha256"],
        source_override_evidence=source_evidence,
        source_override_file={
            key: contract["bindings"]["reviewedSourceOverrideEvidence"][key]
            for key in ("path", "sha256", "bytes")
        },
        business_unavailable_evidence=business_evidence,
        business_unavailable_file=(
            {
                key: contract["bindings"]["businessUnavailableEvidence"][key]
                for key in ("path", "sha256", "bytes")
            }
            if contract["bindings"]["businessUnavailableEvidence"] else None
        ),
    )
    if live_contract != contract:
        raise OrchestrationError("live v9 scan/cache/source graph differs from reviewed plan")
    overlay, overlay_path, overlay_sha, overlay_bytes, prior_result = (
        _load_v9_resolution_overlay(
            stage_root, resolution_overlay_path,
            expected_resolution_overlay_sha256,
            plan_sha=plan_sha, authorization_sha=authorization_sha,
        )
    )
    # Gate 1: immediately before intent publication/resume, re-open the same
    # fixed plan/auth/state authority and require the graph-validated snapshot.
    pre_intent_authority = _stable_open_v9_repair_authority(
        orchestration,
        state_path,
        repair_plan_path=plan_path,
        expected_repair_plan_sha256=plan_sha,
        max_physical_requests=max_physical_requests,
        allow_network=allow_network,
        require_intent=state.get("phase") == "repair-v9-running",
        api_mutex_capability=_api_mutex_capability,
        expected_state=state,
        expected_snapshot=initial_authority,
    )
    state, intent, intent_sha, intent_bytes = _persist_or_resume_v9_intent(
        orchestration, state, state_path, contract,
        plan_path=plan_path, plan_sha=plan_sha, plan_bytes=plan_bytes,
        authorization_path=authorization_path,
        authorization_sha=authorization_sha,
        authorization_bytes=authorization_bytes,
    )
    running_authority = _stable_open_v9_repair_authority(
        orchestration,
        state_path,
        repair_plan_path=plan_path,
        expected_repair_plan_sha256=plan_sha,
        max_physical_requests=max_physical_requests,
        allow_network=allow_network,
        require_intent=True,
        api_mutex_capability=_api_mutex_capability,
        expected_state=state,
        expected_snapshot=pre_intent_authority,
    )
    running_state = running_authority["state"]["document"]
    running_state_sha = running_authority["state"]["sha256"]
    running_state_bytes = running_authority["state"]["bytes"]
    if running_state != state:
        raise OrchestrationError("v9 running state serialization drifted")
    _reverify_repair_contract_files(orchestration, state, contract)
    _reverify_v9_external_evidence(contract, source_evidence, business_evidence)

    # Every ledger exists before the first socket so a crash report can account
    # for all planned jobs, including those never attempted.
    for job in contract["jobs"]:
        ledger_path, _unused = _v9_attempt_paths(stage_root, job["jobId"], 1)
        if ledger_path.exists():
            ledger = _stable_read_json_binding(
                ledger_path, label=f"v9 pre-request ledger {job['jobId']}", root=stage_root
            )[0]
            _validate_v9_job_ledger(ledger, job, intent)
        else:
            write_json_atomic(ledger_path, _v9_new_job_ledger(job, intent))

    job_reports: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    chosen_transport = transport or _v9_http_transport

    def assert_running_authority() -> None:
        _stable_open_v9_repair_authority(
            orchestration,
            state_path,
            repair_plan_path=plan_path,
            expected_repair_plan_sha256=plan_sha,
            max_physical_requests=max_physical_requests,
            allow_network=allow_network,
            require_intent=True,
            api_mutex_capability=_api_mutex_capability,
            expected_state=running_state,
            expected_snapshot=running_authority,
        )

    def run_job(job: dict[str, Any]) -> dict[str, Any]:
        if job["networkEligible"]:
            return execute_v9_network_job(
                job,
                intent,
                stage_root,
                chosen_transport,
                authority_gate=assert_running_authority,
            )
        return execute_v9_offline_job(job, intent, stage_root)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(run_job, job): job for job in contract["jobs"]}
        for future in as_completed(futures):
            job = futures[future]
            try:
                job_reports[job["jobId"]] = future.result()
            except BaseException as error:
                errors.append(f"{job['jobId']}:{type(error).__name__}:{error}")
    # Gate 3: no request result, ledger manifest, candidate merge, or result
    # publication is trusted until the complete running authority reopens.
    assert_running_authority()
    manifest, manifest_path, manifest_sha, manifest_bytes = finalize_v9_ledger_manifest(
        contract, intent, stage_root
    )
    post_state, post_state_sha, _post_state_bytes = _stable_read_json_binding(
        state_path, label="v9 state after requests", root=stage_root
    )
    if post_state_sha != running_state_sha or post_state != running_state:
        raise OrchestrationError("v9 orchestration state changed during requests")
    _reverify_repair_contract_files(orchestration, state, contract)
    _reverify_v9_external_evidence(contract, source_evidence, business_evidence)
    if errors or len(job_reports) != len(contract["jobs"]):
        partial = [job_reports[job["jobId"]] for job in contract["jobs"] if job["jobId"] in job_reports]
        payload = {
            "schemaVersion": V9_API_REPAIR_RESULT_SCHEMA, "generatedAt": utc_now(),
            "status": "incomplete", "failure": errors[0] if errors else "job coverage incomplete",
            "repairPlanPath": str(plan_path), "repairPlanSha256": plan_sha,
            "repairPlanBytes": plan_bytes,
            "repairAuthorizationPath": str(authorization_path),
            "repairAuthorizationSha256": authorization_sha,
            "repairAuthorizationBytes": authorization_bytes,
            **_v9_result_binding_fields(
                contract, overlay_path=overlay_path, overlay_sha=overlay_sha,
                overlay_bytes=overlay_bytes,
            ),
            "contractSha256": sha256_json(contract), "executionId": intent["executionId"],
            "executionIntentPath": str(stage_root / V9_API_REPAIR_EXECUTION_INTENT_NAME),
            "executionIntentSha256": intent_sha, "executionIntentBytes": intent_bytes,
            "ledgerManifestPath": str(manifest_path), "ledgerManifestSha256": manifest_sha,
            "ledgerManifestBytes": manifest_bytes,
            "requestJobs": len(contract["jobs"]),
            "networkEligibleJobs": contract["counts"]["networkEligibleJobs"],
            "evidencePresentJobs": contract["counts"]["evidencePresentJobs"],
            "cachedJobs": contract["counts"]["globalCachePresentJobs"],
            "successfulJobs": sum(item["classification"] == "success" for item in partial),
            "strictEmptyJobs": sum(item["classification"] == "strict-empty" for item in partial),
            "businessErrorJobs": sum(item["classification"] == "business-error" for item in partial),
            "failedJobs": len(errors),
            "notAttemptedJobs": sum(item["status"] == "pending" for item in manifest["jobs"]),
            "physicalHttpAttemptsConsumed": manifest["physicalHttpAttemptsConsumed"],
            "physicalHttpAttemptUpperBound": exact_budget,
            "returnedRows": sum(int(item["returnedRows"]) for item in partial),
            "jobReports": partial, "residualGaps": [],
            "reviewedDocumentedGaps": [], "reports": [],
            "historyIndexStateCommitted": False,
        }
        return _write_v9_incomplete_result(stage_root, state_path, state, payload)

    ordered_reports = [job_reports[job["jobId"]] for job in contract["jobs"]]
    raw_bodies: dict[str, bytes] = {}
    rows_by_job: dict[str, list[dict[str, Any]]] = {}
    for job in contract["jobs"]:
        report = job_reports[job["jobId"]]
        raw = _v9_raw_body_for_job_report(job, report, intent, stage_root)
        raw_bodies[job["jobId"]] = raw
        try:
            api_v9_contract.validate_v9_job_artifact(job, report, raw)
        except api_v9_contract.V9ContractGraphError as error:
            raise OrchestrationError(f"v9 completed job raw replay failed: {error}") from error
        rows_by_job[job["jobId"]] = _v9_rows_from_raw_job(job, raw)
    try:
        residual_projection = api_v9_contract.derive_v9_residual_gaps(
            context,
            job_evidence_by_id=job_reports,
            raw_artifact_bytes_by_job_id=raw_bodies,
        )
    except api_v9_contract.V9ContractGraphError as error:
        raise OrchestrationError(f"v9 residual derivation failed: {error}") from error
    residual_gaps = residual_projection["residualGaps"]
    if prior_result is not None and prior_result.get("residualGaps") != residual_gaps:
        raise OrchestrationError("v9 overlay prior residuals differ from current raw replay")
    provisional = {
        "schemaVersion": V9_API_REPAIR_RESULT_SCHEMA,
        "residualGaps": copy.deepcopy(residual_gaps),
    }
    try:
        resolution_context = api_v9_contract.validate_v9_resolution_graph(
            context,
            provisional,
            overlay,
            job_evidence_by_id=job_reports,
            raw_artifact_bytes_by_job_id=raw_bodies,
            business_unavailable_evidence=business_evidence,
        )
    except api_v9_contract.V9ContractGraphError as error:
        # A first execution is expected to stop here only when exact residuals
        # exist and no reviewed overlay has yet been supplied.
        if not residual_gaps or overlay is not None:
            raise OrchestrationError(f"v9 resolution graph failed: {error}") from error
        resolution_context = None

    reviewed_by_base = (
        resolution_context["reviewedGapsByBase"]
        if resolution_context is not None
        else {base: [] for base in context["readyBases"]}
    )
    reviewed_flat = [
        item for base in context["readyBases"] for item in reviewed_by_base[base]
    ]
    jobs_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for job in contract["jobs"]:
        jobs_by_base[job["baseSymbol"]].append(job)
    history_binding_by_base = {
        item["baseSymbol"]: item for item in contract["bindings"]["histories"]
    }
    staged_histories: dict[str, tuple[Path, Path]] = {}
    frame_reports: list[dict[str, Any]] = []
    new_index = copy.deepcopy(stage_index)
    try:
        for base in context["readyBases"]:
            frame = new_index["symbols"][base]["timeframes"][TIMEFRAME]
            original = confined_stage_path(
                stage_root,
                okx.history_path(base, frame, stage_root),
                f"v9 original history {base}",
            )
            binding = history_binding_by_base[base]
            staged = _new_v9_private_history_copy(
                original,
                expected_sha=str(binding["sha256"]),
                expected_bytes=int(binding["bytes"]),
            )
            staged_histories[base] = (original, staged)
            base_jobs = jobs_by_base.get(base, [])
            with stream_merge.candidate_store(original) as candidates:
                for job in base_jobs:
                    stream_merge.stage_candidates(
                        candidates,
                        rows_by_job[job["jobId"]],
                        [{"start": int(job["start"]), "end": int(job["endExclusive"])}],
                        end_inclusive=False,
                    )
                candidate_count = int(
                    candidates.execute("SELECT COUNT(*) FROM candidates").fetchone()[0]
                )
                if candidate_count:
                    stream_merge.merge_history_file(staged, candidates)
            requested_start = bootstrap.parse_iso_ms(frame["requestedStart"])
            requested_end = bootstrap.parse_iso_ms(frame["requestedEnd"])
            if requested_start is None or requested_end is None:
                raise OrchestrationError(f"v9 frame request bounds are malformed: {base}")
            stats, raw_missing, audit = repair.stream_continuity_scan(
                staged, INTERVAL_MS, requested_start, requested_end
            )
            missing_records = _canonical_missing_ranges(
                stats, raw_missing, requested_start, requested_end, base
            )
            legacy_docs = context["legacyDocumentedGapsByBase"][base]
            remaining = _exclude_documented_gaps(
                [
                    (int(item["startMs"]), int(item["endExclusiveMs"]))
                    for item in missing_records
                ],
                legacy_docs,
                base,
            )
            base_residuals = [
                item for item in residual_gaps if item["baseSymbol"] == base
            ]
            if _merge_half_open_ranges(remaining) != _merge_half_open_ranges(
                (int(item["startMs"]), int(item["endExclusiveMs"]))
                for item in base_residuals
            ):
                raise OrchestrationError(
                    f"v9 candidate history residuals differ from raw returned-minute subtraction: {base}"
                )
            reviewed = reviewed_by_base[base]
            expected_docs = [*legacy_docs, *reviewed]
            required_events = {
                value for raw in context["requiredEventMinutesByBase"][base]
                if (value := bootstrap.parse_iso_ms(raw)) is not None
            }
            if resolution_context is not None:
                try:
                    strict = bootstrap.scan_staged_history(
                        staged,
                        required_events,
                        requested_start,
                        requested_end,
                        expected_docs,
                        reviewed_api_gaps=reviewed,
                    )
                except bootstrap.ApplyPlanError as error:
                    raise OrchestrationError(
                        f"v9 candidate history strict scan failed for {base}: {error}"
                    ) from error
                history_sha = strict.sha256
                history_bytes = strict.byte_length
                count = strict.count
                first = strict.first_time
                last = strict.last_time
            else:
                history_sha, history_bytes = _stable_hash_binding(
                    staged, label=f"v9 incomplete candidate history {base}", root=stage_root
                )
                count = stats.count
                first = stats.first_time * 1000 if stats.first_time is not None else None
                last = stats.last_time * 1000 if stats.last_time is not None else None
            if first is None or last is None:
                raise OrchestrationError(
                    f"v9 candidate history has no committed frame bounds: {base}"
                )
            frame_start = bootstrap.iso_ms(int(first))
            frame_end = bootstrap.iso_ms(int(last))
            effective_segments = context["effectiveSourceSegmentsByBase"][base]
            frame["sourceSegments"] = copy.deepcopy(effective_segments)
            # The v9 transaction replaces the history bytes and the source
            # segmentation together.  Bind the index metadata to the exact
            # strict scan that also feeds the result frame; leaving archive-era
            # count/bounds here would create an unpublishable split-brain index.
            frame["count"] = int(count)
            frame["start"] = frame_start
            frame["end"] = frame_end
            base_overrides = context["sourceOverridesByBase"][base]
            base_reports_values = [job_reports[job["jobId"]] for job in base_jobs]
            frame_reports.append({
                "baseSymbol": base,
                "status": "complete" if resolution_context is not None else "incomplete",
                "requestedStart": frame["requestedStart"],
                "requestedEnd": frame["requestedEnd"],
                "historyFile": str(original),
                "historySha256": history_sha,
                "historyBytes": history_bytes,
                "count": count,
                "start": frame_start,
                "end": frame_end,
                "sourceOverrideIds": [item["overrideId"] for item in base_overrides],
                "sourceOverrideMinutes": sum(int(item["minutes"]) for item in base_overrides),
                "effectiveSourceSegments": copy.deepcopy(effective_segments),
                "effectiveSourceSegmentsSha256": sha256_json(effective_segments),
                "jobIds": [job["jobId"] for job in base_jobs],
                "successfulJobs": sum(
                    item["classification"] == "success" for item in base_reports_values
                ),
                "strictEmptyJobs": sum(
                    item["classification"] == "strict-empty" for item in base_reports_values
                ),
                "businessErrorJobs": sum(
                    item["classification"] == "business-error" for item in base_reports_values
                ),
                "returnedRows": sum(int(item["returnedRows"]) for item in base_reports_values),
                "residualGaps": copy.deepcopy(base_residuals),
                "reviewedDocumentedGaps": copy.deepcopy(reviewed),
                "continuityAudit": copy.deepcopy(audit),
            })
        result_status = "complete" if resolution_context is not None else "incomplete"
        payload = {
            "schemaVersion": V9_API_REPAIR_RESULT_SCHEMA,
            "generatedAt": utc_now(),
            "status": result_status,
            "failure": (
                None if result_status == "complete"
                else "exact residual gaps require a reviewed v9 resolution overlay"
            ),
            "repairPlanPath": str(plan_path), "repairPlanSha256": plan_sha,
            "repairPlanBytes": plan_bytes,
            "repairAuthorizationPath": str(authorization_path),
            "repairAuthorizationSha256": authorization_sha,
            "repairAuthorizationBytes": authorization_bytes,
            **_v9_result_binding_fields(
                contract, overlay_path=overlay_path, overlay_sha=overlay_sha,
                overlay_bytes=overlay_bytes,
            ),
            "contractSha256": sha256_json(contract), "executionId": intent["executionId"],
            "executionIntentPath": str(stage_root / V9_API_REPAIR_EXECUTION_INTENT_NAME),
            "executionIntentSha256": intent_sha, "executionIntentBytes": intent_bytes,
            "ledgerManifestPath": str(manifest_path), "ledgerManifestSha256": manifest_sha,
            "ledgerManifestBytes": manifest_bytes,
            "requestJobs": len(contract["jobs"]),
            "networkEligibleJobs": contract["counts"]["networkEligibleJobs"],
            "evidencePresentJobs": contract["counts"]["evidencePresentJobs"],
            "cachedJobs": contract["counts"]["globalCachePresentJobs"],
            "successfulJobs": sum(item["classification"] == "success" for item in ordered_reports),
            "strictEmptyJobs": sum(item["classification"] == "strict-empty" for item in ordered_reports),
            "businessErrorJobs": sum(item["classification"] == "business-error" for item in ordered_reports),
            "failedJobs": 0, "notAttemptedJobs": 0,
            "physicalHttpAttemptsConsumed": manifest["physicalHttpAttemptsConsumed"],
            "physicalHttpAttemptUpperBound": exact_budget,
            "returnedRows": sum(int(item["returnedRows"]) for item in ordered_reports),
            "jobReports": ordered_reports,
            "residualGaps": copy.deepcopy(residual_gaps),
            "reviewedDocumentedGaps": copy.deepcopy(reviewed_flat),
            "reports": frame_reports,
            "historyIndexStateCommitted": result_status == "complete",
        }
        if resolution_context is None:
            # Incomplete publication still mutates the stage-local result/state.
            # Refuse it if authority drifted during candidate scanning.
            assert_running_authority()
            for _destination, staged in staged_histories.values():
                staged.unlink(missing_ok=True)
            return _write_v9_incomplete_result(stage_root, state_path, state, payload)

        # Close the last network/scan-to-commit window over state, index, all 69
        # history inputs, archive authority, toolchain, and reviewed evidence.
        assert_running_authority()
        precommit_state, precommit_state_sha, _precommit_state_bytes = (
            _stable_read_json_binding(
                state_path, label="v9 precommit running state", root=stage_root
            )
        )
        if precommit_state_sha != running_state_sha or precommit_state != running_state:
            raise OrchestrationError("v9 running state changed before transaction commit")
        _reverify_repair_contract_files(orchestration, state, contract)
        _reverify_v9_external_evidence(contract, source_evidence, business_evidence)
        new_index["generatedAt"] = utc_now()
        index_temp = combined._json_temp(stage_index_path, new_index)
        report_path = confined_stage_path(
            stage_root, stage_root / V9_API_REPORT_NAME, "v9 API repair result"
        )
        report_temp = combined._json_temp(report_path, payload)
        index_sha, index_bytes = _stable_hash_binding(
            index_temp, label="v9 staged repaired index", root=stage_root
        )
        report_sha, report_bytes = _stable_hash_binding(
            report_temp, label="v9 staged complete result", root=stage_root
        )
        next_state = copy.deepcopy(state)
        next_state.update({
            "updatedAt": utc_now(), "phase": "api-v9-repaired",
            "lastStageIndexSha256": index_sha,
            "pendingStageIndexSha256": None, "pendingStageIndexPhase": None,
            "v9ApiReportPath": str(report_path), "v9ApiReportSha256": report_sha,
            "v9ApiReportBytes": report_bytes,
            "v9RepairResolutionOverlayPath": str(overlay_path) if overlay_path else None,
            "v9RepairResolutionOverlaySha256": overlay_sha,
            "v9RepairResolutionOverlayBytes": overlay_bytes,
            "completedV9ApiBases": copy.deepcopy(context["readyBases"]),
        })
        state_temp = combined._json_temp(state_path, next_state)
        files = [
            staged_histories[base] for base in context["readyBases"]
        ] + [
            (stage_index_path, index_temp),
            (report_path, report_temp),
            (state_path, state_temp),
        ]
        _commit_v9_api_repair_transaction(
            orchestration, state_path, stage_index_path, files,
            plan_sha=plan_sha, authorization_sha=authorization_sha,
            contract_sha=sha256_json(contract), execution_id=intent["executionId"],
            api_mutex_capability=_api_mutex_capability,
        )
        committed, committed_sha, committed_bytes = _stable_read_json_binding(
            report_path, label="committed v9 API repair result", root=stage_root,
            expected_sha256=report_sha, expected_bytes=report_bytes,
        )
        committed_index, committed_index_sha, committed_index_bytes = (
            _stable_read_json_binding(
                stage_index_path, label="committed v9 repaired index", root=stage_root,
                expected_sha256=index_sha, expected_bytes=index_bytes,
            )
        )
        committed_state = _stable_read_json_binding(
            state_path, label="committed v9 repaired state", root=stage_root
        )[0]
        if (
            committed != payload
            or committed_sha != report_sha
            or committed_bytes != report_bytes
            or committed_index != new_index
            or committed_index_sha != index_sha
            or committed_index_bytes != index_bytes
            or committed_state.get("phase") != "api-v9-repaired"
        ):
            raise OrchestrationError("v9 repair transaction post-commit verification failed")
        committed_symbols = committed_index.get("symbols")
        if not isinstance(committed_symbols, dict):
            raise OrchestrationError("v9 committed index lost its symbol projection")
        for frame_report in frame_reports:
            base = str(frame_report["baseSymbol"])
            symbol_record = committed_symbols.get(base)
            committed_frame = (
                symbol_record.get("timeframes", {}).get(TIMEFRAME)
                if isinstance(symbol_record, dict) else None
            )
            if (
                not isinstance(committed_frame, dict)
                or committed_frame.get("count") != frame_report["count"]
                or committed_frame.get("start") != frame_report["start"]
                or committed_frame.get("end") != frame_report["end"]
                or committed_frame.get("sourceSegments")
                != frame_report["effectiveSourceSegments"]
            ):
                raise OrchestrationError(
                    f"v9 committed index/result frame projection drifted: {base}"
                )
        return committed
    except BaseException:
        for _destination, staged in staged_histories.values():
            staged.unlink(missing_ok=True)
        raise


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Recoverable archive-first orchestration for an isolated full-history stage."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    inspect_parser = subparsers.add_parser("inspect", help="validate plan and print a no-write cost/audit summary")
    inspect_parser.add_argument("--plan", type=Path, required=True)
    inspect_parser.add_argument("--expected-plan-sha256", required=True)
    inspect_parser.add_argument("--output", type=Path)

    init_parser = subparsers.add_parser("init", help="create a new isolated stage and immutable orchestration")
    init_parser.add_argument("--plan", type=Path, required=True)
    init_parser.add_argument("--expected-plan-sha256", required=True)
    init_parser.add_argument("--staging-root", type=Path, required=True)

    prefetch_parser = subparsers.add_parser("prefetch", help="explicit network phase; cache-only and resumable")
    prefetch_parser.add_argument("--orchestration", type=Path, required=True)
    prefetch_parser.add_argument("--state", type=Path)
    prefetch_parser.add_argument("--workers", type=int, default=4)
    prefetch_parser.add_argument("--allow-network", action="store_true")

    lock_parser = subparsers.add_parser("lock-cache", help="offline strict parse and SHA-lock every cache artifact")
    lock_parser.add_argument("--orchestration", type=Path, required=True)
    lock_parser.add_argument("--state", type=Path)
    lock_parser.add_argument("--lock", type=Path)

    apply_parser = subparsers.add_parser("apply-archives", help="offline merge SHA-locked archives into stage only")
    apply_parser.add_argument("--orchestration", type=Path, required=True)
    apply_parser.add_argument("--state", type=Path)
    apply_parser.add_argument("--lock", type=Path)

    plan_repair_parser = subparsers.add_parser(
        "plan-api-repair", help="offline canonical scan, source split, URL/cache and budget freeze"
    )
    plan_repair_parser.add_argument("--orchestration", type=Path, required=True)
    plan_repair_parser.add_argument("--state", type=Path)
    plan_repair_parser.add_argument("--output", type=Path)
    plan_repair_parser.add_argument("--report", type=Path)

    authorize_repair_parser = subparsers.add_parser(
        "authorize-api-repair", help="review and approve one exact repair plan/scope/budget"
    )
    authorize_repair_parser.add_argument("--orchestration", type=Path, required=True)
    authorize_repair_parser.add_argument("--state", type=Path)
    authorize_repair_parser.add_argument("--repair-plan", type=Path, required=True)
    authorize_repair_parser.add_argument("--expected-repair-plan-sha256", required=True)
    authorize_repair_parser.add_argument("--expected-unreviewed-scope-sha256", required=True)
    authorize_repair_parser.add_argument("--max-physical-requests", type=int, required=True)
    authorize_repair_parser.add_argument("--reviewed-by", required=True)
    authorize_repair_parser.add_argument("--output", type=Path)

    repair_parser = subparsers.add_parser("repair-api", help="execute one SHA-bound reviewed v8 repair plan")
    repair_parser.add_argument("--orchestration", type=Path, required=True)
    repair_parser.add_argument("--state", type=Path)
    repair_parser.add_argument("--repair-plan", type=Path, required=True)
    repair_parser.add_argument("--expected-repair-plan-sha256", required=True)
    repair_parser.add_argument("--workers", type=int, default=2)
    repair_parser.add_argument(
        "--max-physical-requests",
        type=int,
        required=True,
        help=(
            "exact worst-case HTTP attempt budget; equals current missing request jobs "
            f"times {MAX_HTTP_ATTEMPTS_PER_API_JOB} retry attempts"
        ),
    )
    repair_parser.add_argument("--resolution-overlay", type=Path)
    repair_parser.add_argument("--expected-resolution-overlay-sha256")
    repair_parser.add_argument(
        "--expected-prior-result-sha256",
        help="exact incomplete result SHA authorizing absent-to-present cache reuse",
    )
    repair_parser.add_argument("--allow-network", action="store_true")

    plan_v9_parser = subparsers.add_parser(
        "plan-api-repair-v9",
        help="offline independent v9 graph with reviewed source/business evidence",
    )
    plan_v9_parser.add_argument("--orchestration", type=Path, required=True)
    plan_v9_parser.add_argument("--state", type=Path)
    plan_v9_parser.add_argument("--source-override-evidence", type=Path, required=True)
    plan_v9_parser.add_argument("--expected-source-override-evidence-sha256", required=True)
    plan_v9_parser.add_argument("--business-unavailable-evidence", type=Path)
    plan_v9_parser.add_argument("--expected-business-unavailable-evidence-sha256")
    plan_v9_parser.add_argument("--output", type=Path)
    plan_v9_parser.add_argument("--report", type=Path)

    authorize_v9_parser = subparsers.add_parser(
        "authorize-api-repair-v9", help="approve one exact independent v9 scope/budget"
    )
    authorize_v9_parser.add_argument("--orchestration", type=Path, required=True)
    authorize_v9_parser.add_argument("--state", type=Path)
    authorize_v9_parser.add_argument("--repair-plan", type=Path, required=True)
    authorize_v9_parser.add_argument("--expected-repair-plan-sha256", required=True)
    authorize_v9_parser.add_argument("--expected-unreviewed-scope-sha256", required=True)
    authorize_v9_parser.add_argument("--expected-source-override-scope-sha256", required=True)
    authorize_v9_parser.add_argument("--expected-business-probe-scope-sha256", required=True)
    authorize_v9_parser.add_argument("--max-physical-requests", type=int, required=True)
    authorize_v9_parser.add_argument("--reviewed-by", required=True)
    authorize_v9_parser.add_argument("--output", type=Path)

    repair_v9_parser = subparsers.add_parser(
        "repair-api-v9", help="execute one SHA-bound reviewed independent v9 plan"
    )
    repair_v9_parser.add_argument("--orchestration", type=Path, required=True)
    repair_v9_parser.add_argument("--state", type=Path)
    repair_v9_parser.add_argument("--repair-plan", type=Path, required=True)
    repair_v9_parser.add_argument("--expected-repair-plan-sha256", required=True)
    repair_v9_parser.add_argument("--max-physical-requests", type=int, required=True)
    repair_v9_parser.add_argument("--workers", type=int, default=2)
    repair_v9_parser.add_argument("--resolution-overlay", type=Path)
    repair_v9_parser.add_argument("--expected-resolution-overlay-sha256")
    repair_v9_parser.add_argument("--allow-network", action="store_true")

    finalize_parser = subparsers.add_parser("finalize", help="validate stage and emit a SHA-bound plan copy")
    finalize_parser.add_argument("--orchestration", type=Path, required=True)
    finalize_parser.add_argument("--state", type=Path)
    finalize_parser.add_argument("--output", type=Path)

    publish_parser = subparsers.add_parser(
        "publish", help="explicitly publish one all-ready bound plan after exact SHA verification"
    )
    publish_parser.add_argument("--orchestration", type=Path, required=True)
    publish_parser.add_argument("--state", type=Path)
    publish_parser.add_argument("--bound-plan", type=Path, required=True)
    publish_parser.add_argument("--expected-bound-plan-sha256", required=True)
    publish_parser.add_argument(
        "--report",
        type=Path,
        default=ROOT / "validation" / "reports" / FORMAL_APPLY_REPORT_NAME,
    )

    status_parser = subparsers.add_parser("status", help="show immutable plan cost and mutable recovery phase")
    status_parser.add_argument("--orchestration", type=Path, required=True)
    status_parser.add_argument("--state", type=Path)

    args = parser.parse_args(argv)
    if args.command == "inspect":
        orchestration = build_orchestration(args.plan.resolve(), args.expected_plan_sha256)
        if args.output:
            output = safe_auxiliary_output(args.output.resolve())
            write_json_atomic(output, orchestration)
        result = {
            "schemaVersion": orchestration["schemaVersion"],
            "bootstrapPlan": orchestration["bootstrapPlan"],
            "cost": orchestration["cost"],
            "coverage": orchestration["coverage"],
            "blockedActions": orchestration["blockedActions"],
            "toolAudit": orchestration["toolAudit"],
            "output": str(output) if args.output else None,
        }
    elif args.command == "init":
        result = init_stage(
            args.plan.resolve(), args.expected_plan_sha256, args.staging_root
        )
    else:
        orchestration_path = _absolute_lexical(args.orchestration)
        state_path = _absolute_lexical(
            args.state or _default_stage_file(orchestration_path, STATE_NAME)
        )
        if args.command == "prefetch":
            result = prefetch_archives(
                orchestration_path, state_path,
                allow_network=args.allow_network, workers=args.workers,
            )
        elif args.command == "lock-cache":
            lock_path = (args.lock or _default_stage_file(orchestration_path, CACHE_LOCK_NAME)).resolve()
            result = lock_cache(orchestration_path, state_path, lock_path)
        elif args.command == "apply-archives":
            lock_path = (args.lock or _default_stage_file(orchestration_path, CACHE_LOCK_NAME)).resolve()
            result = apply_archives(orchestration_path, state_path, lock_path)
        elif args.command == "plan-api-repair":
            repair_plan_path = _absolute_lexical(
                args.output or _default_stage_file(orchestration_path, API_REPAIR_PLAN_NAME)
            )
            repair_plan_report_path = _absolute_lexical(
                args.report or _default_stage_file(orchestration_path, API_REPAIR_PLAN_REPORT_NAME)
            )
            result = plan_api_repair(
                orchestration_path,
                state_path,
                repair_plan_path,
                repair_plan_report_path,
            )
        elif args.command == "authorize-api-repair":
            authorization_path = _absolute_lexical(
                args.output
                or _default_stage_file(orchestration_path, API_REPAIR_AUTHORIZATION_NAME)
            )
            result = authorize_api_repair(
                orchestration_path,
                state_path,
                _absolute_lexical(args.repair_plan),
                args.expected_repair_plan_sha256,
                args.expected_unreviewed_scope_sha256,
                args.max_physical_requests,
                authorization_path,
                reviewed_by=args.reviewed_by,
            )
        elif args.command == "repair-api":
            result = repair_stage_api(
                orchestration_path,
                state_path,
                allow_network=args.allow_network,
                max_physical_requests=args.max_physical_requests,
                workers=args.workers,
                repair_plan_path=_absolute_lexical(args.repair_plan),
                expected_repair_plan_sha256=args.expected_repair_plan_sha256,
                resolution_overlay_path=(
                    _absolute_lexical(args.resolution_overlay)
                    if args.resolution_overlay
                    else None
                ),
                expected_resolution_overlay_sha256=(
                    args.expected_resolution_overlay_sha256
                ),
                expected_prior_result_sha256=args.expected_prior_result_sha256,
            )
        elif args.command == "plan-api-repair-v9":
            result = plan_api_repair_v9(
                orchestration_path,
                state_path,
                _absolute_lexical(
                    args.output
                    or _default_stage_file(orchestration_path, V9_API_REPAIR_PLAN_NAME)
                ),
                _absolute_lexical(
                    args.report
                    or _default_stage_file(orchestration_path, V9_API_REPAIR_PLAN_REPORT_NAME)
                ),
                _absolute_lexical(args.source_override_evidence),
                args.expected_source_override_evidence_sha256,
                business_unavailable_evidence_path=(
                    _absolute_lexical(args.business_unavailable_evidence)
                    if args.business_unavailable_evidence else None
                ),
                expected_business_unavailable_evidence_sha256=(
                    args.expected_business_unavailable_evidence_sha256
                ),
            )
        elif args.command == "authorize-api-repair-v9":
            result = authorize_api_repair_v9(
                orchestration_path,
                state_path,
                _absolute_lexical(args.repair_plan),
                args.expected_repair_plan_sha256,
                args.expected_unreviewed_scope_sha256,
                args.expected_source_override_scope_sha256,
                args.expected_business_probe_scope_sha256,
                args.max_physical_requests,
                _absolute_lexical(
                    args.output
                    or _default_stage_file(
                        orchestration_path, V9_API_REPAIR_AUTHORIZATION_NAME
                    )
                ),
                reviewed_by=args.reviewed_by,
            )
        elif args.command == "repair-api-v9":
            result = repair_stage_api_v9(
                orchestration_path,
                state_path,
                repair_plan_path=_absolute_lexical(args.repair_plan),
                expected_repair_plan_sha256=args.expected_repair_plan_sha256,
                max_physical_requests=args.max_physical_requests,
                allow_network=args.allow_network,
                workers=args.workers,
                resolution_overlay_path=(
                    _absolute_lexical(args.resolution_overlay)
                    if args.resolution_overlay else None
                ),
                expected_resolution_overlay_sha256=(
                    args.expected_resolution_overlay_sha256
                ),
            )
        elif args.command == "finalize":
            output = _absolute_lexical(
                args.output or _default_stage_file(orchestration_path, BOUND_PLAN_NAME)
            )
            result = finalize_bound_plan(orchestration_path, state_path, output)
        elif args.command == "publish":
            result = publish_bound_plan(
                orchestration_path,
                state_path,
                _absolute_lexical(args.bound_plan),
                args.expected_bound_plan_sha256,
                _absolute_lexical(args.report),
            )
        else:
            orchestration, state = _load_runtime(
                orchestration_path, state_path, read_only=True
            )
            result = {
                "phase": state["phase"],
                "updatedAt": state["updatedAt"],
                "cost": orchestration["cost"],
                "readyBases": orchestration["readyBases"],
                "blockedActions": orchestration["blockedActions"],
            }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (
        OSError,
        ValueError,
        OrchestrationError,
        bootstrap.ApplyPlanError,
        json.JSONDecodeError,
    ) as error:
        print(json.dumps({
            "status": "failed-closed",
            "errorType": type(error).__name__,
            "error": str(error),
        }, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(1)
