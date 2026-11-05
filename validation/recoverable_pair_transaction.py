"""Crash-recoverable publication of two SHA-bound files.

``os.replace`` is atomic for one file, not for a pair.  This module records a
durable transaction journal before either live target is moved.  Every entry
point first recovers an interrupted transaction: an exact complete new pair is
finished forward; every other recoverable state is rolled back to the exact old
pair.  Unknown bytes and reparse-point redirection always fail closed.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import time
import uuid
from pathlib import Path
from typing import Any, Iterable


SCHEMA_VERSION = "recoverable-pair-transaction-v1"
REPLACE_ATTEMPTS = 8
REPLACE_INITIAL_DELAY_SECONDS = 0.025
REPLACE_MAX_DELAY_SECONDS = 0.4
_EXPECTED_CURRENT_UNSET = object()


class PairTransactionError(RuntimeError):
    """A pair transaction is unsafe, corrupt, or cannot be recovered."""


def _sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _file_fingerprint(path: Path) -> dict[str, Any] | None:
    try:
        before = path.lstat()
    except FileNotFoundError:
        return None
    if _is_reparse(path) or not stat.S_ISREG(before.st_mode):
        raise PairTransactionError(f"transaction path is not a regular non-reparse file: {path}")
    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as handle:
        opened_before = os.fstat(handle.fileno())
        while block := handle.read(1024 * 1024):
            length += len(block)
            digest.update(block)
        opened_after = os.fstat(handle.fileno())
    after = path.lstat()
    stable = ("st_dev", "st_ino", "st_size", "st_mtime_ns")
    if any(
        getattr(before, field, None) != getattr(opened_before, field, None)
        or getattr(opened_before, field, None) != getattr(opened_after, field, None)
        or getattr(opened_before, field, None) != getattr(after, field, None)
        for field in stable
    ) or length != int(opened_before.st_size):
        raise PairTransactionError(f"transaction file changed while fingerprinting: {path}")
    return {"byteLength": length, "sha256": digest.hexdigest()}


def file_fingerprint(path: Path) -> dict[str, Any]:
    """Return a stable SHA/length binding for one existing regular file."""

    fingerprint = _file_fingerprint(path)
    if fingerprint is None:
        raise PairTransactionError(f"transaction input is missing: {path}")
    return fingerprint


def _is_reparse(path: Path) -> bool:
    try:
        metadata = path.lstat()
    except OSError:
        return False
    attributes = int(getattr(metadata, "st_file_attributes", 0))
    flag = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    return path.is_symlink() or bool(attributes & flag)


def _lexical(path: Path) -> Path:
    return Path(os.path.abspath(path))


def _normalize_under_root(root: Path, path: Path, label: str) -> Path:
    """Return ``path`` using ``root``'s spelling, including Windows 8.3 aliases."""

    lexical_root = _lexical(root)
    lexical_path = _lexical(path)
    try:
        relative = lexical_path.relative_to(lexical_root)
        return lexical_root / relative
    except ValueError:
        pass
    suffix: list[str] = []
    current = lexical_path
    while current != current.parent:
        if current.exists():
            try:
                if os.path.samefile(current, lexical_root):
                    return lexical_root.joinpath(*reversed(suffix))
            except OSError:
                pass
        suffix.append(current.name)
        current = current.parent
    raise PairTransactionError(f"{label} escapes transaction root: {lexical_path}")


def _safe_path(root: Path, path: Path, label: str, *, leaf_may_be_missing: bool) -> Path:
    lexical_root = _lexical(root)
    lexical_path = _normalize_under_root(lexical_root, path, label)
    if not lexical_root.is_dir():
        raise PairTransactionError(f"transaction root is unavailable: {lexical_root}")
    # Reject links/junctions before resolving.  The target leaf may not exist,
    # but every existing ancestor must be a real directory in this tree.
    current = lexical_root
    if _is_reparse(current):
        raise PairTransactionError(f"transaction root is a reparse point: {current}")
    for part in lexical_path.relative_to(lexical_root).parts:
        current = current / part
        if current.exists() or current.is_symlink():
            if _is_reparse(current):
                raise PairTransactionError(f"{label} traverses a reparse point: {current}")
        elif current != lexical_path or not leaf_may_be_missing:
            raise PairTransactionError(f"{label} path component is missing: {current}")
    try:
        resolved_root = lexical_root.resolve(strict=True)
        resolved_parent = lexical_path.parent.resolve(strict=True)
        resolved_parent.relative_to(resolved_root)
    except (OSError, ValueError) as error:
        raise PairTransactionError(f"{label} parent is unavailable or escapes the root") from error
    if lexical_path.exists():
        try:
            resolved = lexical_path.resolve(strict=True)
            resolved.relative_to(resolved_root)
        except (OSError, ValueError) as error:
            raise PairTransactionError(f"{label} is unavailable or escapes the root") from error
    return lexical_path


def ensure_confined_parent(root: Path, path: Path, label: str) -> Path:
    """Create only missing real directories below ``root`` for ``path``.

    This is the sole directory-creation helper used by transaction callers.
    It validates every existing or concurrently-created component against
    reparse redirection before the pair transaction opens any file.
    """

    lexical_root = _lexical(root)
    lexical_path = _normalize_under_root(lexical_root, path, label)
    if not lexical_root.is_dir() or _is_reparse(lexical_root):
        raise PairTransactionError(f"transaction root is unavailable or reparse: {lexical_root}")
    current = lexical_root
    for part in lexical_path.parent.relative_to(lexical_root).parts:
        current = current / part
        if not current.exists() and not current.is_symlink():
            try:
                current.mkdir()
            except FileExistsError:
                pass
        if _is_reparse(current) or not current.is_dir():
            raise PairTransactionError(f"{label} parent is not a real directory: {current}")
    return _safe_path(lexical_root, lexical_path, label, leaf_may_be_missing=True)


def _fsync_directory(path: Path) -> None:
    # Windows does not permit ordinary directory handles through os.open.
    # Each file is flushed and replacements are retried there; POSIX also gets
    # an explicit directory barrier for rename durability.
    if os.name == "nt":
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _replace(source: Path, destination: Path) -> None:
    delay = REPLACE_INITIAL_DELAY_SECONDS
    for attempt in range(1, REPLACE_ATTEMPTS + 1):
        try:
            os.replace(source, destination)
            _fsync_directory(destination.parent)
            return
        except OSError as error:
            retryable = isinstance(error, PermissionError) or getattr(error, "winerror", None) in {5, 32}
            if not retryable or attempt == REPLACE_ATTEMPTS:
                raise
            time.sleep(delay)
            delay = min(delay * 2, REPLACE_MAX_DELAY_SECONDS)


def _unlink(path: Path) -> None:
    path.unlink(missing_ok=True)
    _fsync_directory(path.parent)


def _write_file(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    _fsync_directory(path.parent)


def _copy_exact(
    source: Path,
    destination: Path,
    staging: Path,
    expected: dict[str, Any],
) -> None:
    """Create an atomic durable backup without ever removing the live file.

    The copy is first flushed to a transaction-owned staging path and only
    then renamed to ``destination``.  A hard exit while copying can therefore
    leave an incomplete *staging* file, but never a partial rollback source.
    """

    digest = hashlib.sha256()
    length = 0
    with source.open("rb") as reader, staging.open("xb") as writer:
        opened_before = os.fstat(reader.fileno())
        while block := reader.read(1024 * 1024):
            writer.write(block)
            length += len(block)
            digest.update(block)
        opened_after = os.fstat(reader.fileno())
        writer.flush()
        os.fsync(writer.fileno())
    actual = {"byteLength": length, "sha256": digest.hexdigest()}
    if actual != expected or (
        opened_before.st_size != opened_after.st_size
        or opened_before.st_mtime_ns != opened_after.st_mtime_ns
    ):
        staging.unlink(missing_ok=True)
        raise PairTransactionError("live target changed while its rollback backup was created")
    _fsync_directory(staging.parent)
    _replace(staging, destination)


def _json_bytes(value: Any) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")


def _journal_temporary_path(journal_path: Path) -> Path:
    return journal_path.with_name(f".{journal_path.name}.writing")


def _write_journal(root: Path, journal_path: Path, journal: dict[str, Any]) -> None:
    _safe_path(root, journal_path, "transaction journal", leaf_may_be_missing=True)
    payload = _json_bytes(journal)
    temporary = _safe_path(
        root,
        _journal_temporary_path(journal_path),
        "transaction journal-write path",
        leaf_may_be_missing=True,
    )
    _discard_unreferenced_artifact(root, temporary, "transaction journal-write path")
    try:
        with temporary.open("xb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        _fsync_directory(temporary.parent)
        _replace(temporary, journal_path)
    finally:
        temporary.unlink(missing_ok=True)


def _load_journal(root: Path, journal_path: Path) -> dict[str, Any]:
    journal_path = _safe_path(root, journal_path, "transaction journal", leaf_may_be_missing=False)
    try:
        value = json.loads(journal_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise PairTransactionError(f"transaction journal is unreadable: {error}") from error
    if (
        not isinstance(value, dict)
        or value.get("schemaVersion") != SCHEMA_VERSION
        or value.get("phase") not in {"prepared", "committing", "committed"}
        or not isinstance(value.get("targets"), list)
        or len(value["targets"]) != 2
    ):
        raise PairTransactionError("transaction journal is malformed")
    return value


def _matches(path: Path, expected: dict[str, Any] | None) -> bool:
    actual = _file_fingerprint(path)
    return actual == expected


def _record_path(root: Path, record: dict[str, Any], field: str) -> Path:
    value = record.get(field)
    if not isinstance(value, str) or not value:
        raise PairTransactionError(f"transaction target has no {field}")
    return _safe_path(root, Path(value), f"transaction {field}", leaf_may_be_missing=True)


def _validated_records(
    root: Path,
    journal: dict[str, Any],
    expected_targets: Iterable[Path],
) -> list[dict[str, Any]]:
    records = journal["targets"]
    targets = [_lexical(path) for path in expected_targets]
    if len(targets) != 2 or targets[0] == targets[1]:
        raise PairTransactionError("pair transaction requires two distinct targets")
    for position, (record, expected) in enumerate(zip(records, targets, strict=True)):
        if not isinstance(record, dict):
            raise PairTransactionError(f"transaction target {position} is malformed")
        actual = _record_path(root, record, "path")
        if actual != expected:
            raise PairTransactionError("transaction journal target binding is stale")
        _record_path(root, record, "temporaryPath")
        _record_path(root, record, "backupPath")
        _record_path(root, record, "backupTemporaryPath")
        old = record.get("old")
        new = record.get("new")
        if old is not None and (
            not isinstance(old, dict)
            or set(old) != {"byteLength", "sha256"}
        ):
            raise PairTransactionError("transaction old fingerprint is malformed")
        if not isinstance(new, dict) or set(new) != {"byteLength", "sha256"}:
            raise PairTransactionError("transaction new fingerprint is malformed")
    return records


def _discard_unreferenced_artifact(root: Path, path: Path, label: str) -> None:
    """Remove a transaction-owned non-live artifact regardless of its bytes.

    Prepared new files and backup-copy staging files are never rollback inputs
    until their exact SHA has been verified.  Their contents may consequently
    be partial after ``os._exit``.  The path itself remains strictly confined
    and must be a stable regular non-reparse file before it can be discarded.
    """

    path = _safe_path(root, path, label, leaf_may_be_missing=True)
    if not path.exists():
        return
    _file_fingerprint(path)
    _unlink(path)


def recover_pair(
    *,
    root: Path,
    journal_path: Path,
    first_path: Path,
    second_path: Path,
) -> str:
    """Recover one fixed pair. Returns ``none``, ``forward`` or ``rollback``."""

    root = _lexical(root)
    journal_path = _lexical(journal_path)
    first_path = _safe_path(root, first_path, "first pair target", leaf_may_be_missing=True)
    second_path = _safe_path(root, second_path, "second pair target", leaf_may_be_missing=True)
    _discard_unreferenced_artifact(
        root,
        _journal_temporary_path(journal_path),
        "transaction journal-write path",
    )
    if not journal_path.exists():
        return "none"
    journal = _load_journal(root, journal_path)
    records = _validated_records(root, journal, (first_path, second_path))

    # A complete exact new pair is always safe to finish forward, regardless
    # of the last durable phase marker.
    if all(_matches(_record_path(root, record, "path"), record["new"]) for record in records):
        for record in records:
            backup = _record_path(root, record, "backupPath")
            temporary = _record_path(root, record, "temporaryPath")
            backup_temporary = _record_path(root, record, "backupTemporaryPath")
            if backup.exists() and not _matches(backup, record.get("old")):
                raise PairTransactionError("transaction backup bytes are unknown during forward recovery")
            if temporary.exists() and not _matches(temporary, record["new"]):
                raise PairTransactionError("transaction temporary bytes are unknown during forward recovery")
            _unlink(backup)
            _unlink(temporary)
            _discard_unreferenced_artifact(
                root, backup_temporary, "transaction backup-copy staging path"
            )
        _unlink(journal_path)
        return "forward"

    # Otherwise restore every old target exactly.  Validate the entire rollback
    # plan before changing either path, so an unknown byte cannot produce a
    # second partial state.
    rollback_sources: list[tuple[dict[str, Any], Path | None]] = []
    for record in records:
        target = _record_path(root, record, "path")
        backup = _record_path(root, record, "backupPath")
        old = record.get("old")
        if old is None:
            current = _file_fingerprint(target)
            if current not in (None, record["new"]):
                raise PairTransactionError("new-only target contains unknown bytes during rollback")
            rollback_sources.append((record, None))
            continue
        if _matches(backup, old):
            rollback_sources.append((record, backup))
        elif _matches(target, old):
            rollback_sources.append((record, target))
        else:
            raise PairTransactionError("old target cannot be reconstructed from live/backup bytes")

    for record, source in rollback_sources:
        target = _record_path(root, record, "path")
        backup = _record_path(root, record, "backupPath")
        temporary = _record_path(root, record, "temporaryPath")
        backup_temporary = _record_path(root, record, "backupTemporaryPath")
        if source is None:
            if target.exists():
                _unlink(target)
        elif source == backup:
            _discard_unreferenced_artifact(
                root, backup_temporary, "transaction rollback-copy staging path"
            )
            _copy_exact(backup, target, backup_temporary, record["old"])
            if not _matches(target, record["old"]):
                raise PairTransactionError("restored rollback target failed its SHA barrier")
        # If the live target already is old, only an exact old backup may be
        # removed.  Anything else was rejected above.
        if backup.exists():
            if not _matches(backup, record.get("old")):
                raise PairTransactionError("rollback backup changed before cleanup")
            _unlink(backup)
        _discard_unreferenced_artifact(root, temporary, "transaction prepared-new path")
        _discard_unreferenced_artifact(
            root, backup_temporary, "transaction backup-copy staging path"
        )
    if not all(
        _matches(_record_path(root, record, "path"), record.get("old"))
        for record in records
    ):
        raise PairTransactionError("rolled-back pair failed its final old-byte barrier")
    _unlink(journal_path)
    return "rollback"


def publish_pair(
    *,
    root: Path,
    journal_path: Path,
    first_path: Path,
    first_payload: bytes,
    second_path: Path,
    second_payload: bytes,
    transaction_name: str,
    first_expected_current: dict[str, Any] | None | object = _EXPECTED_CURRENT_UNSET,
    second_expected_current: dict[str, Any] | None | object = _EXPECTED_CURRENT_UNSET,
) -> None:
    """Recover any prior attempt, then publish two files as one durable unit."""

    root = _lexical(root)
    first_path = _safe_path(root, first_path, "first pair target", leaf_may_be_missing=True)
    second_path = _safe_path(root, second_path, "second pair target", leaf_may_be_missing=True)
    journal_path = _safe_path(root, journal_path, "transaction journal", leaf_may_be_missing=True)
    if first_path == second_path:
        raise PairTransactionError("pair transaction targets must be distinct")
    recover_pair(
        root=root,
        journal_path=journal_path,
        first_path=first_path,
        second_path=second_path,
    )

    transaction_id = uuid.uuid4().hex
    targets: list[dict[str, Any]] = []
    for label, target, payload, expected_current in (
        ("first", first_path, first_payload, first_expected_current),
        ("second", second_path, second_payload, second_expected_current),
    ):
        _safe_path(root, target, f"{label} pair target", leaf_may_be_missing=True)
        temporary = target.with_name(f".{target.name}.{transaction_id}.pair-new")
        backup = target.with_name(f".{target.name}.{transaction_id}.pair-old")
        backup_temporary = target.with_name(f".{target.name}.{transaction_id}.pair-old-copy")
        _safe_path(root, temporary, f"{label} pair temporary", leaf_may_be_missing=True)
        _safe_path(root, backup, f"{label} pair backup", leaf_may_be_missing=True)
        _safe_path(
            root,
            backup_temporary,
            f"{label} pair backup-copy temporary",
            leaf_may_be_missing=True,
        )
        if temporary.exists() or backup.exists() or backup_temporary.exists():
            raise PairTransactionError("fresh pair transaction path unexpectedly exists")
        old = _file_fingerprint(target)
        if expected_current is not _EXPECTED_CURRENT_UNSET:
            if expected_current is not None and (
                not isinstance(expected_current, dict)
                or set(expected_current) != {"byteLength", "sha256"}
            ):
                raise PairTransactionError(f"{label} expected-current fingerprint is malformed")
            if old != expected_current:
                raise PairTransactionError(f"{label} live target differs from the authorized current bytes")
        targets.append({
            "label": label,
            "path": str(target),
            "temporaryPath": str(temporary),
            "backupPath": str(backup),
            "backupTemporaryPath": str(backup_temporary),
            "old": old,
            "new": {"byteLength": len(payload), "sha256": _sha256_bytes(payload)},
        })

    journal = {
        "schemaVersion": SCHEMA_VERSION,
        "transactionName": transaction_name,
        "transactionId": transaction_id,
        "phase": "prepared",
        "targets": targets,
    }
    try:
        _write_journal(root, journal_path, journal)
        # No transaction-owned data file is created before the durable
        # prepared journal.  Thus every partial payload left by a hard exit is
        # discoverable and removable at the next entrance recovery.
        for record, payload in zip(targets, (first_payload, second_payload), strict=True):
            _write_file(_record_path(root, record, "temporaryPath"), payload)
        if not all(
            _matches(_record_path(root, record, "temporaryPath"), record["new"])
            for record in targets
        ):
            raise PairTransactionError("prepared new bytes failed their SHA barrier")
        journal["phase"] = "committing"
        _write_journal(root, journal_path, journal)
        for record in targets:
            target = _record_path(root, record, "path")
            backup = _record_path(root, record, "backupPath")
            backup_temporary = _record_path(root, record, "backupTemporaryPath")
            if record["old"] is not None:
                if not _matches(target, record["old"]):
                    raise PairTransactionError("live target changed before backup")
                _copy_exact(target, backup, backup_temporary, record["old"])
        for record in targets:
            temporary = _record_path(root, record, "temporaryPath")
            target = _record_path(root, record, "path")
            if not _matches(temporary, record["new"]):
                raise PairTransactionError("prepared new bytes changed before publication")
            _replace(temporary, target)
        if not all(_matches(_record_path(root, record, "path"), record["new"]) for record in targets):
            raise PairTransactionError("published pair bytes failed their final SHA barrier")
        journal["phase"] = "committed"
        _write_journal(root, journal_path, journal)
        recover_pair(
            root=root,
            journal_path=journal_path,
            first_path=first_path,
            second_path=second_path,
        )
    except BaseException:
        # Ordinary exceptions recover immediately.  A hard process exit leaves
        # the journal for the next entry point, which runs the same recovery.
        if journal_path.exists():
            recover_pair(
                root=root,
                journal_path=journal_path,
                first_path=first_path,
                second_path=second_path,
            )
        else:
            for record in targets:
                Path(record["temporaryPath"]).unlink(missing_ok=True)
                Path(record["backupTemporaryPath"]).unlink(missing_ok=True)
        raise
