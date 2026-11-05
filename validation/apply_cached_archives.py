"""Publish prefetched Binance and OKX 1-minute archives in one frame pass.

This is deliberately an *offline apply gate*.  It never calls an instruments,
manifest, checksum, or archive network endpoint.  OKX manifests and ZIPs must
already be present in their validated cache layout; Binance packages must have
either a checksum-bound positive sidecar or an exact-key 404 sidecar.

For each base symbol all candidates are staged into one disk-backed SQLite
table, merged with the existing history exactly once, and checkpointed with the
index/report in a small recoverable transaction.  Existing history rows win.
Archive candidates from different source-segment identities may never share a
timestamp, even when their normalized OHLCV payloads happen to match.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import shutil
import sqlite3
import sys
import tempfile
import zipfile
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import backfill_binance_archives as binance  # noqa: E402
import backfill_okx_archives as okx  # noqa: E402
import repair_history_gaps as repair  # noqa: E402
import stream_history_merge as stream_merge  # noqa: E402


INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
REPORT_PATH = ROOT / "validation" / "reports" / "combined_archive_apply.json"
JOURNAL_PATH = ROOT / "validation" / "reports" / ".combined_archive_transaction.json"
TIMEFRAME = "1m"
INTERVAL_MS = 60_000
SUPPORTED_SOURCES = {"binance", "binance_spot", "okx", "okx_spot"}


class OfflineCacheError(RuntimeError):
    """A required immutable cache artifact is absent or invalid."""


class SourcePartitionError(ValueError):
    """Source-segment ownership is overlapping or otherwise ambiguous."""


class CandidateConflictError(ValueError):
    """Two archive candidates claim one timestamp incompatibly."""


@dataclass(frozen=True)
class FramePlan:
    base: str
    frame: dict[str, Any]
    binance_jobs: list[dict[str, Any]]
    okx_jobs: list[dict[str, Any]]
    okx_packages: dict[tuple[str, str], okx.Package]
    manifest_queries: int


@dataclass(frozen=True)
class PreparedFrame:
    base: str
    history_path: Path
    staged_history: Path
    working_frame: dict[str, Any]
    report: dict[str, Any]


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json_atomic(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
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


def _json_temp(path: Path, value: Any) -> Path:
    """Fully fsync JSON beside its destination without publishing it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".checkpoint.tmp"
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


def _copy_backup(path: Path) -> tuple[Path | None, bool]:
    """Create a same-directory rollback copy and report prior existence."""
    if not path.exists():
        return None, False
    descriptor, name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".rollback"
    )
    os.close(descriptor)
    backup = Path(name)
    try:
        backup.unlink()
        try:
            os.link(path, backup)
        except OSError:
            shutil.copy2(path, backup)
        return backup, True
    except BaseException:
        backup.unlink(missing_ok=True)
        raise


def _restore(path: Path, backup: Path | None, existed: bool) -> None:
    if existed:
        if backup is None or not backup.exists():
            raise RuntimeError(f"rollback backup is missing for {path}")
        # Never consume the authoritative backup while recovery is in
        # progress. On Windows a later destination may still be locked; a
        # second invocation must be able to repeat every earlier restore.
        descriptor, temporary_name = tempfile.mkstemp(
            dir=path.parent, prefix=f".{path.name}.", suffix=".restore.tmp"
        )
        os.close(descriptor)
        temporary = Path(temporary_name)
        try:
            temporary.unlink()
            try:
                os.link(backup, temporary)
            except OSError:
                shutil.copy2(backup, temporary)
            os.replace(temporary, path)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
    else:
        path.unlink(missing_ok=True)


def recover_pending_transaction(journal_path: Path = JOURNAL_PATH) -> None:
    """Finish cleanup or roll back a checkpoint interrupted between replaces."""
    if not journal_path.is_file():
        return
    journal = read_json(journal_path)
    if not isinstance(journal, dict) or journal.get("version") != 1:
        raise RuntimeError(f"invalid combined-archive transaction journal: {journal_path}")
    files = journal.get("files")
    if not isinstance(files, list) or len(files) != 3:
        raise RuntimeError(f"invalid combined-archive transaction file set: {journal_path}")
    if journal.get("status") not in {"prepared", "committed"}:
        raise RuntimeError(f"invalid combined-archive transaction status: {journal_path}")
    validated: list[tuple[Path, Path | None, Path, bool]] = []
    destinations: set[Path] = set()
    for item in files:
        if not isinstance(item, dict) or set(item) != {
            "destination", "staged", "backup", "existed"
        }:
            raise RuntimeError(f"invalid rollback entry: {journal_path}")
        destination = Path(str(item["destination"]))
        staged = Path(str(item["staged"]))
        backup_value = item["backup"]
        backup = Path(str(backup_value)) if backup_value else None
        if (
            not destination.is_absolute()
            or not staged.is_absolute()
            or staged.parent != destination.parent
            or not staged.name.startswith(f".{destination.name}.")
            or type(item["existed"]) is not bool
            or (item["existed"] and backup is None)
            or (not item["existed"] and backup is not None)
            or (
                backup is not None
                and (
                    not backup.is_absolute()
                    or backup.parent != destination.parent
                    or not backup.name.startswith(f".{destination.name}.")
                    or not backup.name.endswith(".rollback")
                )
            )
            or destination in destinations
        ):
            raise RuntimeError(f"unsafe rollback entry: {journal_path}")
        destinations.add(destination)
        validated.append((destination, backup, staged, item["existed"]))

    committed = journal.get("status") == "committed"
    if not committed:
        for destination, backup, _staged, existed in validated:
            _restore(destination, backup, existed)
    for _destination, backup, staged, _existed in validated:
        if backup:
            backup.unlink(missing_ok=True)
        staged.unlink(missing_ok=True)
    journal_path.unlink(missing_ok=True)


def commit_checkpoint(
    prepared: PreparedFrame,
    index_path: Path,
    new_index: dict[str, Any],
    report_path: Path,
    report_payload: dict[str, Any],
    journal_path: Path,
) -> None:
    """Publish history/index/report with a fail-closed recovery journal."""
    history_path = prepared.history_path
    destinations = [history_path, index_path, report_path]
    staged = [prepared.staged_history]
    backups: list[tuple[Path | None, bool]] = []
    try:
        index_temp = _json_temp(index_path, new_index)
        staged.append(index_temp)
        report_temp = _json_temp(report_path, report_payload)
        staged.append(report_temp)
        for destination in destinations:
            destination.parent.mkdir(parents=True, exist_ok=True)
            backups.append(_copy_backup(destination))
        entries = [
            {
                "destination": str(destination),
                "staged": str(stage),
                "backup": str(backup) if backup else None,
                "existed": existed,
            }
            for destination, stage, (backup, existed) in zip(destinations, staged, backups)
        ]
        write_json_atomic(journal_path, {
            "version": 1,
            "status": "prepared",
            "base": prepared.base,
            "files": entries,
        })
        try:
            for stage, destination in zip(staged, destinations):
                os.replace(stage, destination)
            write_json_atomic(journal_path, {
                "version": 1,
                "status": "committed",
                "base": prepared.base,
                "files": entries,
            })
        except BaseException:
            # The journal remains prepared if its committed update failed.
            current = read_json(journal_path) if journal_path.exists() else {"status": "prepared"}
            if current.get("status") != "committed":
                try:
                    for destination, (backup, existed) in zip(destinations, backups):
                        _restore(destination, backup, existed)
                except BaseException:
                    # Keep the prepared journal plus any remaining backups for
                    # deterministic recovery on the next apply invocation.
                    raise
                else:
                    for backup, _ in backups:
                        if backup:
                            backup.unlink(missing_ok=True)
                    journal_path.unlink(missing_ok=True)
            raise
        cleanup_complete = True
        for backup, _ in backups:
            if backup:
                try:
                    backup.unlink(missing_ok=True)
                except OSError:
                    # A committed journal tells the next run to retry cleanup,
                    # never to roll back already-published files.
                    cleanup_complete = False
        if cleanup_complete:
            try:
                journal_path.unlink(missing_ok=True)
            except OSError:
                pass
    except BaseException:
        for stage in staged:
            stage.unlink(missing_ok=True)
        # If rollback succeeded synchronously, no stale journal is needed.
        if journal_path.exists():
            try:
                recover_pending_transaction(journal_path)
            except BaseException:
                # Preserve the journal/backups for the next invocation.
                pass
        else:
            # Backup preparation can fail before the journal exists.  Those
            # same-directory copies are not recovery evidence and must not be
            # orphaned.
            for backup, _ in backups:
                if backup:
                    try:
                        backup.unlink(missing_ok=True)
                    except OSError:
                        pass
        raise


def _manifest_path(payload: dict[str, Any], manifest_root: Path) -> Path:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return manifest_root / f"{hashlib.sha256(canonical).hexdigest()}.json"


def _read_manifest_only(payload: dict[str, Any], manifest_root: Path) -> Any:
    path = _manifest_path(payload, manifest_root)
    if not path.is_file():
        raise OfflineCacheError(f"OKX manifest cache is missing: {path}")
    try:
        value = read_json(path)
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
        raise OfflineCacheError(f"OKX manifest cache is invalid: {path}") from error
    if not isinstance(value, dict) or str(value.get("code")) != "0":
        raise OfflineCacheError(f"OKX manifest business response is invalid: {path}")
    return value


def resolve_okx_packages_cached(
    jobs: list[dict[str, Any]],
    manifest_root: Path = okx.MANIFEST_CACHE_ROOT,
) -> tuple[dict[tuple[str, str], okx.Package], int]:
    """Resolve every requested OKX package exclusively from manifest cache."""
    by_symbol: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for job in jobs:
        by_symbol[str(job["marketSymbol"])].append(job)
    packages: dict[tuple[str, str], okx.Package] = {}
    queries = 0
    for market_symbol, symbol_jobs in sorted(by_symbol.items()):
        families = {str(job["instFamily"]) for job in symbol_jobs}
        if len(families) != 1:
            raise SourcePartitionError(f"conflicting OKX families for {market_symbol}")
        family = next(iter(families))
        inst_types = {str(job.get("instType", "SWAP")) for job in symbol_jobs}
        if len(inst_types) != 1:
            raise SourcePartitionError(f"conflicting OKX instrument types for {market_symbol}")
        inst_type = next(iter(inst_types))
        desired = {str(job["month"]) for job in symbol_jobs}
        for months in okx.month_batches(desired):
            queries += 1
            request_payload = okx.download_payload(
                family,
                months,
                inst_type=inst_type,
                market_symbol=market_symbol,
            )
            response = _read_manifest_only(request_payload, manifest_root)
            try:
                returned = okx.parse_download_response(
                    response,
                    expected_family=family,
                    expected_market_symbol=market_symbol,
                    allowed_months=months,
                    expected_inst_type=inst_type,
                )
            except (OSError, RuntimeError, ValueError) as error:
                raise OfflineCacheError(
                    f"OKX manifest cache failed strict parsing for {market_symbol}/{months}"
                ) from error
            for package in returned:
                key = (market_symbol, package.month)
                previous = packages.get(key)
                if previous is not None and previous != package:
                    raise OfflineCacheError(f"conflicting cached OKX package: {key}")
                packages[key] = package
            missing = sorted(set(months) - {package.month for package in returned})
            if missing:
                raise OfflineCacheError(
                    f"OKX manifest lacks requested packages for {market_symbol}: {missing}"
                )
    return packages, queries


def _segment_identity(segment: dict[str, Any]) -> str:
    factor = float(segment.get("priceFactor", 1.0))
    if not math.isfinite(factor) or factor <= 0:
        raise SourcePartitionError(f"invalid source-segment price factor: {segment!r}")
    return f"{segment.get('source')}:{segment.get('marketSymbol')}:{factor:.17g}"


def validate_source_partition(frame: dict[str, Any]) -> None:
    """Require half-open source ownership to be unambiguous before staging."""
    requested_end = repair.parse_iso_ms(frame.get("requestedEnd"))
    end_fallback = requested_end + INTERVAL_MS if requested_end is not None else None
    ranges: list[tuple[int, int, str]] = []
    for segment in repair.frame_source_segments(frame):
        if str(segment.get("source")) not in SUPPORTED_SOURCES:
            continue
        start = repair.parse_iso_ms(segment.get("start"))
        end = repair.parse_iso_ms(segment.get("end")) or end_fallback
        if start is None or end is None or end <= start:
            raise SourcePartitionError(f"invalid archive source segment: {segment!r}")
        ranges.append((start, end, _segment_identity(segment)))
    ranges.sort(key=lambda item: (item[0], item[1], item[2]))
    for index, left in enumerate(ranges):
        for right in ranges[index + 1:]:
            if right[0] >= left[1]:
                break
            if right[2] != left[2]:
                raise SourcePartitionError(
                    "overlapping archive source segments: "
                    f"{left[2]} [{left[0]},{left[1]}) and "
                    f"{right[2]} [{right[0]},{right[1]})"
                )


def plan_frame(
    base: str,
    frame: dict[str, Any],
    *,
    now_ms: int | None = None,
    manifest_root: Path = okx.MANIFEST_CACHE_ROOT,
) -> FramePlan:
    validate_source_partition(frame)
    binance_jobs = binance.archive_jobs({**frame, "timeframe": TIMEFRAME}, now_ms)
    okx_jobs = okx.archive_jobs_for_frame(base, frame, now_ms)
    packages, query_count = resolve_okx_packages_cached(okx_jobs, manifest_root)
    return FramePlan(
        base=base,
        frame=frame,
        binance_jobs=binance_jobs,
        okx_jobs=okx_jobs,
        okx_packages=packages,
        manifest_queries=query_count,
    )


def _clips(ranges: Iterable[dict[str, Any]]) -> list[tuple[int, int]]:
    result: list[tuple[int, int]] = []
    for item in ranges:
        start, end = int(item["start"]), int(item["end"])
        if end <= start:
            raise SourcePartitionError(f"invalid archive clip range: {item!r}")
        result.append((start, end))
    return result


def _is_clipped(timestamp_s: int, clips: list[tuple[int, int]]) -> bool:
    value = timestamp_s * 1000
    return any(start <= value < end for start, end in clips)


def stage_candidates_strict(
    connection: sqlite3.Connection,
    rows: Iterable[dict[str, Any]],
    clip_ranges: Iterable[dict[str, Any]],
    *,
    source_identity: str,
    provenance: str,
) -> int:
    """Stage one strict package and reject cross-source timestamp collisions."""
    clips = _clips(clip_ranges)
    before = int(connection.execute("SELECT COUNT(*) FROM candidates").fetchone()[0])
    previous: int | None = None
    batch: list[tuple[int, str, str, str]] = []

    def flush_batch() -> None:
        if not batch:
            return
        placeholders = ",".join("?" for _ in batch)
        existing = {
            int(time): (str(payload), str(identity), str(existing_provenance))
            for time, payload, identity, existing_provenance in connection.execute(
                "SELECT time,payload,source_identity,provenance FROM candidates "
                f"WHERE time IN ({placeholders})",
                [item[0] for item in batch],
            )
        }
        pending: list[tuple[int, str, str, str]] = []
        for timestamp, payload, identity, row_provenance in batch:
            prior = existing.get(timestamp)
            if prior is None:
                pending.append((timestamp, payload, identity, row_provenance))
                continue
            if prior[1] != identity:
                raise CandidateConflictError(
                    f"cross-source candidate collision at {timestamp}: "
                    f"{prior[2]} vs {row_provenance}"
                )
            if prior[0] != payload:
                raise CandidateConflictError(
                    f"conflicting same-source candidate at {timestamp}: "
                    f"{prior[2]} vs {row_provenance}"
                )
            # Repeated exact ownership is harmless and remains one row.
        if pending:
            connection.executemany(
                "INSERT INTO candidates(time,payload,source_identity,provenance) "
                "VALUES (?,?,?,?)",
                pending,
            )
        batch.clear()

    connection.execute("SAVEPOINT archive_package")
    try:
        for row in rows:
            timestamp = stream_merge.candle_timestamp(row, "archive")
            if previous is not None and timestamp <= previous:
                raise ValueError("archive timestamps are not strictly increasing")
            previous = timestamp
            if not _is_clipped(timestamp, clips):
                continue
            payload = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
            batch.append((timestamp, payload, source_identity, provenance))
            if len(batch) >= stream_merge.SQLITE_BATCH_SIZE:
                flush_batch()
        flush_batch()
        connection.execute("RELEASE SAVEPOINT archive_package")
    except BaseException:
        connection.execute("ROLLBACK TO SAVEPOINT archive_package")
        connection.execute("RELEASE SAVEPOINT archive_package")
        raise
    after = int(connection.execute("SELECT COUNT(*) FROM candidates").fetchone()[0])
    return after - before


def _iter_binance_package(job: dict[str, Any]) -> tuple[Iterator[dict[str, Any]] | None, dict[str, Any]]:
    try:
        status = binance.load_cached_archive_status(
            str(job["source"]),
            str(job["marketSymbol"]),
            TIMEFRAME,
            str(job["month"]),
        )
    except (OSError, RuntimeError, ValueError) as error:
        raise OfflineCacheError(
            "Binance archive cache evidence failed for "
            f"{job.get('source')}:{job.get('marketSymbol')}:{job.get('month')}: {error}"
        ) from error
    if status.get("status") == "unavailable":
        return None, status
    if status.get("status") != "available" or not isinstance(status.get("payload"), bytes):
        raise OfflineCacheError(f"invalid Binance cache status for {job!r}")
    fallback = status.get("archiveFallback")
    if fallback is not None and (
        fallback != "official-daily-packages"
        or status.get("fallbackPolicy") != binance.DAILY_FALLBACK_POLICY
        or not isinstance(status.get("fallbackManifest"), str)
        or not str(status["fallbackManifest"]).strip()
        or not isinstance(status.get("dailyPackages"), int)
        or int(status["dailyPackages"]) < 1
        or not isinstance(status.get("candleRows"), int)
        or int(status["candleRows"]) < 1
    ):
        raise OfflineCacheError(f"invalid Binance archive fallback evidence for {job!r}")
    parsed_rows = binance.iter_archive(
        status["payload"], float(job["priceFactor"]), TIMEFRAME
    )
    if fallback is None:
        return iter(parsed_rows), status

    def checked_fallback_rows() -> Iterator[dict[str, Any]]:
        count = 0
        for row in parsed_rows:
            count += 1
            yield row
        if count != int(status["candleRows"]):
            raise OfflineCacheError(
                f"Binance daily fallback row-count mismatch for {job!r}: "
                f"expected {status['candleRows']}, parsed {count}"
            )

    return checked_fallback_rows(), status


def _iter_okx_package(
    job: dict[str, Any],
    package: okx.Package,
    cache_root: Path,
    stats: dict[str, Any],
) -> Iterator[dict[str, Any]]:
    path = okx.cache_path(package, cache_root)
    if not path.is_file():
        raise OfflineCacheError(f"OKX archive cache is missing: {path}")
    try:
        payload = path.read_bytes()
    except OSError as error:
        raise OfflineCacheError(f"OKX archive cache cannot be read: {path}") from error
    return iter(okx.iter_archive(payload, package, float(job["priceFactor"]), stats))


def _source_identity(job: dict[str, Any], source: str) -> str:
    return f"{source}:{job['marketSymbol']}:{float(job['priceFactor']):.17g}"


def _new_staged_history(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".combined.tmp"
    )
    os.close(descriptor)
    staged = Path(name)
    staged.unlink()
    if path.exists():
        try:
            os.link(path, staged)
        except OSError:
            shutil.copy2(path, staged)
    return staged


def okx_audit_aggregates(audits: list[dict[str, Any]]) -> dict[str, Any]:
    """Recompute frame/report aggregates only from complete per-package audits."""
    histogram: Counter[str] = Counter()
    totals = {
        "validatedPhysicalRows": 0,
        "validatedUniqueMinutes": 0,
        "exactDuplicateRows": 0,
        "exactReviewedConflictGroups": 0,
        "exactReviewedConflictRowsCollapsed": 0,
        "exactReviewedExceptionPackages": 0,
        "legacyMissingAuxVolumeRows": 0,
        "legacySpotMissingQuoteVolumeRows": 0,
    }
    for audit in audits:
        strict = okx.strict_audit_stats(audit)
        for key in (
            "validatedPhysicalRows",
            "validatedUniqueMinutes",
            "exactDuplicateRows",
            "exactReviewedConflictGroups",
            "exactReviewedConflictRowsCollapsed",
            "legacyMissingAuxVolumeRows",
            "legacySpotMissingQuoteVolumeRows",
        ):
            totals[key] += int(strict[key])
        totals["exactReviewedExceptionPackages"] += int(
            strict["exactReviewedExceptionApplied"]
        )
        for multiplicity, count in strict["timestampMultiplicityHistogram"].items():
            histogram[str(multiplicity)] += int(count)
    return {
        "okxPackageCount": len(audits),
        **totals,
        "timestampMultiplicityHistogram": dict(
            sorted(histogram.items(), key=lambda item: int(item[0]))
        ),
    }


def prepare_frame(
    plan: FramePlan,
    *,
    root: Path = ROOT,
    okx_cache_root: Path = okx.CACHE_ROOT,
) -> PreparedFrame:
    """Validate/stage all cached packages and build an unpublished history."""
    base, frame = plan.base, plan.frame
    working = copy.deepcopy(frame)
    history_path = okx.history_path(base, working, root)
    unavailable: list[dict[str, Any]] = []
    exact_duplicates = 0
    exact_reviewed_groups = 0
    exact_reviewed_rows_collapsed = 0
    legacy_missing_aux = 0
    legacy_spot_missing_quote = 0
    okx_package_audits: list[dict[str, Any]] = []
    daily_fallback_packages = 0
    daily_fallback_days = 0
    daily_fallback_evidence: list[dict[str, Any]] = []
    candidate_rows = 0
    staged_history: Path | None = None
    try:
        with stream_merge.candidate_store(history_path) as candidates:
            candidates.execute("ALTER TABLE candidates ADD COLUMN source_identity TEXT")
            candidates.execute("ALTER TABLE candidates ADD COLUMN provenance TEXT")
            for job in plan.binance_jobs:
                rows, status = _iter_binance_package(job)
                if rows is None:
                    unavailable.append({
                        "source": job["source"],
                        "marketSymbol": job["marketSymbol"],
                        "month": job["month"],
                        "url": status.get("url"),
                        "checkedAt": status.get("checkedAt"),
                        "reason": status.get("reason"),
                    })
                    continue
                if status.get("archiveFallback") == "official-daily-packages":
                    daily_fallback_packages += 1
                    daily_fallback_days += int(status["dailyPackages"])
                    daily_fallback_evidence.append({
                        "source": job["source"],
                        "marketSymbol": job["marketSymbol"],
                        "month": job["month"],
                        "manifest": status["fallbackManifest"],
                        "dailyPackages": status["dailyPackages"],
                        "candleRows": status["candleRows"],
                    })
                candidate_rows += stage_candidates_strict(
                    candidates,
                    rows,
                    job["clipRanges"],
                    source_identity=_source_identity(job, str(job["source"])),
                    provenance=f"{job['source']}:{job['marketSymbol']}:{job['month']}",
                )
            for job in plan.okx_jobs:
                key = (str(job["marketSymbol"]), str(job["month"]))
                package = plan.okx_packages.get(key)
                if package is None:
                    raise OfflineCacheError(f"resolved OKX package is missing: {key}")
                stats: dict[str, Any] = {}
                rows = _iter_okx_package(job, package, okx_cache_root, stats)
                candidate_rows += stage_candidates_strict(
                    candidates,
                    rows,
                    job["clipRanges"],
                    source_identity=_source_identity(
                        job, "okx_spot" if job.get("instType") == "SPOT" else "okx"
                    ),
                    provenance=(
                        f"{'okx_spot' if job.get('instType') == 'SPOT' else 'okx'}:"
                        f"{job['marketSymbol']}:{job['month']}"
                    ),
                )
                exact_duplicates += int(stats.get("exactDuplicateRows", 0))
                exact_reviewed_groups += int(stats.get("exactReviewedConflictGroups", 0))
                exact_reviewed_rows_collapsed += int(
                    stats.get("exactReviewedConflictRowsCollapsed", 0)
                )
                legacy_missing_aux += int(stats.get("legacyMissingAuxVolumeRows", 0))
                legacy_spot_missing_quote += int(
                    stats.get("legacySpotMissingQuoteVolumeRows", 0)
                )
                okx_package_audits.append({
                    "source": "okx_spot" if job.get("instType") == "SPOT" else "okx",
                    "marketSymbol": job["marketSymbol"],
                    "month": job["month"],
                    **okx.strict_audit_stats(stats),
                })

            staged_history = _new_staged_history(history_path)
            merged = stream_merge.merge_history_file(staged_history, candidates)

        okx_totals = okx_audit_aggregates(okx_package_audits)
        generated_at = datetime.now(timezone.utc).isoformat()
        if merged.total:
            working.update({
                "file": str(working.get("file") or f"/data/history/{base}/1m.json"),
                "count": merged.total,
                "start": repair.iso_ms(int(merged.first_time) * 1000),
                "end": repair.iso_ms(int(merged.last_time) * 1000),
            })
        else:
            working.update({
                "file": str(working.get("file") or f"/data/history/{base}/1m.json"),
                "count": 0,
            })
            working.pop("start", None)
            working.pop("end", None)
        if plan.binance_jobs:
            working["archiveBackfill"] = {
                "status": "complete",
                "generatedAt": generated_at,
                "archivesRequested": len(plan.binance_jobs),
                "archivesUnavailable": len(unavailable),
                "added": merged.added,
                "errors": [],
                "unavailable": unavailable[:100],
                "archiveFallbackPolicy": binance.DAILY_FALLBACK_POLICY,
                "archiveFallbackPackages": daily_fallback_packages,
                "archiveFallbackDailyPackages": daily_fallback_days,
                "archiveFallbacks": daily_fallback_evidence,
            }
        if plan.okx_jobs:
            working["okxArchiveBackfill"] = {
                "version": 3,
                "firstArchiveMonth": min(str(job["month"]) for job in plan.okx_jobs),
                "lastArchiveMonth": max(str(job["month"]) for job in plan.okx_jobs),
                "packageCount": len(plan.okx_jobs),
                "mergePolicy": "existing-row-wins",
                "archiveDuplicatePolicy": "ordinary-x2-byte-identical-plus-three-package-rest-replayed-exact",
                "exactReviewedPolicySha256": okx.exact_duplicate_policy.policy_sha256(),
                "exactReviewedEvidenceReportSha256": (
                    okx.exact_duplicate_policy.evidence_sha256()
                ),
                "exactReviewedEvidenceBundleSha256": (
                    okx.exact_duplicate_policy.evidence_bundle_sha256()
                ),
                "exactDuplicateRows": okx_totals["exactDuplicateRows"],
                "validatedPhysicalRows": okx_totals["validatedPhysicalRows"],
                "validatedUniqueMinutes": okx_totals["validatedUniqueMinutes"],
                "timestampMultiplicityHistogram": okx_totals[
                    "timestampMultiplicityHistogram"
                ],
                "exactReviewedConflictGroups": okx_totals[
                    "exactReviewedConflictGroups"
                ],
                "exactReviewedConflictRowsCollapsed": okx_totals[
                    "exactReviewedConflictRowsCollapsed"
                ],
                "exactReviewedExceptionPackages": okx_totals[
                    "exactReviewedExceptionPackages"
                ],
                "legacyAuxVolumePolicy": "accept-paired-exact-None",
                "legacyMissingAuxVolumeRows": okx_totals[
                    "legacyMissingAuxVolumeRows"
                ],
                "legacySpotMissingQuoteVolumeRows": okx_totals[
                    "legacySpotMissingQuoteVolumeRows"
                ],
                "packageAudits": okx_package_audits,
            }
        if merged.added:
            working.pop("coverageAudit", None)
        report = {
            "base": base,
            "status": "complete",
            "binanceArchivesRequested": len(plan.binance_jobs),
            "okxPackagesRequested": len(plan.okx_jobs),
            "manifestQueries": plan.manifest_queries,
            "unavailablePackages": len(unavailable),
            "missingPackages": 0,
            "existingRows": merged.existing,
            "candidateRows": candidate_rows,
            "addedRows": merged.added,
            "mergedRows": merged.total,
            "exactDuplicateRows": okx_totals["exactDuplicateRows"],
            "validatedPhysicalRows": okx_totals["validatedPhysicalRows"],
            "validatedUniqueMinutes": okx_totals["validatedUniqueMinutes"],
            "timestampMultiplicityHistogram": okx_totals[
                "timestampMultiplicityHistogram"
            ],
            "exactReviewedConflictGroups": okx_totals["exactReviewedConflictGroups"],
            "exactReviewedConflictRowsCollapsed": okx_totals[
                "exactReviewedConflictRowsCollapsed"
            ],
            "exactReviewedExceptionPackages": okx_totals[
                "exactReviewedExceptionPackages"
            ],
            "legacyMissingAuxVolumeRows": okx_totals["legacyMissingAuxVolumeRows"],
            "legacySpotMissingQuoteVolumeRows": okx_totals[
                "legacySpotMissingQuoteVolumeRows"
            ],
            "exactReviewedPolicySha256": okx.exact_duplicate_policy.policy_sha256(),
            "exactReviewedEvidenceReportSha256": (
                okx.exact_duplicate_policy.evidence_sha256()
            ),
            "exactReviewedEvidenceBundleSha256": (
                okx.exact_duplicate_policy.evidence_bundle_sha256()
            ),
            "okxPackageAudits": okx_package_audits,
            "dailyFallbackPackages": daily_fallback_packages,
            "dailyFallbackDailyPackages": daily_fallback_days,
            "errors": [],
        }
        return PreparedFrame(base, history_path, staged_history, working, report)
    except BaseException:
        if staged_history is not None:
            staged_history.unlink(missing_ok=True)
        raise


def audit_frame(
    plan: FramePlan,
    *,
    root: Path = ROOT,
    okx_cache_root: Path = okx.CACHE_ROOT,
) -> dict[str, Any]:
    """Strictly parse/stage caches and scan history without publishing files."""
    unavailable = 0
    candidate_rows = 0
    exact_duplicates = 0
    exact_reviewed_groups = 0
    exact_reviewed_rows_collapsed = 0
    legacy_missing_aux = 0
    legacy_spot_missing_quote = 0
    okx_package_audits: list[dict[str, Any]] = []
    daily_fallback_packages = 0
    daily_fallback_days = 0
    history_path = okx.history_path(plan.base, plan.frame, root)
    existing_stats = stream_merge.scan_history_file(history_path)
    # The temporary directory is outside the history tree and is removed even
    # after a parser/collision failure.  This exercises the exact apply-stage
    # conflict contract without producing a merged history or persistent DB.
    with tempfile.TemporaryDirectory(prefix="combined-archive-audit-") as directory:
        audit_destination = Path(directory) / "audit.json"
        with stream_merge.candidate_store(audit_destination) as candidates:
            candidates.execute("ALTER TABLE candidates ADD COLUMN source_identity TEXT")
            candidates.execute("ALTER TABLE candidates ADD COLUMN provenance TEXT")
            for job in plan.binance_jobs:
                rows, status = _iter_binance_package(job)
                if rows is None:
                    unavailable += 1
                    continue
                if status.get("archiveFallback") == "official-daily-packages":
                    daily_fallback_packages += 1
                    daily_fallback_days += int(status["dailyPackages"])
                candidate_rows += stage_candidates_strict(
                    candidates,
                    rows,
                    job["clipRanges"],
                    source_identity=_source_identity(job, str(job["source"])),
                    provenance=f"{job['source']}:{job['marketSymbol']}:{job['month']}",
                )
            for job in plan.okx_jobs:
                key = (str(job["marketSymbol"]), str(job["month"]))
                package = plan.okx_packages.get(key)
                if package is None:
                    raise OfflineCacheError(f"resolved OKX package is missing: {key}")
                stats: dict[str, Any] = {}
                rows = _iter_okx_package(job, package, okx_cache_root, stats)
                candidate_rows += stage_candidates_strict(
                    candidates,
                    rows,
                    job["clipRanges"],
                    source_identity=_source_identity(
                        job, "okx_spot" if job.get("instType") == "SPOT" else "okx"
                    ),
                    provenance=(
                        f"{'okx_spot' if job.get('instType') == 'SPOT' else 'okx'}:"
                        f"{job['marketSymbol']}:{job['month']}"
                    ),
                )
                exact_duplicates += int(stats.get("exactDuplicateRows", 0))
                exact_reviewed_groups += int(stats.get("exactReviewedConflictGroups", 0))
                exact_reviewed_rows_collapsed += int(
                    stats.get("exactReviewedConflictRowsCollapsed", 0)
                )
                legacy_missing_aux += int(stats.get("legacyMissingAuxVolumeRows", 0))
                legacy_spot_missing_quote += int(
                    stats.get("legacySpotMissingQuoteVolumeRows", 0)
                )
                okx_package_audits.append({
                    "source": "okx_spot" if job.get("instType") == "SPOT" else "okx",
                    "marketSymbol": job["marketSymbol"],
                    "month": job["month"],
                    **okx.strict_audit_stats(stats),
                })
    okx_totals = okx_audit_aggregates(okx_package_audits)
    return {
        "base": plan.base,
        "status": "planned",
        "binanceArchivesRequested": len(plan.binance_jobs),
        "okxPackagesRequested": len(plan.okx_jobs),
        "manifestQueries": plan.manifest_queries,
        "unavailablePackages": unavailable,
        "missingPackages": 0,
        "existingRows": existing_stats.count,
        "candidateRows": candidate_rows,
        "addedRows": 0,
        "mergedRows": existing_stats.count,
        "exactDuplicateRows": okx_totals["exactDuplicateRows"],
        "validatedPhysicalRows": okx_totals["validatedPhysicalRows"],
        "validatedUniqueMinutes": okx_totals["validatedUniqueMinutes"],
        "timestampMultiplicityHistogram": okx_totals["timestampMultiplicityHistogram"],
        "exactReviewedConflictGroups": okx_totals["exactReviewedConflictGroups"],
        "exactReviewedConflictRowsCollapsed": okx_totals[
            "exactReviewedConflictRowsCollapsed"
        ],
        "exactReviewedExceptionPackages": okx_totals[
            "exactReviewedExceptionPackages"
        ],
        "legacyMissingAuxVolumeRows": okx_totals["legacyMissingAuxVolumeRows"],
        "legacySpotMissingQuoteVolumeRows": okx_totals[
            "legacySpotMissingQuoteVolumeRows"
        ],
        "exactReviewedPolicySha256": okx.exact_duplicate_policy.policy_sha256(),
        "exactReviewedEvidenceReportSha256": okx.exact_duplicate_policy.evidence_sha256(),
        "exactReviewedEvidenceBundleSha256": (
            okx.exact_duplicate_policy.evidence_bundle_sha256()
        ),
        "okxPackageAudits": okx_package_audits,
        "dailyFallbackPackages": daily_fallback_packages,
        "dailyFallbackDailyPackages": daily_fallback_days,
        "errors": [],
    }


def failed_report(
    base: str,
    frame: dict[str, Any],
    error: BaseException,
    plan: FramePlan | None = None,
) -> dict[str, Any]:
    text = f"{type(error).__name__}: {error}"
    missing = int(isinstance(error, OfflineCacheError))
    return {
        "base": base,
        "status": "fatal",
        "binanceArchivesRequested": len(plan.binance_jobs) if plan else 0,
        "okxPackagesRequested": len(plan.okx_jobs) if plan else 0,
        "manifestQueries": plan.manifest_queries if plan else 0,
        "unavailablePackages": 0,
        "missingPackages": missing,
        "existingRows": int(frame.get("count") or 0),
        "candidateRows": 0,
        "addedRows": 0,
        "mergedRows": int(frame.get("count") or 0),
        "exactDuplicateRows": 0,
        "validatedPhysicalRows": 0,
        "validatedUniqueMinutes": 0,
        "timestampMultiplicityHistogram": {},
        "exactReviewedConflictGroups": 0,
        "exactReviewedConflictRowsCollapsed": 0,
        "exactReviewedExceptionPackages": 0,
        "legacyMissingAuxVolumeRows": 0,
        "legacySpotMissingQuoteVolumeRows": 0,
        "exactReviewedPolicySha256": okx.exact_duplicate_policy.policy_sha256(),
        "exactReviewedEvidenceReportSha256": okx.exact_duplicate_policy.evidence_sha256(),
        "exactReviewedEvidenceBundleSha256": (
            okx.exact_duplicate_policy.evidence_bundle_sha256()
        ),
        "okxPackageAudits": [],
        "dailyFallbackPackages": 0,
        "dailyFallbackDailyPackages": 0,
        "errors": [text],
    }


def summarize(reports: list[dict[str, Any]], *, dry_run: bool) -> dict[str, Any]:
    return {
        "dryRun": dry_run,
        "plannedFrames": len(reports),
        "appliedFrames": sum(report.get("status") == "complete" for report in reports),
        "failedFrames": sum(report.get("status") == "fatal" for report in reports),
        "unavailablePackages": sum(int(report.get("unavailablePackages", 0)) for report in reports),
        "missingPackages": sum(int(report.get("missingPackages", 0)) for report in reports),
        "errors": sum(len(report.get("errors", [])) for report in reports),
        "candidateRows": sum(int(report.get("candidateRows", 0)) for report in reports),
        "validatedPhysicalRows": sum(
            int(report.get("validatedPhysicalRows", 0)) for report in reports
        ),
        "validatedUniqueMinutes": sum(
            int(report.get("validatedUniqueMinutes", 0)) for report in reports
        ),
        "exactDuplicateRows": sum(
            int(report.get("exactDuplicateRows", 0)) for report in reports
        ),
        "exactReviewedConflictGroups": sum(
            int(report.get("exactReviewedConflictGroups", 0)) for report in reports
        ),
        "exactReviewedConflictRowsCollapsed": sum(
            int(report.get("exactReviewedConflictRowsCollapsed", 0)) for report in reports
        ),
        "exactReviewedExceptionPackages": sum(
            int(report.get("exactReviewedExceptionPackages", 0)) for report in reports
        ),
        "legacyMissingAuxVolumeRows": sum(
            int(report.get("legacyMissingAuxVolumeRows", 0)) for report in reports
        ),
        "legacySpotMissingQuoteVolumeRows": sum(
            int(report.get("legacySpotMissingQuoteVolumeRows", 0)) for report in reports
        ),
        "exactReviewedPolicySha256": okx.exact_duplicate_policy.policy_sha256(),
        "exactReviewedEvidenceReportSha256": okx.exact_duplicate_policy.evidence_sha256(),
        "exactReviewedEvidenceBundleSha256": (
            okx.exact_duplicate_policy.evidence_bundle_sha256()
        ),
        "existingRows": sum(int(report.get("existingRows", 0)) for report in reports),
        "mergedRows": sum(int(report.get("mergedRows", 0)) for report in reports),
        "dailyFallbackPackages": sum(
            int(report.get("dailyFallbackPackages", 0)) for report in reports
        ),
        "dailyFallbackDailyPackages": sum(
            int(report.get("dailyFallbackDailyPackages", 0)) for report in reports
        ),
    }


def report_payload(reports: list[dict[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return {
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "summary": summarize(reports, dry_run=dry_run),
        "reports": reports,
    }


def run(
    *,
    symbols: Iterable[str] | None = None,
    dry_run: bool = False,
    root: Path = ROOT,
    index_path: Path = INDEX_PATH,
    report_path: Path = REPORT_PATH,
    journal_path: Path = JOURNAL_PATH,
    okx_cache_root: Path = okx.CACHE_ROOT,
    manifest_root: Path = okx.MANIFEST_CACHE_ROOT,
    now_ms: int | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if not dry_run:
        recover_pending_transaction(journal_path)
    elif journal_path.exists():
        raise RuntimeError("pending archive transaction requires a non-dry recovery run")
    index = read_json(index_path)
    wanted = {str(value).upper() for value in (symbols or [])}
    reports: list[dict[str, Any]] = []
    symbol_records = index.get("symbols")
    if not isinstance(symbol_records, dict):
        raise ValueError("history index is missing symbols")
    for base, record in sorted(symbol_records.items()):
        if wanted and str(base).upper() not in wanted:
            continue
        frame = record.get("timeframes", {}).get(TIMEFRAME) if isinstance(record, dict) else None
        if not isinstance(frame, dict):
            continue
        plan: FramePlan | None = None
        try:
            plan = plan_frame(
                str(base), frame, now_ms=now_ms, manifest_root=manifest_root
            )
            if dry_run:
                reports.append(audit_frame(plan, root=root, okx_cache_root=okx_cache_root))
                continue
            prepared = prepare_frame(plan, root=root, okx_cache_root=okx_cache_root)
            next_reports = [*reports, prepared.report]
            next_index = copy.deepcopy(index)
            next_index["symbols"][base]["timeframes"][TIMEFRAME] = prepared.working_frame
            next_index["generatedAt"] = datetime.now(timezone.utc).isoformat()
            commit_checkpoint(
                prepared,
                index_path,
                next_index,
                report_path,
                report_payload(next_reports),
                journal_path,
            )
            index = next_index
            reports = next_reports
        except Exception as error:
            reports.append(failed_report(str(base), frame, error, plan))
            if not dry_run:
                # Fatal frames still leave durable audit evidence; their
                # history and index frame have not been published.
                write_json_atomic(report_path, report_payload(reports))
    summary = summarize(reports, dry_run=dry_run)
    return summary, reports


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Apply prefetched Binance + OKX 1m archives without network access."
    )
    parser.add_argument("--symbols", nargs="*", help="optional bounded base-symbol list")
    parser.add_argument("--dry-run", action="store_true", help="strict read-only cache audit")
    parser.add_argument("--verbose", action="store_true", help="include per-frame audit reports")
    args = parser.parse_args()
    summary, reports = run(symbols=args.symbols, dry_run=args.dry_run)
    output: dict[str, Any] = dict(summary)
    if args.verbose:
        output["reports"] = reports
    print(json.dumps(output, ensure_ascii=False))
    if summary["errors"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
