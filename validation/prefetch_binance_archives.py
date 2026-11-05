"""Prefetch and strictly validate Binance one-minute archive history.

This command is deliberately cache-only: it reads the history index once and
never publishes candles, history metadata, or index changes.  Each package is
verified against Binance's checksum, checked for ZIP CRC errors, and fully
consumed by the strict OHLCV parser before it is counted as complete. Official
404s for immutable completed months are recorded as key-bound negative
sidecars so a later apply can distinguish proven absence from missing cache.
Nine exact legacy Spot month packages use checksum-bound official daily files
because their monthly candles are not anchored to UTC minute boundaries.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
import zipfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import backfill_binance_archives as archives  # noqa: E402


INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_TIMEFRAME = "1m"
DEFAULT_WORKERS = 4
MAX_WORKERS = 8
DEFAULT_PROGRESS_EVERY = 25
DETAIL_LIMIT = 100


@dataclass
class PrefetchJob:
    source: str
    market_symbol: str
    month: str
    price_factors: set[float] = field(default_factory=set)
    bases: set[str] = field(default_factory=set)

    @property
    def key(self) -> tuple[str, str, str]:
        return self.source, self.market_symbol, self.month


def read_index(path: Path = INDEX_PATH) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or not isinstance(value.get("symbols"), dict):
        raise ValueError("history index must contain a symbols object")
    return value


def build_jobs(
    index: dict[str, Any],
    timeframe: str = DEFAULT_TIMEFRAME,
    symbols: set[str] | None = None,
    now_ms: int | None = None,
) -> tuple[list[PrefetchJob], list[str]]:
    """Create a deterministic, package-deduplicated plan from one index read."""
    if timeframe != DEFAULT_TIMEFRAME:
        raise ValueError("the prefetch pipeline only accepts 1m archives")
    wanted = {item.upper() for item in (symbols or set())}
    selected_bases: list[str] = []
    jobs: dict[tuple[str, str, str], PrefetchJob] = {}
    records = index.get("symbols")
    if not isinstance(records, dict):
        raise ValueError("history index symbols must be an object")

    for base, record in sorted(records.items()):
        normalized_base = str(base).upper()
        if wanted and normalized_base not in wanted:
            continue
        if not isinstance(record, dict):
            continue
        timeframes = record.get("timeframes")
        frame = timeframes.get(timeframe) if isinstance(timeframes, dict) else None
        if not isinstance(frame, dict):
            continue
        selected_bases.append(normalized_base)
        for raw in archives.archive_jobs({**frame, "timeframe": timeframe}, now_ms):
            key = (
                str(raw["source"]),
                str(raw["marketSymbol"]),
                str(raw["month"]),
            )
            job = jobs.setdefault(
                key,
                PrefetchJob(
                    source=key[0],
                    market_symbol=key[1],
                    month=key[2],
                ),
            )
            factor = float(raw.get("priceFactor", 1.0))
            job.price_factors.add(factor)
            job.bases.add(normalized_base)

    return [jobs[key] for key in sorted(jobs)], selected_bases


def verify_zip_crc(payload: bytes) -> None:
    """Explicitly consume every ZIP member and fail on a CRC mismatch."""
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        bad_member = archive.testzip()
        if bad_member is not None:
            raise RuntimeError(f"ZIP CRC failed for {bad_member}")


def prefetch_one(job: PrefetchJob, timeframe: str = DEFAULT_TIMEFRAME) -> dict[str, Any]:
    """Download/reuse one package and fully validate it before success."""
    path = archives.cache_path(job.source, job.market_symbol, timeframe, job.month)
    existed = path.exists()
    previous_digest: str | None = None
    if existed:
        previous_digest = hashlib.sha256(path.read_bytes()).hexdigest()

    try:
        negative_path = archives.unavailable_sidecar_path(path)
        if negative_path.is_file():
            cached_status = archives.load_cached_archive_status(
                job.source,
                job.market_symbol,
                timeframe,
                job.month,
            )
            if cached_status.get("status") != "unavailable":
                raise RuntimeError("negative sidecar did not resolve to unavailable status")
            return {
                "status": "unavailable",
                "source": job.source,
                "marketSymbol": job.market_symbol,
                "month": job.month,
                "bases": sorted(job.bases),
                "error": str(cached_status["reason"]),
                "checkedAt": str(cached_status["checkedAt"]),
                "evidence": str(negative_path),
                "cachedEvidence": True,
            }
        # The repair-capable loader obtains the official checksum when the
        # local ZIP/sidecar pair is missing or invalid.
        archives.load_verified_archive(
            job.source,
            job.market_symbol,
            timeframe,
            job.month,
        )
        # Success means the subsequent apply can run with networking disabled:
        # re-open through the strict sidecar-only loader before parsing rows.
        monthly_payload, url = archives.load_cached_verified_archive(
            job.source,
            job.market_symbol,
            timeframe,
            job.month,
        )
        monthly_digest = hashlib.sha256(monthly_payload).hexdigest()
        fallback: dict[str, Any] | None = None
        payload = monthly_payload
        if archives.is_known_legacy_non_aligned_archive(
            job.source,
            job.market_symbol,
            timeframe,
            job.month,
            monthly_payload,
        ):
            fallback = archives.prepare_verified_daily_fallback(
                job.source,
                job.market_symbol,
                timeframe,
                job.month,
                monthly_payload,
                url,
            )
            cached_status = archives.load_cached_archive_status(
                job.source,
                job.market_symbol,
                timeframe,
                job.month,
            )
            if (
                cached_status.get("status") != "available"
                or cached_status.get("archiveFallback") != "official-daily-packages"
                or not isinstance(cached_status.get("payload"), bytes)
            ):
                raise RuntimeError("verified daily fallback did not reopen offline")
            payload = cached_status["payload"]
        payload_digest = hashlib.sha256(payload).hexdigest()
        verify_zip_crc(payload)

        factors = sorted(job.price_factors) or [1.0]
        candle_rows: int | None = None
        for factor in factors:
            # Exhaustion is intentional: errors in the final row must be fatal.
            parsed = sum(1 for _ in archives.iter_archive(payload, factor, timeframe))
            if candle_rows is None:
                candle_rows = parsed
            elif parsed != candle_rows:
                raise RuntimeError("archive row count changed across price-factor validation")

        result = {
            "status": (
                str(fallback["status"])
                if fallback is not None
                else ("cached" if existed and previous_digest == monthly_digest else "downloaded")
            ),
            "source": job.source,
            "marketSymbol": job.market_symbol,
            "month": job.month,
            "bases": sorted(job.bases),
            "candleRows": int(candle_rows or 0),
            "sha256": payload_digest,
            "monthlySha256": monthly_digest,
            "url": url,
        }
        if fallback is not None:
            result.update({
                "archiveFallback": "official-daily-packages",
                "fallbackPolicy": archives.DAILY_FALLBACK_POLICY,
                "fallbackManifest": fallback["manifest"],
                "dailyPackages": fallback["dailyPackages"],
                "cachedDailyPackages": fallback["cachedDailyPackages"],
                "downloadedDailyPackages": fallback["downloadedDailyPackages"],
            })
        return result
    except archives.ArchiveUnavailable as error:
        evidence_path = archives.write_unavailable_sidecar(
            job.source,
            job.market_symbol,
            timeframe,
            job.month,
            str(error),
        )
        return {
            "status": "unavailable",
            "source": job.source,
            "marketSymbol": job.market_symbol,
            "month": job.month,
            "bases": sorted(job.bases),
            "error": str(error),
            "evidence": str(evidence_path),
        }
    except Exception as error:  # one bad package must not discard other cache progress
        return {
            "status": "fatal",
            "source": job.source,
            "marketSymbol": job.market_symbol,
            "month": job.month,
            "bases": sorted(job.bases),
            "errorType": type(error).__name__,
            "error": str(error),
        }


def progress_line(done: int, total: int, counts: Counter[str]) -> str:
    return json.dumps(
        {
            "progress": {
                "done": done,
                "total": total,
                "cached": counts["cached"],
                "downloaded": counts["downloaded"],
                "unavailable": counts["unavailable"],
                "fatal": counts["fatal"],
            }
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )


def run_prefetch(
    jobs: list[PrefetchJob],
    timeframe: str,
    workers: int,
    progress_every: int = DEFAULT_PROGRESS_EVERY,
) -> tuple[list[dict[str, Any]], Counter[str]]:
    results: list[dict[str, Any]] = []
    counts: Counter[str] = Counter()
    total = len(jobs)
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="binance-archive") as pool:
        future_jobs = {pool.submit(prefetch_one, job, timeframe): job for job in jobs}
        for done, future in enumerate(as_completed(future_jobs), start=1):
            # prefetch_one normally converts package errors into results. This
            # guard preserves final exit-1 semantics for an unexpected worker
            # failure as well.
            try:
                result = future.result()
            except Exception as error:
                job = future_jobs[future]
                result = {
                    "status": "fatal",
                    "source": job.source,
                    "marketSymbol": job.market_symbol,
                    "month": job.month,
                    "bases": sorted(job.bases),
                    "errorType": type(error).__name__,
                    "error": str(error),
                }
            results.append(result)
            counts[str(result["status"])] += 1
            if done % progress_every == 0 or done == total:
                print(progress_line(done, total, counts), file=sys.stderr, flush=True)
    results.sort(key=lambda item: (
        str(item.get("source")),
        str(item.get("marketSymbol")),
        str(item.get("month")),
    ))
    return results, counts


def bounded_workers(value: str) -> int:
    parsed = int(value)
    if parsed < 1 or parsed > MAX_WORKERS:
        raise argparse.ArgumentTypeError(f"workers must be between 1 and {MAX_WORKERS}")
    return parsed


def positive_progress(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("progress-every must be at least 1")
    return parsed


def summary(
    *,
    dry_run: bool,
    timeframe: str,
    workers: int,
    requested_symbols: list[str],
    selected_bases: list[str],
    jobs: list[PrefetchJob],
    results: list[dict[str, Any]] | None = None,
    counts: Counter[str] | None = None,
) -> dict[str, Any]:
    outcome = counts or Counter()
    failures = [item for item in (results or []) if item.get("status") == "fatal"]
    unavailable = [item for item in (results or []) if item.get("status") == "unavailable"]
    fallbacks = [
        item for item in (results or [])
        if item.get("archiveFallback") == "official-daily-packages"
    ]
    return {
        "dryRun": dry_run,
        "status": "planned" if dry_run else ("failed" if outcome["fatal"] else "complete"),
        "timeframe": timeframe,
        "workers": workers,
        "requestedSymbols": requested_symbols,
        "selectedSymbols": len(selected_bases),
        "plannedPackages": len(jobs),
        "jobsBySource": dict(Counter(job.source for job in jobs)),
        "completedPackages": outcome["cached"] + outcome["downloaded"],
        "cachedPackages": outcome["cached"],
        "downloadedPackages": outcome["downloaded"],
        "unavailablePackages": outcome["unavailable"],
        "fatalPackages": outcome["fatal"],
        "archiveFallbackPackages": len(fallbacks),
        "archiveFallbackDailyPackages": sum(
            int(item.get("dailyPackages", 0)) for item in fallbacks
        ),
        "archiveFallbackDownloadedDailyPackages": sum(
            int(item.get("downloadedDailyPackages", 0)) for item in fallbacks
        ),
        "candleRowsValidated": sum(
            int(item.get("candleRows", 0)) for item in (results or [])
            if item.get("status") in {"cached", "downloaded"}
        ),
        "unavailableDetails": unavailable[:DETAIL_LIMIT],
        "fatalDetails": failures[:DETAIL_LIMIT],
        "archiveFallbackDetails": fallbacks[:DETAIL_LIMIT],
        "detailsTruncated": (
            len(unavailable) > DETAIL_LIMIT
            or len(failures) > DETAIL_LIMIT
            or len(fallbacks) > DETAIL_LIMIT
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Cache-only Binance official 1m archive prefetch with strict "
            "legacy daily fallback"
        ),
    )
    parser.add_argument(
        "--timeframe",
        choices=(DEFAULT_TIMEFRAME,),
        default=DEFAULT_TIMEFRAME,
        help="archive timeframe (default and only supported value: 1m)",
    )
    parser.add_argument("--symbols", nargs="*", help="optional bounded base-symbol list")
    parser.add_argument("--workers", type=bounded_workers, default=DEFAULT_WORKERS)
    parser.add_argument("--progress-every", type=positive_progress, default=DEFAULT_PROGRESS_EVERY)
    parser.add_argument("--dry-run", action="store_true", help="plan only; no network or cache writes")
    args = parser.parse_args()

    requested = sorted({str(item).upper() for item in (args.symbols or [])})
    try:
        # The index is intentionally read exactly once. No code path writes it.
        index = read_index()
        jobs, selected_bases = build_jobs(index, args.timeframe, set(requested))
        if args.dry_run:
            output = summary(
                dry_run=True,
                timeframe=args.timeframe,
                workers=args.workers,
                requested_symbols=requested,
                selected_bases=selected_bases,
                jobs=jobs,
            )
        else:
            results, counts = run_prefetch(
                jobs,
                args.timeframe,
                args.workers,
                args.progress_every,
            )
            output = summary(
                dry_run=False,
                timeframe=args.timeframe,
                workers=args.workers,
                requested_symbols=requested,
                selected_bases=selected_bases,
                jobs=jobs,
                results=results,
                counts=counts,
            )
    except Exception as error:
        output = {
            "dryRun": bool(args.dry_run),
            "status": "failed",
            "timeframe": args.timeframe,
            "workers": args.workers,
            "requestedSymbols": requested,
            "selectedSymbols": 0,
            "plannedPackages": 0,
            "completedPackages": 0,
            "cachedPackages": 0,
            "downloadedPackages": 0,
            "unavailablePackages": 0,
            "fatalPackages": 1,
            "fatalDetails": [{"errorType": type(error).__name__, "error": str(error)}],
        }

    print(json.dumps(output, ensure_ascii=False, separators=(",", ":")))
    if output.get("status") == "failed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
