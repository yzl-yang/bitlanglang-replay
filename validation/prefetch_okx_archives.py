"""Prefetch and strictly validate OKX monthly candle archives.

This helper is deliberately cache-only: it never writes history candle files
or ``public/data/history/index.json``.  It can therefore run alongside the
single-writer archive merge process.  Packages are visited in reverse symbol
order so a foreground merge (which uses ascending symbol order) is unlikely to
download the same package at the same time.
"""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import sys
from typing import Any

import backfill_okx_archives as archives


ROOT = Path(__file__).resolve().parents[1]
INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
REPORT_PATH = ROOT / "validation" / "reports" / "okx_archive_prefetch.json"


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def build_plan(
    index: dict[str, Any],
    requested_symbols: set[str],
) -> tuple[
    list[tuple[archives.Package, float]],
    list[dict[str, Any]],
    int,
    int,
]:
    jobs: list[dict[str, Any]] = []
    for base, record in sorted(index.get("symbols", {}).items()):
        if requested_symbols and base.upper() not in requested_symbols:
            continue
        frame = record.get("timeframes", {}).get("1m")
        if isinstance(frame, dict):
            jobs.extend(archives.archive_jobs_for_frame(base, frame))

    if not jobs:
        return [], [], 0, 0
    factors: dict[tuple[str, str], float] = {}
    for job in jobs:
        key = (str(job["marketSymbol"]), str(job["month"]))
        factor = float(job["priceFactor"])
        if not math.isfinite(factor) or factor <= 0:
            raise ValueError(f"invalid price factor for {key}: {factor}")
        previous = factors.setdefault(key, factor)
        if previous != factor:
            raise ValueError(f"conflicting price factors for {key}: {previous} != {factor}")

    instruments = archives.parse_instruments_response(
        archives.request_json(archives.INSTRUMENTS_URL)
    )
    packages, unavailable, query_count = archives.resolve_packages(jobs, instruments)
    plan: list[tuple[archives.Package, float]] = []
    for key, package in packages.items():
        if key not in factors:
            raise ValueError(f"resolved package was not requested: {key}")
        plan.append((package, factors[key]))
    plan.sort(key=lambda item: (item[0].market_symbol, item[0].month), reverse=True)
    return plan, unavailable, query_count, len(jobs)


def prefetch_one(package: archives.Package, price_factor: float) -> dict[str, Any]:
    stats: dict[str, Any] = {}
    payload, published = archives.load_validated_archive_payload(
        package, price_factor, stats=stats
    )
    return {
        "package": package.key,
        "source": "okx_spot" if package.inst_type == "SPOT" else "okx",
        "marketSymbol": package.market_symbol,
        "month": package.month,
        "instType": package.inst_type,
        "filename": package.filename,
        "url": package.url,
        "rawZipByteLength": len(payload),
        "rawZipSha256": hashlib.sha256(payload).hexdigest(),
        "bytes": len(payload),
        "published": published,
        **archives.strict_audit_stats(stats),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Cache-only prefetch of strictly validated OKX 1m monthly archives."
    )
    parser.add_argument("--symbols", nargs="*", help="optional bounded base-symbol list")
    parser.add_argument("--workers", type=int, default=4, help="bounded concurrent downloads")
    parser.add_argument("--dry-run", action="store_true", help="resolve manifests without ZIP downloads")
    parser.add_argument("--progress-every", type=int, default=25)
    args = parser.parse_args(argv)
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    if args.progress_every < 1:
        parser.error("--progress-every must be at least 1")

    index = read_json(INDEX_PATH)
    requested = {str(value).upper() for value in (args.symbols or [])}
    plan, unavailable, query_count, planned_jobs = build_plan(index, requested)
    results: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []

    if not args.dry_run:
        with ThreadPoolExecutor(max_workers=args.workers) as executor:
            futures = {
                executor.submit(prefetch_one, package, factor): package
                for package, factor in plan
            }
            for completed, future in enumerate(as_completed(futures), start=1):
                package = futures[future]
                try:
                    results.append(future.result())
                except (OSError, RuntimeError, ValueError) as error:
                    errors.append({"package": package.key, "error": str(error)})
                if completed % args.progress_every == 0 or completed == len(futures):
                    print(
                        json.dumps(
                            {
                                "completed": completed,
                                "total": len(futures),
                                "errors": len(errors),
                            },
                            ensure_ascii=False,
                        ),
                        file=sys.stderr,
                        flush=True,
                    )

    payload = {
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "dryRun": args.dry_run,
        "plannedJobs": planned_jobs,
        "packages": len(plan),
        "manifestQueries": query_count,
        "unavailable": len(unavailable),
        "completed": len(results),
        "downloaded": sum(int(row["published"]) for row in results),
        "cacheHits": sum(not bool(row["published"]) for row in results),
        "validatedBytes": sum(int(row["bytes"]) for row in results),
        "exactDuplicateRows": sum(int(row.get("exactDuplicateRows", 0)) for row in results),
        "exactReviewedConflictGroups": sum(
            int(row.get("exactReviewedConflictGroups", 0)) for row in results
        ),
        "exactReviewedConflictRowsCollapsed": sum(
            int(row.get("exactReviewedConflictRowsCollapsed", 0)) for row in results
        ),
        "legacySpotMissingQuoteVolumeRows": sum(
            int(row.get("legacySpotMissingQuoteVolumeRows", 0)) for row in results
        ),
        "exactReviewedPolicySha256": archives.exact_duplicate_policy.policy_sha256(),
        "exactReviewedEvidenceReportSha256": (
            archives.exact_duplicate_policy.evidence_sha256()
        ),
        "exactReviewedEvidenceBundleSha256": (
            archives.exact_duplicate_policy.evidence_bundle_sha256()
        ),
        "results": sorted(
            results, key=lambda row: (str(row.get("marketSymbol")), str(row.get("month")))
        ),
        "errorCount": len(errors),
        "statusCounts": dict(Counter("error" for _ in errors)),
        "errors": errors,
    }
    if not args.dry_run:
        archives.write_json_atomic(REPORT_PATH, payload)
    print(json.dumps(payload, ensure_ascii=False))
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
