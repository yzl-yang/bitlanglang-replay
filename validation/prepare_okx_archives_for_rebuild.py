"""Prepare official OKX monthly 1m archives for the local source rebuild.

This helper is intentionally separate from the candle merger.  It only
resolves and validates official OKX monthly ZIPs into the existing local cache;
it never edits ``public/data/history`` and never publishes anything.  A cache
file is considered usable only after the strict OKX archive parser accepts it.
"""

from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import backfill_okx_archives as archives  # noqa: E402
import rebuild_history_okx_first as rebuild  # noqa: E402


SOURCE_INDEX = ROOT / "public" / "data" / "history" / "index.json"
REPORT_PATH = ROOT / "validation" / "reports" / "okx_archive_prepare_for_rebuild.json"


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def parse_iso_ms(value: Any) -> int | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def requested_jobs(
    source_index: dict[str, Any],
    candidates: dict[str, dict[str, Any]],
    symbols: Iterable[str],
) -> list[dict[str, Any]]:
    jobs: list[dict[str, Any]] = []
    for base in sorted(set(symbols)):
        candidate = candidates.get(base)
        record = source_index.get("symbols", {}).get(base)
        frame = record.get("timeframes", {}).get("1m") if isinstance(record, dict) else None
        if candidate is None or not isinstance(frame, dict):
            continue
        start = int(candidate["listingMs"])
        end = parse_iso_ms(frame.get("end"))
        if end is None:
            continue
        synthetic = {
            "sourceSegments": [
                {
                    "source": candidate["source"],
                    "marketSymbol": candidate["marketSymbol"],
                    "priceFactor": candidate["priceFactor"],
                    "start": rebuild.iso_ms(start),
                    "end": rebuild.iso_ms(end + rebuild.MINUTE_MS),
                }
            ]
        }
        # The archive service is monthly.  Advancing the clock beyond the
        # source frame's last month lets us include that month when the official
        # package is already available, while clipRanges still stop at frame.end.
        jobs.extend(
            archives.archive_jobs_for_frame(
                base,
                synthetic,
                now_ms=end + 40 * 24 * 60 * 60 * 1000,
            )
        )
    return jobs


def download_one(package: archives.Package) -> dict[str, Any]:
    path = archives.cache_path(package)
    try:
        _, published = archives.load_validated_archive_payload(
            package,
            price_factor=1.0,
        )
        return {
            "marketSymbol": package.market_symbol,
            "month": package.month,
            "status": "downloaded" if published else "cached-validated",
            "bytes": path.stat().st_size,
            "path": str(path),
        }
    except (OSError, RuntimeError, ValueError, archives.ArchiveValidationError) as error:
        return {
            "marketSymbol": package.market_symbol,
            "month": package.month,
            "status": "error",
            "error": str(error),
            "path": str(path),
        }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--report", type=Path, default=REPORT_PATH)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    if not 1 <= args.workers <= 32:
        raise SystemExit("--workers must be between 1 and 32")
    symbols = {value.strip().upper() for item in args.symbols for value in item.split(",") if value.strip()}
    source_index = read_json(SOURCE_INDEX)
    candidates = rebuild.okx_contracts()
    jobs = requested_jobs(source_index, candidates, symbols)
    instruments = {
        str(candidate["marketSymbol"]).removesuffix("-SWAP")
        for candidate in candidates.values()
        if candidate.get("source") == "okx"
    }
    packages, unavailable, query_count = archives.resolve_packages(jobs, instruments)
    unique_packages = [packages[key] for key in sorted(packages)]
    results: list[dict[str, Any]] = []
    print(
        json.dumps(
            {
                "stage": "okx-archive-prepare",
                "jobs": len(jobs),
                "packages": len(unique_packages),
                "manifestQueries": query_count,
                "unavailable": len(unavailable),
                "workers": args.workers,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    with ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = [executor.submit(download_one, package) for package in unique_packages]
        for position, future in enumerate(as_completed(futures), start=1):
            result = future.result()
            results.append(result)
            if position == 1 or position % 25 == 0 or position == len(futures):
                print(
                    json.dumps(
                        {
                            "stage": "okx-archive-progress",
                            "completed": position,
                            "total": len(futures),
                            "errors": sum(item.get("status") == "error" for item in results),
                        },
                        ensure_ascii=False,
                    ),
                    flush=True,
                )
    errors = [item for item in results if item.get("status") == "error"]
    report = {
        "version": "okx-archive-prepare-v1",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "symbols": sorted(symbols),
        "jobCount": len(jobs),
        "packageCount": len(unique_packages),
        "manifestQueries": query_count,
        "unavailable": unavailable,
        "downloaded": sum(item.get("status") == "downloaded" for item in results),
        "cachedValidated": sum(item.get("status") == "cached-validated" for item in results),
        "errors": errors,
        "cacheRoot": str(archives.CACHE_ROOT),
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
