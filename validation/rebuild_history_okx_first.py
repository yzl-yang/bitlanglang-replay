"""Stage an OKX-first replacement for static 1-minute history.

This is deliberately a staging tool.  It reads the existing immutable
history, downloads public candle responses into the existing local HTTP cache,
and writes a new v1 history tree under ``validation/staging``.  It never
publishes to the production site and never edits trade records or frontend
code.

For each requested range the builder first asks OKX for the exact minute page.
Only a successful empty/missing minute can leave the existing lower-priority
row in place.  A transport error, HTTP error, malformed payload, or rate limit
is recorded as unknown and aborts that symbol; it is never treated as proof
that OKX lacks data.

The first implementation uses existing local lower-priority rows as the
fallback payload.  Their source is retained in ``sourceSegments``.  The
adapter registry is broader than this first pass, so a later symbol can fetch
an official Gate, Bitget, KuCoin, or MEXC response when the current local
fallback does not contain the needed minute.
"""

from __future__ import annotations

import argparse
import copy
import heapq
import hashlib
import json
import os
import re
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Iterator

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import asset_identity  # noqa: E402
import backfill_okx_archives as okx_archives  # noqa: E402
import exchange_adapters as adapters  # noqa: E402
import validate_market as market  # noqa: E402
from stream_history_merge import iter_json_array  # noqa: E402


SOURCE_INDEX = ROOT / "public" / "data" / "history" / "index.json"
SOURCE_HISTORY_ROOT = ROOT / "public" / "data" / "history"
STAGE_ROOT = ROOT / "validation" / "staging" / "okx-first-rebuild"
STAGE_HISTORY_ROOT = STAGE_ROOT / "public" / "data" / "history"
PAGE_ROOT = STAGE_ROOT / "okx-pages"
OKX_ARCHIVE_ROOT = okx_archives.CACHE_ROOT
OKX_ARCHIVE_MANIFEST_ROOT = okx_archives.MANIFEST_CACHE_ROOT
OKX_ARCHIVE_PREPARE_REPORT = ROOT / "validation" / "reports" / "okx_archive_prepare_all.json"
REPORT_PATH = ROOT / "validation" / "reports" / "okx_first_rebuild.json"

MINUTE_MS = 60_000
SEGMENTATION_VERSION = 6
POLICY_NAME = "okx-first-exact-interval-fallback-v1"
STAGE_METADATA_VERSION = 2


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json_atomic(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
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


def iso_ms(value: int | None) -> str | None:
    return datetime.fromtimestamp(value / 1000, timezone.utc).isoformat() if value is not None else None


def floor_minute(value: int) -> int:
    return value - value % MINUTE_MS


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def source_path_for_frame(history_root: Path, base: str, frame: dict[str, Any]) -> Path:
    file_value = frame.get("file")
    expected = f"/data/history/{base}/1m.json"
    if file_value != expected:
        raise ValueError(f"{base}/1m has a non-canonical source file: {file_value!r}")
    path = (history_root / base / "1m.json").resolve()
    try:
        path.relative_to(history_root.resolve())
    except ValueError as error:
        raise ValueError(f"{base}/1m source path escapes history root") from error
    if not path.is_file():
        raise FileNotFoundError(path)
    return path


@lru_cache(maxsize=1)
def known_bad_okx_archive_keys() -> frozenset[tuple[str, str]]:
    """Return packages explicitly rejected by the latest prepare report."""

    if not OKX_ARCHIVE_PREPARE_REPORT.is_file():
        return frozenset()
    try:
        report = read_json(OKX_ARCHIVE_PREPARE_REPORT)
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError):
        return frozenset()
    errors = report.get("errors") if isinstance(report, dict) else None
    if not isinstance(errors, list):
        return frozenset()
    result: set[tuple[str, str]] = set()
    for error in errors:
        if not isinstance(error, dict):
            continue
        market_symbol = error.get("marketSymbol")
        month = error.get("month")
        if isinstance(market_symbol, str) and isinstance(month, str):
            result.add((market_symbol, month))
    return frozenset(result)


@lru_cache(maxsize=1)
def cached_okx_archive_packages() -> dict[tuple[str, str], okx_archives.Package]:
    """Index validated-manifest metadata for ZIPs already present locally.

    The archive bytes are validated again when a rebuild consumes them.  This
    catalog only connects a cached filename to the exact URL/package metadata
    needed by the existing strict OKX archive parser.
    """

    packages: dict[tuple[str, str], okx_archives.Package] = {}
    if not OKX_ARCHIVE_MANIFEST_ROOT.is_dir():
        return packages
    for manifest_path in sorted(OKX_ARCHIVE_MANIFEST_ROOT.glob("*.json")):
        try:
            payload = read_json(manifest_path)
        except (OSError, UnicodeError, ValueError, json.JSONDecodeError):
            continue
        data = payload.get("data") if isinstance(payload, dict) else None
        details = data.get("details") if isinstance(data, dict) else None
        if not isinstance(details, list):
            continue
        for detail in details:
            if not isinstance(detail, dict):
                continue
            detail_type = str(detail.get("instType") or "")
            groups = detail.get("groupDetails")
            if not isinstance(groups, list):
                continue
            for group in groups:
                if not isinstance(group, dict):
                    continue
                filename = group.get("filename")
                if not isinstance(filename, str):
                    continue
                match = re.fullmatch(r"(.+)-candlesticks-(\d{4}-\d{2})\.zip", filename)
                if match is None:
                    continue
                market_symbol, month = match.groups()
                inst_type = detail_type or ("SWAP" if market_symbol.endswith("-SWAP") else "SPOT")
                if inst_type not in {"SWAP", "SPOT"}:
                    continue
                if inst_type == "SWAP" and not market_symbol.endswith("-SWAP"):
                    continue
                if inst_type == "SPOT" and market_symbol.endswith("-SWAP"):
                    continue
                url = group.get("url")
                try:
                    size_mb = float(group.get("sizeMB"))
                except (TypeError, ValueError):
                    continue
                if not isinstance(url, str) or not url.startswith("https://") or size_mb < 0:
                    continue
                package = okx_archives.Package(
                    market_symbol=market_symbol,
                    inst_family=market_symbol.removesuffix("-SWAP") if inst_type == "SWAP" else market_symbol,
                    month=month,
                    filename=filename,
                    url=url,
                    size_mb=size_mb,
                    inst_type=inst_type,
                )
                if not okx_archives.cache_path(package, OKX_ARCHIVE_ROOT).is_file():
                    continue
                key = (market_symbol, month)
                if key in known_bad_okx_archive_keys():
                    continue
                previous = packages.get(key)
                if previous is not None and previous != package:
                    raise ValueError(f"conflicting cached OKX package metadata: {market_symbol}/{month}")
                packages[key] = package
    return packages


def okx_archive_specs(
    candidate: dict[str, Any],
    ranges: Iterable[tuple[int, int]],
) -> list[dict[str, Any]]:
    """Return cached OKX monthly packages and their exact clipped ranges."""

    source = str(candidate.get("source") or "")
    if source not in {"okx", "okx_spot"}:
        return []
    market_symbol = str(candidate.get("marketSymbol") or "")
    package_type = "SWAP" if source == "okx" else "SPOT"
    packages = cached_okx_archive_packages()
    result: list[dict[str, Any]] = []
    for package in packages.values():
        if package.market_symbol != market_symbol or package.inst_type != package_type:
            continue
        month_start, month_end = okx_archives.archive_month_bounds_ms(package.month)
        clips: list[tuple[int, int]] = []
        for start, end in ranges:
            clip_start, clip_end = max(int(start), month_start), min(int(end), month_end)
            if clip_end > clip_start:
                clips.append((clip_start, clip_end))
        if clips:
            result.append({"package": package, "clips": merge_ranges(clips)})
    return sorted(result, key=lambda item: item["package"].month)


def archive_coverage_ranges(specs: Iterable[dict[str, Any]]) -> list[tuple[int, int]]:
    ranges: list[tuple[int, int]] = []
    for spec in specs:
        package = spec["package"]
        month_start, month_end = okx_archives.archive_month_bounds_ms(package.month)
        for start, end in spec["clips"]:
            ranges.append((max(start, month_start), min(end, month_end)))
    return merge_ranges(ranges)


def subtract_ranges(
    ranges: Iterable[tuple[int, int]],
    covered: Iterable[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Subtract half-open validated archive intervals from API intervals."""

    covered_ranges = merge_ranges(covered)
    result: list[tuple[int, int]] = []
    for start, end in merge_ranges(ranges):
        cursor = start
        for cover_start, cover_end in covered_ranges:
            if cover_end <= cursor:
                continue
            if cover_start >= end:
                break
            if cover_start > cursor:
                result.append((cursor, min(cover_start, end)))
            cursor = max(cursor, cover_end)
            if cursor >= end:
                break
        if cursor < end:
            result.append((cursor, end))
    return merge_ranges(result)


def contract_from_segment(segment: Any, timestamp_ms: int, target_end_ms: int) -> dict[str, Any] | None:
    if not isinstance(segment, dict):
        return None
    start = parse_iso_ms(segment.get("start"))
    end = parse_iso_ms(segment.get("end"))
    if start is None or timestamp_ms < start or (end is not None and timestamp_ms >= end):
        return None
    if not isinstance(segment.get("source"), str) or not isinstance(segment.get("marketSymbol"), str):
        return None
    factor = float(segment.get("priceFactor", 1.0))
    return {
        "source": segment["source"],
        "marketSymbol": segment["marketSymbol"],
        "priceFactor": factor,
        "selectionReason": segment.get("selectionReason", "retained-existing-provenance"),
    }


def fallback_contract_at(
    frame: dict[str, Any],
    timestamp_ms: int,
    target_end_ms: int,
) -> dict[str, Any]:
    segments = frame.get("sourceSegments")
    if isinstance(segments, list):
        for segment in segments:
            found = contract_from_segment(segment, timestamp_ms, target_end_ms)
            if found is not None:
                return found
    source = str(frame.get("source") or "")
    symbol = str(frame.get("marketSymbol") or "")
    if not source or not symbol:
        raise ValueError(f"no fallback provenance for {iso_ms(timestamp_ms)}")
    return {
        "source": source,
        "marketSymbol": symbol,
        "priceFactor": float(frame.get("priceFactor", 1.0)),
        "selectionReason": "retained-existing-frame-provenance",
    }


def okx_contracts() -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for inst_type, source, suffix in (
        ("SWAP", "okx", "-USDT-SWAP"),
        ("SPOT", "okx_spot", "-USDT"),
    ):
        url = f"https://www.okx.com/api/v5/public/instruments?instType={inst_type}"
        payload = market.get_json(url)
        if not isinstance(payload, dict) or str(payload.get("code")) != "0":
            raise RuntimeError(f"OKX instrument discovery failed for {inst_type}: {payload!r}")
        for row in payload.get("data", []):
            if not isinstance(row, dict):
                continue
            market_symbol = str(row.get("instId") or "")
            if not market_symbol.endswith(suffix):
                continue
            base = market_symbol.split("-", 1)[0].upper()
            factor = asset_identity.candidate_price_factor(base, market_symbol)
            if factor is None:
                continue
            try:
                listing_ms = int(row.get("listTime"))
            except (TypeError, ValueError):
                listing_ms = 0
            if listing_ms <= 0:
                continue
            # A live OKX SWAP is the primary candidate.  Spot is only selected
            # when no compatible SWAP exists for the same workbook base.
            if base in result and result[base]["source"] == "okx":
                continue
            result[base] = {
                "source": source,
                "marketSymbol": market_symbol,
                "priceFactor": float(factor),
                "listingMs": listing_ms,
                "activeAtDiscovery": row.get("state") == "live",
                "historyCandidate": True,
            }

    # A currently delisted instrument can still have an official cached OKX
    # archive.  Use that archive only for its cached months; do not infer that
    # the exchange had a complete REST history merely because a ZIP exists.
    for (market_symbol, month), package in cached_okx_archive_packages().items():
        if package.inst_type == "SWAP":
            source = "okx"
            base = market_symbol.removesuffix("-SWAP").split("-", 1)[0].upper()
        else:
            source = "okx_spot"
            base = market_symbol.split("-", 1)[0].upper()
        if base in result:
            continue
        factor = asset_identity.candidate_price_factor(base, market_symbol)
        if factor is None:
            continue
        month_start, _ = okx_archives.archive_month_bounds_ms(month)
        result[base] = {
            "source": source,
            "marketSymbol": market_symbol,
            "priceFactor": float(factor),
            "listingMs": month_start,
            "activeAtDiscovery": False,
            "historyCandidate": True,
            "archiveOnly": True,
        }
    return result


def merge_ranges(ranges: Iterable[tuple[int, int]]) -> list[tuple[int, int]]:
    ordered = sorted((int(start), int(end)) for start, end in ranges if end > start)
    merged: list[list[int]] = []
    for start, end in ordered:
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return [(start, end) for start, end in merged]


def replace_ranges(
    frame: dict[str, Any],
    candidate: dict[str, Any],
    target_start_ms: int,
    target_end_exclusive_ms: int,
    range_start_ms: int | None,
    range_end_exclusive_ms: int | None,
) -> list[tuple[int, int]]:
    """Return old lower-priority intervals that OKX must be checked for."""

    check_start = max(target_start_ms, candidate["listingMs"])
    check_end = target_end_exclusive_ms
    if range_start_ms is not None:
        check_start = max(check_start, floor_minute(range_start_ms))
    if range_end_exclusive_ms is not None:
        check_end = min(check_end, floor_minute(range_end_exclusive_ms))
    if check_end <= check_start:
        return []

    segments = frame.get("sourceSegments")
    if not isinstance(segments, list) or not segments:
        return [(check_start, check_end)]
    ranges: list[tuple[int, int]] = []
    saw_valid_segment = False
    for segment in segments:
        if not isinstance(segment, dict):
            continue
        source = str(segment.get("source") or "")
        start = parse_iso_ms(segment.get("start"))
        end = parse_iso_ms(segment.get("end")) or target_end_exclusive_ms
        if start is None:
            continue
        saw_valid_segment = True
        # Existing OKX rows already satisfy the venue rule.  OKX spot is also
        # a valid OKX fallback when no swap row was selected for that interval.
        if source in {"okx", "okx_spot"}:
            continue
        start = max(start, check_start)
        end = min(end, check_end)
        if end > start:
            ranges.append((floor_minute(start), floor_minute(end)))
    # A valid frame whose entire checked interval is already OKX must not
    # trigger a needless full-range request.  Only an absent/unusable segment
    # map justifies checking the whole candidate interval.
    if not saw_valid_segment:
        return [(check_start, check_end)]
    return merge_ranges(ranges)


def page_ranges(start_ms: int, end_exclusive_ms: int, page_size: int) -> list[tuple[int, int]]:
    start_ms = floor_minute(start_ms)
    end_exclusive_ms = floor_minute(end_exclusive_ms)
    page_span = page_size * MINUTE_MS
    result: list[tuple[int, int]] = []
    cursor = start_ms
    while cursor < end_exclusive_ms:
        end = min(end_exclusive_ms, cursor + page_span)
        result.append((cursor, end))
        cursor = end
    return result


class RateLimiter:
    def __init__(self, rate_per_second: float) -> None:
        if rate_per_second <= 0:
            raise ValueError("rate_per_second must be positive")
        self.interval = 1.0 / rate_per_second
        self.lock = threading.Lock()
        self.next_allowed = 0.0

    def wait(self) -> None:
        with self.lock:
            now = time.monotonic()
            delay = max(0.0, self.next_allowed - now)
            self.next_allowed = max(now, self.next_allowed) + self.interval
        if delay:
            time.sleep(delay)


def page_path(base: str, url: str) -> Path:
    digest = hashlib.sha256(url.encode("utf-8")).hexdigest()
    return PAGE_ROOT / base / f"{digest}.json"


def load_page(path: Path) -> list[dict[str, float | int]] | None:
    if not path.is_file():
        return None
    try:
        payload = read_json(path)
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError):
        return None
    if not isinstance(payload, list):
        return None
    result: list[dict[str, float | int]] = []
    for row in payload:
        if not isinstance(row, dict) or not isinstance(row.get("time"), int):
            return None
        result.append(row)
    return result


def fetch_page(
    base: str,
    candidate: dict[str, Any],
    start_ms: int,
    end_ms: int,
    limiter: RateLimiter,
) -> dict[str, Any]:
    source = str(candidate["source"])
    url = adapters.history_url(
        source,
        str(candidate["marketSymbol"]),
        "1m",
        start_ms,
        end_ms - MINUTE_MS,
    )
    destination = page_path(base, url)
    cached = load_page(destination)
    if cached is not None:
        return {
            "base": base,
            "url": url,
            "path": str(destination),
            "start": start_ms,
            "end": end_ms,
            "rows": cached,
            "cached": True,
            "error": None,
        }
    limiter.wait()
    try:
        payload = market.get_json(url)
        parsed = adapters.parse_candles(source, payload)
        rows = [
            adapters.make_static_candle(row, float(candidate["priceFactor"]))
            for row in parsed
            if start_ms <= int(row["timestamp"]) < end_ms
        ]
        # A successful response may have real holes.  It must never return a
        # candle outside the requested page or duplicate a minute.
        if len(rows) > adapters.adapter_for(source).page_size:
            raise ValueError(f"{source} returned too many rows: {len(rows)}")
        write_json_atomic(destination, rows)
        return {
            "base": base,
            "url": url,
            "path": str(destination),
            "start": start_ms,
            "end": end_ms,
            "rows": rows,
            "cached": False,
            "error": None,
        }
    except (RuntimeError, TypeError, ValueError, KeyError) as error:
        return {
            "base": base,
            "url": url,
            "path": str(destination),
            "start": start_ms,
            "end": end_ms,
            "rows": [],
            "cached": False,
            "error": str(error),
        }


def fetch_pages(
    base: str,
    candidate: dict[str, Any],
    ranges: list[tuple[int, int]],
    workers: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    source = str(candidate["source"])
    jobs = [
        (start, end)
        for range_start, range_end in ranges
        for start, end in page_ranges(range_start, range_end, adapters.adapter_for(source).page_size)
    ]
    if not jobs:
        return [], []
    limiter = RateLimiter(8.0)
    results: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    print(json.dumps({"stage": f"{source}-pages", "base": base, "jobs": len(jobs), "workers": workers}, ensure_ascii=False), flush=True)
    with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
        future_map = {
            executor.submit(fetch_page, base, candidate, start, end, limiter): (start, end)
            for start, end in jobs
        }
        for position, future in enumerate(as_completed(future_map), start=1):
            start, end = future_map[future]
            result = future.result()
            results.append(result)
            if result.get("error"):
                errors.append({
                    "start": iso_ms(start),
                    "end": iso_ms(end - MINUTE_MS),
                    "url": result.get("url"),
                    "error": result.get("error"),
                })
            if position == 1 or position % 100 == 0 or position == len(jobs):
                empty = sum(not item.get("rows") and not item.get("error") for item in results)
                print(json.dumps({"stage": f"{source}-pages-progress", "base": base, "completed": position, "total": len(jobs), "emptySuccessfulPages": empty, "errors": len(errors)}, ensure_ascii=False), flush=True)
    return sorted(results, key=lambda item: (int(item["start"]), str(item["url"]))), errors


def iter_overlay_rows(
    pages: list[dict[str, Any]],
    target_start_ms: int,
    target_end_exclusive_ms: int,
) -> Iterator[dict[str, Any]]:
    previous: int | None = None
    for page in pages:
        rows = page.get("rows")
        if not isinstance(rows, list):
            continue
        for row in sorted(rows, key=lambda item: int(item["time"])):
            timestamp_ms = int(row["time"]) * 1000
            if not target_start_ms <= timestamp_ms < target_end_exclusive_ms:
                continue
            if previous == int(row["time"]):
                continue
            previous = int(row["time"])
            yield {
                "candle": row,
                "timeMs": timestamp_ms,
                "contract": {
                    "source": "okx",
                    "marketSymbol": str(page.get("marketSymbol") or ""),
                    "priceFactor": float(page.get("priceFactor", 1.0)),
                    "selectionReason": "okx-primary",
                },
            }


def page_rows_with_contract(
    pages: list[dict[str, Any]],
    candidate: dict[str, Any],
    target_start_ms: int,
    target_end_exclusive_ms: int,
) -> Iterator[dict[str, Any]]:
    previous: int | None = None
    for page in pages:
        rows = page.get("rows")
        if not isinstance(rows, list):
            continue
        for row in sorted(rows, key=lambda item: int(item["time"])):
            timestamp_ms = int(row["time"]) * 1000
            if not target_start_ms <= timestamp_ms < target_end_exclusive_ms:
                continue
            if previous == int(row["time"]):
                continue
            previous = int(row["time"])
            yield {
                "candle": row,
                "timeMs": timestamp_ms,
                "contract": {
                    "source": str(candidate["source"]),
                    "marketSymbol": str(candidate["marketSymbol"]),
                    "priceFactor": float(candidate["priceFactor"]),
                    "selectionReason": "okx-primary",
                },
            }


def archive_rows_with_contract(
    specs: list[dict[str, Any]],
    candidate: dict[str, Any],
    target_start_ms: int,
    target_end_exclusive_ms: int,
    stats: dict[str, int] | None = None,
) -> Iterator[dict[str, Any]]:
    """Stream strict-validated cached OKX archive rows for their clips."""

    for spec in specs:
        package: okx_archives.Package = spec["package"]
        payload = okx_archives.cache_path(package, OKX_ARCHIVE_ROOT).read_bytes()
        clips = spec["clips"]
        clip_index = 0
        if stats is not None:
            stats.setdefault("packages", 0)
            stats.setdefault("rows", 0)
        if stats is not None:
            stats["packages"] += 1
        for row in okx_archives.iter_archive(
            payload,
            package,
            float(candidate["priceFactor"]),
        ):
            timestamp_ms = int(row["time"]) * 1000
            while clip_index < len(clips) and timestamp_ms >= clips[clip_index][1]:
                clip_index += 1
            if clip_index >= len(clips):
                continue
            if timestamp_ms < target_start_ms or timestamp_ms >= target_end_exclusive_ms:
                continue
            if timestamp_ms < clips[clip_index][0]:
                continue
            if stats is not None:
                stats["rows"] += 1
            yield {
                "candle": dict(row),
                "timeMs": timestamp_ms,
                "contract": {
                    "source": str(candidate["source"]),
                    "marketSymbol": str(candidate["marketSymbol"]),
                    "priceFactor": float(candidate["priceFactor"]),
                    "selectionReason": "okx-primary",
                },
            }


def combined_overlay_rows(
    specs: list[dict[str, Any]],
    pages: list[dict[str, Any]],
    candidate: dict[str, Any],
    target_start_ms: int,
    target_end_exclusive_ms: int,
    archive_stats: dict[str, int] | None = None,
) -> Iterator[dict[str, Any]]:
    """Merge archive/API overlays and fail closed on conflicting duplicates."""

    streams: list[Iterator[dict[str, Any]]] = [
        archive_rows_with_contract(
            specs,
            candidate,
            target_start_ms,
            target_end_exclusive_ms,
            archive_stats,
        ),
        page_rows_with_contract(pages, candidate, target_start_ms, target_end_exclusive_ms),
    ]
    pending: dict[str, Any] | None = None
    for item in heapq.merge(*streams, key=lambda value: int(value["timeMs"])):
        if pending is None:
            pending = item
            continue
        if int(item["timeMs"]) == int(pending["timeMs"]):
            if item["candle"] != pending["candle"]:
                raise ValueError(
                    f"conflicting OKX overlay candles at {iso_ms(int(item['timeMs']))}"
                )
            # The archive stream is first, so equal API/archive rows retain
            # the official package's provenance deterministically.
            continue
        yield pending
        pending = item
    if pending is not None:
        yield pending


def iter_baseline_rows(
    path: Path,
    frame: dict[str, Any],
    target_start_ms: int,
    target_end_exclusive_ms: int,
) -> Iterator[dict[str, Any]]:
    previous: int | None = None
    for raw in iter_json_array(path):
        if not isinstance(raw, dict):
            raise ValueError(f"baseline row is not an object: {path}")
        try:
            timestamp = int(raw["time"])
            candle = {
                "time": timestamp,
                "open": float(raw["open"]),
                "high": float(raw["high"]),
                "low": float(raw["low"]),
                "close": float(raw["close"]),
                "volume": float(raw["volume"]),
            }
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(f"invalid baseline candle in {path}") from error
        if previous is not None and timestamp <= previous:
            raise ValueError(f"baseline candle order is not strictly increasing: {path}")
        previous = timestamp
        timestamp_ms = timestamp * 1000
        if target_start_ms <= timestamp_ms < target_end_exclusive_ms:
            yield {
                "candle": candle,
                "timeMs": timestamp_ms,
                "contract": fallback_contract_at(frame, timestamp_ms, target_end_exclusive_ms),
            }


def contract_key(contract: dict[str, Any]) -> tuple[str, str, float, str]:
    return (
        str(contract.get("source")),
        str(contract.get("marketSymbol")),
        float(contract.get("priceFactor", 1.0)),
        str(contract.get("selectionReason", "")),
    )


class StaticArrayWriter:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        self.handle = self.temporary.open("w", encoding="utf-8", newline="")
        self.first: int | None = None
        self.last: int | None = None
        self.count = 0
        self.gaps = 0
        self.missing_minutes = 0
        self.sources: list[dict[str, Any]] = []
        self.source_row_counts: dict[str, int] = {}
        self.previous_contract: dict[str, Any] | None = None
        self.segment_start: int | None = None
        self.segment_last: int | None = None
        self.handle.write("[")

    def _close_segment(self) -> None:
        if self.previous_contract is None or self.segment_start is None or self.segment_last is None:
            return
        segment = {
            **self.previous_contract,
            "start": iso_ms(self.segment_start),
            "end": iso_ms(self.segment_last * 1000 + MINUTE_MS),
        }
        if self.sources and self.sources[-1] == segment:
            return
        self.sources.append(segment)

    def add(self, row: dict[str, Any], contract: dict[str, Any]) -> None:
        timestamp = int(row["time"])
        if self.last is not None:
            delta = timestamp - self.last
            if delta <= 0:
                raise ValueError("rebuilt candles are not strictly increasing")
            if delta != 60:
                self.gaps += 1
                self.missing_minutes += max(0, delta // 60 - 1)
        if self.count:
            self.handle.write(",")
        self.handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")))
        source = str(contract.get("source") or "unknown")
        self.source_row_counts[source] = self.source_row_counts.get(source, 0) + 1
        if self.first is None:
            self.first = timestamp
        if (
            self.previous_contract is None
            or contract_key(self.previous_contract) != contract_key(contract)
            or self.segment_last is None
            or timestamp != self.segment_last + 60
        ):
            self._close_segment()
            self.previous_contract = dict(contract)
            self.segment_start = timestamp * 1000
        self.segment_last = timestamp
        self.last = timestamp
        self.count += 1

    def finish(self) -> dict[str, Any]:
        self._close_segment()
        self.handle.write("]")
        self.handle.flush()
        os.fsync(self.handle.fileno())
        self.handle.close()
        os.replace(self.temporary, self.path)
        return {
            "count": self.count,
            "start": iso_ms(self.first * 1000) if self.first is not None else None,
            "end": iso_ms(self.last * 1000) if self.last is not None else None,
            "gapCount": self.gaps,
            "missingMinutes": self.missing_minutes,
            "sourceSegments": self.sources,
            "sourceRowCounts": self.source_row_counts,
        }

    def abort(self) -> None:
        try:
            self.handle.close()
        finally:
            self.temporary.unlink(missing_ok=True)


def merge_rows(
    base_rows: Iterator[dict[str, Any]],
    overlay_rows: Iterator[dict[str, Any]],
    writer: StaticArrayWriter,
) -> dict[str, int]:
    overlay = next(overlay_rows, None)
    overlay_count = 0
    replaced_count = 0
    base_count = 0
    while True:
        baseline = next(base_rows, None)
        if baseline is None and overlay is None:
            break
        if baseline is None:
            assert overlay is not None
            writer.add(overlay["candle"], overlay["contract"])
            overlay_count += 1
            overlay = next(overlay_rows, None)
            continue
        base_count += 1
        base_time = int(baseline["timeMs"])
        while overlay is not None and int(overlay["timeMs"]) < base_time:
            writer.add(overlay["candle"], overlay["contract"])
            overlay_count += 1
            overlay = next(overlay_rows, None)
        if overlay is not None and int(overlay["timeMs"]) == base_time:
            writer.add(overlay["candle"], overlay["contract"])
            replaced_count += 1
            overlay_count += 1
            overlay = next(overlay_rows, None)
        else:
            writer.add(baseline["candle"], baseline["contract"])
    return {
        "baselineRows": base_count,
        "overlayRows": overlay_count,
        "replacedRows": replaced_count,
    }


def update_frame_metadata(
    old_frame: dict[str, Any],
    candidate: dict[str, Any],
    stats: dict[str, Any],
    pages: list[dict[str, Any]],
    ranges: list[tuple[int, int]],
    api_ranges: list[tuple[int, int]],
    archive_ranges: list[tuple[int, int]],
    archive_package_count: int,
) -> dict[str, Any]:
    frame = copy.deepcopy(old_frame)
    for key in (
        "segmentedBackfill",
        "archiveBackfill",
        "terminalBoundary",
        "terminalPromotion",
        "sourceBoundaryFallback",
        "derivedFrom",
        "derivationVersion",
        "outputByteLength",
        "outputSha256",
    ):
        frame.pop(key, None)
    frame.update(
        {
            "file": "/data/history/" + str(frame.get("file", "")).removeprefix("/data/history/")
            if isinstance(frame.get("file"), str)
            else old_frame.get("file"),
            "count": stats["count"],
            "start": stats["start"],
            "end": stats["end"],
            "source": stats["sourceSegments"][-1]["source"] if stats["sourceSegments"] else candidate["source"],
            "marketSymbol": stats["sourceSegments"][-1]["marketSymbol"] if stats["sourceSegments"] else candidate["marketSymbol"],
            "priceFactor": stats["sourceSegments"][-1]["priceFactor"] if stats["sourceSegments"] else candidate["priceFactor"],
            "sourceSelection": POLICY_NAME,
            "sourceSegmentationVersion": SEGMENTATION_VERSION,
            "sourceSegments": stats["sourceSegments"],
            "sourcePolicy": {
                "name": POLICY_NAME,
                "priority": list(adapters.SOURCE_ORDER),
                "checkedRanges": [
                    {"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)}
                    for start, end in ranges
                ],
                "apiRanges": [
                    {"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)}
                    for start, end in api_ranges
                ],
                "archiveRanges": [
                    {"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)}
                    for start, end in archive_ranges
                ],
                "okxPageCount": len(pages),
                "okxArchivePackageCount": archive_package_count,
                "archiveOnly": candidate.get("archiveOnly") is True,
                "fallbackRule": "only-successful-empty-or-missing-OKX-minute",
            },
            "coverageAudit": {
                "status": "complete",
                "remainingGaps": stats["gapCount"],
                "missingCandles": stats["missingMinutes"],
                "continuity": "continuous" if stats["gapCount"] == 0 else "documented-gaps",
            },
            "terminalCandidate": {
                "source": candidate["source"],
                "marketSymbol": candidate["marketSymbol"],
                "priceFactor": candidate["priceFactor"],
                "historyCandidate": True,
                "activeAtDiscovery": candidate.get("activeAtDiscovery") is True,
            },
        }
    )
    return frame


def rebuild_symbol(
    source_index: dict[str, Any],
    stage_index: dict[str, Any],
    base: str,
    candidates: dict[str, dict[str, Any]],
    *,
    workers: int,
    range_start_ms: int | None,
    range_end_exclusive_ms: int | None,
    dry_run: bool,
) -> dict[str, Any]:
    source_symbol = source_index.get("symbols", {}).get(base)
    if not isinstance(source_symbol, dict):
        raise ValueError(f"symbol is not in source index: {base}")
    source_frame = source_symbol.get("timeframes", {}).get("1m")
    if not isinstance(source_frame, dict):
        raise ValueError(f"{base}: missing 1m frame")
    candidate = candidates.get(base)
    if candidate is None:
        return {"base": base, "status": "no-okx-candidate", "ranges": [], "pages": 0}
    source_path = source_path_for_frame(SOURCE_HISTORY_ROOT, base, source_frame)
    target_start_ms = parse_iso_ms(source_frame.get("start"))
    target_last_ms = parse_iso_ms(source_frame.get("end"))
    if target_start_ms is None or target_last_ms is None:
        raise ValueError(f"{base}: invalid source frame boundaries")
    target_end_exclusive_ms = target_last_ms + MINUTE_MS
    ranges = replace_ranges(
        source_frame,
        candidate,
        target_start_ms,
        target_end_exclusive_ms,
        range_start_ms,
        range_end_exclusive_ms,
    )
    archive_specs = okx_archive_specs(candidate, ranges)
    archive_ranges = archive_coverage_ranges(archive_specs)
    api_ranges = (
        []
        if candidate.get("archiveOnly") is True
        else subtract_ranges(ranges, archive_ranges)
    )
    page_results: list[dict[str, Any]] = []
    page_errors: list[dict[str, Any]] = []
    if not dry_run:
        page_results, page_errors = fetch_pages(base, candidate, api_ranges, workers)
        if page_errors:
            return {
                "base": base,
                "status": "blocked-unknown-okx-response",
                "ranges": [{"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)} for start, end in ranges],
                "apiRanges": [
                    {"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)}
                    for start, end in api_ranges
                ],
                "archivePackages": len(archive_specs),
                "pages": len(page_results),
                "errors": page_errors,
            }
    if dry_run:
        return {
            "base": base,
            "status": "planned",
            "candidate": candidate,
            "ranges": [{"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)} for start, end in ranges],
            "apiRanges": [
                {"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)}
                for start, end in api_ranges
            ],
            "archiveRanges": [
                {"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)}
                for start, end in archive_ranges
            ],
            "archivePackageCount": len(archive_specs),
            "pageCount": sum(
                len(page_ranges(start, end, adapters.adapter_for(str(candidate["source"])).page_size))
                for start, end in api_ranges
            ),
        }

    stage_path = STAGE_HISTORY_ROOT / base / "1m.json"
    writer = StaticArrayWriter(stage_path)
    try:
        overlay_pages = [
            {
                **page,
                "marketSymbol": candidate["marketSymbol"],
                "priceFactor": candidate["priceFactor"],
            }
            for page in page_results
        ]
        archive_stats: dict[str, int] = {}
        merge_stats = merge_rows(
            iter_baseline_rows(source_path, source_frame, target_start_ms, target_end_exclusive_ms),
            combined_overlay_rows(
                archive_specs,
                overlay_pages,
                candidate,
                target_start_ms,
                target_end_exclusive_ms,
                archive_stats,
            ),
            writer,
        )
        candle_stats = writer.finish()
    except BaseException:
        writer.abort()
        raise

    new_frame = update_frame_metadata(
        source_frame,
        candidate,
        candle_stats,
        page_results,
        ranges,
        api_ranges,
        archive_ranges,
        len(archive_specs),
    )
    new_frame["requestedStart"] = source_frame.get("requestedStart", candle_stats["start"])
    new_frame["requestedEnd"] = source_frame.get("requestedEnd", candle_stats["end"])
    stage_index["symbols"][base] = copy.deepcopy(source_symbol)
    stage_index["symbols"][base]["timeframes"] = copy.deepcopy(source_symbol["timeframes"])
    stage_index["symbols"][base]["timeframes"]["1m"] = new_frame
    stage_index["symbols"][base]["source"] = candidate["source"]
    stage_index["symbols"][base]["marketSymbol"] = candidate["marketSymbol"]
    stage_index["symbols"][base]["priceFactor"] = candidate["priceFactor"]
    return {
        "base": base,
        "status": "staged",
        "candidate": candidate,
        "ranges": [{"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)} for start, end in ranges],
        "apiRanges": [
            {"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)}
            for start, end in api_ranges
        ],
        "archiveRanges": [
            {"start": iso_ms(start), "end": iso_ms(end - MINUTE_MS)}
            for start, end in archive_ranges
        ],
        "archivePackages": len(archive_specs),
        "archiveRows": archive_stats.get("rows", 0),
        "pages": len(page_results),
        "pageEmptySuccesses": sum(not page.get("rows") for page in page_results),
        "merge": merge_stats,
        "candle": {
            "count": candle_stats["count"],
            "start": candle_stats["start"],
            "end": candle_stats["end"],
            "gapCount": candle_stats["gapCount"],
            "missingMinutes": candle_stats["missingMinutes"],
            "sourceRowCounts": candle_stats["sourceRowCounts"],
            "sourceSegmentCount": len(candle_stats["sourceSegments"]),
        },
        "file": str(stage_path),
        "sha256": sha256_file(stage_path),
    }


def copy_stage_index(source_index: dict[str, Any]) -> dict[str, Any]:
    stage_index_path = STAGE_HISTORY_ROOT / "index.json"
    if stage_index_path.is_file():
        current = read_json(stage_index_path)
        policy = current.get("stagePolicy") if isinstance(current, dict) else None
        if (
            isinstance(current, dict)
            and isinstance(current.get("symbols"), dict)
            and isinstance(policy, dict)
            and policy.get("metadataVersion") == STAGE_METADATA_VERSION
        ):
            return current
    stage = copy.deepcopy(source_index)
    stage["stagePolicy"] = {
        "name": POLICY_NAME,
        "sourceIndex": str(SOURCE_INDEX.relative_to(ROOT)).replace("\\", "/"),
        "productionPublish": False,
        "metadataVersion": STAGE_METADATA_VERSION,
    }
    return stage


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--from", dest="range_start")
    parser.add_argument("--to", dest="range_end")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--probe-only", action="store_true", help="fetch/check the requested range without writing staged history")
    parser.add_argument("--report", type=Path, default=REPORT_PATH)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    if args.workers < 1 or args.workers > 32:
        raise SystemExit("--workers must be between 1 and 32")
    symbols = {value.strip().upper() for item in args.symbols for value in item.split(",") if value.strip()}
    range_start_ms = parse_iso_ms(args.range_start) if args.range_start else None
    range_end_ms = parse_iso_ms(args.range_end) if args.range_end else None
    if args.range_start and range_start_ms is None:
        raise SystemExit(f"invalid --from timestamp: {args.range_start}")
    if args.range_end and range_end_ms is None:
        raise SystemExit(f"invalid --to timestamp: {args.range_end}")
    if range_start_ms is not None and range_end_ms is not None and range_end_ms <= range_start_ms:
        raise SystemExit("--to must be later than --from")

    source_index = read_json(SOURCE_INDEX)
    if not isinstance(source_index, dict) or not isinstance(source_index.get("symbols"), dict):
        raise SystemExit("source history index is invalid")
    candidates = okx_contracts()
    stage_index = copy_stage_index(source_index)
    reports: list[dict[str, Any]] = []
    for base in sorted(symbols):
        report = rebuild_symbol(
            source_index,
            stage_index,
            base,
            candidates,
            workers=args.workers,
            range_start_ms=range_start_ms,
            range_end_exclusive_ms=range_end_ms,
            dry_run=args.dry_run or args.probe_only,
        )
        reports.append(report)
        print(json.dumps(report, ensure_ascii=False), flush=True)

    if not args.dry_run and not args.probe_only:
        stage_index["sourceSegmentationVersion"] = SEGMENTATION_VERSION
        stage_index["historySourcePolicy"] = {
            "name": POLICY_NAME,
            "priority": list(adapters.SOURCE_ORDER),
            "fallbackOnlyAfterVerifiedMissing": True,
        }
        stage_index["generatedAt"] = datetime.now(timezone.utc).isoformat()
        stage_index["symbolCount"] = len(stage_index.get("symbols", {}))
        stage_index["frameCount"] = sum(
            len(record.get("timeframes", {}))
            for record in stage_index.get("symbols", {}).values()
            if isinstance(record, dict)
        )
        write_json_atomic(STAGE_HISTORY_ROOT / "index.json", stage_index)
    report_payload = {
        "version": "okx-first-rebuild-v1",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "dryRun": bool(args.dry_run),
        "probeOnly": bool(args.probe_only),
        "symbols": sorted(symbols),
        "range": {"start": iso_ms(range_start_ms), "end": iso_ms(range_end_ms - MINUTE_MS) if range_end_ms else None},
        "adapterOrder": list(adapters.SOURCE_ORDER),
        "reports": reports,
        "stageHistoryRoot": str(STAGE_HISTORY_ROOT),
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    write_json_atomic(args.report, report_payload)
    blocked = any(report.get("status", "").startswith("blocked") for report in reports)
    return 1 if blocked else 0


if __name__ == "__main__":
    raise SystemExit(main())
