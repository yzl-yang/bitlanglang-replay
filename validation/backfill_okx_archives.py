"""Backfill OKX 1-minute source segments from official monthly archives.

OKX publishes complete 1-minute candlestick months through its public data
download service.  This tool deliberately considers only explicit
``sourceSegments`` whose source is ``okx``.  Archive rows are clipped to those
half-open ranges, existing local rows always win, and no missing candle is
interpolated.

The download service accepts at most six calendar months per request.  A dry
run still resolves the public package manifest so it can report the real
package count and advertised size, but it never downloads archives or writes
files.  A normal run validates the ZIP CRC, member name, instrument id,
UTC+8 archive-month boundary, timestamp alignment, and OHLCV invariants before
atomically publishing the cache, history JSON, and index checkpoint.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import http.client
import io
import json
import math
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import repair_history_gaps as repair  # noqa: E402
import stream_history_merge as stream_merge  # noqa: E402
import okx_exact_duplicate_policy as exact_duplicate_policy  # noqa: E402


INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
CACHE_ROOT = ROOT / "validation" / "market_cache" / "okx_archives"
MANIFEST_CACHE_ROOT = CACHE_ROOT / "manifests"
REPORT_PATH = ROOT / "validation" / "reports" / "okx_archive_backfill.json"

INSTRUMENTS_URL = (
    "https://www.okx.com/priapi/v5/broker/public/trade-data/instruments"
    "?instType=SWAP"
)
DOWNLOAD_LINK_URL = (
    "https://www.okx.com/priapi/v5/broker/public/trade-data/download-link"
)
OKX_ARCHIVE_FIRST_MONTH = "2023-07"
MAX_MONTHS_PER_QUERY = 6
INTERVAL_MS = 60_000
CACHE_REPLACE_ATTEMPTS = 8
CACHE_REPLACE_INITIAL_DELAY_SECONDS = 0.01
CACHE_REPLACE_MAX_DELAY_SECONDS = 0.08
SHANGHAI = timezone(timedelta(hours=8))
CSV_HEADER = [
    "instrument_name",
    "open",
    "high",
    "low",
    "close",
    "vol",
    "vol_ccy",
    "vol_quote",
    "open_time",
    "confirm",
]


class PublicResponseError(RuntimeError):
    """The public manifest response did not satisfy its documented shape."""


class ArchiveValidationError(RuntimeError):
    """An archive failed provenance or candle validation."""


@dataclass(frozen=True)
class Package:
    market_symbol: str
    inst_family: str
    month: str
    filename: str
    url: str
    size_mb: float
    inst_type: str = "SWAP"

    @property
    def key(self) -> str:
        return f"{self.market_symbol}/{self.month}"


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


def write_bytes_atomic(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        delay = CACHE_REPLACE_INITIAL_DELAY_SECONDS
        for attempt in range(1, CACHE_REPLACE_ATTEMPTS + 1):
            try:
                os.replace(temporary, path)
                break
            except OSError as error:
                permission_denied = (
                    isinstance(error, PermissionError)
                    or getattr(error, "winerror", None) == 5
                )
                if not permission_denied or attempt == CACHE_REPLACE_ATTEMPTS:
                    raise
                time.sleep(delay)
                delay = min(delay * 2, CACHE_REPLACE_MAX_DELAY_SECONDS)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def request_json(url: str, payload: dict[str, Any] | None = None) -> Any:
    body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
    headers = {
        "User-Agent": "Mozilla/5.0 BitLanglangValidation/1.0",
        "Accept": "application/json",
        "Referer": "https://www.okx.com/data-download?tab=trading",
    }
    if body is not None:
        headers.update({
            "Content-Type": "application/json",
            "Origin": "https://www.okx.com",
        })
    last_error: Exception | None = None
    for attempt in range(5):
        try:
            request = urllib.request.Request(
                url,
                data=body,
                method="POST" if body is not None else "GET",
                headers=headers,
            )
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as error:
            last_error = error
            retry_after = 0.0
            try:
                retry_after = float(error.headers.get("Retry-After", "0"))
            except (AttributeError, TypeError, ValueError):
                pass
            delay = max(retry_after, 1.5 * (attempt + 1)) if error.code == 429 else 0.6 * (attempt + 1)
            time.sleep(delay)
        except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as error:
            last_error = error
            time.sleep(0.8 * (attempt + 1))
    raise RuntimeError(f"public JSON request failed after retries: {url}: {last_error}")


def request_manifest_cached(url: str, payload: dict[str, Any]) -> Any:
    """Cache immutable monthly package manifests by canonical request body.

    The OKX download-link endpoint is slow and occasionally drops proxy
    connections. A validated response describes historical archive files and
    is safe to resume; malformed/business-error payloads are never published.
    """
    key_bytes = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    path = MANIFEST_CACHE_ROOT / f"{hashlib.sha256(key_bytes).hexdigest()}.json"
    if path.is_file():
        try:
            cached = read_json(path)
            if isinstance(cached, dict) and str(cached.get("code")) == "0":
                return cached
        except (OSError, UnicodeError, ValueError, json.JSONDecodeError):
            pass
        path.unlink(missing_ok=True)
    response = request_json(url, payload)
    if not isinstance(response, dict) or str(response.get("code")) != "0":
        raise PublicResponseError(f"download-link response failed: {response!r}")
    write_json_atomic(path, response)
    return response


def request_bytes(url: str) -> bytes:
    last_error: Exception | None = None
    for attempt in range(4):
        try:
            request = urllib.request.Request(
                url,
                headers={"User-Agent": "Mozilla/5.0 BitLanglangValidation/1.0"},
            )
            with urllib.request.urlopen(request, timeout=120) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            last_error = error
            retry_after = 0.0
            try:
                retry_after = float(error.headers.get("Retry-After", "0"))
            except (AttributeError, TypeError, ValueError):
                pass
            delay = max(retry_after, 1.5 * (attempt + 1)) if error.code == 429 else 0.8 * (attempt + 1)
            time.sleep(delay)
        except (
            urllib.error.URLError,
            TimeoutError,
            OSError,
            http.client.IncompleteRead,
            http.client.HTTPException,
        ) as error:
            last_error = error
            time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"archive request failed after retries: {url}: {last_error}")


def parse_instruments_response(payload: Any) -> set[str]:
    if not isinstance(payload, dict) or str(payload.get("code")) != "0":
        raise PublicResponseError(f"instrument response failed: {payload!r}")
    data = payload.get("data")
    rows = data.get("instList") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        raise PublicResponseError("instrument response is missing data.instList")
    result: set[str] = set()
    for value in rows:
        # The public endpoint now also lists coin-margined families such as
        # ``SOL-USD_UM``. They are valid response rows even though this tool
        # subsequently requests only exact USDT swap families. Validate the
        # documented identifier alphabet without treating unrelated families
        # as a malformed whole response.
        if not isinstance(value, str) or not re.fullmatch(r"[A-Z0-9]+(?:-[A-Z0-9_]+)+", value):
            raise PublicResponseError(f"invalid instrument family: {value!r}")
        result.add(value)
    return result


def month_tuple(month: str) -> tuple[int, int]:
    match = re.fullmatch(r"(\d{4})-(\d{2})", month)
    if not match:
        raise ValueError(f"invalid month: {month!r}")
    year, number = int(match.group(1)), int(match.group(2))
    if not 1 <= number <= 12:
        raise ValueError(f"invalid month: {month!r}")
    return year, number


def month_label(year: int, month: int) -> str:
    return f"{year:04d}-{month:02d}"


def next_month(month: str) -> str:
    year, number = month_tuple(month)
    if number == 12:
        return month_label(year + 1, 1)
    return month_label(year, number + 1)


def archive_month_bounds_ms(month: str) -> tuple[int, int]:
    """Return the UTC bounds of one OKX UTC+8 archive month."""
    year, number = month_tuple(month)
    start = datetime(year, number, 1, tzinfo=SHANGHAI)
    following = next_month(month)
    next_year, next_number = month_tuple(following)
    end = datetime(next_year, next_number, 1, tzinfo=SHANGHAI)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000)


def query_month_bounds_ms(months: Sequence[str]) -> tuple[int, int]:
    """Build the service's inclusive date-query bounds in UTC calendar time."""
    if not months:
        raise ValueError("month query cannot be empty")
    first_year, first_number = month_tuple(months[0])
    after = next_month(months[-1])
    after_year, after_number = month_tuple(after)
    begin = datetime(first_year, first_number, 1, tzinfo=timezone.utc)
    end_exclusive = datetime(after_year, after_number, 1, tzinfo=timezone.utc)
    return int(begin.timestamp() * 1000), int(end_exclusive.timestamp() * 1000) - 1


def iter_months(first: str, last: str) -> Iterable[str]:
    cursor = first
    while cursor <= last:
        yield cursor
        cursor = next_month(cursor)


def month_batches(months: Iterable[str], limit: int = MAX_MONTHS_PER_QUERY - 1) -> list[list[str]]:
    """Group consecutive desired months, never exceeding the API's six-month cap."""
    # Although the public copy says six months, the backend rejects a query
    # whose inclusive month labels span six complete calendar months. Five is
    # the largest stable batch observed by the live service.
    if limit < 1 or limit >= MAX_MONTHS_PER_QUERY:
        raise ValueError(f"month batch limit must be 1..{MAX_MONTHS_PER_QUERY - 1}")
    ordered = sorted(set(months))
    batches: list[list[str]] = []
    current: list[str] = []
    for month in ordered:
        if current and (month != next_month(current[-1]) or len(current) >= limit):
            batches.append(current)
            current = []
        current.append(month)
    if current:
        batches.append(current)
    return batches


def inst_family_for_symbol(market_symbol: str) -> str:
    if not re.fullmatch(r"[A-Z0-9]+(?:-[A-Z0-9]+)+-SWAP", market_symbol):
        raise ValueError(f"not an OKX SWAP instrument id: {market_symbol!r}")
    return market_symbol.removesuffix("-SWAP")


def download_payload(
    inst_family: str,
    months: Sequence[str],
    *,
    inst_type: str = "SWAP",
    market_symbol: str | None = None,
) -> dict[str, Any]:
    if not months or len(months) > MAX_MONTHS_PER_QUERY:
        raise ValueError(f"download query must contain 1..{MAX_MONTHS_PER_QUERY} months")
    begin, end = query_month_bounds_ms(months)
    if inst_type == "SWAP":
        query = {"instFamilyList": [inst_family]}
    elif inst_type == "SPOT":
        symbol = market_symbol or inst_family
        if not re.fullmatch(r"[A-Z0-9]+-USDT", symbol):
            raise ValueError(f"not an OKX SPOT instrument id: {symbol!r}")
        query = {"instIdList": [symbol]}
    else:
        raise ValueError(f"unsupported OKX archive instrument type: {inst_type!r}")
    return {
        "module": "2",
        "instType": inst_type,
        "instQueryParam": query,
        "dateQuery": {
            "dateAggrType": "monthly",
            "begin": begin,
            "end": end,
        },
    }


def parse_download_response(
    payload: Any,
    expected_family: str,
    expected_market_symbol: str,
    allowed_months: Iterable[str],
    expected_inst_type: str = "SWAP",
) -> list[Package]:
    if not isinstance(payload, dict) or str(payload.get("code")) != "0":
        raise PublicResponseError(f"download-link response failed: {payload!r}")
    data = payload.get("data")
    details = data.get("details") if isinstance(data, dict) else None
    if not isinstance(details, list):
        raise PublicResponseError("download-link response is missing data.details")
    allowed = set(allowed_months)
    filename_pattern = re.compile(
        rf"^{re.escape(expected_market_symbol)}-candlesticks-(\d{{4}}-\d{{2}})\.zip$"
    )
    result: dict[str, Package] = {}
    for detail in details:
        if not isinstance(detail, dict):
            raise PublicResponseError("download detail is not an object")
        if expected_inst_type == "SWAP":
            if detail.get("instFamily") != expected_family:
                raise PublicResponseError(
                    f"unexpected instrument family: {detail.get('instFamily')!r}"
                )
        elif expected_inst_type == "SPOT":
            if detail.get("instId") != expected_market_symbol:
                raise PublicResponseError(
                    f"unexpected spot instrument id: {detail.get('instId')!r}"
                )
            if detail.get("instFamily") not in {None, ""}:
                raise PublicResponseError(
                    f"unexpected spot instrument family: {detail.get('instFamily')!r}"
                )
        else:
            raise PublicResponseError(f"unsupported expected instrument type: {expected_inst_type!r}")
        if detail.get("instType") not in {None, expected_inst_type}:
            raise PublicResponseError(f"unexpected instrument type: {detail.get('instType')!r}")
        groups = detail.get("groupDetails")
        if not isinstance(groups, list):
            raise PublicResponseError("download detail is missing groupDetails")
        for group in groups:
            if not isinstance(group, dict):
                raise PublicResponseError("groupDetails entry is not an object")
            filename = group.get("filename")
            match = filename_pattern.fullmatch(filename) if isinstance(filename, str) else None
            if match is None:
                raise PublicResponseError(f"unexpected archive filename: {filename!r}")
            month = match.group(1)
            month_tuple(month)
            if month not in allowed:
                # The live endpoint can include one adjacent month even when
                # dateQuery is narrower. It is a valid archive row but not an
                # authorized job for this batch, so validate its shape below
                # and ignore it instead of broadening the requested range.
                continue
            url = group.get("url")
            parsed_url = urllib.parse.urlsplit(url) if isinstance(url, str) else None
            if (
                parsed_url is None
                or parsed_url.scheme != "https"
                or not parsed_url.netloc
                or not (
                    (parsed_url.hostname or "") == "okx.com"
                    or (parsed_url.hostname or "").endswith(".okx.com")
                )
                or urllib.parse.unquote(Path(parsed_url.path).name) != filename
            ):
                raise PublicResponseError(f"archive URL does not match filename: {url!r}")
            try:
                size_mb = float(group.get("sizeMB"))
            except (TypeError, ValueError) as error:
                raise PublicResponseError(f"invalid archive size: {group.get('sizeMB')!r}") from error
            if not math.isfinite(size_mb) or size_mb < 0:
                raise PublicResponseError(f"invalid archive size: {size_mb!r}")
            package = Package(
                market_symbol=expected_market_symbol,
                inst_family=expected_family,
                month=month,
                filename=filename,
                url=url,
                size_mb=size_mb,
                inst_type=expected_inst_type,
            )
            if month in result and result[month] != package:
                raise PublicResponseError(f"conflicting archive entries for {package.key}")
            result[month] = package
    return [result[month] for month in sorted(result)]


def _frame_end_exclusive(frame: dict[str, Any]) -> int | None:
    requested = repair.parse_iso_ms(frame.get("requestedEnd"))
    if requested is None:
        requested = repair.parse_iso_ms(frame.get("end"))
    return requested + INTERVAL_MS if requested is not None else None


def merge_clip_ranges(ranges: Iterable[dict[str, int]]) -> list[dict[str, int]]:
    ordered = sorted(
        ({"start": int(item["start"]), "end": int(item["end"])} for item in ranges),
        key=lambda item: (item["start"], item["end"]),
    )
    merged: list[dict[str, int]] = []
    for item in ordered:
        if item["end"] <= item["start"]:
            continue
        if merged and item["start"] <= merged[-1]["end"]:
            merged[-1]["end"] = max(merged[-1]["end"], item["end"])
        else:
            merged.append(dict(item))
    return merged


def archive_jobs_for_frame(
    base: str,
    frame: dict[str, Any],
    now_ms: int | None = None,
) -> list[dict[str, Any]]:
    """Plan complete OKX archive months from explicit source segments only."""
    segments = frame.get("sourceSegments")
    if not isinstance(segments, list):
        return []
    now = now_ms or int(datetime.now(timezone.utc).timestamp() * 1000)
    current_local = datetime.fromtimestamp(now / 1000, SHANGHAI)
    current_month = month_label(current_local.year, current_local.month)
    frame_end = _frame_end_exclusive(frame)
    jobs: dict[tuple[str, str], dict[str, Any]] = {}
    for segment in segments:
        if not isinstance(segment, dict) or segment.get("source") not in {"okx", "okx_spot"}:
            continue
        inst_type = "SPOT" if segment.get("source") == "okx_spot" else "SWAP"
        market_symbol = str(segment.get("marketSymbol") or "")
        if inst_type == "SWAP":
            try:
                inst_family = inst_family_for_symbol(market_symbol)
            except ValueError:
                continue
        else:
            if not re.fullmatch(r"[A-Z0-9]+-USDT", market_symbol):
                continue
            inst_family = market_symbol
        start = repair.parse_iso_ms(segment.get("start"))
        segment_end = repair.parse_iso_ms(segment.get("end"))
        end = segment_end if segment_end is not None else frame_end
        if start is None or end is None or end <= start:
            continue
        price_factor = float(segment.get("priceFactor", 1.0))
        if not math.isfinite(price_factor) or price_factor <= 0:
            continue

        first_local = datetime.fromtimestamp(start / 1000, SHANGHAI)
        last_local = datetime.fromtimestamp((end - 1) / 1000, SHANGHAI)
        first_month = month_label(first_local.year, first_local.month)
        if inst_type == "SWAP":
            first_month = max(OKX_ARCHIVE_FIRST_MONTH, first_month)
        last_month = month_label(last_local.year, last_local.month)
        for month in iter_months(first_month, last_month):
            if month >= current_month:
                continue
            month_start, month_end = archive_month_bounds_ms(month)
            clip_start, clip_end = max(start, month_start), min(end, month_end)
            if clip_end <= clip_start:
                continue
            key = (market_symbol, month)
            job = jobs.setdefault(
                key,
                {
                    "base": base,
                    "marketSymbol": market_symbol,
                    "instFamily": inst_family,
                    "instType": inst_type,
                    "month": month,
                    "priceFactor": price_factor,
                    "clipRanges": [],
                },
            )
            if not math.isclose(float(job["priceFactor"]), price_factor, rel_tol=0, abs_tol=0):
                raise ValueError(f"conflicting price factors for {market_symbol}/{month}")
            if job["instType"] != inst_type:
                raise ValueError(f"conflicting instrument types for {market_symbol}/{month}")
            job["clipRanges"].append({"start": clip_start, "end": clip_end})
    for job in jobs.values():
        job["clipRanges"] = merge_clip_ranges(job["clipRanges"])
    return [jobs[key] for key in sorted(jobs)]


def resolve_packages(
    jobs: list[dict[str, Any]],
    instruments: set[str],
) -> tuple[dict[tuple[str, str], Package], list[dict[str, Any]], int]:
    by_symbol: dict[str, list[dict[str, Any]]] = defaultdict(list)
    unavailable: list[dict[str, Any]] = []
    for job in jobs:
        if str(job.get("instType", "SWAP")) == "SWAP" and str(job["instFamily"]) not in instruments:
            unavailable.append({
                "marketSymbol": job["marketSymbol"],
                "month": job["month"],
                "reason": "instrument-family-not-listed",
            })
            continue
        by_symbol[str(job["marketSymbol"])].append(job)

    packages: dict[tuple[str, str], Package] = {}
    query_count = 0
    for market_symbol, symbol_jobs in sorted(by_symbol.items()):
        inst_family = str(symbol_jobs[0]["instFamily"])
        inst_types = {str(job.get("instType", "SWAP")) for job in symbol_jobs}
        if len(inst_types) != 1:
            raise ValueError(f"conflicting OKX instrument types for {market_symbol}")
        inst_type = next(iter(inst_types))
        desired = {str(job["month"]) for job in symbol_jobs}
        for months in month_batches(desired):
            query_count += 1
            response = request_manifest_cached(
                DOWNLOAD_LINK_URL,
                download_payload(
                    inst_family,
                    months,
                    inst_type=inst_type,
                    market_symbol=market_symbol,
                ),
            )
            returned = parse_download_response(
                response,
                expected_family=inst_family,
                expected_market_symbol=market_symbol,
                allowed_months=months,
                expected_inst_type=inst_type,
            )
            for package in returned:
                packages[(market_symbol, package.month)] = package
            returned_months = {package.month for package in returned}
            for missing in sorted(set(months) - returned_months):
                unavailable.append({
                    "marketSymbol": market_symbol,
                    "month": missing,
                    "reason": "archive-not-returned",
                })
    return packages, unavailable, query_count


def cache_path(package: Package, cache_root: Path = CACHE_ROOT) -> Path:
    return cache_root / package.market_symbol / package.filename


def iter_archive(
    payload: bytes,
    package: Package,
    price_factor: float = 1.0,
    stats: dict[str, Any] | None = None,
) -> Iterable[dict[str, float | int]]:
    """Yield validated candles without retaining a month's decoded rows.

    Ordinary duplicate minutes are accepted only as two byte-identical raw CSV
    tuples.  Five reviewed x4 conflict groups are admitted by a separate
    package-exact allowlist (ZIP/CSV SHA, row positions, full tuples and
    explicit selection).  No rounding, tolerance, summing or first/last-row
    rule is used.  Every other repeated conflict invalidates the package.
    """
    if not math.isfinite(price_factor) or price_factor <= 0:
        raise ArchiveValidationError(f"invalid price factor: {price_factor!r}")
    expected_member = package.filename.removesuffix(".zip") + ".csv"
    try:
        archive = zipfile.ZipFile(io.BytesIO(payload))
    except zipfile.BadZipFile as error:
        raise ArchiveValidationError(f"invalid ZIP for {package.key}") from error
    with archive:
        bad_member = archive.testzip()
        if bad_member is not None:
            raise ArchiveValidationError(f"ZIP CRC failed for {bad_member}")
        members = [item for item in archive.infolist() if not item.is_dir()]
        if (
            len(members) != 1
            or members[0].filename != expected_member
            or Path(members[0].filename).name != members[0].filename
        ):
            raise ArchiveValidationError(
                f"archive member must be exactly {expected_member!r}"
            )
        month_start, month_end = archive_month_bounds_ms(package.month)
        csv_hasher = hashlib.sha256()
        with archive.open(members[0]) as digest_source:
            while chunk := digest_source.read(1024 * 1024):
                csv_hasher.update(chunk)
        try:
            reviewed_package = exact_duplicate_policy.package_policy(
                source="okx_spot" if package.inst_type == "SPOT" else "okx",
                inst_type=package.inst_type,
                market_symbol=package.market_symbol,
                month=package.month,
                url=package.url,
                filename=package.filename,
                member=members[0].filename,
                header=CSV_HEADER,
                zip_byte_length=len(payload),
                zip_sha256=hashlib.sha256(payload).hexdigest(),
                csv_sha256=csv_hasher.hexdigest(),
            )
        except exact_duplicate_policy.ExactDuplicatePolicyError as error:
            raise ArchiveValidationError(str(error)) from error
        row_count = 0
        physical_row_count = 0
        multiplicity_histogram: Counter[int] = Counter()
        resolved_exception_times: set[str] = set()
        pending_time: int | None = None
        pending_rows: list[dict[str, Any]] = []
        if stats is not None:
            stats.setdefault("exactDuplicateRows", 0)
            stats.setdefault("exactReviewedConflictGroups", 0)
            stats.setdefault("exactReviewedConflictRowsCollapsed", 0)
            stats.setdefault("legacyMissingAuxVolumeRows", 0)
            stats.setdefault("legacySpotMissingQuoteVolumeRows", 0)

        def flush_pending() -> dict[str, float | int]:
            nonlocal row_count
            if not pending_rows:
                raise ArchiveValidationError("internal empty duplicate group")
            multiplicity_histogram[len(pending_rows)] += 1
            selected = pending_rows[0]
            if len(pending_rows) == 2 and pending_rows[0]["raw"] == pending_rows[1]["raw"]:
                if stats is not None:
                    stats["exactDuplicateRows"] += 1
            elif len(pending_rows) != 1:
                if reviewed_package is None:
                    raise ArchiveValidationError(
                        f"CSV row {pending_rows[-1]['line']} has a conflicting duplicate timestamp"
                    )
                try:
                    selected_raw = exact_duplicate_policy.resolve_group(
                        reviewed_package,
                        str(pending_rows[0]["openTime"]),
                        [item["raw"] for item in pending_rows],
                        [int(item["line"]) for item in pending_rows],
                    )
                except exact_duplicate_policy.ExactDuplicatePolicyError as error:
                    raise ArchiveValidationError(str(error)) from error
                matches = [item for item in pending_rows if tuple(item["raw"]) == selected_raw]
                if len(matches) != 2:
                    raise ArchiveValidationError("reviewed OKX selected tuple multiplicity drifted")
                selected = matches[0]
                resolved_exception_times.add(str(selected["openTime"]))
                if stats is not None:
                    stats["exactReviewedConflictGroups"] += 1
                    stats["exactReviewedConflictRowsCollapsed"] += len(pending_rows) - 1
            row_count += 1
            return {
                "time": int(selected["openTime"]) // 1000,
                "open": float(selected["open"]) * price_factor,
                "high": float(selected["high"]) * price_factor,
                "low": float(selected["low"]) * price_factor,
                "close": float(selected["close"]) * price_factor,
                "volume": float(selected["volume"]),
            }

        with archive.open(members[0]) as binary:
            text = io.TextIOWrapper(binary, encoding="utf-8-sig", newline="")
            reader = csv.reader(text)
            try:
                header = next(reader)
            except StopIteration as error:
                raise ArchiveValidationError("archive CSV is empty") from error
            if header != CSV_HEADER:
                raise ArchiveValidationError(f"unexpected CSV header: {header!r}")
            for line_number, row in enumerate(reader, start=2):
                physical_row_count += 1
                if len(row) != len(CSV_HEADER):
                    raise ArchiveValidationError(
                        f"CSV row {line_number} has {len(row)} columns"
                    )
                if row[0] != package.market_symbol:
                    raise ArchiveValidationError(
                        f"CSV row {line_number} instrument mismatch: {row[0]!r}"
                    )
                try:
                    open_value, high, low, close = (float(value) for value in row[1:5])
                    volume = float(row[5])
                    open_time = int(row[8])
                    confirm = int(row[9])
                except (TypeError, ValueError) as error:
                    raise ArchiveValidationError(
                        f"CSV row {line_number} has an invalid numeric value"
                    ) from error
                missing_volume_ccy = row[6] == "None"
                missing_volume_quote = row[7] == "None"
                if missing_volume_ccy and missing_volume_quote:
                    volume_ccy: float | None = None
                    volume_quote: float | None = None
                    if stats is not None:
                        stats["legacyMissingAuxVolumeRows"] += 1
                elif missing_volume_quote:
                    if package.inst_type != "SPOT":
                        raise ArchiveValidationError(
                            f"CSV row {line_number} permits numeric vol_ccy with exact "
                            "'None' vol_quote only for SPOT archives"
                        )
                    try:
                        volume_ccy = float(row[6])
                    except (TypeError, ValueError) as error:
                        raise ArchiveValidationError(
                            f"CSV row {line_number} has an invalid numeric value"
                        ) from error
                    volume_quote = None
                    if stats is not None:
                        stats["legacySpotMissingQuoteVolumeRows"] += 1
                elif missing_volume_ccy:
                    raise ArchiveValidationError(
                        f"CSV row {line_number} vol_ccy cannot be exact 'None' when "
                        "vol_quote is present"
                    )
                else:
                    try:
                        volume_ccy = float(row[6])
                        volume_quote = float(row[7])
                    except (TypeError, ValueError) as error:
                        raise ArchiveValidationError(
                            f"CSV row {line_number} has an invalid numeric value"
                        ) from error
                values = [open_value, high, low, close, volume]
                auxiliary_values = [
                    value for value in (volume_ccy, volume_quote) if value is not None
                ]
                if not all(math.isfinite(value) for value in [*values, *auxiliary_values]):
                    raise ArchiveValidationError(f"CSV row {line_number} is not finite")
                if min(open_value, high, low, close) <= 0:
                    raise ArchiveValidationError(f"CSV row {line_number} has a non-positive price")
                if volume < 0 or any(value < 0 for value in auxiliary_values):
                    raise ArchiveValidationError(f"CSV row {line_number} has negative volume")
                if high < max(open_value, low, close) or low > min(open_value, high, close):
                    raise ArchiveValidationError(f"CSV row {line_number} violates OHLC bounds")
                if open_time % INTERVAL_MS != 0:
                    raise ArchiveValidationError(f"CSV row {line_number} is not minute-aligned")
                if not month_start <= open_time < month_end:
                    raise ArchiveValidationError(
                        f"CSV row {line_number} is outside {package.month} archive bounds"
                    )
                if confirm not in {0, 1}:
                    raise ArchiveValidationError(f"CSV row {line_number} has invalid confirm flag")
                if pending_time is not None:
                    if open_time < pending_time:
                        raise ArchiveValidationError(
                            f"CSV row {line_number} timestamps move backwards"
                        )
                    if open_time > pending_time:
                        yield flush_pending()
                        pending_rows.clear()
                pending_time = open_time
                pending_rows.append({
                    "line": line_number,
                    "raw": tuple(row),
                    "openTime": open_time,
                    "open": open_value,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": volume,
                })
            if pending_rows:
                yield flush_pending()
        if reviewed_package is not None:
            try:
                exact_duplicate_policy.validate_package_counts(
                    reviewed_package,
                    physical_rows=physical_row_count,
                    unique_minutes=row_count,
                    multiplicity_histogram={
                        str(key): value for key, value in sorted(multiplicity_histogram.items())
                    },
                    resolved_times=resolved_exception_times,
                )
            except exact_duplicate_policy.ExactDuplicatePolicyError as error:
                raise ArchiveValidationError(str(error)) from error
        if stats is not None:
            stats["validatedPhysicalRows"] = physical_row_count
            stats["validatedUniqueMinutes"] = row_count
            stats["timestampMultiplicityHistogram"] = {
                str(key): value for key, value in sorted(multiplicity_histogram.items())
            }
            stats["exactReviewedExceptionApplied"] = reviewed_package is not None
            stats["exactReviewedPolicySha256"] = exact_duplicate_policy.policy_sha256()
            stats["exactReviewedEvidenceReportSha256"] = (
                exact_duplicate_policy.evidence_sha256()
            )
            stats["exactReviewedEvidenceBundleSha256"] = (
                exact_duplicate_policy.evidence_bundle_sha256()
            )
    if not row_count:
        raise ArchiveValidationError(f"archive {package.key} contains no candles")


def parse_archive(
    payload: bytes,
    package: Package,
    price_factor: float = 1.0,
    stats: dict[str, Any] | None = None,
) -> list[dict[str, float | int]]:
    """Compatibility wrapper used by focused parser tests."""
    return list(iter_archive(payload, package, price_factor, stats))


OKX_AUDIT_STAT_KEYS = (
    "validatedPhysicalRows",
    "validatedUniqueMinutes",
    "timestampMultiplicityHistogram",
    "exactDuplicateRows",
    "exactReviewedConflictGroups",
    "exactReviewedConflictRowsCollapsed",
    "exactReviewedExceptionApplied",
    "legacyMissingAuxVolumeRows",
    "legacySpotMissingQuoteVolumeRows",
    "exactReviewedPolicySha256",
    "exactReviewedEvidenceReportSha256",
    "exactReviewedEvidenceBundleSha256",
)


def strict_audit_stats(stats: dict[str, Any]) -> dict[str, Any]:
    """Return the complete parser audit contract; missing fields are fatal."""
    missing = [key for key in OKX_AUDIT_STAT_KEYS if key not in stats]
    if missing:
        raise ArchiveValidationError(f"OKX parser audit stats are incomplete: {missing}")
    result = {key: stats[key] for key in OKX_AUDIT_STAT_KEYS}
    if result["exactReviewedPolicySha256"] != exact_duplicate_policy.policy_sha256():
        raise ArchiveValidationError("OKX parser policy SHA audit field drifted")
    if (
        result["exactReviewedEvidenceReportSha256"]
        != exact_duplicate_policy.evidence_sha256()
    ):
        raise ArchiveValidationError("OKX parser evidence report SHA audit field drifted")
    if (
        result["exactReviewedEvidenceBundleSha256"]
        != exact_duplicate_policy.evidence_bundle_sha256()
    ):
        raise ArchiveValidationError("OKX parser evidence bundle SHA audit field drifted")
    if not isinstance(result["timestampMultiplicityHistogram"], dict):
        raise ArchiveValidationError("OKX parser multiplicity histogram is invalid")
    integer_fields = (
        "validatedPhysicalRows",
        "validatedUniqueMinutes",
        "exactDuplicateRows",
        "exactReviewedConflictGroups",
        "exactReviewedConflictRowsCollapsed",
        "legacyMissingAuxVolumeRows",
        "legacySpotMissingQuoteVolumeRows",
    )
    if any(type(result[name]) is not int or result[name] < 0 for name in integer_fields):
        raise ArchiveValidationError("OKX parser audit integer field is invalid")
    if type(result["exactReviewedExceptionApplied"]) is not bool:
        raise ArchiveValidationError("OKX parser reviewed-exception audit flag is invalid")
    histogram = result["timestampMultiplicityHistogram"]
    if any(
        not isinstance(key, str)
        or not key.isdigit()
        or int(key) < 1
        or type(count) is not int
        or count < 1
        for key, count in histogram.items()
    ):
        raise ArchiveValidationError("OKX parser multiplicity histogram is invalid")
    physical = result["validatedPhysicalRows"]
    unique = result["validatedUniqueMinutes"]
    if (
        physical < 1
        or unique < 1
        or sum(histogram.values()) != unique
        or sum(int(key) * count for key, count in histogram.items()) != physical
        or result["exactDuplicateRows"]
        + result["exactReviewedConflictRowsCollapsed"]
        != physical - unique
        or result["legacyMissingAuxVolumeRows"]
        + result["legacySpotMissingQuoteVolumeRows"]
        > physical
    ):
        raise ArchiveValidationError("OKX parser audit row accounting drifted")
    if result["exactReviewedExceptionApplied"] != bool(
        result["exactReviewedConflictGroups"]
    ):
        raise ArchiveValidationError("OKX parser reviewed-exception audit accounting drifted")
    return result


def load_validated_archive(
    package: Package,
    price_factor: float,
    cache_root: Path = CACHE_ROOT,
) -> tuple[list[dict[str, float | int]], bool]:
    """Return validated rows and whether a new cache artifact was published."""
    path = cache_path(package, cache_root)
    if path.exists():
        try:
            return parse_archive(path.read_bytes(), package, price_factor), False
        except (OSError, ArchiveValidationError):
            # Keep the old bytes until a replacement has passed every check.
            pass
    payload = request_bytes(package.url)
    rows = parse_archive(payload, package, price_factor)
    write_bytes_atomic(path, payload)
    return rows, True


def load_validated_archive_payload(
    package: Package,
    price_factor: float,
    cache_root: Path = CACHE_ROOT,
    stats: dict[str, Any] | None = None,
) -> tuple[bytes, bool]:
    """Return one validated compressed month without materializing its rows."""
    def validate(payload: bytes) -> None:
        candidate_stats: dict[str, int] = {}
        for _ in iter_archive(payload, package, price_factor, candidate_stats):
            pass
        if stats is not None:
            stats.clear()
            stats.update(candidate_stats)

    path = cache_path(package, cache_root)
    if path.exists():
        try:
            payload = path.read_bytes()
            validate(payload)
            return payload, False
        except (OSError, ArchiveValidationError):
            # Keep the last known bytes until a replacement passes validation.
            pass
    payload = request_bytes(package.url)
    validate(payload)
    write_bytes_atomic(path, payload)
    return payload, True


def stage_validated_package(
    connection: Any,
    package: Package,
    price_factor: float,
    clip_ranges: Iterable[dict[str, int]],
    cache_root: Path = CACHE_ROOT,
) -> tuple[bool, int, int, int]:
    """Validate/stage one package and report publication plus legacy row counts."""
    path = cache_path(package, cache_root)
    clips = merge_clip_ranges(clip_ranges)
    if path.exists():
        try:
            payload = path.read_bytes()
            stats: dict[str, int] = {}
            stream_merge.stage_candidates(
                connection,
                iter_archive(payload, package, price_factor, stats),
                clips,
            )
            return (
                False,
                stats.get("exactDuplicateRows", 0),
                stats.get("legacyMissingAuxVolumeRows", 0),
                stats.get("legacySpotMissingQuoteVolumeRows", 0),
            )
        except (OSError, ArchiveValidationError, ValueError, zipfile.BadZipFile):
            # ``stage_candidates`` rolls its package transaction back, so a
            # corrupt cache can be replaced without leaking partial rows.
            pass
    payload = request_bytes(package.url)
    stats = {}
    stream_merge.stage_candidates(
        connection,
        iter_archive(payload, package, price_factor, stats),
        clips,
    )
    write_bytes_atomic(path, payload)
    return (
        True,
        stats.get("exactDuplicateRows", 0),
        stats.get("legacyMissingAuxVolumeRows", 0),
        stats.get("legacySpotMissingQuoteVolumeRows", 0),
    )


def merge_rows(
    existing: list[dict[str, Any]],
    archive_rows: Iterable[dict[str, float | int]],
    clip_ranges: Iterable[dict[str, int]],
) -> tuple[list[dict[str, Any]], int]:
    """Merge by timestamp with exact existing objects taking precedence."""
    existing_times: list[int] = []
    previous: int | None = None
    for row in existing:
        if not isinstance(row, dict) or "time" not in row:
            raise ValueError("existing history row is not a candle object")
        try:
            timestamp = int(row["time"])
        except (TypeError, ValueError) as error:
            raise ValueError("existing history row has an invalid timestamp") from error
        if previous is not None and timestamp <= previous:
            raise ValueError("existing history timestamps are not strictly increasing")
        previous = timestamp
        existing_times.append(timestamp)
    clips = merge_clip_ranges(clip_ranges)
    candidates: dict[int, dict[str, Any]] = {}
    for row in archive_rows:
        timestamp = int(row["time"])
        timestamp_ms = timestamp * 1000
        if not any(item["start"] <= timestamp_ms < item["end"] for item in clips):
            continue
        candidates.setdefault(timestamp, dict(row))

    # Both sides are already chronological.  A two-pointer merge avoids a
    # second multi-million-entry dictionary for large BTC history files.
    candidate_items = sorted(candidates.items())
    merged: list[dict[str, Any]] = []
    existing_index = 0
    candidate_index = 0
    added = 0
    while existing_index < len(existing) and candidate_index < len(candidate_items):
        existing_time = existing_times[existing_index]
        candidate_time, candidate = candidate_items[candidate_index]
        if existing_time <= candidate_time:
            merged.append(existing[existing_index])
            existing_index += 1
            if existing_time == candidate_time:
                candidate_index += 1
        else:
            merged.append(candidate)
            candidate_index += 1
            added += 1
    if existing_index < len(existing):
        merged.extend(existing[existing_index:])
    while candidate_index < len(candidate_items):
        merged.append(candidate_items[candidate_index][1])
        candidate_index += 1
        added += 1
    return merged, added


def history_path(base: str, frame: dict[str, Any], root: Path = ROOT) -> Path:
    file_value = frame.get("file") or f"/data/history/{base}/1m.json"
    public_history = (root / "public" / "data" / "history").resolve()
    candidate = (root / "public" / str(file_value).lstrip("/")).resolve()
    try:
        candidate.relative_to(public_history)
    except ValueError as error:
        raise ValueError(f"history path escapes public/data/history: {file_value!r}") from error
    return candidate


def apply_frame_packages(
    base: str,
    frame: dict[str, Any],
    jobs: list[dict[str, Any]],
    packages: dict[tuple[str, str], Package],
    workers: int,
    root: Path = ROOT,
    cache_root: Path = CACHE_ROOT,
) -> dict[str, Any]:
    path = history_path(base, frame, root)
    existing_stats = stream_merge.scan_history_file(path)
    cached = 0
    exact_duplicate_rows = 0
    legacy_missing_aux_volume_rows = 0
    legacy_spot_missing_quote_volume_rows = 0
    errors: list[dict[str, str]] = []

    available_jobs = [
        job for job in jobs
        if (str(job["marketSymbol"]), str(job["month"])) in packages
    ]

    with stream_merge.candidate_store(path) as candidates:
        # Archive packages are intentionally handled one at a time.  This
        # bounds resident memory to one compressed month; SQLite provides the
        # external sort/deduplication required by a multi-year backfill.
        for job in available_jobs:
            package = packages[(str(job["marketSymbol"]), str(job["month"]))]
            try:
                (
                    published,
                    duplicate_rows,
                    missing_aux_rows,
                    missing_spot_quote_rows,
                ) = stage_validated_package(
                    candidates,
                    package,
                    float(job["priceFactor"]),
                    job["clipRanges"],
                    cache_root,
                )
                cached += int(published)
                exact_duplicate_rows += duplicate_rows
                legacy_missing_aux_volume_rows += missing_aux_rows
                legacy_spot_missing_quote_volume_rows += missing_spot_quote_rows
            except (OSError, RuntimeError, ValueError, zipfile.BadZipFile) as error:
                errors.append({
                    "package": f"{job['marketSymbol']}/{job['month']}",
                    "error": str(error),
                })
        if errors:
            return {
                "base": base,
                "status": "partial",
                "packages": len(available_jobs),
                "existing": existing_stats.count,
                "added": 0,
                "cached": cached,
                "exactDuplicateRows": exact_duplicate_rows,
                "legacyMissingAuxVolumeRows": legacy_missing_aux_volume_rows,
                "legacySpotMissingQuoteVolumeRows": legacy_spot_missing_quote_volume_rows,
                "errors": errors,
            }
        merged = stream_merge.merge_history_file(path, candidates)

    if merged.total:
        deterministic_metadata = {
            "version": 2,
            "firstArchiveMonth": min((str(job["month"]) for job in available_jobs), default=None),
            "lastArchiveMonth": max((str(job["month"]) for job in available_jobs), default=None),
            "packageCount": len(available_jobs),
            "mergePolicy": "existing-row-wins",
            "archiveDuplicatePolicy": "ordinary-x2-byte-identical-plus-three-package-exact-policy",
            "archiveDuplicatePolicySha256": exact_duplicate_policy.policy_sha256(),
            "exactDuplicateRows": exact_duplicate_rows,
            "legacyAuxVolumePolicy": "accept-paired-exact-None",
            "legacyMissingAuxVolumeRows": legacy_missing_aux_volume_rows,
            "legacySpotMissingQuoteVolumePolicy": (
                "accept-SPOT-finite-nonnegative-vol_ccy-with-exact-None-vol_quote"
            ),
            "legacySpotMissingQuoteVolumeRows": legacy_spot_missing_quote_volume_rows,
        }
        frame.update({
            "file": str(frame.get("file") or f"/data/history/{base}/1m.json"),
            "count": merged.total,
            "start": repair.iso_ms(int(merged.first_time) * 1000),
            "end": repair.iso_ms(int(merged.last_time) * 1000),
            "okxArchiveBackfill": deterministic_metadata,
        })
        if merged.added:
            frame.pop("coverageAudit", None)
    return {
        "base": base,
        "status": "complete" if not errors else "partial",
        "packages": len(available_jobs),
        "existing": merged.existing,
        "added": merged.added,
        "cached": cached,
        "exactDuplicateRows": exact_duplicate_rows,
        "legacyMissingAuxVolumeRows": legacy_missing_aux_volume_rows,
        "legacySpotMissingQuoteVolumeRows": legacy_spot_missing_quote_volume_rows,
        "errors": errors,
    }


def summarize(
    dry_run: bool,
    jobs: list[dict[str, Any]],
    packages: dict[tuple[str, str], Package],
    unavailable: list[dict[str, Any]],
    query_count: int,
    reports: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    package_values = list(packages.values())
    frame_reports = reports or []
    return {
        "dryRun": dry_run,
        "frames": len({str(job["base"]) for job in jobs}),
        "okxSourceSegments": sum(len(job["clipRanges"]) for job in jobs),
        "plannedPackages": len(jobs),
        "availablePackages": len(package_values),
        "unavailablePackages": len(unavailable),
        "downloadSizeMB": round(sum(package.size_mb for package in package_values), 3),
        "manifestQueries": query_count,
        "statusCounts": dict(Counter(str(report.get("status")) for report in frame_reports)),
        "addedCandles": sum(int(report.get("added", 0)) for report in frame_reports),
        "exactDuplicateRows": sum(
            int(report.get("exactDuplicateRows", 0)) for report in frame_reports
        ),
        "legacyMissingAuxVolumeRows": sum(
            int(report.get("legacyMissingAuxVolumeRows", 0)) for report in frame_reports
        ),
        "legacySpotMissingQuoteVolumeRows": sum(
            int(report.get("legacySpotMissingQuoteVolumeRows", 0))
            for report in frame_reports
        ),
        "downloadErrors": sum(len(report.get("errors", [])) for report in frame_reports),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Backfill explicit OKX 1m source segments from official monthly archives."
    )
    parser.add_argument("--symbols", nargs="*", help="optional bounded base-symbol list")
    parser.add_argument("--dry-run", action="store_true", help="resolve package count/MB without writes")
    parser.add_argument("--workers", type=int, default=4, help="parallel archive validations/downloads")
    parser.add_argument("--verbose", action="store_true", help="include per-frame and unavailable details")
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be at least 1")

    index = read_json(INDEX_PATH)
    requested_symbols = {str(item).upper() for item in (args.symbols or [])}
    jobs: list[dict[str, Any]] = []
    frames: dict[str, dict[str, Any]] = {}
    for base, record in sorted(index.get("symbols", {}).items()):
        if requested_symbols and base.upper() not in requested_symbols:
            continue
        frame = record.get("timeframes", {}).get("1m")
        if not isinstance(frame, dict):
            continue
        planned = archive_jobs_for_frame(base, frame)
        if planned:
            frames[base] = frame
            jobs.extend(planned)

    instruments = parse_instruments_response(request_json(INSTRUMENTS_URL)) if jobs else set()
    packages, unavailable, query_count = resolve_packages(jobs, instruments) if jobs else ({}, [], 0)
    reports: list[dict[str, Any]] = []
    if not args.dry_run:
        jobs_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for job in jobs:
            jobs_by_base[str(job["base"])].append(job)
        for base, frame in frames.items():
            before_frame = json.dumps(frame, ensure_ascii=False, sort_keys=True)
            report = apply_frame_packages(
                base,
                frame,
                jobs_by_base[base],
                packages,
                args.workers,
            )
            reports.append(report)
            # Each completed frame becomes a recoverable checkpoint.  An
            # interrupted later frame can be rerun without duplicate candles.
            if json.dumps(frame, ensure_ascii=False, sort_keys=True) != before_frame:
                index["symbols"][base]["timeframes"]["1m"] = frame
                write_json_atomic(INDEX_PATH, index)

        report_payload = {
            "generatedAt": datetime.now(timezone.utc).isoformat(),
            "summary": summarize(False, jobs, packages, unavailable, query_count, reports),
            "unavailable": unavailable,
            "reports": reports,
        }
        write_json_atomic(REPORT_PATH, report_payload)

    output = summarize(args.dry_run, jobs, packages, unavailable, query_count, reports)
    if args.verbose:
        output["unavailable"] = unavailable
        output["reports"] = reports
    print(json.dumps(output, ensure_ascii=False))
    if any(report.get("errors") for report in reports):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
