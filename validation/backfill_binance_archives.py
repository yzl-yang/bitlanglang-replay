"""Fill Binance source segments from official monthly Data Vision archives.

API pagination is intentionally reserved for OKX-only eras, the current
calendar month, archive boundary gaps, and genuinely unavailable archives.
This keeps an earliest-to-latest rebuild resumable without tens of thousands
of public API pages.  Archive rows are clipped to ``sourceSegments`` and no
missing candle is interpolated.
"""

from __future__ import annotations

import argparse
import calendar
import copy
import csv
import hashlib
import http.client
import io
import json
import math
import os
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from collections import Counter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import build_symbol_history as builder  # noqa: E402
import repair_history_gaps as repair  # noqa: E402
import stream_history_merge as stream_merge  # noqa: E402
import validate_market as market  # noqa: E402


INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
CACHE_ROOT = ROOT / "validation" / "market_cache" / "binance_archives"
REPORT_PATH = ROOT / "validation" / "reports" / "binance_archive_backfill.json"
SUPPORTED_SOURCES = {"binance", "binance_spot"}
TIMEFRAMES = ("1m", "5m", "15m")
CHECKSUM_SIDECAR_VERSION = 1
UNAVAILABLE_SIDECAR_VERSION = 1
DAILY_FALLBACK_SIDECAR_VERSION = 1
DAILY_FALLBACK_POLICY = "official-daily-packages-without-timestamp-rounding"

# Nine immutable Binance Spot monthly archives contain legacy candles whose
# one-minute windows are anchored several seconds after the UTC minute.  The
# equivalent official daily archives and the Spot REST API expose canonical
# UTC-minute candles instead.  Never floor or round the monthly timestamps:
# only these exact, checksum-bound packages may use the verified daily files.
LEGACY_NON_ALIGNED_MONTHLY_SHA256: dict[tuple[str, str, str, str], str] = {
    ("binance_spot", "BNBUSDT", "1m", "2017-12"):
        "fb0f45f432ae762ff7ccc9f966ab7dc1bc643fbdde298c1d728fceff6de458cc",
    ("binance_spot", "BTCUSDT", "1m", "2017-12"):
        "3d41da2da488a69a21e9223221863c3a8ed6ccb9263d30cf1d3a012a48cfffc1",
    ("binance_spot", "ETHUSDT", "1m", "2017-12"):
        "3b6a9be23a2f36d0a2934f9c3b979ada13d0e405f73d69978db637b685389b16",
    ("binance_spot", "NEOUSDT", "1m", "2017-12"):
        "2dc41ede71f9255dbd6f65f001c31190e94c01d03fe9c1ccd903784aac1d2ab6",
    ("binance_spot", "BNBUSDT", "1m", "2018-02"):
        "d102076d2c3f5bf4a8712c64f9a990be7c21e042cbfffc19a999f7b9296bab06",
    ("binance_spot", "BTCUSDT", "1m", "2018-02"):
        "131667f0d4ff73685852d84a406e07f8a3fdf7037798b1bdb0519e7e987e19ad",
    ("binance_spot", "ETHUSDT", "1m", "2018-02"):
        "efc4785f374ecfe70b5dd85f81e04e7c06f32acc9770f50602e6e57e41c8ee69",
    ("binance_spot", "LTCUSDT", "1m", "2018-02"):
        "21d02c19a177240e0b39dae823f2992c996dd7bf7877817e36c2f8ca8630022c",
    ("binance_spot", "NEOUSDT", "1m", "2018-02"):
        "713a65473a370430226e4e519c71f75635c9728e7b300738d7967689e0ebd93c",
}


class ArchiveUnavailable(RuntimeError):
    pass


def replace_atomic(temporary: Path, destination: Path) -> None:
    """Replace with bounded retries for concurrent Windows publishers."""
    last_error: PermissionError | None = None
    for attempt in range(8):
        try:
            os.replace(temporary, destination)
            return
        except PermissionError as error:
            last_error = error
            time.sleep(0.01 * (attempt + 1))
    assert last_error is not None
    raise last_error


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
        replace_atomic(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def atomic_bytes(path: Path, payload: bytes) -> None:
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
        replace_atomic(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def normalize_epoch_ms(value: int) -> int:
    """Data Vision spot archives use microseconds for newer files."""
    while value >= 100_000_000_000_000:
        if value % 1000:
            raise ValueError(f"sub-millisecond archive timestamp: {value}")
        value //= 1000
    return value


def iter_archive(
    payload: bytes,
    price_factor: float = 1.0,
    timeframe: str = "1m",
) -> Iterable[dict[str, float | int]]:
    """Yield one strictly validated archive candle at a time."""
    if timeframe not in market.INTERVALS:
        raise ValueError(f"unsupported archive timeframe: {timeframe!r}")
    if not math.isfinite(price_factor) or price_factor <= 0:
        raise ValueError(f"invalid price factor: {price_factor!r}")
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        members = [name for name in archive.namelist() if not name.endswith("/")]
        if (
            len(members) != 1
            or Path(members[0]).name != members[0]
            or not members[0].lower().endswith(".csv")
        ):
            raise ValueError(f"expected one CSV member, found {len(members)}")
        with archive.open(members[0]) as binary:
            text = io.TextIOWrapper(binary, encoding="utf-8-sig", newline="")
            previous_timestamp: int | None = None
            row_count = 0
            for line_number, row in enumerate(csv.reader(text), start=1):
                if not row or all(not value.strip() for value in row):
                    continue
                if line_number == 1 and row[0].strip().lower() in {"open_time", "opentime"}:
                    continue
                if len(row) < 6:
                    raise ValueError(f"CSV row {line_number} has {len(row)} columns")
                try:
                    timestamp = normalize_epoch_ms(int(row[0]))
                    values = [float(row[index]) for index in range(1, 6)]
                except (TypeError, ValueError) as error:
                    raise ValueError(f"CSV row {line_number} has an invalid numeric value") from error
                open_value, high, low, close, volume = values
                if timestamp <= 0 or timestamp % interval_ms != 0:
                    raise ValueError(
                        f"CSV row {line_number} timestamp is not {timeframe}-aligned"
                    )
                if previous_timestamp is not None and timestamp <= previous_timestamp:
                    raise ValueError(
                        f"CSV row {line_number} timestamps are not strictly increasing"
                    )
                if not all(math.isfinite(value) for value in values):
                    raise ValueError(f"CSV row {line_number} contains a non-finite OHLCV value")
                if min(open_value, high, low, close) <= 0:
                    raise ValueError(f"CSV row {line_number} has a non-positive price")
                if volume < 0:
                    raise ValueError(f"CSV row {line_number} has negative volume")
                if high < max(open_value, low, close) or low > min(open_value, high, close):
                    raise ValueError(f"CSV row {line_number} violates OHLC bounds")
                scaled_prices = [value * price_factor for value in values[:4]]
                if not all(math.isfinite(value) and value > 0 for value in scaled_prices):
                    raise ValueError(f"CSV row {line_number} has invalid scaled prices")
                previous_timestamp = timestamp
                row_count += 1
                yield {
                    "time": timestamp // 1000,
                    "open": scaled_prices[0],
                    "high": scaled_prices[1],
                    "low": scaled_prices[2],
                    "close": scaled_prices[3],
                    "volume": volume,
                }
            if not row_count:
                raise ValueError("archive CSV contains no candles")


def parse_archive(
    payload: bytes,
    price_factor: float = 1.0,
    timeframe: str = "1m",
) -> list[dict[str, float | int]]:
    """Compatibility wrapper used by focused parser tests."""
    return list(iter_archive(payload, price_factor, timeframe))


def month_floor_ms(value: int) -> int:
    date = datetime.fromtimestamp(value / 1000, timezone.utc)
    return int(datetime(date.year, date.month, 1, tzinfo=timezone.utc).timestamp() * 1000)


def next_month_ms(value: int) -> int:
    date = datetime.fromtimestamp(value / 1000, timezone.utc)
    year = date.year + (1 if date.month == 12 else 0)
    month = 1 if date.month == 12 else date.month + 1
    return int(datetime(year, month, 1, tzinfo=timezone.utc).timestamp() * 1000)


def full_archive_months(start_ms: int, end_exclusive_ms: int, now_ms: int | None = None) -> list[str]:
    """List complete calendar months intersecting a half-open source era."""
    now = now_ms or int(datetime.now(timezone.utc).timestamp() * 1000)
    current_month = month_floor_ms(now)
    cursor = month_floor_ms(start_ms)
    months: list[str] = []
    while cursor < end_exclusive_ms and cursor < current_month:
        date = datetime.fromtimestamp(cursor / 1000, timezone.utc)
        months.append(f"{date.year:04d}-{date.month:02d}")
        cursor = next_month_ms(cursor)
    return months


def archive_url(source: str, symbol: str, timeframe: str, month: str) -> str:
    market_path = "spot" if source == "binance_spot" else "futures/um"
    filename = f"{symbol}-{timeframe}-{month}.zip"
    return f"https://data.binance.vision/data/{market_path}/monthly/klines/{symbol}/{timeframe}/{filename}"


def cache_path(source: str, symbol: str, timeframe: str, month: str) -> Path:
    return CACHE_ROOT / source / symbol / timeframe / f"{month}.zip"


def daily_archive_url(source: str, symbol: str, timeframe: str, date: str) -> str:
    if source != "binance_spot" or timeframe != "1m":
        raise ValueError("verified daily fallback is limited to Binance Spot 1m")
    filename = f"{symbol}-{timeframe}-{date}.zip"
    return f"https://data.binance.vision/data/spot/daily/klines/{symbol}/{timeframe}/{filename}"


def daily_cache_path(source: str, symbol: str, timeframe: str, date: str) -> Path:
    return CACHE_ROOT / source / symbol / timeframe / "daily" / f"{date}.zip"


def daily_fallback_sidecar_path(path: Path) -> Path:
    return path.with_name(f"{path.name}.daily-fallback.json")


def month_dates(month: str) -> list[str]:
    try:
        year_text, month_text = month.split("-", 1)
        year = int(year_text)
        month_number = int(month_text)
        if month != f"{year:04d}-{month_number:02d}":
            raise ValueError
        days = calendar.monthrange(year, month_number)[1]
    except (TypeError, ValueError, calendar.IllegalMonthError) as error:
        raise ValueError(f"invalid archive month: {month!r}") from error
    return [f"{month}-{day:02d}" for day in range(1, days + 1)]


def checksum_sidecar_path(path: Path) -> Path:
    """Return the trusted checksum record adjacent to one cached ZIP."""
    return path.with_name(f"{path.name}.sha256.json")


def unavailable_sidecar_path(path: Path) -> Path:
    """Return the negative-availability record adjacent to one package key."""
    return path.with_name(f"{path.name}.unavailable.json")


def request_bytes(url: str) -> bytes:
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "BitLanglangValidation/1.0"})
            with urllib.request.urlopen(request, timeout=90) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            if error.code == 404:
                raise ArchiveUnavailable(f"archive unavailable: {url}") from error
            last_error = error
            retry_after = error.headers.get("Retry-After") if error.headers else None
            try:
                delay = max(float(retry_after or 0), 1.5 * (attempt + 1)) if error.code == 429 else 0.5 * (attempt + 1)
            except ValueError:
                delay = 1.5 * (attempt + 1)
            time.sleep(delay)
        except (
            urllib.error.URLError,
            TimeoutError,
            OSError,
            http.client.IncompleteRead,
            http.client.HTTPException,
        ) as error:
            last_error = error
            time.sleep(0.8 * (attempt + 1))
    raise RuntimeError(f"archive request failed after retries: {url}: {last_error}")


def checksum_value(payload: bytes) -> str:
    text = payload.decode("ascii", errors="strict").strip()
    value = text.split()[0] if text else ""
    if len(value) != 64 or any(char not in "0123456789abcdefABCDEF" for char in value):
        raise ValueError("invalid Data Vision checksum")
    return value.lower()


def validate_zip_crc(payload: bytes, url: str) -> None:
    """Reject malformed ZIPs and force CRC verification of every member."""
    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            bad_member = archive.testzip()
    except zipfile.BadZipFile as error:
        raise RuntimeError(f"invalid ZIP for {url}") from error
    if bad_member is not None:
        raise RuntimeError(f"ZIP CRC failed for {url}: {bad_member}")


def checksum_sidecar(url: str, sha256: str) -> dict[str, Any]:
    return {
        "version": CHECKSUM_SIDECAR_VERSION,
        "url": url,
        "sha256": sha256,
    }


def parse_checksum_sidecar(path: Path, expected_url: str) -> str:
    """Read one exact-schema sidecar and return its trusted ZIP digest."""
    try:
        value = read_json(path)
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
        raise RuntimeError(f"invalid checksum sidecar: {path}") from error
    if not isinstance(value, dict) or set(value) != {"version", "url", "sha256"}:
        raise RuntimeError(f"invalid checksum sidecar schema: {path}")
    if type(value.get("version")) is not int or value["version"] != CHECKSUM_SIDECAR_VERSION:
        raise RuntimeError(f"unsupported checksum sidecar version: {path}")
    if value.get("url") != expected_url:
        raise RuntimeError(f"checksum sidecar URL mismatch: {path}")
    digest = value.get("sha256")
    if (
        not isinstance(digest, str)
        or len(digest) != 64
        or digest != digest.lower()
        or any(char not in "0123456789abcdef" for char in digest)
    ):
        raise RuntimeError(f"invalid checksum sidecar digest: {path}")
    return digest


def unavailable_sidecar(url: str, reason: str) -> dict[str, Any]:
    return {
        "version": UNAVAILABLE_SIDECAR_VERSION,
        "url": url,
        "checkedAt": datetime.now(timezone.utc).isoformat(),
        "reason": reason,
    }


def parse_unavailable_sidecar(path: Path, expected_url: str) -> dict[str, str]:
    try:
        value = read_json(path)
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
        raise RuntimeError(f"invalid unavailable sidecar: {path}") from error
    if not isinstance(value, dict) or set(value) != {"version", "url", "checkedAt", "reason"}:
        raise RuntimeError(f"invalid unavailable sidecar schema: {path}")
    if type(value.get("version")) is not int or value["version"] != UNAVAILABLE_SIDECAR_VERSION:
        raise RuntimeError(f"unsupported unavailable sidecar version: {path}")
    if value.get("url") != expected_url:
        raise RuntimeError(f"unavailable sidecar URL mismatch: {path}")
    checked_at = value.get("checkedAt")
    reason = value.get("reason")
    if not isinstance(checked_at, str) or not isinstance(reason, str) or not reason.strip():
        raise RuntimeError(f"invalid unavailable sidecar evidence: {path}")
    try:
        parsed = datetime.fromisoformat(checked_at.replace("Z", "+00:00"))
    except ValueError as error:
        raise RuntimeError(f"invalid unavailable checkedAt: {path}") from error
    if parsed.tzinfo is None:
        raise RuntimeError(f"unavailable checkedAt lacks timezone: {path}")
    return {"url": expected_url, "checkedAt": checked_at, "reason": reason}


def _write_unavailable_sidecar_for_path(path: Path, url: str, reason: str) -> Path:
    sidecar_path = unavailable_sidecar_path(path)
    positive_path = checksum_sidecar_path(path)
    path.unlink(missing_ok=True)
    positive_path.unlink(missing_ok=True)
    write_json_atomic(sidecar_path, unavailable_sidecar(url, reason))
    return sidecar_path


def _load_cached_verified_artifact(path: Path, url: str) -> bytes:
    """Load one exact URL/path pair without making a network request."""
    sidecar_path = checksum_sidecar_path(path)
    negative_path = unavailable_sidecar_path(path)
    if negative_path.is_file():
        raise RuntimeError(f"conflicting positive and unavailable cache evidence: {path}")
    if not path.is_file():
        raise RuntimeError(f"cached archive is missing: {path}")
    if not sidecar_path.is_file():
        raise RuntimeError(f"checksum sidecar is missing: {sidecar_path}")
    expected = parse_checksum_sidecar(sidecar_path, url)
    try:
        payload = path.read_bytes()
    except OSError as error:
        raise RuntimeError(f"cached archive cannot be read: {path}") from error
    actual = hashlib.sha256(payload).hexdigest()
    if actual != expected:
        raise RuntimeError(
            f"cached archive checksum mismatch for {url}: expected {expected}, got {actual}"
        )
    validate_zip_crc(payload, url)
    return payload


def _load_verified_artifact(path: Path, url: str) -> bytes:
    """Repair/download one immutable Data Vision artifact and bind its digest."""
    sidecar_path = checksum_sidecar_path(path)
    negative_path = unavailable_sidecar_path(path)
    if path.is_file() and sidecar_path.is_file():
        try:
            return _load_cached_verified_artifact(path, url)
        except (OSError, RuntimeError, ValueError, zipfile.BadZipFile):
            pass
    expected = checksum_value(request_bytes(f"{url}.CHECKSUM"))
    if path.is_file():
        try:
            payload = path.read_bytes()
            if hashlib.sha256(payload).hexdigest() == expected:
                validate_zip_crc(payload, url)
                write_json_atomic(sidecar_path, checksum_sidecar(url, expected))
                negative_path.unlink(missing_ok=True)
                return payload
        except (OSError, RuntimeError, ValueError, zipfile.BadZipFile):
            pass
    payload = request_bytes(url)
    actual = hashlib.sha256(payload).hexdigest()
    if actual != expected:
        raise RuntimeError(f"checksum mismatch for {url}: expected {expected}, got {actual}")
    validate_zip_crc(payload, url)
    atomic_bytes(path, payload)
    write_json_atomic(sidecar_path, checksum_sidecar(url, expected))
    negative_path.unlink(missing_ok=True)
    return payload


def is_known_legacy_non_aligned_archive(
    source: str,
    symbol: str,
    timeframe: str,
    month: str,
    payload: bytes,
) -> bool:
    expected = LEGACY_NON_ALIGNED_MONTHLY_SHA256.get(
        (source, symbol, timeframe, month)
    )
    return expected is not None and hashlib.sha256(payload).hexdigest() == expected


def _daily_fallback_manifest(
    source: str,
    symbol: str,
    timeframe: str,
    month: str,
    monthly_url: str,
    monthly_digest: str,
    days: list[dict[str, str]],
) -> dict[str, Any]:
    return {
        "version": DAILY_FALLBACK_SIDECAR_VERSION,
        "source": source,
        "marketSymbol": symbol,
        "timeframe": timeframe,
        "month": month,
        "monthlyUrl": monthly_url,
        "monthlySha256": monthly_digest,
        "policy": DAILY_FALLBACK_POLICY,
        "days": days,
    }


def _parse_daily_fallback_manifest(
    path: Path,
    source: str,
    symbol: str,
    timeframe: str,
    month: str,
    monthly_url: str,
    monthly_digest: str,
) -> list[dict[str, str]]:
    try:
        value = read_json(path)
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
        raise RuntimeError(f"invalid daily fallback sidecar: {path}") from error
    expected_keys = {
        "version", "source", "marketSymbol", "timeframe", "month",
        "monthlyUrl", "monthlySha256", "policy", "days",
    }
    if not isinstance(value, dict) or set(value) != expected_keys:
        raise RuntimeError(f"invalid daily fallback sidecar schema: {path}")
    if (
        type(value.get("version")) is not int
        or value["version"] != DAILY_FALLBACK_SIDECAR_VERSION
        or value.get("source") != source
        or value.get("marketSymbol") != symbol
        or value.get("timeframe") != timeframe
        or value.get("month") != month
        or value.get("monthlyUrl") != monthly_url
        or value.get("monthlySha256") != monthly_digest
        or value.get("policy") != DAILY_FALLBACK_POLICY
    ):
        raise RuntimeError(f"daily fallback sidecar identity mismatch: {path}")
    days = value.get("days")
    expected_dates = month_dates(month)
    if not isinstance(days, list) or len(days) != len(expected_dates):
        raise RuntimeError(f"daily fallback sidecar day coverage mismatch: {path}")
    normalized: list[dict[str, str]] = []
    for expected_date, item in zip(expected_dates, days):
        if not isinstance(item, dict) or set(item) != {"date", "url", "sha256"}:
            raise RuntimeError(f"invalid daily fallback day entry: {path}")
        expected_url = daily_archive_url(source, symbol, timeframe, expected_date)
        digest = item.get("sha256")
        if (
            item.get("date") != expected_date
            or item.get("url") != expected_url
            or not isinstance(digest, str)
            or len(digest) != 64
            or digest != digest.lower()
            or any(char not in "0123456789abcdef" for char in digest)
        ):
            raise RuntimeError(f"daily fallback day identity mismatch: {path}")
        normalized.append({"date": expected_date, "url": expected_url, "sha256": digest})
    return normalized


def write_unavailable_sidecar(
    source: str,
    symbol: str,
    timeframe: str,
    month: str,
    reason: str,
) -> Path:
    """Atomically publish exact-key negative evidence from an official 404."""
    url = archive_url(source, symbol, timeframe, month)
    path = cache_path(source, symbol, timeframe, month)
    # A newly observed official 404 supersedes stale local positive artifacts;
    # publishing the negative record last keeps interruption states fail-closed.
    return _write_unavailable_sidecar_for_path(path, url, reason)


def load_cached_verified_archive(
    source: str,
    symbol: str,
    timeframe: str,
    month: str,
) -> tuple[bytes, str]:
    """Load a ZIP using only its trusted local checksum sidecar.

    This function is deliberately offline. Missing or malformed artifacts are
    fatal and never trigger a network repair; callers can therefore use it as
    the apply-phase gate after a successful prefetch.
    """
    url = archive_url(source, symbol, timeframe, month)
    path = cache_path(source, symbol, timeframe, month)
    return _load_cached_verified_artifact(path, url), url


def _build_daily_fallback_payload(
    source: str,
    symbol: str,
    timeframe: str,
    day_entries: list[dict[str, str]],
) -> tuple[bytes, int]:
    """Rebuild a canonical in-memory month from strictly verified daily ZIPs."""
    csv_output = io.StringIO(newline="")
    writer = csv.writer(csv_output, lineterminator="\n")
    previous_time: int | None = None
    row_count = 0
    for entry in day_entries:
        date = entry["date"]
        url = entry["url"]
        path = daily_cache_path(source, symbol, timeframe, date)
        payload = _load_cached_verified_artifact(path, url)
        actual = hashlib.sha256(payload).hexdigest()
        if actual != entry["sha256"]:
            raise RuntimeError(
                f"daily fallback manifest checksum mismatch for {url}: "
                f"expected {entry['sha256']}, got {actual}"
            )
        start = int(datetime.fromisoformat(f"{date}T00:00:00+00:00").timestamp())
        end = start + 86_400
        for candle in iter_archive(payload, 1.0, timeframe):
            timestamp = int(candle["time"])
            if timestamp < start or timestamp >= end:
                raise ValueError(f"daily archive row falls outside {date}: {url}")
            if previous_time is not None and timestamp <= previous_time:
                raise ValueError(
                    f"daily fallback timestamps are not strictly increasing at {date}"
                )
            previous_time = timestamp
            row_count += 1
            writer.writerow([
                timestamp * 1000,
                repr(float(candle["open"])),
                repr(float(candle["high"])),
                repr(float(candle["low"])),
                repr(float(candle["close"])),
                repr(float(candle["volume"])),
            ])
    if not row_count:
        raise ValueError("daily fallback contains no candles")
    output = io.BytesIO()
    member = zipfile.ZipInfo(f"{symbol}-{timeframe}-verified-daily-fallback.csv")
    member.date_time = (1980, 1, 1, 0, 0, 0)
    member.compress_type = zipfile.ZIP_DEFLATED
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr(member, csv_output.getvalue().encode("utf-8"))
    synthetic = output.getvalue()
    # Validate the cross-day ordering and the final row before exposing bytes
    # to either the prefetch summary or the offline combined apply.
    validated = sum(1 for _ in iter_archive(synthetic, 1.0, timeframe))
    if validated != row_count:
        raise RuntimeError("daily fallback row count changed during reconstruction")
    return synthetic, row_count


def _load_cached_daily_fallback(
    source: str,
    symbol: str,
    timeframe: str,
    month: str,
    monthly_payload: bytes,
    monthly_url: str,
) -> tuple[bytes, int, list[dict[str, str]]]:
    monthly_digest = hashlib.sha256(monthly_payload).hexdigest()
    if not is_known_legacy_non_aligned_archive(
        source, symbol, timeframe, month, monthly_payload
    ):
        raise RuntimeError(
            "daily fallback is not permitted for this exact monthly archive"
        )
    manifest_path = daily_fallback_sidecar_path(
        cache_path(source, symbol, timeframe, month)
    )
    if not manifest_path.is_file():
        raise RuntimeError(f"daily fallback sidecar is missing: {manifest_path}")
    entries = _parse_daily_fallback_manifest(
        manifest_path,
        source,
        symbol,
        timeframe,
        month,
        monthly_url,
        monthly_digest,
    )
    payload, row_count = _build_daily_fallback_payload(
        source, symbol, timeframe, entries
    )
    return payload, row_count, entries


def prepare_verified_daily_fallback(
    source: str,
    symbol: str,
    timeframe: str,
    month: str,
    monthly_payload: bytes,
    monthly_url: str,
) -> dict[str, Any]:
    """Cache every official daily package, then atomically publish its manifest.

    A legacy monthly package must be an exact known digest and must still fail
    the ordinary strict parser for non-alignment.  This prevents the fallback
    from masking any new, modern, or otherwise unrelated malformed archive.
    """
    if not is_known_legacy_non_aligned_archive(
        source, symbol, timeframe, month, monthly_payload
    ):
        raise RuntimeError(
            "daily fallback is not permitted for this exact monthly archive"
        )
    try:
        sum(1 for _ in iter_archive(monthly_payload, 1.0, timeframe))
    except ValueError as error:
        if "timestamp is not 1m-aligned" not in str(error):
            raise RuntimeError(
                "known legacy monthly archive failed for an unexpected reason"
            ) from error
    else:
        raise RuntimeError(
            "known legacy monthly archive no longer exhibits its audited alignment anomaly"
        )

    manifest_path = daily_fallback_sidecar_path(
        cache_path(source, symbol, timeframe, month)
    )
    manifest_existed = manifest_path.is_file()
    entries: list[dict[str, str]] = []
    downloaded_days = 0
    cached_days = 0
    for date in month_dates(month):
        url = daily_archive_url(source, symbol, timeframe, date)
        path = daily_cache_path(source, symbol, timeframe, date)
        existed = path.is_file() and checksum_sidecar_path(path).is_file()
        negative_path = unavailable_sidecar_path(path)
        if negative_path.is_file():
            evidence = parse_unavailable_sidecar(negative_path, url)
            raise RuntimeError(
                f"required daily fallback is proven unavailable: {url}; "
                f"evidence={negative_path}; reason={evidence['reason']}"
            )
        try:
            _load_verified_artifact(path, url)
        except ArchiveUnavailable as error:
            evidence_path = _write_unavailable_sidecar_for_path(path, url, str(error))
            raise RuntimeError(
                f"required daily fallback is unavailable: {url}; evidence={evidence_path}"
            ) from error
        payload = _load_cached_verified_artifact(path, url)
        entries.append({
            "date": date,
            "url": url,
            "sha256": hashlib.sha256(payload).hexdigest(),
        })
        if existed:
            cached_days += 1
        else:
            downloaded_days += 1

    synthetic, row_count = _build_daily_fallback_payload(
        source, symbol, timeframe, entries
    )
    # Exhaustion above validates every daily row plus cross-day ordering.  The
    # manifest is the commit marker and therefore must be published last.
    monthly_digest = hashlib.sha256(monthly_payload).hexdigest()
    write_json_atomic(
        manifest_path,
        _daily_fallback_manifest(
            source,
            symbol,
            timeframe,
            month,
            monthly_url,
            monthly_digest,
            entries,
        ),
    )
    return {
        "status": "cached" if manifest_existed and not downloaded_days else "downloaded",
        "manifest": str(manifest_path),
        "dailyPackages": len(entries),
        "cachedDailyPackages": cached_days,
        "downloadedDailyPackages": downloaded_days,
        "candleRows": row_count,
        "syntheticSha256": hashlib.sha256(synthetic).hexdigest(),
    }


def load_cached_archive_status(
    source: str,
    symbol: str,
    timeframe: str,
    month: str,
) -> dict[str, Any]:
    """Classify one package entirely offline as available or proven 404."""
    url = archive_url(source, symbol, timeframe, month)
    path = cache_path(source, symbol, timeframe, month)
    positive = checksum_sidecar_path(path)
    negative = unavailable_sidecar_path(path)
    if negative.is_file() and (path.is_file() or positive.is_file()):
        raise RuntimeError(f"conflicting positive and unavailable cache evidence: {path}")
    if negative.is_file():
        evidence = parse_unavailable_sidecar(negative, url)
        return {"status": "unavailable", **evidence}
    payload, verified_url = load_cached_verified_archive(
        source, symbol, timeframe, month
    )
    fallback_path = daily_fallback_sidecar_path(path)
    if fallback_path.is_file():
        fallback_payload, row_count, entries = _load_cached_daily_fallback(
            source,
            symbol,
            timeframe,
            month,
            payload,
            verified_url,
        )
        return {
            "status": "available",
            "payload": fallback_payload,
            "url": verified_url,
            "archiveFallback": "official-daily-packages",
            "fallbackPolicy": DAILY_FALLBACK_POLICY,
            "fallbackManifest": str(fallback_path),
            "dailyPackages": len(entries),
            "candleRows": row_count,
        }
    return {"status": "available", "payload": payload, "url": verified_url}


def load_verified_archive(source: str, symbol: str, timeframe: str, month: str) -> tuple[bytes, str]:
    """Load online-repairable cache and publish a trusted checksum sidecar."""
    url = archive_url(source, symbol, timeframe, month)
    path = cache_path(source, symbol, timeframe, month)
    return _load_verified_artifact(path, url), url


def archive_jobs(frame: dict[str, Any], now_ms: int | None = None) -> list[dict[str, Any]]:
    requested_end = repair.parse_iso_ms(frame.get("requestedEnd"))
    if requested_end is None:
        return []
    timeframe = str(frame.get("timeframe") or "1m")
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    requested_end_exclusive = requested_end + interval_ms
    jobs: dict[tuple[str, str, str], dict[str, Any]] = {}
    terminal_boundary = frame.get("terminalBoundary") if isinstance(frame.get("terminalBoundary"), dict) else {}
    for segment in repair.frame_source_segments(frame):
        source = str(segment["source"])
        if source not in SUPPORTED_SOURCES:
            continue
        start = repair.parse_iso_ms(segment.get("start"))
        end = repair.parse_iso_ms(segment.get("end")) or requested_end_exclusive
        # A terminal probe is stronger evidence than stale discovery status.
        # Until the finalizer has been applied, an inactive candidate can still
        # carry an open-ended segment to the shared snapshot. Never plan archive
        # months beyond its proven last candle.
        if (
            terminal_boundary.get("status") == "terminal-detected"
            and terminal_boundary.get("source") == source
            and terminal_boundary.get("marketSymbol") == str(segment.get("marketSymbol"))
        ):
            terminal_last = repair.parse_iso_ms(terminal_boundary.get("lastRealCandle"))
            if terminal_last is not None:
                end = min(end, terminal_last + interval_ms)
        if start is None or end <= start:
            continue
        symbol = str(segment["marketSymbol"])
        factor = float(segment.get("priceFactor", builder.price_factor_for_symbol(symbol)))
        for month in full_archive_months(start, end, now_ms):
            key = (source, symbol, month)
            job = jobs.setdefault(key, {
                "source": source,
                "marketSymbol": symbol,
                "priceFactor": factor,
                "month": month,
                "clipRanges": [],
            })
            job["clipRanges"].append({"start": start, "end": end})
    return list(jobs.values())


def backfill_frame(base: str, timeframe: str, frame: dict[str, Any], workers: int, now_ms: int | None = None) -> dict[str, Any]:
    file_value = frame.get("file") or f"/data/history/{base}/{timeframe}.json"
    path = ROOT / "public" / str(file_value).lstrip("/")
    frame_for_jobs = {**frame, "timeframe": timeframe}
    jobs = archive_jobs(frame_for_jobs, now_ms)
    errors: list[dict[str, Any]] = []
    unavailable: list[dict[str, Any]] = []
    try:
        existing_stats = stream_merge.scan_history_file(path)
        with stream_merge.candidate_store(path) as candidates:
            # Processing packages serially is intentional.  It bounds resident
            # memory to one compressed month plus small JSON/SQLite buffers;
            # ``workers`` remains accepted for CLI compatibility.
            for job in jobs:
                try:
                    source = str(job["source"])
                    market_symbol = str(job["marketSymbol"])
                    month = str(job["month"])
                    payload, url = load_verified_archive(
                        source,
                        market_symbol,
                        timeframe,
                        month,
                    )
                    if is_known_legacy_non_aligned_archive(
                        source, market_symbol, timeframe, month, payload
                    ):
                        prepare_verified_daily_fallback(
                            source,
                            market_symbol,
                            timeframe,
                            month,
                            payload,
                            url,
                        )
                        cached_status = load_cached_archive_status(
                            source, market_symbol, timeframe, month
                        )
                        if (
                            cached_status.get("status") != "available"
                            or not isinstance(cached_status.get("payload"), bytes)
                        ):
                            raise RuntimeError(
                                "verified daily fallback did not reopen offline"
                            )
                        payload = cached_status["payload"]
                    stream_merge.stage_candidates(
                        candidates,
                        iter_archive(payload, float(job["priceFactor"]), timeframe),
                        job["clipRanges"],
                    )
                except ArchiveUnavailable as error:
                    unavailable.append({**job, "error": str(error)})
                except (OSError, RuntimeError, ValueError, zipfile.BadZipFile) as error:
                    errors.append({**job, "error": str(error)})
            if errors:
                return {
                    "base": base,
                    "timeframe": timeframe,
                    "status": "partial",
                    "archivesRequested": len(jobs),
                    "archivesUnavailable": len(unavailable),
                    "existing": existing_stats.count,
                    "added": 0,
                    "errors": errors,
                }
            try:
                merged = stream_merge.merge_history_file(path, candidates)
            except ValueError as error:
                return {
                    "base": base,
                    "timeframe": timeframe,
                    "status": "parse-error",
                    "errors": [str(error)],
                }
    except OSError as error:
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "io-error",
            "errors": [str(error)],
        }

    frame["file"] = f"/data/history/{base}/{timeframe}.json" if merged.total else frame.get("file")
    frame["count"] = merged.total
    if merged.total:
        frame["start"] = repair.iso_ms(int(merged.first_time) * 1000)
        frame["end"] = repair.iso_ms(int(merged.last_time) * 1000)
    frame["archiveBackfill"] = {
        "status": "complete" if not errors else "partial",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "archivesRequested": len(jobs),
        "archivesUnavailable": len(unavailable),
        "added": merged.added,
        "errors": errors,
        # 404s are expected for months before a venue's first archive or a
        # not-yet-published latest month; API repair handles those ranges.
        "unavailable": unavailable[:100],
    }
    frame.pop("coverageAudit", None)
    return {
        "base": base,
        "timeframe": timeframe,
        "status": frame["archiveBackfill"]["status"],
        "archivesRequested": len(jobs),
        "archivesUnavailable": len(unavailable),
        "existing": merged.existing,
        "added": merged.added,
        "errors": errors,
    }


def plan_frame(base: str, timeframe: str, frame: dict[str, Any], now_ms: int | None = None) -> dict[str, Any]:
    planned = archive_jobs({**frame, "timeframe": timeframe}, now_ms)
    return {
        "base": base,
        "timeframe": timeframe,
        "status": "planned",
        "archivesRequested": len(planned),
        "jobsBySource": dict(Counter(str(job["source"]) for job in planned)),
        "firstMonth": min((str(job["month"]) for job in planned), default=None),
        "lastMonth": max((str(job["month"]) for job in planned), default=None),
        "errors": [],
    }


def summarize_reports(reports: list[dict[str, Any]], dry_run: bool) -> dict[str, Any]:
    source_counts: Counter[str] = Counter()
    for report in reports:
        source_counts.update(report.get("jobsBySource", {}))
    max_report = max(reports, key=lambda item: int(item.get("archivesRequested", 0)), default={})
    return {
        "dryRun": dry_run,
        "frames": len(reports),
        "statusCounts": dict(Counter(str(item.get("status")) for item in reports)),
        "totalArchives": sum(int(item.get("archivesRequested", 0)) for item in reports),
        "maxFrameArchives": int(max_report.get("archivesRequested", 0)),
        "maxFrame": f"{max_report.get('base')}/{max_report.get('timeframe')}" if max_report else None,
        "jobsBySource": dict(source_counts),
        "unavailableCount": sum(int(item.get("archivesUnavailable", 0)) for item in reports),
        "errorCount": sum(len(item.get("errors", [])) for item in reports),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="*", help="optional bounded symbol list")
    parser.add_argument("--timeframes", nargs="*", choices=TIMEFRAMES, default=list(TIMEFRAMES))
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--dry-run", action="store_true", help="count archive work without downloading or writing")
    parser.add_argument("--verbose", action="store_true", help="include per-frame plans/reports on stdout")
    args = parser.parse_args()

    index = read_json(INDEX_PATH)
    wanted = {str(item).upper() for item in (args.symbols or [])}
    reports: list[dict[str, Any]] = []
    for base, record in sorted(index.get("symbols", {}).items()):
        if wanted and base.upper() not in wanted:
            continue
        for timeframe in args.timeframes:
            frame = record.get("timeframes", {}).get(timeframe)
            if not isinstance(frame, dict):
                continue
            working_frame = frame if args.dry_run else copy.deepcopy(frame)
            report = (
                plan_frame(base, timeframe, working_frame)
                if args.dry_run
                else backfill_frame(base, timeframe, working_frame, args.workers)
            )
            reports.append(report)
            if not args.dry_run:
                # A failed frame may have populated verified ZIP cache entries,
                # but its staged candles and metadata are never published.
                if report.get("status") == "complete" and not report.get("errors"):
                    record["timeframes"][timeframe] = working_frame
                    index["symbols"][base] = record
                    index["generatedAt"] = datetime.now(timezone.utc).isoformat()
                    write_json_atomic(INDEX_PATH, index)
                write_json_atomic(
                    REPORT_PATH,
                    {
                        "generatedAt": datetime.now(timezone.utc).isoformat(),
                        "reports": reports,
                    },
                )
    output = summarize_reports(reports, args.dry_run)
    if args.verbose:
        output["reports"] = reports
    print(json.dumps(output, ensure_ascii=False))
    if output["errorCount"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
