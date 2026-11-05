"""Add source-priority fallback provenance to v1 history.

This is a resumable migration, not a synthetic data generator.  It preserves
every locally stored candle, normalizes only proven 1000-token quote units,
downloads a missing prefix from validated venues, and uses a lower-priority
alternate only for a window that the higher-priority source cannot cover.
Current-tail eligibility is independent from historical eligibility.

The migration deliberately stops at the frame's current requested end.  After
it succeeds, ``set_post_trade_tail.py --latest`` and
``repair_history_gaps.py`` can extend every frame to the current completed
candle.  ``sourceSegments`` lets that repair choose the correct source for
each historical gap instead of applying the newest venue to an older period.
"""

from __future__ import annotations

import argparse
import bisect
import json
import os
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from collections import Counter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import build_symbol_history as builder  # noqa: E402
import asset_identity  # noqa: E402
import repair_history_gaps as repair  # noqa: E402
import validate_market as market  # noqa: E402
import stream_history_merge as stream_merge  # noqa: E402


INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
REPORT_PATH = ROOT / "validation" / "reports" / "history_source_segments.json"
LOW_TIMEFRAMES = ("1m", "5m", "15m")
SEGMENTATION_VERSION = 6
OKX_ARCHIVE_START_MS = int(datetime(2023, 7, 1, tzinfo=timezone.utc).timestamp() * 1000)
ARCHIVE_SOURCES = {"binance", "binance_spot"}
# Keep all source decisions on the same policy as the validated history
# builder.  In particular, an earlier Binance prefix is allowed only before
# the first verified OKX candle; it cannot own the later OKX interval.
SOURCE_PRIORITY = dict(builder.SOURCE_PRIORITY)
# Base-symbol identity can change even when an exchange later reuses the same
# ticker.  A candidate whose first real candle predates this boundary belongs
# to a different asset era and must never be spliced into the selected asset.
ASSET_IDENTITY_NOT_BEFORE_MS = {
    base: asset_identity.not_before_ms(base)
    for base in asset_identity.ASSET_IDENTITY_ERAS
}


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


def iso_ms(value: int | None) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value / 1000, timezone.utc).isoformat()


def contract_key(contract: dict[str, Any]) -> tuple[str, str, float]:
    symbol = str(contract["marketSymbol"])
    return (
        str(contract["source"]),
        symbol,
        float(contract.get("priceFactor", builder.price_factor_for_symbol(symbol))),
    )


def contract_record(source: str, symbol: str) -> dict[str, Any]:
    return {
        "source": source,
        "marketSymbol": symbol,
        "priceFactor": builder.price_factor_for_symbol(symbol),
    }


def asset_identity_not_before_ms(base: str) -> int | None:
    """Return the inclusive UTC lower bound for a reused base-symbol identity."""
    return asset_identity.not_before_ms(base)


def candidate_belongs_to_asset_era(base: str, first_candle_ms: int) -> bool:
    """Reject a whole contract when its real history begins in an older era."""
    not_before = asset_identity_not_before_ms(base)
    return not_before is None or first_candle_ms >= not_before


def binance_spot_contracts(cache: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Return only exact-base USDT spot markets.

    LUNC/LUNA is excluded because it is an asset fork, not a quote-unit alias.
    SHIB and PEPE spot symbols quote one token directly, so they require no
    1000-token conversion.
    """
    url = "https://api.binance.com/api/v3/exchangeInfo"
    if url not in cache:
        try:
            cache[url] = market.get_json(url)
        except RuntimeError:
            return {}
    result: dict[str, dict[str, Any]] = {}
    rows = cache[url].get("symbols", []) if isinstance(cache[url], dict) else []
    for row in rows:
        if row.get("status") not in {"TRADING", "BREAK"} or row.get("quoteAsset") != "USDT":
            continue
        base = str(row.get("baseAsset") or "").upper()
        symbol = str(row.get("symbol") or "")
        if base and symbol:
            result.setdefault(base, {
                **contract_record("binance_spot", symbol),
                "historyCandidate": True,
                "activeAtDiscovery": row.get("status") == "TRADING",
            })
    return result


def okx_live_swap_contracts(cache: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Return exact-base live OKX USDT swaps as latest-tail candidates."""
    url = "https://www.okx.com/api/v5/public/instruments?instType=SWAP"
    if url not in cache:
        try:
            cache[url] = market.get_json(url)
        except RuntimeError:
            return {}
    payload = cache[url]
    if not isinstance(payload, dict) or str(payload.get("code")) != "0":
        return {}
    result: dict[str, dict[str, Any]] = {}
    for row in payload.get("data", []) if isinstance(payload.get("data"), list) else []:
        symbol = str(row.get("instId") or "")
        if (
            row.get("instType") != "SWAP"
            or row.get("settleCcy") != "USDT"
            or row.get("state") != "live"
            or not symbol.endswith("-USDT-SWAP")
        ):
            continue
        base = symbol.removesuffix("-USDT-SWAP").upper()
        try:
            listing_ms = int(str(row.get("listTime")))
        except (TypeError, ValueError):
            continue
        if base and listing_ms >= 0:
            result.setdefault(base, {
                **contract_record("okx", symbol),
                "historyCandidate": True,
                "activeAtDiscovery": True,
                "listingTimeMs": listing_ms,
            })
    return result


def bybit_live_contracts(cache: dict[str, Any], *, spot: bool = False) -> dict[str, dict[str, Any]]:
    """Return exact-base live Bybit USDT markets as latest-tail candidates."""
    category = "spot" if spot else "linear"
    source = "bybit_spot" if spot else "bybit"
    url = f"https://api.bybit.com/v5/market/instruments-info?category={category}&limit=1000"
    if url not in cache:
        try:
            cache[url] = market.get_json(url)
        except RuntimeError:
            return {}
    payload = cache[url]
    if not isinstance(payload, dict) or payload.get("retCode") != 0:
        return {}
    result_payload = payload.get("result")
    if not isinstance(result_payload, dict) or result_payload.get("category") != category:
        return {}
    rows = result_payload.get("list")
    if not isinstance(rows, list):
        return {}
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row.get("quoteCoin") != "USDT" or row.get("status") != "Trading":
            continue
        if not spot and row.get("contractType") != "LinearPerpetual":
            continue
        base = str(row.get("baseCoin") or "").upper()
        symbol = str(row.get("symbol") or "")
        try:
            listing_ms = int(str(row.get("launchTime")))
        except (TypeError, ValueError):
            continue
        if base and symbol and listing_ms >= 0:
            result.setdefault(base, {
                **contract_record(source, symbol),
                "historyCandidate": True,
                "activeAtDiscovery": True,
                "listingTimeMs": listing_ms,
            })
    # These are explicit 1000-token quote units, never asset-name aliases.
    for alias, record in asset_identity.EXPLICIT_UNIT_ALIASES.items():
        base = str(record["baseSymbol"])
        row = result.get(alias)
        if row and base not in result:
            result[base] = row
    return result


def live_tail_contracts(cache: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Combine exact-asset current venues without inventing symbol aliases."""
    combined: dict[str, list[dict[str, Any]]] = {}
    for contracts in (
        okx_live_swap_contracts(cache),
        bybit_live_contracts(cache),
        bybit_live_contracts(cache, spot=True),
    ):
        for base, contract in contracts.items():
            choices = combined.setdefault(base, [])
            if contract_key(contract) not in {contract_key(item) for item in choices}:
                choices.append(contract)
    return combined


def first_actual_candle_ms(contract: dict[str, Any], cache: dict[tuple[str, str], int | None]) -> int | None:
    """Probe a first real 1m kline; listing metadata alone is insufficient."""
    source, symbol, _ = contract_key(contract)
    key = (source, symbol)
    if key in cache:
        return cache[key]
    if source in {"binance", "binance_spot"}:
        host = (
            "https://api.binance.com/api/v3/klines"
            if source == "binance_spot"
            else "https://fapi.binance.com/fapi/v1/klines"
        )
        url = f"{host}?symbol={symbol}&interval=1m&startTime=0&limit=1"
        try:
            rows = market.parse_candles(source, market.get_json(url))
        except RuntimeError:
            rows = []
    elif source in {"okx", "bybit", "bybit_spot"}:
        try:
            listing_ms = int(contract["listingTimeMs"])
        except (KeyError, TypeError, ValueError):
            cache[key] = None
            return None
        page_size = builder.OKX_USABLE_PAGE_SIZE if source == "okx" else 1000
        probe_end_ms = listing_ms + (page_size - 1) * 60_000
        _, fetched, error = builder.fetch_chunk(
            source, symbol, "1m", listing_ms, probe_end_ms, float(contract.get("priceFactor", 1.0))
        )
        rows = [] if error else [
            {
                "timestamp": int(row["time"]) * 1000,
                "open": row["open"],
                "high": row["high"],
                "low": row["low"],
                "close": row["close"],
                "volume": row["volume"],
            }
            for row in fetched
        ]
    else:
        rows = []
    result = min((int(row["timestamp"]) for row in rows), default=None)
    cache[key] = result
    return result


def merge_adjacent_segments(segments: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: list[dict[str, Any]] = []
    for segment in segments:
        start = repair.parse_iso_ms(segment.get("start"))
        end = repair.parse_iso_ms(segment.get("end"))
        if start is None or (end is not None and end <= start):
            continue
        normalized = {
            "source": str(segment["source"]),
            "marketSymbol": str(segment["marketSymbol"]),
            "priceFactor": float(segment.get("priceFactor", builder.price_factor_for_symbol(str(segment["marketSymbol"])))),
            "start": iso_ms(start),
            "end": iso_ms(end),
        }
        if merged and contract_key(merged[-1]) == contract_key(normalized) and merged[-1].get("end") == normalized["start"]:
            merged[-1]["end"] = normalized["end"]
        else:
            merged.append(normalized)
    return merged


def plan_source_segments(
    canonical: dict[str, Any],
    canonical_start_ms: int,
    existing: dict[str, Any] | None,
    existing_start_ms: int | None,
    existing_end_ms: int | None,
    interval_ms: int,
    history_fast: dict[str, Any] | None,
    history_fast_start_ms: int | None,
    active_tail: dict[str, Any] | None,
    active_tail_start_ms: int | None,
    preserved_segments: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Plan continuous provenance with strict source-priority fallback.

    ``canonical`` is the audited primary contract. ``history_fast`` is a
    verified fallback and may contribute only while the canonical contract has
    not produced its first real candle. It must never cover a later canonical
    interval because it starts earlier or is cheaper to retrieve. ``active_tail``
    is used only for a separately verified terminal interval. Existing rows are
    retained as values, but their old source plan is not allowed to dictate a
    newly planned prefix.
    """
    segments: list[dict[str, Any]] = []

    def source_priority(contract: dict[str, Any]) -> int:
        return SOURCE_PRIORITY.get(str(contract.get("source")), 99)

    def contract_key(contract: dict[str, Any]) -> tuple[str, str, float]:
        return (
            str(contract.get("source")),
            str(contract.get("marketSymbol")),
            float(contract.get("priceFactor", 1.0)),
        )

    history_sources: list[tuple[dict[str, Any], int]] = [(canonical, canonical_start_ms)]
    if history_fast is not None and history_fast_start_ms is not None:
        history_sources.append((history_fast, history_fast_start_ms))
    reliable_start_ms = min(start for _, start in history_sources)

    def add(contract: dict[str, Any], start: int, end: int | None) -> None:
        if end is not None and end <= start:
            return
        segments.append({**contract, "start": iso_ms(start), "end": iso_ms(end)})

    def history_contract_at(timestamp_ms: int) -> dict[str, Any]:
        available = [
            (source_priority(contract), start, contract)
            for contract, start in history_sources
            if start <= timestamp_ms
        ]
        if not available:
            return canonical
        return min(
            available,
            key=lambda item: (item[0], item[1], str(item[2].get("marketSymbol"))),
        )[2]

    def add_history_prefix(end: int) -> None:
        if end <= reliable_start_ms:
            return
        boundaries = sorted({
            reliable_start_ms,
            *(start for _, start in history_sources if reliable_start_ms < start < end),
            end,
        })
        for start, following in zip(boundaries, boundaries[1:]):
            add(history_contract_at(start), start, following)

    if existing is None or existing_start_ms is None or existing_end_ms is None:
        if active_tail is not None and active_tail_start_ms is not None:
            tail_start = max(reliable_start_ms, active_tail_start_ms)
            add_history_prefix(tail_start)
            add(active_tail, tail_start, None)
        elif history_fast is not None and history_fast_start_ms is not None:
            boundary = max(canonical_start_ms, history_fast_start_ms)
            add_history_prefix(boundary)
            # Without a verified active tail, retain the highest-priority
            # source at the boundary. An earlier lower-priority source must not
            # silently take over the canonical venue after it starts.
            add(history_contract_at(boundary), boundary, None)
        else:
            add(canonical, canonical_start_ms, None)
        return merge_adjacent_segments(segments)

    preserved_end = existing_end_ms + interval_ms
    previous = merge_adjacent_segments(preserved_segments or [])
    if previous:
        # Older plans may contain the exact prefix routing being migrated
        # (v3's ICP path switched spot -> OKX). Only provenance covering the
        # first actual on-disk row onward is a middle interval worth retaining;
        # recompute everything before ``existing_start_ms`` under current rules.
        add_history_prefix(existing_start_ms)
        cursor = existing_start_ms
        for segment in previous:
            segment_start = repair.parse_iso_ms(segment.get("start"))
            segment_end = repair.parse_iso_ms(segment.get("end"))
            if segment_start is None:
                continue
            start = max(cursor, existing_start_ms, segment_start)
            end = min(preserved_end, segment_end if segment_end is not None else preserved_end)
            if start > cursor:
                # v1 is expected to be continuous. If damaged metadata has a
                # hole, keep the last proven source (or canonical at the
                # beginning) rather than leaving an overlapping plan.
                bridge = segments[-1] if segments else history_contract_at(cursor)
                add(bridge, cursor, start)
            add(segment, start, end)
            cursor = max(cursor, end)
            if cursor >= preserved_end:
                break
        if cursor < preserved_end:
            add(segments[-1] if segments else existing, cursor, preserved_end)
    else:
        add_history_prefix(existing_start_ms)
        add(existing, existing_start_ms, preserved_end)

    current = segments[-1] if segments else existing
    if active_tail is not None and active_tail_start_ms is not None:
        tail_boundary = max(preserved_end, active_tail_start_ms)
        add(current, preserved_end, tail_boundary)
        add(active_tail, tail_boundary, None)
    else:
        # No verified active candidate exists. Retain the last real source as
        # the terminal candidate; finalize_history_terminals will bound it to
        # its proven last candle rather than claiming it reaches latest.
        add(current, preserved_end, None)
    return merge_adjacent_segments(segments)


def jobs_for_segment(
    segment: dict[str, Any], timeframe: str, start_ms: int, end_ms: int
) -> list[dict[str, Any]]:
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    source = str(segment["source"])
    page_size = builder.OKX_USABLE_PAGE_SIZE if source == "okx" else 1000
    jobs: list[dict[str, Any]] = []
    cursor = start_ms
    while cursor <= end_ms:
        request_end = min(end_ms, cursor + (page_size - 1) * interval_ms)
        fetch_end = request_end
        jobs.append({**segment, "startMs": cursor, "endMs": request_end, "fetchEndMs": fetch_end})
        cursor = request_end + interval_ms
    return jobs


def prefix_jobs(
    segments: list[dict[str, Any]], timeframe: str, start_ms: int, end_ms: int
) -> list[dict[str, Any]]:
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    jobs: list[dict[str, Any]] = []
    for segment in segments:
        segment_start = repair.parse_iso_ms(segment.get("start"))
        segment_end = repair.parse_iso_ms(segment.get("end"))
        clipped_start = max(start_ms, segment_start) if segment_start is not None else start_ms
        clipped_end = min(end_ms, segment_end - interval_ms) if segment_end is not None else end_ms
        if clipped_end >= clipped_start:
            jobs.extend(jobs_for_segment(segment, timeframe, clipped_start, clipped_end))
    return jobs


def cache_stats_for_jobs(jobs: list[dict[str, Any]], timeframe: str) -> dict[str, int]:
    """Classify exact planned request URLs without performing HTTP requests."""
    hits = 0
    for job in jobs:
        url = builder.history_query_url(
            str(job["source"]),
            str(job["marketSymbol"]),
            timeframe,
            int(job["startMs"]),
            int(job["fetchEndMs"]),
        )
        if market.cache_key(url).exists():
            hits += 1
    return {"cacheHits": hits, "networkMisses": len(jobs) - hits}


def defer_archive_jobs(
    jobs: list[dict[str, Any]], timeframe: str
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Keep API work only where no official monthly archive can cover it.

    Binance Data Vision covers complete historical months for both spot and
    USD-M futures. OKX publishes candlestick month archives from July 2023.
    A single OKX page that crosses that boundary is clipped so the older,
    non-archive portion is still fetched without duplicating archive rows.
    """
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    api_jobs: list[dict[str, Any]] = []
    deferred: list[dict[str, Any]] = []
    for job in jobs:
        source = str(job["source"])
        start = int(job["startMs"])
        end = int(job["endMs"])
        if source in ARCHIVE_SOURCES:
            deferred.append(job)
            continue
        if source == "okx" and end >= OKX_ARCHIVE_START_MS:
            if start < OKX_ARCHIVE_START_MS:
                older = {
                    **job,
                    "endMs": OKX_ARCHIVE_START_MS - interval_ms,
                    "fetchEndMs": OKX_ARCHIVE_START_MS - interval_ms,
                }
                if int(older["endMs"]) >= start:
                    api_jobs.append(older)
            deferred.append({**job, "startMs": max(start, OKX_ARCHIVE_START_MS)})
            continue
        api_jobs.append(job)
    return api_jobs, deferred


def fetch_jobs_to_store(
    connection: Any,
    jobs: list[dict[str, Any]],
    timeframe: str,
    workers: int,
) -> list[dict[str, Any]]:
    """Fetch into disk-backed candidates with only a bounded future set."""
    errors: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
        job_iterator = iter(jobs)
        pending: dict[Any, dict[str, Any]] = {}

        def submit_one(job: dict[str, Any]) -> None:
            future = executor.submit(
                builder.fetch_chunk,
                str(job["source"]),
                str(job["marketSymbol"]),
                timeframe,
                int(job["startMs"]),
                int(job["fetchEndMs"]),
                float(job["priceFactor"]),
            )
            pending[future] = job

        for _ in range(max(1, workers) * 2):
            job = next(job_iterator, None)
            if job is None:
                break
            submit_one(job)

        while pending:
            future = next(as_completed(tuple(pending)))
            job = pending.pop(future)
            try:
                url, rows, error = future.result()
                if not error:
                    stream_merge.stage_candidates(
                        connection,
                        rows,
                        [{"start": int(job["startMs"]), "end": int(job["endMs"])}],
                        end_inclusive=True,
                    )
                else:
                    errors.append({
                        "source": job["source"],
                        "marketSymbol": job["marketSymbol"],
                        "start": iso_ms(int(job["startMs"])),
                        "end": iso_ms(int(job["endMs"])),
                        "url": url,
                        "error": error,
                    })
            except (OSError, RuntimeError, ValueError) as error:
                errors.append({
                    "source": job["source"],
                    "marketSymbol": job["marketSymbol"],
                    "start": iso_ms(int(job["startMs"])),
                    "end": iso_ms(int(job["endMs"])),
                    "url": None,
                    "error": str(error),
                })
            following = next(job_iterator, None)
            if following is not None:
                submit_one(following)
    return errors


def normalize_alias_rows(
    rows: list[dict[str, Any]],
    frame: dict[str, Any],
    reference_rows: list[dict[str, Any]],
) -> dict[str, int]:
    """Normalize only rows whose 1000x ratio is proven by canonical 1h data."""
    symbol = str(frame.get("marketSymbol") or "")
    desired_factor = builder.price_factor_for_symbol(symbol)
    if desired_factor == 1.0:
        return {"scaled": 0, "alreadyCanonical": len(rows), "unresolved": 0}
    references = sorted(
        (int(row["time"]), float(row["close"]))
        for row in reference_rows
        if isinstance(row, dict) and row.get("time") is not None and float(row.get("close", 0)) > 0
    )
    reference_times = [item[0] for item in references]
    expected_ratio = 1.0 / desired_factor
    audit = {"scaled": 0, "alreadyCanonical": 0, "unresolved": 0}
    for row in rows:
        try:
            timestamp = int(row["time"])
            close = float(row["close"])
        except (KeyError, TypeError, ValueError):
            audit["unresolved"] += 1
            continue
        position = bisect.bisect_right(reference_times, timestamp) - 1
        if position < 0 or timestamp - references[position][0] > 24 * 60 * 60:
            audit["unresolved"] += 1
            continue
        reference_close = references[position][1]
        ratio = close / reference_close if reference_close else 0.0
        if expected_ratio / 10 <= ratio <= expected_ratio * 10:
            for key in ("open", "high", "low", "close"):
                row[key] = float(row[key]) * desired_factor
            audit["scaled"] += 1
        elif 0.1 <= ratio <= 10:
            audit["alreadyCanonical"] += 1
        else:
            audit["unresolved"] += 1
    return audit


def reference_points(path: Path) -> tuple[list[int], list[float]]:
    """Stream a modest 1h reference into compact parallel scalar arrays."""
    timestamps: list[int] = []
    closes: list[float] = []
    if not path.exists():
        return timestamps, closes
    previous: int | None = None
    for row in stream_merge.iter_json_array(path):
        timestamp = stream_merge.candle_timestamp(row, "canonical reference")
        try:
            close = float(row["close"])
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError("canonical reference has an invalid close") from error
        if previous is not None and timestamp <= previous:
            raise ValueError("canonical reference timestamps are not strictly increasing")
        previous = timestamp
        if close > 0:
            timestamps.append(timestamp)
            closes.append(close)
    return timestamps, closes


def alias_transformer(
    market_symbol: str,
    reference_times: list[int],
    reference_closes: list[float],
) -> tuple[Any | None, dict[str, int] | None]:
    """Build an idempotent, evidence-gated streaming quote-unit transform."""
    desired_factor = builder.price_factor_for_symbol(market_symbol)
    if desired_factor == 1.0:
        return None, None
    expected_ratio = 1.0 / desired_factor
    audit = {"scaled": 0, "alreadyCanonical": 0, "unresolved": 0}

    def transform(row: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        try:
            timestamp = int(row["time"])
            close = float(row["close"])
        except (KeyError, TypeError, ValueError):
            audit["unresolved"] += 1
            return row, False
        position = bisect.bisect_right(reference_times, timestamp) - 1
        if position < 0 or timestamp - reference_times[position] > 24 * 60 * 60:
            audit["unresolved"] += 1
            return row, False
        reference_close = reference_closes[position]
        ratio = close / reference_close if reference_close else 0.0
        if expected_ratio / 10 <= ratio <= expected_ratio * 10:
            try:
                scaled = {
                    key: float(row[key]) * desired_factor
                    for key in ("open", "high", "low", "close")
                }
            except (KeyError, TypeError, ValueError):
                audit["unresolved"] += 1
                return row, False
            row.update(scaled)
            audit["scaled"] += 1
            return row, True
        if 0.1 <= ratio <= 10:
            audit["alreadyCanonical"] += 1
            return row, False
        audit["unresolved"] += 1
        return row, False

    return transform, audit


def audit_alias_history(
    path: Path,
    market_symbol: str,
    reference_times: list[int],
    reference_closes: list[float],
) -> dict[str, int] | None:
    """Prove every existing alias row's quote unit before any publication.

    The streaming merge replaces the destination atomically, but its row
    transformer is evaluated while that replacement is being built.  A
    separate read-only pass is therefore the publication gate: unresolved
    rows leave the original file and index untouched.
    """

    transform, audit = alias_transformer(
        market_symbol,
        reference_times,
        reference_closes,
    )
    if transform is None or audit is None:
        return None
    for row in stream_merge.iter_json_array(path):
        transform(dict(row))
    return audit


def choose_history_and_active_tail_contracts(
    base: str,
    existing: dict[str, Any] | None,
    existing_start_ms: int | None,
    spot_contracts: dict[str, dict[str, Any]],
    futures_contracts: dict[str, dict[str, Any]],
    first_cache: dict[tuple[str, str], int | None],
    additional_tail_contracts: dict[str, list[dict[str, Any]]] | None = None,
    preferred_tail_contract: dict[str, Any] | None = None,
) -> tuple[
    dict[str, Any] | None,
    int | None,
    dict[str, Any] | None,
    int | None,
]:
    """Choose the best source independently for history and current tail.

    Source priority is the first ordering key.  First-real-candle time is only
    used after source priority, so a Binance/Bybit contract cannot win over an
    eligible OKX contract merely because it has an older listing.
    """
    history_candidates: list[tuple[int, int, int, dict[str, Any]]] = []
    active_candidates: list[tuple[int, int, int, dict[str, Any]]] = []
    history_discovered = [
        contract
        for contract in (futures_contracts.get(base), spot_contracts.get(base))
        if contract is not None
    ]
    tail_discovered = list((additional_tail_contracts or {}).get(base, []))
    discovered_by_key = {
        contract_key(contract): contract
        for contract in [*history_discovered, *tail_discovered]
    }
    # Existing data is first-candle evidence. Enrich it with current exchange
    # status only when it is the exact same contract; otherwise active state is
    # unknown and it cannot own the unbounded tail.
    exact_existing_active: tuple[int, int, int, dict[str, Any]] | None = None
    if existing is not None and existing_start_ms is not None:
        matching = discovered_by_key.get(contract_key(existing), {})
        enriched = {**existing, **matching}
        if candidate_belongs_to_asset_era(base, existing_start_ms):
            history_candidates.append((
                SOURCE_PRIORITY.get(str(enriched["source"]), 99),
                existing_start_ms,
                0,
                enriched,
            ))
        if (
            candidate_belongs_to_asset_era(base, existing_start_ms)
            and enriched.get("activeAtDiscovery") is True
        ):
            exact_existing_active = (
                SOURCE_PRIORITY.get(str(enriched["source"]), 99),
                existing_start_ms,
                0,
                enriched,
            )
            active_candidates.append(exact_existing_active)
    for priority, contract in enumerate(history_discovered, start=1):
        first = first_actual_candle_ms(contract, first_cache)
        if first is not None and candidate_belongs_to_asset_era(base, first):
            candidate = (
                SOURCE_PRIORITY.get(str(contract["source"]), 99),
                first,
                priority,
                contract,
            )
            history_candidates.append(candidate)
            if contract.get("activeAtDiscovery") is True:
                active_candidates.append(candidate)
    for priority, contract in enumerate(tail_discovered, start=100):
        first = first_actual_candle_ms(contract, first_cache)
        if first is not None and candidate_belongs_to_asset_era(base, first):
            candidate = (
                SOURCE_PRIORITY.get(str(contract["source"]), 99),
                first,
                priority,
                contract,
            )
            # Keep the exact canonical contract in the candidate set.  The old
            # implementation excluded it so an earlier alternate could win;
            # that is precisely the source-selection bug this migration fixes.
            history_candidates.append(candidate)
            if contract.get("activeAtDiscovery") is True:
                active_candidates.append(candidate)
    if history_candidates:
        _, history_first, _, history_contract = min(
            history_candidates,
            key=lambda item: (item[0], item[1], item[2], str(item[3]["marketSymbol"])),
        )
    else:
        history_contract, history_first = None, None
    preferred_active = next(
        (
            item
            for item in active_candidates
            if preferred_tail_contract is not None
            and contract_key(item[3]) == contract_key(preferred_tail_contract)
        ),
        None,
    )
    if active_candidates:
        _, tail_first, _, tail_contract = min(
            active_candidates,
            key=lambda item: (
                item[0],
                0 if preferred_active is not None and item is preferred_active else 1,
                item[1],
                item[2],
                str(item[3]["marketSymbol"]),
            ),
        )
    else:
        tail_contract, tail_first = None, None
    return history_contract, history_first, tail_contract, tail_first


def needs_segment_replan(frame: dict[str, Any]) -> bool:
    """Any older plan must be rebuilt under the current provenance policy."""
    return (
        frame.get("sourceSegmentationVersion") != SEGMENTATION_VERSION
        or not isinstance(frame.get("sourceSegments"), list)
        or not frame.get("sourceSegments")
    )


def contract_at_time(source_segments: list[dict[str, Any]], timestamp_ms: int) -> dict[str, Any] | None:
    for segment in merge_adjacent_segments(source_segments):
        start = repair.parse_iso_ms(segment.get("start"))
        end = repair.parse_iso_ms(segment.get("end"))
        if start is not None and start <= timestamp_ms and (end is None or timestamp_ms < end):
            return {
                "source": segment["source"],
                "marketSymbol": segment["marketSymbol"],
                "priceFactor": float(segment["priceFactor"]),
            }
    return None


def source_policy_rebuild_reason(
    frame: dict[str, Any],
    canonical: dict[str, Any],
    previous_segments: list[dict[str, Any]],
) -> str | None:
    """Refuse to relabel an old frame whose values came from another source.

    A source-policy migration changes which venue must supply the candle
    values; it is not a metadata-only migration.  Older frames were allowed
    to choose the earliest/cheapest venue, so their existing rows cannot be
    safely retained under a newly preferred OKX contract.  A verified v6
    frame may contain lower-priority fallback segments, but an older frame
    must be rebuilt before it can receive v6 provenance metadata.
    """
    if frame.get("sourceSegmentationVersion") == SEGMENTATION_VERSION:
        return None
    canonical_key = contract_key(canonical)
    previous_keys = {
        contract_key(segment)
        for segment in previous_segments
        if isinstance(segment, dict)
    }
    differing = sorted(previous_keys - {canonical_key})
    if not differing:
        return None
    rendered = ", ".join(f"{source}:{market_symbol}" for source, market_symbol, _ in differing)
    return (
        "existing frame uses stale source provenance "
        f"({rendered}); rebuild candle values under the audited primary "
        f"contract {canonical['source']}:{canonical['marketSymbol']} before publishing "
        f"sourceSegmentationVersion={SEGMENTATION_VERSION}"
    )


def migrate_frame(
    base: str,
    symbol_record: dict[str, Any],
    timeframe: str,
    spot_contracts: dict[str, dict[str, Any]],
    futures_contracts: dict[str, dict[str, Any]],
    first_cache: dict[tuple[str, str], int | None],
    workers: int,
    dry_run: bool,
    additional_tail_contracts: dict[str, list[dict[str, Any]]] | None = None,
    audited_contract: dict[str, Any] | None = None,
) -> dict[str, Any]:
    frame = symbol_record.get("timeframes", {}).get(timeframe, {})
    # The v1 index may contain a source chosen by the old earliest-history
    # optimizer. Prefer the immutable normalized trade-policy contract when it
    # is available so a replan can actually move the chart back to OKX.
    canonical = (
        dict(audited_contract)
        if isinstance(audited_contract, dict)
        else contract_record(str(symbol_record["source"]), str(symbol_record["marketSymbol"]))
    )
    canonical["priceFactor"] = float(symbol_record.get("priceFactor", canonical["priceFactor"]))
    # Listing metadata can precede the first real candle by months (FIL is a
    # known example).  A completed canonical 1h frame is direct evidence of
    # the earliest exchange-aligned bar and prevents thousands of pointless
    # requests for a period where the venue returned no market data.
    canonical_hour = symbol_record.get("timeframes", {}).get("1h", {})
    canonical_hour_start = (
        repair.parse_iso_ms(canonical_hour.get("start"))
        if canonical_hour.get("source") == canonical["source"]
        and canonical_hour.get("marketSymbol") == canonical["marketSymbol"]
        else None
    )
    listing_start_ms = repair.parse_iso_ms(
        symbol_record.get("listingTime") or symbol_record.get("requestedStart") or frame.get("requestedStart")
    )
    canonical_discovered = next(
        (
            contract
            for contract in (additional_tail_contracts or {}).get(base, [])
            if contract_key(contract) == contract_key(canonical)
        ),
        None,
    )
    canonical_probe = canonical_discovered
    if canonical_probe is None and listing_start_ms is not None:
        canonical_probe = {**canonical, "listingTimeMs": listing_start_ms}
    canonical_actual_start = (
        first_actual_candle_ms(canonical_probe, first_cache)
        if canonical_probe is not None
        else None
    )
    # The first hourly bar proves there was no complete hour earlier, but the
    # first real minute may lie inside the preceding partial hour (ARB's
    # 14:35 trade before its first 15:00 hourly bar is the regression case).
    # Bound metadata by at most one partial-hour lookback instead of replacing
    # it with the hourly open outright.
    if canonical_actual_start is not None:
        requested_start_ms = canonical_actual_start
    elif canonical_hour_start is not None:
        proven_lower_bound = canonical_hour_start - (3_600_000 - int(market.INTERVALS[timeframe]["ms"]))
        requested_start_ms = max(listing_start_ms or proven_lower_bound, proven_lower_bound)
    else:
        requested_start_ms = listing_start_ms
    requested_end_ms = repair.parse_iso_ms(frame.get("requestedEnd") or symbol_record.get("requestedEnd"))
    if requested_start_ms is None or requested_end_ms is None:
        return {"base": base, "timeframe": timeframe, "status": "missing-boundary", "errors": []}
    interval_ms = int(market.INTERVALS[timeframe]["ms"])
    requested_start_ms -= requested_start_ms % interval_ms
    requested_end_ms -= requested_end_ms % interval_ms

    path = ROOT / "public" / str(frame.get("file") or f"/data/history/{base}/{timeframe}.json").lstrip("/")
    try:
        existing_stats = stream_merge.scan_history_file(path)
    except (OSError, UnicodeError, ValueError) as error:
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "parse-error",
            "jobs": 0,
            "archiveDeferredJobs": 0,
            "existing": 0,
            "added": 0,
            "errors": [{"error": f"cannot stream history: {error}"}],
        }
    existing_start_ms = (
        int(existing_stats.first_time) * 1000
        if existing_stats.first_time is not None else None
    )
    existing_end_ms = (
        int(existing_stats.last_time) * 1000
        if existing_stats.last_time is not None else None
    )
    identity_not_before_ms = asset_identity_not_before_ms(base)
    if (
        identity_not_before_ms is not None
        and existing_start_ms is not None
        and existing_start_ms < identity_not_before_ms
    ):
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "asset-identity-conflict",
            "jobs": 0,
            "archiveDeferredJobs": 0,
            "existing": existing_stats.count,
            "added": 0,
            "errors": [{
                "error": "existing history predates the configured asset identity era",
                "actualFirst": iso_ms(existing_start_ms),
                "notBefore": iso_ms(identity_not_before_ms),
            }],
        }
    previous_segments = (
        merge_adjacent_segments(list(frame.get("sourceSegments", [])))
        if isinstance(frame.get("sourceSegments"), list)
        else []
    )
    rebuild_reason = source_policy_rebuild_reason(frame, canonical, previous_segments)
    if rebuild_reason is not None:
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "source-policy-rebuild-required",
            "jobs": 0,
            "archiveDeferredJobs": 0,
            "existing": existing_stats.count,
            "added": 0,
            "sourceSegments": previous_segments,
            "errors": [{"error": rebuild_reason}],
        }
    existing = None
    if existing_stats.count and frame.get("source") and frame.get("marketSymbol"):
        existing = contract_at_time(previous_segments, existing_start_ms) if existing_start_ms is not None else None
        if existing is None:
            existing = contract_record(str(frame["source"]), str(frame["marketSymbol"]))
            existing["priceFactor"] = float(frame.get("priceFactor", existing["priceFactor"]))

    normalization_market_symbol: str | None = None
    reference_times: list[int] = []
    reference_closes: list[float] = []
    if existing is not None and builder.price_factor_for_symbol(str(existing["marketSymbol"])) != 1.0:
        reference_path = ROOT / "public" / "data" / "history" / base / "1h.json"
        try:
            reference_times, reference_closes = reference_points(reference_path)
        except (OSError, UnicodeError, ValueError) as error:
            return {
                "base": base,
                "timeframe": timeframe,
                "status": "parse-error",
                "jobs": 0,
                "archiveDeferredJobs": 0,
                "existing": existing_stats.count,
                "added": 0,
                "errors": [{"error": f"cannot stream alias reference: {error}"}],
            }
        normalization_market_symbol = str(existing["marketSymbol"])
        existing["priceFactor"] = builder.price_factor_for_symbol(str(existing["marketSymbol"]))

    if not needs_segment_replan(frame):
        segments = merge_adjacent_segments(list(frame["sourceSegments"]))
        tail = segments[-1]
    else:
        history_fast, history_fast_start_ms, active_tail, active_tail_start_ms = choose_history_and_active_tail_contracts(
            base,
            existing,
            existing_start_ms,
            spot_contracts,
            futures_contracts,
            first_cache,
            additional_tail_contracts,
            canonical,
        )
        segments = plan_source_segments(
            canonical,
            requested_start_ms,
            existing,
            existing_start_ms,
            existing_end_ms,
            interval_ms,
            history_fast,
            history_fast_start_ms,
            active_tail,
            active_tail_start_ms,
            previous_segments,
        )
        tail = segments[-1]

    # Segment planning is source-priority-first: an alternate may begin before
    # the canonical venue only as a bounded prefix. Persist and fetch from the
    # actual earliest segment, but never let that prefix relabel later OKX rows.
    planned_start_ms = repair.parse_iso_ms(segments[0].get("start")) if segments else None
    if planned_start_ms is None:
        return {"base": base, "timeframe": timeframe, "status": "missing-segment-start", "errors": []}
    requested_start_ms = planned_start_ms
    if identity_not_before_ms is not None and requested_start_ms < identity_not_before_ms:
        return {
            "base": base,
            "timeframe": timeframe,
            "status": "asset-identity-conflict",
            "jobs": 0,
            "archiveDeferredJobs": 0,
            "existing": existing_stats.count,
            "added": 0,
            "sourceSegments": segments,
            "errors": [{
                "error": "planned history predates the configured asset identity era",
                "plannedStart": iso_ms(requested_start_ms),
                "notBefore": iso_ms(identity_not_before_ms),
            }],
        }

    prefix_end_ms = (existing_start_ms - interval_ms) if existing_start_ms is not None else requested_end_ms
    planned_jobs = prefix_jobs(segments, timeframe, requested_start_ms, prefix_end_ms) if prefix_end_ms >= requested_start_ms else []
    jobs, archive_deferred = defer_archive_jobs(planned_jobs, timeframe)
    cache_stats = cache_stats_for_jobs(jobs, timeframe)
    normalization: dict[str, int] | None = None
    if normalization_market_symbol is not None and path.exists():
        try:
            normalization = audit_alias_history(
                path,
                normalization_market_symbol,
                reference_times,
                reference_closes,
            )
        except (OSError, UnicodeError, ValueError) as error:
            return {
                "base": base,
                "timeframe": timeframe,
                "status": "parse-error",
                "jobs": len(jobs),
                **cache_stats,
                "archiveDeferredJobs": len(archive_deferred),
                "existing": existing_stats.count,
                "added": 0,
                "sourceSegments": segments,
                "errors": [{"error": f"cannot audit alias history: {error}"}],
            }
        if normalization is not None and int(normalization.get("unresolved", 0)):
            return {
                "base": base,
                "timeframe": timeframe,
                "status": "normalization-unresolved",
                "jobs": len(jobs),
                **cache_stats,
                "archiveDeferredJobs": len(archive_deferred),
                "existing": existing_stats.count,
                "added": 0,
                "sourceSegments": segments,
                "normalization": normalization,
                "errors": [{
                    "error": "alias quote-unit audit has unresolved rows; refusing publication",
                    "unresolved": int(normalization["unresolved"]),
                }],
            }
    if dry_run:
        status = "planned"
        final_count = existing_stats.count
        final_first = existing_stats.first_time
        final_last = existing_stats.last_time
        added = 0
        errors: list[dict[str, Any]] = []
    else:
        try:
            with stream_merge.candidate_store(path) as candidates:
                errors = fetch_jobs_to_store(candidates, jobs, timeframe, workers)
                if errors:
                    # Caches and completed HTTP responses are reusable, but a
                    # partial prefix is never published as a complete frame.
                    return {
                        "base": base,
                        "timeframe": timeframe,
                        "status": "partial",
                        "jobs": len(jobs),
                        **cache_stats,
                        "archiveDeferredJobs": len(archive_deferred),
                        "jobsBySource": dict(Counter(str(job["source"]) for job in jobs)),
                        "requestedStart": iso_ms(requested_start_ms),
                        "existing": existing_stats.count,
                        "added": 0,
                        "sourceSegments": segments,
                        "normalization": None,
                        "errors": errors,
                    }
                transform = None
                if normalization_market_symbol is not None:
                    transform, normalization = alias_transformer(
                        normalization_market_symbol,
                        reference_times,
                        reference_closes,
                    )
                candidate_count = int(
                    candidates.execute("SELECT COUNT(*) FROM candidates").fetchone()[0]
                )
                if candidate_count or transform is not None:
                    merged = stream_merge.merge_history_file(
                        path,
                        candidates,
                        transform_existing=transform,
                    )
                    final_count = merged.total
                    final_first = merged.first_time
                    final_last = merged.last_time
                    added = merged.added
                else:
                    final_count = existing_stats.count
                    final_first = existing_stats.first_time
                    final_last = existing_stats.last_time
                    added = 0
        except (OSError, UnicodeError, ValueError, RuntimeError) as error:
            return {
                "base": base,
                "timeframe": timeframe,
                "status": "write-error",
                "jobs": len(jobs),
                **cache_stats,
                "archiveDeferredJobs": len(archive_deferred),
                "jobsBySource": dict(Counter(str(job["source"]) for job in jobs)),
                "requestedStart": iso_ms(requested_start_ms),
                "existing": existing_stats.count,
                "added": 0,
                "sourceSegments": segments,
                "normalization": None,
                "errors": [{"error": str(error)}],
            }
        status = "complete" if final_count else "partial"

    if not dry_run:
        if final_count:
            frame["file"] = f"/data/history/{base}/{timeframe}.json"
        frame["count"] = final_count
        if final_first is not None and final_last is not None:
            frame["start"] = iso_ms(int(final_first) * 1000)
            frame["end"] = iso_ms(int(final_last) * 1000)
        frame["requestedStart"] = iso_ms(requested_start_ms)
        frame["source"] = tail["source"]
        frame["marketSymbol"] = tail["marketSymbol"]
        frame["priceFactor"] = float(tail["priceFactor"])
        frame["sourceSelection"] = "segmented-priority-fallback-v6"
        frame["sourceSegmentationVersion"] = SEGMENTATION_VERSION
        frame["sourceSegments"] = segments
        identity_metadata = asset_identity.metadata(base)
        if identity_metadata is not None:
            frame["assetIdentityEra"] = identity_metadata
        else:
            frame.pop("assetIdentityEra", None)
        matched_tail_candidate = next(
            (
                candidate
                for candidate in [
                    *spot_contracts.values(),
                    *futures_contracts.values(),
                    *[item for choices in (additional_tail_contracts or {}).values() for item in choices],
                ]
                if contract_key(tail) == contract_key(candidate)
            ),
            None,
        )
        frame["terminalCandidate"] = {
            "source": tail["source"],
            "marketSymbol": tail["marketSymbol"],
            "priceFactor": float(tail["priceFactor"]),
            "historyCandidate": bool(matched_tail_candidate and matched_tail_candidate.get("historyCandidate")),
            "activeAtDiscovery": bool(matched_tail_candidate and matched_tail_candidate.get("activeAtDiscovery")),
        }
        frame["segmentedBackfill"] = {
            "status": status,
            "generatedAt": datetime.now(timezone.utc).isoformat(),
            "jobs": len(jobs),
            "archiveDeferredJobs": len(archive_deferred),
            "added": added,
            "errors": errors,
            "normalization": normalization,
        }
        frame.pop("coverageAudit", None)
        symbol_record.setdefault("timeframes", {})[timeframe] = frame
    return {
        "base": base,
        "timeframe": timeframe,
        "status": status,
        "jobs": len(jobs),
        **cache_stats,
        "archiveDeferredJobs": len(archive_deferred),
        "jobsBySource": dict(Counter(str(job["source"]) for job in jobs)),
        "requestedStart": iso_ms(requested_start_ms),
        "existing": existing_stats.count,
        "added": added,
        "sourceSegments": segments,
        "normalization": normalization,
        "errors": errors,
    }


def summarize_reports(reports: list[dict[str, Any]], dry_run: bool) -> dict[str, Any]:
    source_counts: Counter[str] = Counter()
    for report in reports:
        source_counts.update(report.get("jobsBySource", {}))
    max_report = max(reports, key=lambda item: int(item.get("jobs", 0)), default={})
    max_network_report = max(
        reports,
        key=lambda item: int(item.get("networkMisses", 0)),
        default={},
    )
    return {
        "dryRun": dry_run,
        "frames": len(reports),
        "statusCounts": dict(Counter(str(item.get("status")) for item in reports)),
        "totalJobs": sum(int(item.get("jobs", 0)) for item in reports),
        "archiveDeferredJobs": sum(int(item.get("archiveDeferredJobs", 0)) for item in reports),
        "maxFrameJobs": int(max_report.get("jobs", 0)),
        "maxFrame": (
            f"{max_report.get('base')}/{max_report.get('timeframe')}"
            if max_report else None
        ),
        "jobsBySource": dict(source_counts),
        "cacheHits": sum(int(item.get("cacheHits", 0)) for item in reports),
        "networkMisses": sum(int(item.get("networkMisses", 0)) for item in reports),
        "maxNetworkMisses": int(max_network_report.get("networkMisses", 0)),
        "maxNetworkMissFrame": (
            f"{max_network_report.get('base')}/{max_network_report.get('timeframe')}"
            if max_network_report else None
        ),
        "normalizationFrames": sum(1 for item in reports if item.get("normalization") is not None),
        "errorCount": sum(len(item.get("errors", [])) for item in reports),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="*", help="optional bounded symbol list")
    parser.add_argument("--timeframes", nargs="*", choices=LOW_TIMEFRAMES, default=list(LOW_TIMEFRAMES))
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--dry-run", action="store_true", help="discover and print plans without writing history/index")
    parser.add_argument("--verbose", action="store_true", help="include per-frame plans on stdout")
    args = parser.parse_args()

    index = read_json(INDEX_PATH)
    policy_rows = builder.read_json(builder.POLICY_PATH)
    audited_contracts = builder.canonical_symbols(policy_rows)
    payload_cache: dict[str, Any] = {}
    first_cache: dict[tuple[str, str], int | None] = {}
    spot = binance_spot_contracts(payload_cache)
    futures = builder.binance_history_contracts(payload_cache)
    current_tails = live_tail_contracts(payload_cache)
    wanted = {str(item).upper() for item in (args.symbols or [])}
    reports: list[dict[str, Any]] = []
    for base, record in sorted(index.get("symbols", {}).items()):
        if wanted and base.upper() not in wanted:
            continue
        for timeframe in args.timeframes:
            report = migrate_frame(
                base,
                record,
                timeframe,
                spot,
                futures,
                first_cache,
                args.workers,
                args.dry_run,
                current_tails,
                audited_contracts.get(base),
            )
            reports.append(report)
            if not args.dry_run and report.get("status") == "complete":
                index["symbols"][base] = record
                index["sourceSegmentationVersion"] = SEGMENTATION_VERSION
                index["generatedAt"] = datetime.now(timezone.utc).isoformat()
                write_json_atomic(INDEX_PATH, index)
                write_json_atomic(REPORT_PATH, {"generatedAt": index["generatedAt"], "reports": reports})
    output = summarize_reports(reports, args.dry_run)
    if args.verbose:
        output["reports"] = reports
    print(json.dumps(output, ensure_ascii=False))


if __name__ == "__main__":
    main()
