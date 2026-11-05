"""Audit and promote the latest reliable venue for inactive 1m tails.

The normal source-segmentation pass deliberately prefers an exchange that was
reported active during discovery.  Exchange status metadata is not a complete
delisting history, however: an inactive contract on one venue can stop months
before an exact-base spot or perpetual on another venue.  This tool therefore
probes every supported exact-base candidate against one shared snapshot and
selects the candidate with the latest strictly validated real 1m candle.

Default mode is read-only.  ``--apply`` is all-or-nothing, writes an automatic
index backup, and atomically publishes only metadata.  The regular archive and
gap-repair stages remain responsible for downloading the promoted interval;
no candle is invented and a genuine no-trading interval remains a documented
gap after repair.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import asset_identity  # noqa: E402
import backfill_history_source_segments as segments  # noqa: E402
import build_symbol_history as builder  # noqa: E402
import finalize_history_terminals as terminals  # noqa: E402
import repair_history_gaps as repair  # noqa: E402
import validate_market as market  # noqa: E402


INDEX_PATH = ROOT / "public" / "data" / "history" / "index.json"
REPORT_PATH = ROOT / "validation" / "reports" / "terminal_source_promotions.json"
INTERVAL_MS = 60_000
DEFAULT_LOWER_BOUND_MS = int(datetime(2018, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
# Source priority is used only as a tie-breaker after terminal recency.  A
# newer verified fallback is still allowed to cover the period after OKX has
# stopped; when both venues reach the same snapshot, OKX wins.
SOURCE_ORDER = tuple(sorted(builder.SOURCE_PRIORITY, key=builder.SOURCE_PRIORITY.get))


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def candidate_contracts(base: str, frame: dict[str, Any]) -> list[dict[str, Any]]:
    """Return exact-asset public candidates, including explicit 1000-unit aliases."""
    base = base.upper()
    candidates = [
        {"source": "binance", "marketSymbol": f"{base}USDT"},
        {"source": "binance_spot", "marketSymbol": f"{base}USDT"},
        {"source": "okx", "marketSymbol": f"{base}-USDT-SWAP"},
        {"source": "bybit", "marketSymbol": f"{base}USDT"},
        {"source": "bybit_spot", "marketSymbol": f"{base}USDT"},
    ]
    if base in {"SHIB", "PEPE"}:
        alias = f"1000{base}USDT"
        candidates.extend(
            {"source": source, "marketSymbol": alias}
            for source in ("binance", "bybit")
        )
    current = frame.get("terminalCandidate") if isinstance(frame.get("terminalCandidate"), dict) else {}
    if current.get("source") in terminals.SUPPORTED_SOURCES and current.get("marketSymbol"):
        candidates.insert(
            0,
            {"source": str(current["source"]), "marketSymbol": str(current["marketSymbol"])},
        )
    unique: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for item in candidates:
        key = (str(item["source"]), str(item["marketSymbol"]))
        if key in seen or asset_identity.forbidden_market_base(base, item["marketSymbol"]):
            continue
        seen.add(key)
        unique.append(
            {
                **item,
                "priceFactor": builder.price_factor_for_symbol(str(item["marketSymbol"])),
            }
        )
    return unique


def _definitive_absence(error: str | None) -> bool:
    value = str(error or "").lower()
    return any(
        marker in value
        for marker in (
            "http error 400",
            "instrument id, instrument id code, or spread id doesn't exist",
            "symbol is invalid",
            "not supported symbols",
        )
    )


def audit_last_candidate(
    contract: dict[str, Any], snapshot_ms: int, lower_bound_ms: int
) -> dict[str, Any]:
    evidence = terminals.probe_last_candle(
        str(contract["source"]),
        str(contract["marketSymbol"]),
        "1m",
        snapshot_ms,
        lower_bound_ms,
    )
    status = str(evidence.get("status"))
    if status == "error" and _definitive_absence(evidence.get("error")):
        status = "absent"
    return {
        **contract,
        "status": status,
        "lastRealCandle": (
            repair.iso_ms(int(evidence["lastCandleMs"]))
            if evidence.get("lastCandleMs") is not None
            else None
        ),
        "lastRealMs": evidence.get("lastCandleMs"),
        "evidenceUrl": evidence.get("url"),
        "evidenceUrls": evidence.get("queryUrls"),
        "error": evidence.get("error"),
    }


def _first_query(
    source: str, symbol: str, lower_bound_ms: int, end_ms: int
) -> tuple[str, list[int]]:
    if source in {"binance", "binance_spot"}:
        host = (
            "https://api.binance.com/api/v3/klines"
            if source == "binance_spot"
            else "https://fapi.binance.com/fapi/v1/klines"
        )
        url = f"{host}?{urlencode({'symbol': symbol, 'interval': '1m', 'startTime': lower_bound_ms, 'limit': 1})}"
    elif source in {"bybit", "bybit_spot"}:
        url = "https://api.bybit.com/v5/market/kline?" + urlencode(
            {
                "category": "spot" if source == "bybit_spot" else "linear",
                "symbol": symbol,
                "interval": "1",
                "start": lower_bound_ms,
                "end": end_ms,
                "limit": 1,
            }
        )
    elif source == "okx":
        # OKX ``after`` is exclusive and walks backward. One interval of
        # expansion keeps an exactly aligned ``end_ms`` eligible.
        url = "https://www.okx.com/api/v5/market/history-candles?" + urlencode(
            {"instId": symbol, "bar": "1m", "after": end_ms + INTERVAL_MS, "limit": 1}
        )
    else:
        raise ValueError(f"unsupported first-candle source: {source}")
    payload = market.get_json(url)
    timestamps = terminals.parse_terminal_payload(source, symbol, payload)
    return url, [value for value in timestamps if lower_bound_ms <= value <= end_ms]


def probe_first_candle(
    source: str,
    symbol: str,
    last_ms: int,
    lower_bound_ms: int,
) -> dict[str, Any]:
    """Prove the first real candle using a monotonic public-prefix search."""
    query_urls: list[str] = []
    try:
        if source in {"binance", "binance_spot"}:
            url, timestamps = _first_query(source, symbol, lower_bound_ms, last_ms)
            query_urls.append(url)
            if not timestamps:
                return {"status": "empty", "url": url, "queryUrls": query_urls}
            return {
                "status": "found",
                "url": url,
                "queryUrls": query_urls,
                "firstCandleMs": min(timestamps),
            }

        low = lower_bound_ms - lower_bound_ms % INTERVAL_MS
        high = last_ms - last_ms % INTERVAL_MS
        while low < high:
            midpoint = ((low + high) // (2 * INTERVAL_MS)) * INTERVAL_MS
            if midpoint < low:
                midpoint = low
            url, timestamps = _first_query(source, symbol, lower_bound_ms, midpoint)
            query_urls.append(url)
            if timestamps:
                high = midpoint
            else:
                low = midpoint + INTERVAL_MS
        url, timestamps = _first_query(source, symbol, lower_bound_ms, low)
        query_urls.append(url)
        exact = [value for value in timestamps if value == low]
        if not exact:
            return {
                "status": "error",
                "url": url,
                "queryUrls": query_urls,
                "error": "prefix search did not converge to an exact completed 1m candle",
            }
        return {
            "status": "found",
            "url": url,
            "queryUrls": query_urls,
            "firstCandleMs": low,
        }
    except (RuntimeError, terminals.TerminalResponseError) as error:
        return {
            "status": "error",
            "url": query_urls[-1] if query_urls else None,
            "queryUrls": query_urls,
            "error": str(error),
        }


def _candidate_key(value: dict[str, Any]) -> tuple[str, str]:
    return str(value.get("source")), str(value.get("marketSymbol"))


def plan_segments(
    existing: list[dict[str, Any]],
    selected: dict[str, Any],
    first_ms: int,
    last_ms: int,
    current: bool,
    actual_local_end_ms: int | None = None,
) -> list[dict[str, Any]]:
    """Extend a proven prefix and preserve any genuinely earlier old source.

    The selected terminal venue may also predate the current local beginning
    (CEL and FITFI).  In that case it owns a new prefix from its first real
    candle.  Conversely, when an existing source starts earlier than the
    selected venue, that older provenance remains untouched and the selected
    venue cannot move ``requestedStart`` forward.
    """
    old = segments.merge_adjacent_segments(copy.deepcopy(existing))
    if not old:
        raise ValueError("sourceSegments is empty")
    earliest_start = repair.parse_iso_ms(old[0].get("start"))
    if earliest_start is None:
        raise ValueError("first source segment has no valid start")
    if first_ms < earliest_start:
        old.insert(
            0,
            {
                "source": selected["source"],
                "marketSymbol": selected["marketSymbol"],
                "priceFactor": float(selected["priceFactor"]),
                "start": repair.iso_ms(first_ms),
                "end": repair.iso_ms(earliest_start),
            },
        )
    tail = old[-1]
    tail_start = repair.parse_iso_ms(tail.get("start"))
    if tail_start is None:
        raise ValueError("terminal source segment has no valid start")
    same = _candidate_key(tail) == _candidate_key(selected)
    selected_end = None if current else last_ms + INTERVAL_MS
    if same:
        old[-1]["end"] = repair.iso_ms(selected_end) if selected_end is not None else None
        old[-1]["priceFactor"] = float(selected["priceFactor"])
        return segments.merge_adjacent_segments(old)

    if actual_local_end_ms is None:
        raise ValueError("different-source promotion requires an actual local end")
    tail_end = repair.parse_iso_ms(tail.get("end")) if tail.get("end") is not None else None
    if not (
        tail_start <= actual_local_end_ms
        and (tail_end is None or actual_local_end_ms < tail_end)
    ):
        raise ValueError("actual local end is not covered by the previous tail source")
    protected_end_ms = actual_local_end_ms + INTERVAL_MS
    switch_ms = max(protected_end_ms, first_ms)
    if switch_ms > last_ms:
        raise ValueError("promoted contract has no real candle after the protected local rows")
    # Existing-row-wins is the merge contract. Never relabel an already local
    # candle as the selected venue merely because that venue overlaps it.
    old[-1]["end"] = repair.iso_ms(protected_end_ms)
    old.append(
        {
            "source": selected["source"],
            "marketSymbol": selected["marketSymbol"],
            "priceFactor": float(selected["priceFactor"]),
            "start": repair.iso_ms(switch_ms),
            "end": repair.iso_ms(selected_end) if selected_end is not None else None,
        }
    )
    return segments.merge_adjacent_segments(old)


def audit_frame(
    base: str,
    frame: dict[str, Any],
    checked_at: str,
    baseline_frame: dict[str, Any] | None = None,
    baseline_evidence: dict[str, Any] | None = None,
) -> dict[str, Any]:
    provenance_frame = baseline_frame if isinstance(baseline_frame, dict) else frame
    snapshot_ms = repair.parse_iso_ms(frame.get("requestedEnd"))
    previous_boundary = frame.get("terminalBoundary") if isinstance(frame.get("terminalBoundary"), dict) else {}
    previous_snapshot_ms = repair.parse_iso_ms(previous_boundary.get("requestedSnapshot"))
    if snapshot_ms is not None and previous_snapshot_ms is not None:
        snapshot_ms = max(snapshot_ms, previous_snapshot_ms)
    requested_start_ms = repair.parse_iso_ms(
        provenance_frame.get("requestedStart") or provenance_frame.get("start")
    )
    actual_local_end_ms = repair.parse_iso_ms(provenance_frame.get("end"))
    lower_bound_ms = max(
        DEFAULT_LOWER_BOUND_MS,
        asset_identity.not_before_ms(base) or DEFAULT_LOWER_BOUND_MS,
    )
    if snapshot_ms is None or requested_start_ms is None or actual_local_end_ms is None:
        return {
            "base": base,
            "status": "invalid-frame",
            "error": "missing snapshot, requested start, or actual local end",
        }
    rows = [
        audit_last_candidate(contract, snapshot_ms, lower_bound_ms)
        for contract in candidate_contracts(base, frame)
    ]
    transient_errors = [row for row in rows if row["status"] == "error"]
    found = [row for row in rows if row["status"] == "found" and isinstance(row.get("lastRealMs"), int)]
    if transient_errors or not found:
        return {
            "base": base,
            "status": "audit-incomplete",
            "requestedSnapshot": repair.iso_ms(snapshot_ms),
            "candidateEvidence": rows,
        }

    previous = (
        provenance_frame.get("terminalCandidate")
        if isinstance(provenance_frame.get("terminalCandidate"), dict)
        else {}
    )
    previous_key = _candidate_key(previous)
    selected = max(
        found,
        key=lambda row: (
            int(row["lastRealMs"]),
            -SOURCE_ORDER.index(str(row["source"])),
            _candidate_key(row) == previous_key,
        ),
    )
    first = probe_first_candle(
        str(selected["source"]),
        str(selected["marketSymbol"]),
        int(selected["lastRealMs"]),
        lower_bound_ms,
    )
    if first.get("status") != "found":
        return {
            "base": base,
            "status": "audit-incomplete",
            "requestedSnapshot": repair.iso_ms(snapshot_ms),
            "candidateEvidence": rows,
            "selectedCandidate": selected,
            "firstCandleEvidence": first,
        }
    first_ms = int(first["firstCandleMs"])
    if not segments.candidate_belongs_to_asset_era(base, first_ms):
        return {
            "base": base,
            "status": "identity-rejected",
            "requestedSnapshot": repair.iso_ms(snapshot_ms),
            "candidateEvidence": rows,
            "selectedCandidate": selected,
            "firstCandleEvidence": first,
        }
    last_ms = int(selected["lastRealMs"])
    lag = max(0, (snapshot_ms - last_ms) // INTERVAL_MS)
    is_current = lag <= 3
    status = "retained" if _candidate_key(selected) == previous_key else "promoted"
    selected_contract = {
        "source": selected["source"],
        "marketSymbol": selected["marketSymbol"],
        "priceFactor": selected["priceFactor"],
        "firstActualCandle": repair.iso_ms(first_ms),
        "lastRealCandle": repair.iso_ms(last_ms),
        "lastEvidenceUrl": selected["evidenceUrl"],
        "firstEvidenceUrl": first.get("url"),
        "firstEvidenceUrls": first.get("queryUrls"),
    }
    planned_segments = plan_segments(
        provenance_frame.get("sourceSegments")
        if isinstance(provenance_frame.get("sourceSegments"), list)
        else [],
        selected_contract,
        first_ms,
        last_ms,
        is_current,
        actual_local_end_ms,
    )
    planned_start_ms = repair.parse_iso_ms(planned_segments[0].get("start"))
    if planned_start_ms is None:
        return {
            "base": base,
            "status": "audit-incomplete",
            "requestedSnapshot": repair.iso_ms(snapshot_ms),
            "candidateEvidence": rows,
            "selectedCandidate": selected_contract,
            "error": "planned source prefix has no valid start",
        }
    previous_segments = (
        segments.merge_adjacent_segments(copy.deepcopy(provenance_frame.get("sourceSegments")))
        if isinstance(provenance_frame.get("sourceSegments"), list)
        else []
    )
    previous_segment_start_ms = (
        repair.parse_iso_ms(previous_segments[0].get("start"))
        if previous_segments
        else requested_start_ms
    )
    if previous_segment_start_ms is None:
        previous_segment_start_ms = requested_start_ms
    planned_requested_start_ms = min(
        requested_start_ms, previous_segment_start_ms, planned_start_ms, first_ms
    )
    promotion = {
        "status": status,
        "selectionPolicy": "latest-real-candle-across-supported-exact-base-venues",
        "requestedSnapshot": repair.iso_ms(snapshot_ms),
        "previousCandidate": {
            "source": previous.get("source"),
            "marketSymbol": previous.get("marketSymbol"),
        },
        "selectedCandidate": selected_contract,
        "previousRequestedStart": repair.iso_ms(requested_start_ms),
        "previousSegmentStart": repair.iso_ms(previous_segment_start_ms),
        "previousSourceSegments": previous_segments,
        "actualLocalEnd": repair.iso_ms(actual_local_end_ms),
        "plannedRequestedStart": repair.iso_ms(planned_requested_start_ms),
        "prefixExtended": planned_requested_start_ms < requested_start_ms,
        "candidateEvidence": [
            {key: value for key, value in row.items() if key != "lastRealMs"}
            for row in rows
        ],
        "checkedAt": checked_at,
    }
    if baseline_evidence is not None:
        promotion["provenanceBaseline"] = copy.deepcopy(baseline_evidence)
    identity = asset_identity.metadata(base)
    if identity is not None:
        promotion["assetIdentityEra"] = identity
    return {
        "base": base,
        "status": status,
        "requestedSnapshot": repair.iso_ms(snapshot_ms),
        "selectedCandidate": selected_contract,
        "previousCandidate": promotion["previousCandidate"],
        "lagCandles": lag,
        "classification": "current" if is_current else "terminal-detected",
        "plannedRequestedStart": repair.iso_ms(planned_requested_start_ms),
        "plannedSegments": planned_segments,
        "terminalPromotion": promotion,
        "terminalBoundary": {
            "status": "current" if is_current else "terminal-detected",
            "source": selected["source"],
            "marketSymbol": selected["marketSymbol"],
            "activeAtDiscovery": False,
            "requestedSnapshot": repair.iso_ms(snapshot_ms),
            "lastRealCandle": repair.iso_ms(last_ms),
            "lagCandles": lag,
            "evidenceUrl": selected["evidenceUrl"],
            "evidenceUrls": selected.get("evidenceUrls"),
            "checkedAt": checked_at,
        },
    }


def apply_audit(frame: dict[str, Any], report: dict[str, Any]) -> None:
    selected = report["selectedCandidate"]
    boundary = report["terminalBoundary"]
    frame["source"] = selected["source"]
    frame["marketSymbol"] = selected["marketSymbol"]
    frame["priceFactor"] = float(selected["priceFactor"])
    frame["requestedStart"] = report["plannedRequestedStart"]
    frame["sourceSegments"] = copy.deepcopy(report["plannedSegments"])
    frame["terminalCandidate"] = {
        "source": selected["source"],
        "marketSymbol": selected["marketSymbol"],
        "priceFactor": float(selected["priceFactor"]),
        "activeAtDiscovery": False,
        "firstActualCandle": selected["firstActualCandle"],
        "selection": "terminal-promotion",
    }
    frame["terminalPromotion"] = copy.deepcopy(report["terminalPromotion"])
    frame["terminalBoundary"] = copy.deepcopy(boundary)
    if boundary["status"] == "terminal-detected":
        frame["requestedEnd"] = selected["lastRealCandle"]
    frame.pop("coverageAudit", None)


def inactive_bases(index: dict[str, Any], wanted: set[str]) -> list[str]:
    result: list[str] = []
    for base, record in sorted(index.get("symbols", {}).items()):
        if wanted and base.upper() not in wanted:
            continue
        frame = record.get("timeframes", {}).get("1m")
        if not isinstance(frame, dict):
            continue
        candidate = frame.get("terminalCandidate") if isinstance(frame.get("terminalCandidate"), dict) else {}
        boundary = frame.get("terminalBoundary") if isinstance(frame.get("terminalBoundary"), dict) else {}
        if candidate.get("activeAtDiscovery") is not True or boundary.get("status") == "terminal-detected":
            result.append(base)
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="*", help="optional bounded inactive base list")
    parser.add_argument("--apply", action="store_true", help="atomically publish a complete reviewed audit")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument(
        "--baseline-index",
        help="optional pre-promotion index whose source segments/local end are authoritative",
    )
    args = parser.parse_args()

    index = read_json(INDEX_PATH)
    original = copy.deepcopy(index)
    baseline_index = index
    baseline_evidence: dict[str, Any] | None = None
    if args.baseline_index:
        baseline_path = Path(args.baseline_index)
        if not baseline_path.is_absolute():
            baseline_path = ROOT / baseline_path
        baseline_path = baseline_path.resolve()
        if not baseline_path.is_file():
            raise SystemExit(f"baseline index does not exist: {baseline_path}")
        baseline_bytes = baseline_path.read_bytes()
        baseline_index = json.loads(baseline_bytes.decode("utf-8"))
        try:
            relative = baseline_path.relative_to(ROOT).as_posix()
        except ValueError:
            relative = str(baseline_path)
        baseline_evidence = {
            "path": relative,
            "sha256": hashlib.sha256(baseline_bytes).hexdigest().upper(),
        }
    wanted = {str(value).upper() for value in (args.symbols or [])}
    checked_at = datetime.now(timezone.utc).isoformat()
    reports: list[dict[str, Any]] = []
    for base in inactive_bases(index, wanted):
        baseline_frame = (
            baseline_index.get("symbols", {}).get(base, {}).get("timeframes", {}).get("1m")
        )
        if not isinstance(baseline_frame, dict):
            reports.append(
                {
                    "base": base,
                    "status": "audit-incomplete",
                    "error": "baseline index has no matching 1m frame",
                }
            )
            continue
        reports.append(
            audit_frame(
                base,
                index["symbols"][base]["timeframes"]["1m"],
                checked_at,
                baseline_frame,
                baseline_evidence,
            )
        )
    incomplete = [row for row in reports if row.get("status") not in {"promoted", "retained"}]
    output: dict[str, Any] = {
        "applied": False,
        "checkedAt": checked_at,
        "bases": len(reports),
        "promoted": sum(row.get("status") == "promoted" for row in reports),
        "retained": sum(row.get("status") == "retained" for row in reports),
        "incomplete": len(incomplete),
    }
    if baseline_evidence is not None:
        output["provenanceBaseline"] = baseline_evidence
    if args.apply:
        if incomplete:
            output["applyBlocked"] = "one or more candidate audits are incomplete"
        else:
            for report in reports:
                frame = index["symbols"][report["base"]]["timeframes"]["1m"]
                apply_audit(frame, report)
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            backup = INDEX_PATH.with_name(f"index.terminal-promotion-backup-{stamp}.json")
            segments.write_json_atomic(backup, original)
            index["generatedAt"] = checked_at
            segments.write_json_atomic(INDEX_PATH, index)
            output["applied"] = True
            output["backup"] = str(backup.relative_to(ROOT)).replace("\\", "/")
    report_payload = {**output, "reports": reports}
    segments.write_json_atomic(REPORT_PATH, report_payload)
    if args.verbose:
        output["reports"] = reports
    print(json.dumps(output, ensure_ascii=False))
    if args.apply and incomplete:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
