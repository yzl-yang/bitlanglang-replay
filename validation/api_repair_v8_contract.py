"""Pure semantic validator for the v8 bounded API-repair contract graph.

This module deliberately performs no filesystem or network I/O.  Callers must
first bind the discovery/orchestration bytes, then pass the parsed objects
here.  The same validator is reused by planning, execution, bootstrap replay,
and formal receipt authorization so a re-hashed but semantically forged graph
cannot cross a trust boundary.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import build_symbol_history as builder


SCHEMA = "full-history-api-repair-plan-v8"
TIMEFRAME = "1m"
INTERVAL_MS = 60_000
LOGICAL_PAGE_SIZE = 1_000
MAX_SINGLE_LOGICAL_API_RANGE = 1_000
GLOBAL_LOGICAL_API_PAGE_CAP = 6_500
MAX_HTTP_ATTEMPTS_PER_API_JOB = int(builder.market.REQUEST_MAX_ATTEMPTS)
API_SOURCES = {"okx", "binance", "binance_spot", "bybit", "bybit_spot"}


class V8ContractGraphError(ValueError):
    """The SHA-valid document does not describe the canonical v8 graph."""


def _fail(message: str) -> None:
    raise V8ContractGraphError(message)


def _sha256_json(value: Any) -> str:
    raw = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _parse_iso_ms(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def _iso_ms(value: int) -> str:
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).isoformat()


def _api_source(source: str) -> str:
    return "okx" if source == "okx_spot" else source


def _normalized_source_segments(action: dict[str, Any], base: str) -> list[dict[str, Any]]:
    raw_segments = action.get("sourceSegments")
    if not isinstance(raw_segments, list) or not raw_segments:
        _fail(f"discovery action has no source segments: {base}")
    segments: list[dict[str, Any]] = []
    for index, raw in enumerate(raw_segments):
        if not isinstance(raw, dict):
            _fail(f"invalid discovery source segment: {base}")
        start = _parse_iso_ms(raw.get("start"))
        end = _parse_iso_ms(raw.get("end"))
        source = str(raw.get("source") or "")
        symbol = str(raw.get("marketSymbol") or "")
        try:
            factor = float(raw.get("priceFactor", 1.0))
        except (TypeError, ValueError):
            _fail(f"invalid discovery source factor: {base}")
        adapter = _api_source(source)
        if (
            start is None
            or end is None
            or end <= start
            or start % INTERVAL_MS
            or end % INTERVAL_MS
            or not symbol
            or not math.isfinite(factor)
            or factor <= 0
            or adapter not in API_SOURCES
        ):
            _fail(f"invalid discovery source segment: {base}")
        segments.append({
            "segmentIndex": index,
            "source": source,
            "adapterSource": adapter,
            "marketSymbol": symbol,
            "priceFactor": factor,
            "startMs": start,
            "endExclusiveMs": end,
            "start": _iso_ms(start),
            "end": _iso_ms(end),
        })
    segments.sort(key=lambda item: (int(item["startMs"]), int(item["endExclusiveMs"])))
    for left, right in zip(segments, segments[1:]):
        if int(right["startMs"]) < int(left["endExclusiveMs"]):
            _fail(f"overlapping discovery source segments: {base}")
    return segments


def _partition_piece(
    piece: dict[str, Any], orchestration: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    source = str(piece["contractSource"])
    adapter = _api_source(source)
    if adapter not in API_SOURCES:
        _fail(f"unsupported API source: {source}")
    start = int(piece["startMs"])
    end_exclusive = int(piece["endExclusiveMs"])
    page_size = builder.OKX_USABLE_PAGE_SIZE if adapter == "okx" else LOGICAL_PAGE_SIZE
    jobs: list[dict[str, Any]] = []
    split_points = sorted({
        int(item["splitMs"])
        for item in (orchestration or {}).get("apiRepairContinuationSplits", [])
        if isinstance(item, dict)
        and str(item.get("baseSymbol") or "").upper() == str(piece["baseSymbol"]).upper()
        and str(item.get("contractSource") or "") == source
        and str(item.get("source") or "") == adapter
        and str(item.get("marketSymbol") or "") == str(piece["marketSymbol"])
        and int(item.get("gapStartMs", -1)) == start
        and int(item.get("gapEndMs", -1)) == end_exclusive
        and start < int(item.get("splitMs", -1)) < end_exclusive
    })
    boundaries = [start, *split_points, end_exclusive]
    for segment_start, segment_end in zip(boundaries, boundaries[1:]):
        cursor = segment_start
        last = segment_end - INTERVAL_MS
        while cursor <= last:
            request_end = min(last, cursor + (page_size - 1) * INTERVAL_MS)
            jobs.append({
                "contractSource": source,
                "source": adapter,
                "marketSymbol": str(piece["marketSymbol"]),
                "priceFactor": float(piece["priceFactor"]),
                "start": cursor,
                "end": request_end,
                "canonicalUrl": builder.history_query_url(
                    adapter,
                    str(piece["marketSymbol"]),
                    TIMEFRAME,
                    cursor,
                    request_end,
                ),
            })
            cursor = request_end + INTERVAL_MS
    return jobs


def _piece_is_preauthorized(
    orchestration: dict[str, Any], piece: dict[str, Any]
) -> bool:
    cursor = int(piece["startMs"])
    end = int(piece["endExclusiveMs"])
    ranges: list[tuple[int, int]] = []
    for item in orchestration.get("boundedApiRepairs", []):
        if not isinstance(item, dict):
            _fail("orchestration boundedApiRepairs is malformed")
        if (
            str(item.get("baseSymbol") or "").upper() != piece["baseSymbol"]
            or str(item.get("source") or "") != piece["contractSource"]
            or str(item.get("marketSymbol") or "") != piece["marketSymbol"]
        ):
            continue
        start = _parse_iso_ms(item.get("start"))
        following = _parse_iso_ms(item.get("end"))
        if start is not None and following is not None:
            ranges.append((start, following))
    for start, following in sorted(ranges):
        if following <= cursor or start >= end:
            continue
        if start > cursor:
            return False
        cursor = max(cursor, following)
        if cursor >= end:
            return True
    return cursor >= end


def _split_gap(
    base: str,
    gap: dict[str, Any],
    segments: list[dict[str, Any]],
    orchestration: dict[str, Any],
) -> list[dict[str, Any]]:
    gap_start = int(gap["startMs"])
    gap_end = int(gap["endExclusiveMs"])
    cursor = gap_start
    pieces: list[dict[str, Any]] = []
    for segment in segments:
        start = max(gap_start, int(segment["startMs"]))
        end = min(gap_end, int(segment["endExclusiveMs"]))
        if end <= start:
            continue
        if start != cursor:
            _fail(f"source segment hole/overlap inside actionable gap: {base}")
        core = {
            "baseSymbol": base,
            "gapId": str(gap["gapId"]),
            "gapKind": str(gap["kind"]),
            "segmentIndex": int(segment["segmentIndex"]),
            "contractSource": str(segment["source"]),
            "source": str(segment["adapterSource"]),
            "marketSymbol": str(segment["marketSymbol"]),
            "priceFactor": float(segment["priceFactor"]),
            "startMs": start,
            "endExclusiveMs": end,
            "start": _iso_ms(start),
            "end": _iso_ms(end),
            "minutes": (end - start) // INTERVAL_MS,
        }
        core["sourcePieceId"] = _sha256_json(core)
        preauthorized = _piece_is_preauthorized(orchestration, core)
        core["authorizationStatus"] = (
            "preauthorized-bounded-range" if preauthorized else "review-required"
        )
        core["logicalPages"] = math.ceil(int(core["minutes"]) / LOGICAL_PAGE_SIZE)
        split_points = sorted({
            int(item["splitMs"])
            for item in orchestration.get("apiRepairContinuationSplits", [])
            if isinstance(item, dict)
            and str(item.get("baseSymbol") or "").upper() == base
            and str(item.get("contractSource") or "") == str(core["contractSource"])
            and str(item.get("source") or "") == str(core["source"])
            and str(item.get("marketSymbol") or "") == str(core["marketSymbol"])
            and int(item.get("gapStartMs", -1)) == start
            and int(item.get("gapEndMs", -1)) == end
            and start < int(item.get("splitMs", -1)) < end
        })
        if split_points:
            core["continuationSplitMs"] = split_points
        core["requestJobs"] = len(_partition_piece(core, orchestration))
        pieces.append(core)
        cursor = end
    if cursor != gap_end:
        _fail(f"actionable gap is not exactly partitioned by source segments: {base}")
    return pieces


def _validate_raw_gap(item: Any) -> dict[str, Any]:
    expected_keys = {
        "baseSymbol", "kind", "startMs", "endExclusiveMs", "start", "end",
        "minutes", "rawPreviousMs", "rawFollowingMs", "rawPrevious",
        "rawFollowing", "gapId",
    }
    if not isinstance(item, dict) or set(item) != expected_keys:
        _fail("raw gap fields are not canonical")
    base = str(item.get("baseSymbol") or "").upper()
    kind = item.get("kind")
    start = item.get("startMs")
    end = item.get("endExclusiveMs")
    if (
        not base
        or kind not in {"internal", "leading", "trailing", "empty"}
        or type(start) is not int
        or type(end) is not int
        or end <= start
        or start % INTERVAL_MS
        or end % INTERVAL_MS
        or item.get("start") != _iso_ms(start)
        or item.get("end") != _iso_ms(end)
        or item.get("minutes") != (end - start) // INTERVAL_MS
    ):
        _fail(f"raw gap bounds are not canonical: {base}")
    for ms_key, iso_key in (
        ("rawPreviousMs", "rawPrevious"),
        ("rawFollowingMs", "rawFollowing"),
    ):
        ms = item.get(ms_key)
        if ms is not None and type(ms) is not int:
            _fail(f"raw gap boundary type drifted: {base}")
        expected_iso = _iso_ms(ms) if ms is not None else None
        if item.get(iso_key) != expected_iso:
            _fail(f"raw gap boundary ISO drifted: {base}")
    core = {key: copy.deepcopy(value) for key, value in item.items() if key != "gapId"}
    if item.get("gapId") != _sha256_json(core):
        _fail(f"raw gap ID is not derived from its core: {base}")
    return copy.deepcopy(item)


def _validate_bindings(
    contract: dict[str, Any],
    discovery_plan: dict[str, Any],
    orchestration: dict[str, Any],
) -> None:
    bindings = contract.get("bindings")
    if not isinstance(bindings, dict):
        _fail("contract bindings are missing")
    bootstrap_binding = orchestration.get("bootstrapPlan")
    formal_binding = orchestration.get("formalHistory")
    toolchain = orchestration.get("toolchain")
    if not all(isinstance(item, dict) for item in (bootstrap_binding, formal_binding, toolchain)):
        _fail("orchestration immutable bindings are malformed")
    if (
        bindings.get("bootstrapPlanSha256") != bootstrap_binding.get("sha256")
        or bindings.get("formalIndexSha256") != formal_binding.get("indexSha256")
        or bindings.get("toolchainBundleSha256") != toolchain.get("bundleSha256")
        or bootstrap_binding.get("schemaVersion") != discovery_plan.get("schemaVersion")
    ):
        _fail("contract immutable discovery/orchestration binding drifted")
    orchestration_ref = bindings.get("orchestration")
    stage = orchestration.get("staging")
    if not isinstance(orchestration_ref, dict) or not isinstance(stage, dict):
        _fail("contract orchestration binding is malformed")
    expected_path = str(Path(str(stage.get("root"))) / "orchestration-plan.json")
    if orchestration_ref.get("path") != expected_path:
        _fail("contract orchestration path is not the canonical stage path")


def validate_v8_contract_graph(
    contract: Any,
    discovery_plan: Any,
    orchestration_binding: Any = None,
) -> dict[str, Any]:
    """Validate and return a deterministic summary of the complete graph.

    ``orchestration_binding`` is the parsed immutable orchestration plan.  It is
    required because documented exclusions and preauthorized pieces are
    semantic inputs, not properties a repair-plan author may self-declare.
    """
    if not isinstance(contract, dict) or contract.get("schemaVersion") != SCHEMA:
        _fail("unsupported v8 repair contract schema")
    if not isinstance(discovery_plan, dict) or not isinstance(orchestration_binding, dict):
        _fail("v8 graph validation requires bound discovery and orchestration objects")
    expected_contract_keys = {
        "schemaVersion", "bindings", "frameAudits", "rawGaps",
        "documentedExclusions", "actionableGaps", "sourcePieces", "jobs",
        "scope", "counts",
    }
    if set(contract) != expected_contract_keys:
        _fail("v8 repair contract top-level fields are not exact")
    _validate_bindings(contract, discovery_plan, orchestration_binding)

    actions_raw = discovery_plan.get("actions")
    if not isinstance(actions_raw, list):
        _fail("discovery actions are missing")
    actions: dict[str, dict[str, Any]] = {}
    for action in actions_raw:
        if not isinstance(action, dict) or action.get("status") != "ready":
            continue
        base = str(action.get("baseSymbol") or "").upper()
        if not base or base in actions:
            _fail("duplicate/invalid ready discovery action")
        actions[base] = action
    ready_bases = sorted(str(item).upper() for item in orchestration_binding.get("readyBases", []))
    if len(ready_bases) != len(set(ready_bases)) or set(actions) != set(ready_bases):
        _fail("discovery/orchestration ready-base coverage drifted")

    histories = contract["bindings"].get("histories")
    if not isinstance(histories, list):
        _fail("history bindings are missing")
    history_bases = [str(item.get("baseSymbol") or "").upper() for item in histories if isinstance(item, dict)]
    if history_bases != ready_bases or len(histories) != len(history_bases):
        _fail("history binding coverage/order is not the ready-base projection")
    for item in histories:
        if (
            type(item.get("bytes")) is not int or int(item["bytes"]) < 0
            or type(item.get("count")) is not int or int(item["count"]) < 0
        ):
            _fail("history binding counts are malformed")

    frame_audits = contract.get("frameAudits")
    if not isinstance(frame_audits, list):
        _fail("frame audits are missing")
    audits: dict[str, dict[str, Any]] = {}
    for audit in frame_audits:
        if not isinstance(audit, dict):
            _fail("frame audit is malformed")
        base = str(audit.get("baseSymbol") or "").upper()
        if base in audits:
            _fail("duplicate frame audit")
        audits[base] = audit
    if list(audits) != ready_bases:
        _fail("frame audit coverage/order drifted")
    normalized_segments: dict[str, list[dict[str, Any]]] = {}
    for base in ready_bases:
        segments = _normalized_source_segments(actions[base], base)
        normalized_segments[base] = segments
        audit = audits[base]
        required = sorted(str(item) for item in actions[base].get("requiredEventMinutes", []))
        if audit.get("sourceSegments") != segments or audit.get("requiredEventMinutes") != required:
            _fail(f"frame audit is not the discovery projection: {base}")
        history = histories[ready_bases.index(base)]
        if int(audit.get("existingRows", -1)) != int(history["count"]):
            _fail(f"frame existing-row projection drifted: {base}")

    raw_values = contract.get("rawGaps")
    if not isinstance(raw_values, list):
        _fail("raw gaps are missing")
    raw_gaps = [_validate_raw_gap(item) for item in raw_values]
    expected_raw_order = sorted(raw_gaps, key=lambda item: (item["baseSymbol"], int(item["startMs"])))
    if raw_gaps != expected_raw_order:
        _fail("raw gap order is not canonical")
    if len({item["gapId"] for item in raw_gaps}) != len(raw_gaps):
        _fail("raw gap IDs are not unique")
    raw_by_id = {str(item["gapId"]): item for item in raw_gaps}
    raw_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in raw_gaps:
        if item["baseSymbol"] not in actions:
            _fail("raw gap references a non-ready base")
        raw_by_base[item["baseSymbol"]].append(item)
    for base, values in raw_by_base.items():
        for left, right in zip(values, values[1:]):
            if int(right["startMs"]) < int(left["endExclusiveMs"]):
                _fail(f"raw gaps overlap: {base}")

    orchestration_docs = orchestration_binding.get("documentedSourceGaps")
    if not isinstance(orchestration_docs, list):
        _fail("orchestration documented gaps are malformed")
    docs_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in orchestration_docs:
        if not isinstance(item, dict):
            _fail("orchestration documented gap is malformed")
        docs_by_base[str(item.get("baseSymbol") or "").upper()].append(item)
    for base in ready_bases:
        if actions[base].get("documentedSourceGaps", []) != docs_by_base.get(base, []):
            _fail(f"documented gaps are not the discovery/orchestration projection: {base}")

    exclusions = contract.get("documentedExclusions")
    actionable = contract.get("actionableGaps")
    if not isinstance(exclusions, list) or not isinstance(actionable, list):
        _fail("gap partition arrays are malformed")
    expected_exclusions: list[dict[str, Any]] = []
    excluded_ids: set[str] = set()
    for base in ready_bases:
        for documented in docs_by_base.get(base, []):
            start = _parse_iso_ms(documented.get("start"))
            end = _parse_iso_ms(documented.get("end"))
            matches = [
                gap for gap in raw_by_base.get(base, [])
                if int(gap["startMs"]) == start and int(gap["endExclusiveMs"]) == end
            ]
            if len(matches) != 1:
                _fail(f"documented gap is not one exact raw gap: {base}")
            gap = matches[0]
            if gap["gapId"] in excluded_ids:
                _fail("one raw gap is documented more than once")
            excluded_ids.add(gap["gapId"])
            expected_exclusions.append({
                "baseSymbol": base,
                "gapId": gap["gapId"],
                "start": gap["start"],
                "end": gap["end"],
                "minutes": gap["minutes"],
                "documentedGap": copy.deepcopy(documented),
            })
    expected_exclusions.sort(key=lambda item: (item["baseSymbol"], item["start"]))
    expected_actionable = [
        copy.deepcopy(item) for item in raw_gaps if item["gapId"] not in excluded_ids
    ]
    if exclusions != expected_exclusions or actionable != expected_actionable:
        _fail("actionable/documented arrays are not an exact raw-gap partition")

    for base in ready_bases:
        base_raw = raw_by_base.get(base, [])
        base_docs = docs_by_base.get(base, [])
        base_actionable = [item for item in expected_actionable if item["baseSymbol"] == base]
        audit = audits[base]
        if (
            int(audit.get("rawGapRanges", -1)) != len(base_raw)
            or int(audit.get("rawGapMinutes", -1)) != sum(int(item["minutes"]) for item in base_raw)
            or int(audit.get("documentedGapRanges", -1)) != len(base_docs)
            or int(audit.get("actionableGapRanges", -1)) != len(base_actionable)
        ):
            _fail(f"frame gap-count projection drifted: {base}")

    expected_pieces: list[dict[str, Any]] = []
    for gap in expected_actionable:
        expected_pieces.extend(_split_gap(
            str(gap["baseSymbol"]), gap,
            normalized_segments[str(gap["baseSymbol"])],
            orchestration_binding,
        ))
    expected_pieces.sort(key=lambda item: (item["baseSymbol"], int(item["startMs"])))
    if contract.get("sourcePieces") != expected_pieces:
        _fail("source pieces are not the exact actionable-gap/segment partition")
    if any(int(item["logicalPages"]) > MAX_SINGLE_LOGICAL_API_RANGE for item in expected_pieces):
        _fail("one source piece exceeds the logical page cap")
    if sum(int(item["logicalPages"]) for item in expected_pieces) > GLOBAL_LOGICAL_API_PAGE_CAP:
        _fail("source pieces exceed the global logical page cap")

    declared_jobs = contract.get("jobs")
    if not isinstance(declared_jobs, list):
        _fail("API jobs are missing")
    declared_by_id = {
        str(item.get("jobId") or ""): item for item in declared_jobs if isinstance(item, dict)
    }
    if len(declared_by_id) != len(declared_jobs) or "" in declared_by_id:
        _fail("API job IDs are missing or duplicated")
    expected_job_cores: list[dict[str, Any]] = []
    piece_by_id = {str(item["sourcePieceId"]): item for item in expected_pieces}
    for piece in expected_pieces:
        raw_jobs = _partition_piece(piece, orchestration_binding)
        for page_index, raw in enumerate(raw_jobs):
            core = {
                "baseSymbol": piece["baseSymbol"],
                "gapId": piece["gapId"],
                "gapKind": piece["gapKind"],
                "sourcePieceId": piece["sourcePieceId"],
                "pageIndex": page_index,
                "contractSource": raw["contractSource"],
                "source": raw["source"],
                "marketSymbol": raw["marketSymbol"],
                "priceFactor": raw["priceFactor"],
                "start": int(raw["start"]),
                "end": int(raw["end"]),
                "startIso": _iso_ms(int(raw["start"])),
                "endInclusiveIso": _iso_ms(int(raw["end"])),
                "endExclusive": int(raw["end"]) + INTERVAL_MS,
                "endExclusiveIso": _iso_ms(int(raw["end"]) + INTERVAL_MS),
                "canonicalUrl": raw["canonicalUrl"],
                "authorizationStatus": piece["authorizationStatus"],
            }
            core["jobId"] = _sha256_json(core)
            expected_job_cores.append(core)
    expected_job_cores.sort(
        key=lambda item: (item["baseSymbol"], int(item["start"]), int(item["pageIndex"]))
    )
    if [str(item.get("jobId") or "") for item in declared_jobs] != [
        item["jobId"] for item in expected_job_cores
    ]:
        _fail("API job order/coverage is not the source-piece pagination projection")
    cache_root = str(contract["bindings"].get("marketCacheRoot") or "")
    cache_statuses: Counter[str] = Counter()
    for core in expected_job_cores:
        declared = declared_by_id[core["jobId"]]
        if any(declared.get(key) != value for key, value in core.items()):
            _fail(f"API job owner/range/URL/ID drifted: {core['jobId']}")
        expected_key = hashlib.sha256(core["canonicalUrl"].encode("utf-8")).hexdigest()
        expected_path = str(Path(cache_root) / f"{expected_key}.json")
        status = declared.get("cacheStatus")
        common_keys = {*core, "cacheKey", "cachePath", "cacheStatus"}
        if (
            declared.get("cacheKey") != expected_key
            or declared.get("cachePath") != expected_path
            or status not in {"absent", "present-valid"}
        ):
            _fail(f"API job cache identity/status drifted: {core['jobId']}")
        if status == "absent":
            if set(declared) != common_keys:
                _fail(f"absent API cache evidence has extra/missing fields: {core['jobId']}")
        else:
            if set(declared) != {
                *common_keys, "cacheSha256", "cacheBytes", "cachePayloadRows"
            }:
                _fail(f"present API cache evidence has extra/missing fields: {core['jobId']}")
            if (
                not isinstance(declared.get("cacheSha256"), str)
                or len(str(declared["cacheSha256"])) != 64
                or type(declared.get("cacheBytes")) is not int
                or int(declared["cacheBytes"]) < 0
                or type(declared.get("cachePayloadRows")) is not int
                or int(declared["cachePayloadRows"]) < 0
            ):
                _fail(f"present API cache evidence is malformed: {core['jobId']}")
        cache_statuses[str(status)] += 1
    if len({item["canonicalUrl"] for item in expected_job_cores}) != len(expected_job_cores):
        _fail("canonical API URLs are duplicated")
    for job in expected_job_cores:
        piece = piece_by_id.get(str(job["sourcePieceId"]))
        if (
            piece is None
            or int(job["start"]) < int(piece["startMs"])
            or int(job["endExclusive"]) > int(piece["endExclusiveMs"])
        ):
            _fail("API job is outside its source piece")

    unreviewed = [
        {
            key: copy.deepcopy(piece[key])
            for key in (
                "sourcePieceId", "baseSymbol", "gapId", "gapKind", "contractSource",
                "source", "marketSymbol", "priceFactor", "start", "end", "minutes",
                "logicalPages", "requestJobs",
            )
        }
        for piece in expected_pieces
        if piece["authorizationStatus"] == "review-required"
    ]
    expected_scope = {
        "reviewRequired": bool(unreviewed),
        "preauthorizedSourcePieces": sum(
            item["authorizationStatus"] == "preauthorized-bounded-range"
            for item in expected_pieces
        ),
        "unreviewedSourcePieces": unreviewed,
        "unreviewedScopeSha256": _sha256_json(unreviewed),
    }
    if contract.get("scope") != expected_scope:
        _fail("repair scope is not the exact source-piece projection")

    source_counts = Counter(str(item["contractSource"]) for item in expected_job_cores)
    adapter_counts = Counter(str(item["source"]) for item in expected_job_cores)
    expected_counts = {
        "historyFrames": len(histories),
        "historyBytes": sum(int(item["bytes"]) for item in histories),
        "historyRows": sum(int(item["count"]) for item in histories),
        "rawGapRanges": len(raw_gaps),
        "rawGapMinutes": sum(int(item["minutes"]) for item in raw_gaps),
        "documentedGapRanges": len(expected_exclusions),
        "documentedGapMinutes": sum(int(item["minutes"]) for item in expected_exclusions),
        "actionableGapRanges": len(expected_actionable),
        "actionableGapMinutes": sum(int(item["minutes"]) for item in expected_actionable),
        "sourcePieces": len(expected_pieces),
        "logicalApiPages": sum(int(item["logicalPages"]) for item in expected_pieces),
        "apiRequestJobs": len(expected_job_cores),
        "maximumHttpAttemptsPerJob": MAX_HTTP_ATTEMPTS_PER_API_JOB,
        "physicalHttpAttemptUpperBound": len(expected_job_cores) * MAX_HTTP_ATTEMPTS_PER_API_JOB,
        "jobsByContractSource": dict(sorted(source_counts.items())),
        "jobsByAdapterSource": dict(sorted(adapter_counts.items())),
        "jobsByCacheStatus": dict(sorted(cache_statuses.items())),
    }
    if contract.get("counts") != expected_counts:
        _fail("repair counts/cache/budget are not exact graph projections")

    return {
        "schemaVersion": SCHEMA,
        "contractSha256": _sha256_json(contract),
        "readyBases": ready_bases,
        "rawGapIds": [item["gapId"] for item in raw_gaps],
        "documentedGapIds": [item["gapId"] for item in expected_exclusions],
        "actionableGapIds": [item["gapId"] for item in expected_actionable],
        "sourcePieceIds": [item["sourcePieceId"] for item in expected_pieces],
        "jobIds": [item["jobId"] for item in expected_job_cores],
        "counts": copy.deepcopy(expected_counts),
        "scope": copy.deepcopy(expected_scope),
        "legacyDocumentedGapsByBase": {
            base: copy.deepcopy(docs_by_base.get(base, [])) for base in ready_bases
        },
    }
