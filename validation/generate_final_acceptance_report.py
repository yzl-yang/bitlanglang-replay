"""Generate a SHA-bound final acceptance Markdown only from complete gates."""

from __future__ import annotations

import argparse
from dataclasses import dataclass, fields
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import string
import sys
import tempfile
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import browser_acceptance_contract as browser_contract  # noqa: E402
import full_history_contract as full_contract  # noqa: E402


TIMEFRAMES = full_contract.TIMEFRAMES
FULL_TRADE_COUNT = full_contract.EXPECTED_FULL_TRADE_COUNT
CURATED_TRADE_COUNT = 150
CURATED_SYMBOL_COUNT = 62
FULL_EVENT_COUNT = FULL_TRADE_COUNT * len(TIMEFRAMES) * 2
SHA256 = re.compile(r"^[0-9a-f]{64}$")
LAZY_ASSET = re.compile(r"^assets/trades-all\.assessed-[A-Za-z0-9_-]{6,}\.json$")
REPORT_SCHEMA = "final-acceptance-markdown-v1"
TARGET4_ACCEPTANCE_CHECKS = {
    "fullSurface",
    "noManifestErrors",
    "noFileFailures",
    "noEmptyFrames",
    "sourceSegmentContracts",
    "completeCoverageAudits",
    "validEndpointContracts",
    "derivedSourceContracts",
    "sourceBoundaryFallbackContracts",
    "terminalPromotionContracts",
    "assetIdentityContracts",
    "exact288EventsPerTimeframe",
    "noPriceUnitAnomalies",
    "aliasPriceUnitsCanonical",
    "arbExactEventCoverage",
}


@dataclass(frozen=True)
class AcceptancePaths:
    target4: Path = ROOT / "validation" / "reports" / "target4_data_validation.json"
    assessment: Path = ROOT / "validation" / "reports" / "full_trade_assessment.json"
    assessment_manifest: Path = ROOT / "validation" / "staging" / "trades-all.assessed.manifest.json"
    assessed_trades: Path = ROOT / "validation" / "staging" / "trades-all.assessed.json"
    published_trades: Path = ROOT / "src" / "data" / "trades-all.assessed.json"
    bootstrap_plan: Path = ROOT / "validation" / "reports" / "full_history_bootstrap_plan.json"
    history_index: Path = ROOT / "public" / "data" / "history" / "index.json"
    classification_build: Path = ROOT / "validation" / "reports" / "full_history_classification_build.json"
    classification: Path = ROOT / "validation" / "reports" / "full_history_classification.json"
    surface: Path = ROOT / "validation" / "reports" / "full_history_surface_validation.json"
    full_events: Path = ROOT / "validation" / "reports" / "full_trade_event_validation.json"
    v2: Path = ROOT / "validation" / "reports" / "history_v2_validation.json"
    v2_index: Path = ROOT / "public-runtime" / "data" / "history-v2" / "index.json"
    dist: Path = ROOT / "validation" / "reports" / "target4_dist_validation.json"
    lazy: Path = ROOT / "validation" / "reports" / "dist_trade_lazy_asset_validation.json"
    browser_validation: Path = ROOT / "validation" / "reports" / "final_browser_acceptance_validation.json"
    browser_evidence: Path = ROOT / "validation" / "reports" / "final_browser_acceptance.json"
    dist_root: Path = ROOT / "dist"
    template: Path = ROOT / "validation" / "templates" / "final_acceptance_report.md.tpl"


JSON_INPUTS = (
    "target4",
    "assessment",
    "assessment_manifest",
    "assessed_trades",
    "published_trades",
    "bootstrap_plan",
    "history_index",
    "classification_build",
    "classification",
    "surface",
    "full_events",
    "v2",
    "v2_index",
    "dist",
    "lazy",
    "browser_validation",
    "browser_evidence",
)
GATE_INPUTS = (
    "target4",
    "assessment",
    "classification_build",
    "surface",
    "full_events",
    "v2",
    "dist",
    "lazy",
    "browser_validation",
)
GATE_LABELS = {
    "target4": "Target 4 精选深度验证",
    "assessment": "全量交割单评估",
    "classification_build": "全量行情分类构建",
    "surface": "完整行情表面",
    "full_events": "全量交易事件",
    "v2": "history-v2",
    "dist": "dist history-v2",
    "lazy": "dist 全量懒加载资产",
    "browser_validation": "最终浏览器验收",
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _json_sha(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _valid_sha(value: Any) -> bool:
    return isinstance(value, str) and SHA256.fullmatch(value) is not None


def _read_json(path: Path, label: str, errors: list[str]) -> Any:
    if not path.is_file():
        errors.append(f"{label}: required JSON is missing: {path}")
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        errors.append(f"{label}: invalid JSON: {error}")
        return None


def _object(value: Any, label: str, errors: list[str]) -> dict[str, Any]:
    if not isinstance(value, dict):
        errors.append(f"{label} is not an object")
        return {}
    return value


def _array(value: Any, label: str, errors: list[str]) -> list[Any]:
    if not isinstance(value, list):
        errors.append(f"{label} is not an array")
        return []
    return value


def _zero_errors(payload: dict[str, Any], label: str, errors: list[str]) -> None:
    if payload.get("errorCount") != 0:
        errors.append(f"{label}.errorCount is not zero")
    if payload.get("errors") != []:
        errors.append(f"{label}.errors is not an empty array")


def _status(payload: dict[str, Any], label: str, expected: str, errors: list[str]) -> None:
    if payload.get("status") != expected:
        errors.append(f"{label}.status must be {expected}")


def _same_bindings(actual: Any, expected: dict[str, str], label: str, errors: list[str]) -> None:
    bindings = _object(actual, label, errors)
    for key, digest in expected.items():
        if bindings.get(key) != digest:
            errors.append(f"{label}.{key} is stale or mismatched")


def _validate_target4(payload: dict[str, Any], history_index: dict[str, Any], errors: list[str]) -> None:
    _status(payload, "target4", "passed", errors)
    if payload.get("tradeCount") != CURATED_TRADE_COUNT:
        errors.append(f"target4.tradeCount must equal {CURATED_TRADE_COUNT}")
    if payload.get("historySymbolCount") != CURATED_SYMBOL_COUNT:
        errors.append(f"target4.historySymbolCount must equal {CURATED_SYMBOL_COUNT}")
    if payload.get("structuralErrors") != [] or payload.get("fallbackProofErrors") != []:
        errors.append("target4 structural/fallback proof errors are not empty")
    checks = _object(payload.get("acceptanceChecks"), "target4.acceptanceChecks", errors)
    if not TARGET4_ACCEPTANCE_CHECKS.issubset(checks) or any(value is not True for value in checks.values()):
        errors.append("target4 acceptance checks are not all true")
    history = _object(payload.get("history"), "target4.history", errors)
    coverage = _object(payload.get("tradeEventCoverage"), "target4.tradeEventCoverage", errors)
    if set(history) != set(TIMEFRAMES) or set(coverage) != set(TIMEFRAMES):
        errors.append("target4 does not contain the exact six timeframe maps")
    for timeframe in TIMEFRAMES:
        frame = _object(history.get(timeframe), f"target4.history.{timeframe}", errors)
        if (
            frame.get("symbolCount") != CURATED_SYMBOL_COUNT
            or frame.get("errorCount") != 0
            or frame.get("fileFailures") != 0
            or frame.get("frameContractFailures") != 0
            or frame.get("emptyFrameCount") != 0
            or not isinstance(frame.get("actualCandleCount"), int)
            or isinstance(frame.get("actualCandleCount"), bool)
            or frame.get("actualCandleCount", 0) <= 0
            or frame.get("actualCandleCount") != frame.get("manifestCandleCount")
            or not isinstance(frame.get("gapCount"), int)
            or frame.get("gapCount", -1) < 0
            or not isinstance(frame.get("missingCandles"), int)
            or frame.get("missingCandles", -1) < 0
        ):
            errors.append(f"target4.history.{timeframe} is incomplete")
        event = _object(coverage.get(timeframe), f"target4.tradeEventCoverage.{timeframe}", errors)
        if (
            event.get("expectedEvents") != 288
            or event.get("exactCandleEvents") != 288
            or event.get("missingCandleEvents") != 0
            or event.get("priceUnitAnomalies") != 0
        ):
            errors.append(f"target4.tradeEventCoverage.{timeframe} is incomplete")
    frames = _array(payload.get("fileValidation"), "target4.fileValidation", errors)
    pairs = {
        (row.get("symbol"), row.get("timeframe"))
        for row in frames
        if isinstance(row, dict) and row.get("status") == "passed"
    }
    symbols = {symbol for symbol, _ in pairs if isinstance(symbol, str)}
    exact_symbol_frames = all(
        {timeframe for symbol, timeframe in pairs if symbol == base} == set(TIMEFRAMES)
        for base in symbols
    )
    if (
        len(frames) != CURATED_SYMBOL_COUNT * len(TIMEFRAMES)
        or len(pairs) != len(frames)
        or len(symbols) != CURATED_SYMBOL_COUNT
        or not exact_symbol_frames
    ):
        errors.append("target4.fileValidation is not the exact 62 x 6 passed surface")
    unavailable = payload.get("unavailableIds")
    if not isinstance(unavailable, list) or any(not isinstance(value, int) or isinstance(value, bool) or value <= 0 for value in unavailable):
        errors.append("target4.unavailableIds is invalid")
    if payload.get("generatedAt") != history_index.get("generatedAt"):
        errors.append("target4.generatedAt does not match the bound history index generation")


def _validate_assessment(
    payload: dict[str, Any],
    manifest: dict[str, Any],
    assessed_payload: dict[str, Any],
    assessed_sha: str,
    manifest_sha: str,
    index_sha: str,
    plan_sha: str,
    assessed_byte_length: int,
    errors: list[str],
) -> str | None:
    if payload.get("schemaVersion") != full_contract.ASSESSMENT_VERSION:
        errors.append("assessment schemaVersion is invalid")
    _status(payload, "assessment", "passed", errors)
    _zero_errors(payload, "assessment", errors)
    if payload.get("published") is not True:
        errors.append("assessment was not published")
    if payload.get("tradeCount") != FULL_TRADE_COUNT:
        errors.append(f"assessment.tradeCount must equal {FULL_TRADE_COUNT}")
    if payload.get("expectedEventCount") != FULL_EVENT_COUNT or payload.get("assessedEventCount") != FULL_EVENT_COUNT:
        errors.append("assessment does not cover every full trade event")
    if sum(value for value in _object(payload.get("eventStatusCounts"), "assessment.eventStatusCounts", errors).values() if isinstance(value, int)) != FULL_EVENT_COUNT:
        errors.append("assessment eventStatusCounts cardinality is incomplete")
    if sum(value for value in _object(payload.get("marketStatusCounts"), "assessment.marketStatusCounts", errors).values() if isinstance(value, int)) != FULL_TRADE_COUNT:
        errors.append("assessment marketStatusCounts cardinality is incomplete")
    if _object(payload.get("curatedRegression"), "assessment.curatedRegression", errors).get("membershipCount") != CURATED_TRADE_COUNT:
        errors.append("assessment curated membership regression count is invalid")
    inputs = _object(payload.get("inputs"), "assessment.inputs", errors)
    source_sha = inputs.get("sourceTradesSha256")
    if not _valid_sha(source_sha):
        errors.append("assessment sourceTradesSha256 is invalid")
        source_sha = None
    if inputs.get("indexSha256") != index_sha or inputs.get("bootstrapPlanSha256") != plan_sha:
        errors.append("assessment input index/plan binding is stale")
    if payload.get("outputSha256") != assessed_sha or payload.get("manifestSha256") != manifest_sha:
        errors.append("assessment output/manifest file SHA binding is stale")

    if manifest.get("schemaVersion") != full_contract.ASSESSMENT_VERSION or manifest.get("status") != "complete":
        errors.append("assessment manifest is not a complete v1 manifest")
    if manifest.get("tradeCount") != FULL_TRADE_COUNT:
        errors.append("assessment manifest tradeCount is invalid")
    if manifest.get("outputSha256") != assessed_sha or manifest.get("outputByteLength") != assessed_byte_length:
        errors.append("assessment manifest does not bind assessed trade bytes")
    if manifest.get("outputJsonSha256") != _json_sha(assessed_payload):
        errors.append("assessment manifest does not bind assessed trade JSON value")
    _same_bindings(manifest.get("inputs"), dict(inputs), "assessment manifest inputs", errors)
    return source_sha


def _validate_classification(
    build: dict[str, Any],
    classification: dict[str, Any],
    assessed_payload: dict[str, Any],
    plan: dict[str, Any],
    *,
    assessed_sha: str,
    index_sha: str,
    plan_sha: str,
    classification_sha: str,
    manifest_sha: str,
    source_sha: str | None,
    evidence_root: Path,
    errors: list[str],
) -> tuple[set[str], set[str]]:
    if build.get("schemaVersion") != "full-history-classification-build-v1":
        errors.append("classification build schemaVersion is invalid")
    _status(build, "classification build", "passed", errors)
    _zero_errors(build, "classification build", errors)
    if build.get("outputSha256") != classification_sha:
        errors.append("classification build output SHA is stale")
    if _object(build.get("surfaceValidation"), "classification build surfaceValidation", errors).get("status") != "passed":
        errors.append("classification build embedded surface validation did not pass")
    if classification.get("status") != "complete":
        errors.append("classification artifact is not complete")
    trades = assessed_payload.get("trades") if isinstance(assessed_payload, dict) else None
    dataset_bases = {
        str(row.get("baseSymbol") or "").upper()
        for row in trades
        if isinstance(row, dict) and str(row.get("baseSymbol") or "").strip()
    } if isinstance(trades, list) else set()
    _, classification_errors = full_contract.validate_classification(classification, dataset_bases, evidence_root)
    errors.extend(f"classification: {error}" for error in classification_errors)
    _, unavailable_event_errors = full_contract.validate_unavailable_events(classification, evidence_root)
    errors.extend(f"classification unavailable event: {error}" for error in unavailable_event_errors)
    errors.extend(
        f"classification binding: {error}"
        for error in full_contract.validate_input_bindings(
            classification,
            plan,
            trades_sha256=assessed_sha,
            index_sha256=index_sha,
            bootstrap_plan_sha256=plan_sha,
            classification_sha256=classification_sha,
        )
    )
    class_inputs = _object(classification.get("inputs"), "classification.inputs", errors)
    if class_inputs.get("assessmentManifestSha256") != manifest_sha:
        errors.append("classification assessment manifest binding is stale")
    if source_sha is not None and class_inputs.get("sourceTradesSha256") != source_sha:
        errors.append("classification source trade binding is stale")
    _same_bindings(build.get("inputs"), dict(class_inputs), "classification build inputs", errors)
    symbols = _object(classification.get("symbols"), "classification.symbols", errors)
    drawable = {base for base, row in symbols.items() if isinstance(row, dict) and row.get("status") == "drawable"}
    unavailable = {base for base, row in symbols.items() if isinstance(row, dict) and row.get("status") == "unavailable"}
    summary = _object(classification.get("summary"), "classification.summary", errors)
    if (
        summary.get("datasetBaseCount") != len(symbols)
        or summary.get("drawableBaseCount") != len(drawable)
        or summary.get("unavailableBaseCount") != len(unavailable)
        or drawable | unavailable != set(symbols)
    ):
        errors.append("classification summary/status cardinality is inconsistent")
    return drawable, unavailable


def _validate_surface_and_events(
    surface: dict[str, Any],
    events: dict[str, Any],
    expected_bindings: dict[str, str],
    drawable_count: int,
    unavailable_count: int,
    errors: list[str],
) -> None:
    _status(surface, "history surface", "passed", errors)
    _zero_errors(surface, "history surface", errors)
    expected_frames = drawable_count * len(TIMEFRAMES)
    if (
        surface.get("classificationVersion") != full_contract.CLASSIFICATION_VERSION
        or
        surface.get("classificationBaseCount") != drawable_count + unavailable_count
        or surface.get("drawableSymbolCount") != drawable_count
        or surface.get("unavailableSymbolCount") != unavailable_count
        or surface.get("indexedSymbolCount") != drawable_count
        or surface.get("expectedFrameCount") != expected_frames
        or surface.get("validFrameCount") != expected_frames
        or surface.get("missingDrawableSymbols") != []
        or surface.get("extraIndexedSymbols") != []
    ):
        errors.append("history surface counts are incomplete or inconsistent")
    surface_frames = _array(surface.get("frames"), "history surface frames", errors)
    if len(surface_frames) != expected_frames or any(not isinstance(frame, dict) or frame.get("status") != "passed" for frame in surface_frames):
        errors.append("history surface frame details are incomplete")
    _same_bindings(surface.get("inputBindings"), expected_bindings, "history surface bindings", errors)

    _status(events, "full events", "passed", errors)
    _zero_errors(events, "full events", errors)
    if (
        events.get("tradeCount") != FULL_TRADE_COUNT
        or tuple(events.get("timeframes") or ()) != TIMEFRAMES
        or events.get("expectedEventCount") != FULL_EVENT_COUNT
        or events.get("assessedEventCount") != FULL_EVENT_COUNT
        or events.get("acceptedEventCount") != FULL_EVENT_COUNT
        or events.get("rejectedEventCount") != 0
        or events.get("notAssessedTradeCount") != 0
        or events.get("marketStatusMismatchCount") != 0
        or events.get("frameCount") != expected_frames
        or events.get("failedFrameCount") != 0
    ):
        errors.append("full event acceptance cardinality is incomplete")
    if sum(value for value in _object(events.get("eventStatusCounts"), "full events eventStatusCounts", errors).values() if isinstance(value, int)) != FULL_EVENT_COUNT:
        errors.append("full events status counts are incomplete")
    event_frames = _array(events.get("frames"), "full events frames", errors)
    event_trades = _array(events.get("trades"), "full events trades", errors)
    if len(event_frames) != expected_frames or any(not isinstance(frame, dict) or frame.get("status") != "passed" for frame in event_frames):
        errors.append("full events frame details are incomplete")
    if len(event_trades) != FULL_TRADE_COUNT or any(not isinstance(trade, dict) or trade.get("status") != "passed" for trade in event_trades):
        errors.append("full events trade details are incomplete")
    _same_bindings(events.get("inputBindings"), expected_bindings, "full event bindings", errors)


def _validate_history_v1(
    index: dict[str, Any],
    classification: dict[str, Any],
    drawable: set[str],
    errors: list[str],
) -> None:
    if index.get("version") != "history-v1" or tuple(index.get("timeframes") or ()) != TIMEFRAMES:
        errors.append("history-v1 index version/timeframe contract is invalid")
    symbols = _object(index.get("symbols"), "history-v1 index symbols", errors)
    actual_frames = sum(
        len(record.get("timeframes", {}))
        for record in symbols.values()
        if isinstance(record, dict) and isinstance(record.get("timeframes"), dict)
    )
    if (
        set(symbols) != drawable
        or index.get("symbolCount") != len(drawable)
        or index.get("frameCount") != len(drawable) * len(TIMEFRAMES)
        or actual_frames != len(drawable) * len(TIMEFRAMES)
    ):
        errors.append("history-v1 index does not exactly match drawable classification")
    classification_symbols = _object(classification.get("symbols"), "classification symbols", errors)
    for base in drawable:
        record = symbols.get(base)
        frames = record.get("timeframes") if isinstance(record, dict) else None
        if not isinstance(frames, dict) or set(frames) != set(TIMEFRAMES):
            errors.append(f"history-v1 {base} does not have the exact six frame set")
            continue
        expected_contract_sha = full_contract.history_contract_sha256(record)
        class_record = classification_symbols.get(base)
        if not isinstance(class_record, dict) or class_record.get("historyContractSha256") != expected_contract_sha:
            errors.append(f"history-v1 {base} frame contract SHA differs from classification")


def _validate_v2(
    report: dict[str, Any],
    index: dict[str, Any],
    *,
    index_path: Path,
    source_index_sha: str,
    drawable: set[str],
    errors: list[str],
) -> None:
    _status(report, "history-v2", "ok", errors)
    _zero_errors(report, "history-v2", errors)
    expected_frames = len(drawable) * len(TIMEFRAMES)
    if (
        report.get("sourceIndexSha256") != source_index_sha
        or report.get("expectedSymbols") != len(drawable)
        or report.get("expectedFrames") != expected_frames
        or report.get("indexedFrames") != expected_frames
        or report.get("frames") != expected_frames
    ):
        errors.append("history-v2 report counts or source binding are stale")
    report_index = report.get("index")
    report_index_path = Path(report_index) if isinstance(report_index, str) else None
    if report_index_path is not None and not report_index_path.is_absolute():
        report_index_path = ROOT / report_index_path
    if report_index_path is None or report_index_path.resolve() != index_path.resolve():
        errors.append("history-v2 report index path is stale")
    for field in ("candles", "chunks", "overview"):
        value = report.get(field)
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            errors.append(f"history-v2 {field} is not a positive integer")
    if index.get("version") != "history-v2" or index.get("partial") is not False:
        errors.append("history-v2 index must be version history-v2 with partial=false")
    if tuple(index.get("timeframes") or ()) != TIMEFRAMES:
        errors.append("history-v2 index does not declare the exact six timeframes")
    symbols = _object(index.get("symbols"), "history-v2 index symbols", errors)
    actual_frames = sum(
        len(row.get("timeframes", {}))
        for row in symbols.values()
        if isinstance(row, dict) and isinstance(row.get("timeframes"), dict)
    )
    if set(symbols) != drawable or index.get("symbolCount") != len(drawable) or index.get("frameCount") != expected_frames or actual_frames != expected_frames:
        errors.append("history-v2 index symbol/frame cardinality differs from drawable classification")
    for base, symbol in symbols.items():
        frames = symbol.get("timeframes") if isinstance(symbol, dict) else None
        if not isinstance(frames, dict) or set(frames) != set(TIMEFRAMES):
            errors.append(f"history-v2 {base} does not have the exact six frame set")
            continue
        for timeframe, frame in frames.items():
            if (
                not isinstance(frame, dict)
                or frame.get("storageVersion") != 2
                or not isinstance(frame.get("chunks"), list)
                or not frame.get("chunks")
                or not isinstance(frame.get("overview"), dict)
            ):
                errors.append(f"history-v2 {base}/{timeframe} lacks drawable v2 artifacts")


def _validate_dist(report: dict[str, Any], errors: list[str]) -> None:
    _status(report, "dist history", "ok", errors)
    _zero_errors(report, "dist history", errors)
    if (
        report.get("missingFiles") != 0
        or report.get("extraFiles") != 0
        or report.get("treeMismatches") != 0
        or not isinstance(report.get("files"), int)
        or report.get("files", 0) <= 0
        or not isinstance(report.get("artifacts"), int)
        or report.get("artifacts", 0) <= 0
        or report.get("files", 0) < report.get("artifacts", 0)
    ):
        errors.append("dist history tree is incomplete or mismatched")


def _resolve_lazy_asset(lazy: dict[str, Any], paths: AcceptancePaths, published_sha: str, errors: list[str]) -> Path | None:
    if lazy.get("schemaVersion") != "dist-trade-lazy-asset-validation-v1":
        errors.append("lazy asset validation schemaVersion is invalid")
    _status(lazy, "lazy asset", "passed", errors)
    _zero_errors(lazy, "lazy asset", errors)
    source = _object(lazy.get("source"), "lazy asset source", errors)
    emitted = _object(lazy.get("emittedAsset"), "lazy emittedAsset", errors)
    if source.get("sha256") != published_sha or source.get("byteLength") != paths.published_trades.stat().st_size:
        errors.append("lazy asset source does not bind the published assessed trades")
    relative = emitted.get("file")
    if not isinstance(relative, str) or LAZY_ASSET.fullmatch(relative) is None:
        errors.append("lazy emitted asset path is not the required hashed JSON path")
        return None
    dist_root = paths.dist_root.resolve()
    asset = (dist_root / relative).resolve()
    try:
        asset.relative_to(dist_root)
    except ValueError:
        errors.append("lazy emitted asset escapes dist")
        return None
    if not asset.is_file():
        errors.append("lazy emitted asset is missing")
        return None
    actual_sha = sha256_file(asset)
    if (
        emitted.get("sha256") != actual_sha
        or emitted.get("sha256") != published_sha
        or emitted.get("byteLength") != asset.stat().st_size
        or emitted.get("byteLength") != source.get("byteLength")
        or not isinstance(emitted.get("entryReferrers"), list)
        or not emitted.get("entryReferrers")
    ):
        errors.append("lazy emitted asset bytes/referrer binding is stale")
    return asset


def _validate_browser(
    validation: dict[str, Any],
    evidence: dict[str, Any],
    paths: AcceptancePaths,
    errors: list[str],
) -> None:
    if validation.get("schemaVersion") != browser_contract.REPORT_VERSION:
        errors.append("browser validation schemaVersion is invalid")
    _status(validation, "browser validation", "passed", errors)
    _zero_errors(validation, "browser validation", errors)
    live = browser_contract.validate_browser_acceptance(
        evidence,
        dist_root=paths.dist_root,
        source_path=paths.published_trades,
    )
    if live.get("status") != "passed":
        errors.extend(f"browser live revalidation: {error}" for error in live.get("errors", []))
    for key in ("status", "sourceSchemaVersion", "errorCount", "errors"):
        if validation.get(key) != live.get(key):
            errors.append(f"browser validation {key} does not match live evidence revalidation")


def _markdown_escape(value: Any) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")


def _comma(value: Any) -> str:
    return f"{value:,}" if isinstance(value, int) and not isinstance(value, bool) else str(value)


def validate_and_render(paths: AcceptancePaths, *, generated_at: str | None = None) -> dict[str, Any]:
    errors: list[str] = []
    payloads = {name: _read_json(getattr(paths, name), name, errors) for name in JSON_INPUTS}
    template_text: str | None = None
    if not paths.template.is_file():
        errors.append(f"template is missing: {paths.template}")
    else:
        try:
            template_text = paths.template.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as error:
            errors.append(f"template cannot be read: {error}")
    if not paths.dist_root.is_dir():
        errors.append(f"dist root is missing: {paths.dist_root}")
    if errors:
        return {"schemaVersion": REPORT_SCHEMA, "status": "failed", "errorCount": len(errors), "errors": errors, "markdown": None}

    data = {name: _object(payloads[name], name, errors) for name in JSON_INPUTS}
    file_sha = {name: sha256_file(getattr(paths, name)) for name in JSON_INPUTS}
    file_size = {name: getattr(paths, name).stat().st_size for name in JSON_INPUTS}
    template_sha = sha256_file(paths.template)

    assessed_sha = file_sha["assessed_trades"]
    published_sha = file_sha["published_trades"]
    plan_sha = file_sha["bootstrap_plan"]
    index_sha = file_sha["history_index"]
    manifest_sha = file_sha["assessment_manifest"]
    classification_sha = file_sha["classification"]
    v2_index_sha = file_sha["v2_index"]
    if paths.published_trades.name != "trades-all.assessed.json" or paths.published_trades.is_symlink():
        errors.append("published trades path is not the independent non-symlink trades-all.assessed.json publication")
    if assessed_sha != published_sha or paths.assessed_trades.read_bytes() != paths.published_trades.read_bytes():
        errors.append("published trades are not byte-identical to the passed assessed candidate")
    bundle_errors = full_contract.validate_trade_bundle(data["assessed_trades"], FULL_TRADE_COUNT)
    errors.extend(f"assessed trades: {error}" for error in bundle_errors)
    _validate_target4(data["target4"], data["history_index"], errors)
    source_sha = _validate_assessment(
        data["assessment"], data["assessment_manifest"], data["assessed_trades"], assessed_sha,
        manifest_sha, index_sha, plan_sha, paths.assessed_trades.stat().st_size, errors,
    )
    drawable, unavailable = _validate_classification(
        data["classification_build"], data["classification"], data["assessed_trades"], data["bootstrap_plan"],
        assessed_sha=assessed_sha, index_sha=index_sha, plan_sha=plan_sha,
        classification_sha=classification_sha, manifest_sha=manifest_sha, source_sha=source_sha,
        evidence_root=ROOT, errors=errors,
    )
    expected_bindings = {
        "tradesSha256": assessed_sha,
        "sourceTradesSha256": source_sha or "",
        "indexSha256": index_sha,
        "bootstrapPlanSha256": plan_sha,
        "classificationSha256": classification_sha,
    }
    _validate_surface_and_events(data["surface"], data["full_events"], expected_bindings, len(drawable), len(unavailable), errors)
    _validate_history_v1(data["history_index"], data["classification"], drawable, errors)
    _validate_v2(
        data["v2"], data["v2_index"], index_path=paths.v2_index,
        source_index_sha=index_sha, drawable=drawable, errors=errors,
    )
    _validate_dist(data["dist"], errors)
    lazy_asset = _resolve_lazy_asset(data["lazy"], paths, published_sha, errors)
    runtime_v2 = paths.v2_index.read_bytes()
    dist_v2_index = paths.dist_root / "data" / "history-v2" / "index.json"
    if not dist_v2_index.is_file() or dist_v2_index.read_bytes() != runtime_v2:
        errors.append("dist history-v2 index is not byte-identical to the passed runtime index")
    _validate_browser(data["browser_validation"], data["browser_evidence"], paths, errors)
    if errors or lazy_asset is None:
        return {"schemaVersion": REPORT_SCHEMA, "status": "failed", "errorCount": len(errors), "errors": errors, "markdown": None}

    artifact_records = {
        "assessed-trades": (paths.assessed_trades.stat().st_size, assessed_sha),
        "assessment-manifest": (paths.assessment_manifest.stat().st_size, manifest_sha),
        "bootstrap-plan": (paths.bootstrap_plan.stat().st_size, plan_sha),
        "history-v1-index": (paths.history_index.stat().st_size, index_sha),
        "classification": (paths.classification.stat().st_size, classification_sha),
        "history-v2-index": (paths.v2_index.stat().st_size, v2_index_sha),
        "dist-index.html": ((paths.dist_root / "index.html").stat().st_size, sha256_file(paths.dist_root / "index.html")),
        "lazy-trades-asset": (lazy_asset.stat().st_size, sha256_file(lazy_asset)),
        "browser-evidence": (paths.browser_evidence.stat().st_size, file_sha["browser_evidence"]),
        "report-template": (paths.template.stat().st_size, template_sha),
    }
    evidence_records = [
        {"name": name, "byteLength": file_size[name], "sha256": file_sha[name]}
        for name in GATE_INPUTS
    ] + [
        {"name": name, "byteLength": size, "sha256": digest}
        for name, (size, digest) in sorted(artifact_records.items())
    ]
    evidence_bundle_sha = _json_sha(evidence_records)
    gate_rows = "\n".join(
        f"| {_markdown_escape(GATE_LABELS[name])} | `{_markdown_escape(data[name].get('status'))}` | {_comma(file_size[name])} | `{file_sha[name]}` |"
        for name in GATE_INPUTS
    )
    binding_rows = "\n".join(
        f"| `{name}` | {_comma(size)} | `{digest}` |"
        for name, (size, digest) in artifact_records.items()
    )
    target_history = data["target4"]["history"]
    gap_rows = "\n".join(
        f"| `{timeframe}` | {_comma(target_history[timeframe].get('gapCount'))} | {_comma(target_history[timeframe].get('missingCandles'))} |"
        for timeframe in TIMEFRAMES
    )
    browser_scenarios = data["browser_evidence"]["scenarios"]
    marker = browser_scenarios["markerPicker"]
    mobile = browser_scenarios["mobileDrawer"]
    substitutions = {
        "generated_at": generated_at or datetime.now(timezone.utc).isoformat(),
        "browser_captured_at": data["browser_evidence"].get("capturedAt"),
        "evidence_bundle_sha256": evidence_bundle_sha,
        "curated_trade_count": _comma(data["target4"].get("tradeCount")),
        "curated_symbol_count": _comma(data["target4"].get("historySymbolCount")),
        "full_trade_count": _comma(data["full_events"].get("tradeCount")),
        "full_event_count": _comma(data["full_events"].get("acceptedEventCount")),
        "dataset_base_count": _comma(len(drawable) + len(unavailable)),
        "drawable_base_count": _comma(len(drawable)),
        "unavailable_base_count": _comma(len(unavailable)),
        "valid_frame_count": _comma(data["surface"].get("validFrameCount")),
        "expected_frame_count": _comma(data["surface"].get("expectedFrameCount")),
        "v2_symbol_count": _comma(data["v2_index"].get("symbolCount")),
        "v2_frame_count": _comma(data["v2_index"].get("frameCount")),
        "v2_candle_count": _comma(data["v2"].get("candles")),
        "v2_chunk_count": _comma(data["v2"].get("chunks")),
        "dist_file_count": _comma(data["dist"].get("files")),
        "dist_artifact_count": _comma(data["dist"].get("artifacts")),
        "lazy_asset_file": _markdown_escape(data["lazy"]["emittedAsset"].get("file")),
        "lazy_asset_bytes": _comma(lazy_asset.stat().st_size),
        "browser_full_trade_count": _comma(browser_scenarios["fullLazySwitch"].get("totalTradeCount")),
        "gate_rows": gate_rows,
        "binding_rows": binding_rows,
        "curated_gap_rows": gap_rows,
        "curated_unavailable_trade_count": _comma(len(data["target4"].get("unavailableIds", []))),
        "browser_curated_trade_key": _markdown_escape(browser_scenarios["curatedBootstrap"].get("activeTradeKey")),
        "browser_last_trade_key": _markdown_escape(browser_scenarios["fullLazySwitch"].get("lastRenderedTradeKey")),
        "picker_members": ", ".join(f"`{_markdown_escape(value)}`" for value in marker.get("memberTradeKeys", [])),
        "timeframes": ", ".join(f"`{value}`" for value in TIMEFRAMES),
        "mobile_viewport": f"{mobile.get('viewportWidth')}×{mobile.get('viewportHeight')}",
        "mobile_drawer_width": _comma(mobile.get("drawerWidth")),
    }
    try:
        markdown = string.Template(template_text or "").substitute(substitutions)
    except (KeyError, ValueError) as error:
        errors.append(f"template substitution failed: {error}")
        return {"schemaVersion": REPORT_SCHEMA, "status": "failed", "errorCount": len(errors), "errors": errors, "markdown": None}
    return {
        "schemaVersion": REPORT_SCHEMA,
        "status": "passed",
        "errorCount": 0,
        "errors": [],
        "evidenceBundleSha256": evidence_bundle_sha,
        "evidence": evidence_records,
        "markdown": markdown,
    }


def write_if_passed(result: dict[str, Any], output: Path, *, dry_run: bool) -> bool:
    markdown = result.get("markdown")
    if result.get("status") != "passed" or not isinstance(markdown, str):
        return False
    if dry_run:
        return True
    output.parent.mkdir(parents=True, exist_ok=True)
    handle, name = tempfile.mkstemp(prefix=f".{output.name}.", suffix=".tmp", dir=output.parent)
    temporary = Path(name)
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(markdown)
            if not markdown.endswith("\n"):
                stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, output)
    finally:
        temporary.unlink(missing_ok=True)
    return True


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    defaults = AcceptancePaths()
    for field in fields(AcceptancePaths):
        parser.add_argument(f"--{field.name.replace('_', '-')}", type=Path, default=getattr(defaults, field.name))
    parser.add_argument("--output", type=Path, default=ROOT / "validation" / "reports" / "FINAL_ACCEPTANCE.md")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    paths = AcceptancePaths(**{field.name: getattr(args, field.name) for field in fields(AcceptancePaths)})
    result = validate_and_render(paths)
    if result.get("status") != "passed":
        print(json.dumps({key: value for key, value in result.items() if key != "markdown"}, ensure_ascii=False), file=sys.stderr)
        return 1
    if not write_if_passed(result, args.output, dry_run=args.dry_run):
        print(json.dumps({"status": "failed", "errors": ["refused to write incomplete report"]}), file=sys.stderr)
        return 1
    if args.dry_run:
        print(result["markdown"], end="" if str(result["markdown"]).endswith("\n") else "\n")
    else:
        print(json.dumps({
            "schemaVersion": REPORT_SCHEMA,
            "status": "passed",
            "output": str(args.output.resolve()),
            "outputSha256": sha256_file(args.output),
            "evidenceBundleSha256": result.get("evidenceBundleSha256"),
        }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
