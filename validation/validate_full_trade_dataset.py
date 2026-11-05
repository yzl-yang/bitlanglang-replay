"""Independent hard-gate validation for the 4,808-trade metadata bundle."""

from __future__ import annotations

import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import import_full_trade_dataset as importer  # noqa: E402


BUNDLE_PATH = ROOT / "src" / "data" / "trades-all.json"
MANIFEST_PATH = ROOT / "src" / "data" / "trades-all.manifest.json"
REPORT_PATH = ROOT / "validation" / "reports" / "full_trade_dataset_validation.json"


def equivalent(left: Any, right: Any) -> bool:
    return importer.values_equal(left, right)


def add_error(errors: list[str], condition: bool, message: str) -> None:
    if not condition:
        errors.append(message)


def validate() -> dict[str, Any]:
    errors: list[str] = []
    add_error(errors, importer.SOURCE.exists(), "source workbook is missing")
    if errors:
        return {"status": "failed", "errors": errors}
    source_hash = importer.sha256(importer.SOURCE)
    add_error(errors, source_hash == importer.SOURCE_SHA256, f"source hash mismatch: {source_hash}")
    for path in (BUNDLE_PATH, MANIFEST_PATH, importer.MAPPING_PATH, importer.CURATED_BUNDLE):
        add_error(errors, path.exists(), f"missing artifact: {path.relative_to(ROOT)}")
    if errors:
        return {"status": "failed", "errors": errors}

    bundle = json.loads(BUNDLE_PATH.read_text(encoding="utf-8"))
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    mapping = json.loads(importer.MAPPING_PATH.read_text(encoding="utf-8"))
    legacy_bundle = json.loads(importer.CURATED_BUNDLE.read_text(encoding="utf-8"))
    with importer.OpenXmlWorkbook(importer.SOURCE) as workbook:
        source_rows = importer.read_sheet_records(workbook, importer.FULL_SHEET)
        curated_rows = importer.read_sheet_records(workbook, importer.CURATED_SHEET)

    add_error(errors, bundle.get("version") == "trades-all-v1", "bundle version mismatch")
    trades = bundle.get("trades", [])
    add_error(errors, len(source_rows) == importer.EXPECTED_FULL_COUNT, f"source count={len(source_rows)}")
    add_error(errors, len(curated_rows) == importer.EXPECTED_CURATED_COUNT, f"curated source count={len(curated_rows)}")
    add_error(errors, len(trades) == importer.EXPECTED_FULL_COUNT, f"bundle count={len(trades)}")
    add_error(errors, bundle.get("tradeCount") == len(trades), "top-level tradeCount mismatch")
    add_error(errors, bundle.get("curated5PctCount") == importer.EXPECTED_CURATED_COUNT, "top-level curated5PctCount mismatch")
    add_error(errors, manifest.get("bundleSha256") == importer.sha256(BUNDLE_PATH), "manifest bundle hash mismatch")
    add_error(errors, manifest.get("curatedMappingSha256") == importer.sha256(importer.MAPPING_PATH), "manifest mapping hash mismatch")

    source_by_id = {row["sourceRowId"]: row for row in source_rows}
    trade_by_id = {int(row["sourceRowId"]): row for row in trades}
    add_error(errors, len(source_by_id) == len(source_rows), "source IDs are not unique")
    add_error(errors, len(trade_by_id) == len(trades), "bundle sourceRowIds are not unique")
    add_error(errors, set(source_by_id) == set(trade_by_id), "bundle sourceRowId set differs from source")
    add_error(errors, {row.get("canonicalKey") for row in trades} == {f"full:{value}" for value in source_by_id}, "canonical key set mismatch")

    expected_order = sorted(source_rows, key=lambda row: (row["entryTime"] is None, row["entryTime"] or "", row["sourceRowId"]))
    actual_order = [row.get("sourceRowId") for row in trades]
    add_error(errors, actual_order == [row["sourceRowId"] for row in expected_order], "trade array is not stable chronological order")
    add_error(errors, [row.get("chronologicalIndex") for row in trades] == list(range(len(trades))), "chronologicalIndex is not contiguous/position-aligned")

    source_fields = (
        "sourceSheetRow", "symbol", "side", "leverage", "maxMarginUsd", "entryPrice", "exitPrice",
        "leveragedReturn", "pnlUsdt", "turnoverUsd", "maxPositionQuantity", "maxPositionValueUsd",
        "feeUsd", "entryTime", "exitTime", "rawEntryTime", "rawExitTime", "note", "referenceMonth",
    )
    field_mismatches: list[dict[str, Any]] = []
    for source_id, expected in source_by_id.items():
        actual = trade_by_id[source_id]
        for field in source_fields:
            if not equivalent(actual.get(field), expected.get(field)):
                field_mismatches.append({"sourceRowId": source_id, "field": field, "expected": expected.get(field), "actual": actual.get(field)})
                if len(field_mismatches) >= 20:
                    break
        if len(field_mismatches) >= 20:
            break
    add_error(errors, not field_mismatches, f"source field mismatches: {field_mismatches}")

    try:
        importer.validate_mapping(mapping, curated_rows, source_rows)
    except Exception as exc:  # validation must report, not hide, exact mapping errors
        errors.append(f"explicit curated mapping invalid: {exc}")
    mappings = mapping.get("mappings", [])
    add_error(errors, [int(item["curated5PctId"]) for item in mappings] == list(range(1, 151)), "curated mapping IDs are not exactly 1..150")
    mapped_full_ids = [int(item["fullSourceRowId"]) for item in mappings]
    add_error(errors, len(mapped_full_ids) == len(set(mapped_full_ids)) == 150, "curated mapping full IDs are not 150 unique records")
    actual_curated_pairs = sorted((row.get("curated5PctId"), row["sourceRowId"]) for row in trades if row.get("curated5PctId") is not None)
    expected_curated_pairs = sorted((int(item["curated5PctId"]), int(item["fullSourceRowId"])) for item in mappings)
    add_error(errors, actual_curated_pairs == expected_curated_pairs, "bundle curated membership differs from explicit mapping")

    legacy_by_id = {int(row["id"]): row for row in legacy_bundle["trades"]}
    legacy_fields = (
        "symbol", "baseSymbol", "side", "leverage", "entryPrice", "exitPrice", "leveragedReturn", "pnlUsdt",
        "feeUsd", "turnoverUsd", "maxPositionQuantity", "maxPositionValueUsd", "maxMarginUsd", "entryTime",
        "exitTime", "durationMinutes", "actualMove", "marketStatus", "marketSource", "marketSymbol",
    )
    legacy_mismatches: list[dict[str, Any]] = []
    for item in mappings:
        curated_id = int(item["curated5PctId"])
        actual = trade_by_id[int(item["fullSourceRowId"])]
        expected = legacy_by_id[curated_id]
        for field in legacy_fields:
            if not equivalent(actual.get(field), expected.get(field)):
                legacy_mismatches.append({"curated5PctId": curated_id, "field": field, "expected": expected.get(field), "actual": actual.get(field)})
                if len(legacy_mismatches) >= 20:
                    break
        if actual.get("curatedRelationship") != expected.get("relationship"):
            legacy_mismatches.append({"curated5PctId": curated_id, "field": "curatedRelationship"})
        if len(legacy_mismatches) >= 20:
            break
    add_error(errors, not legacy_mismatches, f"curated legacy-field regressions: {legacy_mismatches}")

    sorted_source = expected_order
    expected_relations, expected_chains = importer.build_relationships(sorted_source)
    expected_quality = importer.quality_metadata(sorted_source)
    relationship_errors: list[int] = []
    quality_errors: list[int] = []
    for trade in trades:
        source_id = trade["sourceRowId"]
        expected_relation = dict(expected_relations[source_id])
        expected_relation["market_status"] = trade["marketStatus"]
        expected_relation["candle_relationship"] = "available" if trade["marketStatus"] == "available" else None
        if trade.get("relationship") != expected_relation:
            relationship_errors.append(source_id)
        quality = expected_quality[source_id]
        if any(trade.get(field) != quality[field] for field in ("qualityFlags", "durationMinutes", "actualMove", "duplicateCompositeSourceRowIds")):
            quality_errors.append(source_id)
    add_error(errors, not relationship_errors, f"global relationship mismatches: {relationship_errors[:20]}")
    add_error(errors, not quality_errors, f"global quality mismatches: {quality_errors[:20]}")
    add_error(errors, manifest.get("relationshipChainCount") == len(expected_chains), "relationship chain count mismatch")

    invalid_ids = [row["sourceRowId"] for row in trades if "invalid_entry_time" in row["qualityFlags"] or "invalid_exit_time" in row["qualityFlags"]]
    add_error(errors, invalid_ids == [3513], f"invalid-time record contract changed: {invalid_ids}")
    invalid = trade_by_id.get(3513, {})
    add_error(errors, invalid.get("exitTime") is None and invalid.get("rawExitTime") == "2023-10-00 27:00", "#3513 invalid exit was not preserved exactly")

    duplicate_ids = [row["sourceRowId"] for row in trades if "duplicate_composite_preserved" in row["qualityFlags"]]
    add_error(errors, len(duplicate_ids) == 20, f"duplicate-preservation count changed: {len(duplicate_ids)}")
    scope_counts = Counter(row.get("dataScopeStatus") for row in trades)
    market_counts = Counter(row.get("marketStatus") for row in trades)
    add_error(errors, scope_counts == Counter({"not_assessed": 4658, "curated_history_validated": 150}), f"scope counts changed: {dict(scope_counts)}")
    add_error(errors, market_counts == Counter({"unavailable": 4664, "available": 144}), f"market counts changed: {dict(market_counts)}")
    add_error(errors, all(row.get("marketSource") is None and row.get("marketSymbol") is None for row in trades if row.get("dataScopeStatus") == "not_assessed"), "unassessed record claims a market source")

    report = {
        "status": "passed" if not errors else "failed",
        "scope": "metadata and curated mapping validation only; non-curated market-history availability remains not_assessed",
        "sourceWorkbookSha256": source_hash,
        "tradeCount": len(trades),
        "curatedMappingCount": len(mappings),
        "curatedMappingAmbiguityCount": mapping.get("ambiguityCount"),
        "chronologicalOrder": "passed" if actual_order == [row["sourceRowId"] for row in expected_order] else "failed",
        "invalidTimeSourceRowIds": invalid_ids,
        "duplicatePreservedRecordCount": len(duplicate_ids),
        "relationshipChainCount": len(expected_chains),
        "dataScopeCounts": dict(scope_counts),
        "marketStatusCounts": dict(market_counts),
        "bundleSha256": importer.sha256(BUNDLE_PATH),
        "errors": errors,
    }
    importer.write_json(REPORT_PATH, report)
    return report


def main() -> None:
    report = validate()
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if report["status"] != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
