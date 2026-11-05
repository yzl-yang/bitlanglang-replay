"""Build the canonical 4,808-trade dataset from the untouched source workbook.

The importer is deliberately read-only with respect to the xlsx file.  It uses
only Python's standard library to stream the relevant OpenXML worksheets.  A
checked-in explicit mapping binds the 150 curated records to full-dataset
records; an existing mapping is never silently rewritten.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import zipfile
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path, PurePosixPath
from typing import Any, Iterable
from xml.etree import ElementTree as ET


ROOT = Path(__file__).resolve().parents[1]
SOURCE = Path(r"E:\bit害害\000交易\1_2022.5~2024.6浪浪交易交割单数据3 (1).xlsx")
SOURCE_SHA256 = "A8525453BB907A30FFC792349CB147CFF98720F6FD4342D4B49937D0D0D58958"
FULL_SHEET = "时间排列+去除金额错误单子"
CURATED_SHEET = "5%波动以上单子"
CURATED_BUNDLE = ROOT / "src" / "data" / "trades-150.json"
MAPPING_PATH = ROOT / "validation" / "normalized" / "curated5pct-full-map.json"
OUT_PATH = ROOT / "src" / "data" / "trades-all.json"
MANIFEST_PATH = ROOT / "src" / "data" / "trades-all.manifest.json"
REPORT_PATH = ROOT / "validation" / "reports" / "full_trade_import_report.json"

EXPECTED_FULL_COUNT = 4808
EXPECTED_CURATED_COUNT = 150
NS_MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
NS_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
NS_PKG_REL = "http://schemas.openxmlformats.org/package/2006/relationships"

FULL_COLUMNS = {
    "sourceRowId": "序号",
    "entryTime": "买入时间",
    "exitTime": "卖出时间",
    "symbol": "交易对",
    "side": "方向",
    "leverage": "杠杆倍数",
    "maxMarginUsd": "保证金（最大时）",
    "entryPrice": "开仓均价",
    "exitPrice": "平仓均价",
    "leveragedReturn": "收益率",
    "pnlUsdt": "收益 (USDT)",
    "turnoverUsd": "交易额 (USD)",
    "maxPositionQuantity": "持仓量（最大时）",
    "maxPositionValueUsd": "持仓价值（最大时）",
    "feeUsd": "手续费 (USD)",
    "note": "备注",
    "referenceMonth": "引用时间",
}

CURATED_TO_FULL_FIELDS = {
    "symbol": "symbol",
    "side": "side",
    "leverage": "leverage",
    "entryPrice": "entryPrice",
    "exitPrice": "exitPrice",
    "leveragedReturn": "leveragedReturn",
    "pnlUsdt": "pnlUsdt",
    "turnoverUsd": "turnoverUsd",
    "maxPositionQuantity": "maxPositionQuantity",
    "maxPositionValueUsd": "maxPositionValueUsd",
    "maxMarginUsd": "maxMarginUsd",
    "feeUsd": "feeUsd",
    "entryTime": "entryTime",
    "exitTime": "exitTime",
}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest().upper()


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def column_index(reference: str) -> int:
    match = re.match(r"([A-Z]+)", reference)
    if not match:
        raise ValueError(f"invalid cell reference: {reference!r}")
    value = 0
    for char in match.group(1):
        value = value * 26 + ord(char) - 64
    return value - 1


def decode_cell(cell: ET.Element, shared_strings: list[str]) -> Any:
    cell_type = cell.get("t")
    if cell_type == "inlineStr":
        return "".join(node.text or "" for node in cell.findall(f".//{{{NS_MAIN}}}t"))
    value_node = cell.find(f"{{{NS_MAIN}}}v")
    if value_node is None or value_node.text is None:
        return None
    raw = value_node.text
    if cell_type == "s":
        return shared_strings[int(raw)]
    if cell_type in {"str", "e"}:
        return raw
    if cell_type == "b":
        return raw == "1"
    try:
        decimal = Decimal(raw)
    except InvalidOperation:
        return raw
    if decimal == decimal.to_integral_value():
        return int(decimal)
    return float(decimal)


class OpenXmlWorkbook:
    def __init__(self, path: Path):
        self.path = path
        self.archive = zipfile.ZipFile(path)
        self.shared_strings = self._read_shared_strings()
        self.sheet_paths = self._read_sheet_paths()

    def close(self) -> None:
        self.archive.close()

    def __enter__(self) -> "OpenXmlWorkbook":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _read_shared_strings(self) -> list[str]:
        if "xl/sharedStrings.xml" not in self.archive.namelist():
            return []
        root = ET.fromstring(self.archive.read("xl/sharedStrings.xml"))
        return ["".join(node.text or "" for node in item.findall(f".//{{{NS_MAIN}}}t")) for item in root]

    def _read_sheet_paths(self) -> dict[str, str]:
        workbook = ET.fromstring(self.archive.read("xl/workbook.xml"))
        relations = ET.fromstring(self.archive.read("xl/_rels/workbook.xml.rels"))
        targets = {
            rel.get("Id"): rel.get("Target")
            for rel in relations.findall(f"{{{NS_PKG_REL}}}Relationship")
        }
        result: dict[str, str] = {}
        for sheet in workbook.findall(f".//{{{NS_MAIN}}}sheet"):
            relation_id = sheet.get(f"{{{NS_REL}}}id")
            target = targets.get(relation_id)
            if target:
                result[str(sheet.get("name"))] = str(PurePosixPath("xl") / target).replace("xl/../", "")
        return result

    def rows(self, sheet_name: str, max_column: int = 17) -> Iterable[tuple[int, list[Any]]]:
        sheet_path = self.sheet_paths.get(sheet_name)
        if not sheet_path:
            raise RuntimeError(f"missing worksheet {sheet_name!r}; available={sorted(self.sheet_paths)}")
        with self.archive.open(sheet_path) as handle:
            for event, element in ET.iterparse(handle, events=("end",)):
                if element.tag != f"{{{NS_MAIN}}}row":
                    continue
                row_number = int(element.get("r", "0"))
                values: list[Any] = [None] * max_column
                for cell in element.findall(f"{{{NS_MAIN}}}c"):
                    index = column_index(cell.get("r", ""))
                    if index < max_column:
                        values[index] = decode_cell(cell, self.shared_strings)
                yield row_number, values
                element.clear()


def as_number(value: Any) -> float | int | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return int(value)
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return int(number) if number.is_integer() else number


def excel_datetime(value: Any) -> tuple[str | None, Any]:
    """Return normalized second-resolution time and the untouched raw value."""
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        seconds = round(float(value) * 86400)
        parsed = datetime(1899, 12, 30) + timedelta(seconds=seconds)
        return parsed.strftime("%Y-%m-%d %H:%M:%S"), value
    if isinstance(value, str):
        text = value.strip()
        for candidate in (text, text.replace("/", "-")):
            try:
                parsed = datetime.fromisoformat(candidate)
            except ValueError:
                continue
            return parsed.strftime("%Y-%m-%d %H:%M:%S"), value
        return None, value
    return None, value


def header_positions(row: list[Any]) -> dict[str, int]:
    return {str(value).strip(): index for index, value in enumerate(row) if value not in (None, "")}


def read_sheet_records(workbook: OpenXmlWorkbook, sheet_name: str) -> list[dict[str, Any]]:
    rows = workbook.rows(sheet_name)
    headers: dict[str, int] | None = None
    records: list[dict[str, Any]] = []
    for row_number, values in rows:
        if row_number == 2:
            headers = header_positions(values)
            continue
        if row_number < 3 or headers is None:
            continue
        identifier_index = headers.get("序号")
        if identifier_index is None or values[identifier_index] in (None, ""):
            continue

        def value(name: str) -> Any:
            index = headers.get(name)
            return values[index] if index is not None and index < len(values) else None

        if sheet_name == FULL_SHEET:
            entry, raw_entry = excel_datetime(value("买入时间"))
            exit_time, raw_exit = excel_datetime(value("卖出时间"))
            record = {
                "sourceRowId": int(value("序号")),
                "sourceSheetRow": row_number,
                "symbol": value("交易对"),
                "side": value("方向"),
                "leverage": as_number(value("杠杆倍数")),
                "maxMarginUsd": as_number(value("保证金（最大时）")),
                "entryPrice": as_number(value("开仓均价")),
                "exitPrice": as_number(value("平仓均价")),
                "leveragedReturn": as_number(value("收益率")),
                "pnlUsdt": as_number(value("收益 (USDT)")),
                "turnoverUsd": as_number(value("交易额 (USD)")),
                "maxPositionQuantity": as_number(value("持仓量（最大时）")),
                "maxPositionValueUsd": as_number(value("持仓价值（最大时）")),
                "feeUsd": as_number(value("手续费 (USD)")),
                "entryTime": entry,
                "exitTime": exit_time,
                "rawEntryTime": raw_entry,
                "rawExitTime": raw_exit,
                "note": value("备注"),
                "referenceMonth": value("引用时间"),
            }
        else:
            entry, raw_entry = excel_datetime(value("买入时间"))
            exit_time, raw_exit = excel_datetime(value("卖出时间"))
            record = {
                "curated5PctId": int(value("序号")),
                "sourceSheetRow": row_number,
                "symbol": value("交易对"),
                "side": value("方向"),
                "leverage": as_number(value("杠杆倍数")),
                "entryPrice": as_number(value("开仓均价")),
                "exitPrice": as_number(value("平仓均价")),
                "leveragedReturn": as_number(value("收益率")),
                "pnlUsdt": as_number(value("收益 (USDT)")),
                "turnoverUsd": as_number(value("交易额 (USD)")),
                "maxPositionQuantity": as_number(value("持仓量（最大时）")),
                "maxPositionValueUsd": as_number(value("持仓价值（最大时）")),
                "maxMarginUsd": as_number(value("保证金（最大时）")),
                "feeUsd": as_number(value("手续费 (USD)")),
                "entryTime": entry,
                "exitTime": exit_time,
                "rawEntryTime": raw_entry,
                "rawExitTime": raw_exit,
            }
        records.append(record)
    return records


def values_equal(left: Any, right: Any) -> bool:
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return math.isclose(float(left), float(right), rel_tol=1e-11, abs_tol=1e-11)
    return left == right


def curated_matches(curated: dict[str, Any], full: dict[str, Any]) -> bool:
    return all(values_equal(curated[curated_field], full[full_field]) for curated_field, full_field in CURATED_TO_FULL_FIELDS.items())


def build_mapping(curated: list[dict[str, Any]], full: list[dict[str, Any]]) -> dict[str, Any]:
    candidates_by_identity: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in full:
        key = (row["symbol"], row["side"], row["entryTime"], row["exitTime"])
        candidates_by_identity.setdefault(key, []).append(row)
    used: set[int] = set()
    mapping: list[dict[str, Any]] = []
    ambiguities: list[dict[str, Any]] = []
    for row in sorted(curated, key=lambda item: item["curated5PctId"]):
        key = (row["symbol"], row["side"], row["entryTime"], row["exitTime"])
        exact = [candidate for candidate in candidates_by_identity.get(key, []) if curated_matches(row, candidate)]
        available = [candidate for candidate in exact if candidate["sourceRowId"] not in used]
        if not available:
            raise RuntimeError(f"curated #{row['curated5PctId']} has no unused exact full-row match")
        chosen = min(available, key=lambda item: item["sourceRowId"])
        used.add(chosen["sourceRowId"])
        if len(exact) > 1:
            ambiguities.append({
                "curated5PctId": row["curated5PctId"],
                "exactCandidateSourceRowIds": [item["sourceRowId"] for item in exact],
                "chosenSourceRowId": chosen["sourceRowId"],
                "resolution": "lowest unused sourceRowId; duplicate rows remain distinct",
            })
        mapping.append({
            "curated5PctId": row["curated5PctId"],
            "fullSourceRowId": chosen["sourceRowId"],
            "fullCanonicalKey": f"full:{chosen['sourceRowId']}",
            "fullSourceSheetRow": chosen["sourceSheetRow"],
            "curatedSourceSheetRow": row["sourceSheetRow"],
            "matchRule": "all-14-display-fields-exact",
            "verifiedFields": list(CURATED_TO_FULL_FIELDS),
        })
    return {
        "version": "curated5pct-full-map-v1",
        "sourceWorkbookSha256": SOURCE_SHA256,
        "fullSheet": FULL_SHEET,
        "curatedSheet": CURATED_SHEET,
        "mappingCount": len(mapping),
        "ambiguityCount": len(ambiguities),
        "ambiguities": ambiguities,
        "mappings": mapping,
    }


def validate_mapping(mapping_doc: dict[str, Any], curated: list[dict[str, Any]], full: list[dict[str, Any]]) -> None:
    if mapping_doc.get("mappingCount") != EXPECTED_CURATED_COUNT or len(mapping_doc.get("mappings", [])) != EXPECTED_CURATED_COUNT:
        raise RuntimeError("explicit curated mapping must contain exactly 150 records")
    full_by_id = {row["sourceRowId"]: row for row in full}
    curated_by_id = {row["curated5PctId"]: row for row in curated}
    seen_full: set[int] = set()
    for item in mapping_doc["mappings"]:
        curated_id = int(item["curated5PctId"])
        full_id = int(item["fullSourceRowId"])
        if curated_id not in curated_by_id or full_id not in full_by_id:
            raise RuntimeError(f"mapping references missing record: curated={curated_id}, full={full_id}")
        if full_id in seen_full:
            raise RuntimeError(f"mapping reuses full record {full_id}")
        if item.get("fullCanonicalKey") != f"full:{full_id}":
            raise RuntimeError(f"canonical key mismatch for curated #{curated_id}")
        if not curated_matches(curated_by_id[curated_id], full_by_id[full_id]):
            raise RuntimeError(f"explicit mapping field mismatch: curated #{curated_id} -> full #{full_id}")
        seen_full.add(full_id)


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def relationship_labels(side: str, position: int) -> tuple[str, str]:
    circled = "①②③④⑤⑥⑦⑧⑨⑩⑪⑫⑬⑭⑮⑯⑰⑱⑲⑳"
    suffix = circled[position - 1] if 1 <= position <= 20 else str(position)
    return f"{side}{suffix}", f"平{suffix}"


def build_relationships(rows: list[dict[str, Any]]) -> tuple[dict[int, dict[str, Any]], list[dict[str, Any]]]:
    chains: list[list[dict[str, Any]]] = []
    index = 0
    while index < len(rows) - 1:
        first = rows[index]
        first_exit = parse_time(first["exitTime"])
        if first_exit is None:
            index += 1
            continue
        group = [first]
        max_exit = first_exit
        cursor = index + 1
        while cursor < len(rows):
            current = rows[cursor]
            current_entry = parse_time(current["entryTime"])
            current_exit = parse_time(current["exitTime"])
            if current["symbol"] != first["symbol"] or current["side"] != first["side"]:
                break
            if current_entry is None or current_exit is None or current_entry > max_exit:
                break
            group.append(current)
            max_exit = max(max_exit, current_exit)
            cursor += 1
        if len(group) > 1:
            chains.append(group)
            index = cursor
        else:
            index += 1
    chain_positions: dict[int, tuple[int, int]] = {}
    chain_docs: list[dict[str, Any]] = []
    for chain_number, chain in enumerate(chains, 1):
        ids = [row["sourceRowId"] for row in chain]
        chain_docs.append({"chainNumber": chain_number, "sourceRowIds": ids, "canonicalKeys": [f"full:{value}" for value in ids]})
        for position, row in enumerate(chain, 1):
            chain_positions[row["sourceRowId"]] = (chain_number, position)
    relationships: dict[int, dict[str, Any]] = {}
    for row in rows:
        source_id = row["sourceRowId"]
        if source_id in chain_positions:
            chain_number, position = chain_positions[source_id]
            entry_label, exit_label = relationship_labels(str(row["side"]), position)
            relation = "scale_in_chain"
        else:
            chain_number = None
            position = None
            entry_label, exit_label = str(row["side"]), "平"
            relation = "ordinary_neighbor"
        relationships[source_id] = {
            "trade_id": source_id,
            "canonical_key": f"full:{source_id}",
            "relationship": relation,
            "chain_number": chain_number,
            "chain_position": position,
            "entry_label": entry_label,
            "exit_label": exit_label,
            "paired_trade_id": source_id,
            "click_target_id": source_id,
            "market_status": "unavailable",
            "candle_relationship": None,
        }
    return relationships, chain_docs


def quality_metadata(rows: list[dict[str, Any]]) -> dict[int, dict[str, Any]]:
    composite_groups: dict[tuple[Any, ...], list[int]] = {}
    for row in rows:
        key = tuple(row.get(field) for field in ("symbol", "side", "entryTime", "exitTime", "entryPrice", "exitPrice"))
        composite_groups.setdefault(key, []).append(row["sourceRowId"])
    duplicate_by_id = {
        source_id: ids
        for ids in composite_groups.values()
        if len(ids) > 1
        for source_id in ids
    }
    result: dict[int, dict[str, Any]] = {}
    for row in rows:
        flags: list[str] = []
        required = ("symbol", "side", "leverage", "entryPrice", "exitPrice", "leveragedReturn", "entryTime", "exitTime")
        for field in required:
            if row.get(field) in (None, ""):
                flags.append(f"missing:{field}")
        if row["entryTime"] is None and row["rawEntryTime"] not in (None, ""):
            flags.append("invalid_entry_time")
        if row["exitTime"] is None and row["rawExitTime"] not in (None, ""):
            flags.append("invalid_exit_time")
        entry = parse_time(row["entryTime"])
        exit_time = parse_time(row["exitTime"])
        duration = (exit_time - entry).total_seconds() / 60 if entry and exit_time else None
        if duration is not None and duration < 0:
            flags.append("negative_duration")
        if duration == 0:
            flags.append("zero_duration")
        if duration is not None and duration > 1440:
            flags.append("duration_over_24h")
        if row["sourceRowId"] in duplicate_by_id:
            flags.append("duplicate_composite_preserved")
        leverage = row.get("leverage")
        leveraged_return = row.get("leveragedReturn")
        actual_move = abs(float(leveraged_return) / float(leverage)) if leverage not in (None, 0) and leveraged_return is not None else None
        result[row["sourceRowId"]] = {
            "qualityFlags": flags,
            "durationMinutes": duration,
            "actualMove": actual_move,
            "duplicateCompositeSourceRowIds": duplicate_by_id.get(row["sourceRowId"], []),
        }
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--refresh-mapping", action="store_true", help="explicitly regenerate the curated mapping")
    args = parser.parse_args()
    if not SOURCE.exists():
        raise SystemExit(f"missing source workbook: {SOURCE}")
    actual_hash = sha256(SOURCE)
    if actual_hash != SOURCE_SHA256:
        raise SystemExit(f"source workbook hash mismatch: {actual_hash}")

    with OpenXmlWorkbook(SOURCE) as workbook:
        full = read_sheet_records(workbook, FULL_SHEET)
        curated = read_sheet_records(workbook, CURATED_SHEET)
    if len(full) != EXPECTED_FULL_COUNT or len(curated) != EXPECTED_CURATED_COUNT:
        raise SystemExit(f"row count mismatch: full={len(full)}, curated={len(curated)}")
    source_ids = [row["sourceRowId"] for row in full]
    if len(source_ids) != len(set(source_ids)):
        raise SystemExit("sourceRowId values are not unique")

    generated_mapping = build_mapping(curated, full)
    if MAPPING_PATH.exists() and not args.refresh_mapping:
        mapping_doc = json.loads(MAPPING_PATH.read_text(encoding="utf-8"))
        if mapping_doc.get("mappings") != generated_mapping.get("mappings"):
            raise SystemExit("explicit curated mapping differs from deterministic source match; use --refresh-mapping only after review")
    else:
        mapping_doc = generated_mapping
        write_json(MAPPING_PATH, mapping_doc)
    validate_mapping(mapping_doc, curated, full)

    full.sort(key=lambda row: (row["entryTime"] is None, row["entryTime"] or "", row["sourceRowId"]))
    relationships, chains = build_relationships(full)
    qualities = quality_metadata(full)
    curated_bundle = json.loads(CURATED_BUNDLE.read_text(encoding="utf-8"))
    legacy_by_id = {int(row["id"]): row for row in curated_bundle["trades"]}
    curated_id_by_full = {int(item["fullSourceRowId"]): int(item["curated5PctId"]) for item in mapping_doc["mappings"]}

    trades: list[dict[str, Any]] = []
    for chronological_index, row in enumerate(full):
        source_id = row["sourceRowId"]
        curated_id = curated_id_by_full.get(source_id)
        legacy = legacy_by_id.get(curated_id) if curated_id is not None else None
        quality = qualities[source_id]
        relationship = relationships[source_id]
        market_status = legacy.get("marketStatus", "unavailable") if legacy else "unavailable"
        relationship["market_status"] = market_status
        relationship["candle_relationship"] = "available" if market_status == "available" else None
        trade = {
            "canonicalKey": f"full:{source_id}",
            "id": source_id,
            "sourceRowId": source_id,
            "sourceSheetRow": row["sourceSheetRow"],
            "chronologicalIndex": chronological_index,
            "curated5PctId": curated_id,
            "symbol": row["symbol"],
            "baseSymbol": str(row["symbol"]).split("-")[0] if row["symbol"] else None,
            "side": row["side"],
            "leverage": row["leverage"],
            "entryPrice": row["entryPrice"],
            "exitPrice": row["exitPrice"],
            "leveragedReturn": row["leveragedReturn"],
            "pnlUsdt": row["pnlUsdt"],
            "feeUsd": row["feeUsd"],
            "turnoverUsd": row["turnoverUsd"],
            "maxPositionQuantity": row["maxPositionQuantity"],
            "maxPositionValueUsd": row["maxPositionValueUsd"],
            "maxMarginUsd": row["maxMarginUsd"],
            "entryTime": row["entryTime"],
            "exitTime": row["exitTime"],
            "rawEntryTime": row["rawEntryTime"],
            "rawExitTime": row["rawExitTime"],
            "durationMinutes": quality["durationMinutes"],
            "actualMove": quality["actualMove"],
            "qualityFlags": quality["qualityFlags"],
            "duplicateCompositeSourceRowIds": quality["duplicateCompositeSourceRowIds"],
            "note": row["note"],
            "referenceMonth": row["referenceMonth"],
            "marketStatus": market_status,
            "marketSource": legacy.get("marketSource") if legacy else None,
            "marketSymbol": legacy.get("marketSymbol") if legacy else None,
            "dataScopeStatus": "curated_history_validated" if legacy else "not_assessed",
            "marketStatusReason": None if legacy else "full_dataset_history_not_assessed",
            "screenTag": "波动大于5%" if curated_id is not None else "全部交割单",
            "relationship": relationship,
            "curatedRelationship": legacy.get("relationship") if legacy else None,
        }
        trades.append(trade)

    quality_counts = Counter(flag for trade in trades for flag in trade["qualityFlags"])
    scope_counts = Counter(trade["dataScopeStatus"] for trade in trades)
    market_counts = Counter(trade["marketStatus"] for trade in trades)
    dataset_manifest = {
        "schemaVersion": "trades-all-v1",
        "tradeCount": len(trades),
        "curated5PctCount": sum(trade["curated5PctId"] is not None for trade in trades),
        "canonicalKeyRule": "full:<sourceRowId>",
        "orderingRule": "parseable entryTime ascending, then sourceRowId; invalid entryTime last",
        "duplicatePolicy": "preserve every source row",
        "relationshipScope": "all 4,808 trades in chronological order",
        "marketDataScope": "only mapped curated records inherit prior validation; all other records are not_assessed",
        "qualityFlagCounts": dict(sorted(quality_counts.items())),
        "dataScopeCounts": dict(sorted(scope_counts.items())),
        "marketStatusCounts": dict(sorted(market_counts.items())),
        "relationshipChainCount": len(chains),
    }
    bundle = {
        "version": "trades-all-v1",
        "tradeCount": len(trades),
        "curated5PctCount": dataset_manifest["curated5PctCount"],
        "source": {
            "workbook": SOURCE.name,
            "workbookSha256": SOURCE_SHA256,
            "sheet": FULL_SHEET,
            "sourceRows": "3:4810",
        },
        "datasetManifest": dataset_manifest,
        "trades": trades,
    }
    write_json(OUT_PATH, bundle)
    manifest = {
        **dataset_manifest,
        "sourceWorkbookSha256": SOURCE_SHA256,
        "sourceSheet": FULL_SHEET,
        "curatedSheet": CURATED_SHEET,
        "curatedMappingPath": str(MAPPING_PATH.relative_to(ROOT)).replace("\\", "/"),
        "curatedMappingSha256": sha256(MAPPING_PATH),
        "bundlePath": str(OUT_PATH.relative_to(ROOT)).replace("\\", "/"),
        "bundleSha256": sha256(OUT_PATH),
        "invalidTimeSourceRowIds": [trade["sourceRowId"] for trade in trades if "invalid_entry_time" in trade["qualityFlags"] or "invalid_exit_time" in trade["qualityFlags"]],
        "relationshipChains": chains,
    }
    write_json(MANIFEST_PATH, manifest)
    report = {
        "status": "passed",
        "scope": "trade metadata import only; full-dataset market history availability is not assessed",
        "sourceWorkbookSha256": actual_hash,
        "fullTradeCount": len(trades),
        "curatedMappingCount": dataset_manifest["curated5PctCount"],
        "mappingAmbiguityCount": mapping_doc["ambiguityCount"],
        "invalidTimeSourceRowIds": manifest["invalidTimeSourceRowIds"],
        "qualityFlagCounts": dataset_manifest["qualityFlagCounts"],
        "dataScopeCounts": dataset_manifest["dataScopeCounts"],
        "marketStatusCounts": dataset_manifest["marketStatusCounts"],
        "relationshipChainCount": len(chains),
        "output": manifest["bundlePath"],
        "outputSha256": manifest["bundleSha256"],
    }
    write_json(REPORT_PATH, report)
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
