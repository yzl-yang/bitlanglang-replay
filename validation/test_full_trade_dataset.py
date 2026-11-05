from __future__ import annotations

import copy
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import import_full_trade_dataset as importer  # noqa: E402
import validate_full_trade_dataset as validator  # noqa: E402


def row(source_id: int, entry: str, exit_time: str, symbol: str = "AAA-USDT-SWAP", side: str = "多"):
    return {
        "sourceRowId": source_id,
        "sourceSheetRow": source_id + 2,
        "symbol": symbol,
        "side": side,
        "leverage": 5,
        "maxMarginUsd": 100,
        "entryPrice": 1,
        "exitPrice": 2,
        "leveragedReturn": 5,
        "pnlUsdt": 10,
        "turnoverUsd": 1000,
        "maxPositionQuantity": 10,
        "maxPositionValueUsd": 100,
        "feeUsd": -1,
        "entryTime": entry,
        "exitTime": exit_time,
        "rawEntryTime": entry,
        "rawExitTime": exit_time,
        "note": None,
        "referenceMonth": "2024/1",
    }


class ImporterUnitTests(unittest.TestCase):
    def test_excel_datetime_and_invalid_literal(self):
        self.assertEqual(importer.excel_datetime(1)[0], "1899-12-31 00:00:00")
        self.assertEqual(importer.excel_datetime("2024/01/02 03:04:05")[0], "2024-01-02 03:04:05")
        self.assertEqual(importer.excel_datetime("2023-10-00 27:00"), (None, "2023-10-00 27:00"))

    def test_time_different_contiguous_overlap_is_scale_in(self):
        rows = [
            row(1, "2024-01-01 10:00:00", "2024-01-01 12:00:00"),
            row(2, "2024-01-01 11:00:00", "2024-01-01 13:00:00"),
        ]
        relationships, chains = importer.build_relationships(rows)
        self.assertEqual(len(chains), 1)
        self.assertEqual(relationships[1]["entry_label"], "多①")
        self.assertEqual(relationships[2]["entry_label"], "多②")

    def test_non_overlap_or_interruption_breaks_chain(self):
        rows = [
            row(1, "2024-01-01 10:00:00", "2024-01-01 10:30:00"),
            row(2, "2024-01-01 11:00:00", "2024-01-01 12:00:00"),
            row(3, "2024-01-01 11:30:00", "2024-01-01 13:00:00", symbol="BBB-USDT-SWAP"),
            row(4, "2024-01-01 11:40:00", "2024-01-01 13:30:00"),
        ]
        relationships, chains = importer.build_relationships(rows)
        self.assertEqual(chains, [])
        self.assertTrue(all(item["relationship"] == "ordinary_neighbor" for item in relationships.values()))

    def test_mapping_preserves_exact_duplicate_rows_as_distinct(self):
        first = row(10, "2024-01-01 10:00:00", "2024-01-01 11:00:00")
        second = copy.deepcopy(first)
        second["sourceRowId"] = 11
        second["sourceSheetRow"] = 13
        curated = []
        for curated_id in (1, 2):
            item = {"curated5PctId": curated_id, "sourceSheetRow": curated_id + 2}
            for field in importer.CURATED_TO_FULL_FIELDS:
                item[field] = first[field]
            curated.append(item)
        mapping = importer.build_mapping(curated, [first, second])
        self.assertEqual([item["fullSourceRowId"] for item in mapping["mappings"]], [10, 11])
        self.assertEqual(mapping["ambiguityCount"], 2)

    def test_quality_marks_invalid_time_and_preserved_duplicates(self):
        first = row(1, "2024-01-01 10:00:00", "2024-01-01 11:00:00")
        second = copy.deepcopy(first)
        second["sourceRowId"] = 2
        second["sourceSheetRow"] = 4
        second["exitTime"] = None
        second["rawExitTime"] = "bad time"
        quality = importer.quality_metadata([first, second])
        self.assertIn("invalid_exit_time", quality[2]["qualityFlags"])
        self.assertNotIn("duplicate_composite_preserved", quality[1]["qualityFlags"])


class GeneratedDatasetIntegrationTest(unittest.TestCase):
    def test_generated_dataset_passes_independent_validation(self):
        report = validator.validate()
        self.assertEqual(report["status"], "passed", report["errors"])
        self.assertEqual(report["tradeCount"], 4808)
        self.assertEqual(report["curatedMappingCount"], 150)
        self.assertEqual(report["invalidTimeSourceRowIds"], [3513])


if __name__ == "__main__":
    unittest.main()
