from __future__ import annotations

import copy
import json
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


sys.path.insert(0, str(Path(__file__).resolve().parent))
import full_history_contract as contract
import publish_assessed_trade_dataset as publisher


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


class PublishAssessedTradeDatasetTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.paths = replace(
            publisher.default_paths(self.root),
            plan=self.root / "validation" / "staging" / "fixture-stage" / "bound-bootstrap-plan.json",
        )
        self.authorization_path = (
            self.root / "validation" / "reports" / "post_publish_history_canonicalization.json"
        )
        self.derivation_path = (
            self.root / "validation" / "reports" / "history_derivation_lineage.json"
        )
        self.root.mkdir(exist_ok=True)
        for directory in (
            self.paths.source.parent,
            self.paths.index.parent,
            self.paths.plan.parent,
            self.paths.candidate.parent,
            self.paths.destination.parent,
            self.paths.report.parent,
        ):
            directory.mkdir(parents=True, exist_ok=True)
        self._write_valid_fixture()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    @staticmethod
    def relationship(row_id: int, status: str) -> dict:
        return {
            "trade_id": row_id,
            "canonical_key": f"full:{row_id}",
            "market_status": status,
            "candle_relationship": "available" if status == "available" else None,
        }

    def _write_valid_fixture(self) -> None:
        raw_trades = []
        assessed_trades = []
        for row_id in range(1, contract.EXPECTED_FULL_TRADE_COUNT + 1):
            curated_id = row_id if row_id <= publisher.EXPECTED_CURATED_COUNT else None
            raw = {
                "canonicalKey": f"full:{row_id}",
                "sourceRowId": row_id,
                "curated5PctId": curated_id,
                "pnlUsdt": row_id / 10,
                "marketStatus": "unavailable",
                "marketSource": None,
                "marketSymbol": None,
                "dataScopeStatus": "not_assessed",
                "marketStatusReason": "not yet assessed",
                "relationship": self.relationship(row_id, "unavailable"),
                "curatedRelationship": self.relationship(row_id, "unavailable") if curated_id is not None else None,
            }
            assessed = copy.deepcopy(raw)
            if row_id == 3513:
                raw.update({"exitTime": None, "rawExitTime": "2023-10-00 27:00"})
                assessed.update({
                    "exitTime": None,
                    "rawExitTime": "2023-10-00 27:00",
                    "dataScopeStatus": "full_history_unavailable",
                    "marketStatusReason": "invalid_exit_time_preserved_full_3513",
                })
            else:
                assessed.update({
                    "marketStatus": "available",
                    "marketSource": "fixture",
                    "marketSymbol": "AAAUSDT",
                    "dataScopeStatus": "full_history_validated",
                    "marketStatusReason": None,
                    "relationship": self.relationship(row_id, "available"),
                    "curatedRelationship": self.relationship(row_id, "available") if curated_id is not None else None,
                })
            raw_trades.append(raw)
            assessed_trades.append(assessed)
        raw = {
            "version": contract.TRADES_VERSION,
            "tradeCount": contract.EXPECTED_FULL_TRADE_COUNT,
            "curated5PctCount": publisher.EXPECTED_CURATED_COUNT,
            "source": {"workbook": "immutable.xlsx"},
            "datasetManifest": {
                "schemaVersion": contract.TRADES_VERSION,
                "tradeCount": contract.EXPECTED_FULL_TRADE_COUNT,
                "curated5PctCount": publisher.EXPECTED_CURATED_COUNT,
                "canonicalKeyRule": "full:<sourceRowId>",
                "marketDataScope": "not assessed",
                "dataScopeCounts": {"not_assessed": contract.EXPECTED_FULL_TRADE_COUNT},
                "marketStatusCounts": {"unavailable": contract.EXPECTED_FULL_TRADE_COUNT},
            },
            "trades": raw_trades,
        }
        write_json(self.paths.source, raw)
        source_sha = contract.sha256_file(self.paths.source)
        write_json(self.paths.index, {"version": "history-v1"})
        write_json(self.paths.plan, {
            "schemaVersion": contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": source_sha},
        })
        index_sha = contract.sha256_file(self.paths.index)
        plan_sha = contract.sha256_file(self.paths.plan)
        candidate = copy.deepcopy(raw)
        candidate["trades"] = assessed_trades
        mapping = [(row_id, f"full:{row_id}") for row_id in range(1, publisher.EXPECTED_CURATED_COUNT + 1)]
        event_count = contract.EXPECTED_FULL_TRADE_COUNT * 2 * len(contract.TIMEFRAMES)
        event_status_counts = {
            "exact": event_count - len(contract.TIMEFRAMES),
            "invalid_time_preserved": len(contract.TIMEFRAMES),
        }
        candidate["datasetManifest"].update({
            "marketDataScope": "fully assessed",
            "dataScopeCounts": {
                "full_history_unavailable": 1,
                "full_history_validated": contract.EXPECTED_FULL_TRADE_COUNT - 1,
            },
            "marketStatusCounts": {"available": contract.EXPECTED_FULL_TRADE_COUNT - 1, "unavailable": 1},
            "assessment": {
                "schemaVersion": contract.ASSESSMENT_VERSION,
                "sourceTradesSha256": source_sha,
                "indexSha256": index_sha,
                "bootstrapPlanSha256": plan_sha,
                "requiredTimeframes": list(contract.TIMEFRAMES),
                "requiredEventCount": event_count,
                "eventStatusCounts": event_status_counts,
                "preservedInvalidEvent": publisher.PRESERVED_INVALID_EVENT,
                "curatedMembershipCount": publisher.EXPECTED_CURATED_COUNT,
                "curatedMappingSha256": contract.json_sha256(mapping),
            },
        })
        write_json(self.paths.candidate, candidate)
        candidate_sha = contract.sha256_file(self.paths.candidate)
        manifest = {
            "schemaVersion": contract.ASSESSMENT_VERSION,
            "status": "complete",
            "inputs": {
                "sourceTradesSha256": source_sha,
                "indexSha256": index_sha,
                "bootstrapPlanSha256": plan_sha,
            },
            "outputJsonSha256": contract.json_sha256(candidate),
            "tradeCount": contract.EXPECTED_FULL_TRADE_COUNT,
            "allowedChangedTradePaths": list(publisher.ALLOWED_CHANGED_TRADE_PATHS),
            "eventStatusCounts": event_status_counts,
            "tradeMarketStatusCounts": {"available": contract.EXPECTED_FULL_TRADE_COUNT - 1, "unavailable": 1},
            "curatedRegression": {
                "membershipCount": publisher.EXPECTED_CURATED_COUNT,
                "mappingSha256": contract.json_sha256(mapping),
            },
            "output": str(self.paths.candidate.resolve()),
            "outputSha256": candidate_sha,
            "outputByteLength": self.paths.candidate.stat().st_size,
        }
        write_json(self.paths.manifest, manifest)
        self.expected = publisher.ExpectedHashes(
            source=source_sha,
            index=index_sha,
            plan=plan_sha,
            candidate=candidate_sha,
            manifest=contract.sha256_file(self.paths.manifest),
        )

    def publish(self, *, paths: publisher.PublishPaths | None = None, expected: publisher.ExpectedHashes | None = None) -> dict:
        selected_paths = paths or self.paths
        selected_expected = expected or self.expected
        authorized = SimpleNamespace(
            bound_plan_path=selected_paths.plan.resolve(),
            bound_plan_sha256=selected_expected.plan.lower(),
        )
        with mock.patch.object(
            publisher.formal_bound_plan,
            "authorize_from_report",
            return_value=authorized,
        ):
            return publisher.publish_assessed_trade_dataset(
                selected_paths,
                selected_expected,
                authorization_path=self.authorization_path,
                derivation_path=self.derivation_path,
            )

    def assert_failed_with(self, report: dict, marker: str) -> None:
        self.assertEqual(report["status"], "failed")
        self.assertFalse(report["published"])
        self.assertTrue(any(marker in error for error in report["errors"]), report["errors"])

    def test_valid_candidate_is_published_byte_identically_and_raw_is_unchanged(self) -> None:
        raw_before = self.paths.source.read_bytes()
        report = self.publish()
        self.assertEqual(report["status"], "passed", report["errors"])
        self.assertTrue(report["published"])
        self.assertEqual(self.paths.destination.read_bytes(), self.paths.candidate.read_bytes())
        self.assertEqual(self.paths.source.read_bytes(), raw_before)
        self.assertEqual(json.loads(self.paths.report.read_text(encoding="utf-8"))["published"], True)

    def test_sha_drift_and_manifest_chain_tampering_do_not_overwrite_existing_publication(self) -> None:
        self.paths.destination.write_bytes(b"preserve-me")
        self.paths.report.write_bytes(b"preserve-report")
        stale = publisher.ExpectedHashes(**{**self.expected.__dict__, "index": "0" * 64})
        self.assert_failed_with(self.publish(expected=stale), "stale index SHA-256")
        self.assertEqual(self.paths.destination.read_bytes(), b"preserve-me")
        self.assertEqual(self.paths.report.read_bytes(), b"preserve-report")

        manifest = json.loads(self.paths.manifest.read_text(encoding="utf-8"))
        manifest["inputs"]["indexSha256"] = "f" * 64
        write_json(self.paths.manifest, manifest)
        expected = publisher.ExpectedHashes(**{**self.expected.__dict__, "manifest": contract.sha256_file(self.paths.manifest)})
        self.assert_failed_with(self.publish(expected=expected), "input SHA chain is stale")
        self.assertEqual(self.paths.destination.read_bytes(), b"preserve-me")
        self.assertEqual(self.paths.report.read_bytes(), b"preserve-report")

    def test_not_assessed_and_financial_mutation_are_rejected_even_with_fresh_hashes(self) -> None:
        candidate = json.loads(self.paths.candidate.read_text(encoding="utf-8"))
        candidate["trades"][200]["dataScopeStatus"] = "not_assessed"
        write_json(self.paths.candidate, candidate)
        manifest = json.loads(self.paths.manifest.read_text(encoding="utf-8"))
        manifest["output"] = str(self.paths.candidate.resolve())
        manifest["outputSha256"] = contract.sha256_file(self.paths.candidate)
        manifest["outputByteLength"] = self.paths.candidate.stat().st_size
        manifest["outputJsonSha256"] = contract.json_sha256(candidate)
        write_json(self.paths.manifest, manifest)
        expected = publisher.ExpectedHashes(
            source=self.expected.source,
            index=self.expected.index,
            plan=self.expected.plan,
            candidate=contract.sha256_file(self.paths.candidate),
            manifest=contract.sha256_file(self.paths.manifest),
        )
        self.assert_failed_with(self.publish(expected=expected), "not_assessed")
        self.assertFalse(self.paths.destination.exists())

        self._write_valid_fixture()
        candidate = json.loads(self.paths.candidate.read_text(encoding="utf-8"))
        candidate["trades"][0]["pnlUsdt"] = 999999
        write_json(self.paths.candidate, candidate)
        manifest = json.loads(self.paths.manifest.read_text(encoding="utf-8"))
        manifest["outputSha256"] = contract.sha256_file(self.paths.candidate)
        manifest["outputByteLength"] = self.paths.candidate.stat().st_size
        manifest["outputJsonSha256"] = contract.json_sha256(candidate)
        write_json(self.paths.manifest, manifest)
        expected = publisher.ExpectedHashes(
            source=self.expected.source,
            index=self.expected.index,
            plan=self.expected.plan,
            candidate=contract.sha256_file(self.paths.candidate),
            manifest=contract.sha256_file(self.paths.manifest),
        )
        self.assert_failed_with(self.publish(expected=expected), "financial fields changed")

    def test_curated_mapping_tampering_is_rejected(self) -> None:
        candidate = json.loads(self.paths.candidate.read_text(encoding="utf-8"))
        candidate["trades"][0]["curated5PctId"] = None
        candidate["trades"][200]["curated5PctId"] = 1
        write_json(self.paths.candidate, candidate)
        manifest = json.loads(self.paths.manifest.read_text(encoding="utf-8"))
        manifest["outputSha256"] = contract.sha256_file(self.paths.candidate)
        manifest["outputByteLength"] = self.paths.candidate.stat().st_size
        manifest["outputJsonSha256"] = contract.json_sha256(candidate)
        write_json(self.paths.manifest, manifest)
        expected = publisher.ExpectedHashes(
            source=self.expected.source,
            index=self.expected.index,
            plan=self.expected.plan,
            candidate=contract.sha256_file(self.paths.candidate),
            manifest=contract.sha256_file(self.paths.manifest),
        )
        self.assert_failed_with(self.publish(expected=expected), "curated 150 membership/mapping")

    def test_second_replace_failure_rolls_back_both_existing_targets(self) -> None:
        self.paths.destination.write_bytes(b"old-publication")
        self.paths.report.write_bytes(b"old-report")
        real_replace = publisher.pair_transaction._replace
        failed = False

        def fail_report_publish(source: object, destination: object) -> None:
            nonlocal failed
            source_path = Path(source)
            destination_path = Path(destination)
            if (
                not failed
                and destination_path.resolve() == self.paths.destination.resolve()
                and source_path.name.endswith(".pair-new")
            ):
                failed = True
                raise OSError("simulated report replace failure")
            real_replace(source, destination)

        with mock.patch.object(publisher.pair_transaction, "_replace", side_effect=fail_report_publish):
            with self.assertRaisesRegex(OSError, "simulated report replace failure"):
                self.publish()
        self.assertEqual(self.paths.destination.read_bytes(), b"old-publication")
        self.assertEqual(self.paths.report.read_bytes(), b"old-report")
        self.assertFalse(self.paths.destination.with_name(f".{self.paths.destination.name}.publish-backup").exists())
        self.assertFalse(self.paths.report.with_name(f".{self.paths.report.name}.publish-backup").exists())

    def test_path_escape_symlink_and_invalid_expected_hash_are_rejected(self) -> None:
        escaped = publisher.PublishPaths(**{
            **self.paths.__dict__,
            "destination": self.root / "outside/trades-all.assessed.json",
        })
        (self.root / "outside").mkdir()
        self.assert_failed_with(self.publish(paths=escaped), "escapes")

        invalid = publisher.ExpectedHashes(**{**self.expected.__dict__, "candidate": "../candidate"})
        self.assert_failed_with(self.publish(expected=invalid), "must be exactly 64 hexadecimal")

        if hasattr(Path, "symlink_to"):
            real_candidate = self.paths.candidate.with_name("real-candidate.json")
            self.paths.candidate.replace(real_candidate)
            try:
                self.paths.candidate.symlink_to(real_candidate)
            except OSError:
                return
            self.assert_failed_with(self.publish(), "must not be a symlink")

    def test_arbitrary_staging_bound_plan_is_rejected_by_authorization_path(self) -> None:
        forged_plan = (
            self.root / "validation" / "staging" / "forged-stage" / "bound-bootstrap-plan.json"
        )
        forged_plan.parent.mkdir(parents=True)
        forged_plan.write_bytes(self.paths.plan.read_bytes())
        forged_paths = replace(self.paths, plan=forged_plan)
        authorized = SimpleNamespace(
            bound_plan_path=self.paths.plan.resolve(),
            bound_plan_sha256=self.expected.plan,
        )
        with mock.patch.object(
            publisher.formal_bound_plan,
            "authorize_from_report",
            return_value=authorized,
        ):
            report = publisher.publish_assessed_trade_dataset(
                forged_paths,
                self.expected,
                authorization_path=self.authorization_path,
                derivation_path=self.derivation_path,
            )
        self.assert_failed_with(report, "exact bound plan authorized")


if __name__ == "__main__":
    unittest.main()
