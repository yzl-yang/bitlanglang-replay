from __future__ import annotations

import copy
import hashlib
import json
import sys
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock


sys.path.insert(0, str(Path(__file__).resolve().parent))
import formal_bound_plan as authorization  # noqa: E402
import post_publish_history_canonicalizer as canonicalizer  # noqa: E402
import test_api_repair_v8_contract_graph as graph_tests  # noqa: E402
import test_post_publish_history_canonicalizer as legacy_tests  # noqa: E402
from validation import bootstrap_full_history as bootstrap_publish  # noqa: E402
from validation import test_bootstrap_v8_api_gap_contract as bootstrap_e2e_tests  # noqa: E402


def iso(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def json_bytes(value: object, *, pretty: bool = False) -> bytes:
    if pretty:
        return (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def write_json(path: Path, value: object, *, pretty: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(json_bytes(value, pretty=pretty))


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class FormalV8ReceiptContractTests(unittest.TestCase):
    BASE = 1_735_689_600

    def _authorized(self, root: Path) -> authorization.AuthorizedBoundPlan:
        base = "V8X"
        start = self.BASE
        following = start + 180
        gap = {
            "id": "api-empty-0123456789abcdef0123",
            "baseSymbol": base,
            "source": "binance",
            "marketSymbol": f"{base}USDT",
            "timeframe": "1m",
            "start": iso(start + 60),
            "end": iso(following),
            "reason": "reviewed valid-empty fixture",
            "boundaryDerivation": "reviewed-exact-valid-empty-api-jobs",
            "originalGapId": "1" * 64,
            "sourcePieceId": "2" * 64,
            "resolutionOverlaySha256": "3" * 64,
            "resolutionEvidenceSha256": "4" * 64,
            "emptyJobIds": ["5" * 64],
            "cacheEvidence": [],
        }
        rows = [
            {"time": start, "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0},
            {"time": following, "open": 1.5, "high": 2.5, "low": 1.0, "close": 2.0, "volume": 4.0},
        ]
        formal_history = root / "public" / "data" / "history" / base / "1m.json"
        staged_history = root / "validation" / "staging" / "v8-stage" / "public" / "data" / "history" / base / "1m.json"
        write_json(formal_history, rows)
        write_json(staged_history, rows)
        staged_sha = sha256(staged_history)

        segment = {
            "source": "binance",
            "marketSymbol": f"{base}USDT",
            "priceFactor": 1.0,
            "start": iso(start),
            "end": iso(following + 60),
        }
        template = {
            "file": f"/data/history/{base}/1m.json",
            "source": "binance",
            "marketSymbol": f"{base}USDT",
            "priceFactor": 1.0,
            "sourceSelection": "fixture",
            "sourceSegments": [copy.deepcopy(segment)],
            "documentedSourceGaps": [],
            "sourceSegmentationVersion": 2,
            "requestedStart": iso(start),
            "requestedEnd": iso(following),
            "bootstrapPlanSchema": authorization.PLAN_SCHEMA,
        }
        discovery_action = {
            "baseSymbol": base,
            "kind": "create_1m",
            "status": "ready",
            "selectedTailContract": {},
            "sourceSegments": [copy.deepcopy(segment)],
            "requiredEventMinutes": [],
            "documentedSourceGaps": [],
            "frameTemplate": copy.deepcopy(template),
            "stagedHistoryFile": None,
            "stagedHistorySha256": None,
        }
        bound_action = copy.deepcopy(discovery_action)
        bound_action["documentedSourceGaps"] = [copy.deepcopy(gap)]
        bound_action["stagedHistoryFile"] = str(staged_history.resolve())
        bound_action["stagedHistorySha256"] = staged_sha
        generated_at = iso(start + 3_600)
        inputs = {
            "indexSha256": "a" * 64,
            "historySnapshotAt": iso(following + 120),
            "historySnapshotEndpoint": iso(following + 60),
        }
        discovery = {
            "schemaVersion": authorization.PLAN_SCHEMA,
            "generatedAt": generated_at,
            "inputs": copy.deepcopy(inputs),
            "scope": {"allWorkbookBases": 1, "targetBaseCount": 1},
            "actions": [discovery_action],
        }
        bound = copy.deepcopy(discovery)
        bound["actions"] = [bound_action]

        publish_evidence = {
            "schemaVersion": "full-history-api-gap-publish-v8",
            "repairPlanPath": str((root / "validation" / "staging" / "v8-stage" / "api-repair-plan.json").resolve()),
            "repairPlanSha256": "b" * 64,
            "repairAuthorizationPath": str((root / "validation" / "staging" / "v8-stage" / "api-repair-authorization.json").resolve()),
            "repairAuthorizationSha256": "c" * 64,
            "apiReportPath": str((root / "validation" / "staging" / "v8-stage" / "api-repair-result.json").resolve()),
            "apiReportSha256": "d" * 64,
            "resolutionOverlayPath": str((root / "validation" / "staging" / "v8-stage" / "api-repair-resolution.json").resolve()),
            "resolutionOverlaySha256": "e" * 64,
            "contractSha256": "f" * 64,
        }
        context = {
            "publishEvidence": copy.deepcopy(publish_evidence),
            "reviewedGapsByBase": {base: [copy.deepcopy(gap)]},
            "frameReportsByBase": {base: {}},
            "contractGraph": {
                "contractSha256": publish_evidence["contractSha256"],
                "readyBases": [base],
            },
        }
        documented = [copy.deepcopy(gap)]
        gap_hash = canonicalizer._json_sha(documented)
        reviewed_ids = [gap["id"]]
        coverage = {
            "remainingGaps": 1,
            "missingCandles": 2,
            "gapSamples": [{
                "after": iso(start),
                "before": gap["end"],
                "missingCandles": 2,
            }],
            "leading": None,
            "trailing": None,
            "status": "complete",
            "continuity": "documented-source-gaps",
            "documentedSourceGaps": documented,
            "documentedGapContractSha256": gap_hash,
            "reviewedApiGapIds": reviewed_ids,
            "apiRepairEvidence": copy.deepcopy(publish_evidence),
        }

        stage_root = root / "validation" / "staging" / "v8-stage"
        index_path = root / "public" / "data" / "history" / "index.json"
        apply_report_path = root / "validation" / "reports" / "full_history_bootstrap_apply.json"
        orchestration_path = stage_root / "orchestration-plan.json"
        state_path = stage_root / "orchestration-state.json"
        bound_path = stage_root / "bound-bootstrap-plan.json"
        discovery_path = root / "validation" / "reports" / "full_history_bootstrap_plan.json"
        for path in (orchestration_path, state_path):
            write_json(path, {})
        write_json(bound_path, bound)
        write_json(discovery_path, discovery)
        bound_sha = sha256(bound_path)
        plan_permission = {
            "path": str(bound_path.resolve()),
            "sha256": bound_sha,
            "bytes": bound_path.stat().st_size,
        }
        before_permission = {
            "path": str(index_path.resolve()),
            "sha256": inputs["indexSha256"],
            "bytes": 123,
        }
        permission_seed = {
            "schemaVersion": authorization.BOOTSTRAP_PERMISSION_SCHEMA,
            "plan": copy.deepcopy(plan_permission),
            "formalIndexBefore": copy.deepcopy(before_permission),
            "reportPath": str(apply_report_path.resolve()),
            "historyDestinations": [str(formal_history.resolve())],
            "apiRepairContractSha256": publish_evidence["contractSha256"],
        }
        transaction_id = authorization._canonical_json_sha256(permission_seed)
        coverage["bootstrapPublishTransactionId"] = transaction_id
        coverage["bootstrapPublishReceiptPath"] = str(apply_report_path.resolve())
        frame = copy.deepcopy(template)
        frame.update({
            "count": len(rows),
            "start": iso(start),
            "end": iso(following),
            "bootstrapApply": {
                "schemaVersion": authorization.APPLY_REPORT_SCHEMA,
                "planSha256": bound_sha,
                "transactionId": transaction_id,
                "publishReceiptPath": str(apply_report_path.resolve()),
                "stagedHistorySha256": staged_sha,
                "stagedHistoryByteLength": formal_history.stat().st_size,
                "validatedEventMinutes": 0,
                "continuity": "documented-source-gaps",
                "documentedGapContractSha256": gap_hash,
                "reviewedApiGapIds": reviewed_ids,
                "apiRepairEvidence": copy.deepcopy(publish_evidence),
                "snapshotFrozen": True,
            },
            "coverageAudit": coverage,
        })
        index = {
            "version": "history-v1",
            "generatedAt": generated_at,
            "timeframes": ["1m", "5m", "15m", "1h", "4h", "1d"],
            "symbolCount": 1,
            "frameCount": 1,
            "timeframeCounts": {"1m": 1, "5m": 0, "15m": 0, "1h": 0, "4h": 0, "1d": 0},
            "symbols": {
                base: {
                    "source": "binance",
                    "marketSymbol": f"{base}USDT",
                    "requestedStart": iso(start),
                    "requestedEnd": iso(following),
                    "timeframes": {"1m": frame},
                }
            },
        }
        write_json(index_path, index)
        frame_report = {
            "baseSymbol": base,
            "kind": "create_1m",
            "status": "prepared",
            "count": len(rows),
            "start": iso(start),
            "end": iso(following),
            "sha256": staged_sha,
            "bytes": formal_history.stat().st_size,
            "validatedEventMinutes": 0,
            "documentedGapContractSha256": gap_hash,
            "reviewedApiGapIds": reviewed_ids,
            "apiRepairEvidence": copy.deepcopy(publish_evidence),
        }
        context["frameReportsByBase"][base] = {
            "status": "complete",
            "count": len(rows),
            "start": iso(start),
            "end": iso(following),
            "sha256": staged_sha,
            "bytes": formal_history.stat().st_size,
            "reviewedDocumentedGaps": [copy.deepcopy(gap)],
            "residualGaps": [],
        }
        publish_commit = {
            "schemaVersion": authorization.BOOTSTRAP_PUBLISH_RECEIPT_SCHEMA,
            "status": "committed",
            "transactionId": transaction_id,
            "plan": copy.deepcopy(plan_permission),
            "formalIndexBefore": copy.deepcopy(before_permission),
            "formalIndexAfter": {
                "path": str(index_path.resolve()),
                "sha256": sha256(index_path),
                "bytes": index_path.stat().st_size,
            },
            "reportPath": str(apply_report_path.resolve()),
            "publishedHistoryFiles": [{
                "baseSymbol": base,
                "path": str(formal_history.resolve()),
                "sha256": staged_sha,
                "bytes": formal_history.stat().st_size,
            }],
            "apiRepairContractSha256": publish_evidence["contractSha256"],
            "adoption": {
                "authority": "same-transaction-formal-index-history-and-report",
                "requiredStateTransition": "api-repaired-to-formal-published-adopted",
                "replayRule": "reopen-receipt-and-all-published-paths-by-sha256-and-bytes",
            },
        }
        apply_report = {
            "schemaVersion": authorization.APPLY_REPORT_SCHEMA,
            "generatedAt": generated_at,
            "status": "complete",
            "planPath": str(bound_path.resolve()),
            "planSha256": bound_sha,
            "formalIndexInputSha256": inputs["indexSha256"],
            "historySnapshotAt": inputs["historySnapshotAt"],
            "historySnapshotEndpoint": inputs["historySnapshotEndpoint"],
            "appliedFrames": 1,
            "apiRepairEvidence": copy.deepcopy(publish_evidence),
            "publishCommit": publish_commit,
            "reports": [frame_report],
        }
        write_json(apply_report_path, apply_report)
        return authorization.AuthorizedBoundPlan(
            root=root.resolve(),
            index_path=index_path.resolve(),
            apply_report_path=apply_report_path.resolve(),
            orchestration_path=orchestration_path.resolve(),
            state_path=state_path.resolve(),
            bound_plan_path=bound_path.resolve(),
            discovery_plan_path=discovery_path.resolve(),
            index=index,
            apply_report=apply_report,
            orchestration={},
            state={},
            bound_plan=bound,
            discovery_plan=discovery,
            index_sha256=sha256(index_path),
            apply_report_sha256=sha256(apply_report_path),
            orchestration_sha256=sha256(orchestration_path),
            state_sha256=sha256(state_path),
            bound_plan_sha256=bound_sha,
            discovery_plan_sha256=sha256(discovery_path),
            toolchain_bundle_sha256="9" * 64,
            stage_root=stage_root.resolve(),
            api_repair_context=context,
        )

    @staticmethod
    def _copy_authorized(
        authorized: authorization.AuthorizedBoundPlan,
    ) -> authorization.AuthorizedBoundPlan:
        return replace(
            authorized,
            index=copy.deepcopy(authorized.index),
            apply_report=copy.deepcopy(authorized.apply_report),
            bound_plan=copy.deepcopy(authorized.bound_plan),
            discovery_plan=copy.deepcopy(authorized.discovery_plan),
            api_repair_context=copy.deepcopy(authorized.api_repair_context),
        )

    def test_every_v8_apply_and_frame_field_is_required(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            authorized = self._authorized(Path(temporary))
            _index, report = canonicalizer.build_canonical_index(authorized)
            self.assertEqual(report["apiRepair"], authorization.api_repair_receipt_payload(authorized))

            def frame(value: authorization.AuthorizedBoundPlan) -> dict:
                return value.index["symbols"]["V8X"]["timeframes"]["1m"]

            locations = {
                "coverageAudit": lambda value: frame(value)["coverageAudit"],
                "bootstrapApply": lambda value: frame(value)["bootstrapApply"],
                "applyReportFrame": lambda value: value.apply_report["reports"][0],
            }
            for location_name, getter in locations.items():
                for field in tuple(getter(authorized)):
                    with self.subTest(location=location_name, field=field):
                        forged = self._copy_authorized(authorized)
                        del getter(forged)[field]
                        with self.assertRaises(canonicalizer.CanonicalizationError):
                            canonicalizer.build_canonical_index(forged)

            for field in tuple(authorized.apply_report):
                with self.subTest(location="applyReportTop", field=field):
                    forged = self._copy_authorized(authorized)
                    del forged.apply_report[field]
                    with self.assertRaises(canonicalizer.CanonicalizationError):
                        canonicalizer.build_canonical_index(forged)

            commit_locations = {
                "publishCommit": lambda value: value.apply_report["publishCommit"],
                "publishCommitPlan": lambda value: value.apply_report["publishCommit"]["plan"],
                "publishCommitIndexBefore": lambda value: value.apply_report["publishCommit"][
                    "formalIndexBefore"
                ],
                "publishCommitIndexAfter": lambda value: value.apply_report["publishCommit"][
                    "formalIndexAfter"
                ],
                "publishCommitHistory": lambda value: value.apply_report["publishCommit"][
                    "publishedHistoryFiles"
                ][0],
                "publishCommitAdoption": lambda value: value.apply_report["publishCommit"][
                    "adoption"
                ],
            }
            for location_name, getter in commit_locations.items():
                for field in tuple(getter(authorized)):
                    with self.subTest(location=location_name, field=field):
                        forged = self._copy_authorized(authorized)
                        del getter(forged)[field]
                        with self.assertRaises(canonicalizer.CanonicalizationError):
                            canonicalizer.build_canonical_index(forged)

            with self.subTest(location="publishCommit", field="recomputedTransactionId"):
                forged = self._copy_authorized(authorized)
                forged.apply_report["publishCommit"]["transactionId"] = "0" * 64
                with self.assertRaises(canonicalizer.CanonicalizationError):
                    canonicalizer.build_canonical_index(forged)

            with self.subTest(location="initialCanonicalize", field="committedIndexSha256"):
                forged = replace(authorized, index_sha256="0" * 64)
                with self.assertRaises(canonicalizer.CanonicalizationError):
                    canonicalizer.build_canonical_index(forged)

            evidence_locations = {
                "coverageEvidence": lambda value: frame(value)["coverageAudit"]["apiRepairEvidence"],
                "bootstrapEvidence": lambda value: frame(value)["bootstrapApply"]["apiRepairEvidence"],
                "applyTopEvidence": lambda value: value.apply_report["apiRepairEvidence"],
                "applyFrameEvidence": lambda value: value.apply_report["reports"][0]["apiRepairEvidence"],
            }
            for location_name, getter in evidence_locations.items():
                for field in authorization.API_REPAIR_PUBLISH_EVIDENCE_KEYS:
                    with self.subTest(location=location_name, evidenceField=field):
                        forged = self._copy_authorized(authorized)
                        del getter(forged)[field]
                        with self.assertRaises(canonicalizer.CanonicalizationError):
                            canonicalizer.build_canonical_index(forged)

    def test_formal_cross_bind_calls_the_real_shared_graph_validator(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            stage_root = Path(temporary).resolve()
            contract, discovery, orchestration = (
                graph_tests.ApiRepairV8ContractGraphTests().fixture()
            )
            discovery = copy.deepcopy(discovery)
            discovery_action = discovery["actions"][0]
            discovery_action["stagedHistoryFile"] = None
            discovery_action["stagedHistorySha256"] = None
            bound = copy.deepcopy(discovery)
            bound["actions"][0]["stagedHistoryFile"] = str(
                stage_root / "public" / "data" / "history" / "ABC" / "1m.json"
            )
            bound["actions"][0]["stagedHistorySha256"] = "a" * 64
            bound["apiRepairEvidence"] = {"fixture": True}
            contract_sha = authorization._canonical_json_sha256(contract)
            repair_plan = {
                "schemaVersion": "full-history-api-repair-plan-v8",
                "status": "review-required",
                "contractSha256": contract_sha,
                "contract": contract,
            }
            repair_plan_path = stage_root / "api-repair-plan.json"
            write_json(repair_plan_path, repair_plan)
            context = {
                "schemaVersion": "full-history-api-gap-publish-v8",
                "repairPlanPath": str(repair_plan_path),
                "repairPlanSha256": sha256(repair_plan_path),
                "repairAuthorizationPath": str(stage_root / "api-repair-authorization.json"),
                "repairAuthorizationSha256": "b" * 64,
                "apiReportPath": str(stage_root / "api-repair-result.json"),
                "apiReportSha256": "c" * 64,
                "resolutionOverlayPath": None,
                "resolutionOverlaySha256": None,
                "contractSha256": contract_sha,
                "stageRoot": str(stage_root),
                "reviewedGapsByBase": {},
                "frameReportsByBase": {"ABC": {}},
            }
            with mock.patch.object(
                authorization.bootstrap,
                "validate_v8_api_repair_evidence",
                return_value=context,
            ):
                formal_context = authorization._cross_bind_plans(
                    bound,
                    discovery,
                    orchestration_binding=orchestration,
                )
            self.assertIsNotNone(formal_context)
            assert formal_context is not None
            self.assertEqual(formal_context["contractGraph"]["contractSha256"], contract_sha)
            self.assertEqual(formal_context["contractGraph"]["counts"]["sourcePieces"], 2)

    def test_v8_receipt_replay_rejects_every_summary_and_evidence_change(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            authorized = self._authorized(root)
            receipt_path = authorization.authorization_report_path(root)
            receipt = {
                "schemaVersion": authorization.AUTHORIZATION_REPORT_SCHEMA,
                "status": "passed",
                "published": True,
                "authorization": canonicalizer._authorization_payload(authorized),
                "formalIndex": {
                    "path": str(authorized.index_path),
                    "inputSha256": authorized.apply_report["publishCommit"][
                        "formalIndexAfter"
                    ]["sha256"],
                    "inputByteLength": authorized.index_path.stat().st_size,
                    "outputSha256": authorized.index_sha256,
                    "outputByteLength": authorized.index_path.stat().st_size,
                },
                "apiRepair": authorization.api_repair_receipt_payload(authorized),
            }
            write_json(receipt_path, receipt, pretty=True)
            with mock.patch.object(authorization, "authorize_bound_plan", return_value=authorized):
                replayed = authorization.authorize_from_report(
                    receipt_path, root=root, index_path=authorized.index_path
                )
            self.assertIsNotNone(replayed.api_repair_context)

            block = receipt["apiRepair"]
            assert isinstance(block, dict)
            for field in tuple(block):
                with self.subTest(receiptField=field):
                    forged = copy.deepcopy(receipt)
                    del forged["apiRepair"][field]
                    write_json(receipt_path, forged, pretty=True)
                    with mock.patch.object(authorization, "authorize_bound_plan", return_value=authorized):
                        with self.assertRaises(authorization.BoundPlanAuthorizationError):
                            authorization.authorize_from_report(
                                receipt_path, root=root, index_path=authorized.index_path
                            )
            for field in authorization.API_REPAIR_PUBLISH_EVIDENCE_KEYS:
                with self.subTest(receiptEvidenceField=field):
                    forged = copy.deepcopy(receipt)
                    del forged["apiRepair"]["evidence"][field]
                    write_json(receipt_path, forged, pretty=True)
                    with mock.patch.object(authorization, "authorize_bound_plan", return_value=authorized):
                        with self.assertRaises(authorization.BoundPlanAuthorizationError):
                            authorization.authorize_from_report(
                                receipt_path, root=root, index_path=authorized.index_path
                            )

            mutations = {
                "documentedGapCount": lambda value: value.__setitem__(
                    "documentedGapCount", value["documentedGapCount"] + 1
                ),
                "documentedGapMinutes": lambda value: value.__setitem__(
                    "documentedGapMinutes", value["documentedGapMinutes"] + 1
                ),
                "reviewedGapCount": lambda value: value.__setitem__(
                    "reviewedGapCount", value["reviewedGapCount"] + 1
                ),
                "reviewedGapMinutes": lambda value: value.__setitem__(
                    "reviewedGapMinutes", value["reviewedGapMinutes"] + 1
                ),
                "contractSha256": lambda value: value.__setitem__("contractSha256", "0" * 64),
                "documentedGapContractSha256ByBase": lambda value: value[
                    "documentedGapContractSha256ByBase"
                ].__setitem__("V8X", "0" * 64),
                "reviewedGapIdsByBase": lambda value: value["reviewedGapIdsByBase"][
                    "V8X"
                ].append("forged-reviewed-id"),
                "evidence": lambda value: value["evidence"].__setitem__(
                    "contractSha256", "0" * 64
                ),
            }
            for label, mutate in mutations.items():
                with self.subTest(rehashedReceiptMutation=label):
                    forged = copy.deepcopy(receipt)
                    mutate(forged["apiRepair"])
                    write_json(receipt_path, forged, pretty=True)
                    with mock.patch.object(authorization, "authorize_bound_plan", return_value=authorized):
                        with self.assertRaises(authorization.BoundPlanAuthorizationError):
                            authorization.authorize_from_report(
                                receipt_path, root=root, index_path=authorized.index_path
                            )

            formal_index_mutations = {
                "inputSha256": lambda value: value.__setitem__("inputSha256", "0" * 64),
                "inputByteLength": lambda value: value.__setitem__(
                    "inputByteLength", value["inputByteLength"] + 1
                ),
            }
            for label, mutate in formal_index_mutations.items():
                with self.subTest(canonicalReceiptFormalIndexMutation=label):
                    forged = copy.deepcopy(receipt)
                    mutate(forged["formalIndex"])
                    write_json(receipt_path, forged, pretty=True)
                    with mock.patch.object(
                        authorization, "authorize_bound_plan", return_value=authorized
                    ):
                        with self.assertRaises(authorization.BoundPlanAuthorizationError):
                            authorization.authorize_from_report(
                                receipt_path, root=root, index_path=authorized.index_path
                            )

    def test_real_bootstrap_publish_authorize_canonicalize_and_replay(self) -> None:
        helper = bootstrap_e2e_tests.BootstrapV8ApiGapContractTests()
        helper.setUp()
        try:
            helper.discovery_plan_path = (
                helper.root / "validation/reports/full_history_bootstrap_plan.json"
            )
            helper.apply_report = (
                helper.root / "validation/reports/full_history_bootstrap_apply.json"
            )
            initial_index = json.loads(helper.index.read_text(encoding="utf-8"))
            initial_index["version"] = "history-v1"
            write_json(helper.index, initial_index)
            original_index_sha = sha256(helper.index)
            toolchain = legacy_tests.PostPublishCanonicalizerTests()._toolchain(
                helper.root
            )

            original_discovery = helper._discovery_plan
            original_fixture_write = bootstrap_e2e_tests.write_json

            def discovery_with_scope(**kwargs: object) -> dict[str, object]:
                plan = original_discovery(**kwargs)
                plan["scope"] = {"allWorkbookBases": 1, "targetBaseCount": 1}
                return plan

            def write_fixture(path: Path, value: object) -> None:
                if Path(path).name == "orchestration-plan.json":
                    assert isinstance(value, dict)
                    value["formalHistory"] = {
                        "indexPath": str(helper.index.resolve()),
                        "indexSha256": original_index_sha,
                        "mutationAllowed": False,
                    }
                    value["toolchain"] = copy.deepcopy(toolchain)
                original_fixture_write(path, value)

            with mock.patch.object(
                helper, "_discovery_plan", side_effect=discovery_with_scope
            ), mock.patch.object(
                bootstrap_e2e_tests, "write_json", side_effect=write_fixture
            ):
                bound_path = helper.build_fixture()

            orchestration_path = helper.stage / "orchestration-plan.json"
            state_path = helper.stage / "orchestration-state.json"
            receipt_path = authorization.authorization_report_path(helper.root)
            with helper.patched_apply(), mock.patch.multiple(
                authorization.bootstrap,
                ROOT=helper.root,
                TRADES_PATH=helper.trades,
                INDEX_PATH=helper.index,
                JOURNAL_PATH=helper.journal,
            ), mock.patch.object(
                authorization.bootstrap.market, "CACHE", helper.cache_root
            ):
                applied = bootstrap_publish.apply_plan(
                    bound_path, helper.apply_report
                )
                self.assertEqual(applied["status"], "complete")
                self.assertEqual(applied["publishCommit"]["status"], "committed")

                state = {
                    "schemaVersion": authorization.STATE_SCHEMA,
                    "phase": "formal-published",
                    "orchestrationPath": str(orchestration_path.resolve()),
                    "orchestrationSha256": sha256(orchestration_path),
                    "toolchainBundleSha256": toolchain["bundleSha256"],
                    "bootstrapPlanSha256": sha256(helper.discovery_plan_path),
                    "formalIndexSha256": original_index_sha,
                    "boundPlanPath": str(bound_path.resolve()),
                    "boundPlanSha256": sha256(bound_path),
                    "formalApplyReportPath": str(helper.apply_report.resolve()),
                    "formalApplyReportSha256": sha256(helper.apply_report),
                    "formalApplyReportBytes": helper.apply_report.stat().st_size,
                }
                write_json(state_path, state)

                authorized = authorization.authorize_bound_plan(
                    root=helper.root,
                    index_path=helper.index,
                    apply_report_path=helper.apply_report,
                    orchestration_path=orchestration_path,
                    state_path=state_path,
                    bound_plan_path=bound_path,
                    verify_staged_files=True,
                )
                published = canonicalizer.canonicalize(
                    authorized,
                    apply=True,
                    report_path=receipt_path,
                )
                self.assertTrue(published["published"])
                self.assertEqual(
                    published["formalIndex"]["inputSha256"],
                    applied["publishCommit"]["formalIndexAfter"]["sha256"],
                )
                self.assertIn("apiRepair", published)

                replayed = authorization.authorize_from_report(
                    receipt_path,
                    root=helper.root,
                    index_path=helper.index,
                    verify_staged_files=True,
                )
                self.assertEqual(replayed.canonical_report_path, receipt_path.resolve())
                self.assertEqual(
                    replayed.canonical_index_input_sha256,
                    applied["publishCommit"]["formalIndexAfter"]["sha256"],
                )
        finally:
            helper.tearDown()

    def test_legacy_receipt_shape_has_no_api_repair_block(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            helper = legacy_tests.PostPublishCanonicalizerTests()
            fixture = helper.fixture(Path(temporary))
            authorized = fixture.authorize()
            _index, report = canonicalizer.build_canonical_index(authorized)
            self.assertNotIn("apiRepair", report)
            published = canonicalizer.canonicalize(
                authorized, apply=True, report_path=fixture.report
            )
            self.assertNotIn("apiRepair", published)
            forged = json.loads(fixture.report.read_text(encoding="utf-8"))
            forged["apiRepair"] = None
            write_json(fixture.report, forged, pretty=True)
            with self.assertRaisesRegex(
                authorization.BoundPlanAuthorizationError,
                "legacy post-publish receipt",
            ):
                authorization.authorize_from_report(
                    fixture.report, root=fixture.root, index_path=fixture.index
                )


if __name__ == "__main__":
    unittest.main()
