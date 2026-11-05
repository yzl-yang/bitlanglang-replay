from __future__ import annotations

import copy
import hashlib
import json
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock


sys.path.insert(0, str(Path(__file__).resolve().parent))
import bootstrap_full_history as bootstrap  # noqa: E402
import formal_bound_plan as formal  # noqa: E402
import post_publish_history_canonicalizer as canonicalizer  # noqa: E402
import test_formal_v8_receipt_contract as v8_fixture  # noqa: E402


def _write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _binding(path: Path) -> dict[str, object]:
    return {
        "path": str(path.resolve()),
        "sha256": _sha(path),
        "bytes": path.stat().st_size,
    }


class ApiRepairV9PublishChainTests(unittest.TestCase):
    """End-to-end receipt/apply replay with coordinated v9 tamper probes."""

    def _authorized(self, root: Path) -> formal.AuthorizedBoundPlan:
        helper = v8_fixture.FormalV8ReceiptContractTests()
        legacy = helper._authorized(root)
        authorized = helper._copy_authorized(legacy)
        base = "V8X"
        start = helper.BASE
        following = start + 180
        stage = authorized.stage_root
        action = authorized.bound_plan["actions"][0]
        discovery_action = authorized.discovery_plan["actions"][0]
        staged_history = Path(action["stagedHistoryFile"])
        formal_history = root / "public" / "data" / "history" / base / "1m.json"

        reviewed_gap = copy.deepcopy(
            authorized.api_repair_context["reviewedGapsByBase"][base][0]
        )
        reviewed_gap["resolutionKind"] = "valid-empty"
        action["documentedSourceGaps"] = [copy.deepcopy(reviewed_gap)]

        override = {
            "overrideId": "6" * 64,
            "baseSymbol": base,
            "originalGapId": "7" * 64,
            "startMs": start * 1_000,
            "endExclusiveMs": (start + 60) * 1_000,
            "start": v8_fixture.iso(start),
            "end": v8_fixture.iso(start + 60),
            "minutes": 1,
            "replacementContractSource": "okx",
            "replacementAdapterSource": "okx",
            "replacementMarketSymbol": f"{base}-USDT-SWAP",
            "priceFactor": "1",
        }

        def segment(
            position: int,
            source: str,
            market_symbol: str,
            segment_start: int,
            segment_end: int,
            provenance: dict[str, object],
        ) -> dict[str, object]:
            core: dict[str, object] = {
                "effectiveSegmentIndex": position,
                "source": source,
                "adapterSource": source,
                "marketSymbol": market_symbol,
                "priceFactor": "1",
                "startMs": segment_start * 1_000,
                "endExclusiveMs": segment_end * 1_000,
                "start": v8_fixture.iso(segment_start),
                "end": v8_fixture.iso(segment_end),
                "provenance": provenance,
            }
            core["effectiveSegmentId"] = bootstrap.sha256_json(core)
            return core

        effective = [
            segment(
                0,
                "okx",
                f"{base}-USDT-SWAP",
                start,
                start + 60,
                {
                    "schemaVersion": "api-repair-source-segment-provenance-v1",
                    "kind": "reviewed-source-override",
                    "discoverySegmentIndex": 0,
                    "sourceOverrideId": override["overrideId"],
                    "sourceOverrideEvidenceSha256": "8" * 64,
                },
            ),
            segment(
                1,
                "binance",
                f"{base}USDT",
                start + 60,
                following + 60,
                {
                    "schemaVersion": "api-repair-source-segment-provenance-v1",
                    "kind": "discovery",
                    "discoverySegmentIndex": 0,
                },
            ),
        ]
        action["sourceSegments"] = copy.deepcopy(effective)
        action["frameTemplate"]["sourceSegments"] = copy.deepcopy(effective)

        contract_sha = bootstrap.sha256_json({"fixture": "v9-contract"})
        override_contract = {
            "schemaVersion": "v9-repair-source-override-contract-v1",
            "overrides": [copy.deepcopy(override)],
        }
        override_contract_sha = formal._canonical_json_sha256(override_contract)
        source_outer = {
            "schemaVersion": bootstrap.V9_SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA,
            "status": "verified",
            "reportSha256": "9" * 64,
            "report": {
                "overrideContract": override_contract,
                "overrideContractSha256": override_contract_sha,
            },
        }

        evidence_root = stage / "v9-publish-fixture"
        repair_plan_path = evidence_root / "repair-plan.json"
        authorization_path = evidence_root / "authorization.json"
        overlay_path = evidence_root / "resolution.json"
        source_path = evidence_root / "source-report.json"
        superseded_path = evidence_root / "superseded-v8-result.json"
        intent_path = evidence_root / "intent.json"
        manifest_path = evidence_root / "ledger.json"
        result_path = evidence_root / "result.json"
        _write_json(repair_plan_path, {"schemaVersion": bootstrap.V9_API_REPAIR_PLAN_SCHEMA})
        _write_json(
            authorization_path,
            {"schemaVersion": bootstrap.V9_API_REPAIR_AUTHORIZATION_SCHEMA},
        )
        _write_json(overlay_path, {"schemaVersion": bootstrap.V9_API_REPAIR_RESOLUTION_SCHEMA})
        _write_json(source_path, source_outer)
        _write_json(
            superseded_path,
            {
                "schemaVersion": bootstrap.V8_API_REPAIR_RESULT_SCHEMA,
                "status": "incomplete",
                "historyIndexStateCommitted": False,
            },
        )
        _write_json(intent_path, {"schemaVersion": bootstrap.V9_API_REPAIR_EXECUTION_INTENT_SCHEMA})
        _write_json(manifest_path, {"schemaVersion": bootstrap.V9_API_REPAIR_LEDGER_SCHEMA})

        overrides_by_base = {base: [copy.deepcopy(override)]}
        effective_by_base = {base: copy.deepcopy(effective)}
        override_summary = bootstrap._v9_override_summary(overrides_by_base)
        reviewed_summary = {
            "count": 1,
            "minutes": 2,
            "ids": [reviewed_gap["id"]],
            "sha256": formal._canonical_json_sha256([reviewed_gap]),
            "byKind": {"valid-empty": 1},
        }
        continuity_audit = {
            "remainingGaps": 1,
            "missingCandles": 2,
            "gapSamples": [{
                "after": v8_fixture.iso(start),
                "before": reviewed_gap["end"],
                "missingCandles": 2,
            }],
            "leading": None,
            "trailing": None,
        }
        result_frame = {
            "baseSymbol": base,
            "status": "complete",
            "requestedStart": action["frameTemplate"]["requestedStart"],
            "requestedEnd": action["frameTemplate"]["requestedEnd"],
            "historyFile": str(staged_history.resolve()),
            "historySha256": _sha(staged_history),
            "historyBytes": staged_history.stat().st_size,
            "count": 2,
            "start": v8_fixture.iso(start),
            "end": v8_fixture.iso(following),
            "sourceOverrideIds": [override["overrideId"]],
            "sourceOverrideMinutes": 1,
            "effectiveSourceSegments": copy.deepcopy(effective),
            "effectiveSourceSegmentsSha256": formal._canonical_json_sha256(effective),
            "jobIds": [],
            "successfulJobs": 0,
            "strictEmptyJobs": 0,
            "businessErrorJobs": 0,
            "returnedRows": 0,
            "residualGaps": [],
            "reviewedDocumentedGaps": [copy.deepcopy(reviewed_gap)],
            "continuityAudit": continuity_audit,
        }
        plan_binding = _binding(repair_plan_path)
        authorization_binding = _binding(authorization_path)
        overlay_binding = _binding(overlay_path)
        source_binding = _binding(source_path)
        superseded_binding = _binding(superseded_path)
        intent_binding = _binding(intent_path)
        manifest_binding = _binding(manifest_path)
        result = {
            "schemaVersion": bootstrap.V9_API_REPAIR_RESULT_SCHEMA,
            "generatedAt": v8_fixture.iso(start + 3_600),
            "status": "complete",
            "failure": None,
            "repairPlanPath": plan_binding["path"],
            "repairPlanSha256": plan_binding["sha256"],
            "repairPlanBytes": plan_binding["bytes"],
            "repairAuthorizationPath": authorization_binding["path"],
            "repairAuthorizationSha256": authorization_binding["sha256"],
            "repairAuthorizationBytes": authorization_binding["bytes"],
            "resolutionOverlayPath": overlay_binding["path"],
            "resolutionOverlaySha256": overlay_binding["sha256"],
            "resolutionOverlayBytes": overlay_binding["bytes"],
            "sourceOverrideEvidencePath": source_binding["path"],
            "sourceOverrideEvidenceSha256": source_binding["sha256"],
            "sourceOverrideEvidenceBytes": source_binding["bytes"],
            "businessUnavailableEvidencePath": None,
            "businessUnavailableEvidenceSha256": None,
            "businessUnavailableEvidenceBytes": None,
            "supersededV8ResultPath": superseded_binding["path"],
            "supersededV8ResultSha256": superseded_binding["sha256"],
            "supersededV8ResultBytes": superseded_binding["bytes"],
            "contractSha256": contract_sha,
            "executionId": "a" * 64,
            "executionIntentPath": intent_binding["path"],
            "executionIntentSha256": intent_binding["sha256"],
            "executionIntentBytes": intent_binding["bytes"],
            "ledgerManifestPath": manifest_binding["path"],
            "ledgerManifestSha256": manifest_binding["sha256"],
            "ledgerManifestBytes": manifest_binding["bytes"],
            "requestJobs": 0,
            "networkEligibleJobs": 0,
            "evidencePresentJobs": 0,
            "cachedJobs": 0,
            "successfulJobs": 0,
            "strictEmptyJobs": 0,
            "businessErrorJobs": 0,
            "failedJobs": 0,
            "notAttemptedJobs": 0,
            "physicalHttpAttemptsConsumed": 0,
            "physicalHttpAttemptUpperBound": 0,
            "returnedRows": 0,
            "jobReports": [],
            "residualGaps": [],
            "reviewedDocumentedGaps": [copy.deepcopy(reviewed_gap)],
            "reports": [copy.deepcopy(result_frame)],
            "historyIndexStateCommitted": True,
        }
        self.assertEqual(set(result), bootstrap._V9_API_REPAIR_RESULT_KEYS)
        _write_json(result_path, result)
        result_binding = _binding(result_path)

        evidence_values = {
            "schemaVersion": bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_SCHEMA,
            "repairPlanPath": plan_binding["path"],
            "repairPlanSha256": plan_binding["sha256"],
            "repairPlanBytes": plan_binding["bytes"],
            "repairAuthorizationPath": authorization_binding["path"],
            "repairAuthorizationSha256": authorization_binding["sha256"],
            "repairAuthorizationBytes": authorization_binding["bytes"],
            "apiReportPath": result_binding["path"],
            "apiReportSha256": result_binding["sha256"],
            "apiReportBytes": result_binding["bytes"],
            "resolutionOverlayPath": overlay_binding["path"],
            "resolutionOverlaySha256": overlay_binding["sha256"],
            "resolutionOverlayBytes": overlay_binding["bytes"],
            "sourceOverrideEvidencePath": source_binding["path"],
            "sourceOverrideEvidenceSha256": source_binding["sha256"],
            "sourceOverrideEvidenceBytes": source_binding["bytes"],
            "businessUnavailableEvidencePath": None,
            "businessUnavailableEvidenceSha256": None,
            "businessUnavailableEvidenceBytes": None,
            "supersededV8ResultPath": superseded_binding["path"],
            "supersededV8ResultSha256": superseded_binding["sha256"],
            "supersededV8ResultBytes": superseded_binding["bytes"],
            "contractSha256": contract_sha,
            "sourceOverrideContractSha256": override_contract_sha,
            "businessUnavailableContractSha256": None,
        }
        evidence = {
            key: copy.deepcopy(evidence_values[key])
            for key in bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        }
        authorized.bound_plan["apiRepairV9Evidence"] = copy.deepcopy(evidence)

        context = {
            "schemaVersion": bootstrap.V9_API_GAP_PUBLISH_SCHEMA,
            "publishEvidence": copy.deepcopy(evidence),
            "reviewedGapsByBase": {base: [copy.deepcopy(reviewed_gap)]},
            "sourceOverridesByBase": overrides_by_base,
            "effectiveSourceSegmentsByBase": effective_by_base,
            "frameReportsByBase": {base: copy.deepcopy(result_frame)},
            "contractGraph": {
                "contractSha256": contract_sha,
                "overrideSummary": copy.deepcopy(override_summary),
                "businessUnavailablePoliciesByGapId": {},
            },
            "resolutionGraph": {"reviewedSummary": copy.deepcopy(reviewed_summary)},
            "overrideSummary": copy.deepcopy(override_summary),
            "reviewedSummary": copy.deepcopy(reviewed_summary),
        }

        _write_json(authorized.bound_plan_path, authorized.bound_plan)
        bound_sha = _sha(authorized.bound_plan_path)
        bound_bytes = authorized.bound_plan_path.stat().st_size
        gap_hash = canonicalizer._json_sha([reviewed_gap])
        extra = bootstrap._v9_frame_override_projection(context, base)
        frame = authorized.index["symbols"][base]["timeframes"]["1m"]
        frame["sourceSegments"] = copy.deepcopy(effective)
        frame["bootstrapApply"].update({
            "planSha256": bound_sha,
            "documentedGapContractSha256": gap_hash,
            "apiRepairEvidence": copy.deepcopy(evidence),
            **copy.deepcopy(extra),
        })
        frame["coverageAudit"].update({
            "documentedSourceGaps": [copy.deepcopy(reviewed_gap)],
            "documentedGapContractSha256": gap_hash,
            "apiRepairEvidence": copy.deepcopy(evidence),
            **copy.deepcopy(extra),
        })

        old_commit = authorized.apply_report["publishCommit"]
        plan_permission = {
            "path": str(authorized.bound_plan_path),
            "sha256": bound_sha,
            "bytes": bound_bytes,
        }
        permission_seed = {
            "schemaVersion": formal.BOOTSTRAP_PERMISSION_SCHEMA,
            "plan": copy.deepcopy(plan_permission),
            "formalIndexBefore": copy.deepcopy(old_commit["formalIndexBefore"]),
            "reportPath": str(authorized.apply_report_path),
            "historyDestinations": [str(formal_history.resolve())],
            "apiRepairContractSha256": contract_sha,
        }
        transaction_id = formal._canonical_json_sha256(permission_seed)
        frame["bootstrapApply"]["transactionId"] = transaction_id
        frame["coverageAudit"]["bootstrapPublishTransactionId"] = transaction_id
        _write_json(authorized.index_path, authorized.index)
        publish_commit = copy.deepcopy(old_commit)
        publish_commit.update({
            "transactionId": transaction_id,
            "plan": plan_permission,
            "formalIndexAfter": {
                "path": str(authorized.index_path),
                "sha256": _sha(authorized.index_path),
                "bytes": authorized.index_path.stat().st_size,
            },
            "apiRepairContractSha256": contract_sha,
        })

        apply_frame = authorized.apply_report["reports"][0]
        apply_frame.update({
            "documentedGapContractSha256": gap_hash,
            "apiRepairEvidence": copy.deepcopy(evidence),
            **copy.deepcopy(extra),
        })
        authorized.apply_report.update({
            "planSha256": bound_sha,
            "apiRepairEvidence": copy.deepcopy(evidence),
            "publishCommit": publish_commit,
        })
        _write_json(authorized.apply_report_path, authorized.apply_report)
        return replace(
            authorized,
            index=copy.deepcopy(authorized.index),
            apply_report=copy.deepcopy(authorized.apply_report),
            bound_plan=copy.deepcopy(authorized.bound_plan),
            discovery_plan=copy.deepcopy(authorized.discovery_plan),
            bound_plan_sha256=bound_sha,
            index_sha256=_sha(authorized.index_path),
            apply_report_sha256=_sha(authorized.apply_report_path),
            api_repair_context=context,
        )

    @staticmethod
    def _copy(value: formal.AuthorizedBoundPlan) -> formal.AuthorizedBoundPlan:
        return replace(
            value,
            index=copy.deepcopy(value.index),
            apply_report=copy.deepcopy(value.apply_report),
            bound_plan=copy.deepcopy(value.bound_plan),
            discovery_plan=copy.deepcopy(value.discovery_plan),
            api_repair_context=copy.deepcopy(value.api_repair_context),
        )

    @staticmethod
    def _replayed_context(
        value: formal.AuthorizedBoundPlan,
        stable_artifacts: tuple[bootstrap.StableFileBinding, ...] = (),
    ) -> dict[str, object]:
        replayed = copy.deepcopy(value.api_repair_context)
        replayed["stageRoot"] = str(value.stage_root)
        replayed["_stableArtifacts"] = stable_artifacts
        return replayed

    def test_v9_formal_receipt_and_post_publish_canonicalizer_replay(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            authorized = self._authorized(Path(temporary))
            with mock.patch.object(
                bootstrap,
                "validate_v9_api_repair_evidence",
                return_value=self._replayed_context(authorized),
            ):
                receipt = formal.api_repair_receipt_payload(authorized)
                self.assertEqual(
                    receipt["schemaVersion"], formal.V9_API_REPAIR_RECEIPT_SCHEMA
                )
                self.assertEqual(receipt["sourceOverrideCount"], 1)
                self.assertEqual(receipt["sourceOverrideMinutes"], 1)
                _index, report = canonicalizer.build_canonical_index(authorized)
                self.assertEqual(report["apiRepair"], receipt)

    def test_coordinated_override_and_result_frame_tampering_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            authorized = self._authorized(Path(temporary))

            forged = self._copy(authorized)
            forged.api_repair_context["sourceOverridesByBase"]["V8X"][0]["minutes"] = 2
            forged.api_repair_context["overrideSummary"] = bootstrap._v9_override_summary(
                forged.api_repair_context["sourceOverridesByBase"]
            )
            forged.api_repair_context["contractGraph"]["overrideSummary"] = copy.deepcopy(
                forged.api_repair_context["overrideSummary"]
            )
            with mock.patch.object(
                bootstrap,
                "validate_v9_api_repair_evidence",
                return_value=self._replayed_context(forged),
            ):
                with self.assertRaises(formal.BoundPlanAuthorizationError):
                    formal.api_repair_receipt_payload(forged)

    def test_bound_override_segments_must_exactly_recover_discovery(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            authorized = self._authorized(Path(temporary))
            context = authorized.api_repair_context
            bootstrap._validate_v9_bound_plan_delta(
                authorized.bound_plan,
                authorized.discovery_plan,
                context,
            )

            forged = copy.deepcopy(authorized.bound_plan)
            forged_segment = forged["actions"][0]["sourceSegments"][1]
            forged_segment["start"] = v8_fixture.iso(
                v8_fixture.FormalV8ReceiptContractTests.BASE + 120
            )
            forged["actions"][0]["frameTemplate"]["sourceSegments"] = copy.deepcopy(
                forged["actions"][0]["sourceSegments"]
            )
            forged_context = copy.deepcopy(context)
            forged_context["effectiveSourceSegmentsByBase"]["V8X"] = copy.deepcopy(
                forged["actions"][0]["sourceSegments"]
            )
            with self.assertRaises(ValueError):
                bootstrap._validate_v9_bound_plan_delta(
                    forged,
                    authorized.discovery_plan,
                    forged_context,
                )

            forged = self._copy(authorized)
            del forged.api_repair_context["frameReportsByBase"]["V8X"][
                "effectiveSourceSegmentsSha256"
            ]
            with mock.patch.object(
                bootstrap,
                "validate_v9_api_repair_evidence",
                return_value=self._replayed_context(forged),
            ):
                with self.assertRaises(formal.BoundPlanAuthorizationError):
                    formal.api_repair_receipt_payload(forged)

    def test_every_published_override_projection_field_is_required(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            authorized = self._authorized(Path(temporary))
            fields = (
                "sourceOverrideIds", "sourceOverrideCount", "sourceOverrideMinutes",
                "sourceOverridesSha256", "effectiveSourceSegmentsSha256",
            )
            for location in ("coverageAudit", "bootstrapApply", "applyReportFrame"):
                for field in fields:
                    forged = self._copy(authorized)
                    frame = forged.index["symbols"]["V8X"]["timeframes"]["1m"]
                    target = (
                        forged.apply_report["reports"][0]
                        if location == "applyReportFrame"
                        else frame[location]
                    )
                    del target[field]
                    with self.subTest(location=location, field=field):
                        with mock.patch.object(
                            bootstrap,
                            "validate_v9_api_repair_evidence",
                            return_value=self._replayed_context(forged),
                        ):
                            with self.assertRaises(canonicalizer.CanonicalizationError):
                                canonicalizer.build_canonical_index(forged)

    def test_receipt_rejects_nested_artifact_changed_after_full_replay(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            authorized = self._authorized(root)
            nested = root / "nested-response.raw"
            nested.write_bytes(b'{"code":"0","data":[]}')
            binding = bootstrap._stable_hash_file(
                nested,
                root,
                "v9 nested response fixture",
            )

            def replay_then_mutate(_plan: dict[str, object]) -> dict[str, object]:
                replayed = self._replayed_context(authorized, (binding,))
                nested.write_bytes(b'{"code":"51000","data":[]}')
                return replayed

            with mock.patch.object(
                bootstrap,
                "validate_v9_api_repair_evidence",
                side_effect=replay_then_mutate,
            ):
                with self.assertRaises(formal.BoundPlanAuthorizationError):
                    formal.api_repair_receipt_payload(authorized)


if __name__ == "__main__":
    unittest.main()
