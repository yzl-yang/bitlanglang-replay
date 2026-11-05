from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import api_repair_v9_contract as graph  # noqa: E402
import orchestrate_full_history_stage as orch  # noqa: E402


class ApiRepairV9ExecutionTests(unittest.TestCase):
    def setUp(self) -> None:
        temp_root = ROOT / "validation" / "tmp"
        temp_root.mkdir(parents=True, exist_ok=True)
        self.workspace = Path(tempfile.mkdtemp(prefix="v9-execution-test-", dir=temp_root))
        self.directory = self.workspace / "validation" / "staging" / "v9-test-stage"
        self.directory.mkdir(parents=True)
        root_patch = mock.patch.object(orch, "ROOT", self.workspace)
        root_patch.start()
        self.addCleanup(root_patch.stop)
        self.addCleanup(lambda: shutil.rmtree(self.workspace, ignore_errors=True))

    def intent(self) -> dict:
        return {
            "executionId": "1" * 64,
            "repairPlanSha256": "2" * 64,
            "repairAuthorizationSha256": "3" * 64,
            "contractSha256": "4" * 64,
        }

    def okx_business_job(self, *, expected: bool = True) -> dict:
        return {
            "jobId": "a" * 64,
            "canonicalUrl": (
                "https://www.okx.com/api/v5/market/history-candles"
                "?instId=TON-USDT-SWAP&bar=1m&before=60000&after=-1&limit=300"
            ),
            "source": "okx",
            "priceFactor": "1",
            "start": 0,
            "endExclusive": 60_000,
            "networkEligible": True,
            "maximumAttempts": 1,
            "evidenceOnly": expected,
            "expectedBusinessError": (
                {
                    "venue": "okx",
                    "code": "51001",
                    "message": "Instrument ID does not exist",
                }
                if expected else None
            ),
            "evidenceStatus": "absent",
            "cacheStatus": "absent",
        }

    @staticmethod
    def error_body() -> bytes:
        return json.dumps(
            {
                "code": "51001",
                "msg": "Instrument ID does not exist",
                "data": [],
            },
            separators=(",", ":"),
        ).encode()

    def _authority_fixture(self, name: str):
        stage = self.workspace / "validation" / "staging" / name
        stage.mkdir(parents=True)
        orchestration = {"staging": {"root": str(stage)}}
        scope = {
            "unreviewedScopeSha256": "1" * 64,
            "sourceOverrideScopeSha256": "2" * 64,
            "businessProbeScopeSha256": "3" * 64,
        }
        job = {
            "jobId": "a" * 64,
            "canonicalUrl": "https://example.invalid/fixed-authority",
            "networkEligible": True,
            "maximumAttempts": 1,
            "cacheStatus": "absent",
            "evidenceStatus": "absent",
        }
        contract = {
            "scope": scope,
            "counts": {
                "apiRequestJobs": 1,
                "networkEligibleJobs": 1,
                "evidencePresentJobs": 0,
                "physicalHttpAttemptUpperBound": 1,
            },
            "jobs": [job],
            "sourcePieces": [{"sourcePieceId": "4" * 64}],
            "bindings": {
                "orchestration": {"fixture": "orchestration"},
                "state": {"fixture": "state"},
                "stageIndex": {"fixture": "index"},
                "archiveReport": {"fixture": "archive-report"},
                "archiveCacheLock": {"fixture": "archive-lock"},
                "histories": [],
            },
        }
        plan_path = stage / orch.V9_API_REPAIR_PLAN_NAME
        plan = {
            "schemaVersion": orch.V9_API_REPAIR_PLAN_SCHEMA,
            "generatedAt": "2026-08-15T00:00:00+00:00",
            "status": "review-required",
            "contractSha256": orch.sha256_json(contract),
            "contract": contract,
        }
        orch.write_json_atomic(plan_path, plan)
        job_policy = [{
            "jobId": job["jobId"],
            "networkEligible": True,
            "maximumAttempts": 1,
            "cacheStatus": "absent",
            "evidenceStatus": "absent",
        }]
        authorization_path = stage / orch.V9_API_REPAIR_AUTHORIZATION_NAME
        authorization = {
            "schemaVersion": orch.V9_API_REPAIR_AUTHORIZATION_SCHEMA,
            "generatedAt": "2026-08-15T00:01:00+00:00",
            "status": "approved",
            "reviewedBy": "authority-test-reviewer",
            "repairPlanPath": str(plan_path),
            "repairPlanSha256": orch.sha256_file(plan_path),
            "repairPlanBytes": plan_path.stat().st_size,
            "contractSha256": orch.sha256_json(contract),
            "approvedUnreviewedScopeSha256": scope["unreviewedScopeSha256"],
            "approvedSourceOverrideScopeSha256": scope[
                "sourceOverrideScopeSha256"
            ],
            "approvedBusinessProbeScopeSha256": scope[
                "businessProbeScopeSha256"
            ],
            "approvedSourcePieceIds": ["4" * 64],
            "approvedJobPolicySha256": orch.sha256_json(job_policy),
            "apiRequestJobs": 1,
            "networkEligibleJobs": 1,
            "evidencePresentJobs": 0,
            "physicalHttpAttemptUpperBound": 1,
        }
        orch.write_json_atomic(authorization_path, authorization)
        state_path = stage / orch.STATE_NAME
        state = {
            "schemaVersion": orch.STATE_SCHEMA,
            "phase": "repair-v9-authorized",
            "v9RepairPlanPath": str(plan_path),
            "v9RepairPlanSha256": orch.sha256_file(plan_path),
            "v9RepairPlanBytes": plan_path.stat().st_size,
            "v9RepairAuthorizationPath": str(authorization_path),
            "v9RepairAuthorizationSha256": orch.sha256_file(authorization_path),
            "v9RepairAuthorizationBytes": authorization_path.stat().st_size,
        }
        orch.write_json_atomic(state_path, state)
        mutex = stage / orch.API_REPAIR_EXECUTION_LOCK_NAME
        orch._write_bytes_atomic(mutex, b"\0")
        return (
            stage,
            orchestration,
            state_path,
            plan_path,
            authorization_path,
            contract,
            mutex,
        )

    def _publish_authority_intent(
        self,
        stage: Path,
        state_path: Path,
        plan_path: Path,
        authorization_path: Path,
        contract: dict,
    ) -> tuple[dict, dict]:
        state = orch.read_json(state_path)
        state_raw = state_path.read_bytes()
        intent = orch.build_v9_execution_intent(
            contract,
            stage,
            repair_plan_path=plan_path,
            repair_plan_sha256=orch.sha256_file(plan_path),
            repair_plan_bytes=plan_path.stat().st_size,
            repair_authorization_path=authorization_path,
            repair_authorization_sha256=orch.sha256_file(authorization_path),
            repair_authorization_bytes=authorization_path.stat().st_size,
            authorized_state_sha256=hashlib.sha256(state_raw).hexdigest(),
            authorized_state_bytes=len(state_raw),
        )
        intent_path = stage / orch.V9_API_REPAIR_EXECUTION_INTENT_NAME
        orch.write_json_atomic(intent_path, intent)
        state.update({
            "phase": "repair-v9-running",
            "v9RepairExecutionIntentPath": str(intent_path),
            "v9RepairExecutionIntentSha256": orch.sha256_file(intent_path),
            "v9RepairExecutionIntentBytes": intent_path.stat().st_size,
            "v9RepairExecutionId": intent["executionId"],
        })
        orch.write_json_atomic(state_path, state)
        return state, intent

    def test_raw_receipt_is_durable_before_envelope_parse_and_hardkill_resumes(self) -> None:
        job = self.okx_business_job()
        intent = self.intent()
        calls = []

        def transport(url: str) -> tuple[int, bytes]:
            calls.append(url)
            return 200, self.error_body()

        original = orch._derive_v9_job_evidence
        killed = {"value": False}

        def kill_after_receipt(*args, **kwargs):
            if not killed["value"]:
                killed["value"] = True
                _ledger, receipt = orch._v9_attempt_paths(
                    self.directory, job["jobId"], 1
                )
                self.assertTrue(receipt.is_file())
                persisted = orch.read_json(receipt)
                self.assertEqual(persisted["bodySha256"], hashlib.sha256(self.error_body()).hexdigest())
                raise KeyboardInterrupt("simulated hard kill after raw persistence")
            return original(*args, **kwargs)

        with mock.patch.object(orch, "_derive_v9_job_evidence", side_effect=kill_after_receipt):
            with self.assertRaises(KeyboardInterrupt):
                orch.execute_v9_network_job(job, intent, self.directory, transport)
        self.assertEqual(len(calls), 1)

        def forbidden_transport(_url: str):
            raise AssertionError("resume must replay the durable raw receipt")

        result = orch.execute_v9_network_job(
            job, intent, self.directory, forbidden_transport
        )
        self.assertEqual(result["classification"], "business-error")
        ledger_path, _receipt = orch._v9_attempt_paths(self.directory, job["jobId"], 1)
        ledger = orch.read_json(ledger_path)
        self.assertEqual(ledger["attemptCount"], 1)
        self.assertEqual(ledger["status"], "complete")

    def test_unexpected_51001_fails_but_raw_receipt_remains_auditable(self) -> None:
        job = self.okx_business_job(expected=False)
        with self.assertRaisesRegex(orch.OrchestrationError, "classification failed"):
            orch.execute_v9_network_job(
                job,
                self.intent(),
                self.directory,
                lambda _url: (200, self.error_body()),
            )
        ledger_path, receipt_path = orch._v9_attempt_paths(
            self.directory, job["jobId"], 1
        )
        self.assertTrue(receipt_path.is_file())
        self.assertEqual(orch.read_json(ledger_path)["attemptCount"], 1)
        self.assertEqual(orch.read_json(receipt_path)["httpStatus"], 200)

    def test_evidence_present_is_offline_and_manifest_binds_ledger(self) -> None:
        raw = json.dumps(
            [[0, "1", "1", "1", "1", "2"]], separators=(",", ":")
        ).encode()
        raw_path = self.directory / "reviewed-evidence.json"
        orch._write_bytes_atomic(raw_path, raw)
        job = {
            "jobId": "b" * 64,
            "canonicalUrl": (
                "https://api.binance.com/api/v3/klines?symbol=ABCUSDT&interval=1m"
                "&startTime=0&endTime=59999&limit=1000"
            ),
            "source": "binance_spot",
            "priceFactor": "1",
            "start": 0,
            "endExclusive": 60_000,
            "networkEligible": False,
            "maximumAttempts": 0,
            "evidenceOnly": False,
            "expectedBusinessError": None,
            "evidenceStatus": "evidence-present",
            "cacheStatus": "absent",
            "evidenceArtifact": {
                "artifactId": "c" * 64,
                "path": str(raw_path),
                "sha256": hashlib.sha256(raw).hexdigest(),
                "bytes": len(raw),
                "receiptPath": str(self.directory / "collection-receipt.json"),
                "receiptSha256": "d" * 64,
                "normalizedRows": 1,
                "normalizedRowsSha256": "e" * 64,
            },
        }
        result = orch.execute_v9_offline_job(job, self.intent(), self.directory)
        self.assertEqual(result["classification"], "success")
        self.assertEqual(result["ledgerAttemptCount"], 0)
        with self.assertRaisesRegex(orch.OrchestrationError, "refuses"):
            orch.execute_v9_network_job(
                job,
                self.intent(),
                self.directory,
                lambda _url: (_ for _ in ()).throw(AssertionError("network called")),
            )
        contract = {
            "jobs": [job],
            "counts": {"physicalHttpAttemptUpperBound": 0},
        }
        manifest, path, digest, byte_length = orch.finalize_v9_ledger_manifest(
            contract, self.intent(), self.directory
        )
        self.assertEqual(manifest["physicalHttpAttemptsConsumed"], 0)
        self.assertEqual(manifest["jobs"][0]["ledgerSha256"], orch.sha256_file(Path(manifest["jobs"][0]["ledgerPath"])))
        self.assertEqual(digest, orch.sha256_file(path))
        self.assertEqual(byte_length, path.stat().st_size)

    def _prepared_transaction_fixture(self):
        stage = self.directory
        history = stage / "public" / "data" / "history" / "ABC" / "1m.json"
        index = stage / "public" / "data" / "history" / "index.json"
        state = stage / orch.STATE_NAME
        report = stage / orch.V9_API_REPORT_NAME
        for path, payload in (
            (history, b"[{\"time\":0}]"),
            (index, b"{\"before\":\"index\"}"),
            (state, b"{\"before\":\"state\"}"),
        ):
            orch._write_bytes_atomic(path, payload)
        staged_values = {
            history: b"[{\"time\":0},{\"time\":60}]",
            index: b"{\"after\":\"index\"}",
            state: b"{\"after\":\"state\"}",
            report: b"{\"status\":\"complete\"}",
        }
        entries = []
        for destination, raw in staged_values.items():
            destination.parent.mkdir(parents=True, exist_ok=True)
            descriptor, name = tempfile.mkstemp(
                dir=destination.parent,
                prefix=f".{destination.name}.",
                suffix=".v9-test.tmp",
            )
            os.close(descriptor)
            staged = Path(name)
            orch._write_bytes_atomic(staged, raw)
            backup, existed = orch.combined._copy_backup(destination)
            staged_sha, staged_bytes = orch._stable_hash_binding(
                staged, label="test staged", root=stage
            )
            if existed:
                before_sha, before_bytes = orch._stable_hash_binding(
                    destination, label="test original", root=stage
                )
                backup_sha, backup_bytes = orch._stable_hash_binding(
                    backup, label="test backup", root=stage
                )
            else:
                before_sha = before_bytes = backup_sha = backup_bytes = None
            entries.append({
                "destination": str(destination), "staged": str(staged),
                "backup": str(backup) if backup else None, "existed": existed,
                "destinationSha256Before": before_sha,
                "destinationBytesBefore": before_bytes,
                "stagedSha256": staged_sha, "stagedBytes": staged_bytes,
                "backupSha256": backup_sha, "backupBytes": backup_bytes,
            })
        state_entry = next(item for item in entries if item["destination"] == str(state))
        journal = {
            "schemaVersion": orch.V9_API_REPAIR_TRANSACTION_SCHEMA,
            "version": 1, "status": "prepared",
            "repairPlanSha256": "1" * 64,
            "repairAuthorizationSha256": "2" * 64,
            "contractSha256": "3" * 64,
            "executionId": "4" * 64,
            "stateBeforeSha256": state_entry["destinationSha256Before"],
            "stateAfterSha256": state_entry["stagedSha256"],
            "historyBases": ["ABC"], "files": entries,
        }
        journal_path = stage / orch.V9_API_REPAIR_JOURNAL_NAME
        orch.write_json_atomic(journal_path, journal)
        orchestration = {"staging": {"root": str(stage)}, "readyBases": ["ABC"]}
        mutex = stage / orch.API_REPAIR_EXECUTION_LOCK_NAME
        orch._write_bytes_atomic(mutex, b"\0")
        return orchestration, state, index, history, report, journal_path, entries, mutex

    def test_v9_prepared_rollback_survives_second_hard_kill(self) -> None:
        (
            orchestration, state, index, history, report, journal_path,
            entries, mutex,
        ) = self._prepared_transaction_fixture()
        originals = {
            Path(item["destination"]): (
                Path(item["destination"]).read_bytes()
                if item["existed"] else None
            )
            for item in entries
        }
        real_restore = orch.combined._restore
        calls = {"count": 0}

        def kill_after_first(destination, backup, existed):
            real_restore(destination, backup, existed)
            calls["count"] += 1
            if calls["count"] == 1:
                raise KeyboardInterrupt("second hard kill during rollback")

        with orch._api_execution_mutex(mutex, create=False) as capability:
            with mock.patch.object(orch.combined, "_restore", side_effect=kill_after_first):
                with self.assertRaises(KeyboardInterrupt):
                    orch._recover_v9_api_repair_transaction(
                        journal_path, orchestration, state, index,
                        api_mutex_capability=capability,
                    )
            self.assertTrue(journal_path.is_file())
            self.assertEqual(orch.read_json(journal_path)["status"], "prepared")
            self.assertTrue(all(
                Path(item["backup"]).is_file() for item in entries if item["backup"]
            ))
            orch._recover_v9_api_repair_transaction(
                journal_path, orchestration, state, index,
                api_mutex_capability=capability,
            )
        self.assertFalse(journal_path.exists())
        for destination, original in originals.items():
            if original is None:
                self.assertFalse(destination.exists())
            else:
                self.assertEqual(destination.read_bytes(), original)
        self.assertFalse(report.exists())

    def test_v9_committed_cleanup_is_idempotent_and_rejects_destination_drift(self) -> None:
        (
            orchestration, state, index, history, _report, journal_path,
            entries, mutex,
        ) = self._prepared_transaction_fixture()
        for item in entries:
            os.replace(item["staged"], item["destination"])
        journal = orch.read_json(journal_path)
        journal["status"] = "committed-cleanup"
        orch.write_json_atomic(journal_path, journal)
        first_backup = next(
            Path(item["backup"]) for item in entries if item["backup"]
        )
        first_backup.unlink()
        with orch._api_execution_mutex(mutex, create=False) as capability:
            orch._recover_v9_api_repair_transaction(
                journal_path, orchestration, state, index,
                api_mutex_capability=capability,
            )
        self.assertFalse(journal_path.exists())

        (
            orchestration, state, index, history, _report, journal_path,
            entries, mutex,
        ) = self._prepared_transaction_fixture()
        for item in entries:
            os.replace(item["staged"], item["destination"])
        journal = orch.read_json(journal_path)
        journal["status"] = "committed-cleanup"
        orch.write_json_atomic(journal_path, journal)
        history.write_bytes(b"tampered-after-commit")
        with orch._api_execution_mutex(mutex, create=False) as capability:
            with self.assertRaisesRegex(
                orch.OrchestrationError, "committed transaction destination drifted"
            ):
                orch._recover_v9_api_repair_transaction(
                    journal_path, orchestration, state, index,
                    api_mutex_capability=capability,
                )
        self.assertTrue(journal_path.exists())

    def test_v9_transaction_recovery_requires_common_mutex(self) -> None:
        orchestration, state, index, _history, _report, journal, _entries, _mutex = (
            self._prepared_transaction_fixture()
        )
        with self.assertRaisesRegex(orch.OrchestrationError, "mutex"):
            orch._recover_v9_api_repair_transaction(
                journal, orchestration, state, index, api_mutex_capability=None
            )

    def test_stage_index_accepts_only_graph_authorized_v9_effective_segments(self) -> None:
        stage = self.directory
        plan_path = self.workspace / "discovery.json"
        original_segments = [{
            "source": "binance_spot",
            "marketSymbol": "ABCUSDT",
            "priceFactor": 1.0,
            "start": "2025-01-01T00:00:00Z",
            "end": "2025-01-01T00:03:00Z",
        }]
        effective_segments = [{
            "effectiveSegmentIndex": 0,
            "effectiveSegmentId": "6" * 64,
            "source": "okx",
            "adapterSource": "okx",
            "marketSymbol": "ABC-USDT-SWAP",
            "priceFactor": "1",
            "startMs": 1_735_689_600_000,
            "endExclusiveMs": 1_735_689_780_000,
            "start": "2025-01-01T00:00:00Z",
            "end": "2025-01-01T00:03:00Z",
            "provenance": {
                "schemaVersion": "api-repair-source-segment-provenance-v1",
                "kind": "reviewed-source-override",
                "discoverySegmentIndex": 0,
                "sourceOverrideId": "7" * 64,
                "sourceOverrideEvidenceSha256": "8" * 64,
            },
        }]
        frame_template = {
            "file": "/data/history/ABC/1m.json",
            "source": "binance_spot",
            "marketSymbol": "ABCUSDT",
            "priceFactor": 1.0,
            "requestedStart": "2025-01-01T00:00:00Z",
            "requestedEnd": "2025-01-01T00:02:00Z",
            "sourceSegments": original_segments,
            "sourceSegmentationVersion": "source-segments-v1",
            "documentedSourceGaps": [],
        }
        orch.write_json_atomic(plan_path, {
            "actions": [{
                "baseSymbol": "ABC",
                "status": "ready",
                "frameTemplate": frame_template,
            }],
        })
        orchestration = {
            "readyBases": ["ABC"],
            "staging": {"root": str(stage)},
            "bootstrapPlan": {"path": str(plan_path)},
        }
        original_index = {
            "symbols": {"ABC": {"timeframes": {"1m": dict(frame_template)}}},
        }
        orch._validate_stage_index_contract(orchestration, original_index)

        effective_index = json.loads(json.dumps(original_index))
        effective_index["symbols"]["ABC"]["timeframes"]["1m"][
            "sourceSegments"
        ] = effective_segments
        with self.assertRaisesRegex(orch.OrchestrationError, "sourceSegments"):
            orch._validate_stage_index_contract(orchestration, effective_index)
        orch._validate_stage_index_contract(
            orchestration,
            effective_index,
            expected_source_segments_by_base={"ABC": effective_segments},
        )

        forged = json.loads(json.dumps(effective_index))
        forged["symbols"]["ABC"]["timeframes"]["1m"]["sourceSegments"][0][
            "marketSymbol"
        ] = "EVIL-USDT-SWAP"
        with self.assertRaisesRegex(orch.OrchestrationError, "sourceSegments"):
            orch._validate_stage_index_contract(
                orchestration,
                forged,
                expected_source_segments_by_base={"ABC": effective_segments},
            )

    def test_completed_v9_verifier_rebuilds_exact_publish_evidence(self) -> None:
        stage = self.directory
        index_path = stage / "public" / "data" / "history" / "index.json"
        orch.write_json_atomic(index_path, {"version": "history-v1"})
        source_path = self.workspace / "source-report.json"
        superseded_path = self.workspace / "superseded-v8.json"
        orch.write_json_atomic(source_path, {"schemaVersion": "source-fixture"})
        orch.write_json_atomic(superseded_path, {"schemaVersion": "v8-fixture"})
        source_binding = {
            "path": str(source_path), "sha256": orch.sha256_file(source_path),
            "bytes": source_path.stat().st_size,
            "overrideContractSha256": "5" * 64,
        }
        superseded_binding = {
            "path": str(superseded_path),
            "sha256": orch.sha256_file(superseded_path),
            "bytes": superseded_path.stat().st_size,
        }
        contract = {
            "bindings": {
                "reviewedSourceOverrideEvidence": source_binding,
                "businessUnavailableEvidence": None,
                "supersededV8": {
                    "frozenV8IncompleteResult": superseded_binding,
                },
            },
        }
        plan_path = stage / orch.V9_API_REPAIR_PLAN_NAME
        plan = {
            "schemaVersion": orch.V9_API_REPAIR_PLAN_SCHEMA,
            "generatedAt": "2026-08-15T00:00:00+00:00",
            "status": "review-required",
            "contractSha256": orch.sha256_json(contract),
            "contract": contract,
        }
        orch.write_json_atomic(plan_path, plan)
        authorization_path = stage / orch.V9_API_REPAIR_AUTHORIZATION_NAME
        orch.write_json_atomic(authorization_path, {"fixture": "authorization"})
        result_path = stage / orch.V9_API_REPORT_NAME
        result_binding_values = {
            "resolutionOverlayPath": None,
            "resolutionOverlaySha256": None,
            "resolutionOverlayBytes": None,
            "sourceOverrideEvidencePath": source_binding["path"],
            "sourceOverrideEvidenceSha256": source_binding["sha256"],
            "sourceOverrideEvidenceBytes": source_binding["bytes"],
            "businessUnavailableEvidencePath": None,
            "businessUnavailableEvidenceSha256": None,
            "businessUnavailableEvidenceBytes": None,
            "supersededV8ResultPath": superseded_binding["path"],
            "supersededV8ResultSha256": superseded_binding["sha256"],
            "supersededV8ResultBytes": superseded_binding["bytes"],
        }
        result = {
            "schemaVersion": orch.V9_API_REPAIR_RESULT_SCHEMA,
            "status": "complete", "failure": None,
            "historyIndexStateCommitted": True,
            "repairPlanPath": str(plan_path),
            "repairPlanSha256": orch.sha256_file(plan_path),
            "repairPlanBytes": plan_path.stat().st_size,
            "repairAuthorizationPath": str(authorization_path),
            "repairAuthorizationSha256": orch.sha256_file(authorization_path),
            "repairAuthorizationBytes": authorization_path.stat().st_size,
            "contractSha256": orch.sha256_json(contract),
            "reports": [{"baseSymbol": "ABC"}],
            **result_binding_values,
        }
        orch.write_json_atomic(result_path, result)
        orchestration = {
            "staging": {"root": str(stage), "indexPath": str(index_path)},
        }
        state_path = stage / orch.STATE_NAME
        state = {
            "phase": "api-v9-repaired",
            "v9RepairPlanPath": str(plan_path),
            "v9RepairPlanSha256": orch.sha256_file(plan_path),
            "v9RepairPlanBytes": plan_path.stat().st_size,
            "v9RepairAuthorizationPath": str(authorization_path),
            "v9RepairAuthorizationSha256": orch.sha256_file(authorization_path),
            "v9RepairAuthorizationBytes": authorization_path.stat().st_size,
            "v9ApiReportPath": str(result_path),
            "v9ApiReportSha256": orch.sha256_file(result_path),
            "v9ApiReportBytes": result_path.stat().st_size,
            "lastStageIndexSha256": orch.sha256_file(index_path),
            "completedV9ApiBases": ["ABC"],
        }
        orch.write_json_atomic(state_path, state)
        graph_context = {"readyBases": ["ABC"]}
        with (
            mock.patch.object(orch, "_validate_v9_authorization_document"),
            mock.patch.object(
                orch,
                "_load_v9_graph_inputs",
                return_value=({}, {"report": {}}, None, graph_context),
            ),
        ):
            _plan, _result, _overlay, evidence, returned_context = (
                orch._verify_completed_v9_api_repair_artifacts(
                    orchestration, state
                )
            )
        self.assertEqual(
            tuple(evidence), orch.bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        )
        self.assertEqual(evidence["apiReportSha256"], orch.sha256_file(result_path))
        self.assertEqual(evidence["sourceOverrideContractSha256"], "5" * 64)
        self.assertIsNone(evidence["businessUnavailableContractSha256"])
        self.assertIs(returned_context, graph_context)

    def test_finalize_routes_v9_effective_segments_and_publish_evidence(self) -> None:
        stage = self.directory
        start_ms = 1_735_689_600_000
        base = "ABC"
        history_path = stage / "public" / "data" / "history" / base / "1m.json"
        rows = [
            {
                "time": (start_ms // 1_000) + offset,
                "open": 1.0, "high": 1.0, "low": 1.0,
                "close": 1.0, "volume": 1.0,
            }
            for offset in (0, 60, 120)
        ]
        orch.write_json_atomic(history_path, rows)
        original_segment = {
            "source": "binance", "marketSymbol": "ABCUSDT",
            "priceFactor": 1.0,
            "start": orch.bootstrap.iso_ms(start_ms),
            "end": orch.bootstrap.iso_ms(start_ms + 180_000),
        }
        effective_segment = {
            "effectiveSegmentIndex": 0,
            "effectiveSegmentId": "6" * 64,
            "source": "okx", "adapterSource": "okx",
            "marketSymbol": "ABC-USDT-SWAP", "priceFactor": "1",
            "startMs": start_ms, "endExclusiveMs": start_ms + 180_000,
            "start": orch.bootstrap.iso_ms(start_ms),
            "end": orch.bootstrap.iso_ms(start_ms + 180_000),
            "provenance": {
                "schemaVersion": "api-repair-source-segment-provenance-v1",
                "kind": "reviewed-source-override",
                "discoverySegmentIndex": 0,
                "sourceOverrideId": "7" * 64,
                "sourceOverrideEvidenceSha256": "8" * 64,
            },
        }
        discovery = {
            "schemaVersion": orch.bootstrap.PLAN_SCHEMA,
            "actions": [{
                "baseSymbol": base, "status": "ready",
                "sourceSegments": [original_segment],
                "documentedSourceGaps": [], "requiredEventMinutes": [],
                "frameTemplate": {
                    "file": f"/data/history/{base}/1m.json",
                    "requestedStart": orch.bootstrap.iso_ms(start_ms),
                    "requestedEnd": orch.bootstrap.iso_ms(start_ms + 120_000),
                    "sourceSegments": [original_segment],
                },
            }],
        }
        discovery_path = self.workspace / "discovery.json"
        orch.write_json_atomic(discovery_path, discovery)
        index_path = stage / "public" / "data" / "history" / "index.json"
        index = {
            "symbols": {base: {"timeframes": {"1m": {
                "file": f"/data/history/{base}/1m.json",
            }}}},
        }
        orch.write_json_atomic(index_path, index)
        orchestration = {
            "blockedActions": [], "readyBases": [base],
            "staging": {"root": str(stage), "indexPath": str(index_path)},
            "bootstrapPlan": {
                "path": str(discovery_path), "sha256": orch.sha256_file(discovery_path),
            },
        }
        state_path = stage / orch.STATE_NAME
        state = {
            "phase": "api-v9-repaired", "v9RepairPlanPath": str(stage / "plan.json"),
            "lastStageIndexSha256": orch.sha256_file(index_path),
        }
        orch.write_json_atomic(state_path, state)
        evidence_values = {
            key: None for key in orch.bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        }
        evidence_values["schemaVersion"] = (
            orch.bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_SCHEMA
        )
        evidence = {
            key: evidence_values[key]
            for key in orch.bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        }
        graph_context = {
            "readyBases": [base],
            "effectiveSourceSegmentsByBase": {base: [effective_segment]},
        }
        repair_result = {
            "reviewedDocumentedGaps": [],
        }
        replay_context = {
            "publishEvidence": evidence,
            "effectiveSourceSegmentsByBase": {base: [effective_segment]},
        }
        output_path = stage / "bound-plan-v9.json"
        with (
            mock.patch.object(orch, "_load_runtime", return_value=(orchestration, state)),
            mock.patch.object(
                orch, "_verify_completed_v9_api_repair_artifacts",
                return_value=({}, repair_result, None, evidence, graph_context),
            ),
            mock.patch.object(
                orch.bootstrap, "validate_v9_api_repair_evidence",
                return_value=replay_context,
            ) as replay,
        ):
            result = orch.finalize_bound_plan.__wrapped__(
                self.workspace / "orchestration.json", state_path, output_path,
                _api_mutex_capability=object(),
            )
        bound = orch.read_json(output_path)
        action = bound["actions"][0]
        self.assertEqual(action["sourceSegments"], [effective_segment])
        self.assertEqual(action["frameTemplate"]["sourceSegments"], [effective_segment])
        self.assertEqual(bound["apiRepairV9Evidence"], evidence)
        self.assertNotIn("apiRepairEvidence", bound)
        self.assertEqual(result["status"], "complete")
        self.assertEqual(orch.read_json(state_path)["phase"], "bound-plan-ready")
        replay.assert_called_once()

    def test_publish_routes_v9_and_replays_exact_evidence_before_apply(self) -> None:
        stage = self.directory
        bound_path = stage / "bound-plan-v9.json"
        evidence_values = {
            key: None for key in orch.bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        }
        evidence_values["schemaVersion"] = (
            orch.bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_SCHEMA
        )
        evidence = {
            key: evidence_values[key]
            for key in orch.bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
        }
        bound = {
            "schemaVersion": orch.bootstrap.PLAN_SCHEMA,
            "apiRepairV9Evidence": evidence,
            "actions": [{"baseSymbol": "ABC", "status": "ready"}],
        }
        orch.write_json_atomic(bound_path, bound)
        state_path = stage / orch.STATE_NAME
        state = {
            "phase": "bound-plan-ready",
            "boundPlanPath": str(bound_path),
            "boundPlanSha256": orch.sha256_file(bound_path),
            "v9RepairPlanPath": str(stage / "plan.json"),
        }
        orch.write_json_atomic(state_path, state)
        orchestration = {
            "blockedActions": [], "readyBases": ["ABC"],
            "staging": {"root": str(stage)},
        }
        graph_context = {
            "effectiveSourceSegmentsByBase": {"ABC": [{"fixture": "effective"}]},
        }
        replay_context = {
            "publishEvidence": evidence,
            "effectiveSourceSegmentsByBase": graph_context[
                "effectiveSourceSegmentsByBase"
            ],
        }
        report_path = self.workspace / "validation" / "reports" / (
            orch.FORMAL_APPLY_REPORT_NAME
        )
        report = {"status": "complete", "appliedFrames": 1}
        with (
            mock.patch.object(orch, "_load_runtime", return_value=(orchestration, state)),
            mock.patch.object(orch, "_validate_bound_plan_for_publish"),
            mock.patch.object(
                orch, "_verify_completed_v9_api_repair_artifacts",
                return_value=({}, {}, None, evidence, graph_context),
            ),
            mock.patch.object(
                orch.bootstrap, "validate_v9_api_repair_evidence",
                return_value=replay_context,
            ) as replay,
            mock.patch.object(orch.bootstrap, "apply_plan", return_value=report) as apply,
            mock.patch.object(
                orch, "_stable_completed_bootstrap_report",
                return_value=("9" * 64, 123),
            ),
        ):
            result = orch.publish_bound_plan.__wrapped__(
                self.workspace / "orchestration.json",
                state_path,
                bound_path,
                orch.sha256_file(bound_path),
                report_path,
                _api_mutex_capability=object(),
            )
        self.assertEqual(result["status"], "complete")
        self.assertEqual(orch.read_json(state_path)["phase"], "formal-published")
        replay.assert_called_once_with(bound)
        apply.assert_called_once()

    def test_v9_authority_gate_rejects_fixed_paths_sha_bytes_and_phase(self) -> None:
        cases = ("plan-path", "authorization-path", "authorization-sha", "authorization-bytes", "phase")
        for case in cases:
            with self.subTest(case=case):
                (
                    stage,
                    orchestration,
                    state_path,
                    plan_path,
                    authorization_path,
                    _contract,
                    mutex,
                ) = self._authority_fixture(f"authority-{case}")
                state = orch.read_json(state_path)
                supplied_plan = plan_path
                if case == "plan-path":
                    supplied_plan = stage / "alternate-plan-v9.json"
                    orch._write_bytes_atomic(supplied_plan, plan_path.read_bytes())
                elif case == "authorization-path":
                    alternate = stage / "alternate-authorization-v9.json"
                    orch._write_bytes_atomic(alternate, authorization_path.read_bytes())
                    state["v9RepairAuthorizationPath"] = str(alternate)
                    orch.write_json_atomic(state_path, state)
                elif case == "authorization-sha":
                    state["v9RepairAuthorizationSha256"] = "f" * 64
                    orch.write_json_atomic(state_path, state)
                elif case == "authorization-bytes":
                    state["v9RepairAuthorizationBytes"] += 1
                    orch.write_json_atomic(state_path, state)
                else:
                    state["phase"] = "repair-v9-running"
                    orch.write_json_atomic(state_path, state)
                persisted = orch.read_json(state_path)
                history = stage / "public" / "data" / "history" / "ABC" / "1m.json"
                orch._write_bytes_atomic(history, b"unchanged-history")
                before = history.read_bytes()
                with orch._api_execution_mutex(mutex, create=False) as capability:
                    with self.assertRaises(orch.OrchestrationError):
                        orch._stable_open_v9_repair_authority(
                            orchestration,
                            state_path,
                            repair_plan_path=supplied_plan,
                            expected_repair_plan_sha256=orch.sha256_file(plan_path),
                            max_physical_requests=1,
                            allow_network=True,
                            require_intent=False,
                            api_mutex_capability=capability,
                            expected_state=persisted,
                        )
                self.assertEqual(history.read_bytes(), before)
                self.assertFalse(
                    (stage / orch.V9_API_REPAIR_RESPONSE_DIRECTORY_NAME).exists()
                )

    def test_v9_plan_or_authorization_identity_swap_fails_before_socket_and_commit(self) -> None:
        for target_name in ("plan", "authorization"):
            with self.subTest(target=target_name):
                (
                    stage,
                    orchestration,
                    state_path,
                    plan_path,
                    authorization_path,
                    contract,
                    mutex,
                ) = self._authority_fixture(f"identity-{target_name}")
                history = stage / "public" / "data" / "history" / "ABC" / "1m.json"
                orch._write_bytes_atomic(history, b"pre-authority-history")
                calls: list[str] = []
                with orch._api_execution_mutex(mutex, create=False) as capability:
                    authorized_state = orch.read_json(state_path)
                    authorized = orch._stable_open_v9_repair_authority(
                        orchestration,
                        state_path,
                        repair_plan_path=plan_path,
                        expected_repair_plan_sha256=orch.sha256_file(plan_path),
                        max_physical_requests=1,
                        allow_network=True,
                        require_intent=False,
                        api_mutex_capability=capability,
                        expected_state=authorized_state,
                    )
                    running_state, intent = self._publish_authority_intent(
                        stage,
                        state_path,
                        plan_path,
                        authorization_path,
                        contract,
                    )
                    running = orch._stable_open_v9_repair_authority(
                        orchestration,
                        state_path,
                        repair_plan_path=plan_path,
                        expected_repair_plan_sha256=orch.sha256_file(plan_path),
                        max_physical_requests=1,
                        allow_network=True,
                        require_intent=True,
                        api_mutex_capability=capability,
                        expected_state=running_state,
                        expected_snapshot=authorized,
                    )
                    target = plan_path if target_name == "plan" else authorization_path
                    replacement = target.with_name(f".{target.name}.identity-swap")
                    orch._write_bytes_atomic(replacement, target.read_bytes())
                    os.replace(replacement, target)

                    def authority_gate() -> None:
                        orch._stable_open_v9_repair_authority(
                            orchestration,
                            state_path,
                            repair_plan_path=plan_path,
                            expected_repair_plan_sha256=running["plan"]["sha256"],
                            max_physical_requests=1,
                            allow_network=True,
                            require_intent=True,
                            api_mutex_capability=capability,
                            expected_state=running_state,
                            expected_snapshot=running,
                        )

                    with self.assertRaisesRegex(
                        orch.OrchestrationError, "authority changed across gate"
                    ):
                        orch.execute_v9_network_job(
                            self.okx_business_job(),
                            intent,
                            stage,
                            lambda url: (calls.append(url), (200, self.error_body()))[1],
                            authority_gate=authority_gate,
                        )
                self.assertEqual(calls, [])
                self.assertEqual(history.read_bytes(), b"pre-authority-history")
                _ledger, receipt = orch._v9_attempt_paths(
                    stage, self.okx_business_job()["jobId"], 1
                )
                self.assertFalse(receipt.exists())

    def test_v9_second_instance_mutex_is_zero_network_zero_history_commit(self) -> None:
        (
            stage,
            orchestration,
            state_path,
            plan_path,
            _authorization_path,
            _contract,
            mutex,
        ) = self._authority_fixture("second-instance")
        orchestration_path = stage / orch.ORCHESTRATION_NAME
        orchestration_file = {
            "schemaVersion": orch.ORCHESTRATION_SCHEMA,
            "staging": {"root": str(stage)},
            "toolchain": {"fixture": "toolchain"},
        }
        orch.write_json_atomic(orchestration_path, orchestration_file)
        history = stage / "public" / "data" / "history" / "ABC" / "1m.json"
        orch._write_bytes_atomic(history, b"second-instance-history")
        state_before = state_path.read_bytes()
        history_before = history.read_bytes()
        network_calls: list[str] = []
        with (
            orch._api_execution_mutex(mutex, create=False),
            mock.patch.object(orch, "verify_toolchain_binding", return_value="0" * 64),
        ):
            with self.assertRaisesRegex(
                orch.OrchestrationError, "another API repair executor"
            ):
                orch.repair_stage_api_v9(
                    orchestration_path,
                    state_path,
                    repair_plan_path=plan_path,
                    expected_repair_plan_sha256=orch.sha256_file(plan_path),
                    max_physical_requests=1,
                    allow_network=True,
                    transport=lambda url: (
                        network_calls.append(url),
                        (200, self.error_body()),
                    )[1],
                )
        self.assertEqual(network_calls, [])
        self.assertEqual(state_path.read_bytes(), state_before)
        self.assertEqual(history.read_bytes(), history_before)

    def test_v9_worker_bounds_fail_before_runtime_or_filesystem(self) -> None:
        for workers in (0, 3):
            with self.subTest(workers=workers):
                with mock.patch.object(
                    orch, "read_json", side_effect=AssertionError("filesystem touched")
                ):
                    with self.assertRaisesRegex(orch.OrchestrationError, "workers"):
                        orch.repair_stage_api_v9(
                            Path("C:/never/orchestration-plan.json"),
                            Path("C:/never/orchestration-state.json"),
                            repair_plan_path=Path("C:/never/plan.json"),
                            expected_repair_plan_sha256="1" * 64,
                            max_physical_requests=0,
                            workers=workers,
                        )


if __name__ == "__main__":
    unittest.main()
