from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from validation import orchestrate_full_history_stage as repair
from validation import formal_bound_plan as formal_bound


ROOT = Path(__file__).resolve().parents[1]


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )


class ApiRepairV8ExecutionTests(unittest.TestCase):
    def stage(self, prefix: str) -> tempfile.TemporaryDirectory[str]:
        parent = ROOT / "validation" / "staging"
        parent.mkdir(parents=True, exist_ok=True)
        return tempfile.TemporaryDirectory(prefix=prefix, dir=parent)

    def job_contract(self, stage: Path) -> tuple[dict, dict]:
        url = repair.builder.history_query_url(
            "binance", "TESTUSDT", "1m", 60_000, 60_000
        )
        cache_path = stage / "market-cache" / (
            repair.hashlib.sha256(url.encode("utf-8")).hexdigest() + ".json"
        )
        job = {
            "baseSymbol": "TEST",
            "gapId": "gap",
            "gapKind": "internal",
            "sourcePieceId": "piece",
            "pageIndex": 0,
            "contractSource": "binance",
            "source": "binance",
            "marketSymbol": "TESTUSDT",
            "priceFactor": 1.0,
            "start": 60_000,
            "end": 60_000,
            "endExclusive": 120_000,
            "canonicalUrl": url,
            "jobId": "job",
            "cacheKey": cache_path.stem,
            "cachePath": str(cache_path),
            "cacheStatus": "absent",
        }
        contract = {
            "schemaVersion": repair.API_REPAIR_PLAN_SCHEMA,
            "bindings": {
                "state": {"archiveProjection": repair._archive_state_projection({})},
                "histories": [],
                "stageIndex": {},
            },
            "jobs": [job],
        }
        return job, contract

    def running_fixture(
        self, stage: Path
    ) -> tuple[Path, dict, dict, dict, dict[str, dict]]:
        job, contract = self.job_contract(stage)
        state_path = stage / repair.STATE_NAME
        state = {
            "phase": "repair-authorized",
            "repairPlanSha256": "1" * 64,
            "repairAuthorizationSha256": "2" * 64,
        }
        write_json(state_path, state)
        running, intent, manifest, ledgers = repair._create_or_resume_execution_evidence(
            stage,
            state_path,
            state,
            contract,
            "1" * 64,
            "2" * 64,
        )
        return state_path, running, intent, manifest, ledgers

    def prepared_transaction(self, stage: Path) -> tuple[Path, dict, Path, Path, dict[Path, bytes]]:
        history = stage / "public/data/history/TEST/1m.json"
        index = stage / "public/data/history/index.json"
        state_path = stage / repair.STATE_NAME
        report = stage / repair.API_REPORT_NAME
        values = {
            history: [{"old": "history"}],
            index: {"old": "index"},
            report: {"old": "report"},
        }
        for path, value in values.items():
            write_json(path, value)
        intent_path = stage / repair.API_REPAIR_EXECUTION_INTENT_NAME
        contract_sha = "3" * 64
        intent = {
            "contractSha256": contract_sha,
            "bindings": {
                "histories": [{
                    "path": str(history),
                    "sha256": repair.sha256_file(history),
                    "bytes": history.stat().st_size,
                }],
                "stageIndex": {
                    "path": str(index),
                    "sha256": repair.sha256_file(index),
                    "bytes": index.stat().st_size,
                },
            },
        }
        write_json(intent_path, intent)
        state = {
            "repairPlanSha256": "1" * 64,
            "repairAuthorizationSha256": "2" * 64,
            "repairExecutionIntentPath": str(intent_path),
            "repairExecutionIntentSha256": repair.sha256_file(intent_path),
        }
        write_json(state_path, state)
        values[state_path] = state
        entries = []
        for destination in values:
            staged_value = (
                {**state, "phase": "api-repaired"}
                if destination == state_path
                else {"new": destination.name}
            )
            staged = repair.combined._json_temp(destination, staged_value)
            backup, existed = repair.combined._copy_backup(destination)
            self.assertTrue(existed)
            self.assertIsNotNone(backup)
            entries.append({
                "destination": str(destination),
                "staged": str(staged),
                "backup": str(backup),
                "existed": True,
                "destinationSha256Before": repair.sha256_file(destination),
                "destinationBytesBefore": destination.stat().st_size,
                "stagedSha256": repair.sha256_file(staged),
                "stagedBytes": staged.stat().st_size,
                "backupSha256": repair.sha256_file(backup),
                "backupBytes": backup.stat().st_size,
            })
        state_entry = next(
            item for item in entries if Path(item["destination"]) == state_path
        )
        journal = stage / repair.API_REPAIR_JOURNAL_NAME
        document = {
            "schemaVersion": repair.API_REPAIR_TRANSACTION_SCHEMA,
            "version": 2,
            "status": "prepared",
            "repairPlanSha256": "1" * 64,
            "repairAuthorizationSha256": "2" * 64,
            "contractSha256": contract_sha,
            "stateBeforeSha256": state_entry["destinationSha256Before"],
            "stateAfterSha256": state_entry["stagedSha256"],
            "historyBases": ["TEST"],
            "files": entries,
        }
        write_json(journal, document)
        orchestration = {
            "staging": {"root": str(stage), "indexPath": str(index)},
            "readyBases": ["TEST"],
        }
        before = {path: path.read_bytes() for path in values}
        return journal, orchestration, state_path, index, before

    def test_cache_written_after_attempt_survives_hard_kill_resume(self) -> None:
        with self.stage("v8-cache-kill-") as directory:
            stage = Path(directory)
            _state_path, _state, intent, manifest, _ledgers = self.running_fixture(stage)
            job, contract = self.job_contract(stage)
            ledger_path, response_path = repair._ledger_paths_by_job(manifest)["job"]
            identity = repair._job_ledger_identity(
                intent["executionId"], "1" * 64, repair.sha256_json(contract), job
            )
            repair._increment_job_attempt(ledger_path, identity, threading.Lock())
            cache_path = Path(job["cachePath"])
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            cache_path.write_bytes(b"[]")
            with (
                patch.object(repair.builder.market, "CACHE", cache_path.parent),
                patch.object(repair.builder.market, "cache_key", return_value=cache_path),
                patch.object(
                    repair.builder.market,
                    "get_json",
                    side_effect=AssertionError("resume must not open a socket"),
                ),
            ):
                rows, report = repair._fetch_one_api_job(
                    job, intent, manifest, threading.Lock()
                )
            self.assertEqual(rows, [])
            self.assertEqual(report["status"], "empty")
            self.assertEqual(report["ledgerAttemptCount"], 1)
            self.assertTrue(response_path.is_file())
            ledger = repair.read_json(ledger_path)
            self.assertEqual((ledger["status"], ledger["attemptCount"]), ("complete", 1))

    def test_unattempted_absent_to_present_cache_is_never_adopted(self) -> None:
        with self.stage("v8-cache-race-") as directory:
            stage = Path(directory)
            _state_path, _state, intent, manifest, _ledgers = self.running_fixture(stage)
            job, _contract = self.job_contract(stage)
            cache_path = Path(job["cachePath"])
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            cache_path.write_bytes(b"[]")
            with self.assertRaisesRegex(repair.OrchestrationError, "without a durable"):
                repair._fetch_one_api_job(job, intent, manifest, threading.Lock())

    def test_cache_race_inside_transport_cannot_skip_attempt_ledger(self) -> None:
        with self.stage("v8-cache-inner-race-") as directory:
            stage = Path(directory)
            _state_path, _state, intent, manifest, _ledgers = self.running_fixture(stage)
            job, _contract = self.job_contract(stage)
            cache_path = Path(job["cachePath"])

            def raced_cache(_url: str, **_kwargs):
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                cache_path.write_bytes(b"[]")
                return []

            with patch.object(repair.builder.market, "get_json", side_effect=raced_cache):
                with self.assertRaisesRegex(repair.OrchestrationError, "without a durable"):
                    repair._fetch_one_api_job(job, intent, manifest, threading.Lock())

    def test_orphan_intent_is_completed_before_running_authority(self) -> None:
        with self.stage("v8-intent-kill-") as directory:
            stage = Path(directory)
            job, contract = self.job_contract(stage)
            state_path = stage / repair.STATE_NAME
            state = {"phase": "repair-authorized"}
            write_json(state_path, state)
            intent, _manifest, _ledgers = repair._build_execution_intent_documents(
                stage, state, repair.sha256_file(state_path), contract, "1" * 64, "2" * 64
            )
            paths = repair._execution_evidence_paths(stage)
            repair.write_json_atomic(paths["intent"], intent)
            running, _intent, _manifest, ledgers = repair._create_or_resume_execution_evidence(
                stage, state_path, state, contract, "1" * 64, "2" * 64
            )
            self.assertEqual(running["phase"], "repair-running")
            self.assertEqual(set(ledgers), {job["jobId"]})

    def test_cumulative_attempt_budget_is_persisted_across_reloads(self) -> None:
        with self.stage("v8-attempts-") as directory:
            stage = Path(directory)
            _state_path, _state, intent, manifest, _ledgers = self.running_fixture(stage)
            job, contract = self.job_contract(stage)
            ledger_path, _response_path = repair._ledger_paths_by_job(manifest)["job"]
            identity = repair._job_ledger_identity(
                intent["executionId"], "1" * 64, repair.sha256_json(contract), job
            )
            for expected in range(1, repair.MAX_HTTP_ATTEMPTS_PER_API_JOB + 1):
                self.assertEqual(
                    repair._increment_job_attempt(ledger_path, identity, threading.Lock()),
                    expected,
                )
            with self.assertRaisesRegex(repair.OrchestrationError, "exhausted"):
                repair._increment_job_attempt(ledger_path, identity, threading.Lock())
            self.assertEqual(
                repair.read_json(ledger_path)["attemptCount"],
                repair.MAX_HTTP_ATTEMPTS_PER_API_JOB,
            )

    def test_authorization_binds_exact_plan_scope_jobs_and_budget(self) -> None:
        with self.stage("v8-authorization-") as directory:
            stage = Path(directory)
            contract = {
                "scope": {
                    "unreviewedScopeSha256": "3" * 64,
                    "unreviewedSourcePieces": [{"sourcePieceId": "piece"}],
                },
                "jobs": [{"jobId": "job"}],
            }
            plan_sha = "1" * 64
            authorization_path = stage / repair.API_REPAIR_AUTHORIZATION_NAME
            authorization = {
                "schemaVersion": repair.API_REPAIR_AUTHORIZATION_SCHEMA,
                "status": "approved", "reviewedBy": "fixture-reviewer",
                "repairPlanSha256": plan_sha,
                "contractSha256": repair.sha256_json(contract),
                "approvedUnreviewedScopeSha256": "3" * 64,
                "approvedSourcePieceIds": ["piece"], "apiRequestJobs": 1,
                "physicalHttpAttemptUpperBound": repair.MAX_HTTP_ATTEMPTS_PER_API_JOB,
                "maximumHttpAttemptsPerJob": repair.MAX_HTTP_ATTEMPTS_PER_API_JOB,
            }
            write_json(authorization_path, authorization)
            state = {
                "repairAuthorizationPath": str(authorization_path),
                "repairAuthorizationSha256": repair.sha256_file(authorization_path),
            }
            repair._validate_api_repair_authorization(
                state, stage, contract, plan_sha, repair.MAX_HTTP_ATTEMPTS_PER_API_JOB
            )
            authorization["approvedSourcePieceIds"] = ["piece", "widened"]
            write_json(authorization_path, authorization)
            state["repairAuthorizationSha256"] = repair.sha256_file(authorization_path)
            with self.assertRaisesRegex(repair.OrchestrationError, "contract drifted"):
                repair._validate_api_repair_authorization(
                    state, stage, contract, plan_sha,
                    repair.MAX_HTTP_ATTEMPTS_PER_API_JOB,
                )

    def test_partial_return_and_raw_empty_create_exact_split_residuals(self) -> None:
        contract = {
            "actionableGaps": [{
                "baseSymbol": "TEST", "gapId": "gap", "kind": "internal",
                "startMs": 60_000, "endExclusiveMs": 360_000,
            }],
            "sourcePieces": [{
                "baseSymbol": "TEST", "gapId": "gap", "sourcePieceId": "piece",
                "contractSource": "binance", "source": "binance",
                "marketSymbol": "TESTUSDT", "startMs": 60_000,
                "endExclusiveMs": 360_000,
            }],
            "jobs": [
                {
                    "jobId": "partial", "baseSymbol": "TEST", "gapId": "gap",
                    "sourcePieceId": "piece", "start": 60_000,
                    "endExclusive": 240_000,
                },
                {
                    "jobId": "empty", "baseSymbol": "TEST", "gapId": "gap",
                    "sourcePieceId": "piece", "start": 240_000,
                    "endExclusive": 360_000,
                },
            ],
        }
        reports = {
            "partial": {
                "status": "success",
                "returnedMinuteRanges": [
                    {"start": repair.bootstrap.iso_ms(60_000), "end": repair.bootstrap.iso_ms(120_000), "minutes": 1},
                    {"start": repair.bootstrap.iso_ms(180_000), "end": repair.bootstrap.iso_ms(240_000), "minutes": 1},
                ],
            },
            "empty": {"status": "empty", "returnedMinuteRanges": []},
        }
        residuals = repair._residual_gaps_for_base("TEST", contract, reports)
        self.assertEqual(
            [(item["startMs"], item["endExclusiveMs"], item["emptyJobIds"]) for item in residuals],
            [(120_000, 180_000, []), (240_000, 360_000, ["empty"])],
        )

    def test_mid_execution_history_drift_fails_before_commit(self) -> None:
        with self.stage("v8-midrun-drift-") as directory:
            stage = Path(directory)
            history = stage / "public/data/history/TEST/1m.json"
            index = stage / "public/data/history/index.json"
            archive_report = stage / repair.ARCHIVE_REPORT_NAME
            cache_lock = stage / repair.CACHE_LOCK_NAME
            for path, raw in (
                (history, b"aaaa"), (index, b"iiii"),
                (archive_report, b"rrrr"), (cache_lock, b"cccc"),
            ):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(raw)
            state_path = stage / repair.STATE_NAME
            state = {"phase": "repair-authorized"}
            write_json(state_path, state)
            contract = {
                "schemaVersion": repair.API_REPAIR_PLAN_SCHEMA,
                "bindings": {
                    "state": {"archiveProjection": repair._archive_state_projection(state)},
                    "toolchainBundleSha256": "f" * 64,
                    "stageIndex": {"path": str(index), "sha256": repair.sha256_file(index), "bytes": 4},
                    "archiveReport": {"path": str(archive_report), "sha256": repair.sha256_file(archive_report), "bytes": 4},
                    "archiveCacheLock": {"path": str(cache_lock), "sha256": repair.sha256_file(cache_lock), "bytes": 4},
                    "histories": [{"path": str(history), "sha256": repair.sha256_file(history), "bytes": 4}],
                },
                "jobs": [],
            }
            running, _intent, _manifest, _ledgers = repair._create_or_resume_execution_evidence(
                stage, state_path, state, contract, "1" * 64, "2" * 64
            )
            running_sha = repair.sha256_file(state_path)
            history.write_bytes(b"bbbb")
            with (
                patch.object(repair, "verify_toolchain_binding", return_value="f" * 64),
                self.assertRaisesRegex(repair.OrchestrationError, "path/SHA drifted"),
            ):
                repair._reverify_running_execution_authority(
                    {"toolchain": {}, "staging": {"root": str(stage)}},
                    stage, state_path, running_sha,
                    contract, "1" * 64, "2" * 64,
                )
            self.assertEqual(repair.read_json(state_path), running)

    def test_out_of_range_payload_rows_cannot_be_reclassified_as_empty(self) -> None:
        with self.stage("v8-clipped-not-empty-") as directory:
            stage = Path(directory)
            job, _contract = self.job_contract(stage)
            raw = json.dumps(
                [["120000", "1", "2", "0.5", "1.5", "10"]],
                separators=(",", ":"),
            ).encode()
            artifact = stage / "api-repair-responses/job.json"
            with self.assertRaisesRegex(repair.OrchestrationError, "outside"):
                repair._parse_and_lock_api_response(job, raw, artifact)
            self.assertFalse(artifact.exists())

    def test_execution_mutex_rejects_a_second_process(self) -> None:
        with self.stage("v8-mutex-") as directory:
            lock = Path(directory) / repair.API_REPAIR_EXECUTION_LOCK_NAME
            script = (
                "from pathlib import Path; import sys; "
                "from validation.orchestrate_full_history_stage import _api_execution_mutex; "
                "p=Path(sys.argv[1]); "
                "\nwith _api_execution_mutex(p):\n print('locked', flush=True); sys.stdin.readline()"
            )
            process = subprocess.Popen(
                [sys.executable, "-c", script, str(lock)],
                cwd=ROOT,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                self.assertEqual(process.stdout.readline().strip(), "locked")
                with self.assertRaisesRegex(repair.OrchestrationError, "another"):
                    with repair._api_execution_mutex(lock):
                        self.fail("second mutex unexpectedly acquired")
            finally:
                if process.stdin:
                    process.stdin.write("\n")
                    process.stdin.flush()
                process.wait(timeout=10)
            error_text = process.stderr.read() if process.stderr else ""
            self.assertEqual(process.returncode, 0, error_text)
            for stream in (process.stdin, process.stdout, process.stderr):
                if stream:
                    stream.close()

    def test_pending_prepared_or_committed_journal_blocks_status_finalize_and_publish_races(self) -> None:
        for journal_status in ("prepared", "committed-cleanup"):
            with self.subTest(journal_status=journal_status), self.stage(
                f"v8-race-{journal_status}-"
            ) as directory:
                stage = Path(directory)
                orchestration_path = stage / repair.ORCHESTRATION_NAME
                state_path = stage / repair.STATE_NAME
                write_json(
                    stage / repair.API_REPAIR_JOURNAL_NAME,
                    {"status": journal_status},
                )
                lock = stage / repair.API_REPAIR_EXECUTION_LOCK_NAME
                script = (
                    "from pathlib import Path; import sys; "
                    "from validation.orchestrate_full_history_stage import _api_execution_mutex; "
                    "p=Path(sys.argv[1]); "
                    "\nwith _api_execution_mutex(p):\n print('locked', flush=True); sys.stdin.readline()"
                )
                process = subprocess.Popen(
                    [sys.executable, "-c", script, str(lock)],
                    cwd=ROOT,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    self.assertEqual(process.stdout.readline().strip(), "locked")
                    for operation in (
                        lambda: repair._load_runtime(
                            orchestration_path, state_path, read_only=True
                        ),
                        lambda: repair.finalize_bound_plan(
                            orchestration_path, state_path, stage / repair.BOUND_PLAN_NAME
                        ),
                        lambda: repair.publish_bound_plan(
                            orchestration_path,
                            state_path,
                            stage / repair.BOUND_PLAN_NAME,
                            "0" * 64,
                            ROOT / "validation/reports" / repair.FORMAL_APPLY_REPORT_NAME,
                        ),
                    ):
                        with self.assertRaisesRegex(repair.OrchestrationError, "another"):
                            operation()
                    self.assertEqual(
                        repair.read_json(stage / repair.API_REPAIR_JOURNAL_NAME)["status"],
                        journal_status,
                    )
                finally:
                    if process.stdin:
                        process.stdin.write("\n")
                        process.stdin.flush()
                    process.wait(timeout=10)
                error_text = process.stderr.read() if process.stderr else ""
                self.assertEqual(process.returncode, 0, error_text)
                for stream in (process.stdin, process.stdout, process.stderr):
                    if stream:
                        stream.close()

    def test_api_journal_cannot_be_inspected_without_mutex_capability(self) -> None:
        with self.stage("v8-capability-") as directory:
            stage = Path(directory)
            with self.assertRaisesRegex(repair.OrchestrationError, "held stage mutex"):
                repair._validate_api_repair_transaction_journal(
                    stage / repair.API_REPAIR_JOURNAL_NAME,
                    {"staging": {"root": str(stage)}},
                    stage / repair.STATE_NAME,
                    stage / "public/data/history/index.json",
                    api_mutex_capability=None,
                )

    def test_prepared_cleanup_survives_two_cleanup_kills(self) -> None:
        with self.stage("v8-double-kill-") as directory:
            stage = Path(directory)
            journal, orchestration, state, index, before = self.prepared_transaction(stage)
            document = repair.read_json(journal)
            os.replace(
                Path(document["files"][0]["staged"]),
                Path(document["files"][0]["destination"]),
            )
            original_unlink = Path.unlink

            def crash_before_cleanup(path: Path, *args, **kwargs):
                if path.name.endswith(".rollback"):
                    raise OSError("injected cleanup kill one")
                return original_unlink(path, *args, **kwargs)

            with (
                repair._api_execution_mutex(
                    stage / repair.API_REPAIR_EXECUTION_LOCK_NAME
                ) as capability,
                patch.object(Path, "unlink", crash_before_cleanup),
                self.assertRaisesRegex(OSError, "kill one"),
            ):
                repair._recover_api_repair_transaction(
                    journal, orchestration, state, index,
                    api_mutex_capability=capability,
                )
            self.assertEqual(repair.read_json(journal)["status"], "rolled-back-cleanup")
            self.assertEqual({path: path.read_bytes() for path in before}, before)

            deleted = 0

            def crash_after_one(path: Path, *args, **kwargs):
                nonlocal deleted
                if path.name.endswith(".rollback"):
                    deleted += 1
                    if deleted == 2:
                        raise OSError("injected cleanup kill two")
                return original_unlink(path, *args, **kwargs)

            with (
                repair._api_execution_mutex(
                    stage / repair.API_REPAIR_EXECUTION_LOCK_NAME
                ) as capability,
                patch.object(Path, "unlink", crash_after_one),
                self.assertRaisesRegex(OSError, "kill two"),
            ):
                repair._recover_api_repair_transaction(
                    journal, orchestration, state, index,
                    api_mutex_capability=capability,
                )
            self.assertTrue(journal.is_file())
            with repair._api_execution_mutex(
                stage / repair.API_REPAIR_EXECUTION_LOCK_NAME
            ) as capability:
                repair._recover_api_repair_transaction(
                    journal, orchestration, state, index,
                    api_mutex_capability=capability,
                )
            self.assertFalse(journal.exists())
            self.assertEqual({path: path.read_bytes() for path in before}, before)

    def test_committed_cleanup_is_forward_only_across_kill(self) -> None:
        with self.stage("v8-committed-kill-") as directory:
            stage = Path(directory)
            journal, orchestration, state, index, _before = self.prepared_transaction(stage)
            document = repair.read_json(journal)
            expected_after: dict[Path, str] = {}
            for item in document["files"]:
                destination = Path(item["destination"])
                expected_after[destination] = item["stagedSha256"]
                os.replace(Path(item["staged"]), destination)
            document["status"] = "committed-cleanup"
            write_json(journal, document)
            original_unlink = Path.unlink

            def crash(path: Path, *args, **kwargs):
                if path.name.endswith(".rollback"):
                    raise OSError("injected committed cleanup kill")
                return original_unlink(path, *args, **kwargs)

            with (
                repair._api_execution_mutex(
                    stage / repair.API_REPAIR_EXECUTION_LOCK_NAME
                ) as capability,
                patch.object(Path, "unlink", crash),
                self.assertRaisesRegex(OSError, "committed cleanup"),
            ):
                repair._recover_api_repair_transaction(
                    journal, orchestration, state, index,
                    api_mutex_capability=capability,
                )
            self.assertEqual(
                {path: repair.sha256_file(path) for path in expected_after}, expected_after
            )
            with repair._api_execution_mutex(
                stage / repair.API_REPAIR_EXECUTION_LOCK_NAME
            ) as capability:
                repair._recover_api_repair_transaction(
                    journal, orchestration, state, index,
                    api_mutex_capability=capability,
                )
            self.assertFalse(journal.exists())
            self.assertEqual(
                {path: repair.sha256_file(path) for path in expected_after}, expected_after
            )

    def test_journal_backup_sha_tamper_fails_before_restore(self) -> None:
        with self.stage("v8-journal-tamper-") as directory:
            stage = Path(directory)
            journal, orchestration, state, index, before = self.prepared_transaction(stage)
            document = repair.read_json(journal)
            backup = Path(document["files"][0]["backup"])
            replacement = backup.with_suffix(".tamper.tmp")
            replacement.write_bytes(b"tampered")
            os.replace(replacement, backup)
            with (
                repair._api_execution_mutex(
                    stage / repair.API_REPAIR_EXECUTION_LOCK_NAME
                ) as capability,
                self.assertRaisesRegex(repair.OrchestrationError, "backup drifted"),
            ):
                repair._recover_api_repair_transaction(
                    journal, orchestration, state, index,
                    api_mutex_capability=capability,
                )
            self.assertEqual({path: path.read_bytes() for path in before}, before)

    def test_formal_bound_plan_allows_only_validated_v8_gap_delta(self) -> None:
        discovery = {
            "schemaVersion": formal_bound.PLAN_SCHEMA,
            "actions": [{
                "baseSymbol": "TEST", "status": "ready", "kind": "create_1m",
                "documentedSourceGaps": [], "stagedHistoryFile": None,
                "stagedHistorySha256": None,
            }],
        }
        reviewed = {"id": "api-empty-fixture"}
        bound = copy.deepcopy(discovery)
        bound["actions"][0].update({
            "documentedSourceGaps": [reviewed],
            "stagedHistoryFile": "C:/fixture/1m.json",
            "stagedHistorySha256": "a" * 64,
        })
        with self.stage("v8-formal-cross-bind-") as directory:
            stage = Path(directory)
            repair_plan = stage / repair.API_REPAIR_PLAN_NAME
            contract_sha = "c" * 64
            write_json(repair_plan, {
                "schemaVersion": repair.API_REPAIR_PLAN_SCHEMA,
                "contractSha256": contract_sha,
                "contract": {},
            })
            evidence = {
                "schemaVersion": repair.API_REPAIR_PLAN_SCHEMA,
                "repairPlanPath": str(repair_plan),
                "repairPlanSha256": formal_bound.sha256_file(repair_plan),
                "repairAuthorizationPath": str(stage / "authorization.json"),
                "repairAuthorizationSha256": "1" * 64,
                "apiReportPath": str(stage / repair.API_REPORT_NAME),
                "apiReportSha256": "2" * 64,
                "resolutionOverlayPath": str(stage / "overlay.json"),
                "resolutionOverlaySha256": "3" * 64,
                "contractSha256": contract_sha,
            }
            bound["apiRepairEvidence"] = copy.deepcopy(evidence)
            bootstrap_context = {
                **copy.deepcopy(evidence),
                "stageRoot": str(stage),
                "reviewedGapsByBase": {"TEST": [reviewed]},
                "frameReportsByBase": {"TEST": {}},
            }
            with (
                patch.object(
                    formal_bound.bootstrap,
                    "validate_v8_api_repair_evidence",
                    return_value=bootstrap_context,
                ),
                patch.object(
                    formal_bound,
                    "validate_v8_contract_graph",
                    return_value={
                        "contractSha256": contract_sha,
                        "readyBases": ["TEST"],
                    },
                ),
            ):
                formal_bound._cross_bind_plans(
                    bound, discovery, orchestration_binding={}
                )
                tampered = copy.deepcopy(bound)
                tampered["actions"][0]["kind"] = "extend_1m_prefix"
                with self.assertRaisesRegex(
                    formal_bound.BoundPlanAuthorizationError, "exact discovery"
                ):
                    formal_bound._cross_bind_plans(
                        tampered, discovery, orchestration_binding={}
                    )


if __name__ == "__main__":
    unittest.main()
