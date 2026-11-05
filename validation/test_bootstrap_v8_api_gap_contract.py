from __future__ import annotations

import copy
import hashlib
import json
import os
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

from validation import bootstrap_full_history as bootstrap
from validation import orchestrate_full_history_stage as orchestrator


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def candle(minute: int) -> dict[str, float | int]:
    return {
        "time": minute * 60,
        "open": 1,
        "high": 2,
        "low": 1,
        "close": 1.5,
        "volume": 3,
    }


class BootstrapV8ApiGapContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bootstrap-v8-api-gap-")
        # Keep one lexical spelling on Windows; Path.resolve() may otherwise
        # mix the 8.3 and long-name aliases in evidence paths.
        self.root = Path(self.temporary.name).resolve()
        self.trades = self.root / "src/data/trades-all.json"
        self.index = self.root / "public/data/history/index.json"
        self.exact_evidence = (
            self.root / "validation/reports/okx_legacy_duplicate_evidence.json"
        )
        self.discovery_plan_path = self.root / "validation/reports/discovery-plan.json"
        self.stage = self.root / "validation/staging/v8-fixture"
        self.staged = self.stage / "public/data/history/ACE/1m.json"
        self.cache_root = self.root / "validation/market_cache/http"
        self.apply_report = self.root / "validation/reports/apply.json"
        self.journal = self.root / "validation/reports/.apply-transaction.json"
        write_json(self.trades, {"trades": []})
        write_json(
            self.index,
            {
                "generatedAt": "old",
                "historySnapshotAt": "1970-01-01T00:06:00+00:00",
                "timeframes": ["1m"],
                "symbols": {},
            },
        )
        write_json(
            self.exact_evidence,
            bootstrap.okx_exact_policy.canonical_evidence_manifest(),
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _exact_duplicate_binding(self) -> dict[str, object]:
        return {
            "status": "available",
            "path": "validation/reports/okx_legacy_duplicate_evidence.json",
            "sha256": digest(self.exact_evidence),
            "bundleSha256": bootstrap.okx_exact_policy.evidence_bundle_sha256(),
            "schemaVersion": bootstrap.okx_exact_policy.EVIDENCE_SCHEMA,
            "policySha256": bootstrap.okx_exact_policy.policy_sha256(),
            "scope": "three-exact-reviewed-okx-spot-2021-05-packages-with-rest-replay",
        }

    def _discovery_plan(
        self,
        *,
        duplicate_owner: bool = False,
        event_inside_gap: bool = False,
    ) -> dict[str, object]:
        segment = {
            "source": "binance",
            "marketSymbol": "ACEUSDT",
            "priceFactor": 1.0,
            "start": "1970-01-01T00:01:00+00:00",
            "end": "1970-01-01T00:06:00+00:00",
            "archivePreferred": True,
        }
        segments = [segment]
        if duplicate_owner:
            segments.append(copy.deepcopy(segment))
        required = [
            "1970-01-01T00:02:00+00:00"
            if event_inside_gap
            else "1970-01-01T00:05:00+00:00"
        ]
        return {
            "schemaVersion": bootstrap.PLAN_SCHEMA,
            "generatedAt": "1970-01-01T00:00:00+00:00",
            "inputs": {
                "tradesSha256": digest(self.trades),
                "indexSha256": digest(self.index),
                "historySnapshotAt": "1970-01-01T00:06:00+00:00",
                "historySnapshotEndpoint": "1970-01-01T00:05:00+00:00",
                "okxExactDuplicateEvidence": self._exact_duplicate_binding(),
            },
            "policies": {
                "okxSpotLegacyAuxVolumePolicy": bootstrap.OKX_SPOT_LEGACY_AUX_VOLUME_POLICY,
            },
            "actions": [
                {
                    "baseSymbol": "ACE",
                    "kind": "create_1m",
                    "status": "ready",
                    "sourceSegments": copy.deepcopy(segments),
                    "requiredEventMinutes": required,
                    "documentedSourceGaps": [],
                    "frameTemplate": {
                        "file": "/data/history/ACE/1m.json",
                        "source": "binance",
                        "marketSymbol": "ACEUSDT",
                        "priceFactor": 1.0,
                        "requestedStart": "1970-01-01T00:01:00+00:00",
                        "requestedEnd": "1970-01-01T00:05:00+00:00",
                        "sourceSegments": copy.deepcopy(segments),
                        "documentedSourceGaps": [],
                    },
                    "stagedHistoryFile": None,
                    "stagedHistorySha256": None,
                }
            ],
        }

    def build_fixture(
        self,
        *,
        duplicate_owner: bool = False,
        event_inside_gap: bool = False,
    ) -> Path:
        write_json(self.staged, [candle(1), candle(4), candle(5)])
        discovery = self._discovery_plan(
            duplicate_owner=duplicate_owner,
            event_inside_gap=event_inside_gap,
        )
        write_json(self.discovery_plan_path, discovery)
        orchestration_path = self.stage / "orchestration-plan.json"
        orchestration = {
            "schemaVersion": "full-history-stage-orchestration-v1",
            "bootstrapPlan": {
                "path": str(self.discovery_plan_path.resolve()),
                "sha256": digest(self.discovery_plan_path),
                "schemaVersion": bootstrap.PLAN_SCHEMA,
            },
            "staging": {"root": str(self.stage.resolve())},
            "readyBases": ["ACE"],
            "formalHistory": {"indexSha256": "1" * 64},
            "toolchain": {"bundleSha256": "2" * 64},
            "documentedSourceGaps": [],
            "boundedApiRepairs": [],
        }
        write_json(orchestration_path, orchestration)

        canonical_url = bootstrap.builder.history_query_url(
            "binance", "ACEUSDT", "1m", 120_000, 180_000
        )
        cache_path = self.cache_root / (
            hashlib.sha256(canonical_url.encode()).hexdigest() + ".json"
        )
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_bytes(b"[]")
        response_path = self.stage / "api-repair-responses/job-ace-empty.json"
        response_path.parent.mkdir(parents=True, exist_ok=True)
        response_path.write_bytes(b"[]")
        cache_lock_path = self.stage / "archive-cache-lock.json"
        cache_lock_path.write_bytes(b"{}")
        gap_start = "1970-01-01T00:02:00+00:00"
        gap_end = "1970-01-01T00:04:00+00:00"
        raw_gap_core = {
            "baseSymbol": "ACE", "kind": "internal",
            "startMs": 120_000, "endExclusiveMs": 240_000,
            "start": gap_start, "end": gap_end, "minutes": 2,
            "rawPreviousMs": 60_000, "rawFollowingMs": 240_000,
            "rawPrevious": "1970-01-01T00:01:00+00:00",
            "rawFollowing": "1970-01-01T00:04:00+00:00",
        }
        gap_id = bootstrap.sha256_json(raw_gap_core)
        raw_gap = {**raw_gap_core, "gapId": gap_id}
        normalized_segments = [{
            "segmentIndex": 0, "source": "binance", "adapterSource": "binance",
            "marketSymbol": "ACEUSDT", "priceFactor": 1.0,
            "startMs": 60_000, "endExclusiveMs": 360_000,
            "start": "1970-01-01T00:01:00+00:00",
            "end": "1970-01-01T00:06:00+00:00",
        }]
        piece_core = {
            "baseSymbol": "ACE", "gapId": gap_id, "gapKind": "internal",
            "segmentIndex": 0, "contractSource": "binance", "source": "binance",
            "marketSymbol": "ACEUSDT", "priceFactor": 1.0,
            "startMs": 120_000, "endExclusiveMs": 240_000,
            "start": gap_start, "end": gap_end, "minutes": 2,
        }
        piece_id = bootstrap.sha256_json(piece_core)
        piece = {
            **piece_core, "sourcePieceId": piece_id,
            "authorizationStatus": "review-required", "logicalPages": 1,
            "requestJobs": 1,
        }
        job_core = {
            "baseSymbol": "ACE", "gapId": gap_id, "gapKind": "internal",
            "sourcePieceId": piece_id, "pageIndex": 0,
            "contractSource": "binance", "source": "binance",
            "marketSymbol": "ACEUSDT", "priceFactor": 1.0,
            "start": 120_000, "end": 180_000,
            "startIso": gap_start,
            "endInclusiveIso": "1970-01-01T00:03:00+00:00",
            "endExclusive": 240_000, "endExclusiveIso": gap_end,
            "canonicalUrl": canonical_url,
            "authorizationStatus": "review-required",
        }
        job_id = bootstrap.sha256_json(job_core)
        canonical_response_path = (
            self.stage / "api-repair-responses" / f"{job_id}.json"
        )
        response_path.replace(canonical_response_path)
        response_path = canonical_response_path
        job = {
            **job_core, "jobId": job_id, "cacheKey": cache_path.stem,
            "cachePath": str(cache_path.resolve()), "cacheStatus": "absent",
        }
        unreviewed = [{
            key: copy.deepcopy(piece[key])
            for key in (
                "sourcePieceId", "baseSymbol", "gapId", "gapKind",
                "contractSource", "source", "marketSymbol", "priceFactor",
                "start", "end", "minutes", "logicalPages", "requestJobs",
            )
        }]
        maximum_attempts = int(bootstrap.builder.market.REQUEST_MAX_ATTEMPTS)
        contract = {
            "schemaVersion": bootstrap.V8_API_REPAIR_PLAN_SCHEMA,
            "bindings": {
                "orchestration": {"path": str(orchestration_path.resolve()), "sha256": digest(orchestration_path)},
                "bootstrapPlanSha256": digest(self.discovery_plan_path),
                "formalIndexSha256": orchestration["formalHistory"]["indexSha256"],
                "toolchainBundleSha256": orchestration["toolchain"]["bundleSha256"],
                "marketCacheRoot": str(self.cache_root.resolve()),
                "histories": [{
                    "baseSymbol": "ACE", "path": str(self.staged.resolve()),
                    "sha256": digest(self.staged), "bytes": self.staged.stat().st_size,
                    "count": 3,
                }],
                "archiveCacheLock": {
                    "path": str(cache_lock_path.resolve()),
                    "sha256": digest(cache_lock_path),
                    "bytes": cache_lock_path.stat().st_size,
                },
            },
            "frameAudits": [{
                "baseSymbol": "ACE", "sourceSegments": normalized_segments,
                "requiredEventMinutes": sorted(discovery["actions"][0]["requiredEventMinutes"]),
                "existingRows": 3, "rawGapRanges": 1, "rawGapMinutes": 2,
                "documentedGapRanges": 0, "actionableGapRanges": 1,
            }],
            "rawGaps": [raw_gap],
            "documentedExclusions": [],
            "actionableGaps": [raw_gap],
            "sourcePieces": [piece],
            "jobs": [job],
            "scope": {
                "reviewRequired": True, "preauthorizedSourcePieces": 0,
                "unreviewedSourcePieces": unreviewed,
                "unreviewedScopeSha256": bootstrap.sha256_json(unreviewed),
            },
            "counts": {
                "historyFrames": 1, "historyBytes": self.staged.stat().st_size,
                "historyRows": 3, "rawGapRanges": 1, "rawGapMinutes": 2,
                "documentedGapRanges": 0, "documentedGapMinutes": 0,
                "actionableGapRanges": 1, "actionableGapMinutes": 2,
                "sourcePieces": 1, "logicalApiPages": 1, "apiRequestJobs": 1,
                "maximumHttpAttemptsPerJob": maximum_attempts,
                "physicalHttpAttemptUpperBound": maximum_attempts,
                "jobsByContractSource": {"binance": 1},
                "jobsByAdapterSource": {"binance": 1},
                "jobsByCacheStatus": {"absent": 1},
            },
        }
        contract_sha = bootstrap.sha256_json(contract)
        repair_plan_path = self.stage / "api-repair-plan.json"
        write_json(repair_plan_path, {
            "schemaVersion": bootstrap.V8_API_REPAIR_PLAN_SCHEMA,
            "status": "review-required", "contractSha256": contract_sha,
            "contract": contract,
        })
        repair_plan_sha = digest(repair_plan_path)
        authorization_path = self.stage / "api-repair-authorization.json"
        write_json(authorization_path, {
            "schemaVersion": bootstrap.V8_API_REPAIR_AUTHORIZATION_SCHEMA,
            "status": "approved", "reviewedBy": "fixture-reviewer",
            "repairPlanPath": str(repair_plan_path.resolve()),
            "repairPlanSha256": repair_plan_sha, "contractSha256": contract_sha,
            "approvedUnreviewedScopeSha256": contract["scope"]["unreviewedScopeSha256"],
            "approvedSourcePieceIds": [piece_id], "apiRequestJobs": 1,
            "physicalHttpAttemptUpperBound": 8, "maximumHttpAttemptsPerJob": 8,
        })
        authorization_sha = digest(authorization_path)
        raw_sha = hashlib.sha256(b"[]").hexdigest()
        envelope = {"status": "valid", "source": "binance", "businessCode": "list-payload", "parsedRows": 0}
        job_report = {
            "jobId": job_id, "baseSymbol": "ACE", "contractSource": "binance",
            "source": "binance", "marketSymbol": "ACEUSDT", "start": 120_000,
            "end": 180_000, "canonicalUrl": canonical_url, "status": "empty",
            "envelope": envelope, "parsedPayloadRows": 0, "returnedRows": 0,
            "clippedRows": 0, "returnedMinuteRanges": [],
            "normalizedRowsSha256": bootstrap.sha256_json([]),
            "cacheKey": cache_path.stem, "cachePath": str(cache_path.resolve()),
            "cacheStatus": "present-valid", "cacheSha256": raw_sha,
            "cacheBytes": 2, "cachePayloadRows": 0,
            "rawCachePath": str(cache_path.resolve()), "rawPayloadSha256": raw_sha,
            "rawPayloadBytes": 2, "responseArtifactPath": str(response_path.resolve()),
            "responseArtifactSha256": raw_sha, "responseArtifactBytes": 2,
            "ledgerAttemptCount": 1,
        }
        residual = {
            "baseSymbol": "ACE", "gapKind": "internal", "originalGapId": gap_id,
            "sourcePieceId": piece_id, "contractSource": "binance", "source": "binance",
            "marketSymbol": "ACEUSDT", "start": gap_start, "end": gap_end,
            "startMs": 120_000, "endExclusiveMs": 240_000, "minutes": 2,
            "emptyJobIds": [job_id], "requiredEventMinutesWithinGap": [],
        }
        prior_payload = {
            "schemaVersion": bootstrap.V8_API_REPAIR_RESULT_SCHEMA, "status": "incomplete",
            "repairPlanSha256": repair_plan_sha,
            "repairAuthorizationSha256": authorization_sha,
            "contractSha256": contract_sha, "jobReports": [job_report],
            "residualGaps": [residual],
        }
        prior_raw = json.dumps(prior_payload, ensure_ascii=False, separators=(",", ":")).encode()
        prior_sha = hashlib.sha256(prior_raw).hexdigest()
        prior_path = self.stage / "api-repair-evidence" / f"prior-result-{prior_sha}.json"
        prior_path.parent.mkdir(parents=True, exist_ok=True)
        prior_path.write_bytes(prior_raw)
        evidence_keys = (
            "jobId", "canonicalUrl", "envelope", "parsedPayloadRows", "clippedRows",
            "returnedRows", "returnedMinuteRanges", "normalizedRowsSha256",
            "rawPayloadSha256", "rawPayloadBytes", "responseArtifactPath",
            "responseArtifactSha256", "responseArtifactBytes",
        )
        empty_evidence = [{key: copy.deepcopy(job_report[key]) for key in evidence_keys}]
        evidence_sha = bootstrap.api_gap_empty_evidence_sha256(prior_sha, residual, empty_evidence)
        overlay_path = self.stage / "api-repair-resolution.json"
        write_json(overlay_path, {
            "schemaVersion": bootstrap.V8_API_REPAIR_RESOLUTION_SCHEMA,
            "status": "reviewed", "repairPlanSha256": repair_plan_sha,
            "repairAuthorizationSha256": authorization_sha,
            "priorIncompleteResultPath": str(prior_path.resolve()),
            "priorIncompleteResultSha256": prior_sha,
            "priorIncompleteResultBytes": prior_path.stat().st_size,
            "reviewedBy": "fixture-reviewer", "reviewedAt": "1970-01-01T00:00:00+00:00",
            "resolutions": [{
                "baseSymbol": "ACE", "start": gap_start, "end": gap_end,
                "disposition": "documented-source-gap", "gapKind": "internal",
                "reason": "reviewed exact valid-empty exchange response",
                "evidenceSha256": evidence_sha, "emptyJobIds": [job_id],
            }],
        })
        overlay_sha = digest(overlay_path)
        cache_evidence = [{
            "jobId": job_id, "canonicalUrl": canonical_url, "cacheSha256": raw_sha,
            "cacheBytes": 2, "envelope": envelope, "parsedPayloadRows": 0,
            "clippedRows": 0, "returnedRows": 0, "rawPayloadSha256": raw_sha,
            "rawPayloadBytes": 2, "responseArtifactPath": str(response_path.resolve()),
            "responseArtifactSha256": raw_sha, "responseArtifactBytes": 2,
        }]
        reviewed_gap = {
            "id": "api-empty-" + bootstrap.sha256_json({"base": "ACE", "start": 120_000, "end": 240_000})[:20],
            "baseSymbol": "ACE", "source": "binance", "marketSymbol": "ACEUSDT",
            "timeframe": "1m", "start": gap_start, "end": gap_end,
            "reason": "reviewed exact valid-empty exchange response",
            "boundaryDerivation": "reviewed-exact-valid-empty-api-jobs",
            "originalGapId": gap_id, "sourcePieceId": piece_id,
            "resolutionOverlaySha256": overlay_sha,
            "resolutionEvidenceSha256": evidence_sha, "emptyJobIds": [job_id],
            "cacheEvidence": cache_evidence,
        }
        authorized_state_sha = "5" * 64
        execution_id = bootstrap.sha256_json({
            "repairPlanSha256": repair_plan_sha,
            "repairAuthorizationSha256": authorization_sha,
            "authorizedStateSha256": authorized_state_sha,
            "contractSha256": contract_sha,
        })
        ledger_path = self.stage / "api-repair-ledger" / f"{job_id}.json"
        manifest_path = self.stage / "api-repair-ledger.json"
        manifest = {
            "schemaVersion": "full-history-api-repair-ledger-v8", "executionId": execution_id,
            "repairPlanSha256": repair_plan_sha, "repairAuthorizationSha256": authorization_sha,
            "contractSha256": contract_sha, "maximumAttemptsPerJob": 8,
            "physicalHttpAttemptUpperBound": 8,
            "jobs": [{"jobId": job_id, "canonicalUrl": canonical_url,
                      "ledgerPath": str(ledger_path.resolve()),
                      "responseArtifactPath": str(response_path.resolve())}],
        }
        write_json(manifest_path, manifest)
        intent_path = self.stage / "api-repair-execution-intent.json"
        write_json(intent_path, {
            "schemaVersion": "full-history-api-repair-execution-intent-v8",
            "status": "running-authority", "executionId": execution_id,
            "authorizedStateSha256": authorized_state_sha,
            "repairPlanSha256": repair_plan_sha,
            "repairAuthorizationSha256": authorization_sha,
            "contractSha256": contract_sha, "bindings": contract["bindings"],
            "jobsSha256": bootstrap.sha256_json(contract["jobs"]),
            "ledgerManifestPath": str(manifest_path.resolve()),
            "ledgerManifestSha256": digest(manifest_path),
        })
        ledger_result = copy.deepcopy(job_report)
        ledger_result.pop("ledgerAttemptCount")
        write_json(ledger_path, {
            "schemaVersion": "full-history-api-repair-job-ledger-v8",
            "executionId": execution_id, "repairPlanSha256": repair_plan_sha,
            "contractSha256": contract_sha, "jobId": job_id,
            "canonicalUrl": canonical_url, "status": "complete",
            "attemptCount": 1, "result": ledger_result,
        })
        result_path = self.stage / "bounded-api-repair-report.json"
        write_json(result_path, {
            "schemaVersion": bootstrap.V8_API_REPAIR_RESULT_SCHEMA, "status": "complete",
            "repairPlanPath": str(repair_plan_path.resolve()), "repairPlanSha256": repair_plan_sha,
            "repairAuthorizationPath": str(authorization_path.resolve()),
            "repairAuthorizationSha256": authorization_sha,
            "resolutionOverlayPath": str(overlay_path.resolve()),
            "resolutionOverlaySha256": overlay_sha,
            "priorIncompleteResultPath": str(prior_path.resolve()),
            "priorIncompleteResultSha256": prior_sha,
            "priorIncompleteResultBytes": prior_path.stat().st_size,
            "contractSha256": contract_sha, "executionId": execution_id,
            "executionIntentPath": str(intent_path.resolve()),
            "executionIntentSha256": digest(intent_path),
            "ledgerManifestPath": str(manifest_path.resolve()),
            "ledgerManifestSha256": digest(manifest_path),
            "requestJobs": 1, "physicalHttpAttemptUpperBound": 8,
            "maximumHttpAttemptsPerJob": 8, "physicalHttpAttemptsConsumed": 1,
            "successfulJobs": 0, "emptySuccessfulJobs": 1, "returnedRows": 0,
            "jobReports": [job_report], "residualGaps": [residual],
            "reviewedDocumentedGaps": [reviewed_gap],
            "reports": [{
                "baseSymbol": "ACE", "status": "complete", "requestJobs": 1,
                "addedRows": 0, "count": 3, "start": "1970-01-01T00:01:00+00:00",
                "end": "1970-01-01T00:05:00+00:00", "sha256": digest(self.staged),
                "bytes": self.staged.stat().st_size,
                "reviewedDocumentedGaps": [reviewed_gap], "residualGaps": [residual],
            }],
            "historyIndexStateCommitted": True,
        })

        bound = copy.deepcopy(discovery)
        bound["actions"][0]["stagedHistoryFile"] = str(self.staged.resolve())
        bound["actions"][0]["stagedHistorySha256"] = digest(self.staged)
        bound["actions"][0]["documentedSourceGaps"] = [reviewed_gap]
        bound["apiRepairEvidence"] = {
            "repairPlanPath": str(repair_plan_path.resolve()),
            "repairPlanSha256": repair_plan_sha,
            "repairAuthorizationPath": str(authorization_path.resolve()),
            "repairAuthorizationSha256": authorization_sha,
            "apiReportPath": str(result_path.resolve()),
            "apiReportSha256": digest(result_path),
            "resolutionOverlayPath": str(overlay_path.resolve()),
            "resolutionOverlaySha256": overlay_sha,
        }
        bound_path = self.stage / "bound-bootstrap-plan.json"
        write_json(bound_path, bound)
        return bound_path

    def patched_apply(self) -> ExitStack:
        stack = ExitStack()
        original_recover = bootstrap.recover_apply_transaction
        original_commit = bootstrap.commit_apply_files
        stack.enter_context(
            patch.multiple(
                bootstrap,
                ROOT=self.root,
                TRADES_PATH=self.trades,
                INDEX_PATH=self.index,
                JOURNAL_PATH=self.journal,
            )
        )
        stack.enter_context(patch.object(bootstrap.market, "CACHE", self.cache_root))
        stack.enter_context(
            patch.object(
                bootstrap,
                "recover_apply_transaction",
                side_effect=lambda: original_recover(self.journal),
            )
        )
        stack.enter_context(
            patch.object(
                bootstrap,
                "commit_apply_files",
                side_effect=lambda replacements, **kwargs: original_commit(
                    replacements, self.journal, **kwargs
                ),
            )
        )
        return stack

    def _rehash_semantic_tamper(
        self,
        bound_path: Path,
        *,
        evidence_sha: str | None = None,
        raw_payload: bytes | None = None,
    ) -> None:
        bound = json.loads(bound_path.read_text(encoding="utf-8"))
        top = bound["apiRepairEvidence"]
        overlay_path = Path(top["resolutionOverlayPath"])
        result_path = Path(top["apiReportPath"])
        overlay = json.loads(overlay_path.read_text(encoding="utf-8"))
        result = json.loads(result_path.read_text(encoding="utf-8"))
        if evidence_sha is not None:
            overlay["resolutions"][0]["evidenceSha256"] = evidence_sha
            write_json(overlay_path, overlay)
            overlay_sha = digest(overlay_path)
            top["resolutionOverlaySha256"] = overlay_sha
            result["resolutionOverlaySha256"] = overlay_sha
            for gap in (
                result["reviewedDocumentedGaps"]
                + result["reports"][0]["reviewedDocumentedGaps"]
            ):
                gap["resolutionOverlaySha256"] = overlay_sha
                gap["resolutionEvidenceSha256"] = evidence_sha
            bound["actions"][0]["documentedSourceGaps"] = copy.deepcopy(
                result["reviewedDocumentedGaps"]
            )
        if raw_payload is not None:
            response_path = Path(result["jobReports"][0]["responseArtifactPath"])
            response_path.write_bytes(raw_payload)
            raw_sha = hashlib.sha256(raw_payload).hexdigest()
            for key in ("cacheSha256", "rawPayloadSha256", "responseArtifactSha256"):
                result["jobReports"][0][key] = raw_sha
            for key in ("cacheBytes", "rawPayloadBytes", "responseArtifactBytes"):
                result["jobReports"][0][key] = len(raw_payload)
            for gap in (
                result["reviewedDocumentedGaps"]
                + result["reports"][0]["reviewedDocumentedGaps"]
            ):
                gap["cacheEvidence"][0]["cacheSha256"] = raw_sha
                gap["cacheEvidence"][0]["cacheBytes"] = len(raw_payload)
            bound["actions"][0]["documentedSourceGaps"] = copy.deepcopy(
                result["reviewedDocumentedGaps"]
            )
        write_json(result_path, result)
        top["apiReportSha256"] = digest(result_path)
        write_json(bound_path, bound)

    def assert_no_formal_history(self) -> None:
        self.assertFalse((self.root / "public/data/history/ACE/1m.json").exists())

    def test_reviewed_v8_gap_applies_and_carries_exact_frame_evidence(self) -> None:
        bound_path = self.build_fixture()
        with self.patched_apply():
            report = bootstrap.apply_plan(bound_path, self.apply_report)
        self.assertEqual(report["appliedFrames"], 1)
        self.assertEqual(
            report["apiRepairEvidence"]["schemaVersion"],
            bootstrap.V8_API_GAP_PUBLISH_SCHEMA,
        )
        index = json.loads(self.index.read_text(encoding="utf-8"))
        frame = index["symbols"]["ACE"]["timeframes"]["1m"]
        self.assertEqual(frame["documentedSourceGaps"], [])
        self.assertEqual(frame["coverageAudit"]["continuity"], "documented-source-gaps")
        self.assertEqual(
            frame["coverageAudit"]["documentedSourceGaps"],
            json.loads(bound_path.read_text(encoding="utf-8"))["actions"][0][
                "documentedSourceGaps"
            ],
        )
        self.assertEqual(
            frame["coverageAudit"]["reviewedApiGapIds"],
            [
                "api-empty-"
                + bootstrap.sha256_json(
                    {"base": "ACE", "start": 120_000, "end": 240_000}
                )[:20]
            ],
        )
        self.assertEqual(
            frame["bootstrapApply"]["apiRepairEvidence"]["contractSha256"],
            report["apiRepairEvidence"]["contractSha256"],
        )
        self.assertEqual(
            report["publishCommit"]["transactionId"],
            frame["bootstrapApply"]["transactionId"],
        )

    def test_exact_committed_publish_is_adopted_on_rerun(self) -> None:
        bound_path = self.build_fixture()
        with self.patched_apply():
            first = bootstrap.apply_plan(bound_path, self.apply_report)
            formal_index_before = self.index.read_bytes()
            history_before = (
                self.root / "public/data/history/ACE/1m.json"
            ).read_bytes()
            second = bootstrap.apply_plan(bound_path, self.apply_report)
        self.assertEqual(second, first)
        self.assertEqual(self.index.read_bytes(), formal_index_before)
        self.assertEqual(
            (self.root / "public/data/history/ACE/1m.json").read_bytes(),
            history_before,
        )
        self.assertFalse(self.journal.exists())

    def test_orchestrator_finalize_to_bootstrap_apply_closes_v8_sidechain(self) -> None:
        manual_bound_path = self.build_fixture()
        manual_bound = json.loads(manual_bound_path.read_text(encoding="utf-8"))
        discovery = json.loads(self.discovery_plan_path.read_text(encoding="utf-8"))
        result_path = Path(manual_bound["apiRepairEvidence"]["apiReportPath"])
        result = json.loads(result_path.read_text(encoding="utf-8"))
        stage_index_path = self.stage / "public/data/history/index.json"
        stage_frame = copy.deepcopy(discovery["actions"][0]["frameTemplate"])
        stage_frame.update({
            "count": 3,
            "start": "1970-01-01T00:01:00+00:00",
            "end": "1970-01-01T00:05:00+00:00",
            "coverageAudit": {
                "status": "complete",
                "documentedSourceGaps": copy.deepcopy(result["reviewedDocumentedGaps"]),
                "documentedGapContractSha256": bootstrap.sha256_json(
                    result["reviewedDocumentedGaps"]
                ),
                "reviewedApiGapIds": [result["reviewedDocumentedGaps"][0]["id"]],
                "repairPlanSha256": manual_bound["apiRepairEvidence"]["repairPlanSha256"],
                "repairAuthorizationSha256": manual_bound["apiRepairEvidence"]["repairAuthorizationSha256"],
                "resolutionOverlaySha256": manual_bound["apiRepairEvidence"]["resolutionOverlaySha256"],
                "contractSha256": result["contractSha256"],
            },
        })
        write_json(stage_index_path, {
            "symbols": {"ACE": {"timeframes": {"1m": stage_frame}}}
        })
        orchestration_path = self.stage / orchestrator.ORCHESTRATION_NAME
        orchestration = {
            "readyBases": ["ACE"], "blockedActions": [],
            "staging": {"root": str(self.stage), "indexPath": str(stage_index_path)},
            "bootstrapPlan": {
                "path": str(self.discovery_plan_path),
                "sha256": digest(self.discovery_plan_path),
            },
        }
        state_path = self.stage / orchestrator.STATE_NAME
        state = {
            "phase": "api-repaired",
            "repairPlanPath": result["repairPlanPath"],
            "lastStageIndexSha256": digest(stage_index_path),
        }
        write_json(state_path, state)
        (self.stage / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"")
        finalized_path = self.stage / "finalized-bound-bootstrap-plan.json"
        with (
            patch.object(orchestrator, "ROOT", self.root),
            patch.object(orchestrator, "verify_toolchain_binding", return_value=None),
            patch.object(orchestrator, "_load_runtime", return_value=(orchestration, state)),
            patch.object(
                orchestrator,
                "confined_stage_path",
                side_effect=lambda _root, path, _label: Path(path).resolve(),
            ),
            patch.object(
                orchestrator,
                "_verify_completed_api_repair_artifacts",
                return_value=(
                    {}, result, {}, copy.deepcopy(manual_bound["apiRepairEvidence"])
                ),
            ),
        ):
            finalized = orchestrator.finalize_bound_plan(
                orchestration_path, state_path, finalized_path
            )
        self.assertEqual(finalized["status"], "complete")
        finalized_plan = json.loads(finalized_path.read_text(encoding="utf-8"))
        self.assertEqual(
            finalized_plan["actions"][0]["documentedSourceGaps"],
            result["reviewedDocumentedGaps"],
        )
        self.assertEqual(
            finalized_plan["apiRepairEvidence"], manual_bound["apiRepairEvidence"]
        )
        with self.patched_apply():
            report = bootstrap.apply_plan(finalized_path, self.apply_report)
        self.assertEqual(report["appliedFrames"], 1)

    def test_rehashed_arbitrary_resolution_evidence_is_rejected(self) -> None:
        bound_path = self.build_fixture()
        self._rehash_semantic_tamper(bound_path, evidence_sha="0" * 64)
        before = self.index.read_bytes()
        with self.patched_apply(), self.assertRaisesRegex(
            bootstrap.ApplyPlanError, "evidence digest drifted"
        ):
            bootstrap.apply_plan(bound_path, self.apply_report)
        self.assertEqual(self.index.read_bytes(), before)
        self.assert_no_formal_history()

    def test_rehashed_invalid_raw_payload_envelope_is_rejected(self) -> None:
        bound_path = self.build_fixture()
        self._rehash_semantic_tamper(
            bound_path,
            raw_payload=b'{"code":-1,"msg":"forged"}',
        )
        with self.patched_apply(), self.assertRaisesRegex(
            bootstrap.ApplyPlanError, "payload envelope is invalid"
        ):
            bootstrap.apply_plan(bound_path, self.apply_report)
        self.assert_no_formal_history()

    def test_response_artifact_symlink_or_reparse_is_rejected(self) -> None:
        bound_path = self.build_fixture()
        bound = json.loads(bound_path.read_text(encoding="utf-8"))
        result = json.loads(
            Path(bound["apiRepairEvidence"]["apiReportPath"]).read_text(
                encoding="utf-8"
            )
        )
        response = Path(result["jobReports"][0]["responseArtifactPath"])
        target = response.with_name("real-response.json")
        response.replace(target)
        try:
            os.symlink(target, response)
        except OSError as error:
            self.skipTest(f"symlink creation is unavailable: {error}")
        with self.patched_apply(), self.assertRaisesRegex(
            bootstrap.ApplyPlanError, "symlink/reparse"
        ):
            bootstrap.apply_plan(bound_path, self.apply_report)
        self.assert_no_formal_history()

    def test_bound_plan_non_gap_delta_is_rejected_even_with_valid_artifacts(self) -> None:
        bound_path = self.build_fixture()
        bound = json.loads(bound_path.read_text(encoding="utf-8"))
        bound["actions"][0]["kind"] = "extend_1m_prefix"
        write_json(bound_path, bound)
        with self.patched_apply(), self.assertRaisesRegex(
            bootstrap.ApplyPlanError, "differs from discovery"
        ):
            bootstrap.apply_plan(bound_path, self.apply_report)
        self.assert_no_formal_history()

    def test_reviewed_gap_with_two_source_segment_owners_is_rejected(self) -> None:
        bound_path = self.build_fixture(duplicate_owner=True)
        with self.patched_apply(), self.assertRaisesRegex(
            bootstrap.ApplyPlanError, "overlapping discovery source segments|one exact source segment"
        ):
            bootstrap.apply_plan(bound_path, self.apply_report)
        self.assert_no_formal_history()

    def test_reviewed_gap_containing_required_event_is_rejected(self) -> None:
        bound_path = self.build_fixture(event_inside_gap=True)
        with self.patched_apply(), self.assertRaisesRegex(
            bootstrap.ApplyPlanError, "exact internal residual"
        ):
            bootstrap.apply_plan(bound_path, self.apply_report)
        self.assert_no_formal_history()


if __name__ == "__main__":
    unittest.main()
