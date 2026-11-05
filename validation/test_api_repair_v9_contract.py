from __future__ import annotations

import copy
import hashlib
import json
import sys
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import api_repair_v9_contract as graph  # noqa: E402


def _synthetic_superseded_source_audit() -> dict:
    projections = []
    for index, base in enumerate(("REJECTA", "REJECTB", "REJECTC"), start=1):
        start = index * 600_000
        end = start + 60_000
        rule = {
            "baseSymbol": base,
            "start": graph.iso_ms(start),
            "end": graph.iso_ms(end),
            "originalContractSource": "binance_spot",
            "originalAdapterSource": "binance_spot",
            "originalMarketSymbol": f"{base}USDT",
            "replacementContractSource": "okx_spot",
            "replacementAdapterSource": "okx",
            "replacementMarketSymbol": f"{base}-USDT",
            "priceFactor": "1",
        }
        projections.append(
            {
                "overrideId": f"{index:064x}",
                "baseSymbol": base,
                "originalGapId": f"{index + 10:064x}",
                "start": rule["start"],
                "end": rule["end"],
                "rejectedRule": rule,
                "side": "previous",
                "requestId": f"{index + 20:064x}",
                "canonicalUrl": f"https://example.invalid/{base}/{start}",
                "original": {
                    "timestampMs": start - 60_000,
                    "open": "100", "high": "100", "low": "100",
                    "close": "100", "volume": "1",
                },
                "replacement": {
                    "timestampMs": start - 60_000,
                    "open": "102", "high": "102", "low": "102",
                    "close": "102", "volume": "1",
                },
                "fieldRatios": {
                    "open": "0.02", "high": "0.02", "low": "0.02",
                    "close": "0.02",
                },
                "maximumRatio": "0.02",
                "threshold": "0.01",
                "disposition": graph.SUPERSEDED_COLLECTION_DISPOSITION,
            }
        )
    previous = {
        "schemaVersion": graph.SOURCE_OVERRIDE_PREVIOUS_SUPERSEDED_COLLECTION_SCHEMA,
        "status": "failed",
        "manifest": {
            "path": "C:/frozen/retry00.manifest.json",
            "sha256": "a" * 64,
            "bytes": 10,
            "manifestSha256": "b" * 64,
        },
        "evidenceRoot": "C:/frozen/retry00",
        "closedInventory": {
            "rawFiles": 93,
            "receiptFiles": 93,
            "files": 186,
            "bytes": 186,
            "treeSha256": "c" * 64,
        },
        "error": graph.PREVIOUS_SUPERSEDED_COLLECTION_ERROR,
        "failedRequestId": "d" * 64,
        "artifactsAdopted": False,
    }
    return {
        "schemaVersion": graph.SOURCE_OVERRIDE_SUPERSEDED_COLLECTION_SCHEMA,
        "status": "failed",
        "failurePhase": graph.SUPERSEDED_COLLECTION_FAILURE_PHASE,
        "manifest": {
            "path": "C:/frozen/retry01.manifest.json",
            "sha256": "e" * 64,
            "bytes": 20,
            "manifestSha256": "f" * 64,
        },
        "evidenceRoot": "C:/frozen/retry01",
        "closedInventory": {
            "rawFiles": 93,
            "receiptFiles": 93,
            "files": 186,
            "bytes": 372,
            "treeSha256": "9" * 64,
        },
        "collectionAttemptId": "8" * 64,
        "collectionCompletedRequests": 93,
        "totalRequests": 93,
        "publishedArtifacts": {
            "report": False, "overrideContract": False, "bundle": False,
        },
        "error": graph.SUPERSEDED_COLLECTION_ERROR,
        "failedBoundaryProjections": projections,
        "failedBoundaryProjectionsSha256": graph.sha256_json(projections),
        "supersedesPreviousCollectionAttempt": previous,
        "artifactsAdopted": False,
    }


def _synthetic_superseded_ton_audit() -> dict:
    projection = {
        "requestId": "1" * 64,
        "canonicalUrl": (
            "https://api.bybit.com/v5/market/instruments-info"
            "?category=linear&symbol=TONUSDT"
        ),
        "responseArtifact": {
            "path": "C:/frozen/ton/raw/identity.json.raw",
            "sha256": "2" * 64,
            "bytes": 986,
            "httpStatus": 200,
        },
        "receiptArtifact": {
            "path": "C:/frozen/ton/receipts/identity.receipt.json",
            "sha256": "3" * 64,
            "bytes": 840,
        },
        "envelope": {
            "retCode": 0,
            "retMsg": "OK",
            "category": "linear",
            "responseTimeMs": 1_786_771_974_560,
        },
        "identity": {
            "symbol": "TONUSDT",
            "baseCoin": "TON",
            "quoteCoin": "USDT",
            "settleCoin": "USDT",
            "contractType": "LinearPerpetual",
            "status": graph.TON_BUSINESS_EXPECTED_STATUS,
            "launchTimeMs": graph.TON_BUSINESS_EXPECTED_LAUNCH_MS,
            "deliveryTimeMs": graph.TON_BUSINESS_EXPECTED_DELIVERY_MS,
            "isPreListing": False,
        },
        "chronology": {
            "maxGapEndExclusiveMs": 1_687_472_340_000,
            "allGapEndsBeforeLaunch": True,
            "launchBeforeDelivery": True,
            "deliveryBeforeResponse": True,
        },
        "validatorExpectation": {"status": "Trading"},
        "disposition": "unresolved-review-required",
    }
    return {
        "schemaVersion": graph.TON_BUSINESS_SUPERSEDED_COLLECTION_SCHEMA,
        "status": "failed",
        "failurePhase": graph.TON_BUSINESS_SUPERSEDED_FAILURE_PHASE,
        "manifest": {
            "path": "C:/frozen/ton.manifest.json",
            "sha256": "4" * 64,
            "bytes": 25_529,
            "manifestSha256": "5" * 64,
        },
        "evidenceRoot": "C:/frozen/ton",
        "closedInventory": {
            "rawFiles": 26,
            "receiptFiles": 26,
            "files": 52,
            "bytes": 26_451,
            "treeSha256": "6" * 64,
        },
        "collectionCompletedRequests": 26,
        "totalRequests": 26,
        "publishedArtifacts": {
            "report": False,
            "policyContract": False,
            "bundle": False,
        },
        "error": graph.TON_BUSINESS_SUPERSEDED_ERROR,
        "identityFailureProjection": projection,
        "identityFailureProjectionSha256": graph.sha256_json(projection),
        "artifactsAdopted": False,
    }


class ApiRepairV9ContractTests(unittest.TestCase):
    def setUp(self) -> None:
        for name, value in (
            ("DEFAULT_SOURCE_OVERRIDE_POLICY_SHA256", "5" * 64),
            ("DEFAULT_SOURCE_OVERRIDE_COUNT", 1),
            ("DEFAULT_SOURCE_OVERRIDE_MINUTES", 2),
            ("DEFAULT_EVIDENCE_PRESENT_JOBS", 1),
        ):
            patcher = mock.patch.object(graph, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_ton_superseded_closed_identity_lineage_is_exact(self) -> None:
        audit = _synthetic_superseded_ton_audit()
        validated = graph._validate_ton_business_superseded_collection(
            audit, production_scope=False
        )
        self.assertEqual(
            validated["identityFailureProjection"]["identity"]["status"],
            "Closed",
        )
        self.assertFalse(validated["artifactsAdopted"])
        self.assertEqual(
            validated["publishedArtifacts"],
            {"report": False, "policyContract": False, "bundle": False},
        )

    def test_ton_superseded_lineage_tamper_is_rejected(self) -> None:
        base = _synthetic_superseded_ton_audit()
        values: list[tuple[str, dict]] = []
        forged = copy.deepcopy(base)
        forged["identityFailureProjection"]["identity"]["status"] = "Trading"
        forged["identityFailureProjectionSha256"] = graph.sha256_json(
            forged["identityFailureProjection"]
        )
        values.append(("old-status", forged))
        forged = copy.deepcopy(base)
        forged["identityFailureProjection"]["identity"]["launchTimeMs"] = 0
        forged["identityFailureProjectionSha256"] = graph.sha256_json(
            forged["identityFailureProjection"]
        )
        values.append(("zero-launch", forged))
        forged = copy.deepcopy(base)
        forged["publishedArtifacts"]["bundle"] = True
        values.append(("formal-artifact", forged))
        forged = copy.deepcopy(base)
        forged["artifactsAdopted"] = True
        values.append(("adopted", forged))
        for label, candidate in values:
            with self.subTest(case=label):
                with self.assertRaises(graph.V9ContractGraphError):
                    graph._validate_ton_business_superseded_collection(
                        candidate, production_scope=False
                    )

    def fixture(self) -> tuple[dict, dict, dict, dict]:
        discovery = {
            "schemaVersion": "full-history-bootstrap-plan-v1",
            "actions": [{
                "baseSymbol": "ABC",
                "status": "ready",
                "sourceSegments": [{
                    "source": "binance",
                    "marketSymbol": "ABCUSDT",
                    "priceFactor": 1.0,
                    "start": graph.iso_ms(0),
                    "end": graph.iso_ms(180_000),
                }],
                "requiredEventMinutes": [],
                "documentedSourceGaps": [],
            }],
        }
        stage_root = Path("C:/canonical-v9-stage")
        orchestration = {
            "readyBases": ["ABC"],
            "bootstrapPlan": {
                "schemaVersion": discovery["schemaVersion"],
                "sha256": "d" * 64,
            },
            "formalHistory": {"indexSha256": "f" * 64},
            "toolchain": {"bundleSha256": "e" * 64},
            "staging": {"root": str(stage_root)},
            "documentedSourceGaps": [],
            "boundedApiRepairs": [],
        }
        raw_core = {
            "baseSymbol": "ABC",
            "kind": "internal",
            "startMs": 0,
            "endExclusiveMs": 120_000,
            "start": graph.iso_ms(0),
            "end": graph.iso_ms(120_000),
            "minutes": 2,
            "rawPreviousMs": -60_000,
            "rawFollowingMs": 120_000,
            "rawPrevious": graph.iso_ms(-60_000),
            "rawFollowing": graph.iso_ms(120_000),
        }
        raw = {**raw_core, "gapId": graph.sha256_json(raw_core)}
        discovery_segments = graph._normalized_discovery_segments(
            discovery["actions"][0], "ABC"
        )
        _segment, original_piece = graph._expected_original_piece(
            "ABC", raw, discovery_segments
        )
        original_requests = graph._partition_piece({
            **original_piece,
            "priceFactor": "1",
        })
        original_job_ids = []
        for page_index, request in enumerate(original_requests):
            core = {
                "baseSymbol": "ABC",
                "gapId": raw["gapId"],
                "gapKind": "internal",
                "sourcePieceId": original_piece["sourcePieceId"],
                "pageIndex": page_index,
                "contractSource": request["contractSource"],
                "source": request["source"],
                "marketSymbol": request["marketSymbol"],
                "priceFactor": 1.0,
                "start": request["start"],
                "end": request["end"],
                "startIso": graph.iso_ms(request["start"]),
                "endInclusiveIso": graph.iso_ms(request["end"]),
                "endExclusive": request["end"] + graph.INTERVAL_MS,
                "endExclusiveIso": graph.iso_ms(
                    request["end"] + graph.INTERVAL_MS
                ),
                "canonicalUrl": request["canonicalUrl"],
                "authorizationStatus": "review-required",
            }
            original_job_ids.append(graph.sha256_json(core))

        replacement_piece = {
            "contractSource": "bybit",
            "source": "bybit",
            "marketSymbol": "ABCUSDT",
            "priceFactor": "1",
            "startMs": 0,
            "endExclusiveMs": 120_000,
        }
        replacement_request = graph._partition_piece(replacement_piece)[0]
        candidate = {"rows": 2, "coverage": [0, 60_000]}
        identity = {"symbol": "ABCUSDT", "venue": "bybit"}
        boundary = {
            "previous": {"maximumRatio": "0"},
            "following": {"maximumRatio": "0"},
            "maximumRatio": "0",
        }
        override_without_id = {
            "baseSymbol": "ABC",
            "originalGapId": raw["gapId"],
            "originalSourcePieceId": original_piece["sourcePieceId"],
            "originalJobIds": original_job_ids,
            "originalGapKind": "internal",
            "originalSegmentIndex": 0,
            "originalContractSource": "binance",
            "originalAdapterSource": "binance",
            "originalMarketSymbol": "ABCUSDT",
            "startMs": 0,
            "endExclusiveMs": 120_000,
            "start": graph.iso_ms(0),
            "end": graph.iso_ms(120_000),
            "minutes": 2,
            "replacementContractSource": "bybit",
            "replacementAdapterSource": "bybit",
            "replacementMarketSymbol": "ABCUSDT",
            "priceFactor": "1",
            "requiredEventIntersection": [],
        }
        override_id = graph.sha256_json({**override_without_id, "review": "fixture"})
        override = {
            "overrideId": override_id,
            **override_without_id,
            "identityEvidenceSha256": graph.sha256_json(identity),
            "candidateEvidenceSha256": graph.sha256_json(candidate),
            "boundaryEvidence": boundary,
        }
        artifact = {
            "artifactId": "a" * 64,
            "kind": "repair-candles",
            "contractSource": "bybit",
            "source": "bybit",
            "marketSymbol": "ABCUSDT",
            "canonicalUrl": replacement_request["canonicalUrl"],
            "httpStatus": 200,
            "rawPath": str(stage_root / "evidence/raw.json"),
            "rawBytes": 20,
            "rawSha256": "9" * 64,
            "receiptPath": str(stage_root / "evidence/raw.receipt.json"),
            "receiptBytes": 30,
            "receiptSha256": "8" * 64,
            "envelope": {
                "venue": "bybit", "businessStatus": "success", "payloadRows": 2
            },
            "normalizedRows": 2,
            "normalizedRowsSha256": "7" * 64,
        }
        evidence_job = {
            "evidenceStatus": "evidence-present",
            "networkEligible": False,
            "maximumHttpAttempts": 0,
            "artifactId": artifact["artifactId"],
            "overrideId": override_id,
            "contractSource": "bybit",
            "source": "bybit",
            "marketSymbol": "ABCUSDT",
            "priceFactor": "1",
            "startMs": 0,
            "endInclusiveMs": 60_000,
            "endExclusiveMs": 120_000,
            "canonicalUrl": replacement_request["canonicalUrl"],
            "evidenceArtifact": {
                "artifactId": artifact["artifactId"],
                "path": artifact["rawPath"],
                "sha256": artifact["rawSha256"],
                "bytes": artifact["rawBytes"],
                "receiptPath": artifact["receiptPath"],
                "receiptSha256": artifact["receiptSha256"],
                "normalizedRows": 2,
                "normalizedRowsSha256": artifact["normalizedRowsSha256"],
            },
        }
        superseded = {
            "frozenV8Plan": {
                "path": "C:/frozen/v8-plan.json",
                "sha256": "1" * 64,
                "bytes": 100,
                "schemaVersion": "full-history-api-repair-plan-v8",
                "status": "review-required",
                "contractSha256": "2" * 64,
            },
            "frozenV8IncompleteResult": {
                "path": "C:/frozen/v8-result.json",
                "sha256": "3" * 64,
                "bytes": 200,
                "schemaVersion": "full-history-api-repair-result-v8",
                "status": "incomplete",
                "contractSha256": "2" * 64,
                "executionId": "4" * 64,
                "historyIndexStateCommitted": False,
                "repairPlanSha256": "1" * 64,
            },
        }
        override_contract = {
            "schemaVersion": graph.SOURCE_OVERRIDE_CONTRACT_SCHEMA,
            "resolutionKind": "reviewed-source-override",
            "policySha256": "5" * 64,
            "overrides": [copy.deepcopy(override)],
            "evidencePresentJobs": [copy.deepcopy(evidence_job)],
            "counts": {
                "overrides": 1,
                "minutes": 2,
                "evidencePresentJobs": 1,
                "requiredEventIntersections": 0,
            },
        }
        evidence_override = {
            "overrideId": override_id,
            "baseSymbol": "ABC",
            "start": graph.iso_ms(0),
            "end": graph.iso_ms(120_000),
            "identityEvidence": identity,
            "identityEvidenceSha256": graph.sha256_json(identity),
            "candidateEvidence": candidate,
            "candidateEvidenceSha256": graph.sha256_json(candidate),
        }
        inner_report = {
            "schemaVersion": graph.SOURCE_OVERRIDE_REPORT_SCHEMA,
            "status": "verified",
            "collectionAttemptId": "6" * 64,
            "manifest": {},
            "bindings": superseded,
            "policy": {"policySha256": "5" * 64},
            "identityBoundaries": [],
            "supersedesCollectionAttempt": _synthetic_superseded_source_audit(),
            "artifacts": [artifact],
            "overrides": [evidence_override],
            "counts": {
                "overrides": 1,
                "repairCandleArtifacts": 1,
                "expectedMinutes": 2,
                "missingMinutes": 0,
                "extraMinutes": 0,
                "duplicateMinutes": 0,
                "eventIntersections": 0,
            },
            "overrideContract": override_contract,
            "overrideContractSha256": graph.sha256_json(override_contract),
        }
        source_evidence = {
            "schemaVersion": graph.SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA,
            "status": "verified",
            "reportSha256": graph.sha256_json(inner_report),
            "report": inner_report,
        }
        source_file_sha = graph.sha256_json(source_evidence)

        effective = graph._effective_segments(
            "ABC", discovery_segments, [override], source_file_sha
        )
        pieces = graph._split_gap("ABC", raw, effective, orchestration)
        self.assertEqual(len(pieces), 1)
        piece = pieces[0]
        request = graph._partition_piece(piece)[0]
        job_core = {
            "baseSymbol": "ABC",
            "gapId": raw["gapId"],
            "gapKind": "internal",
            "sourcePieceId": piece["sourcePieceId"],
            "pageIndex": 0,
            "contractSource": request["contractSource"],
            "source": request["source"],
            "marketSymbol": request["marketSymbol"],
            "priceFactor": request["priceFactor"],
            "start": request["start"],
            "end": request["end"],
            "startIso": graph.iso_ms(request["start"]),
            "endInclusiveIso": graph.iso_ms(request["end"]),
            "endExclusive": request["end"] + graph.INTERVAL_MS,
            "endExclusiveIso": graph.iso_ms(request["end"] + graph.INTERVAL_MS),
            "canonicalUrl": request["canonicalUrl"],
            "authorizationStatus": "reviewed-source-override",
            "sourceOverrideId": override_id,
            "jobPurpose": "repair",
            "businessUnavailablePolicyId": None,
            "evidenceOnly": False,
            "expectedBusinessError": None,
        }
        job_id = graph.sha256_json(job_core)
        cache_root = Path("C:/canonical-v9-cache")
        cache_key = hashlib.sha256(request["canonicalUrl"].encode()).hexdigest()
        job = {
            **job_core,
            "jobId": job_id,
            "cacheKey": cache_key,
            "cachePath": str(cache_root / f"{cache_key}.json"),
            "cacheStatus": "absent",
            "evidenceStatus": "evidence-present",
            "evidenceArtifact": copy.deepcopy(evidence_job["evidenceArtifact"]),
            "networkEligible": False,
            "maximumAttempts": 0,
        }
        override_scope = [{
            "sourcePieceId": piece["sourcePieceId"],
            "sourceOverrideId": override_id,
            "baseSymbol": "ABC",
            "gapId": raw["gapId"],
            "start": piece["start"],
            "end": piece["end"],
            "contractSource": "bybit",
            "source": "bybit",
            "marketSymbol": "ABCUSDT",
            "priceFactor": "1",
        }]
        histories = [{
            "baseSymbol": "ABC",
            "path": str(stage_root / "public/data/history/ABC/1m.json"),
            "sha256": "6" * 64,
            "bytes": 2,
            "count": 0,
        }]
        contract = {
            "schemaVersion": graph.SCHEMA,
            "bindings": {
                "orchestration": {
                    "path": str(stage_root / "orchestration-plan.json"),
                    "sha256": "a" * 64,
                },
                "toolchainBundleSha256": "e" * 64,
                "bootstrapPlanSha256": "d" * 64,
                "formalIndexSha256": "f" * 64,
                "state": {},
                "stageIndex": {},
                "archiveReport": {},
                "archiveCacheLock": {},
                "histories": histories,
                "marketCacheRoot": str(cache_root),
                "reviewedSourceOverrideEvidence": {
                    "path": str(stage_root / "override-report.json"),
                    "sha256": source_file_sha,
                    "bytes": 1000,
                    "schemaVersion": graph.SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA,
                    "reportSha256": source_evidence["reportSha256"],
                    "overrideContractSha256": inner_report["overrideContractSha256"],
                },
                "businessUnavailableEvidence": None,
                "supersededV8": superseded,
            },
            "frameAudits": [{
                "baseSymbol": "ABC",
                "existingRows": 0,
                "rawGapRanges": 1,
                "rawGapMinutes": 2,
                "documentedGapRanges": 0,
                "documentedGapMinutes": 0,
                "actionableGapRanges": 1,
                "actionableGapMinutes": 2,
                "requiredEventMinutes": [],
                "discoverySourceSegments": discovery_segments,
                "effectiveSourceSegments": effective,
                "sourceOverrideIds": [override_id],
                "sourceOverrideMinutes": 2,
                "businessUnavailablePolicyIds": [],
                "continuityAudit": {},
            }],
            "rawGaps": [raw],
            "documentedExclusions": [],
            "actionableGaps": [copy.deepcopy(raw)],
            "sourceOverrides": [copy.deepcopy(override)],
            "businessUnavailablePolicies": [],
            "sourcePieces": pieces,
            "jobs": [job],
            "scope": {
                "reviewRequired": True,
                "preauthorizedSourcePieces": 0,
                "unreviewedSourcePieces": [],
                "unreviewedScopeSha256": graph.sha256_json([]),
                "reviewedSourceOverridePieces": override_scope,
                "sourceOverrideScopeSha256": graph.sha256_json(override_scope),
                "businessProbeJobs": [],
                "businessProbeScopeSha256": graph.sha256_json([]),
            },
            "counts": {
                "historyFrames": 1,
                "historyBytes": 2,
                "historyRows": 0,
                "rawGapRanges": 1,
                "rawGapMinutes": 2,
                "documentedGapRanges": 0,
                "documentedGapMinutes": 0,
                "actionableGapRanges": 1,
                "actionableGapMinutes": 2,
                "sourceOverrides": 1,
                "sourceOverrideMinutes": 2,
                "businessUnavailablePolicies": 0,
                "businessUnavailableMinutes": 0,
                "effectiveSourceSegments": 2,
                "sourcePieces": 1,
                "logicalApiPages": 1,
                "apiRequestJobs": 1,
                "networkEligibleJobs": 0,
                "networkIneligibleJobs": 1,
                "globalCachePresentJobs": 0,
                "evidencePresentJobs": 1,
                "ordinaryNetworkJobs": 0,
                "businessProbeNetworkJobs": 0,
                "physicalHttpAttemptUpperBound": 0,
                "jobsByContractSource": {"bybit": 1},
                "jobsByAdapterSource": {"bybit": 1},
                "jobsByCacheStatus": {"absent": 1},
                "jobsByEvidenceStatus": {"evidence-present": 1},
                "jobsByPurpose": {"repair": 1},
            },
        }
        return contract, discovery, orchestration, source_evidence

    def test_production_source_override_scope_constants_are_retry02(self) -> None:
        self.assertEqual(
            graph.PRODUCTION_SOURCE_OVERRIDE_POLICY_SHA256,
            "e94cccf9d70c2e4f3f9701fb837021af70eed01639487a3336134e8b5f563a63",
        )
        self.assertEqual(graph.SOURCE_OVERRIDE_REPORT_SCHEMA.rsplit("-", 1)[-1], "v3")
        self.assertEqual(graph.DEFAULT_SOURCE_IDENTITY_ARTIFACTS, 5)
        self.assertEqual(graph.DEFAULT_SOURCE_BOUNDARY_ARTIFACTS, 34)
        self.assertEqual(graph.DEFAULT_SOURCE_CANDLE_ARTIFACTS, 79)
        self.assertEqual(graph.DEFAULT_SOURCE_ARTIFACTS, 84)
        self.assertEqual(graph.DEFAULT_ORIGINAL_JOBS_SUPERSEDED, 112)
        self.assertEqual(
            graph.PRODUCTION_FAILED_BOUNDARY_PROJECTIONS_SHA256,
            "dc9a9dac3806e4d1bc04f7c0943a17688163d7c8f404d2b047d6d5afd3b8728b",
        )

    def test_source_override_rebuilds_effective_graph_and_zero_network_budget(self) -> None:
        contract, discovery, orchestration, evidence = self.fixture()
        context = graph.validate_v9_contract_graph(
            contract, discovery, orchestration, evidence
        )
        self.assertEqual(context["counts"]["evidencePresentJobs"], 1)
        self.assertEqual(context["counts"]["physicalHttpAttemptUpperBound"], 0)
        self.assertEqual(
            context["effectiveSourceSegmentsByBase"]["ABC"][0]["provenance"]["kind"],
            "reviewed-source-override",
        )

    def test_ustc_spot_status_requires_exact_trading_during_replay(self) -> None:
        graph._require_ustc_spot_trading_status({"status": "Trading"})
        for status in ("Closed", "", "trading", None):
            with self.subTest(status=status):
                with self.assertRaisesRegex(
                    graph.V9ContractGraphError, "exact Trading"
                ):
                    graph._require_ustc_spot_trading_status({"status": status})

    def test_superseded_retry01_projection_is_recomputed_and_chain_bound(self) -> None:
        audit = _synthetic_superseded_source_audit()
        validated = graph._validate_superseded_source_collection_audit(
            audit, production_scope=False
        )
        self.assertEqual(len(validated["failedBoundaryProjections"]), 3)
        for label, mutate in (
            (
                "ratio",
                lambda item: item["failedBoundaryProjections"][0][
                    "fieldRatios"
                ].__setitem__("open", "0.03"),
            ),
            (
                "rule",
                lambda item: item["failedBoundaryProjections"][0][
                    "rejectedRule"
                ].__setitem__("baseSymbol", "EVIL"),
            ),
            (
                "previous tree",
                lambda item: item["supersedesPreviousCollectionAttempt"][
                    "closedInventory"
                ].__setitem__("files", 185),
            ),
        ):
            with self.subTest(label=label):
                forged = copy.deepcopy(audit)
                mutate(forged)
                forged["failedBoundaryProjectionsSha256"] = graph.sha256_json(
                    forged["failedBoundaryProjections"]
                )
                with self.assertRaises(graph.V9ContractGraphError):
                    graph._validate_superseded_source_collection_audit(
                        forged, production_scope=False
                    )

    def test_rehashed_override_piece_or_job_owner_is_rejected(self) -> None:
        contract, discovery, orchestration, evidence = self.fixture()
        contract["jobs"][0]["marketSymbol"] = "EVILUSDT"
        with self.assertRaisesRegex(graph.V9ContractGraphError, "owner|coverage"):
            graph.validate_v9_contract_graph(contract, discovery, orchestration, evidence)

        contract, discovery, orchestration, evidence = self.fixture()
        contract["sourcePieces"][0]["startMs"] += graph.INTERVAL_MS
        with self.assertRaisesRegex(graph.V9ContractGraphError, "source pieces"):
            graph.validate_v9_contract_graph(contract, discovery, orchestration, evidence)

    def test_evidence_present_cannot_be_relabelled_cache_or_network(self) -> None:
        contract, discovery, orchestration, evidence = self.fixture()
        contract["jobs"][0]["networkEligible"] = True
        contract["jobs"][0]["maximumAttempts"] = 8
        contract["counts"]["networkEligibleJobs"] = 1
        contract["counts"]["physicalHttpAttemptUpperBound"] = 8
        with self.assertRaisesRegex(graph.V9ContractGraphError, "eligibility|budget"):
            graph.validate_v9_contract_graph(contract, discovery, orchestration, evidence)

    def test_raw_replay_distinguishes_strict_empty_and_okx_51001(self) -> None:
        job = {
            "jobId": "a" * 64,
            "canonicalUrl": "https://api.binance.com/api/v3/klines?symbol=ABCUSDT&interval=1m&startTime=0&endTime=59999&limit=1000",
            "source": "binance_spot",
            "priceFactor": "1",
            "start": 0,
            "endExclusive": 60_000,
            "networkEligible": True,
            "maximumAttempts": 8,
            "evidenceOnly": False,
            "expectedBusinessError": None,
            "evidenceStatus": "absent",
        }
        raw = b"[]"
        artifact = {
            "path": "C:/stage/raw/a.json",
            "sha256": hashlib.sha256(raw).hexdigest(),
            "bytes": len(raw),
            "bodySha256": hashlib.sha256(raw).hexdigest(),
            "bodyBytes": len(raw),
            "httpStatus": 200,
            "captureKind": "network-attempt",
            "attemptNumber": 1,
        }
        report = {
            "jobId": job["jobId"],
            "canonicalUrl": job["canonicalUrl"],
            "classification": "strict-empty",
            "ledgerAttemptCount": 1,
            "parsedPayloadRows": 0,
            "clippedRows": 0,
            "returnedRows": 0,
            "returnedMinuteRanges": [],
            "normalizedRowsSha256": graph.sha256_json([]),
            "businessEnvelope": {
                "status": "success", "venue": "binance_spot",
                "code": "list-payload", "message": "",
            },
            "rawArtifact": artifact,
        }
        graph.validate_v9_job_artifact(job, report, raw)
        forged = copy.deepcopy(report)
        nonempty = json.dumps([[0, "1", "1", "1", "1", "1"]]).encode()
        forged["rawArtifact"].update({
            "sha256": hashlib.sha256(nonempty).hexdigest(),
            "bodySha256": hashlib.sha256(nonempty).hexdigest(),
            "bytes": len(nonempty),
            "bodyBytes": len(nonempty),
        })
        with self.assertRaisesRegex(graph.V9ContractGraphError, "raw-body replay"):
            graph.validate_v9_job_artifact(job, forged, nonempty)

        okx_job = {
            **job,
            "jobId": "b" * 64,
            "canonicalUrl": "https://www.okx.com/api/v5/market/history-candles?instId=TON-USDT-SWAP&bar=1m&before=60000&after=-1&limit=300",
            "source": "okx",
            "evidenceOnly": True,
            "expectedBusinessError": {
                "venue": "okx", "code": "51001", "message": "Instrument ID does not exist",
            },
            "maximumAttempts": 1,
        }
        error_raw = json.dumps({
            "code": "51001", "msg": "Instrument ID does not exist", "data": []
        }, separators=(",", ":")).encode()
        error_report = copy.deepcopy(report)
        error_report.update({
            "jobId": okx_job["jobId"],
            "canonicalUrl": okx_job["canonicalUrl"],
            "classification": "business-error",
            "businessEnvelope": okx_job["expectedBusinessError"],
        })
        error_report["rawArtifact"].update({
            "sha256": hashlib.sha256(error_raw).hexdigest(),
            "bodySha256": hashlib.sha256(error_raw).hexdigest(),
            "bytes": len(error_raw),
            "bodyBytes": len(error_raw),
        })
        graph.validate_v9_job_artifact(okx_job, error_report, error_raw)
        error_report["classification"] = "strict-empty"
        with self.assertRaises(graph.V9ContractGraphError):
            graph.validate_v9_job_artifact(okx_job, error_report, error_raw)

    def test_business_candidate_artifact_replays_exact_envelope(self) -> None:
        raw = b"[]"
        candidate = {
            "contractSource": "binance_spot",
            "adapterSource": "binance_spot",
            "marketSymbol": "ABCUSDT",
            "priceFactor": "1",
            "canonicalUrl": (
                "https://api.binance.com/api/v3/klines?symbol=ABCUSDT&interval=1m"
                "&startTime=0&endTime=59999&limit=1000"
            ),
            "classification": "strict-empty",
            "responseArtifact": {
                "path": "C:/evidence/candidate.json",
                "sha256": hashlib.sha256(raw).hexdigest(),
                "bytes": len(raw),
                "httpStatus": 200,
                "envelope": {
                    "status": "success", "venue": "binance_spot",
                    "code": "list-payload", "message": "",
                },
            },
        }
        replay = graph.validate_v9_business_candidate_artifact(candidate, raw)
        self.assertEqual(replay["classification"], "strict-empty")
        forged = copy.deepcopy(candidate)
        forged["responseArtifact"]["envelope"]["code"] = "0"
        with self.assertRaisesRegex(graph.V9ContractGraphError, "raw replay"):
            graph.validate_v9_business_candidate_artifact(forged, raw)

        error_raw = json.dumps({
            "code": "51001", "msg": "Instrument ID does not exist", "data": []
        }, separators=(",", ":")).encode()
        error = copy.deepcopy(candidate)
        error.update({
            "contractSource": "okx",
            "adapterSource": "okx",
            "marketSymbol": "TON-USDT-SWAP",
            "canonicalUrl": (
                "https://www.okx.com/api/v5/market/history-candles"
                "?instId=TON-USDT-SWAP&bar=1m&before=60000&after=-1&limit=300"
            ),
            "classification": "business-error",
        })
        error["responseArtifact"] = {
            "path": "C:/evidence/ton-51001.json",
            "sha256": hashlib.sha256(error_raw).hexdigest(),
            "bytes": len(error_raw),
            "httpStatus": 200,
            "envelope": {
                "venue": "okx", "code": "51001",
                "message": "Instrument ID does not exist",
            },
        }
        self.assertEqual(
            graph.validate_v9_business_candidate_artifact(error, error_raw)["classification"],
            "business-error",
        )

    def test_business_unavailable_scope_is_exactly_five_ton_gaps(self) -> None:
        gaps = [
            {"baseSymbol": "TON", "gapId": f"{index:064x}"}
            for index in range(1, 6)
        ]
        policies = [{"originalGapId": item["gapId"]} for item in gaps]
        graph._validate_exact_ton_probe_scope(gaps, policies)
        with self.assertRaisesRegex(
            graph.V9ContractGraphError, "exact five TON gaps"
        ):
            graph._validate_exact_ton_probe_scope(gaps, policies[:-1])
        with self.assertRaisesRegex(
            graph.V9ContractGraphError, "exact five TON gaps"
        ):
            graph._validate_exact_ton_probe_scope(
                gaps, [*policies, {"originalGapId": "f" * 64}]
            )

    def test_partial_rows_split_multiple_residuals_and_cannot_be_called_empty(self) -> None:
        raw = json.dumps([
            [60_000, "1", "1", "1", "1", "1"],
            [180_000, "1", "1", "1", "1", "1"],
        ], separators=(",", ":")).encode()
        job = {
            "jobId": "1" * 64,
            "canonicalUrl": (
                "https://api.binance.com/api/v3/klines?symbol=ABCUSDT&interval=1m"
                "&startTime=0&endTime=299999&limit=1000"
            ),
            "sourcePieceId": "2" * 64,
            "gapId": "3" * 64,
            "source": "binance_spot",
            "priceFactor": "1",
            "start": 0,
            "endExclusive": 300_000,
            "networkEligible": True,
            "maximumAttempts": 8,
            "evidenceOnly": False,
            "expectedBusinessError": None,
            "evidenceStatus": "absent",
        }
        payload = json.loads(raw)
        rows = [
            graph.builder.make_candle("binance_spot", item, 1.0)
            for item in graph.builder.market.parse_candles("binance_spot", payload)
        ]
        artifact = {
            "path": "C:/stage/attempt.json",
            "sha256": "4" * 64,
            "bytes": 100,
            "bodySha256": hashlib.sha256(raw).hexdigest(),
            "bodyBytes": len(raw),
            "httpStatus": 200,
            "captureKind": "network-attempt",
            "attemptNumber": 1,
        }
        report = {
            "jobId": job["jobId"], "canonicalUrl": job["canonicalUrl"],
            "classification": "success", "ledgerAttemptCount": 1,
            "parsedPayloadRows": 2, "clippedRows": 0, "returnedRows": 2,
            "returnedMinuteRanges": [
                {"start": graph.iso_ms(60_000), "end": graph.iso_ms(120_000), "minutes": 1},
                {"start": graph.iso_ms(180_000), "end": graph.iso_ms(240_000), "minutes": 1},
            ],
            "normalizedRowsSha256": graph.sha256_json(rows),
            "businessEnvelope": {
                "status": "success", "venue": "binance_spot",
                "code": "list-payload", "message": "",
            },
            "rawArtifact": artifact,
        }
        gap = {
            "baseSymbol": "ABC", "kind": "internal",
            "startMs": 0, "endExclusiveMs": 300_000,
        }
        piece = {
            "sourcePieceId": job["sourcePieceId"], "contractSource": "binance_spot",
            "source": "binance_spot", "marketSymbol": "ABCUSDT",
        }
        context = {
            "schemaVersion": graph.SCHEMA,
            "readyBases": ["ABC"],
            "jobIds": [job["jobId"]],
            "jobsById": {job["jobId"]: job},
            "actionableGapIds": [job["gapId"]],
            "actionableGapsById": {job["gapId"]: gap},
            "sourcePiecesById": {job["sourcePieceId"]: piece},
            "requiredEventMinutesByBase": {"ABC": []},
            "businessUnavailablePoliciesByGapId": {},
        }
        projection = graph.derive_v9_residual_gaps(
            context,
            job_evidence_by_id={job["jobId"]: report},
            raw_artifact_bytes_by_job_id={job["jobId"]: raw},
        )
        self.assertEqual(
            [(item["startMs"], item["endExclusiveMs"]) for item in projection["residualGaps"]],
            [(0, 60_000), (120_000, 180_000), (240_000, 300_000)],
        )
        fake_overlay = {
            "schemaVersion": graph.RESOLUTION_SCHEMA, "status": "reviewed",
            "repairPlanSha256": "5" * 64, "repairAuthorizationSha256": "6" * 64,
            "priorIncompleteResultPath": "C:/prior.json",
            "priorIncompleteResultSha256": "7" * 64,
            "priorIncompleteResultBytes": 1, "reviewedBy": "reviewer",
            "reviewedAt": "2026-08-15T00:00:00Z", "resolutions": [],
        }
        with self.assertRaisesRegex(graph.V9ContractGraphError, "count"):
            graph.validate_v9_resolution_graph(
                context,
                {"schemaVersion": "full-history-api-repair-result-v9", "residualGaps": projection["residualGaps"]},
                fake_overlay,
                job_evidence_by_id={job["jobId"]: report},
                raw_artifact_bytes_by_job_id={job["jobId"]: raw},
            )


if __name__ == "__main__":
    unittest.main()
