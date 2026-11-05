from __future__ import annotations

import copy
import hashlib
import sys
import unittest
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import api_repair_v8_contract as graph  # noqa: E402


class ApiRepairV8ContractGraphTests(unittest.TestCase):
    def fixture(self) -> tuple[dict, dict, dict]:
        discovery = {
            "schemaVersion": "full-history-bootstrap-plan-v1",
            "actions": [{
                "baseSymbol": "ABC",
                "status": "ready",
                "sourceSegments": [
                    {
                        "source": "binance",
                        "marketSymbol": "ABCUSDT",
                        "priceFactor": 1.0,
                        "start": graph._iso_ms(0),
                        "end": graph._iso_ms(120_000),
                    },
                    {
                        "source": "bybit_spot",
                        "marketSymbol": "ABCUSDT",
                        "priceFactor": 2.0,
                        "start": graph._iso_ms(120_000),
                        "end": graph._iso_ms(240_000),
                    },
                ],
                "requiredEventMinutes": [],
                "documentedSourceGaps": [],
            }],
        }
        stage_root = Path("C:/canonical-v8-stage")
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
            "endExclusiveMs": 240_000,
            "start": graph._iso_ms(0),
            "end": graph._iso_ms(240_000),
            "minutes": 4,
            "rawPreviousMs": -60_000,
            "rawFollowingMs": 240_000,
            "rawPrevious": graph._iso_ms(-60_000),
            "rawFollowing": graph._iso_ms(240_000),
        }
        raw = {**raw_core, "gapId": graph._sha256_json(raw_core)}
        segments = graph._normalized_source_segments(
            discovery["actions"][0], "ABC"
        )
        pieces = graph._split_gap("ABC", raw, segments, orchestration)
        cache_root = Path("C:/canonical-v8-cache")
        jobs = []
        for piece in pieces:
            for page_index, request in enumerate(graph._partition_piece(piece)):
                core = {
                    "baseSymbol": "ABC",
                    "gapId": raw["gapId"],
                    "gapKind": raw["kind"],
                    "sourcePieceId": piece["sourcePieceId"],
                    "pageIndex": page_index,
                    "contractSource": request["contractSource"],
                    "source": request["source"],
                    "marketSymbol": request["marketSymbol"],
                    "priceFactor": request["priceFactor"],
                    "start": request["start"],
                    "end": request["end"],
                    "startIso": graph._iso_ms(request["start"]),
                    "endInclusiveIso": graph._iso_ms(request["end"]),
                    "endExclusive": request["end"] + graph.INTERVAL_MS,
                    "endExclusiveIso": graph._iso_ms(
                        request["end"] + graph.INTERVAL_MS
                    ),
                    "canonicalUrl": request["canonicalUrl"],
                    "authorizationStatus": piece["authorizationStatus"],
                }
                core["jobId"] = graph._sha256_json(core)
                key = hashlib.sha256(core["canonicalUrl"].encode()).hexdigest()
                jobs.append({
                    **core,
                    "cacheKey": key,
                    "cachePath": str(cache_root / f"{key}.json"),
                    "cacheStatus": "absent",
                })
        jobs.sort(key=lambda item: (item["baseSymbol"], item["start"], item["pageIndex"]))
        unreviewed = [{
            key: copy.deepcopy(piece[key])
            for key in (
                "sourcePieceId", "baseSymbol", "gapId", "gapKind",
                "contractSource", "source", "marketSymbol", "priceFactor",
                "start", "end", "minutes", "logicalPages", "requestJobs",
            )
        } for piece in pieces]
        histories = [{
            "baseSymbol": "ABC",
            "path": str(stage_root / "public/data/history/ABC/1m.json"),
            "sha256": "1" * 64,
            "bytes": 2,
            "count": 0,
            "start": None,
            "end": None,
            "requestedStart": graph._iso_ms(0),
            "requestedEnd": graph._iso_ms(180_000),
        }]
        source_counts = Counter(item["contractSource"] for item in jobs)
        adapter_counts = Counter(item["source"] for item in jobs)
        contract = {
            "schemaVersion": graph.SCHEMA,
            "bindings": {
                "orchestration": {
                    "path": str(stage_root / "orchestration-plan.json"),
                    "sha256": "2" * 64,
                },
                "toolchainBundleSha256": "e" * 64,
                "bootstrapPlanSha256": "d" * 64,
                "formalIndexSha256": "f" * 64,
                "state": {
                    "path": str(stage_root / "orchestration-state.json"),
                    "prePlanSha256": "3" * 64,
                    "archiveProjection": {},
                },
                "stageIndex": {"path": "index", "sha256": "4" * 64, "bytes": 2},
                "archiveReport": {"path": "report", "sha256": "5" * 64, "bytes": 2},
                "archiveCacheLock": {"path": "lock", "sha256": "6" * 64, "bytes": 2},
                "histories": histories,
                "marketCacheRoot": str(cache_root),
            },
            "frameAudits": [{
                "baseSymbol": "ABC",
                "existingRows": 0,
                "rawGapRanges": 1,
                "rawGapMinutes": 4,
                "documentedGapRanges": 0,
                "actionableGapRanges": 1,
                "requiredEventMinutes": [],
                "sourceSegments": segments,
                "continuityAudit": {},
            }],
            "rawGaps": [raw],
            "documentedExclusions": [],
            "actionableGaps": [copy.deepcopy(raw)],
            "sourcePieces": pieces,
            "jobs": jobs,
            "scope": {
                "reviewRequired": True,
                "preauthorizedSourcePieces": 0,
                "unreviewedSourcePieces": unreviewed,
                "unreviewedScopeSha256": graph._sha256_json(unreviewed),
            },
            "counts": {
                "historyFrames": 1,
                "historyBytes": 2,
                "historyRows": 0,
                "rawGapRanges": 1,
                "rawGapMinutes": 4,
                "documentedGapRanges": 0,
                "documentedGapMinutes": 0,
                "actionableGapRanges": 1,
                "actionableGapMinutes": 4,
                "sourcePieces": len(pieces),
                "logicalApiPages": sum(item["logicalPages"] for item in pieces),
                "apiRequestJobs": len(jobs),
                "maximumHttpAttemptsPerJob": graph.MAX_HTTP_ATTEMPTS_PER_API_JOB,
                "physicalHttpAttemptUpperBound": len(jobs) * graph.MAX_HTTP_ATTEMPTS_PER_API_JOB,
                "jobsByContractSource": dict(sorted(source_counts.items())),
                "jobsByAdapterSource": dict(sorted(adapter_counts.items())),
                "jobsByCacheStatus": {"absent": len(jobs)},
            },
        }
        return contract, discovery, orchestration

    def validate(self, contract: dict, discovery: dict, orchestration: dict) -> dict:
        return graph.validate_v8_contract_graph(contract, discovery, orchestration)

    def test_canonical_cross_source_graph_is_accepted(self) -> None:
        contract, discovery, orchestration = self.fixture()
        context = self.validate(contract, discovery, orchestration)
        self.assertEqual(context["counts"]["sourcePieces"], 2)
        self.assertEqual(context["counts"]["apiRequestJobs"], 2)

    def test_cross_source_job_cannot_be_rehashed_onto_another_piece(self) -> None:
        contract, discovery, orchestration = self.fixture()
        forged = contract["jobs"][1]
        forged["sourcePieceId"] = contract["sourcePieces"][0]["sourcePieceId"]
        core_keys = [key for key in forged if not key.startswith("cache") and key != "jobId"]
        forged["jobId"] = graph._sha256_json({key: forged[key] for key in core_keys})
        with self.assertRaisesRegex(graph.V8ContractGraphError, "pagination|order"):
            self.validate(contract, discovery, orchestration)

    def test_rehashed_forged_raw_piece_and_job_ids_are_rejected(self) -> None:
        contract, discovery, orchestration = self.fixture()
        contract["rawGaps"][0]["gapId"] = "a" * 64
        contract["actionableGaps"][0]["gapId"] = "a" * 64
        for piece in contract["sourcePieces"]:
            piece["gapId"] = "a" * 64
        for job in contract["jobs"]:
            job["gapId"] = "a" * 64
        with self.assertRaisesRegex(graph.V8ContractGraphError, "raw gap ID"):
            self.validate(contract, discovery, orchestration)

    def test_source_segment_projection_cannot_be_rehashed(self) -> None:
        contract, discovery, orchestration = self.fixture()
        contract["frameAudits"][0]["sourceSegments"][1]["marketSymbol"] = "EVILUSDT"
        with self.assertRaisesRegex(graph.V8ContractGraphError, "discovery projection"):
            self.validate(contract, discovery, orchestration)

    def test_job_hole_duplicate_url_and_count_projection_fail(self) -> None:
        contract, discovery, orchestration = self.fixture()
        contract["jobs"].pop()
        contract["counts"]["apiRequestJobs"] -= 1
        contract["counts"]["physicalHttpAttemptUpperBound"] -= (
            graph.MAX_HTTP_ATTEMPTS_PER_API_JOB
        )
        with self.assertRaisesRegex(graph.V8ContractGraphError, "pagination"):
            self.validate(contract, discovery, orchestration)

        contract, discovery, orchestration = self.fixture()
        contract["jobs"][1]["canonicalUrl"] = contract["jobs"][0]["canonicalUrl"]
        with self.assertRaisesRegex(graph.V8ContractGraphError, "owner|URL"):
            self.validate(contract, discovery, orchestration)

        contract, discovery, orchestration = self.fixture()
        contract["counts"]["jobsByCacheStatus"] = {"absent": 999}
        with self.assertRaisesRegex(graph.V8ContractGraphError, "counts"):
            self.validate(contract, discovery, orchestration)


if __name__ == "__main__":
    unittest.main()

