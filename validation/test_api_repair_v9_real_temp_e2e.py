from __future__ import annotations

import argparse
import copy
import json
import shutil
import sys
import tempfile
import unittest
from collections import defaultdict
from contextlib import ExitStack
from pathlib import Path
from unittest import mock


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY_ROOT / "validation"))

import build_v9_repair_source_override_evidence as source_builder  # noqa: E402
import orchestrate_full_history_stage as orchestrator  # noqa: E402
import test_v9_repair_source_override_evidence as source_fixture  # noqa: E402


bootstrap = orchestrator.bootstrap
INTERVAL_MS = 60_000
EXPECTED_RETAINED_OVERRIDES = 17
EXPECTED_RETAINED_MINUTES = 30_398
EXPECTED_EVIDENCE_PRESENT_JOBS = 45
EXPECTED_REJECTED_GAPS = 3
EXPECTED_ALL_GAPS = 20
EXPECTED_ALL_GAP_MINUTES = 31_031


def _rule_gap_key(rule: dict[str, object]) -> tuple[str, int, int]:
    return (
        str(rule["baseSymbol"]),
        source_builder._parse_iso_ms(rule["start"]),
        source_builder._parse_iso_ms(rule["end"]),
    )


def _job_gap_key(job: dict[str, object]) -> tuple[str, int, int]:
    return (
        str(job["baseSymbol"]),
        int(job["start"]),
        int(job["endExclusive"]),
    )


def _residual_gap_key(gap: dict[str, object]) -> tuple[str, int, int]:
    return (
        str(gap["baseSymbol"]),
        int(gap["startMs"]),
        int(gap["endExclusiveMs"]),
    )


def _write_json(path: Path, value: object) -> None:
    orchestrator.write_json_atomic(path, value)


def _row(timestamp_ms: int) -> dict[str, object]:
    return {
        "time": timestamp_ms // 1_000,
        "open": 100,
        "high": 100,
        "low": 100,
        "close": 100,
        "volume": 1,
    }


def _write_history_without_gaps(
    path: Path,
    start_ms: int,
    end_inclusive_ms: int,
    gaps: list[tuple[int, int]],
) -> tuple[int, dict[int, dict[str, object]]]:
    """Stream a canonical frame while retaining only reviewed gap neighbours."""

    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    neighbours: dict[int, dict[str, object]] = {}
    gap_position = 0
    with path.open("w", encoding="utf-8", newline="") as handle:
        handle.write("[")
        for timestamp in range(start_ms, end_inclusive_ms + INTERVAL_MS, INTERVAL_MS):
            while gap_position < len(gaps) and timestamp >= gaps[gap_position][1]:
                gap_position += 1
            inside_gap = (
                gap_position < len(gaps)
                and gaps[gap_position][0] <= timestamp < gaps[gap_position][1]
            )
            if inside_gap:
                continue
            row = _row(timestamp)
            if count:
                handle.write(",")
            handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")))
            count += 1
            if any(timestamp in {gap_start - INTERVAL_MS, gap_end} for gap_start, gap_end in gaps):
                neighbours[timestamp] = copy.deepcopy(row)
        handle.write("]")
    return count, neighbours


class ApiRepairV9RealTemporaryEndToEndTests(unittest.TestCase):
    """One real all-offline v9 completion, finalize, and formal publish chain."""

    maxDiff = None

    def _patch_temporary_roots(
        self,
        stack: ExitStack,
        root: Path,
        formal_index: Path,
        trades: Path,
        cache_root: Path,
    ) -> None:
        stack.enter_context(mock.patch.object(orchestrator, "ROOT", root))
        stack.enter_context(mock.patch.object(bootstrap, "ROOT", root))
        stack.enter_context(mock.patch.object(bootstrap, "INDEX_PATH", formal_index))
        stack.enter_context(mock.patch.object(bootstrap, "TRADES_PATH", trades))
        stack.enter_context(
            mock.patch.object(
                bootstrap,
                "JOURNAL_PATH",
                root / "validation" / "reports" / ".bootstrap-transaction.json",
            )
        )
        # All three modules reference the same market helper in production, but
        # patch each visible owner so the test remains closed if import topology changes.
        owners = {
            id(orchestrator.builder.market): orchestrator.builder.market,
            id(orchestrator.api_v9_contract.builder.market):
                orchestrator.api_v9_contract.builder.market,
            id(bootstrap.builder.market): bootstrap.builder.market,
        }
        for owner in owners.values():
            stack.enter_context(mock.patch.object(owner, "CACHE", cache_root))

    def _build_stage(
        self, root: Path
    ) -> tuple[
        Path,
        Path,
        Path,
        Path,
        dict[str, dict[int, dict[str, object]]],
    ]:
        stage = root / "validation" / "staging" / "v9-real-temp-e2e"
        stage_history_root = stage / "public" / "data" / "history"
        stage_index_path = stage_history_root / "index.json"
        discovery_path = (
            root / "validation" / "reports" / "full_history_bootstrap_plan.json"
        )
        orchestration_path = stage / "orchestration-plan.json"
        state_path = stage / orchestrator.STATE_NAME
        formal_index = root / "public" / "data" / "history" / "index.json"
        trades = root / "src" / "data" / "trades-all.json"
        exact_evidence = (
            root / "validation" / "reports" / "okx_legacy_duplicate_evidence.json"
        )
        rare_research = (
            root / "validation" / "reports" / "rare_symbol_source_research.json"
        )
        cache_root = root / "validation" / "market_cache" / "http"
        cache_root.mkdir(parents=True, exist_ok=True)
        _write_json(trades, {"trades": []})
        rejected_rules = [
            copy.deepcopy(rule)
            for rule in source_builder.FROZEN_REJECTED_OVERRIDE_RULES
        ]
        retained_rules = [
            copy.deepcopy(rule) for rule in source_builder.DEFAULT_POLICY["rules"]
        ]
        retained_keys = {_rule_gap_key(rule) for rule in retained_rules}
        rejected_keys = {_rule_gap_key(rule) for rule in rejected_rules}
        failed_projections = [
            copy.deepcopy(item)
            for item in source_builder.FROZEN_FAILED_BOUNDARY_PROJECTIONS
        ]
        self.assertEqual(len(retained_rules), EXPECTED_RETAINED_OVERRIDES)
        self.assertEqual(len(rejected_rules), EXPECTED_REJECTED_GAPS)
        self.assertEqual(len(failed_projections), EXPECTED_REJECTED_GAPS)
        self.assertEqual(
            [item["rejectedRule"] for item in failed_projections],
            rejected_rules,
        )
        self.assertEqual(
            {_rule_gap_key(item["rejectedRule"]) for item in failed_projections},
            rejected_keys,
        )
        for item in failed_projections:
            self.assertEqual(
                item["disposition"],
                source_builder.SUPERSEDED_COLLECTION_DISPOSITION,
            )
        self.assertTrue(retained_keys.isdisjoint(rejected_keys))
        all_gap_rules = sorted(
            [*retained_rules, *rejected_rules],
            key=lambda rule: _rule_gap_key(rule),
        )
        self.assertEqual(len(all_gap_rules), EXPECTED_ALL_GAPS)
        self.assertEqual(
            sum(
                (end - start) // INTERVAL_MS
                for _base, start, end in map(_rule_gap_key, all_gap_rules)
            ),
            EXPECTED_ALL_GAP_MINUTES,
        )
        snapshot_endpoint_ms = max(
            source_builder._parse_iso_ms(rule["end"])
            for rule in all_gap_rules
        )
        snapshot_endpoint = bootstrap.iso_ms(snapshot_endpoint_ms)
        formal_index_value = {
            "version": "history-v1",
            "generatedAt": "2026-08-15T00:00:00+00:00",
            "historySnapshotAt": snapshot_endpoint,
            "timeframes": ["1m", "5m", "15m", "1h", "4h", "1d"],
            "symbolCount": 0,
            "frameCount": 0,
            "timeframeCounts": {
                "1m": 0, "5m": 0, "15m": 0,
                "1h": 0, "4h": 0, "1d": 0,
            },
            "symbols": {},
        }
        _write_json(formal_index, formal_index_value)
        _write_json(
            exact_evidence,
            bootstrap.okx_exact_policy.canonical_evidence_manifest(),
        )
        shutil.copyfile(
            Path(source_builder.__file__).resolve().parent
            / "reports"
            / "rare_symbol_source_research.json",
            rare_research,
        )

        rules_by_base: dict[str, list[dict[str, object]]] = defaultdict(list)
        # Discovery must retain all 20 frozen v8 actionable gaps.  The three
        # rejected candidates are evidence about why an override was withdrawn;
        # they are not silently erased from the repair graph.
        for rule in all_gap_rules:
            rules_by_base[str(rule["baseSymbol"])].append(rule)
        ready_bases = list(rules_by_base)
        actions: list[dict[str, object]] = []
        stage_symbols: dict[str, object] = {}
        neighbours_by_base: dict[str, dict[int, dict[str, object]]] = {}
        for base in ready_bases:
            rules = rules_by_base[base]
            gaps = sorted(
                (
                    source_builder._parse_iso_ms(rule["start"]),
                    source_builder._parse_iso_ms(rule["end"]),
                )
                for rule in rules
            )
            requested_start = (
                source_builder.DEFAULT_IDENTITY_BOUNDARIES[0]["boundaryMs"]
                if base == "USTC"
                else gaps[0][0] - INTERVAL_MS
            )
            requested_end = gaps[-1][1]
            history_path = stage_history_root / base / "1m.json"
            count, neighbours = _write_history_without_gaps(
                history_path, requested_start, requested_end, gaps
            )
            neighbours_by_base[base] = neighbours
            original = rules[0]
            segment = {
                "source": original["originalContractSource"],
                "marketSymbol": original["originalMarketSymbol"],
                "priceFactor": 1.0,
                "start": bootstrap.iso_ms(requested_start),
                "end": bootstrap.iso_ms(requested_end + INTERVAL_MS),
                "archivePreferred": True,
            }
            template = {
                "file": f"/data/history/{base}/1m.json",
                "source": original["originalContractSource"],
                "marketSymbol": original["originalMarketSymbol"],
                "priceFactor": 1.0,
                "sourceSelection": "v9-real-temp-e2e",
                "sourceSegments": [copy.deepcopy(segment)],
                "documentedSourceGaps": [],
                "sourceSegmentationVersion": 2,
                "requestedStart": bootstrap.iso_ms(requested_start),
                "requestedEnd": bootstrap.iso_ms(requested_end),
                "bootstrapPlanSchema": bootstrap.PLAN_SCHEMA,
            }
            action = {
                "baseSymbol": base,
                "kind": "create_1m",
                "status": "ready",
                "selectedTailContract": {},
                "forcedTerminalBoundary": bootstrap.iso_ms(requested_end),
                "sourceSegments": [copy.deepcopy(segment)],
                "requiredEventMinutes": [],
                "documentedSourceGaps": [],
                "estimatedRetrieval": {
                    "unresolvedSegmentCount": 0,
                    "archivePackageUpperBound": 0,
                    "apiPageUpperBoundForNonArchiveSegments": 0,
                    "archivePackages": [],
                    "boundedApiRanges": [],
                },
                "frameTemplate": copy.deepcopy(template),
                "stagedHistoryFile": None,
                "stagedHistorySha256": None,
            }
            if base == "USTC":
                research_ref = {
                    "status": "available",
                    "path": "validation/reports/rare_symbol_source_research.json",
                    "byteLength": rare_research.stat().st_size,
                    "sha256": orchestrator.sha256_file(rare_research),
                }
                action["rareSourceResearch"] = research_ref
                action["candidateEvidence"] = [
                    {
                        "source": "bybit_spot",
                        "marketSymbol": "USTCUSDT",
                        "researchOverride": True,
                        "eligibleHistory": True,
                        "identityEvidence": {
                            "finding": source_builder.DEFAULT_IDENTITY_BOUNDARIES[0][
                                "identitySource"
                            ]["finding"]
                        },
                        "firstReal": {
                            "firstRealCandle": source_builder.DEFAULT_IDENTITY_BOUNDARIES[0][
                                "boundary"
                            ],
                            "startBoundary": "asset-identity-not-before",
                        },
                    }
                ]
            actions.append(action)
            frame = copy.deepcopy(template)
            frame.update({
                "count": count,
                "start": bootstrap.iso_ms(requested_start),
                "end": bootstrap.iso_ms(requested_end),
            })
            stage_symbols[base] = {
                "source": original["originalContractSource"],
                "marketSymbol": original["originalMarketSymbol"],
                "requestedStart": bootstrap.iso_ms(requested_start),
                "requestedEnd": bootstrap.iso_ms(requested_end),
                "timeframes": {"1m": frame},
            }

        discovery = {
            "schemaVersion": bootstrap.PLAN_SCHEMA,
            "generatedAt": "2026-08-15T00:00:00+00:00",
            "inputs": {
                "tradesPath": trades.relative_to(root).as_posix(),
                "tradesSha256": orchestrator.sha256_file(trades),
                "indexPath": formal_index.relative_to(root).as_posix(),
                "indexSha256": orchestrator.sha256_file(formal_index),
                "historySnapshotAt": snapshot_endpoint,
                "historySnapshotEndpoint": snapshot_endpoint,
                "okxExactDuplicateEvidence": {
                    "status": "available",
                    "path": exact_evidence.relative_to(root).as_posix(),
                    "sha256": orchestrator.sha256_file(exact_evidence),
                    "bundleSha256": (
                        bootstrap.okx_exact_policy.evidence_bundle_sha256()
                    ),
                    "schemaVersion": bootstrap.okx_exact_policy.EVIDENCE_SCHEMA,
                    "policySha256": bootstrap.okx_exact_policy.policy_sha256(),
                    "scope": (
                        "three-exact-reviewed-okx-spot-2021-05-packages-"
                        "with-rest-replay"
                    ),
                },
            },
            "policies": {
                "archiveFirst": True,
                "largeApiPaginationForbidden": True,
                "snapshotFrozen": True,
                "documentedSourceGapPolicy": bootstrap.DOCUMENTED_SOURCE_GAP_POLICY,
                "okxSpotLegacyAuxVolumePolicy": (
                    bootstrap.OKX_SPOT_LEGACY_AUX_VOLUME_POLICY
                ),
            },
            "scope": {
                "allWorkbookBases": len(actions),
                "targetBaseCount": len(actions),
            },
            "actions": actions,
        }
        _write_json(discovery_path, discovery)
        stage_index = {
            "version": "history-v1",
            "generatedAt": "2026-08-15T00:00:00+00:00",
            "historySnapshotAt": snapshot_endpoint,
            "timeframes": ["1m", "5m", "15m", "1h", "4h", "1d"],
            "symbolCount": len(stage_symbols),
            "frameCount": len(stage_symbols),
            "timeframeCounts": {
                "1m": len(stage_symbols), "5m": 0, "15m": 0,
                "1h": 0, "4h": 0, "1d": 0,
            },
            "symbols": stage_symbols,
        }
        _write_json(stage_index_path, stage_index)

        toolchain = orchestrator.build_toolchain_binding(
            workspace_root=REPOSITORY_ROOT
        )
        orchestration = {
            "schemaVersion": orchestrator.ORCHESTRATION_SCHEMA,
            "generatedAt": "2026-08-15T00:00:00+00:00",
            "bootstrapPlan": {
                "path": str(discovery_path.resolve()),
                "sha256": orchestrator.sha256_file(discovery_path),
                "schemaVersion": bootstrap.PLAN_SCHEMA,
            },
            "staging": {
                "root": str(stage.resolve()),
                "indexPath": str(stage_index_path.resolve()),
            },
            "readyBases": ready_bases,
            "blockedActions": [],
            "formalHistory": {
                "indexPath": str(formal_index.resolve()),
                "indexSha256": orchestrator.sha256_file(formal_index),
                "mutationAllowed": False,
            },
            "toolchain": toolchain,
            "documentedSourceGaps": [],
            "boundedApiRepairs": [],
            "archiveJobs": [],
            "dailyArchiveJobs": [],
            "cacheRoots": {
                "binance": str((root / "validation" / "cache" / "binance").resolve()),
                "okx": str((root / "validation" / "cache" / "okx").resolve()),
                "okxManifests": str(
                    (root / "validation" / "cache" / "okx-manifests").resolve()
                ),
            },
            "frozenInputs": {"historySnapshotEndpoint": snapshot_endpoint},
        }
        _write_json(orchestration_path, orchestration)
        archive_items = [
            {
                "base": base,
                "status": "complete",
                "unavailablePackages": 0,
                "missingPackages": 0,
                "errors": [],
                "candidateRows": stage_symbols[base]["timeframes"]["1m"]["count"],
                "existingRows": 0,
                "addedRows": stage_symbols[base]["timeframes"]["1m"]["count"],
                "mergedRows": stage_symbols[base]["timeframes"]["1m"]["count"],
            }
            for base in ready_bases
        ]
        archive_report = orchestrator.combined.report_payload(archive_items)
        archive_report["status"] = "complete"
        archive_report_path = stage / orchestrator.ARCHIVE_REPORT_NAME
        _write_json(archive_report_path, archive_report)
        cache_lock_path = stage / "archive-cache-lock.json"
        _write_json(cache_lock_path, {})
        mutex_path = stage / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME
        mutex_path.parent.mkdir(parents=True, exist_ok=True)
        mutex_path.write_bytes(b"\0")
        state = {
            "schemaVersion": orchestrator.STATE_SCHEMA,
            "generatedAt": "2026-08-15T00:00:00+00:00",
            "updatedAt": "2026-08-15T00:00:00+00:00",
            "phase": "archives-applied",
            "orchestrationPath": str(orchestration_path.resolve()),
            "orchestrationSha256": orchestrator.sha256_file(orchestration_path),
            "toolchainBundleSha256": toolchain["bundleSha256"],
            "bootstrapPlanSha256": orchestrator.sha256_file(discovery_path),
            "formalIndexSha256": orchestrator.sha256_file(formal_index),
            "lastStageIndexSha256": orchestrator.sha256_file(stage_index_path),
            "pendingStageIndexSha256": None,
            "pendingStageIndexPhase": None,
            "cacheLockPath": str(cache_lock_path.resolve()),
            "cacheLockSha256": orchestrator.sha256_file(cache_lock_path),
            "prefetchReportPath": None,
            "prefetchReportSha256": None,
            "archiveReportPath": str(archive_report_path.resolve()),
            "archiveReportSha256": orchestrator.sha256_file(archive_report_path),
            "archiveSummary": copy.deepcopy(archive_report["summary"]),
            "completedApiBases": [],
        }
        _write_json(state_path, state)
        return (
            orchestration_path,
            state_path,
            discovery_path,
            mutex_path,
            neighbours_by_base,
        )

    def _write_rejected_strict_empty_caches(
        self,
        v8_contract: dict[str, object],
        cache_root: Path,
    ) -> dict[tuple[str, int, int], dict[str, object]]:
        expected = {
            _rule_gap_key(rule): copy.deepcopy(rule)
            for rule in source_builder.FROZEN_REJECTED_OVERRIDE_RULES
        }
        self.assertEqual(len(expected), EXPECTED_REJECTED_GAPS)
        matches: dict[tuple[str, int, int], dict[str, object]] = {}
        for job in v8_contract["jobs"]:
            key = _job_gap_key(job)
            if key not in expected:
                continue
            rule = expected[key]
            self.assertNotIn(key, matches)
            self.assertEqual(job["gapKind"], "internal")
            self.assertEqual(job["contractSource"], rule["originalContractSource"])
            self.assertEqual(job["source"], rule["originalAdapterSource"])
            self.assertEqual(job["marketSymbol"], rule["originalMarketSymbol"])
            self.assertEqual(job["authorizationStatus"], "review-required")
            self.assertEqual(job["cacheStatus"], "absent")
            cache_path = Path(str(job["cachePath"])).resolve()
            self.assertEqual(cache_path.parent, cache_root.resolve())
            self.assertEqual(cache_path.name, f"{job['cacheKey']}.json")
            cache_path.write_bytes(b"[]")
            self.assertEqual(cache_path.read_bytes(), b"[]")
            matches[key] = copy.deepcopy(job)
        self.assertEqual(set(matches), set(expected))
        return matches

    def _write_valid_empty_overlay(
        self,
        stage: Path,
        plan_path: Path,
        authorization_path: Path,
        first_result: dict[str, object],
        state: dict[str, object],
    ) -> Path:
        prior_path = Path(str(state["v9PriorIncompleteResultPath"]))
        prior_sha = str(state["v9PriorIncompleteResultSha256"])
        prior_bytes = int(state["v9PriorIncompleteResultBytes"])
        self.assertEqual(orchestrator.read_json(prior_path), first_result)
        self.assertEqual(orchestrator.sha256_file(prior_path), prior_sha)
        self.assertEqual(prior_path.stat().st_size, prior_bytes)
        rejected_keys = {
            _rule_gap_key(rule)
            for rule in source_builder.FROZEN_REJECTED_OVERRIDE_RULES
        }
        reports_by_id = {
            str(report["jobId"]): report for report in first_result["jobReports"]
        }
        resolutions: list[dict[str, object]] = []
        for residual in first_result["residualGaps"]:
            self.assertIn(_residual_gap_key(residual), rejected_keys)
            strict_ids = list(residual["strictEmptyJobIds"])
            self.assertEqual(len(strict_ids), 1)
            self.assertEqual(residual["businessErrorJobIds"], [])
            for job_id in strict_ids:
                self.assertEqual(reports_by_id[job_id]["classification"], "strict-empty")
            core: dict[str, object] = {
                key: copy.deepcopy(residual[key])
                for key in (
                    "baseSymbol",
                    "gapKind",
                    "originalGapId",
                    "sourcePieceId",
                    "startMs",
                    "endExclusiveMs",
                    "start",
                    "end",
                    "minutes",
                )
            }
            core.update(
                {
                    "resolutionKind": "valid-empty",
                    "reason": (
                        "reviewed exact strict-empty original Binance spot response "
                        "after the replacement candidate failed the 1% boundary gate"
                    ),
                    "strictEmptyJobIds": strict_ids,
                    "businessErrorJobIds": [],
                    "candidateExhaustionEvidenceSha256": None,
                    "requiredEventIntersection": [],
                }
            )
            evidence_projection = {
                "priorIncompleteResultSha256": prior_sha,
                "residualGap": copy.deepcopy(residual),
                "resolutionKind": "valid-empty",
                "jobEvidence": [
                    copy.deepcopy(reports_by_id[job_id]) for job_id in strict_ids
                ],
                "candidateExhaustionEvidenceSha256": None,
            }
            resolution = {
                "resolutionId": orchestrator.sha256_json(core),
                **core,
                "evidenceSha256": orchestrator.sha256_json(evidence_projection),
            }
            resolutions.append(resolution)
        self.assertEqual(len(resolutions), EXPECTED_REJECTED_GAPS)
        overlay = {
            "schemaVersion": orchestrator.V9_API_REPAIR_RESOLUTION_SCHEMA,
            "status": "reviewed",
            "repairPlanSha256": orchestrator.sha256_file(plan_path),
            "repairAuthorizationSha256": orchestrator.sha256_file(
                authorization_path
            ),
            "priorIncompleteResultPath": str(prior_path),
            "priorIncompleteResultSha256": prior_sha,
            "priorIncompleteResultBytes": prior_bytes,
            "reviewedBy": "real-temp-e2e-reviewer",
            "reviewedAt": "2026-08-15T00:00:00+00:00",
            "resolutions": resolutions,
        }
        overlay_path = stage / "api-repair-resolution-v9.json"
        _write_json(overlay_path, overlay)
        return overlay_path

    def _build_temp_superseded_authority(
        self,
        root: Path,
    ) -> dict[str, object]:
        source_parent = Path(source_builder.__file__).resolve().parent / "evidence"
        destination_parent = root / "validation" / "evidence"
        destination_parent.mkdir(parents=True, exist_ok=True)
        retry_frozen = source_builder.FROZEN_FAILED_COLLECTION
        previous_frozen = source_builder.FROZEN_PREVIOUS_FAILED_COLLECTION
        retry_source_manifest = (
            source_parent / str(retry_frozen["manifestFileName"])
        )
        retry_source_evidence = (
            source_parent / str(retry_frozen["evidenceRootName"])
        )
        previous_source_manifest = (
            source_parent / str(previous_frozen["manifestFileName"])
        )
        previous_source_evidence = (
            source_parent / str(previous_frozen["evidenceRootName"])
        )
        retry_destination_manifest = (
            destination_parent / str(retry_frozen["manifestFileName"])
        )
        retry_destination_evidence = (
            destination_parent / str(retry_frozen["evidenceRootName"])
        )
        previous_destination_manifest = (
            destination_parent / str(previous_frozen["manifestFileName"])
        )
        previous_destination_evidence = (
            destination_parent / str(previous_frozen["evidenceRootName"])
        )

        def frozen_manifest(
            path: Path, frozen: dict[str, object]
        ) -> tuple[bytes, dict[str, object]]:
            raw = path.read_bytes()
            self.assertEqual(source_builder._sha256_bytes(raw), frozen["manifestSha256"])
            self.assertEqual(len(raw), frozen["manifestBytes"])
            value = source_builder._json_no_duplicate_keys(raw, str(path))
            self.assertIsInstance(value, dict)
            self.assertEqual(source_builder._canonical_bytes(value), raw)
            return raw, value

        retry_manifest_raw, retry_envelope = frozen_manifest(
            retry_source_manifest, retry_frozen
        )
        previous_manifest_raw, previous_envelope = frozen_manifest(
            previous_source_manifest, previous_frozen
        )
        self.assertEqual(
            source_builder._closed_failed_collection_inventory(
                retry_source_evidence
            ),
            {
                key: retry_frozen[key]
                for key in (
                    "rawFiles", "receiptFiles", "files", "bytes", "treeSha256"
                )
            },
        )
        self.assertEqual(
            source_builder._closed_failed_collection_inventory(
                previous_source_evidence
            ),
            {
                key: previous_frozen[key]
                for key in (
                    "rawFiles", "receiptFiles", "files", "bytes", "treeSha256"
                )
            },
        )

        def resign_tree(
            source_evidence: Path,
            destination_evidence: Path,
            collection_attempt_id: str | None,
        ) -> dict[str, object]:
            destination_raw = destination_evidence / "raw"
            destination_receipts = destination_evidence / "receipts"
            destination_raw.mkdir(parents=True)
            destination_receipts.mkdir(parents=True)
            receipt_paths = sorted(
                (source_evidence / "receipts").glob("*.receipt.json")
            )
            raw_paths = sorted((source_evidence / "raw").glob("*.json.raw"))
            self.assertEqual(len(receipt_paths), 93)
            self.assertEqual(len(raw_paths), 93)
            self.assertEqual(
                {path.name.removesuffix(".receipt.json") for path in receipt_paths},
                {path.name.removesuffix(".json.raw") for path in raw_paths},
            )
            for receipt_path in receipt_paths:
                receipt_raw = receipt_path.read_bytes()
                receipt = source_builder._json_no_duplicate_keys(
                    receipt_raw, str(receipt_path)
                )
                self.assertIsInstance(receipt, dict)
                self.assertEqual(source_builder._canonical_bytes(receipt), receipt_raw)
                request_id = str(receipt["requestId"])
                source_raw = source_evidence / "raw" / f"{request_id}.json.raw"
                destination_body = destination_raw / f"{request_id}.json.raw"
                body = source_raw.read_bytes()
                self.assertEqual(receipt["rawPath"], str(source_raw.resolve()))
                self.assertEqual(receipt["rawBytes"], len(body))
                self.assertEqual(
                    receipt["rawSha256"], source_builder._sha256_bytes(body)
                )
                destination_body.write_bytes(body)
                self.assertEqual(destination_body.read_bytes(), body)
                mutable_fields = {"rawPath"}
                if collection_attempt_id is None:
                    self.assertNotIn("collectionAttemptId", receipt)
                else:
                    self.assertIn("collectionAttemptId", receipt)
                    mutable_fields.add("collectionAttemptId")
                original_authority = {
                    key: copy.deepcopy(value)
                    for key, value in receipt.items()
                    if key not in mutable_fields
                }
                if collection_attempt_id is not None:
                    receipt["collectionAttemptId"] = collection_attempt_id
                receipt["rawPath"] = str(destination_body.resolve())
                self.assertEqual(
                    {
                        key: value
                        for key, value in receipt.items()
                        if key not in mutable_fields
                    },
                    original_authority,
                )
                destination_receipt = (
                    destination_receipts / f"{request_id}.receipt.json"
                )
                destination_receipt.write_bytes(
                    source_builder._canonical_bytes(receipt)
                )
            inventory = source_builder._closed_failed_collection_inventory(
                destination_evidence
            )
            self.assertEqual(
                inventory["rawFiles"], retry_frozen["rawFiles"]
            )
            self.assertEqual(
                inventory["receiptFiles"], retry_frozen["receiptFiles"]
            )
            self.assertEqual(inventory["files"], retry_frozen["files"])
            return inventory

        previous_inventory = resign_tree(
            previous_source_evidence,
            previous_destination_evidence,
            None,
        )
        previous_destination_manifest.write_bytes(previous_manifest_raw)
        previous_attempt = copy.deepcopy(
            retry_envelope["manifest"]["supersedesCollectionAttempt"]
        )
        previous_attempt["manifest"] = source_builder._file_ref(
            previous_destination_manifest,
            previous_manifest_raw,
            manifestSha256=previous_envelope["manifestSha256"],
        )
        previous_attempt["evidenceRoot"] = str(
            previous_destination_evidence.resolve()
        )
        previous_attempt["closedInventory"] = previous_inventory
        previous_attempt = (
            source_builder._validate_previous_superseded_collection_attempt(
                previous_attempt, production=False
            )
        )

        retry_inner = copy.deepcopy(retry_envelope["manifest"])
        frozen_retry_attempt_id = str(retry_inner["collectionAttemptId"])
        self.assertEqual(
            frozen_retry_attempt_id,
            retry_frozen["collectionAttemptId"],
        )
        retry_inner["supersedesCollectionAttempt"] = previous_attempt
        retry_inventory = resign_tree(
            retry_source_evidence,
            retry_destination_evidence,
            frozen_retry_attempt_id,
        )
        retry_destination_envelope = {
            "schemaVersion": retry_envelope["schemaVersion"],
            "status": retry_envelope["status"],
            "manifestSha256": source_builder._sha256_json(retry_inner),
            "manifest": retry_inner,
        }
        retry_destination_raw = source_builder._canonical_bytes(
            retry_destination_envelope
        )
        retry_destination_manifest.write_bytes(retry_destination_raw)
        superseded = source_builder._snapshot_superseded_collection_attempt(
            retry_destination_manifest,
            retry_destination_evidence,
            production=False,
        )
        self.assertEqual(superseded["closedInventory"], retry_inventory)
        self.assertEqual(superseded["error"], source_builder.SUPERSEDED_COLLECTION_ERROR)
        self.assertEqual(
            superseded["failedBoundaryProjections"],
            [
                copy.deepcopy(item)
                for item in source_builder.FROZEN_FAILED_BOUNDARY_PROJECTIONS
            ],
        )
        self.assertEqual(
            superseded["failedBoundaryProjectionsSha256"],
            source_builder._sha256_json(
                source_builder.FROZEN_FAILED_BOUNDARY_PROJECTIONS
            ),
        )
        return superseded

    def _build_real_source_evidence(
        self,
        stack: ExitStack,
        root: Path,
        v8_contract: dict[str, object],
        neighbours: dict[str, dict[int, dict[str, object]]],
    ) -> Path:
        lineage_root = root / "validation" / "evidence" / "v8-lineage"
        lineage_root.mkdir(parents=True, exist_ok=True)
        frozen_contract = copy.deepcopy(v8_contract)
        for history in frozen_contract["bindings"]["histories"]:
            base = str(history["baseSymbol"])
            source = Path(str(history["path"]))
            frozen = lineage_root / "histories" / base / "1m.json"
            frozen.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, frozen)
            history["path"] = str(frozen.resolve())
            self.assertEqual(orchestrator.sha256_file(frozen), history["sha256"])
        v8_plan: dict[str, object] = {
            "schemaVersion": "full-history-api-repair-plan-v8",
            "status": "review-required",
            "contractSha256": "",
            "contract": frozen_contract,
        }
        v8_result: dict[str, object] = {
            "schemaVersion": "full-history-api-repair-result-v8",
            "status": "incomplete",
            "repairPlanSha256": "",
            "contractSha256": "",
            "executionId": source_fixture._hex_id("real-temp-e2e-execution"),
            "historyIndexStateCommitted": False,
        }
        (
            plan_ref,
            result_ref,
            expected_plan,
            expected_result,
        ) = source_fixture._freeze_fixture(v8_plan, v8_result, lineage_root)
        # The production collector intentionally hard-binds one real v8 run.
        # This is the sole fixture-authority seam: mutate those two dictionaries
        # in place so command_verify's already-bound default arguments see the
        # exact temporary lineage.  No validator or replay function is mocked.
        stack.enter_context(
            mock.patch.dict(
                source_builder.FROZEN_V8_PLAN, expected_plan, clear=True
            )
        )
        stack.enter_context(
            mock.patch.dict(
                source_builder.FROZEN_V8_RESULT, expected_result, clear=True
            )
        )
        Path(str(plan_ref["path"])).write_bytes(source_builder._canonical_bytes(v8_plan))
        Path(str(result_ref["path"])).write_bytes(
            source_builder._canonical_bytes(v8_result)
        )
        identity_boundaries = source_builder._derive_identity_boundary_authorities(
            v8_plan
        )
        superseded_attempt = self._build_temp_superseded_authority(root)
        manifest = source_builder.build_collection_manifest_core(
            v8_plan,
            v8_result,
            plan_ref,
            result_ref,
            neighbours,
            identity_boundaries=identity_boundaries,
            supersedes_collection_attempt=superseded_attempt,
            expected_plan=expected_plan,
            expected_result=expected_result,
        )
        evidence_root = root / "validation" / "evidence" / "v9-source"
        evidence_root.mkdir(parents=True, exist_ok=True)
        # The verified evidence directory has an exact allowlisted inventory;
        # its bound collection manifest deliberately lives beside that tree.
        manifest_path = root / "validation" / "evidence" / "v9-source-manifest.json"
        manifest_envelope = source_builder._manifest_envelope(manifest)
        manifest_raw = source_builder._canonical_bytes(manifest_envelope)
        manifest_path.write_bytes(manifest_raw)
        manifest_ref = source_builder._file_ref(
            manifest_path,
            manifest_raw,
            manifestSha256=manifest_envelope["manifestSha256"],
        )
        raw_artifacts = source_fixture._all_raw(manifest, evidence_root)
        for artifact in raw_artifacts.values():
            body_path = Path(str(artifact["bodyPath"]))
            receipt_path = Path(str(artifact["receiptPath"]))
            body_path.parent.mkdir(parents=True, exist_ok=True)
            receipt_path.parent.mkdir(parents=True, exist_ok=True)
            body_path.write_bytes(artifact["body"])
            receipt_path.write_bytes(artifact["receiptBytes"])
        report = source_builder.build_verified_report_core(
            manifest,
            v8_plan,
            v8_result,
            neighbours,
            raw_artifacts,
            manifest_file_ref=manifest_ref,
            expected_plan=expected_plan,
            expected_result=expected_result,
        )
        source_builder._write_verified_outputs(
            evidence_root,
            manifest_path,
            manifest_raw,
            manifest_envelope,
            report,
        )
        replayed = source_builder.command_verify(
            argparse.Namespace(manifest=manifest_path, evidence_root=evidence_root)
        )
        self.assertEqual(replayed["status"], "verified-offline")
        self.assertEqual(
            replayed["counts"]["overrides"], EXPECTED_RETAINED_OVERRIDES
        )
        self.assertEqual(
            replayed["counts"]["normalizedRows"], EXPECTED_RETAINED_MINUTES
        )
        return evidence_root / "report.json"

    def test_temp_superseded_authority_replays(self) -> None:
        with tempfile.TemporaryDirectory(prefix="v9-superseded-authority-") as temporary:
            root = Path(temporary).resolve()
            superseded = self._build_temp_superseded_authority(root)
            manifest_path = Path(str(superseded["manifest"]["path"]))
            evidence_root = Path(str(superseded["evidenceRoot"]))
            manifest_path.relative_to(root)
            evidence_root.relative_to(root)
            previous = superseded["supersedesPreviousCollectionAttempt"]
            Path(str(previous["manifest"]["path"])).relative_to(root)
            Path(str(previous["evidenceRoot"])).relative_to(root)
            replayed = source_builder._snapshot_superseded_collection_attempt(
                manifest_path,
                evidence_root,
                production=False,
            )
            self.assertEqual(replayed, superseded)
            self.assertEqual(
                len(replayed["failedBoundaryProjections"]),
                EXPECTED_REJECTED_GAPS,
            )

    def test_real_temp_v9_finalize_and_publish_chain(self) -> None:
        with tempfile.TemporaryDirectory(prefix="v9-real-temp-e2e-") as temporary:
            root = Path(temporary).resolve()
            formal_index = root / "public" / "data" / "history" / "index.json"
            trades = root / "src" / "data" / "trades-all.json"
            cache_root = root / "validation" / "market_cache" / "http"
            with ExitStack() as stack:
                self._patch_temporary_roots(
                    stack, root, formal_index, trades, cache_root
                )
                (
                    orchestration_path,
                    state_path,
                    _discovery_path,
                    mutex_path,
                    neighbours,
                ) = self._build_stage(root)
                orchestration = orchestrator.read_json(orchestration_path)
                state = orchestrator.read_json(state_path)
                stage_index = orchestrator.read_json(
                    Path(orchestration["staging"]["indexPath"])
                )
                v8_projection = orchestrator._build_api_repair_contract(
                    orchestration,
                    state,
                    state_path,
                    stage_index,
                    pre_plan_state_sha256=orchestrator.sha256_file(state_path),
                )
                self.assertEqual(
                    v8_projection["counts"]["actionableGapRanges"],
                    EXPECTED_ALL_GAPS,
                )
                self.assertEqual(
                    v8_projection["counts"]["actionableGapMinutes"],
                    EXPECTED_ALL_GAP_MINUTES,
                )
                source_report_path = self._build_real_source_evidence(
                    stack, root, v8_projection, neighbours
                )
                rejected_v8_jobs = self._write_rejected_strict_empty_caches(
                    v8_projection, cache_root
                )

                plan_path = Path(orchestration["staging"]["root"]) / (
                    orchestrator.V9_API_REPAIR_PLAN_NAME
                )
                plan_report_path = Path(orchestration["staging"]["root"]) / (
                    orchestrator.V9_API_REPAIR_PLAN_REPORT_NAME
                )
                authorization_path = Path(orchestration["staging"]["root"]) / (
                    orchestrator.V9_API_REPAIR_AUTHORIZATION_NAME
                )
                with orchestrator._api_execution_mutex(
                    mutex_path, create=False
                ) as capability:
                    orchestrator.plan_api_repair_v9.__wrapped__(
                        orchestration_path,
                        state_path,
                        plan_path,
                        plan_report_path,
                        source_report_path,
                        orchestrator.sha256_file(source_report_path),
                        _api_mutex_capability=capability,
                    )
                plan = orchestrator.read_json(plan_path)
                contract = plan["contract"]
                counts = contract["counts"]
                scope = contract["scope"]
                rejected_keys = set(rejected_v8_jobs)
                self.assertEqual(
                    counts["sourceOverrides"], EXPECTED_RETAINED_OVERRIDES
                )
                self.assertEqual(
                    counts["sourceOverrideMinutes"], EXPECTED_RETAINED_MINUTES
                )
                self.assertEqual(
                    counts["evidencePresentJobs"],
                    EXPECTED_EVIDENCE_PRESENT_JOBS,
                )
                self.assertEqual(counts["globalCachePresentJobs"], 3)
                self.assertEqual(counts["networkEligibleJobs"], 0)
                self.assertEqual(counts["physicalHttpAttemptUpperBound"], 0)
                self.assertEqual(counts["businessUnavailablePolicies"], 0)
                self.assertEqual(contract["businessUnavailablePolicies"], [])
                self.assertEqual(scope["businessProbeJobs"], [])
                override_keys = {
                    (
                        str(item["baseSymbol"]),
                        int(item["startMs"]),
                        int(item["endExclusiveMs"]),
                    )
                    for item in contract["sourceOverrides"]
                }
                self.assertTrue(rejected_keys.isdisjoint(override_keys))
                rejected_pieces = [
                    item
                    for item in contract["sourcePieces"]
                    if (
                        str(item["baseSymbol"]),
                        int(item["startMs"]),
                        int(item["endExclusiveMs"]),
                    )
                    in rejected_keys
                ]
                self.assertEqual(len(rejected_pieces), EXPECTED_REJECTED_GAPS)
                self.assertEqual(
                    {item["authorizationStatus"] for item in rejected_pieces},
                    {"review-required"},
                )
                self.assertEqual(
                    {item["sourceOverrideId"] for item in rejected_pieces}, {None}
                )
                self.assertEqual(
                    {item["contractSource"] for item in rejected_pieces},
                    {"binance_spot"},
                )
                unreviewed_piece_ids = {
                    item["sourcePieceId"] for item in scope["unreviewedSourcePieces"]
                }
                self.assertEqual(
                    unreviewed_piece_ids,
                    {item["sourcePieceId"] for item in rejected_pieces},
                )
                rejected_jobs = [
                    item for item in contract["jobs"] if _job_gap_key(item) in rejected_keys
                ]
                self.assertEqual(len(rejected_jobs), EXPECTED_REJECTED_GAPS)
                rejected_job_ids = {str(item["jobId"]) for item in rejected_jobs}
                self.assertEqual(
                    {
                        (
                            _job_gap_key(item),
                            str(item["contractSource"]),
                            str(item["source"]),
                            str(item["marketSymbol"]),
                            source_builder._decimal_text(
                                item["priceFactor"], "v9 rejected job factor", positive=True
                            ),
                            str(item["canonicalUrl"]),
                        )
                        for item in rejected_jobs
                    },
                    {
                        (
                            _job_gap_key(item),
                            str(item["contractSource"]),
                            str(item["source"]),
                            str(item["marketSymbol"]),
                            source_builder._decimal_text(
                                item["priceFactor"], "v8 rejected job factor", positive=True
                            ),
                            str(item["canonicalUrl"]),
                        )
                        for item in rejected_v8_jobs.values()
                    },
                )
                for job in rejected_jobs:
                    self.assertEqual(job["authorizationStatus"], "review-required")
                    self.assertIsNone(job["sourceOverrideId"])
                    self.assertEqual(job["contractSource"], "binance_spot")
                    self.assertEqual(job["cacheStatus"], "present-valid")
                    self.assertEqual(job["cachePayloadRows"], 0)
                    self.assertEqual(job["evidenceStatus"], "absent")
                    self.assertIs(job["networkEligible"], False)
                    self.assertEqual(job["maximumAttempts"], 0)
                with orchestrator._api_execution_mutex(
                    mutex_path, create=False
                ) as capability:
                    orchestrator.authorize_api_repair_v9.__wrapped__(
                        orchestration_path,
                        state_path,
                        plan_path,
                        orchestrator.sha256_file(plan_path),
                        scope["unreviewedScopeSha256"],
                        scope["sourceOverrideScopeSha256"],
                        scope["businessProbeScopeSha256"],
                        0,
                        authorization_path,
                        reviewed_by="real-temp-e2e-reviewer",
                        _api_mutex_capability=capability,
                    )

                def forbidden_network(_url: str) -> tuple[int, bytes]:
                    raise AssertionError("the all-offline v9 test attempted network I/O")

                stage = Path(orchestration["staging"]["root"])
                pre_repair_index_sha = orchestrator.sha256_file(
                    Path(orchestration["staging"]["indexPath"])
                )
                pre_repair_history_shas = {
                    item["baseSymbol"]: orchestrator.sha256_file(Path(item["path"]))
                    for item in contract["bindings"]["histories"]
                }
                first_result = orchestrator.repair_stage_api_v9(
                    orchestration_path,
                    state_path,
                    repair_plan_path=plan_path,
                    expected_repair_plan_sha256=orchestrator.sha256_file(plan_path),
                    max_physical_requests=0,
                    allow_network=False,
                    workers=2,
                    transport=forbidden_network,
                )
                self.assertEqual(first_result["status"], "incomplete")
                self.assertIs(first_result["historyIndexStateCommitted"], False)
                self.assertEqual(first_result["physicalHttpAttemptsConsumed"], 0)
                self.assertEqual(
                    first_result["returnedRows"], EXPECTED_RETAINED_MINUTES
                )
                self.assertEqual(first_result["strictEmptyJobs"], 3)
                self.assertEqual(first_result["businessErrorJobs"], 0)
                self.assertEqual(len(first_result["residualGaps"]), 3)
                self.assertEqual(
                    {_residual_gap_key(item) for item in first_result["residualGaps"]},
                    rejected_keys,
                )
                self.assertEqual(
                    {
                        str(job_id)
                        for item in first_result["residualGaps"]
                        for job_id in item["strictEmptyJobIds"]
                    },
                    rejected_job_ids,
                )
                for residual in first_result["residualGaps"]:
                    self.assertEqual(residual["businessErrorJobIds"], [])
                    self.assertEqual(len(residual["strictEmptyJobIds"]), 1)
                self.assertEqual(
                    orchestrator.sha256_file(
                        Path(orchestration["staging"]["indexPath"])
                    ),
                    pre_repair_index_sha,
                )
                for item in contract["bindings"]["histories"]:
                    self.assertEqual(
                        orchestrator.sha256_file(Path(item["path"])),
                        pre_repair_history_shas[item["baseSymbol"]],
                    )
                incomplete_state = orchestrator.read_json(state_path)
                self.assertEqual(incomplete_state["phase"], "repair-v9-running")
                overlay_path = self._write_valid_empty_overlay(
                    stage,
                    plan_path,
                    authorization_path,
                    first_result,
                    incomplete_state,
                )
                repair_result = orchestrator.repair_stage_api_v9(
                    orchestration_path,
                    state_path,
                    repair_plan_path=plan_path,
                    expected_repair_plan_sha256=orchestrator.sha256_file(plan_path),
                    max_physical_requests=0,
                    allow_network=False,
                    workers=2,
                    resolution_overlay_path=overlay_path,
                    expected_resolution_overlay_sha256=orchestrator.sha256_file(
                        overlay_path
                    ),
                    transport=forbidden_network,
                )
                self.assertEqual(repair_result["status"], "complete")
                self.assertIs(repair_result["historyIndexStateCommitted"], True)
                self.assertEqual(repair_result["physicalHttpAttemptsConsumed"], 0)
                self.assertEqual(
                    repair_result["returnedRows"], EXPECTED_RETAINED_MINUTES
                )
                self.assertEqual(repair_result["strictEmptyJobs"], 3)
                self.assertEqual(repair_result["businessErrorJobs"], 0)
                self.assertEqual(len(repair_result["reviewedDocumentedGaps"]), 3)
                for reviewed in repair_result["reviewedDocumentedGaps"]:
                    self.assertEqual(reviewed["resolutionKind"], "valid-empty")
                    self.assertEqual(reviewed["businessErrorJobIds"], [])
                    self.assertIsNone(
                        reviewed["candidateExhaustionEvidenceSha256"]
                    )
                    self.assertEqual(len(reviewed["strictEmptyJobIds"]), 1)
                overlay = orchestrator.read_json(overlay_path)
                self.assertEqual(len(overlay["resolutions"]), 3)
                for resolution in overlay["resolutions"]:
                    self.assertEqual(resolution["resolutionKind"], "valid-empty")
                    self.assertEqual(resolution["requiredEventIntersection"], [])
                    self.assertEqual(resolution["businessErrorJobIds"], [])
                    self.assertIsNone(
                        resolution["candidateExhaustionEvidenceSha256"]
                    )

                bound_path = stage / "bound-bootstrap-plan-v9.json"
                with orchestrator._api_execution_mutex(
                    mutex_path, create=False
                ) as capability:
                    finalized = orchestrator.finalize_bound_plan.__wrapped__(
                        orchestration_path,
                        state_path,
                        bound_path,
                        _api_mutex_capability=capability,
                    )
                self.assertEqual(finalized["status"], "complete")
                bound = orchestrator.read_json(bound_path)
                evidence = bound["apiRepairV9Evidence"]
                self.assertEqual(
                    tuple(evidence), bootstrap.V9_API_REPAIR_PUBLISH_EVIDENCE_KEYS
                )
                replay = bootstrap.validate_v9_api_repair_evidence(bound)
                self.assertIsNotNone(replay)
                self.assertEqual(replay["publishEvidence"], evidence)
                for action in bound["actions"]:
                    base = action["baseSymbol"]
                    effective = replay["effectiveSourceSegmentsByBase"][base]
                    self.assertEqual(action["sourceSegments"], effective)
                    self.assertEqual(action["frameTemplate"]["sourceSegments"], effective)

                report_path = (
                    root / "validation" / "reports"
                    / orchestrator.FORMAL_APPLY_REPORT_NAME
                )
                with orchestrator._api_execution_mutex(
                    mutex_path, create=False
                ) as capability:
                    published = orchestrator.publish_bound_plan.__wrapped__(
                        orchestration_path,
                        state_path,
                        bound_path,
                        orchestrator.sha256_file(bound_path),
                        report_path,
                        _api_mutex_capability=capability,
                    )
                self.assertEqual(published["status"], "complete")
                self.assertEqual(published["appliedFrames"], 5)
                self.assertEqual(orchestrator.read_json(state_path)["phase"], "formal-published")
                apply_report = orchestrator.read_json(report_path)
                self.assertEqual(apply_report["apiRepairEvidence"], evidence)
                formal = orchestrator.read_json(formal_index)
                for action in bound["actions"]:
                    base = action["baseSymbol"]
                    frame = formal["symbols"][base]["timeframes"]["1m"]
                    self.assertEqual(frame["sourceSegments"], action["sourceSegments"])
                    self.assertEqual(frame["bootstrapApply"]["apiRepairEvidence"], evidence)
                    self.assertEqual(frame["coverageAudit"]["apiRepairEvidence"], evidence)
                    staged = Path(action["stagedHistoryFile"])
                    published_history = (
                        root / "public" / "data" / "history" / base / "1m.json"
                    )
                    self.assertEqual(
                        orchestrator.sha256_file(published_history),
                        orchestrator.sha256_file(staged),
                    )


if __name__ == "__main__":
    unittest.main()
