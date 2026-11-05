from __future__ import annotations

import argparse
import copy
import json
import shutil
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_v9_repair_source_override_evidence as evidence


def _hex_id(label: str) -> str:
    return evidence._sha256_bytes(label.encode("utf-8"))


def _history_row(timestamp_ms: int, price: str = "100") -> dict[str, object]:
    return {
        "time": timestamp_ms // 1000,
        "open": price,
        "high": price,
        "low": price,
        "close": price,
        "volume": "1",
    }


def _identity_boundaries(root: Path) -> list[dict[str, object]]:
    reports = root / "validation" / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    source_reports = Path(evidence.__file__).resolve().parent / "reports"
    discovery = reports / "full_history_bootstrap_plan.json"
    research = reports / "rare_symbol_source_research.json"
    shutil.copyfile(source_reports / discovery.name, discovery)
    shutil.copyfile(source_reports / research.name, research)
    return [
        evidence._identity_boundary_authority_from_discovery(
            discovery,
            expected_sha256=evidence._sha256_bytes(discovery.read_bytes()),
        )
    ]


def _current_ustc_spot_identity_payload() -> dict[str, object]:
    return {
        "retCode": 0,
        "retMsg": "OK",
        "result": {
            "category": "spot",
            "list": [
                {
                    "symbolId": 199,
                    "symbol": "USTCUSDT",
                    "baseCoin": "USTC",
                    "quoteCoin": "USDT",
                    "innovation": "0",
                    "status": "Trading",
                    "marginTrading": "none",
                    "stTag": "0",
                    "lotSizeFilter": {
                        "basePrecision": "0.1",
                        "quotePrecision": "0.00000001",
                        "maxOrderQty": "633900000",
                        "minOrderQty": "0.1",
                        "minOrderAmt": "1",
                        "maxOrderAmt": "2000000",
                    },
                    "priceFilter": {"tickSize": "0.000001"},
                    "riskParameters": {
                        "priceLimitRatioX": "0.1",
                        "priceLimitRatioY": "0.2",
                    },
                    "symbolType": "",
                    "xstockMultiplier": "1",
                }
            ],
        },
        "retExtInfo": {},
        "time": 1786756376978,
    }


def _superseded_attempt(root: Path) -> dict[str, object]:
    del root
    evidence_parent = Path(evidence.__file__).resolve().parent / "evidence"
    manifest_path = (
        evidence_parent / evidence.FROZEN_FAILED_COLLECTION["manifestFileName"]
    )
    evidence_root = (
        evidence_parent / evidence.FROZEN_FAILED_COLLECTION["evidenceRootName"]
    )
    return evidence._snapshot_superseded_collection_attempt(
        manifest_path, evidence_root, production=True
    )


def _freeze_fixture(
    plan: dict[str, object], result: dict[str, object], root: Path
) -> tuple[dict[str, object], dict[str, object], dict[str, object], dict[str, object]]:
    contract = plan["contract"]
    assert isinstance(contract, dict)
    plan["contractSha256"] = evidence._sha256_json(contract)
    result["contractSha256"] = plan["contractSha256"]
    plan_raw = evidence._canonical_bytes(plan)
    plan_ref = {
        "path": str((root / "api-repair-plan.json").resolve()),
        "sha256": evidence._sha256_bytes(plan_raw),
        "bytes": len(plan_raw),
        "schemaVersion": plan["schemaVersion"],
        "status": plan["status"],
        "contractSha256": plan["contractSha256"],
    }
    result["repairPlanSha256"] = plan_ref["sha256"]
    result_raw = evidence._canonical_bytes(result)
    result_ref = {
        "path": str((root / "bounded-api-repair-report.json").resolve()),
        "sha256": evidence._sha256_bytes(result_raw),
        "bytes": len(result_raw),
        "schemaVersion": result["schemaVersion"],
        "status": result["status"],
        "contractSha256": result["contractSha256"],
        "executionId": result["executionId"],
        "historyIndexStateCommitted": result["historyIndexStateCommitted"],
        "repairPlanSha256": result["repairPlanSha256"],
    }
    expected_plan = {
        "schemaVersion": plan["schemaVersion"],
        "status": plan["status"],
        "sha256": plan_ref["sha256"],
        "bytes": plan_ref["bytes"],
        "contractSha256": plan["contractSha256"],
    }
    expected_result = {
        "schemaVersion": result["schemaVersion"],
        "status": result["status"],
        "sha256": result_ref["sha256"],
        "bytes": result_ref["bytes"],
        "contractSha256": result["contractSha256"],
        "executionId": result["executionId"],
    }
    return plan_ref, result_ref, expected_plan, expected_result


def _build_fixture(root: Path) -> dict[str, object]:
    actionable: list[dict[str, object]] = []
    pieces: list[dict[str, object]] = []
    jobs: list[dict[str, object]] = []
    neighbours: dict[str, dict[int, dict[str, object]]] = {}
    frame_audits: dict[str, dict[str, object]] = {}

    for rule_index, rule in enumerate(evidence.DEFAULT_POLICY["rules"]):
        base = str(rule["baseSymbol"])
        start = evidence._parse_iso_ms(rule["start"])
        end = evidence._parse_iso_ms(rule["end"])
        gap_id = _hex_id(f"gap-{rule_index}")
        piece_id = _hex_id(f"piece-{rule_index}")
        actionable.append(
            {
                "baseSymbol": base,
                "kind": "internal",
                "startMs": start,
                "endExclusiveMs": end,
                "gapId": gap_id,
            }
        )
        pieces.append(
            {
                "baseSymbol": base,
                "gapId": gap_id,
                "gapKind": "internal",
                "segmentIndex": 0,
                "contractSource": rule["originalContractSource"],
                "source": rule["originalAdapterSource"],
                "marketSymbol": rule["originalMarketSymbol"],
                "priceFactor": 1.0,
                "startMs": start,
                "endExclusiveMs": end,
                "sourcePieceId": piece_id,
            }
        )
        page_size = 300 if rule["originalAdapterSource"] == "okx" else 1000
        cursor = start
        page_index = 0
        while cursor < end:
            job_end = min(end, cursor + page_size * evidence.INTERVAL_MS)
            jobs.append(
                {
                    "baseSymbol": base,
                    "gapId": gap_id,
                    "sourcePieceId": piece_id,
                    "pageIndex": page_index,
                    "start": cursor,
                    "endExclusive": job_end,
                    "jobId": _hex_id(f"job-{rule_index}-{page_index}"),
                }
            )
            cursor = job_end
            page_index += 1
        neighbours.setdefault(base, {})[start - evidence.INTERVAL_MS] = _history_row(
            start - evidence.INTERVAL_MS
        )
        neighbours.setdefault(base, {})[end] = _history_row(end)
        frame_audits.setdefault(
            base, {"baseSymbol": base, "requiredEventMinutes": []}
        )

    histories = []
    for base in sorted(neighbours):
        times = sorted(neighbours[base])
        history_path = root / "histories" / base / "1m.json"
        history_raw = evidence._canonical_bytes(
            [neighbours[base][timestamp] for timestamp in times]
        )
        history_path.parent.mkdir(parents=True, exist_ok=True)
        history_path.write_bytes(history_raw)
        histories.append(
            {
                "baseSymbol": base,
                "path": str(evidence._absolute_lexical(history_path)),
                "sha256": evidence._sha256_bytes(history_raw),
                "bytes": len(history_raw),
                "count": len(times),
                "start": evidence._iso_ms(times[0]),
                "end": evidence._iso_ms(times[-1]),
                "requestedStart": evidence._iso_ms(times[0]),
                "requestedEnd": evidence._iso_ms(times[-1]),
            }
        )
    contract: dict[str, object] = {
        "bindings": {"histories": histories},
        "frameAudits": [frame_audits[base] for base in sorted(frame_audits)],
        "actionableGaps": actionable,
        "sourcePieces": pieces,
        "jobs": jobs,
    }
    plan: dict[str, object] = {
        "schemaVersion": "full-history-api-repair-plan-v8",
        "status": "review-required",
        "contractSha256": "",
        "contract": contract,
    }
    result: dict[str, object] = {
        "schemaVersion": "full-history-api-repair-result-v8",
        "status": "incomplete",
        "repairPlanSha256": "",
        "contractSha256": "",
        "executionId": _hex_id("execution"),
        "historyIndexStateCommitted": False,
    }
    plan_ref, result_ref, expected_plan, expected_result = _freeze_fixture(
        plan, result, root
    )
    Path(str(plan_ref["path"])).write_bytes(evidence._canonical_bytes(plan))
    Path(str(result_ref["path"])).write_bytes(evidence._canonical_bytes(result))
    identity_boundaries = _identity_boundaries(root)
    superseded_attempt = _superseded_attempt(root)
    manifest = evidence.build_collection_manifest_core(
        plan,
        result,
        plan_ref,
        result_ref,
        neighbours,
        identity_boundaries=identity_boundaries,
        supersedes_collection_attempt=superseded_attempt,
        expected_plan=expected_plan,
        expected_result=expected_result,
    )
    return {
        "plan": plan,
        "result": result,
        "planRef": plan_ref,
        "resultRef": result_ref,
        "expectedPlan": expected_plan,
        "expectedResult": expected_result,
        "neighbours": neighbours,
        "identityBoundaries": identity_boundaries,
        "supersededCollectionAttempt": superseded_attempt,
        "manifest": manifest,
    }


def _identity_payload(request: dict[str, object], minimum_start: int) -> object:
    contract = request["contractSource"]
    symbol = str(request["marketSymbol"])
    base = symbol.split("-")[0] if "-" in symbol else symbol[:-4]
    if contract in {"bybit", "bybit_spot"}:
        category = "spot" if contract == "bybit_spot" else "linear"
        row: dict[str, object] = {
            "symbol": symbol,
            "baseCoin": base,
            "quoteCoin": "USDT",
            "status": "Trading",
        }
        if contract == "bybit":
            row["contractType"] = "LinearPerpetual"
            row["launchTime"] = str(
                minimum_start - 30 * 24 * 60 * 60 * 1000
            )
        return {
            "retCode": 0,
            "retMsg": "OK",
            "result": {"category": category, "list": [row]},
        }
    inst_type = "SPOT" if contract == "okx_spot" else "SWAP"
    row = {
        "instId": symbol,
        "instType": inst_type,
        "listTime": str(minimum_start - 30 * 24 * 60 * 60 * 1000),
        "state": "live",
    }
    if contract == "okx_spot":
        row.update({"baseCcy": base, "quoteCcy": "USDT"})
    else:
        row.update({"ctValCcy": base, "settleCcy": "USDT", "uly": f"{base}-USDT"})
    return {"code": "0", "msg": "", "data": [row]}


def _candle_payload(request: dict[str, object], price: str = "100") -> object:
    rows = [
        [str(timestamp), price, price, price, price, "1", "1"]
        for timestamp in range(
            int(request["startMs"]),
            int(request["endExclusiveMs"]),
            evidence.INTERVAL_MS,
        )
    ]
    rows.reverse()
    if request["source"] == "okx":
        rows = [row + ["1", "1"] for row in rows]
        return {"code": "0", "msg": "", "data": rows}
    return {
        "retCode": 0,
        "retMsg": "OK",
        "result": {
            "category": "spot" if request["source"] == "bybit_spot" else "linear",
            "symbol": request["marketSymbol"],
            "list": rows,
        },
    }


def _raw_artifact(
    request: dict[str, object],
    payload: object,
    root: Path,
    collection_attempt_id: str,
) -> dict[str, object]:
    body = evidence._canonical_bytes(payload)
    request_id = str(request["requestId"])
    raw_path = str(
        evidence._absolute_lexical(root / "raw" / f"{request_id}.json.raw")
    )
    receipt_path = str(
        evidence._absolute_lexical(
            root / "receipts" / f"{request_id}.receipt.json"
        )
    )
    receipt = {
        "schemaVersion": evidence.RAW_RECEIPT_SCHEMA,
        "collectionAttemptId": collection_attempt_id,
        "requestId": request_id,
        "canonicalUrl": request["canonicalUrl"],
        "finalUrl": request["canonicalUrl"],
        "httpStatus": 200,
        "contentType": "application/json",
        "rawPath": raw_path,
        "rawBytes": len(body),
        "rawSha256": evidence._sha256_bytes(body),
    }
    return {
        "body": body,
        "bodyPath": raw_path,
        "receiptBytes": evidence._canonical_bytes(receipt),
        "receiptPath": receipt_path,
    }


def _all_raw(manifest: dict[str, object], root: Path) -> dict[str, dict[str, object]]:
    overrides = manifest["overrides"]
    assert isinstance(overrides, list)
    minimum_by_identity: dict[str, int] = {}
    for override in overrides:
        assert isinstance(override, dict)
        identity = str(override["identityRequestId"])
        minimum_by_identity[identity] = min(
            minimum_by_identity.get(identity, int(override["startMs"])),
            int(override["startMs"]),
        )
    result: dict[str, dict[str, object]] = {}
    requests = manifest["requests"]
    assert isinstance(requests, list)
    for request in requests:
        assert isinstance(request, dict)
        if request["kind"] == "identity":
            payload = _identity_payload(
                request, minimum_by_identity[str(request["requestId"])]
            )
        else:
            payload = _candle_payload(request)
        result[str(request["requestId"])] = _raw_artifact(
            request, payload, root, str(manifest["collectionAttemptId"])
        )
    return result


class V9OverrideEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temporary.name)
        cls.fixture = _build_fixture(cls.root)
        cls.manifest = cls.fixture["manifest"]
        assert isinstance(cls.manifest, dict)
        cls.raw = _all_raw(cls.manifest, cls.root / "evidence")
        manifest_envelope = evidence._manifest_envelope(cls.manifest)
        manifest_bytes = evidence._canonical_bytes(manifest_envelope)
        cls.manifest_ref = {
            "path": str((cls.root / "manifest.json").resolve()),
            "sha256": evidence._sha256_bytes(manifest_bytes),
            "bytes": len(manifest_bytes),
            "manifestSha256": manifest_envelope["manifestSha256"],
        }
        cls.report = evidence.build_verified_report_core(
            cls.manifest,
            cls.fixture["plan"],
            cls.fixture["result"],
            cls.fixture["neighbours"],
            cls.raw,
            manifest_file_ref=cls.manifest_ref,
            expected_plan=cls.fixture["expectedPlan"],
            expected_result=cls.fixture["expectedResult"],
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def validate_manifest(self, manifest: dict[str, object]) -> dict[str, object]:
        return evidence.validate_collection_manifest(
            manifest,
            self.fixture["plan"],
            self.fixture["result"],
            self.fixture["neighbours"],
            expected_plan=self.fixture["expectedPlan"],
            expected_result=self.fixture["expectedResult"],
        )

    def validate_report(
        self, report: dict[str, object], raw: dict[str, dict[str, object]] | None = None
    ) -> dict[str, object]:
        return evidence.validate_verified_report(
            report,
            self.manifest,
            self.fixture["plan"],
            self.fixture["result"],
            self.fixture["neighbours"],
            self.raw if raw is None else raw,
            manifest_file_ref=self.manifest_ref,
            expected_plan=self.fixture["expectedPlan"],
            expected_result=self.fixture["expectedResult"],
        )

    def test_happy_path_exact_counts_and_evidence_present_jobs(self) -> None:
        validation = self.validate_manifest(self.manifest)
        self.assertEqual(validation["counts"]["overrides"], 17)
        self.assertEqual(validation["counts"]["repairCandleArtifacts"], 45)
        self.assertEqual(validation["counts"]["boundaryCandleArtifacts"], 34)
        self.assertEqual(validation["counts"]["artifacts"], 84)
        self.assertEqual(validation["counts"]["originalJobsSuperseded"], 112)
        report_validation = self.validate_report(self.report)
        self.assertEqual(report_validation["counts"]["normalizedRows"], 30_398)
        jobs = self.report["overrideContract"]["evidencePresentJobs"]
        self.assertEqual(len(jobs), 45)
        self.assertEqual(len({job["canonicalUrl"] for job in jobs}), 45)
        self.assertTrue(all(job["networkEligible"] is False for job in jobs))
        self.assertTrue(all(job["maximumHttpAttempts"] == 0 for job in jobs))
        self.assertTrue(
            all(
                set(job["evidenceArtifact"])
                == {
                    "artifactId",
                    "path",
                    "sha256",
                    "bytes",
                    "receiptPath",
                    "receiptSha256",
                    "normalizedRows",
                    "normalizedRowsSha256",
                }
                for job in jobs
            )
        )

    def test_retry02_names_and_v3_schemas_are_fail_closed(self) -> None:
        self.assertEqual(
            evidence.RETRY_MANIFEST_FILE_NAME,
            "v9-repair-source-overrides-20260815-retry02.manifest.json",
        )
        self.assertEqual(
            evidence.RETRY_EVIDENCE_ROOT_NAME,
            "v9-repair-source-overrides-20260815-retry02",
        )
        self.assertTrue(evidence.POLICY_SCHEMA.endswith("-v3"))
        self.assertTrue(evidence.MANIFEST_SCHEMA.endswith("-v3"))
        self.assertTrue(evidence.REPORT_SCHEMA.endswith("-v3"))
        self.assertTrue(evidence.CONTRACT_SCHEMA.endswith("-v3"))
        self.assertTrue(evidence.BUNDLE_SCHEMA.endswith("-v3"))
        self.assertEqual(
            evidence.DEFAULT_POLICY_SHA256,
            "e94cccf9d70c2e4f3f9701fb837021af70eed01639487a3336134e8b5f563a63",
        )

    def test_retry01_failure_audit_and_rejected_rules_are_exact(self) -> None:
        superseded = self.manifest["supersedesCollectionAttempt"]
        self.assertEqual(
            superseded["closedInventory"],
            {
                key: evidence.FROZEN_FAILED_COLLECTION[key]
                for key in ("rawFiles", "receiptFiles", "files", "bytes", "treeSha256")
            },
        )
        self.assertEqual(superseded["collectionCompletedRequests"], 93)
        self.assertEqual(superseded["totalRequests"], 93)
        self.assertEqual(
            superseded["publishedArtifacts"],
            {"report": False, "overrideContract": False, "bundle": False},
        )
        self.assertEqual(
            superseded["failedBoundaryProjections"],
            list(evidence.FROZEN_FAILED_BOUNDARY_PROJECTIONS),
        )
        self.assertEqual(
            superseded["failedBoundaryProjectionsSha256"],
            "dc9a9dac3806e4d1bc04f7c0943a17688163d7c8f404d2b047d6d5afd3b8728b",
        )
        rejected_ids = {
            item["overrideId"] for item in evidence.FROZEN_FAILED_BOUNDARY_PROJECTIONS
        }
        self.assertFalse(
            rejected_ids & {item["overrideId"] for item in self.manifest["overrides"]}
        )
        self.assertEqual(
            [item["rejectedRule"] for item in evidence.FROZEN_FAILED_BOUNDARY_PROJECTIONS],
            list(evidence.FROZEN_REJECTED_OVERRIDE_RULES),
        )
        previous = superseded["supersedesPreviousCollectionAttempt"]
        self.assertEqual(
            previous["manifest"]["sha256"],
            evidence.FROZEN_PREVIOUS_FAILED_COLLECTION["manifestSha256"],
        )

    def test_retry01_failed_projection_mutations_fail_even_when_rehashed(self) -> None:
        for label, mutate in (
            (
                "ratio",
                lambda item: item["failedBoundaryProjections"][0][
                    "fieldRatios"
                ].__setitem__("open", "0.02"),
            ),
            (
                "rejected source",
                lambda item: item["failedBoundaryProjections"][0][
                    "rejectedRule"
                ].__setitem__("replacementMarketSymbol", "EVIL-USDT"),
            ),
            (
                "embedded retry00",
                lambda item: item["supersedesPreviousCollectionAttempt"][
                    "closedInventory"
                ].__setitem__("bytes", 1),
            ),
        ):
            with self.subTest(label=label):
                manifest = copy.deepcopy(self.manifest)
                superseded = manifest["supersedesCollectionAttempt"]
                mutate(superseded)
                superseded["failedBoundaryProjectionsSha256"] = evidence._sha256_json(
                    superseded["failedBoundaryProjections"]
                )
                with self.assertRaises(evidence.V9OverrideEvidenceError):
                    self.validate_manifest(manifest)

    def test_real_bybit_spot_payload_uses_explicit_identity_boundary(self) -> None:
        request = next(
            item
            for item in self.manifest["requests"]
            if item["kind"] == "identity"
            and item["contractSource"] == "bybit_spot"
            and item["marketSymbol"] == "USTCUSDT"
        )
        failed_id = evidence.FROZEN_PREVIOUS_FAILED_COLLECTION["failedRequestId"]
        production_raw_path = (
            Path(evidence.__file__).resolve().parent
            / "evidence"
            / evidence.FROZEN_FAILED_COLLECTION["evidenceRootName"]
            / "raw"
            / f"{failed_id}.json.raw"
        )
        raw = production_raw_path.read_bytes()
        self.assertEqual(len(raw), 646)
        self.assertEqual(
            evidence._sha256_bytes(raw),
            "299b2cea871cbc4fe27af2f8b54cf9cbf59beffab34fe4dc4050c48a4d539aef",
        )
        payload = evidence._json_no_duplicate_keys(raw, "real USTC identity payload")
        summary = evidence._identity_summary(
            request,
            payload,
            evidence._parse_iso_ms("2022-10-26T03:01:00+00:00"),
            identity_boundary=self.manifest["identityBoundaries"][0],
        )
        self.assertIsNone(summary["launchTimeMs"])
        self.assertEqual(summary["launchTimeAvailability"], "not-returned")
        self.assertEqual(
            summary["identityBoundarySource"]["boundaryMs"], 1_653_796_800_000
        )

    def test_ustc_bybit_spot_status_must_be_exact_trading(self) -> None:
        request = next(
            item
            for item in self.manifest["requests"]
            if item["kind"] == "identity"
            and item["contractSource"] == "bybit_spot"
            and item["marketSymbol"] == "USTCUSDT"
        )
        minimum = evidence._parse_iso_ms("2022-10-26T03:01:00+00:00")
        valid = _current_ustc_spot_identity_payload()
        summary = evidence._identity_summary(
            request,
            valid,
            minimum,
            identity_boundary=self.manifest["identityBoundaries"][0],
        )
        self.assertEqual(summary["status"], "Trading")
        for status in ("Closed", "", "trading"):
            with self.subTest(status=status):
                payload = _current_ustc_spot_identity_payload()
                payload["result"]["list"][0]["status"] = status
                with self.assertRaisesRegex(
                    evidence.V9OverrideEvidenceError, "exact Trading"
                ):
                    evidence._identity_summary(
                        request,
                        payload,
                        minimum,
                        identity_boundary=self.manifest["identityBoundaries"][0],
                    )

    def test_identity_boundary_authority_mutations_fail_closed(self) -> None:
        mutations = (
            (
                "wrong boundary",
                lambda item: item.__setitem__(
                    "boundaryMs", item["boundaryMs"] + evidence.INTERVAL_MS
                ),
            ),
            (
                "wrong research",
                lambda item: item["researchEvidence"].__setitem__(
                    "sha256", _hex_id("wrong-research")
                ),
            ),
            (
                "wrong requested start",
                lambda item: item.__setitem__(
                    "discoveryRequestedStart", "2022-05-29T04:01:00+00:00"
                ),
            ),
            (
                "wrong discovery source",
                lambda item: item["discoveryActionSourceSegment"].__setitem__(
                    "source", "binance_spot"
                ),
            ),
        )
        for label, mutate in mutations:
            with self.subTest(label=label):
                manifest = copy.deepcopy(self.manifest)
                mutate(manifest["identityBoundaries"][0])
                manifest["collectionAttemptId"] = evidence._sha256_json(
                    {key: value for key, value in manifest.items() if key != "collectionAttemptId"}
                )
                with self.assertRaises(evidence.V9OverrideEvidenceError):
                    self.validate_manifest(manifest)

    def test_only_exact_ustc_spot_may_omit_launch_time(self) -> None:
        request = next(
            copy.deepcopy(item)
            for item in self.manifest["requests"]
            if item["kind"] == "identity" and item["contractSource"] == "bybit_spot"
        )
        request["marketSymbol"] = "EVILUSDT"
        payload = _current_ustc_spot_identity_payload()
        payload["result"]["list"][0]["symbol"] = "EVILUSDT"
        payload["result"]["list"][0]["baseCoin"] = "EVIL"
        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "only frozen USTC"
        ):
            evidence._identity_summary(
                request,
                payload,
                evidence._parse_iso_ms("2022-10-26T03:01:00+00:00"),
                identity_boundary=self.manifest["identityBoundaries"][0],
            )

    def test_optional_ustc_spot_launch_time_must_still_be_valid(self) -> None:
        request = next(
            item
            for item in self.manifest["requests"]
            if item["kind"] == "identity" and item["contractSource"] == "bybit_spot"
        )
        minimum = evidence._parse_iso_ms("2022-10-26T03:01:00+00:00")
        for label, launch, succeeds in (
            ("valid", str(minimum - evidence.INTERVAL_MS), True),
            ("not numeric", "never", False),
            ("after gap", str(minimum + evidence.INTERVAL_MS), False),
        ):
            with self.subTest(label=label):
                payload = _current_ustc_spot_identity_payload()
                payload["result"]["list"][0]["launchTime"] = launch
                if succeeds:
                    summary = evidence._identity_summary(
                        request,
                        payload,
                        minimum,
                        identity_boundary=self.manifest["identityBoundaries"][0],
                    )
                    self.assertEqual(
                        summary["launchTimeAvailability"], "returned-and-valid"
                    )
                else:
                    with self.assertRaises(evidence.V9OverrideEvidenceError):
                        evidence._identity_summary(
                            request,
                            payload,
                            minimum,
                            identity_boundary=self.manifest["identityBoundaries"][0],
                        )

    def test_superseded_failed_collection_cannot_be_adopted_or_relabelled(self) -> None:
        manifest = copy.deepcopy(self.manifest)
        manifest["supersedesCollectionAttempt"]["artifactsAdopted"] = True
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            self.validate_manifest(manifest)

        request = self.manifest["requests"][0]
        raw = dict(self.raw)
        forged = dict(raw[request["requestId"]])
        receipt = json.loads(forged["receiptBytes"])
        receipt["collectionAttemptId"] = _hex_id("superseded-attempt")
        forged["receiptBytes"] = evidence._canonical_bytes(receipt)
        raw[request["requestId"]] = forged
        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "receipt/body binding drifted"
        ):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                raw,
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_manifest_rejects_url_forgery(self) -> None:
        manifest = copy.deepcopy(self.manifest)
        manifest["requests"][0]["canonicalUrl"] += "&evil=1"
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            self.validate_manifest(manifest)

    def test_manifest_rejects_duplicate_url(self) -> None:
        manifest = copy.deepcopy(self.manifest)
        manifest["requests"][1]["canonicalUrl"] = manifest["requests"][0]["canonicalUrl"]
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            self.validate_manifest(manifest)

    def test_manifest_rejects_range_forgery(self) -> None:
        manifest = copy.deepcopy(self.manifest)
        manifest["overrides"][0]["endExclusiveMs"] += evidence.INTERVAL_MS
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            self.validate_manifest(manifest)

    def test_manifest_rejects_factor_forgery(self) -> None:
        manifest = copy.deepcopy(self.manifest)
        manifest["overrides"][0]["priceFactor"] = "1000"
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            self.validate_manifest(manifest)

    def test_manifest_derivation_rejects_custom_subset_policy(self) -> None:
        policy = evidence.canonical_policy(evidence.DEFAULT_POLICY["rules"][:-1])
        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "exact compiled DEFAULT_POLICY"
        ):
            evidence.build_collection_manifest_core(
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["planRef"],
                self.fixture["resultRef"],
                self.fixture["neighbours"],
                policy=policy,
                identity_boundaries=self.fixture["identityBoundaries"],
                supersedes_collection_attempt=self.fixture[
                    "supersededCollectionAttempt"
                ],
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_manifest_derivation_rejects_alternate_replacement_policy(self) -> None:
        rules = copy.deepcopy(evidence.DEFAULT_POLICY["rules"])
        rules[0]["replacementMarketSymbol"] = "BSVUSDC"
        rehashed = evidence.canonical_policy(rules)
        sticky_sha = copy.deepcopy(evidence.DEFAULT_POLICY)
        sticky_sha["rules"][0]["replacementMarketSymbol"] = "BSVUSDC"
        for label, policy in (("rehashed", rehashed), ("sticky SHA", sticky_sha)):
            with self.subTest(label=label), self.assertRaisesRegex(
                evidence.V9OverrideEvidenceError, "exact compiled DEFAULT_POLICY"
            ):
                evidence.build_collection_manifest_core(
                    self.fixture["plan"],
                    self.fixture["result"],
                    self.fixture["planRef"],
                    self.fixture["resultRef"],
                    self.fixture["neighbours"],
                    policy=policy,
                    identity_boundaries=self.fixture["identityBoundaries"],
                    supersedes_collection_attempt=self.fixture[
                        "supersededCollectionAttempt"
                    ],
                    expected_plan=self.fixture["expectedPlan"],
                    expected_result=self.fixture["expectedResult"],
                )

    def _replace_payload(
        self, request: dict[str, object], payload: object
    ) -> dict[str, dict[str, object]]:
        raw = dict(self.raw)
        raw[str(request["requestId"])] = _raw_artifact(
            request,
            payload,
            self.root / "evil",
            str(self.manifest["collectionAttemptId"]),
        )
        return raw

    def test_raw_reparse_rejects_identity_forgery(self) -> None:
        request = next(item for item in self.manifest["requests"] if item["kind"] == "identity")
        payload = _identity_payload(request, 1_000_000_000_000)
        if request["source"] == "okx":
            payload["data"][0]["instId"] = "EVIL-USDT"
        else:
            payload["result"]["list"][0]["symbol"] = "EVILUSDT"
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                self._replace_payload(request, payload),
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_bybit_candles_require_exact_nonmissing_category_and_symbol(self) -> None:
        request = next(
            item
            for item in self.manifest["requests"]
            if item["kind"] == "repair-candles" and item["source"] == "bybit"
        )
        mutations = (
            ("missing category", lambda value: value["result"].pop("category")),
            (
                "wrong category",
                lambda value: value["result"].__setitem__("category", "spot"),
            ),
            ("missing symbol", lambda value: value["result"].pop("symbol")),
            (
                "wrong symbol",
                lambda value: value["result"].__setitem__("symbol", "EVILUSDT"),
            ),
        )
        for label, mutate in mutations:
            with self.subTest(label=label):
                payload = _candle_payload(request)
                mutate(payload)
                with self.assertRaises(evidence.V9OverrideEvidenceError):
                    evidence.build_verified_report_core(
                        self.manifest,
                        self.fixture["plan"],
                        self.fixture["result"],
                        self.fixture["neighbours"],
                        self._replace_payload(request, payload),
                        manifest_file_ref=self.manifest_ref,
                        expected_plan=self.fixture["expectedPlan"],
                        expected_result=self.fixture["expectedResult"],
                    )

    def test_bybit_identity_requires_exact_nonmissing_category_and_symbol(self) -> None:
        request = next(
            item
            for item in self.manifest["requests"]
            if item["kind"] == "identity" and item["source"] == "bybit"
        )
        mutations = (
            ("missing category", lambda value: value["result"].pop("category")),
            (
                "wrong category",
                lambda value: value["result"].__setitem__("category", "spot"),
            ),
            (
                "missing symbol",
                lambda value: value["result"]["list"][0].pop("symbol"),
            ),
            (
                "wrong symbol",
                lambda value: value["result"]["list"][0].__setitem__(
                    "symbol", "EVILUSDT"
                ),
            ),
        )
        for label, mutate in mutations:
            with self.subTest(label=label):
                payload = _identity_payload(request, 1_000_000_000_000)
                mutate(payload)
                with self.assertRaises(evidence.V9OverrideEvidenceError):
                    evidence.build_verified_report_core(
                        self.manifest,
                        self.fixture["plan"],
                        self.fixture["result"],
                        self.fixture["neighbours"],
                        self._replace_payload(request, payload),
                        manifest_file_ref=self.manifest_ref,
                        expected_plan=self.fixture["expectedPlan"],
                        expected_result=self.fixture["expectedResult"],
                    )

    def test_raw_reparse_rejects_missing_row(self) -> None:
        request = next(
            item
            for item in self.manifest["requests"]
            if item["kind"] == "repair-candles" and item["endExclusiveMs"] - item["startMs"] > evidence.INTERVAL_MS
        )
        payload = _candle_payload(request)
        rows = payload["data"] if request["source"] == "okx" else payload["result"]["list"]
        rows.pop()
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                self._replace_payload(request, payload),
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_raw_reparse_rejects_duplicate_row(self) -> None:
        request = next(item for item in self.manifest["requests"] if item["kind"] == "repair-candles")
        payload = _candle_payload(request)
        rows = payload["data"] if request["source"] == "okx" else payload["result"]["list"]
        rows.append(copy.deepcopy(rows[0]))
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                self._replace_payload(request, payload),
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_raw_reparse_rejects_extra_row(self) -> None:
        request = next(item for item in self.manifest["requests"] if item["kind"] == "repair-candles")
        payload = _candle_payload(request)
        rows = payload["data"] if request["source"] == "okx" else payload["result"]["list"]
        extra = copy.deepcopy(rows[-1])
        extra[0] = str(int(request["startMs"]) - evidence.INTERVAL_MS)
        rows.append(extra)
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                self._replace_payload(request, payload),
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_boundary_ratio_over_one_percent_fails(self) -> None:
        request = next(item for item in self.manifest["requests"] if item["kind"] == "boundary-previous")
        payload = _candle_payload(request, "102")
        with self.assertRaisesRegex(evidence.V9OverrideEvidenceError, "exceeds 1%"):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                self._replace_payload(request, payload),
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_event_intersection_fails_manifest_derivation(self) -> None:
        plan = copy.deepcopy(self.fixture["plan"])
        result = copy.deepcopy(self.fixture["result"])
        first = evidence.DEFAULT_POLICY["rules"][0]
        base = first["baseSymbol"]
        audit = next(item for item in plan["contract"]["frameAudits"] if item["baseSymbol"] == base)
        audit["requiredEventMinutes"] = [first["start"]]
        plan_ref, result_ref, expected_plan, expected_result = _freeze_fixture(
            plan, result, self.root / "event"
        )
        with self.assertRaisesRegex(evidence.V9OverrideEvidenceError, "intersects required events"):
            evidence.build_collection_manifest_core(
                plan,
                result,
                plan_ref,
                result_ref,
                self.fixture["neighbours"],
                identity_boundaries=self.fixture["identityBoundaries"],
                supersedes_collection_attempt=self.fixture[
                    "supersededCollectionAttempt"
                ],
                expected_plan=expected_plan,
                expected_result=expected_result,
            )

    def test_raw_sha_tamper_fails(self) -> None:
        request = self.manifest["requests"][0]
        raw = dict(self.raw)
        forged = dict(raw[request["requestId"]])
        forged["body"] = forged["body"] + b" "
        raw[request["requestId"]] = forged
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                raw,
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_report_reparse_rejects_forged_summary(self) -> None:
        report = copy.deepcopy(self.report)
        report["artifacts"][0]["normalizedRowsSha256"] = _hex_id("evil")
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            self.validate_report(report)

    def test_report_requires_exact_current_manifest_file_reference(self) -> None:
        report = copy.deepcopy(self.report)
        report["manifest"]["sha256"] = _hex_id("different-manifest-file")
        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "current manifest file"
        ):
            self.validate_report(report)

    def test_redirected_final_url_fails(self) -> None:
        request = self.manifest["requests"][0]
        raw = dict(self.raw)
        forged = dict(raw[request["requestId"]])
        receipt = json.loads(forged["receiptBytes"])
        receipt["finalUrl"] = "https://evil.invalid/redirect"
        forged["receiptBytes"] = evidence._canonical_bytes(receipt)
        raw[request["requestId"]] = forged
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                raw,
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_receipt_raw_path_must_match_opened_body_path(self) -> None:
        request = self.manifest["requests"][0]
        raw = dict(self.raw)
        forged = dict(raw[request["requestId"]])
        receipt = json.loads(forged["receiptBytes"])
        receipt["rawPath"] = str((self.root / "outside" / "other.raw").resolve())
        forged["receiptBytes"] = evidence._canonical_bytes(receipt)
        raw[request["requestId"]] = forged
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                raw,
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_duplicate_json_key_fails_reparse(self) -> None:
        request = next(item for item in self.manifest["requests"] if item["source"] == "okx")
        body = b'{"code":"0","code":"0","msg":"","data":[]}'
        raw = dict(self.raw)
        artifact = dict(raw[request["requestId"]])
        receipt = json.loads(artifact["receiptBytes"])
        receipt["rawBytes"] = len(body)
        receipt["rawSha256"] = evidence._sha256_bytes(body)
        artifact["body"] = body
        artifact["receiptBytes"] = evidence._canonical_bytes(receipt)
        raw[request["requestId"]] = artifact
        with self.assertRaisesRegex(evidence.V9OverrideEvidenceError, "duplicate JSON key"):
            evidence.build_verified_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.fixture["neighbours"],
                raw,
                manifest_file_ref=self.manifest_ref,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_receipt_requires_application_json_content_type(self) -> None:
        request = self.manifest["requests"][0]
        for label, mutation in (
            (
                "wrong",
                lambda value: value.__setitem__("contentType", "text/html"),
            ),
            ("missing", lambda value: value.pop("contentType")),
        ):
            with self.subTest(label=label):
                raw = dict(self.raw)
                forged = dict(raw[request["requestId"]])
                receipt = json.loads(forged["receiptBytes"])
                mutation(receipt)
                forged["receiptBytes"] = evidence._canonical_bytes(receipt)
                raw[request["requestId"]] = forged
                with self.assertRaises(evidence.V9OverrideEvidenceError):
                    evidence.build_verified_report_core(
                        self.manifest,
                        self.fixture["plan"],
                        self.fixture["result"],
                        self.fixture["neighbours"],
                        raw,
                        manifest_file_ref=self.manifest_ref,
                        expected_plan=self.fixture["expectedPlan"],
                        expected_result=self.fixture["expectedResult"],
                    )

    def test_raw_body_hard_cap_is_enforced_before_reparse(self) -> None:
        request = self.manifest["requests"][0]
        body = b" " * (evidence.MAX_RAW_BODY_BYTES + 1)
        raw = dict(self.raw[request["requestId"]])
        receipt = json.loads(raw["receiptBytes"])
        receipt["rawBytes"] = len(body)
        receipt["rawSha256"] = evidence._sha256_bytes(body)
        raw["body"] = body
        raw["receiptBytes"] = evidence._canonical_bytes(receipt)
        with self.assertRaisesRegex(evidence.V9OverrideEvidenceError, "body-size cap"):
            evidence._artifact_from_raw(
                request,
                raw,
                collection_attempt_id=str(self.manifest["collectionAttemptId"]),
            )

    def test_toctou_snapshot_is_rejected(self) -> None:
        path = self.root / "toctou.json"
        path.write_bytes(b"first")

        def mutate(target: Path) -> None:
            target.write_bytes(b"other")

        with self.assertRaisesRegex(evidence.V9OverrideEvidenceError, "TOCTOU"):
            evidence._read_stable_bytes(path, after_read=mutate)

    def test_bound_history_stream_is_hashed_and_replayed(self) -> None:
        path = self.root / "bound-history.json"
        start = 1_700_000_040_000
        rows = [_history_row(start), _history_row(start + evidence.INTERVAL_MS)]
        raw = evidence._canonical_bytes(rows)
        path.write_bytes(raw)
        binding = {
            "path": str(path.resolve()),
            "sha256": evidence._sha256_bytes(raw),
            "bytes": len(raw),
            "count": 2,
            "start": evidence._iso_ms(start),
            "end": evidence._iso_ms(start + evidence.INTERVAL_MS),
        }
        replayed = evidence._read_history_neighbours(
            binding, {start + evidence.INTERVAL_MS}
        )
        self.assertEqual(replayed[start + evidence.INTERVAL_MS], rows[1])
        forged = dict(binding)
        forged["sha256"] = _hex_id("wrong-history")
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence._read_history_neighbours(
                forged, {start + evidence.INTERVAL_MS}
            )

    def test_partial_atomic_write_never_publishes_destination(self) -> None:
        path = self.root / "partial" / "artifact.raw"
        with self.assertRaises(OSError):
            evidence._publish_immutable(path, b"complete-body", fault_after_bytes=3)
        self.assertFalse(path.exists())
        self.assertEqual(list(path.parent.glob(".*.tmp")), [])

    def test_publish_rejects_parent_directory_swap(self) -> None:
        root = self.root / "parent-swap"
        parent = root / "raw"
        parent.mkdir(parents=True)
        moved = root / "raw-original"

        def swap(target: Path) -> None:
            target.rename(moved)
            target.mkdir()

        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "identity changed"
        ):
            evidence._publish_immutable(
                parent / "artifact.raw",
                b"immutable",
                trusted_root=root,
                after_parent_snapshot=swap,
            )
        self.assertFalse((parent / "artifact.raw").exists())
        self.assertFalse((moved / "artifact.raw").exists())

    def test_evidence_paths_reject_escape_and_every_reparse_level(self) -> None:
        root = self.root / "reparse-levels"
        raw_root = root / "raw"
        receipt_root = root / "receipts"
        raw_root.mkdir(parents=True)
        receipt_root.mkdir()
        raw_file = raw_root / "artifact.raw"
        receipt_file = receipt_root / "artifact.receipt.json"
        raw_file.write_bytes(b"raw")
        receipt_file.write_bytes(b"receipt")

        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence._secure_child(root, "..", "outside.raw")
        outside = self.root / "outside.raw"
        outside.write_bytes(b"outside")
        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "outside its root"
        ):
            evidence._assert_resolved_within(
                root, outside, candidate_must_exist=True
            )

        for label, marked, read_target in (
            ("root", root, raw_file),
            ("raw directory", raw_root, raw_file),
            ("receipt directory", receipt_root, receipt_file),
            ("raw artifact", raw_file, raw_file),
            ("receipt artifact", receipt_file, receipt_file),
        ):
            marked = evidence._absolute_lexical(marked)

            def fake_junction(path: Path, expected: Path = marked) -> bool:
                return evidence._absolute_lexical(path) == expected

            with self.subTest(label=label), mock.patch.object(
                evidence, "_path_is_junction", side_effect=fake_junction
            ):
                with self.assertRaisesRegex(
                    evidence.V9OverrideEvidenceError, "reparse point"
                ):
                    evidence._read_stable_bytes(read_target, trusted_root=root)

        fake_stat = SimpleNamespace(
            st_mode=stat.S_IFDIR,
            st_file_attributes=evidence.FILE_ATTRIBUTE_REPARSE_POINT,
        )
        self.assertTrue(evidence._stat_is_reparse(fake_stat))

    def test_verify_inventory_rejects_unknown_extra_file(self) -> None:
        root = self.root / "unknown-inventory"
        request = self.manifest["requests"][0]
        request_id = request["requestId"]
        (root / "raw").mkdir(parents=True)
        (root / "receipts").mkdir()
        (root / "raw" / f"{request_id}.json.raw").write_bytes(b"raw")
        (root / "receipts" / f"{request_id}.receipt.json").write_bytes(b"receipt")
        for name in ("report.json", "override-contract.json", "bundle.json"):
            (root / name).write_bytes(b"{}")
        (root / "unbound.tmp").write_bytes(b"evil")
        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "inventory is not exact"
        ):
            evidence._verify_evidence_tree_inventory(root, [request])

    def _raw_tree_snapshot_fixture(
        self, label: str
    ) -> tuple[Path, dict[str, object], dict[str, object]]:
        root = self.root / label
        request = self.manifest["requests"][0]
        request_id = str(request["requestId"])
        (root / "raw").mkdir(parents=True)
        (root / "receipts").mkdir()
        (root / "raw" / f"{request_id}.json.raw").write_bytes(b"same-raw")
        (root / "receipts" / f"{request_id}.receipt.json").write_bytes(
            b"same-receipt"
        )
        _, snapshot = evidence._raw_artifacts_and_snapshot_from_disk(
            root, [request]
        )
        return root, request, snapshot

    def test_verify_snapshot_rejects_same_name_directory_replacement(self) -> None:
        for directory_name in ("raw", "receipts"):
            with self.subTest(directory=directory_name):
                root, request, snapshot = self._raw_tree_snapshot_fixture(
                    f"verify-directory-swap-{directory_name}"
                )
                original = root / directory_name
                moved = root / f"{directory_name}-original"
                original.rename(moved)
                original.mkdir()
                request_id = str(request["requestId"])
                filename = (
                    f"{request_id}.json.raw"
                    if directory_name == "raw"
                    else f"{request_id}.receipt.json"
                )
                (original / filename).write_bytes((moved / filename).read_bytes())
                with self.assertRaisesRegex(
                    evidence.V9OverrideEvidenceError, "identity changed"
                ):
                    evidence._recheck_raw_artifact_tree_snapshot(root, snapshot)

    def test_verify_snapshot_rejects_same_name_file_replacement(self) -> None:
        for kind, directory_name, suffix in (
            ("raw", "raw", ".json.raw"),
            ("receipt", "receipts", ".receipt.json"),
        ):
            with self.subTest(kind=kind):
                root, request, snapshot = self._raw_tree_snapshot_fixture(
                    f"verify-file-swap-{kind}"
                )
                path = root / directory_name / f"{request['requestId']}{suffix}"
                moved = root / f"original-{kind}"
                path.rename(moved)
                path.write_bytes(moved.read_bytes())
                with self.assertRaisesRegex(
                    evidence.V9OverrideEvidenceError,
                    "changed across offline verify",
                ):
                    evidence._recheck_raw_artifact_tree_snapshot(root, snapshot)

    def _command_verify_fixture(
        self, label: str
    ) -> tuple[argparse.Namespace, Path]:
        evidence_root = evidence._absolute_lexical(self.root / label)
        manifest_path = evidence._absolute_lexical(
            self.root / f"{label}.manifest.json"
        )
        manifest_envelope = evidence._manifest_envelope(self.manifest)
        manifest_raw = evidence._canonical_bytes(manifest_envelope)
        manifest_path.write_bytes(manifest_raw)
        manifest_ref = evidence._file_ref(
            manifest_path,
            manifest_raw,
            manifestSha256=manifest_envelope["manifestSha256"],
        )
        raw_artifacts = _all_raw(self.manifest, evidence_root)
        for artifact in raw_artifacts.values():
            body_path = Path(str(artifact["bodyPath"]))
            receipt_path = Path(str(artifact["receiptPath"]))
            body_path.parent.mkdir(parents=True, exist_ok=True)
            receipt_path.parent.mkdir(parents=True, exist_ok=True)
            body_path.write_bytes(artifact["body"])
            receipt_path.write_bytes(artifact["receiptBytes"])
        report = evidence.build_verified_report_core(
            self.manifest,
            self.fixture["plan"],
            self.fixture["result"],
            self.fixture["neighbours"],
            raw_artifacts,
            manifest_file_ref=manifest_ref,
            expected_plan=self.fixture["expectedPlan"],
            expected_result=self.fixture["expectedResult"],
        )
        evidence._write_verified_outputs(
            evidence_root,
            manifest_path,
            manifest_raw,
            manifest_envelope,
            report,
        )
        return (
            argparse.Namespace(
                manifest=str(manifest_path), evidence_root=str(evidence_root)
            ),
            evidence_root,
        )

    def _verify_with_midflight_mutation(
        self, args: argparse.Namespace, mutate: object
    ) -> None:
        original_validator = evidence.validate_verified_report

        def mutate_then_validate(*call_args: object, **call_kwargs: object) -> object:
            mutate()
            return original_validator(
                *call_args,
                **call_kwargs,
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

        with mock.patch.object(
            evidence,
            "validate_verified_report",
            side_effect=mutate_then_validate,
        ):
            evidence.command_verify(args)

    def test_command_verify_rejects_midflight_directory_replacement(self) -> None:
        args, root = self._command_verify_fixture("command-directory-swap")
        original = self.root / "command-directory-swap-original-raw"

        def mutate() -> None:
            raw_root = root / "raw"
            raw_root.rename(original)
            raw_root.mkdir()
            for source in original.iterdir():
                shutil.copyfile(source, raw_root / source.name)

        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "identity changed"
        ):
            self._verify_with_midflight_mutation(args, mutate)

    def test_command_verify_rejects_midflight_same_name_file_replacement(self) -> None:
        args, root = self._command_verify_fixture("command-file-swap")
        request_id = str(self.manifest["requests"][0]["requestId"])
        path = root / "raw" / f"{request_id}.json.raw"
        original = self.root / "command-file-swap-original.raw"

        def mutate() -> None:
            path.rename(original)
            path.write_bytes(original.read_bytes())

        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "changed across offline verify"
        ):
            self._verify_with_midflight_mutation(args, mutate)

    def test_collect_requires_explicit_network_gate(self) -> None:
        args = argparse.Namespace(
            allow_network=False,
            manifest="does-not-matter",
            evidence_root="does-not-matter",
        )
        with self.assertRaisesRegex(evidence.V9OverrideEvidenceError, "--allow-network"):
            evidence.command_collect(args)

    def test_collect_one_publishes_raw_before_json_reparse(self) -> None:
        request = self.manifest["requests"][0]
        root = self.root / "raw-first"
        artifact = evidence._collect_one(
            root,
            request,
            collection_attempt_id=str(self.manifest["collectionAttemptId"]),
            fetcher=lambda _url: (200, request["canonicalUrl"], "application/json", b"{bad-json"),
        )
        self.assertTrue((root / "raw" / f"{request['requestId']}.json.raw").exists())
        self.assertTrue(
            (root / "receipts" / f"{request['requestId']}.receipt.json").exists()
        )
        with self.assertRaises(evidence.V9OverrideEvidenceError):
            evidence._artifact_from_raw(
                request,
                artifact,
                collection_attempt_id=str(self.manifest["collectionAttemptId"]),
            )

    def test_collect_one_rejects_partial_raw_receipt_pair(self) -> None:
        request = self.manifest["requests"][1]
        root = self.root / "partial-pair"
        raw_path = root / "raw" / f"{request['requestId']}.json.raw"
        raw_path.parent.mkdir(parents=True)
        raw_path.write_bytes(b"orphan")
        with self.assertRaisesRegex(evidence.V9OverrideEvidenceError, "partial raw/receipt"):
            evidence._collect_one(
                root,
                request,
                collection_attempt_id=str(self.manifest["collectionAttemptId"]),
                fetcher=lambda _url: self.fail("partial evidence must not touch network"),
            )

    def test_collect_one_rejects_oversize_body_without_publication(self) -> None:
        request = self.manifest["requests"][2]
        root = self.root / "oversize"
        with self.assertRaisesRegex(
            evidence.V9OverrideEvidenceError, "raw-body cap"
        ):
            evidence._collect_one(
                root,
                request,
                collection_attempt_id=str(self.manifest["collectionAttemptId"]),
                fetcher=lambda _url: (
                    200,
                    request["canonicalUrl"],
                    "application/json",
                    b"x" * (evidence.MAX_RAW_BODY_BYTES + 1),
                ),
            )
        self.assertFalse(
            (root / "raw" / f"{request['requestId']}.json.raw").exists()
        )


if __name__ == "__main__":
    unittest.main()
