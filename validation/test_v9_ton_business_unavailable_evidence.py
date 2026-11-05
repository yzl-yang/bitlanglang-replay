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
import build_v9_ton_business_unavailable_evidence as evidence


def _synthetic_superseded_attempt(root: Path) -> dict[str, object]:
    request_id = evidence.FROZEN_FAILED_COLLECTION["identityRequestId"]
    old_root = (root / "validation" / "evidence" / "v9-ton-business-unavailable-20260815").resolve()
    projection: dict[str, object] = {
        "requestId": request_id,
        "canonicalUrl": (
            "https://api.bybit.com/v5/market/instruments-info"
            "?category=linear&symbol=TONUSDT"
        ),
        "responseArtifact": {
            "path": str((old_root / "raw" / f"{request_id}.json.raw").resolve()),
            "sha256": evidence.FROZEN_FAILED_COLLECTION["identityRawSha256"],
            "bytes": evidence.FROZEN_FAILED_COLLECTION["identityRawBytes"],
            "httpStatus": 200,
        },
        "receiptArtifact": {
            "path": str(
                (old_root / "receipts" / f"{request_id}.receipt.json").resolve()
            ),
            "sha256": evidence.FROZEN_FAILED_COLLECTION["identityReceiptSha256"],
            "bytes": evidence.FROZEN_FAILED_COLLECTION["identityReceiptBytes"],
        },
        "envelope": {
            "retCode": 0,
            "retMsg": "OK",
            "category": "linear",
            "responseTimeMs": evidence.FROZEN_FAILED_COLLECTION[
                "identityResponseTimeMs"
            ],
        },
        "identity": {
            "symbol": "TONUSDT",
            "baseCoin": "TON",
            "quoteCoin": "USDT",
            "settleCoin": "USDT",
            "contractType": "LinearPerpetual",
            "status": evidence.EXPECTED_IDENTITY_STATUS,
            "launchTimeMs": evidence.EXPECTED_IDENTITY_LAUNCH_MS,
            "deliveryTimeMs": evidence.EXPECTED_IDENTITY_DELIVERY_MS,
            "isPreListing": False,
        },
        "chronology": {
            "maxGapEndExclusiveMs": max(
                item["endExclusiveMs"] for item in evidence._gap_scope_with_ms()
            ),
            "allGapEndsBeforeLaunch": True,
            "launchBeforeDelivery": True,
            "deliveryBeforeResponse": True,
        },
        "validatorExpectation": {"status": "Trading"},
        "disposition": evidence.SUPERSEDED_COLLECTION_DISPOSITION,
    }
    attempt: dict[str, object] = {
        "schemaVersion": evidence.SUPERSEDED_COLLECTION_SCHEMA,
        "status": "failed",
        "failurePhase": evidence.SUPERSEDED_COLLECTION_FAILURE_PHASE,
        "manifest": {
            "path": str(
                (
                    root
                    / "validation"
                    / "evidence"
                    / evidence.FROZEN_FAILED_COLLECTION["manifestFileName"]
                ).resolve()
            ),
            "sha256": evidence.FROZEN_FAILED_COLLECTION["manifestSha256"],
            "bytes": evidence.FROZEN_FAILED_COLLECTION["manifestBytes"],
            "manifestSha256": evidence.FROZEN_FAILED_COLLECTION[
                "manifestSemanticSha256"
            ],
        },
        "evidenceRoot": str(old_root),
        "closedInventory": {
            key: evidence.FROZEN_FAILED_COLLECTION[key]
            for key in ("rawFiles", "receiptFiles", "files", "bytes", "treeSha256")
        },
        "collectionCompletedRequests": 26,
        "totalRequests": 26,
        "publishedArtifacts": {
            "report": False,
            "policyContract": False,
            "bundle": False,
        },
        "error": evidence.SUPERSEDED_COLLECTION_ERROR,
        "identityFailureProjection": projection,
        "identityFailureProjectionSha256": evidence._sha256_json(projection),
        "artifactsAdopted": False,
    }
    return attempt


def _fixture(root: Path) -> dict[str, object]:
    gaps: list[dict[str, object]] = []
    for frozen in evidence._gap_scope_with_ms():
        gaps.append(
            {
                "baseSymbol": "TON",
                "kind": "internal",
                "startMs": frozen["startMs"],
                "endExclusiveMs": frozen["endExclusiveMs"],
                "start": frozen["start"],
                "end": frozen["end"],
                "minutes": frozen["minutes"],
                "rawPreviousMs": frozen["startMs"] - evidence.INTERVAL_MS,
                "rawFollowingMs": frozen["endExclusiveMs"],
                "rawPrevious": evidence._iso_ms(
                    frozen["startMs"] - evidence.INTERVAL_MS
                ),
                "rawFollowing": frozen["end"],
                "gapId": frozen["originalGapId"],
            }
        )
    frame = {
        "baseSymbol": "TON",
        "requiredEventMinutes": ["2024-04-10T02:52:00+00:00"],
        "sourceSegments": [
            {
                "segmentIndex": 0,
                "source": "okx_spot",
                "adapterSource": "okx",
                "marketSymbol": "TON-USDT",
                "priceFactor": 1.0,
                "startMs": evidence._parse_iso_ms("2022-04-29T07:00:00+00:00"),
                "endExclusiveMs": evidence._parse_iso_ms(
                    "2024-03-01T12:31:00+00:00"
                ),
                "start": "2022-04-29T07:00:00+00:00",
                "end": "2024-03-01T12:31:00+00:00",
            }
        ],
    }
    contract = {
        "bindings": {},
        "frameAudits": [frame],
        "actionableGaps": gaps,
        "sourcePieces": [],
        "jobs": [],
    }
    plan: dict[str, object] = {
        "schemaVersion": "full-history-api-repair-plan-v8",
        "status": "review-required",
        "contractSha256": evidence._sha256_json(contract),
        "contract": contract,
    }
    plan_raw = evidence._canonical_bytes(plan)
    plan_path = (root / "api-repair-plan.json").resolve()
    plan_path.write_bytes(plan_raw)
    plan_ref = {
        "path": str(plan_path),
        "sha256": evidence._sha256_bytes(plan_raw),
        "bytes": len(plan_raw),
        "schemaVersion": plan["schemaVersion"],
        "status": plan["status"],
        "contractSha256": plan["contractSha256"],
    }
    result: dict[str, object] = {
        "schemaVersion": "full-history-api-repair-result-v8",
        "status": "incomplete",
        "contractSha256": plan["contractSha256"],
        "executionId": evidence._sha256_bytes(b"synthetic-execution"),
        "historyIndexStateCommitted": False,
        "repairPlanSha256": plan_ref["sha256"],
    }
    result_raw = evidence._canonical_bytes(result)
    result_path = (root / "bounded-api-repair-report.json").resolve()
    result_path.write_bytes(result_raw)
    result_ref = {
        "path": str(result_path),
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
    manifest = evidence.build_collection_manifest_core(
        plan,
        result,
        plan_ref,
        result_ref,
        supersedes_collection_attempt=_synthetic_superseded_attempt(root),
        expected_plan=expected_plan,
        expected_result=expected_result,
    )
    manifest_path = (root / evidence.RETRY_MANIFEST_FILE_NAME).resolve()
    manifest_raw = evidence._canonical_bytes(evidence._manifest_envelope(manifest))
    manifest_path.write_bytes(manifest_raw)
    manifest_ref = evidence._file_ref(
        manifest_path,
        manifest_raw,
        schemaVersion=evidence.MANIFEST_SCHEMA,
        manifestSha256=evidence._sha256_json(manifest),
        collectionAttemptId=manifest["collectionAttemptId"],
        policySha256=manifest["policy"]["policySha256"],
    )
    return {
        "plan": plan,
        "result": result,
        "expectedPlan": expected_plan,
        "expectedResult": expected_result,
        "manifest": manifest,
        "manifestPath": manifest_path,
        "manifestRef": manifest_ref,
    }


def _body_for(request: dict[str, object]) -> bytes:
    role = request["candidateRole"]
    if role == "original-okx-spot":
        payload: object = {
            "code": "51001",
            "msg": "Instrument ID doesn't exist.",
            "data": [],
        }
    elif role in {"binance-spot", "binance-linear"}:
        payload = []
    elif role == "bybit-spot":
        payload = {
            "retCode": 10001,
            "retMsg": "Category is invalid.",
            "result": {},
            "retExtInfo": {},
            "time": 1786755600000,
        }
    elif role == "bybit-linear":
        payload = {
            "retCode": 0,
            "retMsg": "OK",
            "result": {"category": "linear", "list": []},
            "retExtInfo": {},
        }
    elif role == "bybit-linear-identity":
        payload = {
            "retCode": 0,
            "retMsg": "OK",
            "result": {
                "category": "linear",
                "list": [
                    {
                        "symbol": "TONUSDT",
                        "baseCoin": "TON",
                        "quoteCoin": "USDT",
                        "settleCoin": "USDT",
                        "contractType": "LinearPerpetual",
                        "status": evidence.EXPECTED_IDENTITY_STATUS,
                        "launchTime": str(evidence.EXPECTED_IDENTITY_LAUNCH_MS),
                        "deliveryTime": str(evidence.EXPECTED_IDENTITY_DELIVERY_MS),
                        "isPreListing": False,
                    }
                ],
                "nextPageCursor": "",
            },
            "retExtInfo": {},
            "time": 1786771974560,
        }
    else:
        raise AssertionError(role)
    return evidence._canonical_bytes(payload)


def _raw_artifacts(
    manifest: dict[str, object], root: Path
) -> dict[str, dict[str, object]]:
    result: dict[str, dict[str, object]] = {}
    requests = manifest["requests"]
    assert isinstance(requests, list)
    for request in requests:
        assert isinstance(request, dict)
        request_id = str(request["requestId"])
        body = _body_for(request)
        body_path = (root / "raw" / f"{request_id}.json.raw").resolve()
        receipt_path = (
            root / "receipts" / f"{request_id}.receipt.json"
        ).resolve()
        receipt = {
            "schemaVersion": evidence.RAW_RECEIPT_SCHEMA,
            "requestId": request_id,
            "collectionAttemptId": request["collectionAttemptId"],
            "policySha256": request["policySha256"],
            "canonicalUrl": request["canonicalUrl"],
            "finalUrl": request["canonicalUrl"],
            "httpStatus": 200,
            "contentType": "application/json; charset=utf-8",
            "contentEncoding": "",
            "capturedAt": "2026-08-15T01:00:00+00:00",
            "independentGoReviewer": "test-independent-go",
            "rawPath": str(body_path),
            "rawBytes": len(body),
            "rawSha256": evidence._sha256_bytes(body),
        }
        result[request_id] = {
            "body": body,
            "bodyPath": str(body_path),
            "receiptBytes": evidence._canonical_bytes(receipt),
            "receiptPath": str(receipt_path),
        }
    return result


class TonBusinessUnavailableEvidenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name).resolve()
        self.fixture = _fixture(self.root)
        self.manifest = self.fixture["manifest"]
        assert isinstance(self.manifest, dict)
        self.raw = _raw_artifacts(self.manifest, self.root / "evidence")

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _build(self) -> dict[str, object]:
        return evidence.build_reviewed_report_core(
            self.manifest,
            self.fixture["plan"],
            self.fixture["result"],
            self.raw,
            manifest_file_ref=self.fixture["manifestRef"],
            reviewer="test-final-reviewer",
            reviewed_at="2026-08-15T02:00:00+00:00",
            expected_plan=self.fixture["expectedPlan"],
            expected_result=self.fixture["expectedResult"],
        )

    def test_exact_manifest_scope_and_counts(self) -> None:
        validation = evidence.validate_collection_manifest(
            self.manifest,
            self.fixture["plan"],
            self.fixture["result"],
            expected_plan=self.fixture["expectedPlan"],
            expected_result=self.fixture["expectedResult"],
        )
        self.assertEqual(validation["counts"]["gaps"], 5)
        self.assertEqual(validation["counts"]["minutes"], 43)
        self.assertEqual(validation["counts"]["candidateRequests"], 25)
        self.assertEqual(validation["counts"]["identityRequests"], 1)
        self.assertEqual(len(validation["requestIds"]), 26)
        self.assertTrue(evidence._is_sha256(validation["collectionAttemptId"]))
        self.assertEqual(
            validation["policySha256"], evidence.DEFAULT_POLICY["policySha256"]
        )
        self.assertTrue(
            all(
                request["collectionAttemptId"] == validation["collectionAttemptId"]
                and request["policySha256"] == validation["policySha256"]
                for request in self.manifest["requests"]
            )
        )

    def test_retry01_request_ids_are_disjoint_from_failed_attempt(self) -> None:
        old_path = (
            Path(evidence.__file__).resolve().parent
            / "evidence"
            / evidence.FROZEN_FAILED_COLLECTION["manifestFileName"]
        )
        old = json.loads(old_path.read_text(encoding="utf-8"))["manifest"]
        old_ids = {item["requestId"] for item in old["requests"]}
        new_ids = {item["requestId"] for item in self.manifest["requests"]}
        self.assertEqual(len(old_ids), 26)
        self.assertEqual(len(new_ids), 26)
        self.assertTrue(old_ids.isdisjoint(new_ids))

    def test_real_failed_tree_replays_exact_closed_lineage(self) -> None:
        authority = Path(evidence.__file__).resolve().parent / "evidence"
        replay = evidence._snapshot_superseded_collection_attempt(
            authority / evidence.FROZEN_FAILED_COLLECTION["manifestFileName"],
            authority / evidence.FROZEN_FAILED_COLLECTION["evidenceRootName"],
            production=True,
        )
        self.assertEqual(
            replay["closedInventory"],
            {
                key: evidence.FROZEN_FAILED_COLLECTION[key]
                for key in ("rawFiles", "receiptFiles", "files", "bytes", "treeSha256")
            },
        )
        self.assertEqual(replay["collectionCompletedRequests"], 26)
        self.assertEqual(
            replay["publishedArtifacts"],
            {"report": False, "policyContract": False, "bundle": False},
        )
        self.assertFalse(replay["artifactsAdopted"])
        projection = replay["identityFailureProjection"]
        self.assertEqual(projection["identity"]["status"], "Closed")
        self.assertEqual(
            projection["identity"]["launchTimeMs"],
            evidence.EXPECTED_IDENTITY_LAUNCH_MS,
        )
        self.assertEqual(
            projection["identity"]["deliveryTimeMs"],
            evidence.EXPECTED_IDENTITY_DELIVERY_MS,
        )

    def test_superseded_lineage_tamper_matrix_fails_closed(self) -> None:
        base = copy.deepcopy(self.manifest["supersedesCollectionAttempt"])
        cases: list[tuple[str, object]] = []
        value = copy.deepcopy(base)
        value["failurePhase"] = "collection"
        cases.append(("phase", value))
        value = copy.deepcopy(base)
        value["error"] = "different"
        cases.append(("error", value))
        value = copy.deepcopy(base)
        value["artifactsAdopted"] = True
        cases.append(("adopted", value))
        value = copy.deepcopy(base)
        value["publishedArtifacts"]["report"] = True
        cases.append(("formal-report", value))
        value = copy.deepcopy(base)
        value["collectionCompletedRequests"] = 25
        cases.append(("partial", value))
        value = copy.deepcopy(base)
        value["closedInventory"]["treeSha256"] = "0" * 64
        cases.append(("tree", value))
        value = copy.deepcopy(base)
        value["identityFailureProjection"]["identity"]["status"] = "Trading"
        value["identityFailureProjectionSha256"] = evidence._sha256_json(
            value["identityFailureProjection"]
        )
        cases.append(("projection-status", value))
        value = copy.deepcopy(base)
        value["identityFailureProjectionSha256"] = "0" * 64
        cases.append(("projection-sha", value))
        for label, attempt in cases:
            with self.subTest(case=label):
                with self.assertRaises(
                    evidence.TonBusinessUnavailableEvidenceError
                ):
                    evidence._validate_superseded_collection_attempt(
                        attempt, production=True
                    )

    def test_attempt_policy_and_receipt_bindings_reject_drift(self) -> None:
        request = self.manifest["requests"][0]
        for field in ("collectionAttemptId", "policySha256"):
            with self.subTest(receiptField=field):
                raw = copy.deepcopy(self.raw[request["requestId"]])
                receipt = json.loads(raw["receiptBytes"])
                receipt[field] = "0" * 64
                raw["receiptBytes"] = evidence._canonical_bytes(receipt)
                with self.assertRaises(
                    evidence.TonBusinessUnavailableEvidenceError
                ):
                    evidence._candidate_from_raw(request, raw)
        forged = copy.deepcopy(self.manifest)
        forged["requests"][0]["policySha256"] = "0" * 64
        with self.assertRaises(evidence.TonBusinessUnavailableEvidenceError):
            evidence.validate_collection_manifest(
                forged,
                self.fixture["plan"],
                self.fixture["result"],
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_report_is_accepted_by_v9_core_and_full_replay(self) -> None:
        report = self._build()
        validated = evidence.validate_reviewed_report(
            report,
            self.manifest,
            self.fixture["plan"],
            self.fixture["result"],
            self.raw,
            manifest_file_ref=self.fixture["manifestRef"],
            expected_plan=self.fixture["expectedPlan"],
            expected_result=self.fixture["expectedResult"],
        )
        self.assertEqual(report["schemaVersion"], evidence.REPORT_SCHEMA)
        self.assertEqual(report["status"], "reviewed")
        self.assertEqual(report["counts"]["policies"], 5)
        self.assertTrue(evidence._is_sha256(validated["reportSha256"]))

    def test_policy_is_exact_one_okx_probe_per_gap(self) -> None:
        report = self._build()
        policies = report["policyContract"]["policies"]
        self.assertEqual(len(policies), 5)
        self.assertEqual(sum(item["minutes"] for item in policies), 43)
        for policy in policies:
            self.assertEqual(policy["contractSource"], "okx_spot")
            self.assertEqual(policy["adapterSource"], "okx")
            self.assertEqual(policy["marketSymbol"], "TON-USDT")
            self.assertEqual(policy["expectedBusinessError"]["code"], "51001")
            self.assertEqual(policy["requiredEventIntersection"], [])

    def test_business_codes_are_mutually_exclusive_from_empty(self) -> None:
        report = self._build()
        for item in report["candidateExhaustion"]:
            by_role = {
                role["candidateRole"]: candidate
                for role, candidate in zip(
                    evidence.CANDIDATE_ROLES, item["candidates"]
                )
            }
            self.assertEqual(by_role["original-okx-spot"]["classification"], "business-error")
            self.assertEqual(by_role["bybit-spot"]["classification"], "business-error")
            self.assertEqual(by_role["binance-spot"]["classification"], "strict-empty")
            self.assertEqual(by_role["binance-linear"]["classification"], "strict-empty")
            self.assertEqual(by_role["bybit-linear"]["classification"], "strict-empty")

    def test_missing_candidate_fails_closed(self) -> None:
        request_id = self.manifest["requests"][0]["requestId"]
        forged = dict(self.raw)
        del forged[request_id]
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "coverage"
        ):
            evidence.build_reviewed_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                forged,
                manifest_file_ref=self.fixture["manifestRef"],
                reviewer="test-final-reviewer",
                reviewed_at="2026-08-15T02:00:00+00:00",
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_mislabeled_candidate_report_fails_replay(self) -> None:
        report = self._build()
        forged = copy.deepcopy(report)
        forged["candidateExhaustion"][0]["candidates"][0]["classification"] = "strict-empty"
        with self.assertRaises(evidence.TonBusinessUnavailableEvidenceError):
            evidence.validate_reviewed_report(
                forged,
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.raw,
                manifest_file_ref=self.fixture["manifestRef"],
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def _forge_body(self, request: dict[str, object], payload: object) -> dict[str, object]:
        request_id = str(request["requestId"])
        raw = copy.deepcopy(self.raw[request_id])
        body = evidence._canonical_bytes(payload)
        receipt = json.loads(raw["receiptBytes"])
        receipt["rawBytes"] = len(body)
        receipt["rawSha256"] = evidence._sha256_bytes(body)
        raw["body"] = body
        raw["receiptBytes"] = evidence._canonical_bytes(receipt)
        return raw

    def test_partial_in_gap_data_is_not_empty(self) -> None:
        request = next(
            item for item in self.manifest["requests"]
            if item["candidateRole"] == "bybit-linear"
        )
        row = [str(request["startMs"]), "1", "1", "1", "1", "1", "1"]
        forged = self._forge_body(
            request,
            {
                "retCode": 0,
                "retMsg": "OK",
                "result": {"category": "linear", "list": [row]},
            },
        )
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "strict-empty"
        ):
            evidence._candidate_from_raw(request, forged)

    def test_extra_out_of_range_row_is_not_empty(self) -> None:
        request = next(
            item for item in self.manifest["requests"]
            if item["candidateRole"] == "binance-spot"
        )
        row = [
            request["endExclusiveMs"], "1", "1", "1", "1", "1",
            request["endExclusiveMs"] + 59_999, "1", 1, "1", "1", "0",
        ]
        forged = self._forge_body(request, [row])
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "strict empty"
        ):
            evidence._candidate_from_raw(request, forged)

    def test_business_code_disguised_as_empty_is_rejected(self) -> None:
        request = self.manifest["requests"][0]
        forged = self._forge_body(
            request, {"code": "0", "msg": "", "data": []}
        )
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "51001"
        ):
            evidence._candidate_from_raw(request, forged)

    def test_okx_51001_cannot_hide_candle_rows_in_data(self) -> None:
        request = next(
            item for item in self.manifest["requests"]
            if item["candidateRole"] == "original-okx-spot"
        )
        row = [
            str(request["startMs"]), "1", "1", "1", "1", "1", "1", "1", "1"
        ]
        forged = self._forge_body(
            request,
            {
                "code": "51001",
                "msg": "Instrument ID doesn't exist.",
                "data": [row],
            },
        )
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError,
            "market-row container|candle-like",
        ):
            evidence._candidate_from_raw(request, forged)

    def test_bybit_10001_cannot_hide_candle_rows_in_result_list(self) -> None:
        request = next(
            item for item in self.manifest["requests"]
            if item["candidateRole"] == "bybit-spot"
        )
        row = [str(request["startMs"]), "1", "1", "1", "1", "1", "1"]
        forged = self._forge_body(
            request,
            {
                "retCode": 10001,
                "retMsg": "Category is invalid.",
                "result": {"list": [row]},
                "retExtInfo": {},
                "time": 1786755600000,
            },
        )
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError,
            "market-row container|candle-like",
        ):
            evidence._candidate_from_raw(request, forged)

    def test_business_error_envelope_field_drift_matrix_is_rejected(self) -> None:
        okx_request = next(
            item for item in self.manifest["requests"]
            if item["candidateRole"] == "original-okx-spot"
        )
        bybit_request = next(
            item for item in self.manifest["requests"]
            if item["candidateRole"] == "bybit-spot"
        )
        candle = [str(okx_request["startMs"]), "1", "1", "1", "1", "1"]
        okx_base = {
            "code": "51001",
            "msg": "Instrument ID doesn't exist.",
            "data": [],
        }
        bybit_base = {
            "retCode": 10001,
            "retMsg": "Category is invalid.",
            "result": {},
            "retExtInfo": {},
            "time": 1786755600000,
        }
        cases: list[tuple[str, dict[str, object], dict[str, object]]] = []

        value = copy.deepcopy(okx_base)
        del value["data"]
        cases.append(("okx-missing-data", okx_request, value))
        value = copy.deepcopy(okx_base)
        value["traceId"] = "unexpected"
        cases.append(("okx-extra-field", okx_request, value))
        value = copy.deepcopy(okx_base)
        value["data"] = {}
        cases.append(("okx-data-wrong-type", okx_request, value))
        value = copy.deepcopy(okx_base)
        value["msg"] = 51001
        cases.append(("okx-msg-wrong-type", okx_request, value))
        value = copy.deepcopy(okx_base)
        value["code"] = 51001
        cases.append(("okx-code-wrong-type", okx_request, value))
        value = copy.deepcopy(okx_base)
        value["hiddenCandles"] = [candle]
        cases.append(("okx-unknown-hidden-candles", okx_request, value))

        value = copy.deepcopy(bybit_base)
        del value["time"]
        cases.append(("bybit-missing-time", bybit_request, value))
        value = copy.deepcopy(bybit_base)
        value["traceId"] = "unexpected"
        cases.append(("bybit-extra-field", bybit_request, value))
        value = copy.deepcopy(bybit_base)
        value["result"] = None
        cases.append(("bybit-result-wrong-type", bybit_request, value))
        value = copy.deepcopy(bybit_base)
        value["retExtInfo"] = []
        cases.append(("bybit-extinfo-wrong-type", bybit_request, value))
        value = copy.deepcopy(bybit_base)
        value["time"] = "1786755600000"
        cases.append(("bybit-time-wrong-type", bybit_request, value))
        value = copy.deepcopy(bybit_base)
        value["retExtInfo"] = {"nested": {"klines": [candle]}}
        cases.append(("bybit-nested-hidden-klines", bybit_request, value))

        for label, request, payload in cases:
            with self.subTest(case=label):
                forged = self._forge_body(request, payload)
                with self.assertRaises(
                    evidence.TonBusinessUnavailableEvidenceError
                ):
                    evidence._candidate_from_raw(request, forged)

    def test_string_bybit_business_code_is_rejected(self) -> None:
        request = next(
            item for item in self.manifest["requests"]
            if item["candidateRole"] == "bybit-spot"
        )
        forged = self._forge_body(
            request,
            {
                "retCode": "10001",
                "retMsg": "Category is invalid.",
                "result": {},
                "retExtInfo": {},
                "time": 1786755600000,
            },
        )
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "10001"
        ):
            evidence._candidate_from_raw(request, forged)

    def test_identity_launch_must_be_after_every_gap(self) -> None:
        request = self.manifest["requests"][-1]
        forged = self._forge_body(
            request,
            {
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "category": "linear",
                    "list": [
                        {
                            "symbol": "TONUSDT",
                            "baseCoin": "TON",
                            "quoteCoin": "USDT",
                            "settleCoin": "USDT",
                            "contractType": "LinearPerpetual",
                            "status": evidence.EXPECTED_IDENTITY_STATUS,
                            "launchTime": "1687472000000",
                            "deliveryTime": str(
                                evidence.EXPECTED_IDENTITY_DELIVERY_MS
                            ),
                            "isPreListing": False,
                        }
                    ],
                    "nextPageCursor": "",
                },
                "retExtInfo": {},
                "time": 1786771974560,
            },
        )
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "launch"
        ):
            evidence._identity_from_raw(request, forged, self.manifest["gaps"])

    def test_identity_status_is_exact_closed_matrix(self) -> None:
        request = self.manifest["requests"][-1]
        base = json.loads(_body_for(request))
        for label, status in (
            ("old-trading", "Trading"),
            ("wrong-case", "closed"),
            ("upper-case", "CLOSED"),
            ("different", "Settled"),
            ("missing", None),
        ):
            with self.subTest(case=label):
                payload = copy.deepcopy(base)
                row = payload["result"]["list"][0]
                if status is None:
                    del row["status"]
                else:
                    row["status"] = status
                with self.assertRaises(
                    evidence.TonBusinessUnavailableEvidenceError
                ):
                    evidence._identity_from_raw(
                        request,
                        self._forge_body(request, payload),
                        self.manifest["gaps"],
                    )

    def test_identity_launch_delivery_exact_field_matrix(self) -> None:
        request = self.manifest["requests"][-1]
        base = json.loads(_body_for(request))
        cases = (
            ("launchTime", "missing", None),
            ("launchTime", "different", str(evidence.EXPECTED_IDENTITY_LAUNCH_MS + 1)),
            ("launchTime", "zero", "0"),
            ("launchTime", "wrong-type", evidence.EXPECTED_IDENTITY_LAUNCH_MS),
            ("deliveryTime", "missing", None),
            (
                "deliveryTime",
                "different",
                str(evidence.EXPECTED_IDENTITY_DELIVERY_MS + 1),
            ),
            ("deliveryTime", "zero", "0"),
            (
                "deliveryTime",
                "wrong-type",
                evidence.EXPECTED_IDENTITY_DELIVERY_MS,
            ),
        )
        for field, label, replacement in cases:
            with self.subTest(field=field, case=label):
                payload = copy.deepcopy(base)
                row = payload["result"]["list"][0]
                if replacement is None:
                    del row[field]
                else:
                    row[field] = replacement
                with self.assertRaisesRegex(
                    evidence.TonBusinessUnavailableEvidenceError,
                    "launchTime/deliveryTime",
                ):
                    evidence._identity_from_raw(
                        request,
                        self._forge_body(request, payload),
                        self.manifest["gaps"],
                    )

    def test_identity_response_must_follow_delivery(self) -> None:
        request = self.manifest["requests"][-1]
        payload = json.loads(_body_for(request))
        payload["time"] = evidence.EXPECTED_IDENTITY_DELIVERY_MS
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "chronology"
        ):
            evidence._identity_from_raw(
                request,
                self._forge_body(request, payload),
                self.manifest["gaps"],
            )

    def test_wrong_http_status_url_mime_and_sha_are_rejected(self) -> None:
        request = self.manifest["requests"][0]
        for field, value in (
            ("httpStatus", 404),
            ("finalUrl", "https://evil.invalid/redirect"),
            ("contentType", "text/plain"),
            ("rawSha256", "0" * 64),
        ):
            with self.subTest(field=field):
                raw = copy.deepcopy(self.raw[request["requestId"]])
                receipt = json.loads(raw["receiptBytes"])
                receipt[field] = value
                raw["receiptBytes"] = evidence._canonical_bytes(receipt)
                with self.assertRaises(evidence.TonBusinessUnavailableEvidenceError):
                    evidence._candidate_from_raw(request, raw)

    def test_duplicate_json_key_is_rejected(self) -> None:
        request = self.manifest["requests"][0]
        raw = copy.deepcopy(self.raw[request["requestId"]])
        body = b'{"code":"51001","code":"0","msg":"","data":[]}'
        receipt = json.loads(raw["receiptBytes"])
        receipt["rawBytes"] = len(body)
        receipt["rawSha256"] = evidence._sha256_bytes(body)
        raw["body"] = body
        raw["receiptBytes"] = evidence._canonical_bytes(receipt)
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "duplicate"
        ):
            evidence._candidate_from_raw(request, raw)

    def test_required_event_intersection_is_rejected(self) -> None:
        forged_plan = copy.deepcopy(self.fixture["plan"])
        forged_plan["contract"]["frameAudits"][0]["requiredEventMinutes"] = [
            evidence.TON_GAP_SCOPE[0]["start"]
        ]
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "intersects"
        ):
            evidence._extract_exact_ton_gaps(forged_plan)

    def test_review_must_be_separate_and_after_collection(self) -> None:
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "differ"
        ):
            evidence.build_reviewed_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.raw,
                manifest_file_ref=self.fixture["manifestRef"],
                reviewer="test-independent-go",
                reviewed_at="2026-08-15T02:00:00+00:00",
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "predates"
        ):
            evidence.build_reviewed_report_core(
                self.manifest,
                self.fixture["plan"],
                self.fixture["result"],
                self.raw,
                manifest_file_ref=self.fixture["manifestRef"],
                reviewer="test-final-reviewer",
                reviewed_at="2026-08-15T00:00:00+00:00",
                expected_plan=self.fixture["expectedPlan"],
                expected_result=self.fixture["expectedResult"],
            )

    def test_collect_requires_both_network_gate_and_go_reviewer(self) -> None:
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "--allow-network"
        ):
            evidence.command_collect(
                argparse.Namespace(
                    allow_network=False,
                    independent_go_reviewer="test-independent-go",
                    manifest="unused",
                    evidence_root="unused",
                )
            )

    def test_retry01_rejects_old_manifest_and_evidence_root_names(self) -> None:
        authority = (self.root / "authority").resolve()
        authority.mkdir()
        old_root = authority / evidence.FROZEN_FAILED_COLLECTION["evidenceRootName"]
        old_root.mkdir()
        old_manifest = authority / evidence.FROZEN_FAILED_COLLECTION["manifestFileName"]
        old_manifest.write_bytes(b"{}")
        with mock.patch.object(evidence, "EVIDENCE_AUTHORITY_ROOT", authority):
            with self.assertRaisesRegex(
                evidence.TonBusinessUnavailableEvidenceError, "retry01 evidence root"
            ):
                evidence._retry_evidence_root(old_root, must_exist=True)
            with self.assertRaisesRegex(
                evidence.TonBusinessUnavailableEvidenceError, "retry01 manifest"
            ):
                evidence._load_manifest(old_manifest)
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "reviewer"
        ):
            evidence.command_collect(
                argparse.Namespace(
                    allow_network=True,
                    independent_go_reviewer="bad",
                    manifest="unused",
                    evidence_root="unused",
                )
            )

    def test_collect_one_publishes_raw_before_semantic_replay(self) -> None:
        request = self.manifest["requests"][0]
        root = self.root / "raw-first"
        artifact = evidence._collect_one(
            root,
            request,
            independent_go_reviewer="test-independent-go",
            fetcher=lambda _url: (
                200,
                request["canonicalUrl"],
                "application/json",
                "",
                b"{bad-json",
            ),
        )
        self.assertTrue(
            (root / "raw" / f"{request['requestId']}.json.raw").is_file()
        )
        self.assertTrue(
            (
                root
                / "receipts"
                / f"{request['requestId']}.receipt.json"
            ).is_file()
        )
        with self.assertRaises(evidence.TonBusinessUnavailableEvidenceError):
            evidence._candidate_from_raw(request, artifact)

    def test_partial_raw_receipt_pair_is_rejected_without_fetch(self) -> None:
        request = self.manifest["requests"][0]
        root = self.root / "partial-pair"
        raw_path = root / "raw" / f"{request['requestId']}.json.raw"
        raw_path.parent.mkdir(parents=True)
        raw_path.write_bytes(b"orphan")
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "partial"
        ):
            evidence._collect_one(
                root,
                request,
                independent_go_reviewer="test-independent-go",
                fetcher=lambda _url: self.fail("must not fetch"),
            )

    def test_oversize_response_is_not_published(self) -> None:
        request = self.manifest["requests"][0]
        root = self.root / "oversize"
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "cap"
        ):
            evidence._collect_one(
                root,
                request,
                independent_go_reviewer="test-independent-go",
                fetcher=lambda _url: (
                    200,
                    request["canonicalUrl"],
                    "application/json",
                    "",
                    b" " * (evidence.MAX_RAW_BODY_BYTES + 1),
                ),
            )
        self.assertFalse(
            (root / "raw" / f"{request['requestId']}.json.raw").exists()
        )

    def test_stable_read_rejects_file_toctou(self) -> None:
        path = self.root / "toctou.raw"
        path.write_bytes(b"original")

        def mutate(target: Path) -> None:
            target.write_bytes(b"changed!")

        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "TOCTOU"
        ):
            evidence._stable_read_bytes(path, after_read=mutate)

    def test_immutable_publish_rejects_directory_replacement(self) -> None:
        root = self.root / "publish-swap"
        parent = root / "raw"
        parent.mkdir(parents=True)
        moved = root / "raw-original"

        def replace(target: Path) -> None:
            target.rename(moved)
            target.mkdir()

        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "identity changed"
        ):
            evidence._publish_immutable(
                parent / "artifact.raw",
                b"body",
                trusted_root=root,
                after_parent_snapshot=replace,
            )
        self.assertFalse((parent / "artifact.raw").exists())
        self.assertFalse((moved / "artifact.raw").exists())

    def test_reparse_and_escape_paths_are_rejected(self) -> None:
        root = self.root / "paths"
        raw = root / "raw"
        raw.mkdir(parents=True)
        target = raw / "x.raw"
        target.write_bytes(b"x")
        with self.assertRaises(evidence.TonBusinessUnavailableEvidenceError):
            evidence._secure_child(root, "..", "escape")
        marked = evidence._absolute_lexical(raw)

        def fake_junction(path: Path) -> bool:
            return evidence._absolute_lexical(path) == marked

        with mock.patch.object(
            evidence, "_path_is_junction", side_effect=fake_junction
        ):
            with self.assertRaisesRegex(
                evidence.TonBusinessUnavailableEvidenceError, "reparse point"
            ):
                evidence._stable_read_bytes(target, trusted_root=root)
        fake_stat = SimpleNamespace(
            st_mode=stat.S_IFDIR,
            st_file_attributes=evidence.FILE_ATTRIBUTE_REPARSE_POINT,
        )
        self.assertTrue(evidence._stat_is_reparse(fake_stat))

    def _materialize_raw_tree(self, root: Path) -> None:
        for artifact in self.raw.values():
            body_path = root / "raw" / Path(artifact["bodyPath"]).name
            receipt_path = (
                root / "receipts" / Path(artifact["receiptPath"]).name
            )
            body_path.parent.mkdir(parents=True, exist_ok=True)
            receipt_path.parent.mkdir(parents=True, exist_ok=True)
            receipt = json.loads(artifact["receiptBytes"])
            receipt["rawPath"] = str(body_path.resolve())
            body_path.write_bytes(artifact["body"])
            receipt_path.write_bytes(evidence._canonical_bytes(receipt))

    def test_closed_inventory_rejects_extra_file(self) -> None:
        root = self.root / "inventory"
        self._materialize_raw_tree(root)
        (root / "evil.tmp").write_bytes(b"evil")
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "inventory is not exact"
        ):
            evidence._inventory(root, self.manifest["requests"], final=False)

    def test_offline_temp_retry01_review_verify_e2e(self) -> None:
        workspace = Path(evidence.__file__).resolve().parent.parent
        plan_path = (
            workspace
            / "validation"
            / "staging"
            / "full-history-20260814-v8"
            / "api-repair-plan.json"
        )
        result_path = plan_path.parent / "bounded-api-repair-report.json"
        plan_raw = plan_path.read_bytes()
        result_raw = result_path.read_bytes()
        plan = json.loads(plan_raw)
        result = json.loads(result_raw)
        plan_ref = evidence._file_ref(
            plan_path,
            plan_raw,
            schemaVersion=plan["schemaVersion"],
            status=plan["status"],
            contractSha256=plan["contractSha256"],
        )
        result_ref = evidence._file_ref(
            result_path,
            result_raw,
            schemaVersion=result["schemaVersion"],
            status=result["status"],
            contractSha256=result["contractSha256"],
            executionId=result["executionId"],
            historyIndexStateCommitted=result["historyIndexStateCommitted"],
            repairPlanSha256=result["repairPlanSha256"],
        )
        production_authority = Path(evidence.__file__).resolve().parent / "evidence"
        superseded = evidence._snapshot_superseded_collection_attempt(
            production_authority
            / evidence.FROZEN_FAILED_COLLECTION["manifestFileName"],
            production_authority
            / evidence.FROZEN_FAILED_COLLECTION["evidenceRootName"],
            production=True,
        )
        manifest = evidence.build_collection_manifest_core(
            plan,
            result,
            plan_ref,
            result_ref,
            supersedes_collection_attempt=superseded,
        )
        self.assertEqual(
            manifest["collectionAttemptId"],
            evidence.FROZEN_RETRY_COLLECTION_ATTEMPT_ID,
        )
        project = self.root / "temp-project"
        authority = project / "validation" / "evidence"
        authority.mkdir(parents=True)
        manifest_path = authority / evidence.RETRY_MANIFEST_FILE_NAME
        manifest_path.write_bytes(
            evidence._canonical_bytes(evidence._manifest_envelope(manifest))
        )
        root = authority / evidence.RETRY_EVIDENCE_ROOT_NAME
        artifacts = _raw_artifacts(manifest, root)
        for artifact in artifacts.values():
            body_path = Path(artifact["bodyPath"])
            receipt_path = Path(artifact["receiptPath"])
            body_path.parent.mkdir(parents=True, exist_ok=True)
            receipt_path.parent.mkdir(parents=True, exist_ok=True)
            body_path.write_bytes(artifact["body"])
            receipt_path.write_bytes(artifact["receiptBytes"])
        with mock.patch.object(evidence, "EVIDENCE_AUTHORITY_ROOT", authority):
            reviewed = evidence.command_review(
                argparse.Namespace(
                    manifest=str(manifest_path),
                    evidence_root=str(root),
                    reviewer="test-temp-final-reviewer",
                    reviewed_at="2026-08-15T06:00:00+00:00",
                )
            )
            verified = evidence.command_verify(
                argparse.Namespace(
                    manifest=str(manifest_path), evidence_root=str(root)
                )
            )
        self.assertEqual(reviewed["status"], "reviewed")
        self.assertEqual(verified["status"], "verified-offline")
        self.assertEqual(verified["counts"]["policies"], 5)
        self.assertEqual(verified["counts"]["minutes"], 43)
        report = json.loads((root / "report.json").read_text(encoding="utf-8"))
        identity = report["bindings"]["identityEvidence"][0]["identity"]
        self.assertEqual(identity["status"], "Closed")
        self.assertTrue(identity["allGapEndsBeforeLaunch"])

    def test_raw_snapshot_rejects_same_name_directory_replacement(self) -> None:
        root = self.root / "snapshot"
        self._materialize_raw_tree(root)
        _, snapshot = evidence._raw_artifacts_and_snapshot(
            root, self.manifest["requests"]
        )
        original = root / "raw"
        moved = root / "raw-original"
        original.rename(moved)
        original.mkdir()
        for source in moved.iterdir():
            shutil.copyfile(source, original / source.name)
        with self.assertRaisesRegex(
            evidence.TonBusinessUnavailableEvidenceError, "identity changed"
        ):
            evidence._recheck_raw_snapshot(root, snapshot)

    def test_atomic_partial_write_does_not_publish(self) -> None:
        path = self.root / "atomic" / "artifact.raw"
        with self.assertRaises(OSError):
            evidence._publish_immutable(
                path, b"complete", fault_after_bytes=3
            )
        self.assertFalse(path.exists())
        self.assertEqual(list(path.parent.glob(".*.tmp")), [])


if __name__ == "__main__":
    unittest.main()
