from __future__ import annotations

import copy
import hashlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_binance_archives as binance
import backfill_okx_archives as okx
import orchestrate_full_history_stage as orchestrator


ROOT = Path(__file__).resolve().parents[1]
_ORIGINAL_FROZEN_PLAN = ROOT / "validation/reports/full_history_bootstrap_plan.json"
_ORIGINAL_FROZEN_PLAN_SHA256 = "47264a2d1a19d13695a425d863858ec31b654766ae60582e5bbf603c570a1a0d"
# The public formal index is intentionally newer than the superseded v8
# discovery plan above: v13 publication/derivation replaced that input and
# must make the old plan fail closed. The legacy cost-contract tests still
# need a valid, isolated formal-index input, so setUpModule creates a tiny
# immutable fixture with the exact frozen snapshot timestamp and rewrites only
# the plan's index path/SHA inside the temporary copy. No production asset is
# changed, and a dedicated test below asserts the real superseded plan is
# rejected against the current public index.
FROZEN_PLAN = _ORIGINAL_FROZEN_PLAN
FROZEN_PLAN_SHA256 = _ORIGINAL_FROZEN_PLAN_SHA256
_LEGACY_PLAN_FIXTURE_ROOT: Path | None = None


def setUpModule() -> None:
    global FROZEN_PLAN, FROZEN_PLAN_SHA256, _LEGACY_PLAN_FIXTURE_ROOT
    fixture_root = Path(
        tempfile.mkdtemp(prefix="orchestrator-legacy-plan-", dir=ROOT / "validation" / "staging")
    )
    _LEGACY_PLAN_FIXTURE_ROOT = fixture_root
    plan = json.loads(_ORIGINAL_FROZEN_PLAN.read_text(encoding="utf-8"))
    index_path = fixture_root / "formal-index.json"
    current_index = json.loads(
        (ROOT / "public/data/history/index.json").read_text(encoding="utf-8")
    )
    # Prefix-extension actions copy the existing TON/USTC 1m files. Keep only
    # those two frame descriptors in the isolated index; every other legacy
    # action is a new empty frame and does not need a formal predecessor.
    index_value = {
        "historySnapshotAt": plan["inputs"]["historySnapshotAt"],
        "symbols": {
            base: current_index.get("symbols", {}).get(base)
            for base in ("TON", "USTC")
            if isinstance(current_index.get("symbols", {}).get(base), dict)
        },
    }
    index_bytes = json.dumps(index_value, ensure_ascii=False, separators=(",", ":"))
    index_path.write_text(index_bytes, encoding="utf-8")
    plan["inputs"]["indexPath"] = index_path.relative_to(ROOT).as_posix()
    plan["inputs"]["indexSha256"] = hashlib.sha256(index_bytes.encode("utf-8")).hexdigest()
    plan_path = fixture_root / "legacy-plan.json"
    plan_bytes = json.dumps(plan, ensure_ascii=False, separators=(",", ":"))
    plan_path.write_text(plan_bytes, encoding="utf-8")
    FROZEN_PLAN = plan_path
    FROZEN_PLAN_SHA256 = hashlib.sha256(plan_bytes.encode("utf-8")).hexdigest()


def tearDownModule() -> None:
    if _LEGACY_PLAN_FIXTURE_ROOT is not None:
        shutil.rmtree(_LEGACY_PLAN_FIXTURE_ROOT, ignore_errors=True)
OLD_V4_PLAN_SHA256 = "6f02149a5a58f494d23b84786d575f6ede0d3c70abfa4da007a4f22523b6baf5"
OLD_V6_TOOLCHAIN_BUNDLE_SHA256 = (
    "d88f27f84b90eb72543e8447f600d60ae1f2c719d1683cd4567fc902f5f5d1be"
)
OLD_V7_TOOLCHAIN_BUNDLE_SHA256 = (
    "48e63412b9eb5dd960dac6bc0cd0f4d017a0fea9938ab368f98c77a65acb1116"
)


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )


def okx_zip(package: okx.Package, timestamps_ms: list[int]) -> bytes:
    rows = [okx.CSV_HEADER]
    for index, timestamp in enumerate(timestamps_ms, start=1):
        price = 1.0 + index / 100
        rows.append([
            package.market_symbol,
            str(price),
            str(price + 0.1),
            str(price - 0.1),
            str(price + 0.05),
            "2",
            "2",
            "2",
            str(timestamp),
            "1",
        ])
    output = io.BytesIO()
    member = package.filename.removesuffix(".zip") + ".csv"
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, "\n".join(",".join(row) for row in rows) + "\n")
    return output.getvalue()


def binance_zip(symbol: str, month: str, timestamps_ms: list[int]) -> bytes:
    rows = ["open_time,open,high,low,close,volume"]
    for index, timestamp in enumerate(timestamps_ms, start=1):
        price = 10 + index
        rows.append(f"{timestamp},{price},{price + 1},{price - 1},{price + 0.5},2")
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(f"{symbol}-1m-{month}.csv", "\n".join(rows) + "\n")
    return output.getvalue()


def spot_fixture(cache_root: Path, manifest_root: Path) -> tuple[dict, okx.Package, Path, Path]:
    symbol = "CSPR-USDT"
    month = "2024-03"
    family = symbol
    filename = f"{symbol}-candlesticks-{month}.zip"
    package = okx.Package(
        market_symbol=symbol,
        inst_family=family,
        month=month,
        filename=filename,
        url=f"https://static.okx.com/cdn/okex/traderecords/trades/monthly/{filename}",
        size_mb=1.0,
        inst_type="SPOT",
    )
    payload = okx.download_payload(
        family, [month], inst_type="SPOT", market_symbol=symbol
    )
    manifest = {
        "code": "0",
        "data": {
            "details": [{
                "instId": symbol,
                "instFamily": None,
                "instType": "SPOT",
                "groupDetails": [{
                    "filename": filename,
                    "url": package.url,
                    "sizeMB": "1.0",
                }],
            }],
        },
    }
    manifest_path = manifest_root / f"{orchestrator.sha256_json(payload)}.json"
    write_json(manifest_path, manifest)
    month_start, _ = okx.archive_month_bounds_ms(month)
    package_path = okx.cache_path(package, cache_root)
    package_path.parent.mkdir(parents=True, exist_ok=True)
    package_path.write_bytes(okx_zip(package, [month_start + i * 60_000 for i in range(3)]))
    request = {
        "method": "POST",
        "url": okx.DOWNLOAD_LINK_URL,
        "marketSymbol": symbol,
        "instType": "SPOT",
        "instFamily": family,
        "months": [month],
        "payload": payload,
        "canonicalPayloadSha256": orchestrator.sha256_json(payload),
        "manifestCacheRelativePath": f"manifests/{orchestrator.sha256_json(payload)}.json",
    }
    return request, package, package_path, manifest_path


class ToolchainBindingTests(unittest.TestCase):
    @staticmethod
    def copy_toolchain(root: Path) -> None:
        for relative in orchestrator.TOOLCHAIN_SOURCE_PATHS:
            destination = root / Path(relative)
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes((ROOT / Path(relative)).read_bytes())

    def test_every_allowlisted_source_is_byte_bound_but_readme_is_not(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory)
            self.copy_toolchain(workspace)
            binding = orchestrator.build_toolchain_binding(workspace_root=workspace)
            self.assertEqual(
                orchestrator.verify_toolchain_binding(
                    binding, workspace_root=workspace
                ),
                binding["bundleSha256"],
            )

            readme = workspace / "README.md"
            readme.write_text("not part of runtime", encoding="utf-8")
            readme.write_text("still not part of runtime", encoding="utf-8")
            self.assertEqual(
                orchestrator.verify_toolchain_binding(
                    binding, workspace_root=workspace
                ),
                binding["bundleSha256"],
            )

            for relative in orchestrator.TOOLCHAIN_SOURCE_PATHS:
                source = workspace / Path(relative)
                original = source.read_bytes()
                source.write_bytes(original + b"\n# security-test-drift\n")
                with self.subTest(relative=relative), self.assertRaisesRegex(
                    orchestrator.OrchestrationError,
                    "toolchain bytes drifted",
                ):
                    orchestrator.verify_toolchain_binding(
                        binding, workspace_root=workspace
                    )
                source.write_bytes(original)
                orchestrator.verify_toolchain_binding(
                    binding, workspace_root=workspace
                )

    def test_manifest_count_paths_hash_length_and_bundle_are_exact(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory)
            self.copy_toolchain(workspace)
            binding = orchestrator.build_toolchain_binding(workspace_root=workspace)
            mutations: dict[str, object] = {}

            fewer = copy.deepcopy(binding)
            fewer["files"].pop()
            mutations["fewer"] = fewer

            more = copy.deepcopy(binding)
            more["files"].append(copy.deepcopy(more["files"][-1]))
            mutations["more"] = more

            escaping = copy.deepcopy(binding)
            escaping["files"][0]["path"] = "../outside.py"
            escaping["bundleSha256"] = orchestrator._toolchain_bundle_sha256(
                escaping["files"]
            )
            mutations["path-escape"] = escaping

            wrong_hash = copy.deepcopy(binding)
            wrong_hash["files"][0]["sha256"] = "0" * 64
            wrong_hash["bundleSha256"] = orchestrator._toolchain_bundle_sha256(
                wrong_hash["files"]
            )
            mutations["hash"] = wrong_hash

            wrong_length = copy.deepcopy(binding)
            wrong_length["files"][0]["byteLength"] += 1
            wrong_length["bundleSha256"] = orchestrator._toolchain_bundle_sha256(
                wrong_length["files"]
            )
            mutations["length"] = wrong_length

            wrong_bundle = copy.deepcopy(binding)
            wrong_bundle["bundleSha256"] = "0" * 64
            mutations["bundle"] = wrong_bundle

            for name, mutation in mutations.items():
                with self.subTest(name=name), self.assertRaises(
                    orchestrator.OrchestrationError
                ):
                    orchestrator.verify_toolchain_binding(
                        mutation, workspace_root=workspace
                    )

    def test_symlink_or_reparse_source_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory)
            self.copy_toolchain(workspace)
            relative = orchestrator.TOOLCHAIN_SOURCE_PATHS[0]
            source = (workspace / Path(relative)).resolve()
            original_check = orchestrator._path_is_reparse_point
            with patch.object(
                orchestrator,
                "_path_is_reparse_point",
                side_effect=lambda value: Path(value).resolve() == source
                or original_check(value),
            ):
                with self.assertRaisesRegex(
                    orchestrator.OrchestrationError, "symlink|reparse"
                ):
                    orchestrator.build_toolchain_binding(workspace_root=workspace)

    def test_existing_v5_is_rejected_before_state_read_without_mutation(self) -> None:
        stage = ROOT / "validation/staging/full-history-20260814-v5"
        orchestration_path = stage / orchestrator.ORCHESTRATION_NAME
        state_path = stage / orchestrator.STATE_NAME
        self.assertTrue(orchestration_path.is_file())
        self.assertTrue(state_path.is_file())
        orchestration = json.loads(orchestration_path.read_text(encoding="utf-8"))
        self.assertNotIn("toolchain", orchestration)
        formal_index = Path(orchestration["formalHistory"]["indexPath"])
        stage_index = Path(orchestration["staging"]["indexPath"])
        guarded = (orchestration_path, state_path, formal_index, stage_index)
        before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in guarded}

        original_read_json = orchestrator.read_json
        reads: list[Path] = []

        def reject_state_read(path: Path) -> object:
            resolved = Path(path).resolve()
            reads.append(resolved)
            if resolved == state_path.resolve():
                raise AssertionError("old runtime state was read before toolchain rejection")
            return original_read_json(path)

        with patch.object(orchestrator, "read_json", side_effect=reject_state_read):
            with self.assertRaisesRegex(
                orchestrator.OrchestrationError, "toolchain binding"
            ):
                orchestrator._load_runtime(orchestration_path, state_path)
        self.assertNotIn(state_path.resolve(), reads)
        after = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in guarded}
        self.assertEqual(after, before)

    def test_existing_v6_toolchain_is_rejected_before_any_mutation(self) -> None:
        stage = ROOT / "validation/staging/full-history-20260814-v6"
        orchestration_path = stage / orchestrator.ORCHESTRATION_NAME
        state_path = stage / orchestrator.STATE_NAME
        self.assertTrue(orchestration_path.is_file())
        self.assertTrue(state_path.is_file())
        orchestration = json.loads(orchestration_path.read_text(encoding="utf-8"))
        self.assertEqual(
            orchestration["toolchain"]["bundleSha256"],
            OLD_V6_TOOLCHAIN_BUNDLE_SHA256,
        )
        formal_index = Path(orchestration["formalHistory"]["indexPath"])
        guarded = tuple(
            path
            for path in (
                orchestration_path,
                state_path,
                Path(orchestration["staging"]["indexPath"]),
                stage / orchestrator.ARCHIVE_REPORT_NAME,
                stage / orchestrator.CACHE_LOCK_NAME,
                stage / "bootstrap-staging-manifest.json",
                formal_index,
            )
            if path.is_file()
        )
        before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in guarded}

        original_read_json = orchestrator.read_json
        reads: list[Path] = []

        def reject_state_read(path: Path) -> object:
            resolved = Path(path).resolve()
            reads.append(resolved)
            if resolved == state_path.resolve():
                raise AssertionError("v6 state was read before toolchain rejection")
            return original_read_json(path)

        with (
            patch.object(orchestrator, "read_json", side_effect=reject_state_read),
            patch.object(
                orchestrator,
                "write_json_atomic",
                side_effect=AssertionError("v6 bytes must not be mutated"),
            ),
            patch.object(
                orchestrator.combined,
                "recover_pending_transaction",
                side_effect=AssertionError("v6 recovery must not run"),
            ),
                self.assertRaisesRegex(
                    orchestrator.OrchestrationError,
                    "toolchain (bytes drifted|file allowlist count drifted)",
                ),
        ):
            orchestrator._load_runtime(orchestration_path, state_path)
        self.assertNotIn(state_path.resolve(), reads)
        after = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in guarded}
        self.assertEqual(after, before)


def minimal_cache_orchestration(request: dict, package: okx.Package) -> dict:
    month_start, _ = okx.archive_month_bounds_ms(package.month)
    return {
        "schemaVersion": orchestrator.ORCHESTRATION_SCHEMA,
        "policies": {
            "okxExactDuplicatePolicySha256": orchestrator.bootstrap.okx_exact_policy.policy_sha256(),
            "okxExactDuplicateEvidenceSha256": (
                orchestrator.bootstrap.okx_exact_policy.evidence_sha256()
            ),
            "okxExactDuplicateEvidenceBundleSha256": (
                orchestrator.bootstrap.okx_exact_policy.evidence_bundle_sha256()
            ),
        },
        "cacheRoots": {
            "okx": str(okx.CACHE_ROOT.resolve()),
        },
        "archiveJobs": [{
            "baseSymbol": "CSPR",
            "source": "okx_spot",
            "marketSymbol": package.market_symbol,
            "month": package.month,
            "priceFactor": 1.0,
            "clipRanges": [{"start": month_start, "end": month_start + 3 * 60_000}],
            "instType": "SPOT",
            "instFamily": package.inst_family,
            "expectedFilename": package.filename,
            "cacheRelativePath": f"{package.market_symbol}/{package.filename}",
        }],
        "okxManifestRequests": [request],
    }


def daily_cache_orchestration(
    cache_root: Path,
    *,
    source: str = "binance",
    symbol: str = "BTCUSDT",
    date: str = "2026-08-12",
    timestamps_ms: list[int] | None = None,
) -> tuple[dict, Path]:
    start, _ = orchestrator._daily_bounds_ms(date)
    timestamps = timestamps_ms or [start, start + 60_000]
    payload = binance_zip(symbol, date, timestamps)
    path = orchestrator._binance_daily_cache_path(cache_root, source, symbol, date)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    url = orchestrator._binance_daily_archive_url(source, symbol, date)
    write_json(
        path.with_name(f"{path.name}.sha256.json"),
        binance.checksum_sidecar(url, hashlib.sha256(payload).hexdigest()),
    )
    return {
        "schemaVersion": orchestrator.ORCHESTRATION_SCHEMA,
        "archiveJobs": [],
        "dailyArchiveJobs": [{
            "baseSymbol": "BTC",
            "source": source,
            "marketSymbol": symbol,
            "date": date,
            "priceFactor": 1.0,
            "clipRanges": [{"start": start, "end": start + 120_000}],
            "url": url,
            "cacheRelativePath": f"{source}/{symbol}/1m/daily/{date}.zip",
            "checksumRelativePath": f"{source}/{symbol}/1m/daily/{date}.zip.sha256.json",
        }],
        "okxManifestRequests": [],
    }, path


def documented_unavailable_orchestration(
    cache_root: Path,
    *,
    month: str = "2023-01",
) -> tuple[dict, dict, Path]:
    source, symbol = "binance_spot", "CVCUSDT"
    url = binance.archive_url(source, symbol, "1m", month)
    path = cache_root / source / symbol / "1m" / f"{month}.zip"
    item = {
        "source": source,
        "marketSymbol": symbol,
        "timeframe": "1m",
        "month": month,
        "url": url,
        "expectedStatus": "documented-unavailable",
    }
    gap = {
        "id": "test-cvc-gap",
        "baseSymbol": "CVC",
        "source": source,
        "marketSymbol": symbol,
        "timeframe": "1m",
        "start": "2023-01-01T00:00:00+00:00",
        "end": "2023-02-01T00:00:00+00:00",
        "unavailableMonthlyPackages": [item],
    }
    job = {
        "baseSymbol": "CVC",
        "source": source,
        "marketSymbol": symbol,
        "month": month,
        "priceFactor": 1.0,
        "clipRanges": [{"start": 1_672_531_200_000, "end": 1_675_209_600_000}],
        "url": url,
        "cacheRelativePath": f"{source}/{symbol}/1m/{month}.zip",
        "checksumRelativePath": f"{source}/{symbol}/1m/{month}.zip.sha256.json",
        "unavailableRelativePath": f"{source}/{symbol}/1m/{month}.zip.unavailable.json",
        "expectedStatus": "documented-unavailable",
        "documentedGapId": gap["id"],
    }
    orchestration = {
        "schemaVersion": orchestrator.ORCHESTRATION_SCHEMA,
        "archiveJobs": [job],
        "dailyArchiveJobs": [],
        "okxManifestRequests": [],
        "documentedSourceGaps": [gap],
    }
    return orchestration, job, path


class FrozenPlanContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.orchestration = orchestrator.build_orchestration(
            FROZEN_PLAN, FROZEN_PLAN_SHA256
        )

    def test_frozen_plan_cost_and_coverage_are_exact(self) -> None:
        cost = self.orchestration["cost"]
        self.assertEqual(cost["readyFrames"], 69)
        self.assertEqual(cost["blockedFrames"], 0)
        self.assertEqual(cost["archivePackages"], 5224)
        self.assertEqual(cost["monthlyArchivePackages"], 4516)
        self.assertEqual(cost["dailyArchivePackages"], 708)
        self.assertEqual(cost["archivePackagesBySource"], {
            "binance": 3552,
            "binance_spot": 1327,
            "okx": 44,
            "okx_spot": 301,
        })
        self.assertEqual(cost["monthlyArchivePackagesBySource"], {
            "binance": 2940,
            "binance_spot": 1231,
            "okx": 44,
            "okx_spot": 301,
        })
        self.assertEqual(cost["dailyArchivePackagesBySource"], {
            "binance": 612,
            "binance_spot": 96,
        })
        self.assertEqual(cost["okxManifestRequests"], 75)
        self.assertEqual(cost["logicalApiPages"], 145)
        self.assertEqual(cost["apiRequestJobs"], 145)
        self.assertEqual(cost["physicalApiRequests"], 1_160)
        self.assertEqual(cost["maximumHttpAttemptsPerApiJob"], 8)
        self.assertEqual(cost["documentedUnavailableMonthlyPackages"], 4)
        self.assertEqual(self.orchestration["blockedActions"], [])

    def test_cvc_gap_is_derived_and_exactly_bound_to_four_negative_packages(self) -> None:
        gaps = self.orchestration["documentedSourceGaps"]
        self.assertEqual(len(gaps), 1)
        gap = gaps[0]
        self.assertEqual(gap["start"], "2022-12-09T03:00:00+00:00")
        self.assertEqual(gap["end"], "2023-05-12T08:00:00+00:00")
        self.assertEqual(
            gap["boundaryEvidence"]["previous"]["sha256"],
            "ea30fa9fa7ab6384babc016883129062714124a0beaa024328de5801acfbd3d5",
        )
        self.assertEqual(
            gap["boundaryEvidence"]["following"]["sha256"],
            "b58fe35b1c691c2cb3e6b1a1806dbc0182f35d01b64575a2f6fe16b3621dfd9f",
        )
        negative_jobs = [
            item for item in self.orchestration["archiveJobs"]
            if item.get("expectedStatus") == "documented-unavailable"
        ]
        self.assertEqual(
            [item["month"] for item in negative_jobs],
            ["2023-01", "2023-02", "2023-03", "2023-04"],
        )
        self.assertTrue(all(item["baseSymbol"] == "CVC" for item in negative_jobs))

    def test_okx_spot_and_swap_use_distinct_strict_payloads(self) -> None:
        spot = next(
            item for item in self.orchestration["okxManifestRequests"]
            if item["marketSymbol"] == "CSPR-USDT"
        )
        self.assertEqual(spot["payload"]["instType"], "SPOT")
        self.assertEqual(
            spot["payload"]["instQueryParam"], {"instIdList": ["CSPR-USDT"]}
        )
        swap = next(
            item for item in self.orchestration["okxManifestRequests"]
            if item["marketSymbol"] == "AIDOGE-USDT-SWAP"
        )
        self.assertEqual(swap["payload"]["instType"], "SWAP")
        self.assertEqual(
            swap["payload"]["instQueryParam"], {"instFamilyList": ["AIDOGE-USDT"]}
        )

    def test_three_delisted_archive_terminal_months_are_not_dropped(self) -> None:
        keys = {
            (job["baseSymbol"], job["marketSymbol"], job["month"])
            for job in self.orchestration["archiveJobs"]
        }
        self.assertIn(("AIDOGE", "AIDOGE-USDT-SWAP", "2025-08"), keys)
        self.assertIn(("STARL", "STARL-USDT-SWAP", "2024-05"), keys)
        self.assertIn(("MSN", "MSN-USDT-SWAP", "2024-08"), keys)

    def test_ton_and_ustc_prefixes_are_ready_with_strict_okx_spot_ownership(self) -> None:
        prefixes = {
            item["baseSymbol"]: item for item in self.orchestration["coverage"]["prefixActions"]
        }
        self.assertEqual(prefixes["TON"]["status"], "ready")
        self.assertEqual(prefixes["USTC"]["status"], "ready")
        keys = {
            (job["baseSymbol"], job["source"], job["marketSymbol"], job["month"])
            for job in self.orchestration["archiveJobs"]
        }
        self.assertIn(("TON", "okx_spot", "TON-USDT", "2022-04"), keys)
        self.assertIn(("TON", "binance", "TONUSDT", "2024-03"), keys)
        self.assertIn(("USTC", "okx_spot", "USTC-USDT", "2022-05"), keys)
        self.assertIn(("USTC", "binance_spot", "USTCUSDT", "2023-03"), keys)

    def test_current_month_daily_archives_are_exact_and_frozen(self) -> None:
        jobs = self.orchestration["dailyArchiveJobs"]
        self.assertEqual(len(jobs), 708)
        self.assertEqual(
            {job["date"] for job in jobs},
            {f"2026-08-{day:02d}" for day in range(1, 13)},
        )
        futures = next(job for job in jobs if job["source"] == "binance")
        spot = next(job for job in jobs if job["source"] == "binance_spot")
        self.assertIn("/data/futures/um/daily/klines/", futures["url"])
        self.assertIn("/data/spot/daily/klines/", spot["url"])
        final = next(
            job for job in jobs
            if job["baseSymbol"] == "ZIL" and job["date"] == "2026-08-12"
        )
        self.assertEqual(final["clipRanges"][0]["end"], 1_786_538_400_000)

    def test_okx_spot_tail_expands_logical_pages_to_real_300_row_requests(self) -> None:
        repair = next(
            item for item in self.orchestration["boundedApiRepairs"]
            if item["baseSymbol"] == "CSPR"
        )
        self.assertEqual(repair["logicalPageUpperBound"], 18)
        self.assertEqual(repair["requestJobUpperBound"], 18)
        self.assertEqual(repair["physicalRequestUpperBound"], 144)
        self.assertIn("api.bybit.com/v5/market/kline", repair["firstCanonicalUrl"])
        self.assertIn("category=spot", repair["firstCanonicalUrl"])

    def test_real_plan_init_creates_all_69_ready_frames_without_formal_mutation(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        formal_index = ROOT / "public/data/history/index.json"
        before = orchestrator.sha256_file(formal_index)
        with tempfile.TemporaryDirectory(
            prefix="orchestrator-init-", dir=staging_parent
        ) as directory:
            with patch.object(
                orchestrator.okx, "request_json", side_effect=AssertionError("network forbidden")
            ):
                with patch.object(
                    orchestrator.bootstrap,
                    "INDEX_PATH",
                    _LEGACY_PLAN_FIXTURE_ROOT / "formal-index.json",
                ):
                    result = orchestrator.init_stage(
                        FROZEN_PLAN, FROZEN_PLAN_SHA256, Path(directory)
                    )
            stage_index = json.loads(
                (Path(directory) / "public/data/history/index.json").read_text(encoding="utf-8")
            )
            self.assertEqual(len(stage_index["symbols"]), 69)
            self.assertIn("TON", stage_index["symbols"])
            self.assertIn("USTC", stage_index["symbols"])
            self.assertTrue(Path(result["orchestrationPath"]).is_file())
            self.assertTrue(Path(result["statePath"]).is_file())
            runtime_orchestration, runtime_state = orchestrator._load_runtime(
                Path(result["orchestrationPath"]),
                Path(result["statePath"]),
                read_only=True,
            )
            self.assertEqual(
                runtime_state["toolchainBundleSha256"],
                runtime_orchestration["toolchain"]["bundleSha256"],
            )
            tampered_state = copy.deepcopy(runtime_state)
            tampered_state["toolchainBundleSha256"] = "0" * 64
            write_json(Path(result["statePath"]), tampered_state)
            with self.assertRaisesRegex(
                orchestrator.OrchestrationError, "not bound to this toolchain"
            ):
                orchestrator._load_runtime(
                    Path(result["orchestrationPath"]),
                    Path(result["statePath"]),
                    read_only=True,
                )
        self.assertEqual(orchestrator.sha256_file(formal_index), before)

    def test_old_v4_sha_bound_stage_cannot_be_reused_by_final_plan(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="orchestrator-old-stage-", dir=staging_parent
        ) as directory:
            stage = Path(directory)
            with patch.object(
                orchestrator.bootstrap,
                "INDEX_PATH",
                _LEGACY_PLAN_FIXTURE_ROOT / "formal-index.json",
            ):
                orchestrator.init_stage(FROZEN_PLAN, FROZEN_PLAN_SHA256, stage)
            stage_index_path = stage / "public/data/history/index.json"
            stage_index = json.loads(stage_index_path.read_text(encoding="utf-8"))
            stage_index["bootstrap"]["planSha256"] = OLD_V4_PLAN_SHA256
            write_json(stage_index_path, stage_index)
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "not bound"):
                orchestrator.build_orchestration(
                    FROZEN_PLAN,
                    FROZEN_PLAN_SHA256,
                    stage_root=stage,
                )


class PathAndNetworkGateTests(unittest.TestCase):
    def test_stage_root_must_be_under_validation_staging(self) -> None:
        with tempfile.TemporaryDirectory(dir=ROOT / "validation") as directory:
            workspace = Path(directory)
            good = workspace / "validation/staging/run-1"
            self.assertEqual(
                orchestrator.safe_stage_root(good, workspace), good.resolve()
            )
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "must be a child"):
                orchestrator.safe_stage_root(
                    workspace / "public/data/history/not-a-stage", workspace
                )

    def test_network_phases_refuse_without_explicit_flag_before_any_io(self) -> None:
        with patch.object(orchestrator, "_load_runtime") as runtime:
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "--allow-network"):
                orchestrator.prefetch_archives(
                    Path("missing-orchestration.json"),
                    Path("missing-state.json"),
                    allow_network=False,
                    workers=1,
                )
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "--allow-network"):
                orchestrator.repair_stage_api(
                    Path("missing-orchestration.json"),
                    Path("missing-state.json"),
                    allow_network=False,
                    max_physical_requests=0,
                    workers=1,
                )
        runtime.assert_not_called()

    def test_undeclared_404_persists_full_audit_then_fails(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="prefetch-audit-", dir=staging_parent) as directory:
            root = Path(directory)
            state_path = root / orchestrator.STATE_NAME
            write_json(state_path, {})
            job = {
                "baseSymbol": "TEST",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "month": "2024-01",
                "priceFactor": 1.0,
                "url": binance.archive_url("binance", "TESTUSDT", "1m", "2024-01"),
            }
            orchestration = {
                "staging": {"root": str(root.resolve())},
                "cacheRoots": {
                    "binance": str((root / "cache/binance").resolve()),
                    "okx": str((root / "cache/okx").resolve()),
                    "okxManifests": str((root / "cache/manifests").resolve()),
                },
                "archiveJobs": [job],
                "dailyArchiveJobs": [],
                "okxManifestRequests": [],
                "documentedSourceGaps": [],
            }
            orchestration_path = root / orchestrator.ORCHESTRATION_NAME
            write_json(orchestration_path, orchestration)
            (root / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"\0")
            result = {
                "status": "unavailable",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "month": "2024-01",
                "error": "official 404",
            }
            with (
                patch.object(orchestrator, "_load_runtime", return_value=(orchestration, {})),
                patch.object(
                    orchestrator.prefetch_binance,
                    "run_prefetch",
                    return_value=([result], {"unavailable": 1}),
                ),
                self.assertRaisesRegex(orchestrator.OrchestrationError, "Binance prefetch is incomplete"),
            ):
                orchestrator.prefetch_archives(
                    orchestration_path,
                    state_path,
                    allow_network=True,
                    workers=1,
                )
            report = json.loads(
                (root / orchestrator.PREFETCH_REPORT_NAME).read_text(encoding="utf-8")
            )
            state = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(report["status"], "incomplete")
            self.assertEqual(
                report["phases"]["binanceMonthly"]["results"], [result]
            )
            self.assertEqual(state["phase"], "cache-populate-incomplete")
            self.assertEqual(
                state["prefetchReportSha256"],
                orchestrator.sha256_file(root / orchestrator.PREFETCH_REPORT_NAME),
            )

    def test_exact_declared_404_is_accepted_and_audited(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="prefetch-negative-", dir=staging_parent) as directory:
            root = Path(directory)
            cache_root = root / "cache/binance"
            orchestration, job, path = documented_unavailable_orchestration(cache_root)
            orchestration.update({
                "staging": {"root": str(root.resolve())},
                "cacheRoots": {
                    "binance": str(cache_root.resolve()),
                    "okx": str((root / "cache/okx").resolve()),
                    "okxManifests": str((root / "cache/manifests").resolve()),
                },
            })
            orchestration_path = root / orchestrator.ORCHESTRATION_NAME
            write_json(orchestration_path, orchestration)
            (root / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"\0")
            path.parent.mkdir(parents=True, exist_ok=True)
            write_json(
                binance.unavailable_sidecar_path(path),
                binance.unavailable_sidecar(job["url"], "official checksum 404"),
            )
            state_path = root / orchestrator.STATE_NAME
            write_json(state_path, {})
            result = {
                "status": "unavailable",
                "source": job["source"],
                "marketSymbol": job["marketSymbol"],
                "month": job["month"],
                "error": "official checksum 404",
            }
            with (
                patch.object(orchestrator, "_load_runtime", return_value=(orchestration, {})),
                patch.object(
                    orchestrator.prefetch_binance,
                    "run_prefetch",
                    return_value=([result], {"unavailable": 1}),
                ),
            ):
                response = orchestrator.prefetch_archives(
                    orchestration_path,
                    state_path,
                    allow_network=True,
                    workers=1,
                )
            self.assertEqual(response["status"], "complete")
            self.assertEqual(response["acceptedDocumentedUnavailablePackages"], 1)
            report = json.loads(
                (root / orchestrator.PREFETCH_REPORT_NAME).read_text(encoding="utf-8")
            )
            self.assertTrue(
                report["phases"]["binanceMonthly"]["results"][0][
                    "acceptedDocumentedUnavailable"
                ]
            )
            self.assertEqual(
                json.loads(state_path.read_text(encoding="utf-8"))["phase"],
                "cache-populated",
            )

    def test_wrong_plan_sha_fails_before_stage_creation(self) -> None:
        with self.assertRaisesRegex(orchestrator.OrchestrationError, "SHA-256 mismatch"):
            orchestrator.build_orchestration(FROZEN_PLAN, "0" * 64)

    def test_superseded_public_plan_fails_closed_against_current_formal_index(self) -> None:
        with self.assertRaisesRegex(orchestrator.OrchestrationError, "formal history index drifted"):
            orchestrator.build_orchestration(
                _ORIGINAL_FROZEN_PLAN,
                _ORIGINAL_FROZEN_PLAN_SHA256,
            )

    def test_previous_plan_policy_is_rejected_even_with_its_own_matching_sha(self) -> None:
        stale = json.loads(FROZEN_PLAN.read_text(encoding="utf-8"))
        stale["policies"].pop("okxSpotLegacyAuxVolumePolicy")
        stale["inputs"].pop("okxExactDuplicateEvidence")
        with tempfile.TemporaryDirectory(dir=ROOT / "validation") as directory:
            path = Path(directory) / "stale-plan.json"
            write_json(path, stale)
            with self.assertRaisesRegex(
                orchestrator.OrchestrationError, "OKX exact-duplicate policy drifted"
            ):
                orchestrator.build_orchestration(path, orchestrator.sha256_file(path))

    def test_evidence_sha_drift_is_rejected_even_with_a_rehashed_plan(self) -> None:
        drifted = json.loads(FROZEN_PLAN.read_text(encoding="utf-8"))
        drifted["inputs"]["okxExactDuplicateEvidence"]["sha256"] = "0" * 64
        with tempfile.TemporaryDirectory(dir=ROOT / "validation") as directory:
            path = Path(directory) / "evidence-drift-plan.json"
            write_json(path, drifted)
            with self.assertRaisesRegex(
                orchestrator.OrchestrationError, "evidence drifted"
            ):
                orchestrator.build_orchestration(path, orchestrator.sha256_file(path))

    def test_pending_index_commit_recovers_after_interruption_between_two_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            index_path, state_path = root / "index.json", root / "state.json"
            original = {"symbols": {}}
            updated = {"symbols": {}, "generatedAt": "frozen"}
            write_json(index_path, original)
            state = {
                "phase": "api-repair-incomplete",
                "lastStageIndexSha256": orchestrator.sha256_file(index_path),
                "pendingStageIndexSha256": orchestrator.serialized_json_sha256(updated),
                "pendingStageIndexPhase": "api-repair-incomplete",
            }
            write_json(state_path, state)
            # Simulate a process dying immediately after the index replacement
            # but before the final state replacement.
            write_json(index_path, updated)
            recovered = orchestrator._recover_state_index_commit(
                state_path, state, index_path
            )
            self.assertEqual(
                recovered["lastStageIndexSha256"], orchestrator.sha256_file(index_path)
            )
            self.assertIsNone(recovered["pendingStageIndexSha256"])

    def test_reparse_component_is_rejected_before_stage_io(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="reparse-audit-", dir=staging_parent) as directory:
            root = Path(directory)
            child = root / "link"
            child.mkdir()
            candidate = child / "file.json"
            original = orchestrator._path_is_reparse_point
            with patch.object(
                orchestrator,
                "_path_is_reparse_point",
                side_effect=lambda value: value == child or original(value),
            ):
                with self.assertRaisesRegex(orchestrator.OrchestrationError, "reparse point"):
                    orchestrator.confined_stage_path(root, candidate, "malicious path")

    def test_malicious_recovery_journal_cannot_reach_outside_stage(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with (
            tempfile.TemporaryDirectory(prefix="journal-stage-", dir=staging_parent) as stage_dir,
            tempfile.TemporaryDirectory(prefix="journal-outside-", dir=ROOT / "validation") as outside_dir,
        ):
            stage, outside = Path(stage_dir), Path(outside_dir)
            index_path = stage / "public/data/history/index.json"
            report_path = stage / orchestrator.ARCHIVE_REPORT_NAME
            write_json(index_path, {"symbols": {}})
            entries = []
            victims = []
            for number in range(3):
                victim = outside / f"victim-{number}.json"
                victim.write_text("keep", encoding="utf-8")
                staged = outside / f".{victim.name}.attack.tmp"
                staged.write_text("attack", encoding="utf-8")
                victims.append(victim)
                entries.append({
                    "destination": str(victim.resolve()),
                    "staged": str(staged.resolve()),
                    "backup": None,
                    "existed": False,
                })
            journal = stage / orchestrator.ARCHIVE_JOURNAL_NAME
            write_json(journal, {"version": 1, "status": "prepared", "files": entries})
            orchestration = {
                "schemaVersion": orchestrator.ORCHESTRATION_SCHEMA,
                "toolchain": orchestrator.build_toolchain_binding(),
                "staging": {"root": str(stage.resolve()), "indexPath": str(index_path.resolve())},
            }
            orchestration_path = stage / orchestrator.ORCHESTRATION_NAME
            write_json(orchestration_path, orchestration)
            (stage / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"\0")
            state_path = stage / orchestrator.STATE_NAME
            write_json(state_path, {
                "schemaVersion": orchestrator.STATE_SCHEMA,
                "orchestrationPath": str(orchestration_path.resolve()),
                "orchestrationSha256": orchestrator.sha256_file(orchestration_path),
                "toolchainBundleSha256": orchestration["toolchain"]["bundleSha256"],
                "phase": "archive-apply-running",
                "lastStageIndexSha256": orchestrator.sha256_file(index_path),
                "pendingStageIndexSha256": None,
                "pendingStageIndexPhase": None,
            })
            with patch.object(orchestrator.combined, "recover_pending_transaction") as recover:
                with self.assertRaisesRegex(orchestrator.OrchestrationError, "contained"):
                    orchestrator._load_runtime(
                        orchestration_path, state_path, read_only=True
                    )
                recover.assert_not_called()
            self.assertTrue(all(path.is_file() for path in victims))

    def test_api_range_must_be_inside_the_exact_source_segment(self) -> None:
        action = {
            "baseSymbol": "TEST",
            "sourceSegments": [{
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "start": "2024-01-01T00:00:00+00:00",
                "end": "2024-02-01T00:00:00+00:00",
            }],
            "estimatedRetrieval": {"boundedApiRanges": [{
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "start": "2025-01-01T00:00:00+00:00",
                "end": "2025-01-01T01:00:00+00:00",
                "pageUpperBound": 1,
            }]},
        }
        with self.assertRaisesRegex(orchestrator.OrchestrationError, "exact subset"):
            orchestrator._api_ranges_for_action(action)

    def test_api_planner_excludes_only_exact_documented_gap_boundaries(self) -> None:
        documented = [{
            "start": "1970-01-01T00:03:00+00:00",
            "end": "1970-01-01T00:10:00+00:00",
        }]
        self.assertEqual(
            orchestrator._exclude_documented_gaps(
                [(180_000, 600_000), (900_000, 1_020_000)], documented, "CVC"
            ),
            [(900_000, 1_020_000)],
        )
        with self.assertRaisesRegex(orchestrator.OrchestrationError, "does not exactly match"):
            orchestrator._exclude_documented_gaps(
                [(120_000, 600_000)], documented, "CVC"
            )

    def test_api_budget_counts_worst_case_http_attempts_not_jobs(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="budget-stage-", dir=staging_parent) as directory:
            root = Path(directory)
            index_path = root / "public/data/history/index.json"
            state_path = root / orchestrator.STATE_NAME
            write_json(index_path, {"symbols": {}})
            write_json(state_path, {})
            orchestration = {
                "staging": {"root": str(root.resolve()), "indexPath": str(index_path.resolve())},
                "readyBases": [],
            }
            jobs = {"TEST": [{"source": "binance"}, {"source": "binance"}]}
            with (
                patch.object(
                    orchestrator,
                    "_load_runtime",
                    return_value=(orchestration, {"phase": "archives-applied"}),
                ) as runtime,
                patch.object(orchestrator, "_verify_archive_report_binding", return_value={}),
                patch.object(orchestrator, "_validate_stage_history_bounds", return_value={}),
                patch.object(orchestrator, "plan_missing_api_repairs", return_value=(jobs, [])),
                patch.object(orchestrator.repair, "fetch_jobs_to_store") as fetch,
            ):
                with self.assertRaisesRegex(orchestrator.OrchestrationError, "explicit plan"):
                    orchestrator.repair_stage_api(
                        root / "orchestration.json",
                        state_path,
                        allow_network=True,
                        max_physical_requests=2,
                        workers=1,
                    )
                runtime.assert_not_called()
                fetch.assert_not_called()

    def test_repair_rejects_out_of_bounds_history_before_state_or_network(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="repair-bounds-", dir=staging_parent) as directory:
            root = Path(directory)
            history = root / "public/data/history/TEST/1m.json"
            rows = [{
                "time": 120,
                "open": 1,
                "high": 2,
                "low": 1,
                "close": 1.5,
                "volume": 3,
            }]
            write_json(history, rows)
            frame = {
                "file": "/data/history/TEST/1m.json",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "requestedStart": "1970-01-01T00:01:00+00:00",
                "requestedEnd": "1970-01-01T00:01:00+00:00",
                "count": 1,
                "start": "1970-01-01T00:02:00+00:00",
                "end": "1970-01-01T00:02:00+00:00",
            }
            index_path = root / "public/data/history/index.json"
            write_json(index_path, {"symbols": {"TEST": {"timeframes": {"1m": frame}}}})
            report_item = {
                "base": "TEST",
                "status": "complete",
                "unavailablePackages": 0,
                "missingPackages": 0,
                "errors": [],
                "candidateRows": 1,
                "existingRows": 0,
                "addedRows": 1,
                "mergedRows": 1,
            }
            report = orchestrator.combined.report_payload([report_item])
            report["status"] = "complete"
            report_path = root / orchestrator.ARCHIVE_REPORT_NAME
            write_json(report_path, report)
            orchestration = {
                "staging": {"root": str(root.resolve()), "indexPath": str(index_path.resolve())},
                "readyBases": ["TEST"],
                "documentedSourceGaps": [],
            }
            state = {
                "phase": "archives-applied",
                "archiveReportPath": str(report_path.resolve()),
                "archiveReportSha256": orchestrator.sha256_file(report_path),
                "archiveSummary": report["summary"],
                "completedApiBases": [],
            }
            state_path = root / orchestrator.STATE_NAME
            write_json(state_path, state)
            state_before = state_path.read_bytes()
            with (
                patch.object(orchestrator, "_load_runtime", return_value=(orchestration, state)),
                patch.object(orchestrator, "_validate_stage_index_contract"),
                patch.object(
                    orchestrator,
                    "plan_missing_api_repairs",
                    side_effect=AssertionError("planning must not run"),
                ),
                patch.object(
                    orchestrator.repair,
                    "fetch_jobs_to_store",
                    side_effect=AssertionError("network must not run"),
                ),
                patch.object(
                    orchestrator,
                    "write_json_atomic",
                    side_effect=AssertionError("state must not mutate"),
                ),
                self.assertRaisesRegex(orchestrator.OrchestrationError, "explicit plan"),
            ):
                orchestrator.repair_stage_api(
                    root / "orchestration.json",
                    state_path,
                    allow_network=True,
                    max_physical_requests=0,
                    workers=1,
                )
            self.assertEqual(state_path.read_bytes(), state_before)

    def test_repair_rejects_archive_report_drift_before_bounds_state_or_network(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="repair-report-", dir=staging_parent) as directory:
            root = Path(directory)
            history = root / "public/data/history/TEST/1m.json"
            write_json(history, [{
                "time": 60,
                "open": 1,
                "high": 2,
                "low": 1,
                "close": 1.5,
                "volume": 3,
            }])
            index_path = root / "public/data/history/index.json"
            write_json(index_path, {"symbols": {"TEST": {"timeframes": {"1m": {
                "file": "/data/history/TEST/1m.json",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "requestedStart": "1970-01-01T00:01:00+00:00",
                "requestedEnd": "1970-01-01T00:01:00+00:00",
                "count": 1,
                "start": "1970-01-01T00:01:00+00:00",
                "end": "1970-01-01T00:01:00+00:00",
            }}}}})
            report_item = {
                "base": "TEST",
                "status": "complete",
                "unavailablePackages": 0,
                "missingPackages": 0,
                "errors": [],
                "candidateRows": 1,
                "existingRows": 0,
                "addedRows": 1,
                "mergedRows": 1,
            }
            report = orchestrator.combined.report_payload([report_item])
            report["status"] = "complete"
            report_path = root / orchestrator.ARCHIVE_REPORT_NAME
            write_json(report_path, report)
            orchestration = {
                "staging": {"root": str(root.resolve()), "indexPath": str(index_path.resolve())},
                "readyBases": ["TEST"],
                "documentedSourceGaps": [],
            }
            state = {
                "phase": "archives-applied",
                "archiveReportPath": str(report_path.resolve()),
                "archiveReportSha256": orchestrator.sha256_file(report_path),
                "archiveSummary": report["summary"],
                "completedApiBases": [],
            }
            state_path = root / orchestrator.STATE_NAME
            write_json(state_path, state)
            state_before = state_path.read_bytes()
            report["tampered"] = True
            write_json(report_path, report)
            with (
                patch.object(orchestrator, "_load_runtime", return_value=(orchestration, state)),
                patch.object(
                    orchestrator,
                    "_validate_stage_history_bounds",
                    side_effect=AssertionError("bounds scan must follow report binding"),
                ),
                patch.object(
                    orchestrator.repair,
                    "fetch_jobs_to_store",
                    side_effect=AssertionError("network must not run"),
                ),
                patch.object(
                    orchestrator,
                    "write_json_atomic",
                    side_effect=AssertionError("state must not mutate"),
                ),
                self.assertRaisesRegex(orchestrator.OrchestrationError, "explicit plan"),
            ):
                orchestrator.repair_stage_api(
                    root / "orchestration.json",
                    state_path,
                    allow_network=True,
                    max_physical_requests=0,
                    workers=1,
                )
            self.assertEqual(state_path.read_bytes(), state_before)

    def test_apply_refuses_helper_leak_outside_requested_bounds(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with (
            tempfile.TemporaryDirectory(prefix="apply-bounds-", dir=staging_parent) as directory,
            tempfile.TemporaryDirectory(prefix="apply-formal-", dir=ROOT / "validation") as formal_dir,
        ):
            root = Path(directory)
            formal_index = Path(formal_dir) / "index.json"
            write_json(formal_index, {"sentinel": "formal-must-not-change"})
            formal_sha = orchestrator.sha256_file(formal_index)
            history = root / "public/data/history/TEST/1m.json"
            frame = {
                "file": "/data/history/TEST/1m.json",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "requestedStart": "1970-01-01T00:01:00+00:00",
                "requestedEnd": "1970-01-01T00:02:00+00:00",
                "count": 0,
            }
            write_json(history, [])
            index_path = root / "public/data/history/index.json"
            write_json(index_path, {"symbols": {"TEST": {"timeframes": {"1m": frame}}}})
            orchestration_path = root / orchestrator.ORCHESTRATION_NAME
            write_json(orchestration_path, {"fixture": True})
            (root / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"\0")
            lock_path = root / orchestrator.CACHE_LOCK_NAME
            write_json(lock_path, {"fixture": True})
            state_path = root / orchestrator.STATE_NAME
            state = {
                "phase": "cache-locked",
                "orchestrationSha256": orchestrator.sha256_file(orchestration_path),
                "cacheLockPath": str(lock_path.resolve()),
                "cacheLockSha256": orchestrator.sha256_file(lock_path),
            }
            write_json(state_path, state)
            orchestration = {
                "staging": {"root": str(root.resolve()), "indexPath": str(index_path.resolve())},
                "formalHistory": {"indexPath": str(formal_index.resolve()), "indexSha256": formal_sha},
                "cacheRoots": {
                    "binance": str((root / "cache/binance").resolve()),
                    "okx": str((root / "cache/okx").resolve()),
                    "okxManifests": str((root / "cache/manifests").resolve()),
                },
                "frozenInputs": {"historySnapshotEndpoint": "1970-01-01T00:02:00+00:00"},
                "readyBases": ["TEST"],
                "documentedSourceGaps": [],
            }
            report_item = {
                "base": "TEST",
                "status": "complete",
                "unavailablePackages": 0,
                "missingPackages": 0,
                "errors": [],
                "candidateRows": 2,
                "existingRows": 0,
                "addedRows": 2,
                "mergedRows": 2,
            }
            reports = [report_item]
            summary = orchestrator.combined.summarize(reports, dry_run=False)

            def leaking_run(**_: object):
                leaked = [
                    {"time": 60, "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 3},
                    {"time": 180, "open": 2, "high": 3, "low": 2, "close": 2.5, "volume": 4},
                ]
                write_json(history, leaked)
                leaked_index = json.loads(index_path.read_text(encoding="utf-8"))
                leaked_frame = leaked_index["symbols"]["TEST"]["timeframes"]["1m"]
                leaked_frame.update({
                    "count": 2,
                    "start": "1970-01-01T00:01:00+00:00",
                    "end": "1970-01-01T00:03:00+00:00",
                })
                write_json(index_path, leaked_index)
                write_json(root / orchestrator.ARCHIVE_REPORT_NAME, orchestrator.combined.report_payload(reports))
                return summary, reports

            with (
                patch.object(orchestrator, "_load_runtime", return_value=(orchestration, state)),
                patch.object(orchestrator, "verify_cache_lock", return_value={"packages": []}),
                patch.object(orchestrator.combined, "run", side_effect=leaking_run),
                patch.object(orchestrator, "_verify_apply_okx_audits"),
                patch.object(
                    orchestrator,
                    "_apply_current_daily_archives",
                    return_value=(summary, reports),
                ),
                patch.object(orchestrator, "_validate_stage_index_contract"),
                self.assertRaisesRegex(orchestrator.OrchestrationError, "outside requested bounds"),
            ):
                orchestrator.apply_archives(orchestration_path, state_path, lock_path)
            final_state = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(final_state["phase"], "archive-apply-incomplete")
            self.assertIsNone(final_state["archiveReportSha256"])
            self.assertEqual(orchestrator.sha256_file(formal_index), formal_sha)


class ApiRepairV8ContractTests(unittest.TestCase):
    def test_legacy_scanner_pairs_have_one_canonical_half_open_translation(self) -> None:
        cases = [
            (
                orchestrator.stream_merge.HistoryStats(3, 0, 240),
                [(60_000, 180_000)],
                0,
                240_000,
                ("internal", 120_000, 180_000),
            ),
            (
                orchestrator.stream_merge.HistoryStats(3, 180, 300),
                [(60_000, 180_000)],
                60_000,
                300_000,
                ("leading", 60_000, 180_000),
            ),
            (
                orchestrator.stream_merge.HistoryStats(3, 60, 180),
                [(180_000, 300_000)],
                60_000,
                300_000,
                ("trailing", 240_000, 360_000),
            ),
            (
                orchestrator.stream_merge.HistoryStats(0, None, None),
                [(60_000, 300_000)],
                60_000,
                300_000,
                ("empty", 60_000, 360_000),
            ),
        ]
        for stats, raw, requested_start, requested_end, expected in cases:
            with self.subTest(expected=expected):
                [actual] = orchestrator._canonical_missing_ranges(
                    stats, raw, requested_start, requested_end, "TEST"
                )
                self.assertEqual(
                    (actual["kind"], actual["startMs"], actual["endExclusiveMs"]),
                    expected,
                )

    def test_missing_jobs_consumes_half_open_range_without_endpoint_expansion(self) -> None:
        allowed = [{
            "source": "binance",
            "marketSymbol": "TESTUSDT",
            "priceFactor": 1.0,
            "start": "1970-01-01T00:02:00+00:00",
            "end": "1970-01-01T00:03:00+00:00",
        }]
        [job] = orchestrator._missing_jobs([(120_000, 180_000)], allowed, "TEST")
        self.assertEqual((job["start"], job["end"]), (120_000, 120_000))

    def test_source_split_is_exact_and_okx_spot_uses_okx_adapter(self) -> None:
        frame = {"sourceSegments": [
            {
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "start": "1970-01-01T00:00:00+00:00",
                "end": "1970-01-01T00:02:00+00:00",
            },
            {
                "source": "okx_spot",
                "marketSymbol": "TEST-USDT",
                "priceFactor": 1.0,
                "start": "1970-01-01T00:02:00+00:00",
                "end": "1970-01-01T00:04:00+00:00",
            },
        ]}
        gap = {
            "gapId": "g",
            "kind": "internal",
            "startMs": 0,
            "endExclusiveMs": 240_000,
        }
        pieces = orchestrator._split_gap_by_source_segments(
            "TEST", gap, orchestrator._normalized_source_segments(frame, "TEST")
        )
        self.assertEqual(
            [(item["startMs"], item["endExclusiveMs"]) for item in pieces],
            [(0, 120_000), (120_000, 240_000)],
        )
        [job] = orchestrator.partition_api_range(
            pieces[1]["contractSource"],
            pieces[1]["marketSymbol"],
            pieces[1]["startMs"],
            pieces[1]["endExclusiveMs"],
            pieces[1]["priceFactor"],
        )
        self.assertEqual((job["contractSource"], job["source"]), ("okx_spot", "okx"))
        self.assertEqual(
            job["canonicalUrl"],
            orchestrator.builder.history_query_url(
                "okx", "TEST-USDT", "1m", 120_000, 180_000
            ),
        )

        hole_frame = copy.deepcopy(frame)
        hole_frame["sourceSegments"][1]["start"] = "1970-01-01T00:03:00+00:00"
        with self.assertRaisesRegex(orchestrator.OrchestrationError, "hole"):
            orchestrator._split_gap_by_source_segments(
                "TEST",
                gap,
                orchestrator._normalized_source_segments(hole_frame, "TEST"),
            )

    def test_workers_above_two_fail_before_runtime_or_network(self) -> None:
        with patch.object(orchestrator, "_load_runtime") as runtime:
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "1..2"):
                orchestrator.repair_stage_api(
                    Path("missing-orchestration.json"),
                    Path("missing-state.json"),
                    allow_network=True,
                    max_physical_requests=0,
                    workers=3,
                    repair_plan_path=Path("missing-plan.json"),
                    expected_repair_plan_sha256="0" * 64,
                )
        runtime.assert_not_called()

    def test_711_jobs_require_exactly_5688_http_attempts(self) -> None:
        contract = {
            "jobs": [{"jobId": str(index)} for index in range(711)],
            "counts": {
                "apiRequestJobs": 711,
                "maximumHttpAttemptsPerJob": 8,
                "physicalHttpAttemptUpperBound": 5_688,
            },
        }
        self.assertEqual(
            orchestrator._require_exact_api_repair_budget(contract, 5_688),
            5_688,
        )
        for invalid in (5_687, 5_689):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(
                orchestrator.OrchestrationError, "budget mismatch"
            ):
                orchestrator._require_exact_api_repair_budget(contract, invalid)

    def test_repair_cli_defaults_to_two_workers(self) -> None:
        with (
            patch.object(orchestrator, "repair_stage_api", return_value={"status": "fixture"}) as execute,
            patch("sys.stdout", new_callable=io.StringIO),
        ):
            orchestrator.main([
                "repair-api",
                "--orchestration", "orchestration.json",
                "--repair-plan", "repair-plan.json",
                "--expected-repair-plan-sha256", "0" * 64,
                "--max-physical-requests", "0",
                "--allow-network",
            ])
        self.assertEqual(execute.call_args.kwargs["workers"], 2)

    def test_valid_empty_requires_exact_reviewed_resolution_and_partial_rows_fail(self) -> None:
        remaining = [{
            "gapKind": "internal",
            "originalGapId": "gap",
            "sourcePieceId": "piece",
            "contractSource": "binance",
            "source": "binance",
            "marketSymbol": "TESTUSDT",
            "start": "1970-01-01T00:02:00+00:00",
            "end": "1970-01-01T00:03:00+00:00",
            "startMs": 120_000,
            "endExclusiveMs": 180_000,
            "minutes": 1,
            "emptyJobIds": ["job"],
        }]
        contract = {
            "frameAudits": [{
                "baseSymbol": "TEST",
                "requiredEventMinutes": [],
            }],
            "actionableGaps": [{
                "baseSymbol": "TEST",
                "kind": "internal",
                "startMs": 120_000,
                "endExclusiveMs": 180_000,
            }],
            "sourcePieces": [{
                "sourcePieceId": "piece",
                "baseSymbol": "TEST",
                "contractSource": "binance",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "startMs": 120_000,
                "endExclusiveMs": 180_000,
            }],
            "jobs": [{
                "jobId": "job",
                "baseSymbol": "TEST",
                "start": 120_000,
                "endExclusive": 180_000,
            }],
        }
        empty_report = {
            "status": "empty",
            "canonicalUrl": "https://example.invalid/canonical",
            "cacheSha256": "1" * 64,
            "cacheBytes": 2,
            "envelope": {"status": "valid", "parsedRows": 0},
            "parsedPayloadRows": 0,
            "clippedRows": 0,
            "returnedRows": 0,
            "rawPayloadSha256": "1" * 64,
            "rawPayloadBytes": 2,
            "responseArtifactPath": "fixture-response.json",
            "responseArtifactSha256": "1" * 64,
            "responseArtifactBytes": 2,
        }
        with self.assertRaisesRegex(orchestrator.OrchestrationError, "unresolved"):
            orchestrator._reviewed_resolutions_for_base(
                "TEST", remaining, None, None, contract, {"job": empty_report}
            )
        overlay = {"_frozenPriorResiduals": copy.deepcopy(remaining), "resolutions": [{
            "baseSymbol": "TEST",
            "start": "1970-01-01T00:02:00+00:00",
            "end": "1970-01-01T00:03:00+00:00",
            "gapKind": "internal",
            "reason": "reviewed fixture",
            "evidenceSha256": "2" * 64,
            "emptyJobIds": ["job"],
        }]}
        accepted = orchestrator._reviewed_resolutions_for_base(
            "TEST", remaining, overlay, "3" * 64, contract, {"job": empty_report}
        )
        self.assertEqual(accepted[0]["emptyJobIds"], ["job"])
        partial = copy.deepcopy(empty_report)
        partial["status"] = "success"
        with self.assertRaisesRegex(orchestrator.OrchestrationError, "evidence-complete"):
            orchestrator._reviewed_resolutions_for_base(
                "TEST", remaining, overlay, "3" * 64, contract, {"job": partial}
            )

    def test_prepared_multi_file_api_transaction_rolls_back_every_destination(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="api-v8-journal-", dir=staging_parent) as directory:
            stage = Path(directory)
            history = stage / "public/data/history/TEST/1m.json"
            index = stage / "public/data/history/index.json"
            state = stage / orchestrator.STATE_NAME
            report = stage / orchestrator.API_REPORT_NAME
            originals = {
                history: [{"old": "history"}],
                index: {"old": "index"},
                report: {"old": "report"},
            }
            plan_sha = "0" * 64
            authorization_sha = "1" * 64
            contract_sha = "2" * 64
            intent_path = stage / orchestrator.API_REPAIR_EXECUTION_INTENT_NAME
            state_value = {
                "old": "state",
                "repairPlanSha256": plan_sha,
                "repairAuthorizationSha256": authorization_sha,
                "repairExecutionIntentPath": str(intent_path.resolve()),
            }
            write_json(state, state_value)
            intent = {
                "contractSha256": contract_sha,
                "bindings": {
                    "histories": [{
                        "path": str(history.resolve()),
                        "sha256": "pending",
                        "bytes": -1,
                    }],
                    "stageIndex": {
                        "path": str(index.resolve()),
                        "sha256": "pending",
                        "bytes": -1,
                    },
                },
            }
            originals[state] = state_value
            entries = []
            for destination, value in originals.items():
                if destination != state:
                    write_json(destination, value)
            intent["bindings"]["histories"][0].update({
                "sha256": orchestrator.sha256_file(history),
                "bytes": history.stat().st_size,
            })
            intent["bindings"]["stageIndex"].update({
                "sha256": orchestrator.sha256_file(index),
                "bytes": index.stat().st_size,
            })
            write_json(intent_path, intent)
            state_value["repairExecutionIntentSha256"] = orchestrator.sha256_file(intent_path)
            write_json(state, state_value)
            originals[state] = state_value
            for destination in originals:
                staged = orchestrator.combined._json_temp(destination, {"new": destination.name})
                backup, existed = orchestrator.combined._copy_backup(destination)
                entries.append({
                    "destination": str(destination.resolve()),
                    "staged": str(staged.resolve()),
                    "backup": str(backup.resolve()) if backup else None,
                    "existed": existed,
                    "destinationSha256Before": orchestrator.sha256_file(destination),
                    "destinationBytesBefore": destination.stat().st_size,
                    "stagedSha256": orchestrator.sha256_file(staged),
                    "stagedBytes": staged.stat().st_size,
                    "backupSha256": orchestrator.sha256_file(backup),
                    "backupBytes": backup.stat().st_size,
                })
            before = {path: path.read_bytes() for path in originals}
            journal = stage / orchestrator.API_REPAIR_JOURNAL_NAME
            write_json(journal, {
                "schemaVersion": orchestrator.API_REPAIR_TRANSACTION_SCHEMA,
                "version": 2,
                "status": "prepared",
                "repairPlanSha256": plan_sha,
                "repairAuthorizationSha256": authorization_sha,
                "contractSha256": contract_sha,
                "stateBeforeSha256": next(
                    item["destinationSha256Before"] for item in entries
                    if Path(item["destination"]) == state
                ),
                "stateAfterSha256": next(
                    item["stagedSha256"] for item in entries
                    if Path(item["destination"]) == state
                ),
                "historyBases": ["TEST"],
                "files": entries,
            })
            os.replace(Path(entries[0]["staged"]), Path(entries[0]["destination"]))
            orchestration = {
                "staging": {"root": str(stage.resolve()), "indexPath": str(index.resolve())},
                "readyBases": ["TEST"],
            }
            with orchestrator._api_execution_mutex(
                stage / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME
            ) as capability:
                orchestrator._recover_api_repair_transaction(
                    journal, orchestration, state, index,
                    api_mutex_capability=capability,
                )
            self.assertFalse(journal.exists())
            self.assertEqual({path: path.read_bytes() for path in originals}, before)

    def test_reverify_detects_same_length_history_sha_toctou(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="api-v8-toctou-", dir=staging_parent) as directory:
            stage = Path(directory)
            history = stage / "public/data/history/TEST/1m.json"
            index = stage / "public/data/history/index.json"
            report = stage / orchestrator.ARCHIVE_REPORT_NAME
            cache_lock = stage / orchestrator.CACHE_LOCK_NAME
            for path, raw in (
                (history, b"aaaa"), (index, b"iiii"), (report, b"rrrr"),
                (cache_lock, b"cccc"),
            ):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(raw)
            projection = {"schemaVersion": orchestrator.STATE_SCHEMA}
            contract = {
                "bindings": {
                    "state": {"archiveProjection": orchestrator._archive_state_projection(projection)},
                    "toolchainBundleSha256": "f" * 64,
                    "stageIndex": {"path": str(index), "bytes": 4, "sha256": orchestrator.sha256_file(index)},
                    "archiveReport": {"path": str(report), "bytes": 4, "sha256": orchestrator.sha256_file(report)},
                    "archiveCacheLock": {"path": str(cache_lock), "bytes": 4, "sha256": orchestrator.sha256_file(cache_lock)},
                    "histories": [{"path": str(history), "bytes": 4, "sha256": orchestrator.sha256_file(history)}],
                },
            }
            history.write_bytes(b"bbbb")
            with (
                patch.object(orchestrator, "verify_toolchain_binding", return_value="f" * 64),
                self.assertRaisesRegex(orchestrator.OrchestrationError, "path/SHA drifted"),
            ):
                orchestrator._reverify_repair_contract_files(
                    {
                        "toolchain": {},
                        "staging": {"root": str(stage)},
                    },
                    projection,
                    contract,
                )

    def test_real_v7_stage_fails_closed_on_v8_toolchain_before_mutation(self) -> None:
        stage = ROOT / "validation/staging/full-history-20260814-v7"
        if not stage.is_dir():
            self.skipTest("frozen v7 stage is not present")
        orchestration_path = stage / orchestrator.ORCHESTRATION_NAME
        state_path = stage / orchestrator.STATE_NAME
        index_path = stage / "public/data/history/index.json"
        report_path = stage / orchestrator.ARCHIVE_REPORT_NAME
        old_orchestration = json.loads(orchestration_path.read_text(encoding="utf-8"))
        self.assertEqual(
            old_orchestration["toolchain"]["bundleSha256"],
            OLD_V7_TOOLCHAIN_BUNDLE_SHA256,
        )
        before = {path: orchestrator.sha256_file(path) for path in (state_path, index_path, report_path)}
        mutex_path = stage / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME
        self.assertFalse(mutex_path.exists())
        with self.assertRaisesRegex(orchestrator.OrchestrationError, "toolchain"):
            orchestrator.finalize_bound_plan(
                orchestration_path,
                state_path,
                stage / orchestrator.BOUND_PLAN_NAME,
            )
        self.assertEqual(
            {path: orchestrator.sha256_file(path) for path in before},
            before,
        )
        self.assertFalse(mutex_path.exists())

    def test_real_v7_stage_read_only_rebuilds_exact_v8_repair_counts(self) -> None:
        stage = ROOT / "validation/staging/full-history-20260814-v7"
        if not stage.is_dir():
            self.skipTest("frozen v7 stage is not present")
        orchestration_path = stage / orchestrator.ORCHESTRATION_NAME
        state_path = stage / orchestrator.STATE_NAME
        index_path = stage / "public/data/history/index.json"
        orchestration = orchestrator.read_json(orchestration_path)
        state = orchestrator.read_json(state_path)
        index = orchestrator.read_json(index_path)
        guarded = {
            path: orchestrator.sha256_file(path)
            for path in (
                state_path,
                index_path,
                stage / orchestrator.ARCHIVE_REPORT_NAME,
                stage / orchestrator.CACHE_LOCK_NAME,
            )
        }
        contract = orchestrator._build_api_repair_contract(
            orchestration,
            state,
            state_path,
            index,
            pre_plan_state_sha256=guarded[state_path],
        )
        self.assertEqual(
            {
                "raw": contract["counts"]["rawGapRanges"],
                "actionable": contract["counts"]["actionableGapRanges"],
                "new": len(contract["scope"]["unreviewedSourcePieces"]),
                "jobs": contract["counts"]["apiRequestJobs"],
            },
            {"raw": 386, "actionable": 385, "new": 379, "jobs": 711},
        )
        self.assertEqual(contract["counts"]["rawGapMinutes"], 564_415)
        self.assertEqual(contract["counts"]["documentedGapMinutes"], 222_060)
        self.assertEqual(contract["counts"]["actionableGapMinutes"], 342_355)
        self.assertEqual(contract["counts"]["sourcePieces"], 385)
        self.assertEqual(contract["counts"]["physicalHttpAttemptUpperBound"], 5_688)
        # The frozen v7 scan still owns 711 canonical jobs.  Sixty immutable
        # v8 responses now exist from the superseded incomplete execution; the
        # v9 planner must observe, but never mutate or re-authorize, that split.
        self.assertEqual(
            contract["counts"]["jobsByCacheStatus"],
            {"absent": 651, "present-valid": 60},
        )
        self.assertEqual(
            contract["counts"]["jobsByContractSource"],
            {
                "binance": 120, "binance_spot": 333, "bybit": 108,
                "bybit_spot": 36, "okx": 1, "okx_spot": 113,
            },
        )
        self.assertEqual(
            {path: orchestrator.sha256_file(path) for path in guarded}, guarded
        )


class FinalizeAndPublishGateTests(unittest.TestCase):
    def test_finalize_refuses_blocked_actions_without_creating_bound_plan(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="blocked-finalize-", dir=staging_parent) as directory:
            root = Path(directory)
            output = root / orchestrator.BOUND_PLAN_NAME
            with patch.object(
                orchestrator,
                "_load_runtime",
                return_value=({"blockedActions": [{"baseSymbol": "TON"}]}, {}),
            ):
                with self.assertRaisesRegex(orchestrator.OrchestrationError, "blocked actions remain"):
                    (root / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"\0")
                    orchestrator.finalize_bound_plan(
                        root / orchestrator.ORCHESTRATION_NAME,
                        root / "state.json",
                        output,
                    )
            self.assertFalse(output.exists())

    def test_publish_command_and_publisher_require_the_exact_bound_sha(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="publish-gate-", dir=staging_parent) as directory:
            root = Path(directory)
            history = root / "public/data/history/TEST/1m.json"
            write_json(history, [{
                "time": 1_704_067_200,
                "open": 1,
                "high": 1,
                "low": 1,
                "close": 1,
                "volume": 1,
            }])
            frame = {
                "file": "/data/history/TEST/1m.json",
                "source": "binance",
                "marketSymbol": "TESTUSDT",
                "priceFactor": 1.0,
                "requestedStart": "2024-01-01T00:00:00+00:00",
                "requestedEnd": "2024-01-01T00:00:00+00:00",
                "sourceSegments": [{
                    "source": "binance",
                    "marketSymbol": "TESTUSDT",
                    "priceFactor": 1.0,
                    "start": "2024-01-01T00:00:00+00:00",
                    "end": "2024-01-01T00:01:00+00:00",
                }],
            }
            plan_path = root / "plan.json"
            write_json(plan_path, {
                "schemaVersion": orchestrator.bootstrap.PLAN_SCHEMA,
                "actions": [{
                    "baseSymbol": "TEST",
                    "status": "ready",
                    "frameTemplate": frame,
                    "sourceSegments": frame["sourceSegments"],
                    "requiredEventMinutes": [],
                }],
            })
            index_path = root / "public/data/history/index.json"
            write_json(index_path, {
                "symbols": {"TEST": {"timeframes": {"1m": frame}}},
            })
            orchestration = {
                "bootstrapPlan": {
                    "path": str(plan_path.resolve()),
                    "sha256": orchestrator.sha256_file(plan_path),
                },
                "staging": {"root": str(root.resolve()), "indexPath": str(index_path.resolve())},
                "readyBases": ["TEST"],
                "blockedActions": [],
                "boundedApiRepairs": [],
                "policies": {
                    "okxExactDuplicatePolicySha256": (
                        orchestrator.bootstrap.okx_exact_policy.policy_sha256()
                    ),
                    "okxExactDuplicateEvidenceSha256": (
                        orchestrator.bootstrap.okx_exact_policy.evidence_sha256()
                    ),
                    "okxExactDuplicateEvidenceBundleSha256": (
                        orchestrator.bootstrap.okx_exact_policy.evidence_bundle_sha256()
                    ),
                },
            }
            state_path = root / orchestrator.STATE_NAME
            write_json(state_path, {"phase": "archives-applied"})
            orchestration_path = root / orchestrator.ORCHESTRATION_NAME
            write_json(orchestration_path, {"fixture": True})
            (root / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"\0")
            output = root / orchestrator.BOUND_PLAN_NAME
            state = {
                "phase": "archives-applied",
                "lastStageIndexSha256": orchestrator.sha256_file(index_path),
            }
            with patch.object(orchestrator, "_load_runtime", return_value=(orchestration, state)):
                finalized = orchestrator.finalize_bound_plan(
                    orchestration_path, state_path, output
                )
            expected_sha = finalized["boundPlanSha256"]
            self.assertIn("orchestrate_full_history_stage.py publish", finalized["nextExplicitCommand"])
            self.assertIn(f"--expected-bound-plan-sha256 {expected_sha}", finalized["nextExplicitCommand"])
            self.assertNotIn("bootstrap_full_history.py --apply-plan", finalized["nextExplicitCommand"])

            finalized_state = json.loads(state_path.read_text(encoding="utf-8"))
            report_path = root / "formal-apply-report.json"
            with (
                patch.object(orchestrator, "_load_runtime", return_value=(orchestration, finalized_state)),
                patch.object(
                    orchestrator,
                    "_canonical_formal_apply_report_path",
                    return_value=report_path,
                ),
                patch.object(orchestrator.bootstrap, "apply_plan") as apply,
            ):
                with self.assertRaisesRegex(orchestrator.OrchestrationError, "does not authorize"):
                    orchestrator.publish_bound_plan(
                        orchestration_path,
                        state_path,
                        output,
                        "0" * 64,
                        report_path,
                    )
                apply.assert_not_called()

            def fake_apply(
                plan: Path,
                report: Path,
                *,
                expected_plan_sha256: str | None = None,
            ) -> dict:
                # Exercise the publisher-installed exact-byte reader.
                self.assertEqual(expected_plan_sha256, expected_sha)
                loaded = orchestrator.bootstrap.read_json(plan)
                self.assertEqual(loaded["actions"][0]["baseSymbol"], "TEST")
                payload = {
                    "schemaVersion": orchestrator.bootstrap.APPLY_REPORT_SCHEMA,
                    "status": "complete",
                    "planSha256": expected_sha,
                    "appliedFrames": 1,
                    "publishCommit": {
                        "schemaVersion": orchestrator.bootstrap.APPLY_PUBLISH_RECEIPT_SCHEMA,
                        "status": "committed",
                        "plan": {"sha256": expected_sha},
                    },
                }
                write_json(report, payload)
                return payload

            with (
                patch.object(orchestrator, "_load_runtime", return_value=(orchestration, finalized_state)),
                patch.object(
                    orchestrator,
                    "_canonical_formal_apply_report_path",
                    return_value=report_path,
                ),
                patch.object(orchestrator.bootstrap, "apply_plan", side_effect=fake_apply) as apply,
            ):
                published = orchestrator.publish_bound_plan(
                    orchestration_path,
                    state_path,
                    output,
                    expected_sha,
                    report_path,
                )
            self.assertEqual(published["status"], "complete")
            self.assertEqual(apply.call_count, 1)

    def test_runtime_allows_formal_index_drift_only_for_exact_publish_adoption(self) -> None:
        staging_parent = ROOT / "validation" / "staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=staging_parent) as temporary:
            root = Path(temporary).resolve()
            orchestration_path = root / orchestrator.ORCHESTRATION_NAME
            state_path = root / orchestrator.STATE_NAME
            stage_index = root / "public" / "data" / "history" / "index.json"
            formal_index = root / "formal-index.json"
            bootstrap_plan = root / "bootstrap-plan.json"
            lock_path = root / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME
            stage_index.parent.mkdir(parents=True)
            write_json(stage_index, {})
            write_json(formal_index, {"drifted": True})
            write_json(bootstrap_plan, {})
            lock_path.write_bytes(b"\0")
            bundle_sha = "a" * 64
            orchestration = {
                "schemaVersion": orchestrator.ORCHESTRATION_SCHEMA,
                "toolchain": {},
                "staging": {
                    "root": str(root),
                    "indexPath": str(stage_index.resolve()),
                },
                "formalHistory": {
                    "indexPath": str(formal_index.resolve()),
                    "indexSha256": hashlib.sha256(b"original").hexdigest(),
                },
                "bootstrapPlan": {
                    "path": str(bootstrap_plan.resolve()),
                    "sha256": "b" * 64,
                },
            }
            write_json(orchestration_path, orchestration)
            state = {
                "schemaVersion": orchestrator.STATE_SCHEMA,
                "phase": "bound-plan-ready",
                "orchestrationSha256": orchestrator.sha256_file(orchestration_path),
                "toolchainBundleSha256": bundle_sha,
                "orchestrationPath": str(orchestration_path.resolve()),
                "lastStageIndexSha256": orchestrator.sha256_file(stage_index),
                "pendingStageIndexSha256": None,
                "pendingStageIndexPhase": None,
            }
            write_json(state_path, state)
            with (
                patch.object(
                    orchestrator,
                    "verify_toolchain_binding",
                    return_value=bundle_sha,
                ),
                patch.object(orchestrator, "_validate_stage_index_contract"),
                patch.object(orchestrator, "validate_bootstrap_plan"),
                patch.object(
                    orchestrator,
                    "_recover_state_index_commit",
                    side_effect=lambda _path, current, _index: current,
                ),
                orchestrator._api_execution_mutex(lock_path, create=False) as capability,
            ):
                with self.assertRaisesRegex(
                    orchestrator.OrchestrationError,
                    "formal index drifted",
                ):
                    orchestrator._load_runtime(
                        orchestration_path,
                        state_path,
                        api_mutex_capability=capability,
                    )
                loaded_orchestration, loaded_state = orchestrator._load_runtime(
                    orchestration_path,
                    state_path,
                    allow_formal_publish_adoption=True,
                    api_mutex_capability=capability,
                )
            self.assertEqual(loaded_orchestration, orchestration)
            self.assertEqual(loaded_state["phase"], "bound-plan-ready")

    def test_publish_rerun_adopts_commit_after_state_write_hard_kill(self) -> None:
        staging_parent = ROOT / "validation" / "staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=staging_parent) as temporary:
            root = Path(temporary).resolve()
            orchestration_path = root / orchestrator.ORCHESTRATION_NAME
            state_path = root / orchestrator.STATE_NAME
            bound_plan_path = root / orchestrator.BOUND_PLAN_NAME
            report_path = root / "formal-apply-report.json"
            (root / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"\0")
            write_json(bound_plan_path, {"schemaVersion": "fixture"})
            expected_sha = orchestrator.sha256_file(bound_plan_path)
            orchestration = {
                "blockedActions": [],
                "readyBases": ["TEST"],
                "staging": {"root": str(root)},
            }
            original_state = {
                "phase": "bound-plan-ready",
                "boundPlanPath": str(bound_plan_path.resolve()),
                "boundPlanSha256": expected_sha,
            }
            write_json(state_path, original_state)
            load_flags: list[bool] = []

            def fake_load(*_args: object, **kwargs: object) -> tuple[dict, dict]:
                load_flags.append(bool(kwargs.get("allow_formal_publish_adoption")))
                return copy.deepcopy(orchestration), copy.deepcopy(original_state)

            apply_calls = 0

            def fake_apply(
                plan: Path,
                report: Path,
                *,
                expected_plan_sha256: str | None = None,
            ) -> dict:
                nonlocal apply_calls
                apply_calls += 1
                self.assertEqual(plan, bound_plan_path.resolve())
                self.assertEqual(expected_plan_sha256, expected_sha)
                if report.is_file():
                    return json.loads(report.read_text(encoding="utf-8"))
                payload = {
                    "schemaVersion": orchestrator.bootstrap.APPLY_REPORT_SCHEMA,
                    "status": "complete",
                    "planSha256": expected_sha,
                    "appliedFrames": 1,
                    "publishCommit": {
                        "schemaVersion": orchestrator.bootstrap.APPLY_PUBLISH_RECEIPT_SCHEMA,
                        "status": "committed",
                        "plan": {"sha256": expected_sha},
                    },
                }
                write_json(report, payload)
                return payload

            real_write = orchestrator.write_json_atomic
            killed = False

            def crash_once(path: Path, value: object) -> None:
                nonlocal killed
                if (
                    Path(path) == state_path
                    and isinstance(value, dict)
                    and value.get("phase") == "formal-published"
                    and not killed
                ):
                    killed = True
                    raise SystemExit("simulated hard kill after formal commit")
                real_write(path, value)

            common_patches = (
                patch.object(orchestrator, "_load_runtime", side_effect=fake_load),
                patch.object(orchestrator, "_validate_bound_plan_for_publish"),
                patch.object(
                    orchestrator,
                    "_canonical_formal_apply_report_path",
                    return_value=report_path,
                ),
                patch.object(orchestrator.bootstrap, "apply_plan", side_effect=fake_apply),
            )
            with common_patches[0], common_patches[1], common_patches[2], common_patches[3]:
                with patch.object(orchestrator, "write_json_atomic", side_effect=crash_once):
                    with self.assertRaisesRegex(SystemExit, "simulated hard kill"):
                        orchestrator.publish_bound_plan(
                            orchestration_path,
                            state_path,
                            bound_plan_path,
                            expected_sha,
                            report_path,
                        )
                self.assertEqual(
                    json.loads(state_path.read_text(encoding="utf-8")),
                    original_state,
                )
                adopted = orchestrator.publish_bound_plan(
                    orchestration_path,
                    state_path,
                    bound_plan_path,
                    expected_sha,
                    report_path,
                )
            self.assertEqual(adopted["status"], "complete")
            self.assertEqual(apply_calls, 2)
            self.assertEqual(load_flags, [True, True])
            self.assertEqual(
                json.loads(state_path.read_text(encoding="utf-8"))["phase"],
                "formal-published",
            )


class CacheLockTests(unittest.TestCase):
    def test_exact_documented_unavailable_sidecar_is_sha_locked(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            orchestration, job, path = documented_unavailable_orchestration(root)
            path.parent.mkdir(parents=True, exist_ok=True)
            write_json(
                binance.unavailable_sidecar_path(path),
                binance.unavailable_sidecar(job["url"], "official checksum 404"),
            )
            lock = orchestrator.build_cache_lock(
                orchestration,
                "7" * 64,
                binance_cache_root=root,
                okx_cache_root=root / "okx",
                manifest_root=root / "manifests",
            )
            self.assertEqual(lock["archivePackageCount"], 1)
            self.assertEqual(lock["packages"][0]["status"], "documented-unavailable")
            self.assertEqual(lock["packages"][0]["documentedGapId"], "test-cvc-gap")
            self.assertEqual(lock["packages"][0]["validatedRows"], 0)

    def test_recovered_positive_package_conflicting_with_negative_contract_is_fatal(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            orchestration, job, path = documented_unavailable_orchestration(root)
            payload = binance_zip("CVCUSDT", "2023-01", [1_672_531_200_000])
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
            write_json(
                path.with_name(f"{path.name}.sha256.json"),
                binance.checksum_sidecar(job["url"], hashlib.sha256(payload).hexdigest()),
            )
            write_json(
                binance.unavailable_sidecar_path(path),
                binance.unavailable_sidecar(job["url"], "stale official 404"),
            )
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "conflicting positive"):
                orchestrator.build_cache_lock(
                    orchestration,
                    "6" * 64,
                    binance_cache_root=root,
                    okx_cache_root=root / "okx",
                    manifest_root=root / "manifests",
                )
            binance.unavailable_sidecar_path(path).unlink()
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "positive package conflicts"):
                orchestrator.build_cache_lock(
                    orchestration,
                    "6" * 64,
                    binance_cache_root=root,
                    okx_cache_root=root / "okx",
                    manifest_root=root / "manifests",
                )

    def test_current_daily_package_is_strictly_parsed_and_sha_locked(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            orchestration, path = daily_cache_orchestration(root)
            lock = orchestrator.build_cache_lock(
                orchestration,
                "9" * 64,
                binance_cache_root=root,
                okx_cache_root=root / "okx",
                manifest_root=root / "manifests",
            )
            self.assertEqual(lock["archivePackageCount"], 1)
            self.assertEqual(lock["packages"][0]["date"], "2026-08-12")
            self.assertEqual(lock["packages"][0]["validatedRows"], 2)
            self.assertEqual(
                {item["path"] for item in lock["artifacts"]},
                {
                    str(path.resolve()),
                    str(path.with_name(f"{path.name}.sha256.json").resolve()),
                },
            )

    def test_current_daily_package_rejects_a_row_outside_its_date(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            start, _ = orchestrator._daily_bounds_ms("2026-08-12")
            orchestration, _ = daily_cache_orchestration(
                root, timestamps_ms=[start - 60_000, start]
            )
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "escapes"):
                orchestrator.build_cache_lock(
                    orchestration,
                    "8" * 64,
                    binance_cache_root=root,
                    okx_cache_root=root / "okx",
                    manifest_root=root / "manifests",
                )

    def test_okx_spot_manifest_and_zip_are_strictly_sha_locked(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache, manifests = root / "okx", root / "manifests"
            request, package, package_path, manifest_path = spot_fixture(cache, manifests)
            orchestration = minimal_cache_orchestration(request, package)
            lock = orchestrator.build_cache_lock(
                orchestration,
                "a" * 64,
                binance_cache_root=root / "binance",
                okx_cache_root=cache,
                manifest_root=manifests,
            )
            self.assertEqual(lock["status"], "complete")
            self.assertEqual(lock["archivePackageCount"], 1)
            self.assertEqual(lock["packages"][0]["source"], "okx_spot")
            self.assertEqual(lock["packages"][0]["validatedRows"], 3)
            artifact_paths = {item["path"] for item in lock["artifacts"]}
            self.assertEqual(artifact_paths, {
                str(package_path.resolve()), str(manifest_path.resolve())
            })

    def test_missing_okx_package_fails_without_partial_success(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache, manifests = root / "okx", root / "manifests"
            request, package, package_path, _ = spot_fixture(cache, manifests)
            package_path.unlink()
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "missing"):
                orchestrator.build_cache_lock(
                    minimal_cache_orchestration(request, package),
                    "b" * 64,
                    binance_cache_root=root / "binance",
                    okx_cache_root=cache,
                    manifest_root=manifests,
                )

    def test_tampered_artifact_breaks_completed_lock(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache, manifests = root / "okx", root / "manifests"
            request, package, package_path, _ = spot_fixture(cache, manifests)
            orchestration = minimal_cache_orchestration(request, package)
            lock = orchestrator.build_cache_lock(
                orchestration,
                "c" * 64,
                binance_cache_root=root / "binance",
                okx_cache_root=cache,
                manifest_root=manifests,
            )
            lock_path = root / "lock.json"
            write_json(lock_path, lock)
            package_path.write_bytes(package_path.read_bytes() + b"tamper")
            with self.assertRaisesRegex(orchestrator.OrchestrationError, "drifted"):
                orchestrator.verify_cache_lock(lock_path, orchestration, "c" * 64)

    def test_lock_policy_and_evidence_sha_drift_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache, manifests = root / "okx", root / "manifests"
            request, package, _, _ = spot_fixture(cache, manifests)
            orchestration = minimal_cache_orchestration(request, package)
            orchestration["cacheRoots"]["okx"] = str(cache.resolve())
            original = orchestrator.build_cache_lock(
                orchestration,
                "d" * 64,
                binance_cache_root=root / "binance",
                okx_cache_root=cache,
                manifest_root=manifests,
            )
            for field in (
                "okxExactDuplicatePolicySha256",
                "okxExactDuplicateEvidenceReportSha256",
                "okxExactDuplicateEvidenceBundleSha256",
            ):
                lock = copy.deepcopy(original)
                lock[field] = "0" * 64
                lock_path = root / f"{field}.json"
                write_json(lock_path, lock)
                with self.subTest(field=field), self.assertRaisesRegex(
                    orchestrator.OrchestrationError, "policy/evidence drifted"
                ):
                    orchestrator.verify_cache_lock(lock_path, orchestration, "d" * 64)

    def test_lock_replay_rejects_every_dropped_parser_audit_field(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache, manifests = root / "okx", root / "manifests"
            request, package, _, _ = spot_fixture(cache, manifests)
            orchestration = minimal_cache_orchestration(request, package)
            orchestration["cacheRoots"]["okx"] = str(cache.resolve())
            original = orchestrator.build_cache_lock(
                orchestration,
                "e" * 64,
                binance_cache_root=root / "binance",
                okx_cache_root=cache,
                manifest_root=manifests,
            )
            for field in okx.OKX_AUDIT_STAT_KEYS:
                lock = copy.deepcopy(original)
                lock["packages"][0].pop(field)
                lock_path = root / f"missing-{field}.json"
                write_json(lock_path, lock)
                with self.subTest(field=field), self.assertRaisesRegex(
                    orchestrator.OrchestrationError, "parser audit drifted"
                ):
                    orchestrator.verify_cache_lock(lock_path, orchestration, "e" * 64)

    def test_binance_month_requires_positive_checksum_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, symbol, month = "binance", "BTCUSDT", "2024-03"
            month_start = 1_709_251_200_000
            payload = binance_zip(symbol, month, [month_start, month_start + 60_000])
            path = root / source / symbol / "1m" / f"{month}.zip"
            path.parent.mkdir(parents=True)
            path.write_bytes(payload)
            url = binance.archive_url(source, symbol, "1m", month)
            write_json(
                path.with_name(f"{path.name}.sha256.json"),
                binance.checksum_sidecar(url, hashlib.sha256(payload).hexdigest()),
            )
            orchestration = {
                "schemaVersion": orchestrator.ORCHESTRATION_SCHEMA,
                "archiveJobs": [{
                    "baseSymbol": "BTC",
                    "source": source,
                    "marketSymbol": symbol,
                    "month": month,
                    "priceFactor": 1.0,
                    "clipRanges": [{"start": month_start, "end": month_start + 120_000}],
                    "url": url,
                    "cacheRelativePath": f"{source}/{symbol}/1m/{month}.zip",
                    "checksumRelativePath": f"{source}/{symbol}/1m/{month}.zip.sha256.json",
                }],
                "okxManifestRequests": [],
            }
            lock = orchestrator.build_cache_lock(
                orchestration,
                "d" * 64,
                binance_cache_root=root,
                okx_cache_root=root / "okx",
                manifest_root=root / "manifests",
            )
            self.assertEqual(lock["packages"][0]["validatedRows"], 2)
            path.with_name(f"{path.name}.sha256.json").unlink()
            with self.assertRaises(orchestrator.OrchestrationError):
                orchestrator.build_cache_lock(
                    orchestration,
                    "d" * 64,
                    binance_cache_root=root,
                    okx_cache_root=root / "okx",
                    manifest_root=root / "manifests",
                )


class ApplyAuditIntegrityTests(unittest.TestCase):
    @staticmethod
    def contract() -> tuple[list[dict], dict, dict]:
        audit = {
            "validatedPhysicalRows": 3,
            "validatedUniqueMinutes": 3,
            "timestampMultiplicityHistogram": {"1": 3},
            "exactDuplicateRows": 0,
            "exactReviewedConflictGroups": 0,
            "exactReviewedConflictRowsCollapsed": 0,
            "exactReviewedExceptionApplied": False,
            "legacyMissingAuxVolumeRows": 0,
            "legacySpotMissingQuoteVolumeRows": 0,
            "exactReviewedPolicySha256": (
                orchestrator.bootstrap.okx_exact_policy.policy_sha256()
            ),
            "exactReviewedEvidenceReportSha256": (
                orchestrator.bootstrap.okx_exact_policy.evidence_sha256()
            ),
            "exactReviewedEvidenceBundleSha256": (
                orchestrator.bootstrap.okx_exact_policy.evidence_bundle_sha256()
            ),
        }
        package_audit = {
            "source": "okx_spot",
            "marketSymbol": "CSPR-USDT",
            "month": "2024-03",
            **audit,
        }
        totals = orchestrator.combined.okx_audit_aggregates([package_audit])
        reports = [{
            "base": "CSPR",
            "okxPackagesRequested": totals["okxPackageCount"],
            "validatedPhysicalRows": totals["validatedPhysicalRows"],
            "validatedUniqueMinutes": totals["validatedUniqueMinutes"],
            "timestampMultiplicityHistogram": totals[
                "timestampMultiplicityHistogram"
            ],
            "exactDuplicateRows": totals["exactDuplicateRows"],
            "exactReviewedConflictGroups": totals["exactReviewedConflictGroups"],
            "exactReviewedConflictRowsCollapsed": totals[
                "exactReviewedConflictRowsCollapsed"
            ],
            "exactReviewedExceptionPackages": totals[
                "exactReviewedExceptionPackages"
            ],
            "legacyMissingAuxVolumeRows": totals["legacyMissingAuxVolumeRows"],
            "legacySpotMissingQuoteVolumeRows": totals[
                "legacySpotMissingQuoteVolumeRows"
            ],
            "exactReviewedPolicySha256": audit["exactReviewedPolicySha256"],
            "exactReviewedEvidenceReportSha256": audit[
                "exactReviewedEvidenceReportSha256"
            ],
            "exactReviewedEvidenceBundleSha256": audit[
                "exactReviewedEvidenceBundleSha256"
            ],
            "okxPackageAudits": [copy.deepcopy(package_audit)],
        }]
        lock = {"packages": [copy.deepcopy(package_audit)]}
        metadata = {
            "version": 3,
            "packageCount": totals["okxPackageCount"],
            "validatedPhysicalRows": totals["validatedPhysicalRows"],
            "validatedUniqueMinutes": totals["validatedUniqueMinutes"],
            "timestampMultiplicityHistogram": totals[
                "timestampMultiplicityHistogram"
            ],
            "exactDuplicateRows": totals["exactDuplicateRows"],
            "exactReviewedPolicySha256": audit["exactReviewedPolicySha256"],
            "exactReviewedEvidenceReportSha256": audit[
                "exactReviewedEvidenceReportSha256"
            ],
            "exactReviewedEvidenceBundleSha256": audit[
                "exactReviewedEvidenceBundleSha256"
            ],
            "exactReviewedConflictGroups": totals["exactReviewedConflictGroups"],
            "exactReviewedConflictRowsCollapsed": totals[
                "exactReviewedConflictRowsCollapsed"
            ],
            "exactReviewedExceptionPackages": totals[
                "exactReviewedExceptionPackages"
            ],
            "legacyMissingAuxVolumeRows": totals["legacyMissingAuxVolumeRows"],
            "legacySpotMissingQuoteVolumeRows": totals[
                "legacySpotMissingQuoteVolumeRows"
            ],
            "packageAudits": [copy.deepcopy(package_audit)],
        }
        index = {
            "symbols": {
                "CSPR": {"timeframes": {"1m": {"okxArchiveBackfill": metadata}}}
            }
        }
        return reports, lock, index

    def test_apply_and_frame_exact_audit_contract_accepts_only_full_match(self) -> None:
        reports, lock, index = self.contract()
        with tempfile.TemporaryDirectory() as directory:
            index_path = Path(directory) / "index.json"
            write_json(index_path, index)
            orchestrator._verify_apply_okx_audits(reports, lock, index_path)

    def test_apply_report_dropped_stat_and_frame_metadata_drift_are_fatal(self) -> None:
        for mutation in (
            "dropped-stat",
            "frame-policy",
            "frame-package-audit",
            "coupled-aggregate-drift",
        ):
            reports, lock, index = self.contract()
            if mutation == "dropped-stat":
                reports[0]["okxPackageAudits"][0].pop("validatedPhysicalRows")
            elif mutation == "frame-policy":
                index["symbols"]["CSPR"]["timeframes"]["1m"][
                    "okxArchiveBackfill"
                ]["exactReviewedPolicySha256"] = "0" * 64
            else:
                if mutation == "frame-package-audit":
                    index["symbols"]["CSPR"]["timeframes"]["1m"][
                        "okxArchiveBackfill"
                    ]["packageAudits"][0]["validatedUniqueMinutes"] += 1
                else:
                    reports[0]["exactDuplicateRows"] += 1
                    index["symbols"]["CSPR"]["timeframes"]["1m"][
                        "okxArchiveBackfill"
                    ]["exactDuplicateRows"] += 1
            with tempfile.TemporaryDirectory() as directory:
                index_path = Path(directory) / "index.json"
                write_json(index_path, index)
                with self.subTest(mutation=mutation), self.assertRaisesRegex(
                    orchestrator.OrchestrationError,
                    "audit|aggregate|metadata drifted",
                ):
                    orchestrator._verify_apply_okx_audits(reports, lock, index_path)


class IsolatedArchiveApplyTests(unittest.TestCase):
    def test_current_daily_packages_merge_through_recoverable_checkpoint(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache_root = root / "cache/binance"
            orchestration, _ = daily_cache_orchestration(cache_root)
            orchestration.update({"readyBases": ["BTC"]})
            start, _ = orchestrator._daily_bounds_ms("2026-08-12")
            frame = {
                "file": "/data/history/BTC/1m.json",
                "count": 0,
                "requestedStart": orchestrator.bootstrap.iso_ms(start),
                "requestedEnd": orchestrator.bootstrap.iso_ms(start + 60_000),
            }
            history_path = root / "public/data/history/BTC/1m.json"
            write_json(history_path, [])
            index_path = root / "public/data/history/index.json"
            write_json(index_path, {
                "symbols": {"BTC": {"timeframes": {"1m": frame}}},
            })
            report_path = root / orchestrator.ARCHIVE_REPORT_NAME
            journal_path = root / orchestrator.ARCHIVE_JOURNAL_NAME
            reports = [{
                "base": "BTC",
                "status": "complete",
                "candidateRows": 0,
                "addedRows": 0,
                "mergedRows": 0,
                "unavailablePackages": 0,
                "missingPackages": 0,
                "errors": [],
            }]
            summary, updated_reports = orchestrator._apply_current_daily_archives(
                orchestration,
                reports,
                stage_root=root,
                stage_index_path=index_path,
                report_path=report_path,
                journal_path=journal_path,
                binance_cache_root=cache_root,
            )
            self.assertEqual(summary["failedFrames"], 0)
            self.assertEqual(updated_reports[0]["currentDailyArchivesRequested"], 1)
            self.assertEqual(len(json.loads(history_path.read_text(encoding="utf-8"))), 2)
            index = json.loads(index_path.read_text(encoding="utf-8"))
            self.assertEqual(index["symbols"]["BTC"]["timeframes"]["1m"]["count"], 2)
            self.assertFalse(journal_path.exists())

    def test_okx_spot_archive_merges_only_into_stage_and_preserves_formal_sentinel(self) -> None:
        staging_parent = ROOT / "validation/staging"
        staging_parent.mkdir(parents=True, exist_ok=True)
        with (
            tempfile.TemporaryDirectory(prefix="orchestrator-stage-", dir=staging_parent) as stage_directory,
            tempfile.TemporaryDirectory(prefix="orchestrator-formal-", dir=ROOT / "validation") as formal_directory,
        ):
            stage_root = Path(stage_directory)
            formal_index = Path(formal_directory) / "index.json"
            snapshot_at = "2026-08-12T12:40:04+00:00"
            write_json(formal_index, {
                "sentinel": "formal-history-must-not-change",
                "historySnapshotAt": snapshot_at,
                "symbols": {},
            })
            formal_sha = orchestrator.sha256_file(formal_index)
            trades_path = Path(formal_directory) / "trades.json"
            write_json(trades_path, {"trades": []})
            cache, manifests = stage_root / "cache/okx", stage_root / "cache/manifests"
            request, package, _, _ = spot_fixture(cache, manifests)
            month_start, _ = okx.archive_month_bounds_ms(package.month)

            history_path = stage_root / "public/data/history/CSPR/1m.json"
            write_json(history_path, [])
            frame = {
                "file": "/data/history/CSPR/1m.json",
                "source": "okx_spot",
                "marketSymbol": package.market_symbol,
                "priceFactor": 1.0,
                "count": 0,
                "requestedStart": orchestrator.bootstrap.iso_ms(month_start),
                "requestedEnd": orchestrator.bootstrap.iso_ms(month_start + 2 * 60_000),
                "sourceSegments": [{
                    "source": "okx_spot",
                    "marketSymbol": package.market_symbol,
                    "priceFactor": 1.0,
                    "start": orchestrator.bootstrap.iso_ms(month_start),
                    "end": orchestrator.bootstrap.iso_ms(month_start + 3 * 60_000),
                }],
            }
            stage_index_path = stage_root / "public/data/history/index.json"
            write_json(stage_index_path, {
                "historySnapshotAt": "2026-08-12T12:40:04+00:00",
                "symbols": {
                    "CSPR": {"timeframes": {"1m": frame}},
                },
            })
            plan_path = stage_root / "bootstrap-plan-sentinel.json"
            plan_payload = {
                "schemaVersion": orchestrator.bootstrap.PLAN_SCHEMA,
                "inputs": {
                    "tradesPath": str(trades_path.relative_to(ROOT)).replace("\\", "/"),
                    "tradesSha256": orchestrator.sha256_file(trades_path),
                    "indexPath": str(formal_index.relative_to(ROOT)).replace("\\", "/"),
                    "indexSha256": formal_sha,
                    "historySnapshotAt": snapshot_at,
                    "historySnapshotEndpoint": "2026-08-12T12:39:00+00:00",
                    "okxExactDuplicateEvidence": {
                        "status": "available",
                        "path": "validation/reports/okx_legacy_duplicate_evidence.json",
                        "sha256": orchestrator.sha256_file(
                            ROOT / "validation/reports/okx_legacy_duplicate_evidence.json"
                        ),
                        "bundleSha256": (
                            orchestrator.bootstrap.okx_exact_policy.evidence_bundle_sha256()
                        ),
                        "schemaVersion": orchestrator.bootstrap.okx_exact_policy.EVIDENCE_SCHEMA,
                        "policySha256": orchestrator.bootstrap.okx_exact_policy.policy_sha256(),
                        "scope": "three-exact-reviewed-okx-spot-2021-05-packages-with-rest-replay",
                    },
                },
                "policies": {
                    "archiveFirst": True,
                    "largeApiPaginationForbidden": True,
                    "snapshotFrozen": True,
                    "documentedSourceGapPolicy": orchestrator.bootstrap.DOCUMENTED_SOURCE_GAP_POLICY,
                    "okxSpotLegacyAuxVolumePolicy": (
                        orchestrator.bootstrap.OKX_SPOT_LEGACY_AUX_VOLUME_POLICY
                    ),
                },
                "actions": [{
                    "baseSymbol": "CSPR",
                    "kind": "create_1m",
                    "status": "ready",
                    "frameTemplate": frame,
                    "estimatedRetrieval": {"unresolvedSegmentCount": 0},
                }],
            }
            write_json(plan_path, plan_payload)
            archive_job = minimal_cache_orchestration(request, package)["archiveJobs"][0]
            orchestration = {
                "schemaVersion": orchestrator.ORCHESTRATION_SCHEMA,
                "toolchain": orchestrator.build_toolchain_binding(),
                "bootstrapPlan": {
                    "path": str(plan_path.resolve()),
                    "sha256": orchestrator.sha256_file(plan_path),
                },
                "formalHistory": {
                    "indexPath": str(formal_index.resolve()),
                    "indexSha256": formal_sha,
                },
                "staging": {
                    "root": str(stage_root.resolve()),
                    "indexPath": str(stage_index_path.resolve()),
                },
                "cacheRoots": {
                    "binance": str((stage_root / "cache/binance").resolve()),
                    "okx": str(cache.resolve()),
                    "okxManifests": str(manifests.resolve()),
                },
                "frozenInputs": {
                    **plan_payload["inputs"],
                    "historySnapshotEndpoint": "2026-08-12T12:39:00+00:00",
                },
                "readyBases": ["CSPR"],
                "archiveJobs": [archive_job],
                "okxManifestRequests": [request],
                "boundedApiRepairs": [],
                "policies": {
                    "okxExactDuplicatePolicySha256": (
                        orchestrator.bootstrap.okx_exact_policy.policy_sha256()
                    ),
                    "okxExactDuplicateEvidenceSha256": (
                        orchestrator.bootstrap.okx_exact_policy.evidence_sha256()
                    ),
                    "okxExactDuplicateEvidenceBundleSha256": (
                        orchestrator.bootstrap.okx_exact_policy.evidence_bundle_sha256()
                    ),
                },
            }
            orchestration_path = stage_root / orchestrator.ORCHESTRATION_NAME
            write_json(orchestration_path, orchestration)
            state_path = stage_root / orchestrator.STATE_NAME
            state = orchestrator._initial_state(orchestration_path, orchestration)
            write_json(state_path, state)
            lock = orchestrator.build_cache_lock(
                orchestration,
                orchestrator.sha256_file(orchestration_path),
                binance_cache_root=Path(orchestration["cacheRoots"]["binance"]),
                okx_cache_root=cache,
                manifest_root=manifests,
            )
            lock_path = stage_root / orchestrator.CACHE_LOCK_NAME
            write_json(lock_path, lock)
            state = json.loads(state_path.read_text(encoding="utf-8"))
            state.update({
                "phase": "cache-locked",
                "cacheLockPath": str(lock_path.resolve()),
                "cacheLockSha256": orchestrator.sha256_file(lock_path),
            })
            write_json(state_path, state)
            (stage_root / orchestrator.API_REPAIR_EXECUTION_LOCK_NAME).write_bytes(b"\0")

            result = orchestrator.apply_archives(
                orchestration_path, state_path, lock_path
            )
            self.assertEqual(result["status"], "complete")
            self.assertEqual(orchestrator.sha256_file(formal_index), formal_sha)
            rows = json.loads(history_path.read_text(encoding="utf-8"))
            self.assertEqual(len(rows), 3)
            self.assertEqual(rows[0]["time"], month_start // 1000)
            final_state = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(final_state["phase"], "archives-applied")
            report_path = stage_root / orchestrator.ARCHIVE_REPORT_NAME
            report_sha = orchestrator.sha256_file(report_path)
            self.assertEqual(result["reportSha256"], report_sha)
            self.assertEqual(final_state["archiveReportSha256"], report_sha)
            self.assertEqual(final_state["archiveReportPath"], str(report_path.resolve()))
            self.assertEqual(
                json.loads(report_path.read_text(encoding="utf-8"))["status"],
                "complete",
            )


if __name__ == "__main__":
    unittest.main()
