from __future__ import annotations

import json
import hashlib
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import final_delivery_pipeline as pipeline  # noqa: E402
import validate_published_assessed_dataset as publication  # noqa: E402


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


class FinalDeliveryPipelineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.authorizations: dict[Path, object] = {}

        def authorize(_report_path: Path, *, root: Path, **_kwargs: object) -> object:
            return self.authorizations[root.resolve()]

        self.authorization_patch = mock.patch.object(
            pipeline.formal_bound_plan,
            "authorize_from_report",
            side_effect=authorize,
        )
        self.authorization_patch.start()

    def tearDown(self) -> None:
        self.authorization_patch.stop()

    def fixture(self, root: Path) -> tuple[Path, Path]:
        candidate = {
            "version": "trades-all-v1",
            "tradeCount": 0,
            "curated5PctCount": 0,
            "datasetManifest": {"assessment": {"schemaVersion": "full-trade-assessment-v1"}},
            "trades": [],
        }
        write_json(root / pipeline.PATHS["sourceTrades"], candidate)
        for relative, value in (
            (pipeline.PATHS["sourceTradesManifest"], {}),
            (pipeline.PATHS["curatedTrades"], {}),
            (pipeline.PATHS["curatedFinancials"], {}),
        ):
            write_json(root / relative, value)
        timeframes = ("1m", "5m", "15m", "1h", "4h", "1d")
        symbols = {}
        for position in range(pipeline.EXPECTED_FULL_SYMBOL_COUNT):
            base = f"S{position:03d}"
            frames = {}
            for timeframe in timeframes:
                relative = f"data/history/{base}/{timeframe}.json"
                frames[timeframe] = {"file": f"/{relative}", "count": 1}
                write_json(root / "public" / relative, [{"time": 1}])
            symbols[base] = {"timeframes": frames}
        evidence_relative = "validation/market_cache/http/evidence.json"
        write_json(root / evidence_relative, {"ok": True})
        index = {
            "version": "history-v1",
            "generatedAt": "2026-01-01T00:00:00+00:00",
            "historySnapshotAt": "2026-01-01T00:00:00+00:00",
            "symbolCount": pipeline.EXPECTED_FULL_SYMBOL_COUNT,
            "frameCount": pipeline.EXPECTED_FULL_FRAME_COUNT,
            "timeframeCounts": dict(pipeline.EXPECTED_TIMEFRAME_COUNTS),
            "timeframes": list(timeframes),
            "symbols": symbols,
        }
        plan = {"cachePath": evidence_relative}
        write_json(root / pipeline.PATHS["historyIndex"], index)
        stage = root / "validation" / "staging" / "fixture-stage"
        bound_plan = stage / "bound-bootstrap-plan.json"
        apply_report = root / "validation" / "reports" / "full_history_bootstrap_apply.json"
        orchestration = stage / "orchestration-plan.json"
        state = stage / "orchestration-state.json"
        discovery = root / "validation" / "reports" / "full_history_bootstrap_plan.json"
        authorization_report = root / pipeline.PATHS["bootstrapAuthorization"]
        derivation_report = root / pipeline.PATHS["derivationLineage"]
        write_json(bound_plan, plan)
        write_json(apply_report, {"status": "complete"})
        write_json(orchestration, {"status": "complete"})
        write_json(state, {"phase": "formal-published"})
        write_json(discovery, plan)
        write_json(
            authorization_report,
            {
                "schemaVersion": "post-publish-history-canonicalization-v1",
                "status": "passed",
                "published": True,
                "terminalBaseCount": 2,
                "terminalBases": ["ANT", "TON"],
                "formalIndex": {
                    "inputCounts": {
                        "symbolCount": pipeline.EXPECTED_FULL_SYMBOL_COUNT,
                        "frameCount": pipeline.EXPECTED_POST_PUBLISH_FRAME_COUNT,
                        "timeframeCounts": pipeline.EXPECTED_POST_PUBLISH_TIMEFRAME_COUNTS,
                    },
                    "outputCounts": {
                        "symbolCount": pipeline.EXPECTED_FULL_SYMBOL_COUNT,
                        "frameCount": pipeline.EXPECTED_POST_PUBLISH_FRAME_COUNT,
                        "timeframeCounts": pipeline.EXPECTED_POST_PUBLISH_TIMEFRAME_COUNTS,
                    },
                },
            },
        )
        write_json(
            derivation_report,
            {
                "schemaVersion": "history-derivation-lineage-v1",
                "status": "passed",
                "published": True,
            },
        )

        def file_sha(path: Path) -> str:
            return hashlib.sha256(path.read_bytes()).hexdigest()

        self.authorizations[root.resolve()] = SimpleNamespace(
            bound_plan_path=bound_plan.resolve(),
            bound_plan_sha256=file_sha(bound_plan),
            apply_report_path=apply_report.resolve(),
            apply_report_sha256=file_sha(apply_report),
            orchestration_path=orchestration.resolve(),
            orchestration_sha256=file_sha(orchestration),
            state_path=state.resolve(),
            state_sha256=file_sha(state),
            discovery_plan_path=discovery.resolve(),
            discovery_plan_sha256=file_sha(discovery),
            toolchain_bundle_sha256="d" * 64,
            canonical_index_output_sha256="c" * 64,
            derivation_report_path=derivation_report.resolve(),
            derivation_report_sha256=file_sha(derivation_report),
        )
        for relative in (
            "package.json",
            "pnpm-lock.yaml",
            "pnpm-workspace.yaml",
            "tsconfig.json",
            "vite.config.ts",
            "index.html",
            "src/app.ts",
        ):
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("fixture\n", encoding="utf-8")
        for relative in pipeline.STEP_SCRIPTS.values():
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("# fixture\n", encoding="utf-8")
        python = root / "tools" / "python.exe"
        pnpm = root / "tools" / "pnpm.cmd"
        python.parent.mkdir(parents=True, exist_ok=True)
        python.write_bytes(b"python-fixture")
        pnpm.write_bytes(b"pnpm-fixture")
        return python, pnpm

    def fake_runner(self, root: Path, calls: list[str], fail: str | None = None):
        def run(
            command: list[str] | tuple[str, ...],
            cwd: Path,
            environment: object,
        ) -> subprocess.CompletedProcess[str]:
            del cwd, environment
            script = Path(command[1]).name if len(command) > 1 and str(command[1]).endswith(".py") else None
            name = next(
                (
                    key
                    for key, relative in pipeline.STEP_SCRIPTS.items()
                    if Path(relative).name == script
                ),
                "frontend_test" if command[-1] == "test" else "frontend_build",
            )
            calls.append(name)
            if name == fail:
                return subprocess.CompletedProcess(command, 7, "", "fixture failure")
            stdout = "{}"
            if name == "post_publish_canonicalization":
                stdout = json.dumps({
                    "status": "passed",
                    "authorizationReplayed": True,
                    "formalIndex": {
                        "outputCounts": {
                            "symbolCount": pipeline.EXPECTED_FULL_SYMBOL_COUNT,
                            "frameCount": pipeline.EXPECTED_FULL_FRAME_COUNT,
                            "timeframeCounts": pipeline.EXPECTED_TIMEFRAME_COUNTS,
                        }
                    },
                    "terminalBaseCount": 2,
                    "terminalBases": ["ANT", "TON"],
                })
            elif name == "assessment":
                source = root / pipeline.PATHS["sourceTrades"]
                candidate = root / pipeline.PATHS["assessedTrades"]
                candidate.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, candidate)
                write_json(root / pipeline.PATHS["assessmentManifest"], {"status": "complete"})
                write_json(
                    root / pipeline.PATHS["assessmentReport"],
                    {"status": "passed", "published": True, "errorCount": 0},
                )
            elif name == "classification":
                write_json(root / pipeline.PATHS["classification"], {"status": "complete"})
                write_json(root / pipeline.PATHS["classificationReport"], {"status": "passed", "errorCount": 0})
            elif name == "history_surface":
                write_json(root / pipeline.PATHS["surfaceReport"], {"status": "passed", "errorCount": 0})
            elif name == "full_trade_events":
                event_count = pipeline.EXPECTED_FULL_TRADE_COUNT * len(pipeline.EXPECTED_TIMEFRAME_COUNTS) * 2
                write_json(root / pipeline.PATHS["eventsReport"], {
                    "status": "passed",
                    "errorCount": 0,
                    "tradeCount": pipeline.EXPECTED_FULL_TRADE_COUNT,
                    "expectedEventCount": event_count,
                    "assessedEventCount": event_count,
                    "acceptedEventCount": event_count,
                    "rejectedEventCount": 0,
                })
            elif name == "curated_target4":
                write_json(root / pipeline.PATHS["target4Report"], {
                    "status": "passed",
                    "tradeCount": 150,
                    "historySymbolCount": 62,
                    "expandedHistorySymbolCount": pipeline.EXPECTED_FULL_SYMBOL_COUNT,
                    "history": {
                        timeframe: {"symbolCount": 62}
                        for timeframe in pipeline.EXPECTED_TIMEFRAME_COUNTS
                    },
                })
            elif name == "history_v2_build":
                write_json(root / pipeline.PATHS["historyV2Index"], {"version": "history-v2"})
                stdout = json.dumps({
                    "status": "ok",
                    "partial": False,
                    "symbols": pipeline.EXPECTED_FULL_SYMBOL_COUNT,
                    "sourceFrames": pipeline.EXPECTED_FULL_FRAME_COUNT,
                    "outputFrames": pipeline.EXPECTED_FULL_FRAME_COUNT,
                })
            elif name == "history_v2_validate":
                stdout = json.dumps({
                    "status": "ok",
                    "errorCount": 0,
                    "index": pipeline.PATHS["historyV2Index"],
                    "expectedSymbols": pipeline.EXPECTED_FULL_SYMBOL_COUNT,
                    "expectedFrames": pipeline.EXPECTED_FULL_FRAME_COUNT,
                    "indexedFrames": pipeline.EXPECTED_FULL_FRAME_COUNT,
                })
            elif name == "history_v2_prune":
                stdout = json.dumps({
                    "applied": True,
                    "includeLegacy": True,
                    "deferredNewerThanIndex": [],
                    "deferredLegacyNewerThanIndex": [],
                })
            elif name == "publish_assessed_dataset":
                shutil.copyfile(
                    root / pipeline.PATHS["assessedTrades"],
                    root / pipeline.PATHS["publishedAssessedTrades"],
                )
                write_json(
                    root / pipeline.PATHS["publishAssessmentReport"],
                    {"status": "passed", "published": True, "errorCount": 0},
                )
            elif name == "validate_published_assessed_dataset":
                write_json(root / pipeline.PATHS["publishedAssessmentReport"], {"status": "passed", "errorCount": 0})
            elif name == "frontend_build":
                (root / "dist" / "assets").mkdir(parents=True, exist_ok=True)
                (root / pipeline.PATHS["distIndex"]).write_text("<html></html>\n", encoding="utf-8")
                (root / pipeline.PATHS["distHistoryIndex"]).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(root / pipeline.PATHS["historyV2Index"], root / pipeline.PATHS["distHistoryIndex"])
                shutil.copyfile(
                    root / pipeline.PATHS["publishedAssessedTrades"],
                    root / "dist" / "assets" / "trades-all.assessed-abcdef.json",
                )
            elif name == "dist_history_validate":
                write_json(root / pipeline.PATHS["distHistoryReport"], {"status": "ok", "errorCount": 0})
            elif name == "dist_trade_asset_validate":
                write_json(root / pipeline.PATHS["distTradeReport"], {"status": "passed", "errorCount": 0})
            return subprocess.CompletedProcess(command, 0, stdout, "")

        return run

    def test_dry_run_freezes_inputs_and_prints_exact_order_without_writes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            python, pnpm = self.fixture(root)
            log = root / "validation" / "reports" / "pipeline.json"
            code, result = pipeline.run_pipeline(
                root=root,
                log_path=log,
                python_executable=python,
                pnpm_executable=pnpm,
                dry_run=True,
            )
            self.assertEqual(code, 0)
            self.assertEqual(result["status"], "dry-run")
            self.assertFalse(log.exists())
            self.assertEqual([step["name"] for step in result["steps"]], list(pipeline.STEP_NAMES))
            self.assertEqual(len(result["unresolvedRuntimeBindings"]), 3)
            self.assertEqual(result["unresolvedRuntimeBindings"][0]["value"], "<sha256:assessment.output>")
            commands = "\n".join(step["commandLine"] for step in result["steps"])
            self.assertNotIn("set_post_trade_tail.py", commands)
            self.assertNotIn("--allow-network", commands)
            self.assertIn("--source", result["steps"][-1]["commandTemplate"])
            self.assertIn(str((root / pipeline.PATHS["publishedAssessedTrades"]).resolve()), result["steps"][-1]["commandTemplate"])
            prune = next(step for step in result["steps"] if step["name"] == "history_v2_prune")
            self.assertIn("--apply", prune["commandTemplate"])
            self.assertIn("--include-legacy", prune["commandTemplate"])

    def test_real_run_requires_prune_acknowledgement_before_log_creation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            python, pnpm = self.fixture(root)
            log = root / "validation" / "reports" / "pipeline.json"
            with self.assertRaisesRegex(pipeline.PipelineError, "--apply-prune"):
                pipeline.run_pipeline(
                    root=root,
                    log_path=log,
                    python_executable=python,
                    pnpm_executable=pnpm,
                )
            self.assertFalse(log.exists())

    def test_exit_gate_stops_and_resume_skips_sha_bound_passed_steps(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            python, pnpm = self.fixture(root)
            log = root / "validation" / "reports" / "pipeline.json"
            calls: list[str] = []
            code, failed = pipeline.run_pipeline(
                root=root,
                log_path=log,
                python_executable=python,
                pnpm_executable=pnpm,
                apply_prune=True,
                runner=self.fake_runner(root, calls, fail="classification"),
            )
            self.assertEqual(code, 1)
            self.assertEqual(
                calls,
                ["post_publish_canonicalization", "assessment", "classification"],
            )
            self.assertEqual(failed["failedStep"], "classification")

            calls.clear()
            code, passed = pipeline.run_pipeline(
                root=root,
                log_path=log,
                python_executable=python,
                pnpm_executable=pnpm,
                apply_prune=True,
                resume=True,
                runner=self.fake_runner(root, calls),
            )
            self.assertEqual(code, 0)
            self.assertNotIn("assessment", calls)
            self.assertEqual(calls[0], "classification")
            self.assertEqual(passed["status"], "passed")
            self.assertEqual(passed["releaseArtifacts"]["inputsSha256"], passed["inputsSha256"])
            v2_report = json.loads((root / pipeline.PATHS["historyV2ValidationReport"]).read_text(encoding="utf-8"))
            self.assertEqual(v2_report["status"], "ok")
            self.assertEqual(v2_report["pipelineInputsSha256"], passed["inputsSha256"])

    def test_resume_rejects_stale_frozen_input_and_mutated_passed_output(self) -> None:
        for mutate_input in (True, False):
            with self.subTest(mutate_input=mutate_input), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                python, pnpm = self.fixture(root)
                log = root / "validation" / "reports" / "pipeline.json"
                calls: list[str] = []
                code, _ = pipeline.run_pipeline(
                    root=root,
                    log_path=log,
                    python_executable=python,
                    pnpm_executable=pnpm,
                    apply_prune=True,
                    runner=self.fake_runner(root, calls, fail="classification"),
                )
                self.assertEqual(code, 1)
                if mutate_input:
                    bound_plan = self.authorizations[root.resolve()].bound_plan_path
                    write_json(bound_plan, {"changed": True})
                    pattern = "immutable input SHA set is stale"
                else:
                    (root / pipeline.PATHS["assessedTrades"]).write_text("{}\n", encoding="utf-8")
                    pattern = "passed step output changed"
                with self.assertRaisesRegex(pipeline.PipelineError, pattern):
                    pipeline.run_pipeline(
                        root=root,
                        log_path=log,
                        python_executable=python,
                        pnpm_executable=pnpm,
                        apply_prune=True,
                        resume=True,
                        runner=self.fake_runner(root, []),
                    )


class PublishedAssessedDatasetTests(unittest.TestCase):
    def fixture(self, root: Path) -> tuple[Path, Path, Path]:
        trades = [
            {
                "canonicalKey": f"full:{number}",
                "dataScopeStatus": "full_history_validated",
            }
            for number in range(1, 4_809)
        ]
        candidate_payload = {
            "version": "trades-all-v1",
            "tradeCount": 4_808,
            "curated5PctCount": 150,
            "datasetManifest": {"assessment": {"schemaVersion": "full-trade-assessment-v1"}},
            "trades": trades,
        }
        candidate = root / "candidate.json"
        manifest = root / "manifest.json"
        published = root / "published.json"
        write_json(candidate, candidate_payload)
        record = publication.fingerprint(candidate)
        write_json(
            manifest,
            {
                "schemaVersion": "full-trade-assessment-v1",
                "status": "complete",
                "outputSha256": record["sha256"],
                "outputByteLength": record["byteLength"],
                "outputJsonSha256": publication._canonical_sha(candidate_payload),
            },
        )
        shutil.copyfile(candidate, published)
        return candidate, manifest, published

    def test_exact_assessed_publication_passes_and_raw_mismatch_fails(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            candidate, manifest, published = self.fixture(Path(temporary))
            report = publication.validate_publication(candidate, manifest, published)
            self.assertEqual(report["status"], "passed")
            published.write_text("{}\n", encoding="utf-8")
            report = publication.validate_publication(candidate, manifest, published)
            self.assertEqual(report["status"], "failed")
            self.assertTrue(any("publish-assessed-dataset" in error for error in report["errors"]))

    def test_unassessed_scope_is_rejected_even_when_bytes_match(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            candidate, manifest, published = self.fixture(Path(temporary))
            payload = json.loads(candidate.read_text(encoding="utf-8"))
            payload["trades"][0]["dataScopeStatus"] = "not_assessed"
            write_json(candidate, payload)
            shutil.copyfile(candidate, published)
            record = publication.fingerprint(candidate)
            manifest_payload = json.loads(manifest.read_text(encoding="utf-8"))
            manifest_payload.update(
                outputSha256=record["sha256"],
                outputByteLength=record["byteLength"],
                outputJsonSha256=publication._canonical_sha(payload),
            )
            write_json(manifest, manifest_payload)
            report = publication.validate_publication(candidate, manifest, published)
            self.assertEqual(report["status"], "failed")
            self.assertTrue(any("unassessed" in error for error in report["errors"]))


class FinalDeliveryTextEncodingTests(unittest.TestCase):
    def test_new_pipeline_sources_are_strict_utf8_without_replacement_characters(self) -> None:
        for relative in (
            "validation/final_delivery_pipeline.py",
            "validation/validate_published_assessed_dataset.py",
            "validation/test_final_delivery_pipeline.py",
            "validation/FINAL_DELIVERY_PIPELINE.md",
        ):
            with self.subTest(relative=relative):
                raw = (ROOT / relative).read_bytes()
                self.assertFalse(raw.startswith(b"\xef\xbb\xbf"))
                text = raw.decode("utf-8", errors="strict")
                self.assertNotIn("\ufffd", text)
                self.assertFalse(any(0x80 <= ord(character) <= 0x9F for character in text))

    def test_pipeline_document_contains_known_good_chinese(self) -> None:
        text = (ROOT / "validation" / "FINAL_DELIVERY_PIPELINE.md").read_text(encoding="utf-8")
        self.assertIn("最终交付数据/验证总控", text)
        self.assertIn("网站打包 B", text)
        self.assertIn("明确禁止", text)


if __name__ == "__main__":
    unittest.main()
