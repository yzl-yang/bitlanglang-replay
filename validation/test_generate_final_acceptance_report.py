from __future__ import annotations

import copy
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import fields, replace
import io
import json
from pathlib import Path
import tempfile
import unittest


import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
import browser_acceptance_contract as browser_contract
import full_history_contract as full_contract
import generate_final_acceptance_report as generator


class FinalAcceptanceReportTests(unittest.TestCase):
    def write_json(self, path: Path, value: object) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    def fixture(self, root: Path) -> generator.AcceptancePaths:
        validation = root / "validation"
        reports = validation / "reports"
        staging = validation / "staging"
        dist = root / "dist"
        template = validation / "templates/final_acceptance_report.md.tpl"
        template.parent.mkdir(parents=True)
        template.write_text(generator.AcceptancePaths().template.read_text(encoding="utf-8"), encoding="utf-8")
        paths = generator.AcceptancePaths(
            target4=reports / "target4.json",
            assessment=reports / "assessment.json",
            assessment_manifest=staging / "assessed.manifest.json",
            assessed_trades=staging / "assessed.json",
            published_trades=root / "src/data/trades-all.assessed.json",
            bootstrap_plan=reports / "plan.json",
            history_index=root / "public/data/history/index.json",
            classification_build=reports / "classification-build.json",
            classification=reports / "classification.json",
            surface=reports / "surface.json",
            full_events=reports / "events.json",
            v2=reports / "v2.json",
            v2_index=root / "public-runtime/data/history-v2/index.json",
            dist=reports / "dist.json",
            lazy=reports / "lazy.json",
            browser_validation=reports / "browser-validation.json",
            browser_evidence=reports / "browser-evidence.json",
            dist_root=dist,
            template=template,
        )

        trades = [
            {
                "sourceRowId": number,
                "canonicalKey": f"full:{number}",
                "baseSymbol": "LUNA",
                "dataScopeStatus": "full_history_validated",
            }
            for number in range(1, generator.FULL_TRADE_COUNT + 1)
        ]
        assessed = {
            "version": full_contract.TRADES_VERSION,
            "tradeCount": generator.FULL_TRADE_COUNT,
            "datasetManifest": {
                "schemaVersion": full_contract.TRADES_VERSION,
                "tradeCount": generator.FULL_TRADE_COUNT,
                "canonicalKeyRule": "full:<sourceRowId>",
            },
            "trades": trades,
        }
        self.write_json(paths.assessed_trades, assessed)
        paths.published_trades.parent.mkdir(parents=True)
        paths.published_trades.write_bytes(paths.assessed_trades.read_bytes())
        assessed_sha = generator.sha256_file(paths.assessed_trades)

        generated_at = "2026-08-14T06:30:00+00:00"
        history_frames = {
            timeframe: {"file": f"/data/history/LUNA/{timeframe}.json"}
            for timeframe in generator.TIMEFRAMES
        }
        history_index = {
            "version": "history-v1",
            "generatedAt": generated_at,
            "timeframes": list(generator.TIMEFRAMES),
            "symbolCount": 1,
            "frameCount": 6,
            "symbols": {"LUNA": {"timeframes": history_frames}},
        }
        self.write_json(paths.history_index, history_index)
        index_sha = generator.sha256_file(paths.history_index)
        source_sha = "a" * 64
        plan = {
            "schemaVersion": full_contract.BOOTSTRAP_PLAN_VERSION,
            "inputs": {"tradesSha256": source_sha},
            "scope": {
                "targetBases": ["LUNA"],
                "targetBaseCount": 1,
                "allWorkbookBases": 1,
            },
            "actions": [{"baseSymbol": "LUNA", "status": "ready"}],
        }
        self.write_json(paths.bootstrap_plan, plan)
        plan_sha = generator.sha256_file(paths.bootstrap_plan)
        inputs = {
            "sourceTradesSha256": source_sha,
            "indexSha256": index_sha,
            "bootstrapPlanSha256": plan_sha,
        }
        manifest = {
            "schemaVersion": full_contract.ASSESSMENT_VERSION,
            "status": "complete",
            "inputs": inputs,
            "outputSha256": assessed_sha,
            "outputJsonSha256": generator._json_sha(assessed),
            "outputByteLength": paths.assessed_trades.stat().st_size,
            "tradeCount": generator.FULL_TRADE_COUNT,
        }
        self.write_json(paths.assessment_manifest, manifest)
        manifest_sha = generator.sha256_file(paths.assessment_manifest)
        assessment = {
            "schemaVersion": full_contract.ASSESSMENT_VERSION,
            "status": "passed",
            "inputs": inputs,
            "tradeCount": generator.FULL_TRADE_COUNT,
            "expectedEventCount": generator.FULL_EVENT_COUNT,
            "assessedEventCount": generator.FULL_EVENT_COUNT,
            "eventStatusCounts": {"accepted": generator.FULL_EVENT_COUNT},
            "marketStatusCounts": {"available": generator.FULL_TRADE_COUNT},
            "curatedRegression": {"membershipCount": generator.CURATED_TRADE_COUNT},
            "errorCount": 0,
            "errors": [],
            "published": True,
            "outputSha256": assessed_sha,
            "manifestSha256": manifest_sha,
        }
        self.write_json(paths.assessment, assessment)

        classification_inputs = {
            "tradesSha256": assessed_sha,
            "indexSha256": index_sha,
            "bootstrapPlanSha256": plan_sha,
            "sourceTradesSha256": source_sha,
            "assessmentManifestSha256": manifest_sha,
        }
        classification = {
            "version": full_contract.CLASSIFICATION_VERSION,
            "status": "complete",
            "generatedAt": generated_at,
            "inputs": classification_inputs,
            "symbols": {
                "LUNA": {
                    "status": "drawable",
                    "evidence": [],
                    "historyContractSha256": full_contract.history_contract_sha256(history_index["symbols"]["LUNA"]),
                }
            },
            "unavailableEvents": {},
            "summary": {
                "datasetBaseCount": 1,
                "drawableBaseCount": 1,
                "unavailableBaseCount": 0,
            },
        }
        self.write_json(paths.classification, classification)
        classification_sha = generator.sha256_file(paths.classification)
        classification_build = {
            "schemaVersion": "full-history-classification-build-v1",
            "status": "passed",
            "inputs": classification_inputs,
            "errorCount": 0,
            "errors": [],
            "surfaceValidation": {"status": "passed"},
            "outputSha256": classification_sha,
        }
        self.write_json(paths.classification_build, classification_build)
        bindings = {
            "tradesSha256": assessed_sha,
            "sourceTradesSha256": source_sha,
            "indexSha256": index_sha,
            "bootstrapPlanSha256": plan_sha,
            "classificationSha256": classification_sha,
        }
        surface = {
            "status": "passed",
            "classificationVersion": full_contract.CLASSIFICATION_VERSION,
            "classificationBaseCount": 1,
            "drawableSymbolCount": 1,
            "unavailableSymbolCount": 0,
            "indexedSymbolCount": 1,
            "expectedFrameCount": 6,
            "validFrameCount": 6,
            "missingDrawableSymbols": [],
            "extraIndexedSymbols": [],
            "inputBindings": bindings,
            "errorCount": 0,
            "errors": [],
            "frames": [{"status": "passed"} for _ in range(6)],
        }
        self.write_json(paths.surface, surface)
        events = {
            "status": "passed",
            "tradeCount": generator.FULL_TRADE_COUNT,
            "timeframes": list(generator.TIMEFRAMES),
            "expectedEventCount": generator.FULL_EVENT_COUNT,
            "assessedEventCount": generator.FULL_EVENT_COUNT,
            "acceptedEventCount": generator.FULL_EVENT_COUNT,
            "rejectedEventCount": 0,
            "eventStatusCounts": {"accepted": generator.FULL_EVENT_COUNT},
            "notAssessedTradeCount": 0,
            "marketStatusMismatchCount": 0,
            "inputBindings": bindings,
            "frameCount": 6,
            "failedFrameCount": 0,
            "errorCount": 0,
            "errors": [],
            "frames": [{"status": "passed"} for _ in range(6)],
            "trades": [{"status": "passed"} for _ in range(generator.FULL_TRADE_COUNT)],
        }
        self.write_json(paths.full_events, events)

        target_history = {
            timeframe: {
                "symbolCount": generator.CURATED_SYMBOL_COUNT,
                "manifestCandleCount": 1000,
                "actualCandleCount": 1000,
                "errorCount": 0,
                "fileFailures": 0,
                "frameContractFailures": 0,
                "emptyFrameCount": 0,
                "gapCount": 1,
                "missingCandles": 2,
            }
            for timeframe in generator.TIMEFRAMES
        }
        target_coverage = {
            timeframe: {
                "expectedEvents": 288,
                "exactCandleEvents": 288,
                "missingCandleEvents": 0,
                "priceUnitAnomalies": 0,
            }
            for timeframe in generator.TIMEFRAMES
        }
        file_validation = [
            {"symbol": f"S{symbol:02d}", "timeframe": timeframe, "status": "passed"}
            for symbol in range(generator.CURATED_SYMBOL_COUNT)
            for timeframe in generator.TIMEFRAMES
        ]
        target4 = {
            "status": "passed",
            "tradeCount": generator.CURATED_TRADE_COUNT,
            "historySymbolCount": generator.CURATED_SYMBOL_COUNT,
            "unavailableIds": [1, 2],
            "history": target_history,
            "tradeEventCoverage": target_coverage,
            "fileValidation": file_validation,
            "structuralErrors": [],
            "fallbackProofErrors": [],
            "acceptanceChecks": {key: True for key in generator.TARGET4_ACCEPTANCE_CHECKS},
            "generatedAt": generated_at,
        }
        self.write_json(paths.target4, target4)

        v2_frames = {
            timeframe: {
                "storageVersion": 2,
                "chunks": [{"relativeFile": f"LUNA/{timeframe}/chunks/000000.json"}],
                "overview": {"relativeFile": f"LUNA/{timeframe}/overview.json"},
            }
            for timeframe in generator.TIMEFRAMES
        }
        v2_index = {
            "version": "history-v2",
            "partial": False,
            "timeframes": list(generator.TIMEFRAMES),
            "symbolCount": 1,
            "frameCount": 6,
            "symbols": {"LUNA": {"timeframes": v2_frames}},
        }
        self.write_json(paths.v2_index, v2_index)
        v2_report = {
            "status": "ok",
            "index": str(paths.v2_index),
            "sourceIndexSha256": index_sha,
            "expectedSymbols": 1,
            "expectedFrames": 6,
            "indexedFrames": 6,
            "frames": 6,
            "candles": 600,
            "chunks": 6,
            "overview": 6,
            "errorCount": 0,
            "errors": [],
        }
        self.write_json(paths.v2, v2_report)
        dist_v2_index = dist / "data/history-v2/index.json"
        dist_v2_index.parent.mkdir(parents=True)
        dist_v2_index.write_bytes(paths.v2_index.read_bytes())
        dist.mkdir(exist_ok=True)
        (dist / "index.html").write_text("<!doctype html><script type=module src=/assets/index-AbC123xy.js></script>", encoding="utf-8")
        dist_report = {
            "status": "ok",
            "files": 20,
            "artifacts": 12,
            "bytes": 1000,
            "artifactBytes": 800,
            "missingFiles": 0,
            "extraFiles": 0,
            "treeMismatches": 0,
            "errorCount": 0,
            "errors": [],
        }
        self.write_json(paths.dist, dist_report)
        lazy_asset = dist / "assets/trades-all.assessed-AbC123xy.json"
        lazy_asset.parent.mkdir(parents=True)
        lazy_asset.write_bytes(paths.published_trades.read_bytes())
        lazy_report = {
            "schemaVersion": "dist-trade-lazy-asset-validation-v1",
            "status": "passed",
            "source": {
                "file": str(paths.published_trades),
                "byteLength": paths.published_trades.stat().st_size,
                "sha256": assessed_sha,
            },
            "dist": str(dist),
            "emittedAsset": {
                "file": "assets/trades-all.assessed-AbC123xy.json",
                "byteLength": lazy_asset.stat().st_size,
                "sha256": assessed_sha,
                "entryReferrers": ["assets/index-AbC123xy.js"],
            },
            "errorCount": 0,
            "errors": [],
        }
        self.write_json(paths.lazy, lazy_report)

        def request(path: str) -> dict:
            return {"url": f"{browser_contract.ORIGIN}{path}", "status": 200}

        tf_reports = {
            timeframe: {
                "chartReady": True,
                "requests": [request(f"/data/history-v2/LUNA/{timeframe}/chunks/000000.json")],
            }
            for timeframe in generator.TIMEFRAMES
        }
        lazy_request = request("/assets/trades-all.assessed-AbC123xy.json")
        browser_evidence = {
            "schemaVersion": browser_contract.SCHEMA_VERSION,
            "capturedAt": "2026-08-14T06:40:00+08:00",
            "origin": browser_contract.ORIGIN,
            "server": {
                "kind": "vite-preview",
                "command": ".\\node_modules\\.bin\\vite.cmd preview --host 127.0.0.1 --port 4173 --strictPort",
                "strictPort": True,
                "port": 4173,
            },
            "artifactBindings": {
                "distIndexSha256": generator.sha256_file(dist / "index.html"),
                "lazyTradeAssetSha256": generator.sha256_file(lazy_asset),
                "historyV2IndexSha256": generator.sha256_file(dist_v2_index),
                "sourceTradesSha256": assessed_sha,
            },
            "consoleErrors": [],
            "pageErrors": [],
            "requestFailures": [],
            "scenarios": {
                "curatedBootstrap": {
                    "dataset": "curated-5pct", "activeTradeKey": "full:34", "urlTradeKey": "full:34",
                    "totalTradeCount": 150, "renderedTradeCount": 15, "lazyAssetRequestCount": 0,
                    "lazyAssetRequests": [], "chartReady": True,
                },
                "fullLazySwitch": {
                    "dataset": "all", "totalTradeCount": 4808, "renderedTradeCount": 20,
                    "afterFirstSwitchRequestCount": 1, "afterReturnCuratedRequestCount": 1,
                    "afterSecondSwitchRequestCount": 1, "lastRenderedTradeKey": "full:4808",
                    "selectedLastTrade": True, "duplicateCanonicalKeys": [], "lazyAssetRequests": [lazy_request],
                },
                "directFullUrl": {
                    "requestedTradeKey": "full:4808", "activeTradeKey": "full:4808", "totalTradeCount": 4808,
                    "lazyAssetRequestCount": 1, "lazyAssetRequests": [lazy_request], "loadingStateObserved": True,
                },
                "markerPicker": {
                    "dataset": "curated-5pct", "symbol": "LUNA", "timeframe": "4h", "groupLabel": "多×2",
                    "memberTradeKeys": ["full:44", "full:47"], "pickerButtonCount": 2,
                    "selectedTradeKeyAfterClick": "full:47", "urlUpdated": True, "pickerClosedAfterSelection": True,
                },
                "sixTimeframes": {
                    "symbol": "LUNA", "timeframes": tf_reports, "legacyHistoryRequests": [],
                    "non2xxHistoryRequests": [], "fullHistoryOverviewReady": True,
                    "fullHistoryOverviewRequests": [request("/data/history-v2/LUNA/1d/overview.json")],
                },
                "mobileDrawer": {
                    "viewportWidth": 390, "viewportHeight": 844, "drawerWidth": 358.8,
                    "closedInitially": True, "openedByToggle": True, "backdropVisible": True,
                    "focusInsideDrawer": True, "escapeClosedDrawer": True, "focusRestoredToToggle": True,
                    "chartUsesViewport": True, "noHorizontalOverflow": True,
                },
            },
        }
        self.write_json(paths.browser_evidence, browser_evidence)
        browser_validation = browser_contract.validate_browser_acceptance(
            browser_evidence, dist_root=dist, source_path=paths.published_trades
        )
        self.assertEqual(browser_validation["status"], "passed", browser_validation["errors"])
        self.write_json(paths.browser_validation, browser_validation)
        return paths

    def mutate_json(self, path: Path, mutation) -> None:
        payload = json.loads(path.read_text(encoding="utf-8"))
        mutation(payload)
        self.write_json(path, payload)

    def test_complete_sha_bound_gates_render_and_write_markdown(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            result = generator.validate_and_render(paths, generated_at="2026-08-14T07:00:00+00:00")
            self.assertEqual(result["status"], "passed", result["errors"])
            markdown = result["markdown"]
            self.assertIn("结论：**PASSED**", markdown)
            self.assertIn("57,696", markdown)
            self.assertIn("full:4808", markdown)
            self.assertIn(result["evidenceBundleSha256"], markdown)
            self.assertNotIn("${", markdown)
            output = Path(temporary) / "final.md"
            self.assertTrue(generator.write_if_passed(result, output, dry_run=False))
            self.assertEqual(output.read_text(encoding="utf-8").rstrip(), markdown.rstrip())

    def test_missing_failed_and_partial_inputs_refuse_output_without_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            paths.browser_validation.unlink()
            self.mutate_json(paths.target4, lambda value: value.update(status="partial"))
            self.mutate_json(paths.v2_index, lambda value: value.update(partial=True))
            output = Path(temporary) / "final.md"
            output.write_text("KEEP", encoding="utf-8")
            result = generator.validate_and_render(paths)
            self.assertEqual(result["status"], "failed")
            self.assertIsNone(result["markdown"])
            self.assertFalse(generator.write_if_passed(result, output, dry_run=False))
            self.assertEqual(output.read_text(encoding="utf-8"), "KEEP")

    def test_cross_gate_sha_drift_and_unpublished_candidate_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            self.mutate_json(paths.surface, lambda value: value["inputBindings"].update(indexSha256="f" * 64))
            self.mutate_json(paths.assessment, lambda value: value.update(published=False))
            result = generator.validate_and_render(paths)
            combined = "\n".join(result["errors"])
            self.assertEqual(result["status"], "failed")
            self.assertIn("assessment was not published", combined)
            self.assertIn("history surface bindings.indexSha256", combined)

    def test_passed_summary_cannot_replace_detailed_gate_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            self.mutate_json(paths.surface, lambda value: value.pop("frames"))
            self.mutate_json(paths.full_events, lambda value: value.pop("trades"))
            self.mutate_json(
                paths.target4,
                lambda value: value["acceptanceChecks"].pop("completeCoverageAudits"),
            )
            self.mutate_json(paths.v2, lambda value: value.update(index="stale/index.json"))
            result = generator.validate_and_render(paths)
            combined = "\n".join(result["errors"])
            self.assertEqual(result["status"], "failed")
            self.assertIn("target4 acceptance checks are not all true", combined)
            self.assertIn("history surface frames is not an array", combined)
            self.assertIn("full events trades is not an array", combined)
            self.assertIn("history-v2 report index path is stale", combined)

    def test_published_bytes_and_classification_completion_are_required(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            paths.published_trades.write_bytes(paths.published_trades.read_bytes() + b" ")
            self.mutate_json(paths.classification, lambda value: value.update(status="running"))
            result = generator.validate_and_render(paths)
            combined = "\n".join(result["errors"])
            self.assertEqual(result["status"], "failed")
            self.assertIn("not byte-identical", combined)
            self.assertIn("classification artifact is not complete", combined)

    def test_missing_v2_timeframe_dist_mismatch_and_lazy_sha_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            self.mutate_json(
                paths.v2_index,
                lambda value: value["symbols"]["LUNA"]["timeframes"].pop("1m"),
            )
            self.mutate_json(paths.lazy, lambda value: value["emittedAsset"].update(sha256="e" * 64))
            result = generator.validate_and_render(paths)
            combined = "\n".join(result["errors"])
            self.assertEqual(result["status"], "failed")
            self.assertIn("does not have the exact six frame set", combined)
            self.assertIn("dist history-v2 index is not byte-identical", combined)
            self.assertIn("lazy emitted asset bytes/referrer binding is stale", combined)

    def test_old_raw_publication_path_is_rejected_even_when_bytes_match(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            raw = Path(temporary) / "src/data/trades-all.json"
            raw.write_bytes(paths.published_trades.read_bytes())
            old_paths = replace(paths, published_trades=raw)
            result = generator.validate_and_render(old_paths)
            self.assertEqual(result["status"], "failed")
            self.assertIn("trades-all.assessed.json publication", "\n".join(result["errors"]))

    def test_browser_validation_is_replayed_against_current_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            self.mutate_json(
                paths.browser_evidence,
                lambda value: value["scenarios"]["curatedBootstrap"].update(lazyAssetRequestCount=1),
            )
            result = generator.validate_and_render(paths)
            combined = "\n".join(result["errors"])
            self.assertEqual(result["status"], "failed")
            self.assertIn("browser live revalidation", combined)
            self.assertIn("does not match live evidence revalidation", combined)

    def test_dry_run_cli_prints_markdown_and_never_writes_output(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            output = Path(temporary) / "must-not-exist.md"
            argv: list[str] = []
            for field in fields(generator.AcceptancePaths):
                argv.extend([f"--{field.name.replace('_', '-')}", str(getattr(paths, field.name))])
            argv.extend(["--output", str(output), "--dry-run"])
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                exit_code = generator.main(argv)
            self.assertEqual(exit_code, 0)
            self.assertFalse(output.exists())
            self.assertIn("结论：**PASSED**", stdout.getvalue())

    def test_template_placeholder_error_is_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            paths.template.write_text("${not_a_fact}\n", encoding="utf-8")
            result = generator.validate_and_render(paths)
            self.assertEqual(result["status"], "failed")
            self.assertIn("template substitution failed", "\n".join(result["errors"]))

    def test_input_payloads_are_not_mutated(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            paths = self.fixture(Path(temporary))
            before = {name: getattr(paths, name).read_bytes() for name in generator.JSON_INPUTS}
            result = generator.validate_and_render(paths)
            self.assertEqual(result["status"], "passed", result["errors"])
            after = {name: getattr(paths, name).read_bytes() for name in generator.JSON_INPUTS}
            self.assertEqual(before, after)


if __name__ == "__main__":
    unittest.main()
