from __future__ import annotations

import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parent))
import browser_acceptance_contract as validator


class BrowserAcceptanceContractTests(unittest.TestCase):
    def fixture_files(self, root: Path) -> tuple[Path, Path, dict[str, str]]:
        dist = root / "dist"
        source = root / "src/data/trades-all.assessed.json"
        lazy = dist / "assets/trades-all.assessed-AbC123xy.json"
        history = dist / "data/history-v2/index.json"
        index = dist / "index.html"
        source.parent.mkdir(parents=True)
        lazy.parent.mkdir(parents=True)
        history.parent.mkdir(parents=True)
        source.write_text('{"version":"trades-all-v1"}', encoding="utf-8")
        lazy.write_bytes(source.read_bytes())
        history.write_text('{"version":"history-v2"}', encoding="utf-8")
        index.write_text("<!doctype html>", encoding="utf-8")
        bindings = {
            "distIndexSha256": validator.sha256_file(index),
            "lazyTradeAssetSha256": validator.sha256_file(lazy),
            "historyV2IndexSha256": validator.sha256_file(history),
            "sourceTradesSha256": validator.sha256_file(source),
        }
        return dist, source, bindings

    @staticmethod
    def request(path: str) -> dict:
        return {"url": f"{validator.ORIGIN}{path}", "status": 200}

    def valid_report(self, bindings: dict[str, str]) -> dict:
        timeframe_reports = {
            timeframe: {
                "chartReady": True,
                "requests": [self.request(f"/data/history-v2/LUNA/{timeframe}/chunks/000000.json")],
            }
            for timeframe in validator.TIMEFRAMES
        }
        lazy_request = self.request("/assets/trades-all.assessed-AbC123xy.json")
        return {
            "schemaVersion": validator.SCHEMA_VERSION,
            "capturedAt": "2026-08-14T05:30:00+08:00",
            "origin": validator.ORIGIN,
            "server": {
                "kind": "vite-preview",
                "command": ".\\node_modules\\.bin\\vite.cmd preview --host 127.0.0.1 --port 4173 --strictPort",
                "strictPort": True,
                "port": 4173,
            },
            "artifactBindings": bindings,
            "consoleErrors": [],
            "pageErrors": [],
            "requestFailures": [],
            "scenarios": {
                "curatedBootstrap": {
                    "dataset": "curated-5pct",
                    "activeTradeKey": "full:34",
                    "urlTradeKey": "full:34",
                    "totalTradeCount": 150,
                    "renderedTradeCount": 15,
                    "lazyAssetRequestCount": 0,
                    "lazyAssetRequests": [],
                    "chartReady": True,
                },
                "fullLazySwitch": {
                    "dataset": "all",
                    "totalTradeCount": 4_808,
                    "renderedTradeCount": 16,
                    "afterFirstSwitchRequestCount": 1,
                    "afterReturnCuratedRequestCount": 1,
                    "afterSecondSwitchRequestCount": 1,
                    "lastRenderedTradeKey": "full:4808",
                    "selectedLastTrade": True,
                    "duplicateCanonicalKeys": [],
                    "lazyAssetRequests": [lazy_request],
                },
                "directFullUrl": {
                    "requestedTradeKey": "full:4808",
                    "activeTradeKey": "full:4808",
                    "totalTradeCount": 4_808,
                    "lazyAssetRequestCount": 1,
                    "lazyAssetRequests": [lazy_request],
                    "loadingStateObserved": True,
                },
                "markerPicker": {
                    "dataset": "curated-5pct",
                    "symbol": "LUNA",
                    "timeframe": "4h",
                    "groupLabel": "多×2",
                    "memberTradeKeys": ["full:44", "full:47"],
                    "pickerButtonCount": 2,
                    "selectedTradeKeyAfterClick": "full:47",
                    "urlUpdated": True,
                    "pickerClosedAfterSelection": True,
                },
                "sixTimeframes": {
                    "symbol": "LUNA",
                    "timeframes": timeframe_reports,
                    "legacyHistoryRequests": [],
                    "non2xxHistoryRequests": [],
                    "fullHistoryOverviewReady": True,
                    "fullHistoryOverviewRequests": [self.request("/data/history-v2/LUNA/1d/overview.json")],
                },
                "mobileDrawer": {
                    "viewportWidth": 390,
                    "viewportHeight": 844,
                    "drawerWidth": 358.8,
                    "closedInitially": True,
                    "openedByToggle": True,
                    "backdropVisible": True,
                    "focusInsideDrawer": True,
                    "escapeClosedDrawer": True,
                    "focusRestoredToToggle": True,
                    "chartUsesViewport": True,
                    "noHorizontalOverflow": True,
                },
            },
        }

    def test_complete_sha_bound_browser_evidence_passes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            dist, source, bindings = self.fixture_files(Path(temporary))
            result = validator.validate_browser_acceptance(self.valid_report(bindings), dist_root=dist, source_path=source)
            self.assertEqual(result["status"], "passed", result["errors"])

    def test_missing_period_eager_load_unbounded_list_and_legacy_history_fail(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            dist, source, bindings = self.fixture_files(Path(temporary))
            report = self.valid_report(bindings)
            del report["scenarios"]["sixTimeframes"]["timeframes"]["1m"]
            report["scenarios"]["sixTimeframes"]["legacyHistoryRequests"] = ["/data/history/LUNA/1m.json"]
            report["scenarios"]["curatedBootstrap"]["lazyAssetRequestCount"] = 1
            report["scenarios"]["fullLazySwitch"]["renderedTradeCount"] = 4_808
            result = validator.validate_browser_acceptance(report, dist_root=dist, source_path=source)
            self.assertEqual(result["status"], "failed")
            combined = "\n".join(result["errors"])
            self.assertIn("eagerly requested", combined)
            self.assertIn("exact required six-period", combined)
            self.assertIn("legacyHistoryRequests", combined)
            self.assertIn("renderedTradeCount", combined)

    def test_stale_artifact_binding_and_serve_final_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            dist, source, bindings = self.fixture_files(Path(temporary))
            report = self.valid_report(bindings)
            report["artifactBindings"]["distIndexSha256"] = "f" * 64
            report["server"]["command"] = "python serve_final.py"
            report["server"]["kind"] = "serve-final"
            result = validator.validate_browser_acceptance(report, dist_root=dist, source_path=source)
            self.assertEqual(result["status"], "failed")
            combined = "\n".join(result["errors"])
            self.assertIn("serve_final", combined)
            self.assertIn("current filesystem bytes", combined)

    def test_old_raw_asset_name_cannot_satisfy_assessed_browser_contract(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            dist, source, bindings = self.fixture_files(Path(temporary))
            report = self.valid_report(bindings)
            old = dist / "assets/trades-all-AbC123xy.json"
            old.write_bytes(source.read_bytes())
            (dist / "assets/trades-all.assessed-AbC123xy.json").unlink()
            bindings["lazyTradeAssetSha256"] = validator.sha256_file(old)
            old_request = self.request("/assets/trades-all-AbC123xy.json")
            report["scenarios"]["fullLazySwitch"]["lazyAssetRequests"] = [old_request]
            report["scenarios"]["directFullUrl"]["lazyAssetRequests"] = [old_request]
            result = validator.validate_browser_acceptance(report, dist_root=dist, source_path=source)
            self.assertEqual(result["status"], "failed")
            combined = "\n".join(result["errors"])
            self.assertIn("target is not exactly one file", combined)
            self.assertIn("does not match the required path", combined)

    def test_vite_preview_command_must_pin_host_port_and_strict_port(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            dist, source, bindings = self.fixture_files(Path(temporary))
            report = self.valid_report(bindings)
            report["server"]["command"] = ".\\node_modules\\.bin\\vite.cmd preview"
            result = validator.validate_browser_acceptance(report, dist_root=dist, source_path=source)
            self.assertEqual(result["status"], "failed")
            self.assertIn("pin 127.0.0.1:4173 with --strictPort", "\n".join(result["errors"]))

    def test_old_raw_source_path_cannot_satisfy_assessed_sha_binding(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            dist, source, bindings = self.fixture_files(root)
            raw = root / "src/data/trades-all.json"
            raw.write_bytes(source.read_bytes())
            bindings["sourceTradesSha256"] = validator.sha256_file(raw)
            result = validator.validate_browser_acceptance(
                self.valid_report(bindings),
                dist_root=dist,
                source_path=raw,
            )
            self.assertEqual(result["status"], "failed")
            self.assertIn("trades-all.assessed.json publication", "\n".join(result["errors"]))

    def test_counts_and_ready_booleans_cannot_replace_request_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            dist, source, bindings = self.fixture_files(Path(temporary))
            report = self.valid_report(bindings)
            del report["scenarios"]["curatedBootstrap"]["lazyAssetRequests"]
            del report["scenarios"]["directFullUrl"]["lazyAssetRequests"]
            del report["scenarios"]["sixTimeframes"]["fullHistoryOverviewRequests"]
            result = validator.validate_browser_acceptance(report, dist_root=dist, source_path=source)
            self.assertEqual(result["status"], "failed")
            combined = "\n".join(result["errors"])
            self.assertIn("curated lazyAssetRequests is not an array", combined)
            self.assertIn("direct full lazyAssetRequests is not an array", combined)
            self.assertIn("exactly one successful lazy-asset request", combined)
            self.assertIn("full-history overview request evidence", combined)

    def test_network_picker_cache_and_mobile_regressions_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            dist, source, bindings = self.fixture_files(Path(temporary))
            report = self.valid_report(bindings)
            report["scenarios"]["fullLazySwitch"]["afterSecondSwitchRequestCount"] = 2
            report["scenarios"]["fullLazySwitch"]["lazyAssetRequests"][0]["status"] = 404
            report["scenarios"]["directFullUrl"]["lazyAssetRequests"][0]["status"] = 404
            report["scenarios"]["markerPicker"]["memberTradeKeys"] = ["full:44"]
            report["scenarios"]["sixTimeframes"]["timeframes"]["4h"]["requests"].append(
                self.request("/data/history-v2/BTC/4h/chunks/000000.json")
            )
            report["scenarios"]["sixTimeframes"]["fullHistoryOverviewRequests"] = [
                self.request("/data/history-v2/LUNA/4h/overview.json")
            ]
            report["scenarios"]["mobileDrawer"]["drawerWidth"] = 390
            report["consoleErrors"] = ["uncaught"]
            result = validator.validate_browser_acceptance(report, dist_root=dist, source_path=source)
            self.assertEqual(result["status"], "failed")
            combined = "\n".join(result["errors"])
            self.assertIn("afterSecondSwitchRequestCount", combined)
            self.assertIn("HTTP 2xx", combined)
            self.assertIn("full:44/full:47", combined)
            self.assertIn("not scoped to LUNA/4h", combined)
            self.assertIn("not the LUNA/1d v2 overview", combined)
            self.assertIn("drawerWidth", combined)
            self.assertIn("consoleErrors", combined)

    def test_input_payload_is_not_mutated(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            dist, source, bindings = self.fixture_files(Path(temporary))
            report = self.valid_report(bindings)
            frozen = copy.deepcopy(report)
            validator.validate_browser_acceptance(report, dist_root=dist, source_path=source)
            self.assertEqual(report, frozen)

    def test_browser_probe_observes_only_the_assessed_lazy_asset_name(self) -> None:
        probe = (Path(__file__).resolve().parent / "browser_acceptance_probe.js").read_text(encoding="utf-8")
        self.assertIn("trades-all\\.assessed-", probe)
        self.assertNotIn("trades-all-[A-Za-z0-9_-]", probe)


if __name__ == "__main__":
    unittest.main()
