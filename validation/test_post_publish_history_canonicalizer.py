from __future__ import annotations

import copy
import hashlib
import json
import sys
import tempfile
import unittest
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))
import formal_bound_plan as authorization  # noqa: E402
import post_publish_history_canonicalizer as canonicalizer  # noqa: E402


def iso(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def json_bytes(value: object, *, pretty: bool = False) -> bytes:
    if pretty:
        return (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def write_json(path: Path, value: object, *, pretty: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(json_bytes(value, pretty=pretty))


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@dataclass
class Fixture:
    root: Path
    index: Path
    apply_report: Path
    orchestration: Path
    state: Path
    bound_plan: Path
    discovery_plan: Path
    report: Path

    def authorize(self, *, verify_staged_files: bool = True) -> authorization.AuthorizedBoundPlan:
        return authorization.authorize_bound_plan(
            root=self.root,
            index_path=self.index,
            apply_report_path=self.apply_report,
            orchestration_path=self.orchestration,
            state_path=self.state,
            bound_plan_path=self.bound_plan,
            verify_staged_files=verify_staged_files,
        )


class PostPublishCanonicalizerTests(unittest.TestCase):
    BASE = 1_735_689_600  # 2025-01-02T00:00:00Z
    SNAPSHOT_AT = BASE + 24 * 60 * 60
    SNAPSHOT_ENDPOINT = SNAPSHOT_AT - 60

    def _toolchain(self, root: Path) -> dict:
        files = []
        for position, relative in enumerate(authorization.TOOLCHAIN_SOURCE_PATHS):
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            payload = f"fixture-tool-{position}\n".encode("utf-8")
            path.write_bytes(payload)
            files.append({
                "path": relative,
                "byteLength": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            })
        return {
            "schemaVersion": authorization.TOOLCHAIN_SCHEMA,
            "files": files,
            "bundleSha256": authorization._toolchain_bundle_sha(files),
        }

    def _action(
        self,
        root: Path,
        stage: Path,
        base: str,
        terminal: int | None,
        *,
        forced: bool,
    ) -> tuple[dict, dict, dict]:
        source = "binance" if base == "TON" else "binance_spot"
        market = f"{base}USDT"
        last = terminal if terminal is not None else self.BASE + 120
        rows = [
            {"time": last - 60, "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0},
            {"time": last, "open": 1.5, "high": 2.5, "low": 1.0, "close": 2.0, "volume": 4.0},
        ]
        staged = stage / "public" / "data" / "history" / base / "1m.json"
        formal = root / "public" / "data" / "history" / base / "1m.json"
        staged.parent.mkdir(parents=True, exist_ok=True)
        formal.parent.mkdir(parents=True, exist_ok=True)
        payload = json_bytes(rows)
        staged.write_bytes(payload)
        formal.write_bytes(payload)
        selected = {
            "source": source,
            "marketSymbol": market,
            "priceFactor": 1.0,
            "verifiedStart": iso(last - 60),
            "startBoundary": "fixture-boundary",
            "activeAtDiscovery": terminal is None,
            "archivePreferred": True,
            "identityMode": "exact",
        }
        if terminal is not None:
            selected["terminalBoundary"] = iso(terminal)
        candidate = {**copy.deepcopy(selected), "historyCandidate": True}
        template = {
            "file": f"/data/history/{base}/1m.json",
            "source": source,
            "marketSymbol": market,
            "priceFactor": 1.0,
            "sourceSelection": "fixture",
            "sourceSegments": [{
                "source": source,
                "marketSymbol": market,
                "priceFactor": 1.0,
                "start": iso(last - 60),
                "end": iso(last + 60) if terminal is not None else None,
            }],
            "documentedSourceGaps": [],
            "sourceSegmentationVersion": 2,
            "requestedStart": iso(last - 60),
            "requestedEnd": iso(last if terminal is not None else self.SNAPSHOT_ENDPOINT),
            "terminalCandidate": candidate,
            "bootstrapPlanSchema": authorization.PLAN_SCHEMA,
        }
        endpoint = None
        if terminal is not None:
            normalized = {
                "time": iso(terminal),
                "open": 1.5,
                "high": 2.5,
                "low": 1.0,
                "close": 2.0,
                "volume": 4.0,
            }
            if forced:
                artifact = root / "validation" / "reports" / "ton-official-research.json"
                artifact.parent.mkdir(parents=True, exist_ok=True)
                artifact.write_bytes(b"fixture-ton-official-evidence\n")
                endpoint = {
                    "status": "accepted-terminal",
                    "canonicalUrl": "https://api.bybit.com/v5/market/kline?symbol=TONUSDT",
                    "researchEvidence": {
                        "status": "available",
                        "path": artifact.relative_to(root).as_posix(),
                        "byteLength": artifact.stat().st_size,
                        "sha256": sha(artifact),
                    },
                    "normalizedCandle": normalized,
                    "frozenHistorySnapshotEndpoint": iso(self.SNAPSHOT_ENDPOINT),
                    "terminalBoundary": iso(terminal),
                    "boundaryPolicy": "official-published-terminal-candle",
                }
            else:
                artifact = root / "validation" / "market_cache" / "http" / f"{base.lower()}.json"
                artifact.parent.mkdir(parents=True, exist_ok=True)
                artifact.write_bytes(f"fixture-{base}-official-response\n".encode("utf-8"))
                url = f"https://api.binance.com/api/v3/klines?symbol={market}"
                endpoint = {
                    "status": "accepted-terminal",
                    "canonicalUrl": url,
                    "rawCacheEvidence": {
                        "cachePath": artifact.relative_to(root).as_posix(),
                        "rawByteLength": artifact.stat().st_size,
                        "rawSha256": sha(artifact),
                        "canonicalUrl": url,
                    },
                    "normalizedCandle": normalized,
                    "frozenHistorySnapshotEndpoint": iso(self.SNAPSHOT_ENDPOINT),
                    "terminalBoundary": iso(terminal),
                    "boundaryPolicy": "last-published-candle-before-frozen-snapshot",
                }
        action = {
            "baseSymbol": base,
            "kind": "extend_1m_prefix" if base == "TON" else "create_1m",
            "status": "ready",
            "selectedTailContract": selected,
            "sourceSegments": copy.deepcopy(template["sourceSegments"]),
            "requiredEventMinutes": [],
            "documentedSourceGaps": [],
            "forcedTerminalBoundary": iso(terminal) if terminal is not None and forced else None,
            "forcedTerminalEvidence": endpoint if terminal is not None and forced else None,
            "frameTemplate": template,
            "stagedHistoryFile": None,
            "stagedHistorySha256": None,
            "candidateEvidence": (
                [{"source": source, "marketSymbol": market, "endpoint": endpoint}]
                if endpoint is not None and not forced
                else []
            ),
        }
        bound = copy.deepcopy(action)
        bound["stagedHistoryFile"] = str(staged.resolve())
        bound["stagedHistorySha256"] = sha(staged)
        frame = copy.deepcopy(template)
        frame.update({
            "count": len(rows),
            "start": iso(last - 60),
            "end": iso(last),
            "bootstrapApply": {
                "schemaVersion": authorization.APPLY_REPORT_SCHEMA,
                "planSha256": None,
                "stagedHistorySha256": sha(staged),
                "stagedHistoryByteLength": staged.stat().st_size,
                "snapshotFrozen": True,
            },
            "coverageAudit": {
                "status": "complete",
                "remainingGaps": 0,
                "missingCandles": 0,
                "gapSamples": [],
                "leading": None,
                "trailing": None,
                "continuity": "continuous",
            },
        })
        symbol = {
            "source": source,
            "marketSymbol": market,
            "requestedStart": template["requestedStart"],
            "requestedEnd": template["requestedEnd"],
            "timeframes": {"1m": frame},
        }
        return action, bound, symbol

    def fixture(self, root: Path) -> Fixture:
        stage = root / "validation" / "staging" / "fixture-stage"
        stage.mkdir(parents=True)
        actions = []
        bound_actions = []
        symbols = {}
        for base, terminal, forced in (
            ("TON", self.BASE + 600, True),
            ("ANT", self.BASE + 900, False),
            ("LIVE", None, False),
        ):
            action, bound, symbol = self._action(root, stage, base, terminal, forced=forced)
            actions.append(action)
            bound_actions.append(bound)
            symbols[base] = symbol

        original_index_sha = "a" * 64
        inputs = {
            "indexSha256": original_index_sha,
            "historySnapshotAt": iso(self.SNAPSHOT_AT),
            "historySnapshotEndpoint": iso(self.SNAPSHOT_ENDPOINT),
        }
        discovery = {
            "schemaVersion": authorization.PLAN_SCHEMA,
            "generatedAt": iso(self.BASE + 3600),
            "discoveryMode": "fixture",
            "inputs": inputs,
            "scope": {"allWorkbookBases": 3, "targetBaseCount": 3},
            "policies": {},
            "actions": actions,
        }
        bound = copy.deepcopy(discovery)
        bound["actions"] = bound_actions
        discovery_path = root / "validation" / "reports" / "full_history_bootstrap_plan.json"
        bound_path = stage / "bound-bootstrap-plan.json"
        write_json(discovery_path, discovery)
        write_json(bound_path, bound)
        bound_sha = sha(bound_path)

        for symbol in symbols.values():
            symbol["timeframes"]["1m"]["bootstrapApply"]["planSha256"] = bound_sha
        index = {
            "version": "history-v1",
            "timeframes": ["1m", "5m", "15m", "1h", "4h", "1d"],
            "symbolCount": 62,
            "frameCount": 372,
            "timeframeCounts": {name: 62 for name in ("1m", "5m", "15m", "1h", "4h", "1d")},
            "symbols": symbols,
        }
        index_path = root / "public" / "data" / "history" / "index.json"
        write_json(index_path, index)

        toolchain = self._toolchain(root)
        orchestration = {
            "schemaVersion": authorization.ORCHESTRATION_SCHEMA,
            "toolchain": toolchain,
            "bootstrapPlan": {
                "path": str(discovery_path.resolve()),
                "sha256": sha(discovery_path),
            },
            "formalHistory": {
                "indexPath": str(index_path.resolve()),
                "indexSha256": original_index_sha,
                "mutationAllowed": False,
            },
            "staging": {"root": str(stage.resolve())},
            "readyBases": sorted(symbols),
            "blockedActions": [],
        }
        orchestration_path = stage / "orchestration-plan.json"
        write_json(orchestration_path, orchestration)

        apply_report = {
            "schemaVersion": authorization.APPLY_REPORT_SCHEMA,
            "status": "complete",
            "planPath": str(bound_path.resolve()),
            "planSha256": bound_sha,
            "formalIndexInputSha256": original_index_sha,
            "historySnapshotAt": inputs["historySnapshotAt"],
            "historySnapshotEndpoint": inputs["historySnapshotEndpoint"],
            "appliedFrames": len(symbols),
        }
        apply_path = root / "validation" / "reports" / "full_history_bootstrap_apply.json"
        write_json(apply_path, apply_report)

        state = {
            "schemaVersion": authorization.STATE_SCHEMA,
            "phase": "formal-published",
            "orchestrationPath": str(orchestration_path.resolve()),
            "orchestrationSha256": sha(orchestration_path),
            "toolchainBundleSha256": toolchain["bundleSha256"],
            "bootstrapPlanSha256": sha(discovery_path),
            "formalIndexSha256": original_index_sha,
            "boundPlanPath": str(bound_path.resolve()),
            "boundPlanSha256": bound_sha,
            "formalApplyReportPath": str(apply_path.resolve()),
            "formalApplyReportSha256": sha(apply_path),
        }
        state_path = stage / "orchestration-state.json"
        write_json(state_path, state)
        return Fixture(
            root=root,
            index=index_path,
            apply_report=apply_path,
            orchestration=orchestration_path,
            state=state_path,
            bound_plan=bound_path,
            discovery_plan=discovery_path,
            report=authorization.authorization_report_path(root),
        )

    def test_canonicalizes_ton_and_another_terminal_without_guessing_live(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fixture = self.fixture(Path(temporary))
            result = canonicalizer.canonicalize(
                fixture.authorize(), apply=True, report_path=fixture.report
            )
            self.assertTrue(result["published"])
            self.assertEqual(result["terminalBases"], ["ANT", "TON"])
            self.assertEqual(result["verifiedReadyFrames"], 3)
            self.assertEqual(
                result["formalIndex"]["outputCounts"],
                {
                    "symbolCount": 3,
                    "frameCount": 3,
                    "timeframeCounts": {"1m": 3, "5m": 0, "15m": 0, "1h": 0, "4h": 0, "1d": 0},
                },
            )
            index = json.loads(fixture.index.read_text(encoding="utf-8"))
            for base in ("TON", "ANT"):
                symbol = index["symbols"][base]
                frame = symbol["timeframes"]["1m"]
                self.assertEqual(symbol["historyEndMode"], "latest-snapshot")
                self.assertEqual(symbol["requestedEnd"], iso(self.SNAPSHOT_AT))
                self.assertEqual(frame["terminalBoundary"]["status"], "terminal-detected")
                self.assertFalse(frame["terminalCandidate"]["activeAtDiscovery"])
                self.assertEqual(
                    canonicalizer._parse_iso(frame["sourceSegments"][-1]["end"], "tail"),
                    canonicalizer._parse_iso(frame["end"], "end") + 60,
                )
            live = index["symbols"]["LIVE"]
            self.assertEqual(live["requestedEnd"], iso(self.SNAPSHOT_AT))
            self.assertEqual(live["historyEndMode"], "latest-snapshot")
            self.assertNotIn("terminalBoundary", live["timeframes"]["1m"])
            authorization.authorize_from_report(
                fixture.report, root=fixture.root, index_path=fixture.index
            )

    def test_authorization_replay_rejects_unreceipted_derived_count_growth(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fixture = self.fixture(Path(temporary))
            canonicalizer.canonicalize(fixture.authorize(), apply=True, report_path=fixture.report)
            index = json.loads(fixture.index.read_text(encoding="utf-8"))
            for symbol in index["symbols"].values():
                frame = symbol["timeframes"]["1m"]
                for timeframe in ("5m", "15m", "1h", "4h", "1d"):
                    symbol["timeframes"][timeframe] = copy.deepcopy(frame)
            index.update({
                "symbolCount": 3,
                "frameCount": 18,
                "timeframeCounts": {name: 3 for name in ("1m", "5m", "15m", "1h", "4h", "1d")},
            })
            write_json(fixture.index, index)
            with self.assertRaisesRegex(
                authorization.BoundPlanAuthorizationError,
                "differs from canonical output without derivation lineage",
            ):
                authorization.authorize_from_report(
                    fixture.report, root=fixture.root, index_path=fixture.index
                )

    def test_terminal_mismatch_fails_before_any_index_or_report_write(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fixture = self.fixture(Path(temporary))
            ton_path = fixture.root / "public" / "data" / "history" / "TON" / "1m.json"
            rows = json.loads(ton_path.read_text(encoding="utf-8"))
            rows[-1]["time"] += 60
            write_json(ton_path, rows)
            before = fixture.index.read_bytes()
            with self.assertRaisesRegex(canonicalizer.CanonicalizationError, "bytes differ|tail/count"):
                canonicalizer.canonicalize(
                    fixture.authorize(verify_staged_files=False),
                    apply=True,
                    report_path=fixture.report,
                )
            self.assertEqual(fixture.index.read_bytes(), before)
            self.assertFalse(fixture.report.exists())

    def test_forged_bound_path_path_escape_and_sha_drift_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fixture = self.fixture(Path(temporary))
            with self.assertRaises(authorization.BoundPlanAuthorizationError):
                authorization.authorize_bound_plan(
                    root=fixture.root,
                    index_path=fixture.index,
                    apply_report_path=fixture.apply_report,
                    orchestration_path=fixture.orchestration,
                    state_path=fixture.state,
                    bound_plan_path=fixture.discovery_plan,
                )
            outside = fixture.root / "outside.json"
            outside.write_text("{}", encoding="utf-8")
            with self.assertRaisesRegex(authorization.BoundPlanAuthorizationError, "escapes"):
                authorization._regular_confined_file(
                    outside,
                    fixture.root / "validation" / "staging",
                    "forged staged path",
                )
            fixture.bound_plan.write_bytes(fixture.bound_plan.read_bytes() + b" ")
            with self.assertRaisesRegex(authorization.BoundPlanAuthorizationError, "bound plan SHA-256 is stale"):
                fixture.authorize(verify_staged_files=False)


if __name__ == "__main__":
    unittest.main()
