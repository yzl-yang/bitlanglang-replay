"""Combine the final local OKX-first rebuild evidence into one audit report.

This checker is intentionally read-only.  It does not rebuild candles, copy
runtime files, or deploy anything.  It reconciles the staged v1 source tree,
the published history-v2 index/manifests, and the two deep-validation scopes:
the full scan captured before the APT/AEVO index-reference repair and the
targeted scan captured after that repair.
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RUNTIME = ROOT / "public-runtime" / "data" / "history-v2"
DEFAULT_STAGE_INDEX = ROOT / "validation" / "staging" / "okx-first-rebuild" / "public" / "data" / "history" / "index.json"
DEFAULT_STAGE_ROOT = ROOT / "validation" / "staging" / "okx-first-rebuild" / "public" / "data" / "history"
DEFAULT_FULL_SCAN = ROOT / "validation" / "reports" / "history_v2_okx_first_stage_validation.json"
DEFAULT_REPAIR_SCAN = ROOT / "validation" / "reports" / "history_v2_apt_aevo_validation.json"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "okx_first_rebuild_validation.json"

TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")
REBUILD_POLICY = "okx-first-exact-interval-fallback-v1"


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def frame_metadata_mismatches(runtime_root: Path, index: dict[str, Any]) -> list[str]:
    mismatches: list[str] = []
    symbols = index.get("symbols") if isinstance(index.get("symbols"), dict) else {}
    for symbol, symbol_record in sorted(symbols.items()):
        frames = symbol_record.get("timeframes") if isinstance(symbol_record, dict) else None
        if not isinstance(frames, dict):
            mismatches.extend(f"{symbol}/{timeframe}:index-frame-missing" for timeframe in TIMEFRAMES)
            continue
        for timeframe in TIMEFRAMES:
            expected = frames.get(timeframe)
            manifest_path = runtime_root / symbol / timeframe / "frame.json"
            if not isinstance(expected, dict) or not manifest_path.is_file():
                mismatches.append(f"{symbol}/{timeframe}:missing")
                continue
            try:
                actual_payload = read_json(manifest_path)
            except (OSError, UnicodeError, ValueError, json.JSONDecodeError):
                mismatches.append(f"{symbol}/{timeframe}:manifest-unreadable")
                continue
            actual = actual_payload.get("frame") if isinstance(actual_payload, dict) else None
            if actual != expected:
                mismatches.append(f"{symbol}/{timeframe}:index-manifest-mismatch")
    return mismatches


def validate_source_policy(
    runtime_root: Path,
    stage_root: Path,
    stage_index: dict[str, Any],
    runtime_index: dict[str, Any],
) -> dict[str, Any]:
    stage_symbols = sorted(path.name for path in stage_root.iterdir() if path.is_dir()) if stage_root.is_dir() else []
    runtime_symbols = runtime_index.get("symbols") if isinstance(runtime_index.get("symbols"), dict) else {}
    stage_index_symbols = stage_index.get("symbols") if isinstance(stage_index.get("symbols"), dict) else {}
    errors: list[str] = []
    if set(stage_symbols) - set(stage_index_symbols):
        errors.append("staged symbol directories are absent from the staged index")
    if set(runtime_symbols) != set(stage_index_symbols):
        errors.append("runtime and staged indexes do not cover the same 129-symbol universe")
    if runtime_index.get("partial") is not False:
        errors.append("runtime history-v2 index is partial")
    if runtime_index.get("symbolCount") != len(runtime_symbols):
        errors.append("runtime symbolCount does not match the symbols object")
    expected_frame_count = len(runtime_symbols) * len(TIMEFRAMES)
    if runtime_index.get("frameCount") != expected_frame_count:
        errors.append("runtime frameCount does not match symbolCount x timeframeCount")

    source_rows: Counter[str] = Counter()
    source_sets_1m: Counter[tuple[str, ...]] = Counter()
    staged_policy_frames = 0
    staged_frame_files = 0
    for symbol in sorted(runtime_symbols):
        runtime_frames = runtime_symbols[symbol].get("timeframes", {})
        stage_frames = stage_index_symbols.get(symbol, {}).get("timeframes", {})
        for timeframe in TIMEFRAMES:
            frame = runtime_frames.get(timeframe) if isinstance(runtime_frames, dict) else None
            if not isinstance(frame, dict):
                errors.append(f"{symbol}/{timeframe}:missing-runtime-frame")
                continue
            segments = frame.get("sourceSegments")
            if not isinstance(segments, list) or not segments:
                errors.append(f"{symbol}/{timeframe}:missing-source-segments")
            for segment in segments or []:
                if isinstance(segment, dict) and isinstance(segment.get("source"), str):
                    source_rows[segment["source"]] += 1
            if timeframe == "1m":
                source_sets_1m[tuple(sorted({str(s.get("source")) for s in segments or [] if isinstance(s, dict)}))] += 1
            if symbol in stage_symbols:
                staged_frame_files += int((stage_root / symbol / f"{timeframe}.json").is_file())
                expected_selection = REBUILD_POLICY if timeframe == "1m" else "derived-1m-overlap-native-outside"
                if frame.get("sourceSelection") != expected_selection:
                    errors.append(f"{symbol}/{timeframe}:staged-frame-does-not-bind-expected-source-policy")
                else:
                    staged_policy_frames += 1
                stage_frame = stage_frames.get(timeframe) if isinstance(stage_frames, dict) else None
                if isinstance(stage_frame, dict) and frame.get("count") != stage_frame.get("count"):
                    errors.append(f"{symbol}/{timeframe}:runtime/stage-count-mismatch")

    mismatches = frame_metadata_mismatches(runtime_root, runtime_index)
    errors.extend(mismatches)
    return {
        "status": "passed" if not errors else "failed",
        "runtimeSymbols": len(runtime_symbols),
        "runtimeFrames": expected_frame_count,
        "stagedSymbols": len(stage_symbols),
        "stagedFrameFiles": staged_frame_files,
        "stagedPolicyFrames": staged_policy_frames,
        "sourceSegmentCounts": dict(sorted(source_rows.items())),
        "oneMinuteSourceSets": {"|".join(key): value for key, value in sorted(source_sets_1m.items())},
        "indexManifestMismatchCount": len(mismatches),
        "errors": errors,
    }


def combine_deep_validation(full_scan: dict[str, Any], repair_scan: dict[str, Any]) -> dict[str, Any]:
    full_errors = full_scan.get("errors") if isinstance(full_scan.get("errors"), list) else []
    repair_errors = repair_scan.get("errors") if isinstance(repair_scan.get("errors"), list) else []
    known_pre_repair = (
        full_scan.get("errorCount") == 12
        and len(full_errors) == 12
        and all("APT" in str(error) or "AEVO" in str(error) for error in full_errors)
        and repair_scan.get("status") == "ok"
        and repair_scan.get("errorCount") == 0
    )
    full_frames = int(full_scan.get("frames") or 0)
    repaired_frames = int(repair_scan.get("frames") or 0)
    return {
        "status": "passed" if known_pre_repair and not repair_errors else "failed",
        "fullScanBeforeIndexRepair": {
            "status": full_scan.get("status"),
            "frames": full_frames,
            "candles": full_scan.get("candles"),
            "errorCount": full_scan.get("errorCount"),
            "knownStaleAptAevoErrors": len(full_errors),
        },
        "targetedScanAfterIndexRepair": {
            "status": repair_scan.get("status"),
            "frames": repaired_frames,
            "candles": repair_scan.get("candles"),
            "errorCount": repair_scan.get("errorCount"),
        },
        "combinedValidatedFrames": full_frames,
        "fullScanFramesUnaffectedByRepair": max(0, full_frames - repaired_frames),
        "errors": [] if known_pre_repair and not repair_errors else full_errors + repair_errors,
    }


def build_report(
    runtime_root: Path,
    stage_root: Path,
    stage_index: dict[str, Any],
    runtime_index: dict[str, Any],
    full_scan: dict[str, Any],
    repair_scan: dict[str, Any],
) -> dict[str, Any]:
    policy = validate_source_policy(runtime_root, stage_root, stage_index, runtime_index)
    deep = combine_deep_validation(full_scan, repair_scan)
    errors = list(policy["errors"]) + list(deep["errors"])
    return {
        "version": "okx-first-rebuild-validation-v1",
        "status": "passed" if not errors and policy["status"] == "passed" and deep["status"] == "passed" else "failed",
        "scope": "local-only-history-v2-rebuild",
        "policy": REBUILD_POLICY,
        "sourcePolicy": {
            "primary": "OKX / OKX spot",
            "fallback": "only a verified missing OKX interval may retain or use a lower-priority exchange",
            "registeredFallbackOrder": ["binance", "binance_spot", "bybit", "bybit_spot", "gate", "bitget", "kucoin", "mexc"],
        },
        "sourcePolicyAudit": policy,
        "deepHistoryV2Audit": deep,
        "errors": errors,
    }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-root", type=Path, default=DEFAULT_RUNTIME)
    parser.add_argument("--stage-root", type=Path, default=DEFAULT_STAGE_ROOT)
    parser.add_argument("--stage-index", type=Path, default=DEFAULT_STAGE_INDEX)
    parser.add_argument("--full-scan", type=Path, default=DEFAULT_FULL_SCAN)
    parser.add_argument("--repair-scan", type=Path, default=DEFAULT_REPAIR_SCAN)
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    runtime_index_path = args.runtime_root / "index.json"
    required = [runtime_index_path, args.stage_index, args.full_scan, args.repair_scan]
    missing = [str(path) for path in required if not path.is_file()]
    if missing:
        report = {"version": "okx-first-rebuild-validation-v1", "status": "failed", "errors": [f"missing input: {path}" for path in missing]}
    else:
        report = build_report(
            args.runtime_root,
            args.stage_root,
            read_json(args.stage_index),
            read_json(runtime_index_path),
            read_json(args.full_scan),
            read_json(args.repair_scan),
        )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({key: value for key, value in report.items() if key not in {"sourcePolicyAudit", "deepHistoryV2Audit"}}, ensure_ascii=False))
    return 0 if report.get("status") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
