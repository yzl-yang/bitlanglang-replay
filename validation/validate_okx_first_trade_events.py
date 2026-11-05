"""Run the existing full trade-event price gate against the OKX-first stage.

The formal assessment artifacts are immutable and remain bound to the old
published index.  This wrapper creates in-memory copies of the classification
and reviewed-exception bindings for the local staged index, then delegates the
actual six-timeframe candle/price checks to ``validate_full_trade_events``.
No source trade, classification, plan, or history file is modified.
"""

from __future__ import annotations

import argparse
import copy
import json
import sys
from pathlib import Path
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))

import assessment_quality_exceptions as quality_exceptions  # noqa: E402
import full_history_contract as contract  # noqa: E402
import validate_full_trade_events as event_validator  # noqa: E402


DEFAULT_TRADES = ROOT / "src" / "data" / "trades-all.assessed.json"
DEFAULT_CLASSIFICATION = ROOT / "validation" / "reports" / "full_history_classification.json"
DEFAULT_PLAN = ROOT / "validation" / "reports" / "full_history_bootstrap_plan.json"
DEFAULT_INDEX = ROOT / "validation" / "staging" / "okx-first-rebuild" / "public" / "data" / "history" / "index.json"
DEFAULT_PUBLIC_ROOT = ROOT / "validation" / "staging" / "okx-first-rebuild" / "public"
DEFAULT_EXCEPTIONS = quality_exceptions.DEFAULT_PATH
DEFAULT_REPORT = ROOT / "validation" / "reports" / "okx_first_trade_event_validation.json"


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def adapt_bindings(
    classification: dict[str, Any],
    stage_index: dict[str, Any],
    stage_index_sha256: str,
    bootstrap_plan_sha256: str,
) -> dict[str, Any]:
    """Rebind only the in-memory audit metadata to the staged history index."""

    adapted = copy.deepcopy(classification)
    inputs = adapted.setdefault("inputs", {})
    if isinstance(inputs, dict):
        inputs["indexSha256"] = stage_index_sha256
        inputs["bootstrapPlanSha256"] = bootstrap_plan_sha256
    symbols = stage_index.get("symbols") if isinstance(stage_index.get("symbols"), dict) else {}
    classified_symbols = adapted.get("symbols") if isinstance(adapted.get("symbols"), dict) else {}
    for base, record in classified_symbols.items():
        if not isinstance(record, dict) or record.get("status") != "drawable":
            continue
        symbol_record = symbols.get(base)
        if isinstance(symbol_record, dict):
            record["historyContractSha256"] = contract.history_contract_sha256(symbol_record)
    return adapted


def adapt_quality_manifest(
    manifest: dict[str, Any],
    stage_index_sha256: str,
    bootstrap_plan_sha256: str,
) -> dict[str, Any]:
    adapted = copy.deepcopy(manifest)
    inputs = adapted.get("inputs")
    if isinstance(inputs, dict):
        inputs["indexSha256"] = stage_index_sha256
        inputs["bootstrapPlanSha256"] = bootstrap_plan_sha256
    return adapted


def hybrid_public_file_resolver(stage_public_root: Path, source_public_root: Path):
    """Resolve each base to stage or original data without following links."""

    stage_history = (stage_public_root / "data" / "history").resolve()
    source_history = (source_public_root / "data" / "history").resolve()

    def resolve(_public_root: Path, file_value: Any) -> Path | None:
        if not isinstance(file_value, str) or not file_value.startswith("/data/history/"):
            return None
        relative = Path(file_value.removeprefix("/").replace("/", "\\"))
        parts = relative.parts
        if len(parts) < 4 or parts[0:2] != ("data", "history"):
            return None
        base = parts[2]
        selected_history = stage_history if (stage_history / base).is_dir() else source_history
        candidate = (selected_history / Path(*parts[2:])).resolve()
        try:
            candidate.relative_to(selected_history / base)
        except ValueError:
            return None
        return candidate

    return resolve


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", type=Path, default=DEFAULT_TRADES)
    parser.add_argument("--classification", type=Path, default=DEFAULT_CLASSIFICATION)
    parser.add_argument("--plan", type=Path, default=DEFAULT_PLAN)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--public-root", type=Path, default=DEFAULT_PUBLIC_ROOT, help="staged public root")
    parser.add_argument("--source-public-root", type=Path, default=ROOT / "public", help="original public root for non-staged symbols")
    parser.add_argument("--quality-exceptions", type=Path, default=DEFAULT_EXCEPTIONS)
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    required = [args.trades, args.classification, args.plan, args.index, args.quality_exceptions]
    missing = [str(path) for path in required if not path.is_file()]
    if missing:
        report = {"status": "failed", "errorCount": len(missing), "errors": [f"missing input: {path}" for path in missing]}
    else:
        trades = read_json(args.trades)
        stage_index = read_json(args.index)
        stage_index_sha = contract.sha256_file(args.index)
        plan = read_json(args.plan)
        plan_sha = contract.sha256_file(args.plan)
        classification = adapt_bindings(read_json(args.classification), stage_index, stage_index_sha, plan_sha)
        quality_manifest = adapt_quality_manifest(read_json(args.quality_exceptions), stage_index_sha, plan_sha)
        quality_sha = quality_exceptions.sha256_file(args.quality_exceptions)
        original_resolver = contract.resolve_public_file
        contract.resolve_public_file = hybrid_public_file_resolver(args.public_root, args.source_public_root)
        try:
            report = event_validator.validate_full_trade_events(
                trades,
                classification,
                stage_index,
                args.public_root,
                bootstrap_plan=plan,
                trades_sha256=contract.sha256_file(args.trades),
                index_sha256=stage_index_sha,
                bootstrap_plan_sha256=plan_sha,
                classification_sha256=contract.sha256_file(args.classification),
                evidence_root=ROOT,
                quality_exception_manifest=quality_manifest,
                quality_exception_sha256=quality_sha,
            )
        finally:
            contract.resolve_public_file = original_resolver
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    summary = {key: value for key, value in report.items() if key not in {"frames", "trades"}}
    print(json.dumps(summary, ensure_ascii=False))
    return 0 if report.get("status") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
