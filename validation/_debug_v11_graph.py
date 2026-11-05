import copy
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "validation"))
import api_repair_v9_contract as v9  # noqa: E402
import orchestrate_full_history_stage as o  # noqa: E402


def main() -> None:
    stage = ROOT / "validation" / "staging" / "full-history-20260815-v11"
    orch_path = stage / "orchestration-plan.json"
    state_path = stage / "orchestration-state.json"
    orch, state = o._load_runtime(orch_path, state_path, read_only=True)
    index, _, _ = o._stable_read_json_binding(
        Path(orch["staging"]["indexPath"]),
        label="debug stage index",
        root=stage,
    )
    source, source_file = o._v9_bound_evidence(
        ROOT / "validation" / "evidence" / "v9-repair-source-overrides-20260815-retry02" / "report.json",
        "8e6509b69ba02f9e67b4e07d1aff0d022a992188b7540b805bf55269a30e9e87",
        label="debug source",
        expected_schema=v9.SOURCE_OVERRIDE_REPORT_ENVELOPE_SCHEMA,
    )
    business, business_file = o._v9_bound_evidence(
        ROOT / "validation" / "evidence" / "v9-ton-business-unavailable-20260815-retry01" / "report.json",
        "fca19ffc4acce549740a704558d2e9596202c7ff620051203ebcf601dfafa528",
        label="debug business",
        expected_schema=v9.BUSINESS_UNAVAILABLE_REPORT_SCHEMA,
    )
    old = v9.validate_v9_contract_graph

    def wrapped(contract, discovery, orchestration, source_report, business_report):
        try:
            return old(contract, discovery, orchestration, source_report, business_report)
        except Exception as exc:
            print("VALIDATION_ERROR", type(exc).__name__, str(exc), flush=True)
            actions = {str(x["baseSymbol"]): x for x in discovery.get("actions", []) if x.get("status") == "ready"}
            effective = {
                base: next(
                    item["effectiveSourceSegments"]
                    for item in contract["frameAudits"]
                    if item["baseSymbol"] == base
                )
                for base in actions
            }
            expected = []
            for gap in contract["actionableGaps"]:
                expected.extend(v9._split_gap(str(gap["baseSymbol"]), gap, effective[str(gap["baseSymbol"])], orchestration))
            expected.sort(key=lambda x: (x["baseSymbol"], int(x["startMs"]), int(x["endExclusiveMs"]), x["sourcePieceId"]))
            actual = contract.get("sourcePieces", [])
            print("PIECE_LENS", len(expected), len(actual), flush=True)
            for i, (left, right) in enumerate(zip(expected, actual)):
                if left != right:
                    print("FIRST_DIFF", i, left.get("baseSymbol"), left.get("startMs"), flush=True)
                    print("EXPECTED", json.dumps(left, sort_keys=True), flush=True)
                    print("ACTUAL", json.dumps(right, sort_keys=True), flush=True)
                    print("KEY_DIFF", json.dumps({k: [left.get(k), right.get(k)] for k in set(left) | set(right) if left.get(k) != right.get(k)}, sort_keys=True), flush=True)
                    break
            raise

    v9.validate_v9_contract_graph = wrapped
    try:
        contract = o._build_v9_contract_current(
            orch,
            state,
            state_path,
            index,
            pre_plan_state_sha256=o._stable_read_json_binding(
                state_path,
                label="debug state",
                root=stage,
            )[1],
            source_override_evidence=source,
            source_override_file=source_file,
            business_unavailable_evidence=business,
            business_unavailable_file=business_file,
        )
        print("PASS", contract["counts"], flush=True)
    except Exception as exc:
        print("FINAL_ERROR", type(exc).__name__, str(exc), flush=True)
        raise


if __name__ == "__main__":
    main()
