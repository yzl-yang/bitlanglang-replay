"""Rebind the published derivation receipt after a verified boundary fallback.

The 1m histories and canonical authorization remain unchanged when the
strict source-boundary fallback fills omitted higher-timeframe buckets.  The
fallback does, however, change the versioned derived frame bytes and the
history index SHA.  This one-shot command refreshes only the derived frame
receipt and its output-index binding; it never regenerates frames, changes
the canonical authorization, or accepts a different source contract.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import derive_timeframes_from_1m as derive
import formal_bound_plan
import recoverable_pair_transaction as pair_transaction


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INDEX = ROOT / "public" / "data" / "history" / "index.json"
DEFAULT_HISTORY_ROOT = DEFAULT_INDEX.parent
DEFAULT_LINEAGE = formal_bound_plan.derivation_lineage_path(ROOT)
TRANSACTION_NAME = ".history-derivation-lineage.transaction.json"
EXPECTED_COUNTS = {
    "symbolCount": 129,
    "frameCount": 774,
    "timeframeCounts": {name: 129 for name in ("1m", "5m", "15m", "1h", "4h", "1d")},
}


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _json_bytes(value: Any) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")


def _load_stable_json(path: Path, label: str) -> tuple[dict[str, Any], bytes, str]:
    before = path.stat()
    raw = path.read_bytes()
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise RuntimeError(f"{label} changed while it was read")
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ValueError(f"{label} is not UTF-8 JSON: {error}") from error
    if not isinstance(value, dict):
        raise ValueError(f"{label} root is not an object")
    return value, raw, _sha256_bytes(raw)


def _same_path(value: Any, expected: Path, label: str) -> None:
    if not isinstance(value, str) or Path(value).resolve() != expected.resolve():
        raise RuntimeError(f"{label} path is not the fixed project path")


def rebind(
    *,
    root: Path = ROOT,
    index_path: Path = DEFAULT_INDEX,
    history_root: Path = DEFAULT_HISTORY_ROOT,
    lineage_path: Path = DEFAULT_LINEAGE,
    canonical_report_path: Path | None = None,
    apply_report_path: Path | None = None,
    orchestration_path: Path | None = None,
    state_path: Path | None = None,
    bound_plan_path: Path | None = None,
) -> dict[str, Any]:
    root = root.resolve(strict=True)
    index_path = index_path.resolve(strict=True)
    history_root = history_root.resolve(strict=True)
    lineage_path = lineage_path.resolve(strict=True)
    fixed_index = (root / "public" / "data" / "history" / "index.json").resolve()
    fixed_lineage = formal_bound_plan.derivation_lineage_path(root).resolve()
    if index_path != fixed_index or lineage_path != fixed_lineage:
        raise RuntimeError("rebind requires the fixed project history index and lineage paths")
    pair_transaction.recover_pair(
        root=root,
        journal_path=lineage_path.parent / TRANSACTION_NAME,
        first_path=lineage_path,
        second_path=index_path,
    )

    index, index_raw, index_sha = _load_stable_json(index_path, "history index")
    if {
        "symbolCount": index.get("symbolCount"),
        "frameCount": index.get("frameCount"),
        "timeframeCounts": index.get("timeframeCounts"),
    } != EXPECTED_COUNTS:
        raise RuntimeError("history index is not the exact 129/774 derived surface")
    lineage, _lineage_raw, lineage_sha = _load_stable_json(lineage_path, "derivation lineage")
    if (
        lineage.get("schemaVersion") != formal_bound_plan.DERIVATION_LINEAGE_SCHEMA
        or lineage.get("status") != "passed"
        or lineage.get("published") is not True
    ):
        raise RuntimeError("existing derivation lineage is not a published pass")

    canonical = lineage.get("canonicalAuthorization")
    derivation = lineage.get("derivation")
    if not isinstance(canonical, dict) or not isinstance(derivation, dict):
        raise RuntimeError("existing derivation lineage is malformed")
    canonical_report = (canonical_report_path or formal_bound_plan.authorization_report_path(root)).resolve(strict=True)
    canonical_value, canonical_raw, canonical_sha = _load_stable_json(
        canonical_report, "canonical authorization report"
    )
    _same_path(canonical.get("path"), canonical_report, "derivation canonical authorization")
    if canonical.get("sha256") != canonical_sha:
        raise RuntimeError("canonical authorization SHA changed")
    formal_index = canonical_value.get("formalIndex")
    if not isinstance(formal_index, dict) or formal_index.get("outputSha256") != canonical.get("outputIndexSha256"):
        raise RuntimeError("canonical authorization output-index binding is malformed")
    if canonical.get("outputIndexByteLength") != formal_index.get("outputByteLength"):
        raise RuntimeError("canonical authorization output-index length is malformed")

    source_index = derivation.get("sourceIndex")
    output_index = derivation.get("outputIndex")
    code = derivation.get("code")
    frames = derivation.get("frames")
    generation_id = derivation.get("generationId")
    if not all(isinstance(value, dict) for value in (source_index, output_index, code)):
        raise RuntimeError("derivation index/code bindings are malformed")
    if not isinstance(frames, list) or len(frames) != 645:
        raise RuntimeError("existing derivation lineage does not cover 645 frames")
    _same_path(source_index.get("path"), index_path, "derivation source index")
    if source_index.get("sha256") != canonical.get("outputIndexSha256"):
        raise RuntimeError("derivation source index no longer matches canonical output")
    code_path = (root / "validation" / "derive_timeframes_from_1m.py").resolve(strict=True)
    _same_path(code.get("path"), code_path, "derivation code")
    code_size, code_sha = derive.sha256_file(code_path)
    if code.get("byteLength") != code_size or code.get("sha256") != code_sha:
        raise RuntimeError("derivation code bytes changed")
    if not isinstance(generation_id, str) or not generation_id.startswith(
        f"d{str(canonical.get('outputIndexSha256'))[:12]}-{code_sha[:12]}-"
    ):
        raise RuntimeError("existing derivation generation is not bound to canonical output/code")
    embedded = index.get("derivationLineage")
    if (
        not isinstance(embedded, dict)
        or embedded.get("schemaVersion") != formal_bound_plan.DERIVATION_LINEAGE_SCHEMA
        or embedded.get("generationId") != generation_id
        or embedded.get("canonicalAuthorizationSha256") != canonical_sha
        or embedded.get("canonicalOutputIndexSha256") != canonical.get("outputIndexSha256")
    ):
        raise RuntimeError("derived index lineage header is stale")

    # Replay the formal stage and toolchain authority before rebinding any
    # receipt.  This proves that only the post-derivation high-TF bytes/index
    # changed; the 1m staged history, plan, state and formal apply chain stay
    # exactly the same.
    authorization = formal_bound_plan.authorize_bound_plan(
        root=root,
        index_path=index_path,
        apply_report_path=(apply_report_path or root / "validation" / "reports" / "full_history_bootstrap_apply.json").resolve(),
        orchestration_path=(orchestration_path or root / "validation" / "staging" / "full-history-20260815-v13" / "orchestration-plan.json").resolve(),
        state_path=(state_path or root / "validation" / "staging" / "full-history-20260815-v13" / "orchestration-state.json").resolve(),
        bound_plan_path=(bound_plan_path or root / "validation" / "staging" / "full-history-20260815-v13" / "bound-bootstrap-plan.json").resolve(),
        verify_staged_files=True,
    )
    if authorization.index_path != index_path:
        raise RuntimeError("formal authorization index path drifted")

    frame_records = derive._frame_lineage_records(index, history_root)
    new_lineage = copy.deepcopy(lineage)
    new_lineage["generatedAt"] = datetime.now(timezone.utc).isoformat()
    new_derivation = copy.deepcopy(derivation)
    new_derivation["outputIndex"] = {
        "path": str(index_path),
        "byteLength": len(index_raw),
        "sha256": index_sha,
        "counts": copy.deepcopy(EXPECTED_COUNTS),
    }
    new_derivation["frames"] = frame_records
    new_lineage["derivation"] = new_derivation
    lineage_payload = _json_bytes(new_lineage)
    if index_path.read_bytes() != index_raw:
        raise RuntimeError("history index changed before lineage publication")
    if _sha256_bytes(canonical_report.read_bytes()) != canonical_sha:
        raise RuntimeError("canonical authorization changed before lineage publication")
    pair_transaction.publish_pair(
        root=root,
        journal_path=lineage_path.parent / TRANSACTION_NAME,
        first_path=lineage_path,
        first_payload=lineage_payload,
        second_path=index_path,
        second_payload=index_raw,
        transaction_name="history-derivation-lineage-rebind-after-boundary-fallback",
        second_expected_current={"byteLength": len(index_raw), "sha256": index_sha},
    )
    return {
        "status": "passed",
        "canonicalAuthorizationSha256": canonical_sha,
        "canonicalOutputIndexSha256": canonical.get("outputIndexSha256"),
        "inputIndexSha256": index_sha,
        "inputIndexByteLength": len(index_raw),
        "lineageSha256Before": lineage_sha,
        "lineageSha256After": _sha256_bytes(lineage_payload),
        "generationId": generation_id,
        "frameCount": len(frame_records),
    }


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, default=ROOT)
    parser.add_argument("--index", type=Path, default=DEFAULT_INDEX)
    parser.add_argument("--history-root", type=Path, default=DEFAULT_HISTORY_ROOT)
    parser.add_argument("--lineage", type=Path, default=DEFAULT_LINEAGE)
    args = parser.parse_args(argv)
    result = rebind(
        root=args.project_root,
        index_path=args.index,
        history_root=args.history_root,
        lineage_path=args.lineage,
    )
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
