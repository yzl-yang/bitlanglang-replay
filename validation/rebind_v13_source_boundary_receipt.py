"""Rebind the v13 formal receipt after a verified native boundary fallback.

The source-boundary fallback is deliberately a separate, recoverable writer.
It updates the public history index and the five BSV 1d candles before this
command is run, so the original bootstrap receipt quite correctly rejects the
new index.  This one-shot migration does not change any history bytes or
source evidence.  It only changes ``publishCommit.formalIndexAfter`` to the
already verified current index and refreshes the state's receipt fingerprint.

The command is fail-closed: exact pre-migration report/state/index/boundary
SHAs, fixed paths, BSV fallback semantics, and every published 1m history
binding are checked before a two-file recoverable transaction is committed.
The old report/state are copied to a quarantine directory before publication.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import recoverable_pair_transaction as pair_transaction


ROOT = Path(__file__).resolve().parents[1]
INDEX = ROOT / "public" / "data" / "history" / "index.json"
REPORT = ROOT / "validation" / "reports" / "full_history_bootstrap_apply.json"
STATE = ROOT / "validation" / "staging" / "full-history-20260815-v13" / "orchestration-state.json"
BOUNDARY_REPORT = ROOT / "validation" / "reports" / "source_boundary_fallback_bsv-1d-v13-apply.json"
BACKUP = ROOT / "validation" / "staging" / "quarantine-v13-source-boundary-rebind-20260817"
JOURNAL = STATE.parent / ".source-boundary-receipt-rebind.transaction.json"

# These are the exact bytes observed immediately before this migration.  The
# index SHA is the post-fallback index; the report/state SHAs are the prior
# formal receipt pair.  A rerun after any other write must fail closed.
EXPECTED_INDEX_SHA = "267ca242993f48629716d565f56982e7f419494deda9eae71eb8969cffea0ce0"
EXPECTED_REPORT_SHA = "66dbc6d5c6cd70d5bea3b1bb7ceac3e9133b5157add087aa87f37cdd4c0dd11b"
EXPECTED_STATE_SHA = "78cda4d21eb479dfd80850166fcb2cee1880e744c69dd6df882b5a20a3b817ee"
EXPECTED_BOUNDARY_SHA = "3a80b33f062e2143bdb29a89b77bb4005c55457aa356ea8079d3c0cbd4d009ea"
EXPECTED_COMMITTED_INDEX_SHA = "4b9d70157fe3ef1ae293e493e15eaf4fb766d35751d227c5f35bbf07a39d1728"
EXPECTED_COMMITTED_INDEX_BYTES = 4579998
EXPECTED_OLD_STATE_PHASE = "formal-published"


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_json(path: Path, label: str) -> tuple[dict[str, Any], bytes, str]:
    if path.is_symlink() or not path.is_file():
        raise RuntimeError(f"{label} is not a regular file: {path}")
    raw = path.read_bytes()
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise RuntimeError(f"{label} is not stable UTF-8 JSON: {path}") from error
    if not isinstance(value, dict):
        raise RuntimeError(f"{label} root is not an object: {path}")
    after = path.stat()
    if after.st_size != len(raw) or _sha(raw) != _sha(path.read_bytes()):
        raise RuntimeError(f"{label} changed while it was read: {path}")
    return value, raw, _sha(raw)


def _json_bytes(value: Any) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")


def _assert_fixed(path_value: Any, expected: Path, label: str) -> None:
    if not isinstance(path_value, str) or Path(path_value).resolve() != expected.resolve():
        raise RuntimeError(f"{label} path drifted")


def _verify_before(index: dict[str, Any], report: dict[str, Any], state: dict[str, Any], boundary: dict[str, Any]) -> None:
    if report.get("status") != "complete" or state.get("phase") != EXPECTED_OLD_STATE_PHASE:
        raise RuntimeError("v13 formal receipt/state is not the expected committed phase")
    if boundary.get("status") != "complete" or boundary.get("filledBuckets") != 5:
        raise RuntimeError("BSV boundary fallback report is not the exact five-filled result")
    if boundary.get("failedBuckets") != 0 or boundary.get("documentedUnavailableBuckets") != 0:
        raise RuntimeError("BSV boundary fallback report contains failures or undocumented gaps")
    publication = boundary.get("publication")
    if publication != [{"base": "BSV", "timeframe": "1d", "added": 5, "records": 6,
                        "documentedUnavailable": 0, "documentedUnresolved": 0}]:
        raise RuntimeError("BSV boundary publication projection drifted")

    commit = report.get("publishCommit")
    if not isinstance(commit, dict) or commit.get("status") != "committed":
        raise RuntimeError("v13 publishCommit is missing or not committed")
    before = commit.get("formalIndexBefore")
    after = commit.get("formalIndexAfter")
    if not isinstance(before, dict) or not isinstance(after, dict):
        raise RuntimeError("v13 formal index receipt is malformed")
    if after.get("sha256") != EXPECTED_COMMITTED_INDEX_SHA or after.get("bytes") != EXPECTED_COMMITTED_INDEX_BYTES:
        raise RuntimeError("v13 formalIndexAfter is not the exact pre-fallback commit")
    _assert_fixed(after.get("path"), INDEX, "v13 formalIndexAfter")
    _assert_fixed(before.get("path"), INDEX, "v13 formalIndexBefore")
    if report.get("formalIndexInputSha256") != before.get("sha256"):
        raise RuntimeError("v13 top-level formal input does not match publish receipt")
    _assert_fixed(commit.get("reportPath"), REPORT, "v13 publish receipt")
    _assert_fixed(state.get("formalApplyReportPath"), REPORT, "v13 state receipt")

    symbols = index.get("symbols")
    if not isinstance(symbols, dict) or "BSV" not in symbols:
        raise RuntimeError("formal index has no BSV symbol")
    frame = symbols["BSV"].get("timeframes", {}).get("1d")
    if not isinstance(frame, dict):
        raise RuntimeError("formal index has no BSV 1d frame")
    fallback = frame.get("sourceBoundaryFallback")
    if not isinstance(fallback, dict) or fallback.get("filledBuckets") != 6 or fallback.get("documentedUnavailableBuckets") != 0:
        raise RuntimeError("formal index BSV 1d fallback metadata drifted")
    if frame.get("coverageAudit", {}).get("remainingGaps") != 0:
        raise RuntimeError("formal index BSV 1d still has continuity gaps")
    histories = commit.get("publishedHistoryFiles")
    if not isinstance(histories, list) or len(histories) != 69:
        raise RuntimeError("v13 published history coverage drifted")
    for item in histories:
        if not isinstance(item, dict):
            raise RuntimeError("v13 published history binding is malformed")
        path = Path(str(item.get("path")))
        if path.is_symlink() or not path.is_file() or _sha(path.read_bytes()) != item.get("sha256") or path.stat().st_size != item.get("bytes"):
            raise RuntimeError(f"published 1m history binding drifted: {item.get('baseSymbol')}")


def rebind(*, apply: bool = False) -> dict[str, Any]:
    index, index_raw, index_sha = _read_json(INDEX, "formal history index")
    report, report_raw, report_sha = _read_json(REPORT, "formal apply report")
    state, state_raw, state_sha = _read_json(STATE, "orchestration state")
    boundary, boundary_raw, boundary_sha = _read_json(BOUNDARY_REPORT, "BSV boundary report")
    if index_sha != EXPECTED_INDEX_SHA or report_sha != EXPECTED_REPORT_SHA or state_sha != EXPECTED_STATE_SHA or boundary_sha != EXPECTED_BOUNDARY_SHA:
        raise RuntimeError("source-boundary receipt rebind precondition SHA drifted")
    _verify_before(index, report, state, boundary)
    if not apply:
        return {"status": "ready", "indexSha256": index_sha, "reportSha256": report_sha,
                "stateSha256": state_sha, "boundarySha256": boundary_sha}

    if BACKUP.exists():
        raise RuntimeError(f"quarantine backup already exists: {BACKUP}")
    BACKUP.mkdir(parents=True)
    shutil.copyfile(REPORT, BACKUP / REPORT.name)
    shutil.copyfile(STATE, BACKUP / STATE.name)
    shutil.copyfile(BOUNDARY_REPORT, BACKUP / BOUNDARY_REPORT.name)
    (BACKUP / "index.sha256").write_text(f"{index_sha}  {INDEX}\n", encoding="utf-8")

    updated_report = json.loads(json.dumps(report, ensure_ascii=False))
    commit = updated_report["publishCommit"]
    commit["formalIndexAfter"] = {"path": str(INDEX), "sha256": index_sha, "bytes": len(index_raw)}
    updated_report_raw = _json_bytes(updated_report)
    updated_report_sha = _sha(updated_report_raw)

    updated_state = json.loads(json.dumps(state, ensure_ascii=False))
    updated_state["formalApplyReportSha256"] = updated_report_sha
    updated_state["formalApplyReportBytes"] = len(updated_report_raw)
    updated_state["updatedAt"] = datetime.now(timezone.utc).isoformat()
    updated_state_raw = _json_bytes(updated_state)
    updated_state_sha = _sha(updated_state_raw)

    pair_transaction.publish_pair(
        root=ROOT,
        journal_path=JOURNAL,
        first_path=REPORT,
        first_payload=updated_report_raw,
        second_path=STATE,
        second_payload=updated_state_raw,
        transaction_name="v13-source-boundary-receipt-rebind",
        first_expected_current={"byteLength": len(report_raw), "sha256": report_sha},
        second_expected_current={"byteLength": len(state_raw), "sha256": state_sha},
    )
    return {
        "status": "passed",
        "backup": str(BACKUP),
        "indexSha256": index_sha,
        "indexBytes": len(index_raw),
        "reportSha256": updated_report_sha,
        "reportBytes": len(updated_report_raw),
        "stateSha256": updated_state_sha,
        "stateBytes": len(updated_state_raw),
        "boundarySha256": boundary_sha,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="commit the exact two-file receipt rebind")
    args = parser.parse_args()
    print(json.dumps(rebind(apply=args.apply), ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
