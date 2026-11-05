"""One-shot, recoverable repair of the v13 publish receipt's API contract field.

The v13 bootstrap transaction was committed with the v9 API contract correctly
embedded in every frame, but the top-level publishCommit field was null because
the permission builder read the legacy context key.  This script changes only
the already-committed receipt/index/state metadata; it never touches candle
history bytes.  It is intentionally guarded by the exact pre-migration SHA
and shape so it cannot be reused accidentally.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
INDEX = ROOT / "public" / "data" / "history" / "index.json"
REPORT = ROOT / "validation" / "reports" / "full_history_bootstrap_apply.json"
STATE = ROOT / "validation" / "staging" / "full-history-20260815-v13" / "orchestration-state.json"
BACKUP = ROOT / "validation" / "staging" / "quarantine-v13-publishcommit-null-20260816"

EXPECTED_INDEX_SHA = "68b110488076b928c0cb512909ef1148612896913b7cb8bf0975c4d2a990560c"
EXPECTED_REPORT_SHA = "f53af24d0680c49005afd8fbf14593fc2d80054aecbc9f5931cc9a10fd222f62"
EXPECTED_STATE_SHA = "f83abc261e1cef0a7dd30de8f380b025acfb2b0d0be4fe0af327e0502ab19db6"
EXPECTED_OLD_TX = "0dbd23d477dce8608810dd2b2dcf0a93aecb1a1f25bb59f26b69edf8e3f871a4"


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def canonical_sha(value: object) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return sha(raw)


def load(path: Path) -> tuple[dict, bytes]:
    raw = path.read_bytes()
    value = json.loads(raw.decode("utf-8"))
    if not isinstance(value, dict):
        raise RuntimeError(f"not an object: {path}")
    return value, raw


def atomic_json(path: Path, value: dict) -> bytes:
    raw = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    temporary = path.with_name(path.name + ".v13-publishcommit-fix.tmp")
    if temporary.exists():
        raise RuntimeError(f"temporary output already exists: {temporary}")
    temporary.write_bytes(raw)
    os.replace(temporary, path)
    return raw


def main() -> None:
    for path in (INDEX, REPORT, STATE):
        if path.is_symlink() or not path.is_file():
            raise RuntimeError(f"target is not a regular file: {path}")
    index, index_raw = load(INDEX)
    report, report_raw = load(REPORT)
    state, state_raw = load(STATE)
    if sha(index_raw) != EXPECTED_INDEX_SHA:
        raise RuntimeError("formal index precondition SHA drifted")
    if sha(report_raw) != EXPECTED_REPORT_SHA:
        raise RuntimeError("apply report precondition SHA drifted")
    if sha(state_raw) != EXPECTED_STATE_SHA:
        raise RuntimeError("state precondition SHA drifted")
    if BACKUP.exists():
        raise RuntimeError(f"backup directory already exists: {BACKUP}")
    BACKUP.mkdir(parents=True)
    for path in (INDEX, REPORT, STATE):
        shutil.copyfile(path, BACKUP / path.name)

    commit = report.get("publishCommit")
    evidence = report.get("apiRepairEvidence")
    if not isinstance(commit, dict) or not isinstance(evidence, dict):
        raise RuntimeError("v13 report lacks publishCommit/apiRepairEvidence")
    if commit.get("transactionId") != EXPECTED_OLD_TX:
        raise RuntimeError("unexpected old transaction id")
    contract_sha = evidence.get("contractSha256")
    if not isinstance(contract_sha, str) or len(contract_sha) != 64:
        raise RuntimeError("API evidence contract SHA is malformed")
    if commit.get("apiRepairContractSha256") is not None:
        raise RuntimeError("publishCommit was already repaired")

    histories = commit.get("publishedHistoryFiles")
    if not isinstance(histories, list) or len(histories) != 69:
        raise RuntimeError("unexpected published-history coverage")
    seed = {
        "schemaVersion": "full-history-bootstrap-permission-v1",
        "plan": commit["plan"],
        "formalIndexBefore": commit["formalIndexBefore"],
        "reportPath": commit["reportPath"],
        "historyDestinations": [item["path"] for item in histories],
        "apiRepairContractSha256": contract_sha,
    }
    new_tx = canonical_sha(seed)
    if new_tx == EXPECTED_OLD_TX:
        raise RuntimeError("transaction id did not change")

    symbols = index.get("symbols")
    if not isinstance(symbols, dict):
        raise RuntimeError("formal index symbols are malformed")
    bases = []
    for item in histories:
        base = str(item.get("baseSymbol") or "").upper()
        bases.append(base)
        frame = symbols.get(base, {}).get("timeframes", {}).get("1m")
        if not isinstance(frame, dict):
            raise RuntimeError(f"published frame missing: {base}")
        apply = frame.get("bootstrapApply")
        audit = frame.get("coverageAudit")
        if not isinstance(apply, dict) or not isinstance(audit, dict):
            raise RuntimeError(f"published frame metadata missing: {base}")
        if apply.get("transactionId") != EXPECTED_OLD_TX or audit.get("bootstrapPublishTransactionId") != EXPECTED_OLD_TX:
            raise RuntimeError(f"published frame transaction precondition drifted: {base}")
        apply["transactionId"] = new_tx
        audit["bootstrapPublishTransactionId"] = new_tx
    if len(set(bases)) != 69:
        raise RuntimeError("published bases are not unique")

    commit["apiRepairContractSha256"] = contract_sha
    commit["transactionId"] = new_tx
    index_raw_after = atomic_json(INDEX, index)
    commit["formalIndexAfter"] = {
        "path": commit["formalIndexAfter"]["path"],
        "sha256": sha(index_raw_after),
        "bytes": len(index_raw_after),
    }
    report_raw_after = atomic_json(REPORT, report)
    state["formalApplyReportSha256"] = sha(report_raw_after)
    state["formalApplyReportBytes"] = len(report_raw_after)
    state["updatedAt"] = datetime.now(timezone.utc).isoformat()
    state_raw_after = atomic_json(STATE, state)
    print(json.dumps({
        "backup": str(BACKUP),
        "transactionId": new_tx,
        "indexSha256": sha(index_raw_after),
        "indexBytes": len(index_raw_after),
        "reportSha256": sha(report_raw_after),
        "reportBytes": len(report_raw_after),
        "stateSha256": sha(state_raw_after),
        "stateBytes": len(state_raw_after),
        "bases": len(bases),
    }, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
