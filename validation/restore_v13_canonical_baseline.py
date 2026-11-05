"""Restore the exact v13 129/439 canonical boundary before re-derivation.

The boundary fallback belongs after canonicalization and before the final
derivation-lineage rebind.  This one-shot recovery returns the three formal
files and the two downstream receipts to the already quarantined, SHA-bound
pre-boundary state.  It never touches a 1m history file and uses only the
recoverable pair transaction for each replacement pair.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import shutil
from pathlib import Path

import recoverable_pair_transaction as pair_transaction


ROOT = Path(__file__).resolve().parents[1]
INDEX = ROOT / "public" / "data" / "history" / "index.json"
REPORT = ROOT / "validation" / "reports" / "full_history_bootstrap_apply.json"
STATE = ROOT / "validation" / "staging" / "full-history-20260815-v13" / "orchestration-state.json"
CANONICAL = ROOT / "validation" / "reports" / "post_publish_history_canonicalization.json"
LINEAGE = ROOT / "validation" / "reports" / "history_derivation_lineage.json"
QUARANTINE = ROOT / "validation" / "staging" / "quarantine-v13-source-boundary-rebind-20260817"
BASELINE_INDEX = ROOT / "validation" / "staging" / "quarantine-v13-publishcommit-null-20260816" / "index.json"
BASELINE_REPORT = QUARANTINE / REPORT.name
BASELINE_STATE = QUARANTINE / STATE.name
BASELINE_CANONICAL = QUARANTINE / "post_publish_history_canonicalization.before-recanonicalize.json"
BASELINE_LINEAGE = QUARANTINE / "history_derivation_lineage.before-recanonicalize.json"

CURRENT_INDEX_SHA = "267ca242993f48629716d565f56982e7f419494deda9eae71eb8969cffea0ce0"
CURRENT_REPORT_SHA = "4410916d2ab79f88b8f2dfec63859c238acd07f6ba2ec5b3f4cce3233519e4a2"
CURRENT_STATE_SHA = "d36ef7f9f17b25f1d82682a94e1a2939fdf0ea98afe1a8ba5fa1b16466dba4c4"
CURRENT_CANONICAL_SHA = "ff452d0ee51b72c354fba649cdb2f8bac334f2daeb36da18c345ed3b2b4c3252"
CURRENT_LINEAGE_SHA = "e0b14dfacfb821b7b1eb47b8e43aa7de4a65b8c68e0f1aaa0d19a369169975a3"
BASELINE_INDEX_SHA = "4b9d70157fe3ef1ae293e493e15eaf4fb766d35751d227c5f35bbf07a39d1728"
BASELINE_INDEX_BYTES = 4579998


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _stable(path: Path, label: str) -> tuple[Any, bytes, str]:
    if path.is_symlink() or not path.is_file():
        raise RuntimeError(f"{label} is not a regular file: {path}")
    raw = path.read_bytes()
    value = json.loads(raw.decode("utf-8"))
    if _sha(raw) != _sha(path.read_bytes()):
        raise RuntimeError(f"{label} changed while reading: {path}")
    return value, raw, _sha(raw)


def _json_compact(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _json_pretty(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")


def _copy_backup(path: Path, backup_root: Path) -> None:
    target = backup_root / path.name
    if target.exists():
        raise RuntimeError(f"baseline quarantine already contains {target}")
    shutil.copyfile(path, target)


def restore(*, apply: bool = False) -> dict[str, object]:
    current_values: dict[Path, tuple[object, bytes, str]] = {}
    for path, label in (
        (INDEX, "current index"),
        (REPORT, "current apply report"),
        (STATE, "current state"),
        (CANONICAL, "current canonical report"),
        (LINEAGE, "current lineage"),
    ):
        current_values[path] = _stable(path, label)
    expected = {
        INDEX: CURRENT_INDEX_SHA,
        REPORT: CURRENT_REPORT_SHA,
        STATE: CURRENT_STATE_SHA,
        CANONICAL: CURRENT_CANONICAL_SHA,
        LINEAGE: CURRENT_LINEAGE_SHA,
    }
    for path, (_, _, digest) in current_values.items():
        if digest != expected[path]:
            raise RuntimeError(f"current precondition SHA drifted: {path}")

    baseline_index_value, baseline_index_raw, baseline_index_source_sha = _stable(
        BASELINE_INDEX, "quarantined canonical index"
    )
    if baseline_index_source_sha != "68b110488076b928c0cb512909ef1148612896913b7cb8bf0975c4d2a990560c":
        raise RuntimeError("quarantined canonical index SHA drifted")
    baseline_report_value, baseline_report_raw, baseline_report_sha = _stable(BASELINE_REPORT, "quarantined apply report")
    baseline_state_value, baseline_state_raw, baseline_state_sha = _stable(BASELINE_STATE, "quarantined state")
    baseline_canonical_value, baseline_canonical_raw, baseline_canonical_sha = _stable(BASELINE_CANONICAL, "quarantined canonical report")
    baseline_lineage_value, baseline_lineage_raw, baseline_lineage_sha = _stable(BASELINE_LINEAGE, "quarantined lineage")
    if baseline_report_sha != "66dbc6d5c6cd70d5bea3b1bb7ceac3e9133b5157add087aa87f37cdd4c0dd11b":
        raise RuntimeError("quarantined apply report SHA drifted")
    if baseline_state_sha != "78cda4d21eb479dfd80850166fcb2cee1880e744c69dd6df882b5a20a3b817ee":
        raise RuntimeError("quarantined state SHA drifted")
    if baseline_canonical_sha != "3b8b44aa53848b07a5f2e0cc16d88a19c27f2ecba32a22d0e473a7ede14bf537":
        raise RuntimeError("quarantined canonical report SHA drifted")
    if baseline_lineage_sha != "e0b14dfacfb821b7b1eb47b8e43aa7de4a65b8c68e0f1aaa0d19a369169975a3":
        raise RuntimeError("quarantined lineage SHA drifted")

    commit = baseline_report_value.get("publishCommit")
    if not isinstance(commit, dict) or commit.get("transactionId") != "306b348822386ec067f211a94f8f081ad73f061bc23e504ae193c9dd8b952c6e":
        raise RuntimeError("quarantined publish transaction drifted")
    for item in commit.get("publishedHistoryFiles", []):
        if not isinstance(item, dict):
            raise RuntimeError("quarantined published history set is malformed")

    # The quarantine index is the exact pre-migration canonical 439 surface.
    # Only the transaction-id fields are upgraded, reproducing the known
    # committed formal index SHA without touching candle or source metadata.
    candidate_index = copy.deepcopy(baseline_index_value)
    for item in commit["publishedHistoryFiles"]:
        base = str(item["baseSymbol"])
        frame = candidate_index["symbols"][base]["timeframes"]["1m"]
        frame["bootstrapApply"]["transactionId"] = commit["transactionId"]
        frame["coverageAudit"]["bootstrapPublishTransactionId"] = commit["transactionId"]
    candidate_index_raw = _json_compact(candidate_index)
    if _sha(candidate_index_raw) != BASELINE_INDEX_SHA or len(candidate_index_raw) != BASELINE_INDEX_BYTES:
        raise RuntimeError("reconstructed canonical 439 index does not match the committed SHA")

    if not apply:
        return {"status": "ready", "baselineIndexSha256": BASELINE_INDEX_SHA, "baselineReportSha256": baseline_report_sha,
                "baselineStateSha256": baseline_state_sha, "baselineCanonicalSha256": baseline_canonical_sha,
                "baselineLineageSha256": baseline_lineage_sha}

    if QUARANTINE.exists() and any((QUARANTINE / name).exists() for name in (
        "index.before-canonical-baseline.json", "full_history_bootstrap_apply.before-canonical-baseline.json",
        "orchestration-state.before-canonical-baseline.json", "post_publish_history_canonicalization.before-canonical-baseline.json",
        "history_derivation_lineage.before-canonical-baseline.json")):
        raise RuntimeError("canonical-baseline backup already exists")
    QUARANTINE.mkdir(parents=True, exist_ok=True)
    for path, name in (
        (INDEX, "index.before-canonical-baseline.json"),
        (REPORT, "full_history_bootstrap_apply.before-canonical-baseline.json"),
        (STATE, "orchestration-state.before-canonical-baseline.json"),
        (CANONICAL, "post_publish_history_canonicalization.before-canonical-baseline.json"),
        (LINEAGE, "history_derivation_lineage.before-canonical-baseline.json"),
    ):
        shutil.copyfile(path, QUARANTINE / name)

    # First restore the report/state pair, then atomically move the index and
    # the same state bytes together.  The intermediate state is fail-closed;
    # every pair has its own durable recovery journal.
    pair_transaction.publish_pair(
        root=ROOT,
        journal_path=ROOT / "validation" / "reports" / ".restore-v13-formal-pair.transaction.json",
        first_path=REPORT,
        first_payload=baseline_report_raw,
        second_path=STATE,
        second_payload=baseline_state_raw,
        transaction_name="restore-v13-formal-report-state-baseline",
        first_expected_current={"byteLength": current_values[REPORT][1].__len__(), "sha256": CURRENT_REPORT_SHA},
        second_expected_current={"byteLength": current_values[STATE][1].__len__(), "sha256": CURRENT_STATE_SHA},
    )
    pair_transaction.publish_pair(
        root=ROOT,
        journal_path=ROOT / "validation" / "reports" / ".restore-v13-index-state.transaction.json",
        first_path=INDEX,
        first_payload=candidate_index_raw,
        second_path=STATE,
        second_payload=baseline_state_raw,
        transaction_name="restore-v13-canonical-index-state-baseline",
        first_expected_current={"byteLength": current_values[INDEX][1].__len__(), "sha256": CURRENT_INDEX_SHA},
        second_expected_current={"byteLength": len(baseline_state_raw), "sha256": baseline_state_sha},
    )
    pair_transaction.publish_pair(
        root=ROOT,
        journal_path=ROOT / "validation" / "reports" / ".restore-v13-canonical-lineage.transaction.json",
        first_path=CANONICAL,
        first_payload=baseline_canonical_raw,
        second_path=LINEAGE,
        second_payload=baseline_lineage_raw,
        transaction_name="restore-v13-canonical-lineage-baseline",
        first_expected_current={"byteLength": len(current_values[CANONICAL][1]), "sha256": CURRENT_CANONICAL_SHA},
        second_expected_current={"byteLength": len(current_values[LINEAGE][1]), "sha256": CURRENT_LINEAGE_SHA},
    )
    return {"status": "passed", "baselineIndexSha256": BASELINE_INDEX_SHA, "baselineIndexBytes": len(candidate_index_raw),
            "baselineReportSha256": baseline_report_sha, "baselineStateSha256": baseline_state_sha,
            "baselineCanonicalSha256": baseline_canonical_sha, "baselineLineageSha256": baseline_lineage_sha}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    print(json.dumps(restore(apply=args.apply), ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
