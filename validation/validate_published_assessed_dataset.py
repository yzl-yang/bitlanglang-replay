"""Prove that the frontend publication source is the assessed 4,808-trade bundle.

This is a validation-only gate.  It never copies or overwrites the imported
trade bundle; publication must be implemented separately and transactionally.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
SCHEMA_VERSION = "published-assessed-dataset-validation-v1"
DEFAULT_CANDIDATE = ROOT / "validation" / "staging" / "trades-all.assessed.json"
DEFAULT_MANIFEST = ROOT / "validation" / "staging" / "trades-all.assessed.manifest.json"
DEFAULT_PUBLISHED = ROOT / "src" / "data" / "trades-all.assessed.json"
DEFAULT_OUTPUT = ROOT / "validation" / "reports" / "published_assessed_dataset_validation.json"
ASSESSED_SCOPES = {
    "curated_history_validated",
    "full_history_validated",
    "full_history_unavailable",
}


def fingerprint(path: Path) -> dict[str, Any]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while block := handle.read(4 * 1024 * 1024):
            size += len(block)
            digest.update(block)
    return {"file": str(path.resolve()), "byteLength": size, "sha256": digest.hexdigest()}


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _canonical_sha(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def validate_publication(candidate: Path, manifest: Path, published: Path) -> dict[str, Any]:
    errors: list[str] = []
    records: dict[str, dict[str, Any]] = {}
    payloads: dict[str, Any] = {}
    for label, path in (("candidate", candidate), ("assessmentManifest", manifest), ("published", published)):
        if not path.is_file():
            errors.append(f"required {label} file is missing: {path}")
            continue
        if path.is_symlink():
            errors.append(f"{label} must not be a symlink: {path}")
            continue
        records[label] = fingerprint(path)
        try:
            payloads[label] = _read_json(path)
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            errors.append(f"{label} is not valid UTF-8 JSON: {error}")

    candidate_payload = payloads.get("candidate")
    manifest_payload = payloads.get("assessmentManifest")
    published_payload = payloads.get("published")
    trades = candidate_payload.get("trades") if isinstance(candidate_payload, dict) else None
    assessment = (
        candidate_payload.get("datasetManifest", {}).get("assessment")
        if isinstance(candidate_payload, dict)
        and isinstance(candidate_payload.get("datasetManifest"), dict)
        else None
    )
    if (
        not isinstance(candidate_payload, dict)
        or candidate_payload.get("version") != "trades-all-v1"
        or candidate_payload.get("tradeCount") != 4_808
        or not isinstance(trades, list)
        or len(trades) != 4_808
    ):
        errors.append("candidate is not the exact 4,808-trade schema")
    elif not isinstance(assessment, dict) or assessment.get("schemaVersion") != "full-trade-assessment-v1":
        errors.append("candidate has no full-trade assessment binding")
    else:
        remaining = [
            str(trade.get("canonicalKey"))
            for trade in trades
            if not isinstance(trade, dict) or trade.get("dataScopeStatus") not in ASSESSED_SCOPES
        ]
        if remaining:
            errors.append(
                f"candidate still has {len(remaining)} unassessed/unknown trade scopes: "
                + ", ".join(remaining[:10])
            )

    if not isinstance(manifest_payload, dict):
        errors.append("assessment manifest root is not an object")
    else:
        candidate_record = records.get("candidate", {})
        if manifest_payload.get("schemaVersion") != "full-trade-assessment-v1":
            errors.append("assessment manifest schemaVersion is invalid")
        if manifest_payload.get("status") != "complete":
            errors.append("assessment manifest is not complete")
        if manifest_payload.get("outputSha256") != candidate_record.get("sha256"):
            errors.append("assessment manifest does not bind the exact candidate bytes")
        if manifest_payload.get("outputByteLength") != candidate_record.get("byteLength"):
            errors.append("assessment manifest candidate byte length is stale")
        if isinstance(candidate_payload, dict) and manifest_payload.get("outputJsonSha256") != _canonical_sha(candidate_payload):
            errors.append("assessment manifest does not bind the candidate JSON value")

    candidate_record = records.get("candidate")
    published_record = records.get("published")
    if candidate_record is not None and published_record is not None:
        if (
            candidate_record["byteLength"],
            candidate_record["sha256"],
        ) != (
            published_record["byteLength"],
            published_record["sha256"],
        ):
            errors.append(
                "frontend publication source differs from the assessed candidate; "
                "a separate publish-assessed-dataset integration is required"
            )
        elif candidate_payload != published_payload:
            errors.append("published JSON value differs despite its recorded byte fingerprint")

    return {
        "schemaVersion": SCHEMA_VERSION,
        "status": "passed" if not errors else "failed",
        "candidate": records.get("candidate"),
        "assessmentManifest": records.get("assessmentManifest"),
        "published": records.get("published"),
        "errorCount": len(errors),
        "errors": errors,
    }


def atomic_write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=Path, default=DEFAULT_CANDIDATE)
    parser.add_argument("--assessment-manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--published", type=Path, default=DEFAULT_PUBLISHED)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    report = validate_publication(args.candidate, args.assessment_manifest, args.published)
    atomic_write_json(args.output, report)
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
