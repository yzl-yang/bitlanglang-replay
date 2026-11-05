"""Fail-closed production gate for the lazy full-trade JSON asset.

The assessed publication bundle is intentionally large and must remain a
separately fetched Vite asset.  This validator binds the emitted bytes to that
exact published candidate,
checks the HTML/manifest dependency relationship, and rejects evidence that
the full payload leaked back into JavaScript or CSS.
"""

from __future__ import annotations

import argparse
import hashlib
from html.parser import HTMLParser
import json
import re
from pathlib import Path, PurePosixPath
from typing import Any, Iterable
from urllib.parse import unquote, urlsplit


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOURCE = ROOT / "src" / "data" / "trades-all.assessed.json"
DEFAULT_DIST = ROOT / "dist"
DEFAULT_REPORT = ROOT / "validation" / "reports" / "dist_trade_lazy_asset_validation.json"
REPORT_VERSION = "dist-trade-lazy-asset-validation-v1"
MAIN_JS_MAX_BYTES = 1024 * 1024
EXPECTED_VERSION = "trades-all-v1"
EXPECTED_TRADE_COUNT = 4_808
EXPECTED_CURATED_COUNT = 150
HASHED_ASSET = re.compile(r"^assets/trades-all\.assessed-[A-Za-z0-9_-]{6,}\.json$")
FULL_RECORD_MARKERS = (
    b"full:4808",
    b'"rawExitTime":"2023-10-00 27:00"',
    b"rawExitTime:\"2023-10-00 27:00\"",
)
SERIALIZED_SCHEMA = re.compile(
    rb"(?:[\"']?version[\"']?\s*:\s*[\"']trades-all-v1[\"'])"
    rb".{0,512}"
    rb"(?:[\"']?tradeCount[\"']?\s*:\s*4808|[\"']?trades[\"']?\s*:\s*\[)",
    re.DOTALL,
)
QUOTED_JS_FILE = re.compile(r"[\"']([^\"']+\.js(?:\?[^\"']*)?)[\"']")
CANONICAL_KEY_MARKER = re.compile(rb"full:[1-9][0-9]*")
MAX_CODE_CANONICAL_KEY_LITERALS = 32


def digest(path: Path) -> tuple[int, str]:
    sha = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            size += len(block)
            sha.update(block)
    return size, sha.hexdigest()


def _append_error(errors: list[str], message: str) -> None:
    if message not in errors:
        errors.append(message)


def _safe_dist_path(dist_root: Path, value: Any, *, relative_to: Path | None = None) -> tuple[str, Path]:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("asset reference is empty or non-string")
    if "\\" in value or "\x00" in value:
        raise ValueError(f"asset reference is unsafe: {value!r}")
    parsed = urlsplit(value)
    if parsed.scheme or parsed.netloc or parsed.query or parsed.fragment:
        raise ValueError(f"asset reference is not a plain local path: {value!r}")
    decoded = unquote(parsed.path)
    if "\\" in decoded or "\x00" in decoded:
        raise ValueError(f"asset reference decodes to an unsafe path: {value!r}")
    raw = PurePosixPath(decoded.lstrip("/")) if decoded.startswith("/") else PurePosixPath(decoded)
    if raw.is_absolute() or not raw.parts or any(part in {"", ".", ".."} for part in raw.parts):
        raise ValueError(f"asset reference escapes or is not canonical: {value!r}")
    base = dist_root.resolve() if decoded.startswith("/") or relative_to is None else relative_to.resolve().parent
    candidate = (base / Path(*raw.parts)).resolve()
    root = dist_root.resolve()
    try:
        relative = candidate.relative_to(root).as_posix()
    except ValueError as error:
        raise ValueError(f"asset reference escapes dist: {value!r}") from error
    return relative, candidate


class _IndexReferences(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.module_scripts: list[str] = []
        self.stylesheets: list[str] = []
        self.all_references: list[str] = []
        self.base_hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = {key.lower(): value for key, value in attrs}
        if tag.lower() == "base" and values.get("href"):
            self.base_hrefs.append(str(values["href"]))
        for attribute in ("src", "href"):
            value = values.get(attribute)
            if value:
                self.all_references.append(str(value))
        if tag.lower() == "script" and values.get("type") == "module" and values.get("src"):
            self.module_scripts.append(str(values["src"]))
        rel = {item.lower() for item in str(values.get("rel") or "").split()}
        if tag.lower() == "link" and "stylesheet" in rel and values.get("href"):
            self.stylesheets.append(str(values["href"]))


def _source_contract_errors(payload: Any) -> list[str]:
    if not isinstance(payload, dict):
        return ["source full-trade JSON root is not an object"]
    errors: list[str] = []
    trades = payload.get("trades")
    if payload.get("version") != EXPECTED_VERSION:
        errors.append(f"source version must be {EXPECTED_VERSION}")
    if payload.get("tradeCount") != EXPECTED_TRADE_COUNT or not isinstance(trades, list) or len(trades) != EXPECTED_TRADE_COUNT:
        errors.append(f"source must contain exactly {EXPECTED_TRADE_COUNT} trades")
        return errors
    if payload.get("curated5PctCount") != EXPECTED_CURATED_COUNT:
        errors.append(f"source curated5PctCount must be {EXPECTED_CURATED_COUNT}")
    dataset_manifest = payload.get("datasetManifest")
    assessment = dataset_manifest.get("assessment") if isinstance(dataset_manifest, dict) else None
    if not isinstance(dataset_manifest, dict):
        errors.append("source datasetManifest is missing")
    elif not isinstance(assessment, dict) or assessment.get("schemaVersion") != "full-trade-assessment-v1":
        errors.append("source has no full-trade assessment binding")
    canonical_keys: set[str] = set()
    curated_ids: set[int] = set()
    for position, trade in enumerate(trades):
        if not isinstance(trade, dict):
            errors.append(f"source trade at position {position} is not an object")
            continue
        row_id = trade.get("sourceRowId")
        key = trade.get("canonicalKey")
        if not isinstance(row_id, int) or isinstance(row_id, bool) or row_id < 1 or key != f"full:{row_id}":
            errors.append(f"source trade at position {position} violates canonical identity")
        elif key in canonical_keys:
            errors.append(f"source has duplicate canonical key: {key}")
        else:
            canonical_keys.add(key)
        curated_id = trade.get("curated5PctId")
        if trade.get("dataScopeStatus") not in {
            "curated_history_validated",
            "full_history_validated",
            "full_history_unavailable",
        }:
            errors.append(f"source trade at position {position} is not assessed")
        if curated_id is not None:
            if not isinstance(curated_id, int) or isinstance(curated_id, bool) or curated_id < 1 or curated_id in curated_ids:
                errors.append(f"source trade at position {position} has invalid curated5PctId")
            else:
                curated_ids.add(curated_id)
    if len(canonical_keys) != EXPECTED_TRADE_COUNT or "full:4808" not in canonical_keys:
        errors.append("source canonical identity set is incomplete")
    if curated_ids != set(range(1, EXPECTED_CURATED_COUNT + 1)):
        errors.append("source curated mapping is not the complete 1..150 range")
    return errors


def _manifest_paths(
    payload: Any,
    manifest_path: Path,
    dist_root: Path,
    html_entries: set[str],
) -> tuple[set[str], set[str], list[str]]:
    """Return all manifest files, entry-reachable files, and errors."""

    errors: list[str] = []
    if not isinstance(payload, dict) or not payload:
        return set(), set(), ["Vite manifest root is not a non-empty object"]
    records: dict[str, dict[str, Any]] = {}
    all_paths: set[str] = set()
    for key, value in payload.items():
        if not isinstance(key, str) or not isinstance(value, dict):
            errors.append(f"Vite manifest record is invalid: {key!r}")
            continue
        records[key] = value
        for field in ("file",):
            try:
                relative, path = _safe_dist_path(dist_root, value.get(field))
                all_paths.add(relative)
                if not path.is_file():
                    errors.append(f"Vite manifest {key!r} references missing file: {relative}")
            except ValueError as error:
                errors.append(f"Vite manifest {key!r} {field}: {error}")
        for field in ("css", "assets"):
            items = value.get(field, [])
            if not isinstance(items, list) or any(not isinstance(item, str) for item in items):
                errors.append(f"Vite manifest {key!r} {field} is not a string array")
                continue
            for item in items:
                try:
                    relative, path = _safe_dist_path(dist_root, item)
                    all_paths.add(relative)
                    if not path.is_file():
                        errors.append(f"Vite manifest {key!r} references missing file: {relative}")
                except ValueError as error:
                    errors.append(f"Vite manifest {key!r} {field}: {error}")
        for field in ("imports", "dynamicImports"):
            items = value.get(field, [])
            if not isinstance(items, list) or any(not isinstance(item, str) for item in items):
                errors.append(f"Vite manifest {key!r} {field} is not a string array")
            elif any(item not in payload for item in items):
                errors.append(f"Vite manifest {key!r} {field} names an absent manifest record")

    entry_keys = [key for key, value in records.items() if value.get("isEntry") is True]
    entry_files: set[str] = set()
    for value in records.values():
        if value.get("isEntry") is not True or not isinstance(value.get("file"), str):
            continue
        try:
            normalized, _ = _safe_dist_path(dist_root, value["file"])
            entry_files.add(normalized)
        except ValueError:
            pass
    if not entry_keys:
        errors.append("Vite manifest has no isEntry record")
    if html_entries.difference(entry_files):
        errors.append("index.html module entry is not an isEntry file in the Vite manifest")

    reachable_keys: set[str] = set()
    pending = list(entry_keys)
    while pending:
        key = pending.pop()
        if key in reachable_keys or key not in records:
            continue
        reachable_keys.add(key)
        record = records[key]
        pending.extend(record.get("imports", []) if isinstance(record.get("imports", []), list) else [])
        pending.extend(record.get("dynamicImports", []) if isinstance(record.get("dynamicImports", []), list) else [])
    reachable_paths: set[str] = set()
    for key in reachable_keys:
        record = records[key]
        css = record.get("css") if isinstance(record.get("css"), list) else []
        assets = record.get("assets") if isinstance(record.get("assets"), list) else []
        for item in [record.get("file"), *css, *assets]:
            if not isinstance(item, str):
                continue
            try:
                relative, _ = _safe_dist_path(dist_root, item)
                reachable_paths.add(relative)
            except ValueError:
                pass
    return all_paths, reachable_paths, errors


def _javascript_closure(entry_paths: set[str], dist_root: Path, errors: list[str]) -> set[str]:
    closure: set[str] = set()
    pending = list(entry_paths)
    while pending:
        relative = pending.pop()
        if relative in closure:
            continue
        path = dist_root / relative
        if not path.is_file() or path.suffix.lower() != ".js":
            continue
        closure.add(relative)
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeError:
            _append_error(errors, f"JavaScript is not UTF-8: {relative}")
            continue
        for match in QUOTED_JS_FILE.finditer(text):
            value = match.group(1)
            try:
                dependency, candidate = _safe_dist_path(dist_root, value, relative_to=path)
            except ValueError:
                continue
            if candidate.is_file():
                pending.append(dependency)
    return closure


def validate_dist_trade_asset(source_path: Path, dist_root: Path) -> dict[str, Any]:
    errors: list[str] = []
    source_size = 0
    source_sha = ""
    if not source_path.is_file():
        _append_error(errors, f"source full-trade JSON is missing: {source_path}")
        source_payload: Any = None
    else:
        source_size, source_sha = digest(source_path)
        try:
            source_payload = json.loads(source_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            _append_error(errors, f"source full-trade JSON is invalid: {error}")
            source_payload = None
    errors.extend(_source_contract_errors(source_payload))

    if not dist_root.is_dir():
        _append_error(errors, f"dist root is missing: {dist_root}")
    index_path = dist_root / "index.html"
    parser = _IndexReferences()
    if not index_path.is_file():
        _append_error(errors, "dist/index.html is missing")
    else:
        try:
            parser.feed(index_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError) as error:
            _append_error(errors, f"dist/index.html is not readable UTF-8: {error}")
    if parser.base_hrefs:
        _append_error(errors, "dist/index.html contains a base href that changes asset resolution")
    if len(parser.module_scripts) != 1:
        _append_error(errors, "dist/index.html must reference exactly one module entry script")

    html_entry_paths: set[str] = set()
    css_entry_paths: set[str] = set()
    html_direct_paths: set[str] = set()
    for label, values, destination in (
        ("module script", parser.module_scripts, html_entry_paths),
        ("stylesheet", parser.stylesheets, css_entry_paths),
        ("HTML asset", parser.all_references, html_direct_paths),
    ):
        for value in values:
            parsed = urlsplit(value)
            if parsed.scheme or parsed.netloc:
                if label in {"module script", "stylesheet"}:
                    _append_error(errors, f"index {label} is external: {value!r}")
                continue
            try:
                relative, path = _safe_dist_path(dist_root, value, relative_to=index_path)
                destination.add(relative)
                if not path.is_file():
                    _append_error(errors, f"index {label} is missing from dist: {relative}")
            except ValueError as error:
                _append_error(errors, f"index {label}: {error}")

    for entry in html_entry_paths:
        path = dist_root / entry
        if path.suffix.lower() != ".js":
            _append_error(errors, f"index module entry is not JavaScript: {entry}")
        elif path.is_file() and path.stat().st_size >= MAIN_JS_MAX_BYTES:
            _append_error(errors, f"main entry JavaScript is not below 1 MiB: {entry} ({path.stat().st_size} bytes)")

    named_assets = sorted(
        path for path in dist_root.rglob("trades-all*.json")
        if path.is_file() and path.resolve().is_relative_to(dist_root.resolve())
    ) if dist_root.is_dir() else []
    hashed_assets = [
        path for path in named_assets
        if HASHED_ASSET.fullmatch(path.relative_to(dist_root).as_posix()) is not None
    ]
    if len(named_assets) != 1 or len(hashed_assets) != 1:
        _append_error(
            errors,
            f"dist must contain exactly one hashed assets/trades-all.assessed-<hash>.json; found {len(named_assets)} named and {len(hashed_assets)} valid",
        )
    emitted = hashed_assets[0] if len(hashed_assets) == 1 else None
    emitted_relative = emitted.relative_to(dist_root).as_posix() if emitted is not None else None
    emitted_size = 0
    emitted_sha = ""
    if emitted is not None:
        emitted_size, emitted_sha = digest(emitted)
        if (emitted_size, emitted_sha) != (source_size, source_sha):
            _append_error(errors, "emitted full-trade asset bytes/SHA-256 differ from the canonical source")
        if emitted_relative in html_direct_paths:
            _append_error(errors, "index.html directly references or preloads the lazy full-trade asset")

    exact_payload_assets: list[str] = []
    assets_root = dist_root / "assets"
    if source_size > 0 and assets_root.is_dir():
        for candidate in assets_root.rglob("*.json"):
            if not candidate.is_file() or candidate.stat().st_size != source_size:
                continue
            if digest(candidate)[1] == source_sha:
                exact_payload_assets.append(candidate.relative_to(dist_root).as_posix())
    if len(exact_payload_assets) != 1 or exact_payload_assets[0] != emitted_relative:
        _append_error(
            errors,
            "dist assets must contain exactly one byte-identical full-trade payload at the hashed trades-all path",
        )

    manifest_candidates = [path for path in (dist_root / ".vite" / "manifest.json", dist_root / "manifest.json") if path.is_file()]
    manifest_present = bool(manifest_candidates)
    manifest_all_paths: set[str] = set()
    manifest_reachable_paths: set[str] = set()
    if len(manifest_candidates) > 1:
        _append_error(errors, "dist contains ambiguous duplicate Vite manifests")
    elif manifest_candidates:
        manifest_path = manifest_candidates[0]
        try:
            manifest_payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            _append_error(errors, f"Vite manifest is invalid: {error}")
        else:
            all_paths, reachable_paths, manifest_errors = _manifest_paths(
                manifest_payload,
                manifest_path,
                dist_root,
                html_entry_paths,
            )
            manifest_all_paths = all_paths
            manifest_reachable_paths = reachable_paths
            errors.extend(manifest_errors)
            if emitted_relative is not None and emitted_relative not in manifest_all_paths:
                _append_error(errors, "emitted full-trade asset is absent from the Vite manifest")

    javascript_paths = _javascript_closure(html_entry_paths, dist_root, errors)
    if manifest_present:
        javascript_paths.update(path for path in manifest_reachable_paths if path.endswith(".js"))
    emitted_referrers: list[str] = []
    inspected_code: set[str] = set()
    code_files = sorted(
        path for suffix in ("*.js", "*.css") for path in dist_root.rglob(suffix)
        if path.is_file() and path.resolve().is_relative_to(dist_root.resolve())
    ) if dist_root.is_dir() else []
    for path in code_files:
        relative = path.relative_to(dist_root).as_posix()
        inspected_code.add(relative)
        payload = path.read_bytes()
        if any(marker in payload for marker in FULL_RECORD_MARKERS) or SERIALIZED_SCHEMA.search(payload):
            _append_error(errors, f"JavaScript/CSS embeds a full-trade payload marker: {relative}")
        elif len(set(CANONICAL_KEY_MARKER.findall(payload))) > MAX_CODE_CANONICAL_KEY_LITERALS:
            _append_error(errors, f"JavaScript/CSS embeds too many canonical full-trade keys: {relative}")
        if emitted is not None and emitted.name.encode("utf-8") in payload:
            emitted_referrers.append(relative)

    if emitted_relative is not None:
        reachable_referrers = sorted(set(emitted_referrers).intersection(javascript_paths))
        if not reachable_referrers:
            _append_error(errors, "no entry-reachable JavaScript references the emitted lazy full-trade asset")
        if manifest_present and emitted_relative not in manifest_reachable_paths and not reachable_referrers:
            _append_error(errors, "full-trade asset is not reachable from a Vite manifest entry")
    else:
        reachable_referrers = []

    return {
        "schemaVersion": REPORT_VERSION,
        "status": "passed" if not errors else "failed",
        "source": {
            "file": str(source_path),
            "byteLength": source_size,
            "sha256": source_sha,
        },
        "dist": str(dist_root),
        "index": {
            "moduleEntries": sorted(html_entry_paths),
            "stylesheets": sorted(css_entry_paths),
        },
        "manifestPresent": manifest_present,
        "emittedAsset": {
            "file": emitted_relative,
            "byteLength": emitted_size,
            "sha256": emitted_sha,
            "entryReferrers": reachable_referrers,
        },
        "inspectedCodeFileCount": len(inspected_code),
        "errorCount": len(errors),
        "errors": errors,
    }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--dist", type=Path, default=DEFAULT_DIST)
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    report = validate_dist_trade_asset(args.source, args.dist)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
