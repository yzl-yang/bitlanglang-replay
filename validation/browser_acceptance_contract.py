"""Validate SHA-bound evidence from the final Vite-preview browser run."""

from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
from typing import Any, Iterable
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "validation" / "reports" / "final_browser_acceptance.json"
DEFAULT_OUTPUT = ROOT / "validation" / "reports" / "final_browser_acceptance_validation.json"
DEFAULT_DIST = ROOT / "dist"
DEFAULT_SOURCE = ROOT / "src" / "data" / "trades-all.assessed.json"
SCHEMA_VERSION = "final-browser-acceptance-v1"
REPORT_VERSION = "final-browser-acceptance-validation-v1"
ORIGIN = "http://127.0.0.1:4173"
SHA256 = re.compile(r"^[0-9a-f]{64}$")
LAZY_ASSET = re.compile(r"^assets/trades-all\.assessed-[A-Za-z0-9_-]{6,}\.json$")
TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _object(value: Any, label: str, errors: list[str]) -> dict[str, Any]:
    if not isinstance(value, dict):
        errors.append(f"{label} is not an object")
        return {}
    return value


def _integer(value: Any, label: str, errors: list[str], *, minimum: int = 0, maximum: int | None = None) -> int | None:
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum or (maximum is not None and value > maximum):
        errors.append(f"{label} is outside the allowed integer range")
        return None
    return value


def _true(value: Any, label: str, errors: list[str]) -> None:
    if value is not True:
        errors.append(f"{label} must be true")


def _empty_list(value: Any, label: str, errors: list[str]) -> None:
    if value != []:
        errors.append(f"{label} must be an empty array")


def _url_under_origin(value: Any, label: str, errors: list[str], pattern: re.Pattern[str] | None = None) -> str | None:
    if not isinstance(value, str):
        errors.append(f"{label} is not a URL string")
        return None
    parsed = urlsplit(value)
    if f"{parsed.scheme}://{parsed.netloc}" != ORIGIN or not parsed.path.startswith("/"):
        errors.append(f"{label} is outside the Vite preview origin")
        return None
    if pattern is not None and pattern.search(parsed.path) is None:
        errors.append(f"{label} does not match the required path")
    return parsed.path


def _browser_request_list(value: Any, label: str, errors: list[str]) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        errors.append(f"{label} is not an array")
        return []
    result: list[dict[str, Any]] = []
    for position, item in enumerate(value):
        if not isinstance(item, dict):
            errors.append(f"{label}[{position}] is not an object")
            continue
        _url_under_origin(item.get("url"), f"{label}[{position}].url", errors)
        status = item.get("status")
        if not isinstance(status, int) or isinstance(status, bool) or not 200 <= status < 300:
            errors.append(f"{label}[{position}] did not complete with HTTP 2xx")
        result.append(item)
    return result


def _validate_bindings(payload: dict[str, Any], dist_root: Path | None, source_path: Path | None, errors: list[str]) -> None:
    bindings = _object(payload.get("artifactBindings"), "artifactBindings", errors)
    for field in ("distIndexSha256", "lazyTradeAssetSha256", "historyV2IndexSha256", "sourceTradesSha256"):
        value = bindings.get(field)
        if not isinstance(value, str) or SHA256.fullmatch(value) is None:
            errors.append(f"artifactBindings.{field} is not a lowercase SHA-256")
    if dist_root is None or source_path is None:
        return
    if source_path.name != "trades-all.assessed.json" or source_path.is_symlink():
        errors.append("browser source must be the independent non-symlink trades-all.assessed.json publication")
    index = dist_root / "index.html"
    history_index = dist_root / "data" / "history-v2" / "index.json"
    lazy_assets = [
        path for path in (dist_root / "assets").glob("trades-all.assessed-*.json")
        if path.is_file() and LAZY_ASSET.fullmatch(path.relative_to(dist_root).as_posix()) is not None
    ] if (dist_root / "assets").is_dir() else []
    expected_paths = {
        "distIndexSha256": [index],
        "historyV2IndexSha256": [history_index],
        "lazyTradeAssetSha256": lazy_assets,
        "sourceTradesSha256": [source_path],
    }
    for field, paths in expected_paths.items():
        if len(paths) != 1 or not paths[0].is_file():
            errors.append(f"cannot bind browser evidence: {field} target is not exactly one file")
            continue
        if bindings.get(field) != sha256_file(paths[0]):
            errors.append(f"artifactBindings.{field} does not match the current filesystem bytes")


def validate_browser_acceptance(
    payload: Any,
    *,
    dist_root: Path | None = None,
    source_path: Path | None = None,
) -> dict[str, Any]:
    errors: list[str] = []
    root = _object(payload, "browser acceptance root", errors)
    if root.get("schemaVersion") != SCHEMA_VERSION:
        errors.append(f"schemaVersion must be {SCHEMA_VERSION}")
    if root.get("origin") != ORIGIN:
        errors.append(f"origin must be {ORIGIN}")
    captured_at = root.get("capturedAt")
    try:
        parsed_time = datetime.fromisoformat(str(captured_at).replace("Z", "+00:00"))
        if parsed_time.tzinfo is None:
            raise ValueError("missing timezone")
    except (TypeError, ValueError):
        errors.append("capturedAt is not a timezone-aware ISO timestamp")

    server = _object(root.get("server"), "server", errors)
    if server.get("kind") != "vite-preview":
        errors.append("server.kind must be vite-preview")
    command = server.get("command")
    if not isinstance(command, str) or "vite" not in command.lower() or "preview" not in command.lower() or "serve_final" in command.lower():
        errors.append("server.command must invoke Vite preview and must not use serve_final")
    elif (
        re.search(r"--host(?:=|\s+)127\.0\.0\.1(?:\s|$)", command, re.IGNORECASE) is None
        or re.search(r"--port(?:=|\s+)4173(?:\s|$)", command, re.IGNORECASE) is None
        or re.search(r"(?:^|\s)--strictport(?:\s|$)", command, re.IGNORECASE) is None
    ):
        errors.append("server.command must pin 127.0.0.1:4173 with --strictPort")
    _true(server.get("strictPort"), "server.strictPort", errors)
    if server.get("port") != 4173:
        errors.append("server.port must be 4173")

    _validate_bindings(root, dist_root, source_path, errors)
    _empty_list(root.get("consoleErrors"), "consoleErrors", errors)
    _empty_list(root.get("pageErrors"), "pageErrors", errors)
    _empty_list(root.get("requestFailures"), "requestFailures", errors)

    scenarios = _object(root.get("scenarios"), "scenarios", errors)
    curated = _object(scenarios.get("curatedBootstrap"), "scenarios.curatedBootstrap", errors)
    if curated.get("dataset") != "curated-5pct":
        errors.append("curated bootstrap dataset is not curated-5pct")
    if curated.get("activeTradeKey") != "full:34":
        errors.append("legacy curated URL did not canonicalize to full:34")
    if curated.get("urlTradeKey") != "full:34":
        errors.append("curated URL does not contain the canonical full:34 key")
    if curated.get("totalTradeCount") != 150:
        errors.append("curated bootstrap does not expose exactly 150 trades")
    _integer(curated.get("renderedTradeCount"), "curated renderedTradeCount", errors, minimum=1, maximum=60)
    if curated.get("lazyAssetRequestCount") != 0:
        errors.append("curated bootstrap eagerly requested the full-trade asset")
    curated_requests = _browser_request_list(curated.get("lazyAssetRequests"), "curated lazyAssetRequests", errors)
    if curated_requests:
        errors.append("curated bootstrap recorded a full-trade asset request")
    _true(curated.get("chartReady"), "curated chartReady", errors)

    full = _object(scenarios.get("fullLazySwitch"), "scenarios.fullLazySwitch", errors)
    if full.get("dataset") != "all" or full.get("totalTradeCount") != 4_808:
        errors.append("full lazy switch did not expose the 4,808-trade dataset")
    _integer(full.get("renderedTradeCount"), "full renderedTradeCount", errors, minimum=1, maximum=60)
    for field in ("afterFirstSwitchRequestCount", "afterReturnCuratedRequestCount", "afterSecondSwitchRequestCount"):
        if full.get(field) != 1:
            errors.append(f"full lazy switch {field} must equal one")
    if full.get("lastRenderedTradeKey") != "full:4808":
        errors.append("virtual list did not render full:4808 after scrolling to the end")
    _true(full.get("selectedLastTrade"), "full selectedLastTrade", errors)
    _empty_list(full.get("duplicateCanonicalKeys"), "full duplicateCanonicalKeys", errors)
    requests = _browser_request_list(full.get("lazyAssetRequests"), "full lazyAssetRequests", errors)
    if len(requests) != 1:
        errors.append("full lazy switch must record exactly one successful lazy-asset request")
    for position, request in enumerate(requests):
        _url_under_origin(
            request.get("url"),
            f"full lazyAssetRequests[{position}].url",
            errors,
            re.compile(r"/assets/trades-all\.assessed-[A-Za-z0-9_-]{6,}\.json$"),
        )

    direct = _object(scenarios.get("directFullUrl"), "scenarios.directFullUrl", errors)
    if direct.get("requestedTradeKey") != "full:4808" or direct.get("activeTradeKey") != "full:4808":
        errors.append("direct full URL did not retain and select full:4808 after loading")
    if direct.get("totalTradeCount") != 4_808 or direct.get("lazyAssetRequestCount") != 1:
        errors.append("direct full URL did not load the 4,808 dataset exactly once")
    direct_requests = _browser_request_list(direct.get("lazyAssetRequests"), "direct full lazyAssetRequests", errors)
    if len(direct_requests) != 1:
        errors.append("direct full URL must record exactly one successful lazy-asset request")
    for position, request in enumerate(direct_requests):
        _url_under_origin(
            request.get("url"),
            f"direct full lazyAssetRequests[{position}].url",
            errors,
            re.compile(r"/assets/trades-all\.assessed-[A-Za-z0-9_-]{6,}\.json$"),
        )
    _true(direct.get("loadingStateObserved"), "direct full loadingStateObserved", errors)

    marker = _object(scenarios.get("markerPicker"), "scenarios.markerPicker", errors)
    if marker.get("dataset") != "curated-5pct" or marker.get("symbol") != "LUNA" or marker.get("timeframe") != "4h":
        errors.append("marker picker was not tested on the frozen curated LUNA/4h fixture")
    if marker.get("groupLabel") not in {"多×2", "平×2"}:
        errors.append("marker picker did not open from an expected same-candle aggregate")
    member_keys = marker.get("memberTradeKeys")
    if not isinstance(member_keys, list) or set(member_keys) != {"full:44", "full:47"}:
        errors.append("marker picker did not preserve both full:44/full:47 members")
    if marker.get("pickerButtonCount") != 2:
        errors.append("marker picker must contain exactly two member buttons")
    if marker.get("selectedTradeKeyAfterClick") not in {"full:44", "full:47"}:
        errors.append("marker picker member click did not select a canonical trade")
    _true(marker.get("urlUpdated"), "marker picker urlUpdated", errors)
    _true(marker.get("pickerClosedAfterSelection"), "marker picker pickerClosedAfterSelection", errors)

    periods = _object(scenarios.get("sixTimeframes"), "scenarios.sixTimeframes", errors)
    if periods.get("symbol") != "LUNA":
        errors.append("six-timeframe network scenario must use LUNA")
    frames = _object(periods.get("timeframes"), "sixTimeframes.timeframes", errors)
    if set(frames) != set(TIMEFRAMES):
        errors.append("sixTimeframes.timeframes is not the exact required six-period set")
    for timeframe in TIMEFRAMES:
        frame = _object(frames.get(timeframe), f"sixTimeframes.{timeframe}", errors)
        _true(frame.get("chartReady"), f"sixTimeframes.{timeframe}.chartReady", errors)
        requests = _browser_request_list(frame.get("requests"), f"sixTimeframes.{timeframe}.requests", errors)
        if not requests:
            errors.append(f"sixTimeframes.{timeframe} has no history request evidence")
        expected = re.compile(rf"/data/history-v2/LUNA/{re.escape(timeframe)}/.+\.json$")
        if not any(
            isinstance(request.get("url"), str) and expected.search(urlsplit(request["url"]).path)
            for request in requests
        ):
            errors.append(f"sixTimeframes.{timeframe} has no matching v2 LUNA resource")
        for position, request in enumerate(requests):
            request_url = request.get("url")
            if isinstance(request_url, str) and expected.search(urlsplit(request_url).path) is None:
                errors.append(f"sixTimeframes.{timeframe}.requests[{position}] is not scoped to LUNA/{timeframe}")
    _empty_list(periods.get("legacyHistoryRequests"), "sixTimeframes.legacyHistoryRequests", errors)
    _empty_list(periods.get("non2xxHistoryRequests"), "sixTimeframes.non2xxHistoryRequests", errors)
    _true(periods.get("fullHistoryOverviewReady"), "sixTimeframes.fullHistoryOverviewReady", errors)
    overview_requests = _browser_request_list(
        periods.get("fullHistoryOverviewRequests"),
        "sixTimeframes.fullHistoryOverviewRequests",
        errors,
    )
    if not overview_requests:
        errors.append("sixTimeframes has no full-history overview request evidence")
    # History-v2 runtime assets are generation-addressed; retain compatibility
    # with the direct fixture path used by the contract tests.
    overview_pattern = re.compile(r"/data/history-v2/LUNA/1d/(?:generations/[^/]+/)?overview\.json$")
    for position, request in enumerate(overview_requests):
        request_url = request.get("url")
        if not isinstance(request_url, str) or overview_pattern.search(urlsplit(request_url).path) is None:
            errors.append(f"sixTimeframes.fullHistoryOverviewRequests[{position}] is not the LUNA/1d v2 overview")

    mobile = _object(scenarios.get("mobileDrawer"), "scenarios.mobileDrawer", errors)
    width = _integer(mobile.get("viewportWidth"), "mobile viewportWidth", errors, minimum=320, maximum=520)
    _integer(mobile.get("viewportHeight"), "mobile viewportHeight", errors, minimum=568)
    _true(mobile.get("closedInitially"), "mobile closedInitially", errors)
    _true(mobile.get("openedByToggle"), "mobile openedByToggle", errors)
    _true(mobile.get("backdropVisible"), "mobile backdropVisible", errors)
    _true(mobile.get("focusInsideDrawer"), "mobile focusInsideDrawer", errors)
    _true(mobile.get("escapeClosedDrawer"), "mobile escapeClosedDrawer", errors)
    _true(mobile.get("focusRestoredToToggle"), "mobile focusRestoredToToggle", errors)
    _true(mobile.get("chartUsesViewport"), "mobile chartUsesViewport", errors)
    _true(mobile.get("noHorizontalOverflow"), "mobile noHorizontalOverflow", errors)
    drawer_width = mobile.get("drawerWidth")
    if width is not None and (
        not isinstance(drawer_width, (int, float))
        or isinstance(drawer_width, bool)
        or drawer_width <= 0
        or drawer_width > min(360, width * 0.92) + 1
    ):
        errors.append("mobile drawerWidth violates min(92vw, 360px)")

    return {
        "schemaVersion": REPORT_VERSION,
        "status": "passed" if not errors else "failed",
        "sourceSchemaVersion": root.get("schemaVersion"),
        "errorCount": len(errors),
        "errors": errors,
    }


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--dist", type=Path, default=DEFAULT_DIST)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    return parser.parse_args(argv)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    if not args.input.is_file():
        result = {
            "schemaVersion": REPORT_VERSION,
            "status": "failed",
            "errorCount": 1,
            "errors": [f"browser evidence input is missing: {args.input}"],
        }
    else:
        try:
            payload = json.loads(args.input.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            result = {
                "schemaVersion": REPORT_VERSION,
                "status": "failed",
                "errorCount": 1,
                "errors": [f"browser evidence input is invalid: {error}"],
            }
        else:
            result = validate_browser_acceptance(payload, dist_root=args.dist, source_path=args.source)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("status") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
