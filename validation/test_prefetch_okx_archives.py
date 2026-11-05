from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from concurrent.futures import ThreadPoolExecutor
import io
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
import zipfile


sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_okx_archives as archives
import prefetch_okx_archives as prefetch


def package(symbol: str = "BTC-USDT-SWAP", month: str = "2024-03") -> archives.Package:
    filename = f"{symbol}-candlesticks-{month}.zip"
    return archives.Package(
        market_symbol=symbol,
        inst_family=symbol.removesuffix("-SWAP"),
        month=month,
        filename=filename,
        url=f"https://static.okx.com/archive/{filename}?v=1",
        size_mb=1.0,
    )


def job(symbol: str, month: str, factor: float) -> dict[str, object]:
    return {
        "base": symbol.split("-")[0],
        "marketSymbol": symbol,
        "instFamily": symbol.removesuffix("-SWAP"),
        "month": month,
        "priceFactor": factor,
        "clipRanges": [],
    }


def valid_archive_bytes(value: archives.Package) -> bytes:
    start, _ = archives.archive_month_bounds_ms(value.month)
    row = [
        value.market_symbol,
        "100",
        "110",
        "90",
        "105",
        "2",
        "0.02",
        "210",
        str(start),
        "1",
    ]
    csv_text = "\n".join([",".join(archives.CSV_HEADER), ",".join(row)]) + "\n"
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(value.filename.removesuffix(".zip") + ".csv", csv_text)
    return output.getvalue()


class BuildPlanTests(unittest.TestCase):
    def test_deduplicates_resolved_packages_and_preserves_factor(self) -> None:
        btc = package()
        eth = package("ETH-USDT-SWAP", "2024-04")
        index = {
            "symbols": {
                "BTC": {"timeframes": {"1m": {}}},
                "ETH": {"timeframes": {"1m": {}}},
            }
        }

        def jobs_for(base: str, frame: dict[str, object]) -> list[dict[str, object]]:
            del frame
            if base == "BTC":
                return [
                    job(btc.market_symbol, btc.month, 1.0),
                    job(btc.market_symbol, btc.month, 1.0),
                ]
            return [job(eth.market_symbol, eth.month, 1000.0)]

        packages = {
            (btc.market_symbol, btc.month): btc,
            (eth.market_symbol, eth.month): eth,
        }
        with (
            patch.object(archives, "archive_jobs_for_frame", side_effect=jobs_for),
            patch.object(
                archives,
                "request_json",
                return_value={"code": "0", "data": {"instList": ["BTC-USDT", "ETH-USDT"]}},
            ),
            patch.object(
                archives,
                "resolve_packages",
                return_value=(packages, [{"reason": "expected-unavailable"}], 2),
            ) as resolved,
        ):
            plan, unavailable, query_count, planned_jobs = prefetch.build_plan(index, set())

        self.assertEqual(planned_jobs, 3)
        self.assertEqual(query_count, 2)
        self.assertEqual(unavailable, [{"reason": "expected-unavailable"}])
        self.assertEqual(
            [(value.market_symbol, factor) for value, factor in plan],
            [(eth.market_symbol, 1000.0), (btc.market_symbol, 1.0)],
        )
        self.assertEqual(len({value.key for value, _ in plan}), len(plan))
        self.assertEqual(len(resolved.call_args.args[0]), 3)

    def test_conflicting_factor_fails_before_any_manifest_request(self) -> None:
        btc = package()
        index = {"symbols": {"BTC": {"timeframes": {"1m": {}}}}}
        conflicting = [
            job(btc.market_symbol, btc.month, 1.0),
            job(btc.market_symbol, btc.month, 1000.0),
        ]
        with (
            patch.object(archives, "archive_jobs_for_frame", return_value=conflicting),
            patch.object(archives, "request_json") as requested,
            patch.object(archives, "resolve_packages") as resolved,
            self.assertRaisesRegex(ValueError, "conflicting price factors"),
        ):
            prefetch.build_plan(index, set())
        requested.assert_not_called()
        resolved.assert_not_called()


class CacheContractTests(unittest.TestCase):
    def test_existing_cache_is_strictly_revalidated_before_hit_or_replacement(self) -> None:
        value = package()
        replacement = valid_archive_bytes(value)
        with tempfile.TemporaryDirectory() as directory:
            cache_file = Path(directory) / value.filename
            cache_file.write_bytes(b"not-a-valid-zip")
            with (
                patch.object(archives, "cache_path", return_value=cache_file),
                patch.object(archives, "request_bytes", return_value=replacement) as downloaded,
                patch.object(archives, "iter_archive", wraps=archives.iter_archive) as validated,
                patch.object(archives, "history_path") as history_access,
                patch.object(archives, "write_json_atomic") as json_write,
            ):
                first = prefetch.prefetch_one(value, 1.0)
            self.assertTrue(first["published"])
            self.assertEqual(first["bytes"], len(replacement))
            self.assertEqual(cache_file.read_bytes(), replacement)
            downloaded.assert_called_once_with(value.url)
            self.assertEqual(validated.call_count, 2)
            history_access.assert_not_called()
            json_write.assert_not_called()

            with (
                patch.object(archives, "cache_path", return_value=cache_file),
                patch.object(
                    archives,
                    "request_bytes",
                    side_effect=AssertionError("a valid cache hit must not download"),
                ) as downloaded_again,
                patch.object(archives, "iter_archive", wraps=archives.iter_archive) as revalidated,
            ):
                second = prefetch.prefetch_one(value, 1.0)
            self.assertFalse(second["published"])
            self.assertEqual(second["bytes"], len(replacement))
            downloaded_again.assert_not_called()
            self.assertEqual(revalidated.call_count, 1)

    def test_parallel_validated_publish_leaves_one_complete_strict_cache_file(self) -> None:
        value = package()
        payload = valid_archive_bytes(value)
        contenders = 16
        barrier = threading.Barrier(contenders)

        def download(url: str) -> bytes:
            self.assertEqual(url, value.url)
            barrier.wait(timeout=5)
            return payload

        with tempfile.TemporaryDirectory() as directory:
            cache_file = Path(directory) / value.filename
            with (
                patch.object(archives, "cache_path", return_value=cache_file),
                patch.object(archives, "request_bytes", side_effect=download),
                ThreadPoolExecutor(max_workers=contenders) as executor,
            ):
                futures = [
                    executor.submit(prefetch.prefetch_one, value, 1.0)
                    for _ in range(contenders)
                ]
                results = [future.result(timeout=10) for future in futures]

            self.assertEqual(
                [result["published"] for result in results],
                [True] * contenders,
            )
            self.assertEqual(cache_file.read_bytes(), payload)
            self.assertEqual(len(list(archives.iter_archive(cache_file.read_bytes(), value))), 1)
            self.assertEqual(list(cache_file.parent.glob("*.tmp")), [])


class MainContractTests(unittest.TestCase):
    def test_dry_run_never_writes_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            index_path = root / "index.json"
            report_path = root / "report.json"
            index_path.write_text('{"symbols":{}}', encoding="utf-8")
            report_path.write_bytes(b"keep-existing-report")
            with (
                patch.object(prefetch, "INDEX_PATH", index_path),
                patch.object(prefetch, "REPORT_PATH", report_path),
                patch.object(prefetch, "build_plan", return_value=([], [], 0, 0)),
                patch.object(archives, "write_json_atomic") as written,
                redirect_stdout(io.StringIO()),
                redirect_stderr(io.StringIO()),
            ):
                exit_code = prefetch.main(["--dry-run"])
            self.assertEqual(exit_code, 0)
            written.assert_not_called()
            self.assertEqual(report_path.read_bytes(), b"keep-existing-report")

    def test_success_and_worker_error_exit_codes_never_mutate_index_or_history(self) -> None:
        btc = package()
        eth = package("ETH-USDT-SWAP", "2024-04")
        plan = [(btc, 1.0), (eth, 1.0)]
        for failing_symbol, expected_exit, expected_errors in [
            (None, 0, 0),
            (eth.market_symbol, 1, 1),
        ]:
            with self.subTest(failing_symbol=failing_symbol), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                index_path = root / "index.json"
                history_path = root / "history" / "BTC" / "1m.json"
                report_path = root / "reports" / "prefetch.json"
                index_path.write_text('{"symbols":{"sentinel":true}}', encoding="utf-8")
                history_path.parent.mkdir(parents=True)
                history_path.write_bytes(b"history-must-not-change")
                index_before = index_path.read_bytes()
                history_before = history_path.read_bytes()

                def worker(value: archives.Package, factor: float) -> dict[str, object]:
                    self.assertEqual(factor, 1.0)
                    if value.market_symbol == failing_symbol:
                        raise archives.ArchiveValidationError("strict validation failed")
                    return {"package": value.key, "bytes": 123, "published": False}

                report_writes: list[Path] = []

                def write_report(path: Path, payload: object) -> None:
                    self.assertEqual(path, report_path)
                    report_writes.append(path)
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(json.dumps(payload), encoding="utf-8")

                with (
                    patch.object(prefetch, "INDEX_PATH", index_path),
                    patch.object(prefetch, "REPORT_PATH", report_path),
                    patch.object(
                        prefetch,
                        "build_plan",
                        return_value=(plan, [{"reason": "archive-unavailable"}], 1, 2),
                    ),
                    patch.object(prefetch, "prefetch_one", side_effect=worker),
                    patch.object(archives, "write_json_atomic", side_effect=write_report),
                    redirect_stdout(io.StringIO()),
                    redirect_stderr(io.StringIO()),
                ):
                    exit_code = prefetch.main(["--workers", "2", "--progress-every", "1"])

                self.assertEqual(exit_code, expected_exit)
                self.assertEqual(report_writes, [report_path])
                report = json.loads(report_path.read_text(encoding="utf-8"))
                self.assertEqual(report["errorCount"], expected_errors)
                self.assertEqual(report["completed"], 2 - expected_errors)
                self.assertEqual(index_path.read_bytes(), index_before)
                self.assertEqual(history_path.read_bytes(), history_before)


if __name__ == "__main__":
    unittest.main()
