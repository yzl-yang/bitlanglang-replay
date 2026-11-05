from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
import tempfile
import unittest
import zipfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_binance_archives as archives
import prefetch_binance_archives as prefetch


def archive_bytes(rows: list[str]) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("TESTUSDT-1m-2024-01.csv", "\n".join(rows) + "\n")
    return output.getvalue()


def publish_verified(path: Path, url: str, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    archives.write_json_atomic(
        archives.checksum_sidecar_path(path),
        archives.checksum_sidecar(url, hashlib.sha256(payload).hexdigest()),
    )


def frame() -> dict[str, object]:
    return {
        "requestedEnd": "2024-03-01T00:00:00+00:00",
        "sourceSegments": [{
            "source": "binance",
            "marketSymbol": "TESTUSDT",
            "priceFactor": 1.0,
            "start": "2024-01-01T00:00:00+00:00",
            "end": "2024-03-01T00:00:00+00:00",
        }],
    }


class PlanningTests(unittest.TestCase):
    def test_plan_is_one_minute_filtered_and_package_deduplicated(self) -> None:
        index = {
            "symbols": {
                "TEST": {"timeframes": {"1m": frame()}},
                "OTHER": {"timeframes": {"1m": frame()}},
            },
        }
        now = int(datetime(2024, 4, 1, tzinfo=timezone.utc).timestamp() * 1000)
        jobs, selected = prefetch.build_jobs(index, symbols={"TEST"}, now_ms=now)
        self.assertEqual(selected, ["TEST"])
        self.assertEqual([job.month for job in jobs], ["2024-01", "2024-02"])
        self.assertEqual(jobs[0].bases, {"TEST"})

        jobs, selected = prefetch.build_jobs(index, now_ms=now)
        self.assertEqual(selected, ["OTHER", "TEST"])
        self.assertEqual(len(jobs), 2)
        self.assertEqual(jobs[0].bases, {"OTHER", "TEST"})

    def test_rejects_non_one_minute_plan(self) -> None:
        with self.assertRaisesRegex(ValueError, "only accepts 1m"):
            prefetch.build_jobs({"symbols": {}}, timeframe="5m")


class PackageValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.payload = archive_bytes([
            "1704067200000,10,12,9,11,25",
            "1704067260000,11,13,10,12,26",
        ])
        self.job = prefetch.PrefetchJob(
            "binance", "TESTUSDT", "2024-01", {1.0}, {"TEST"},
        )

    def test_existing_cache_is_checksum_loaded_crc_checked_and_fully_parsed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache = root / "2024-01.zip"
            cache.write_bytes(self.payload)
            with (
                patch.object(archives, "cache_path", return_value=cache),
                patch.object(archives, "load_verified_archive", return_value=(self.payload, "https://example.test/a.zip")) as loader,
                patch.object(archives, "load_cached_verified_archive", return_value=(self.payload, "https://example.test/a.zip")) as offline_loader,
                patch.object(prefetch, "verify_zip_crc", wraps=prefetch.verify_zip_crc) as crc,
                patch.object(archives, "iter_archive", wraps=archives.iter_archive) as parser,
            ):
                result = prefetch.prefetch_one(self.job)
        self.assertEqual(result["status"], "cached")
        self.assertEqual(result["candleRows"], 2)
        loader.assert_called_once()
        offline_loader.assert_called_once()
        crc.assert_called_once()
        parser.assert_called_once()

    def test_invalid_final_row_is_fatal_not_a_partial_success(self) -> None:
        payload = archive_bytes([
            "1704067200000,10,12,9,11,25",
            "1704067260000,11,10,9,12,26",
        ])
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory) / "missing.zip"
            with (
                patch.object(archives, "cache_path", return_value=cache),
                patch.object(archives, "load_verified_archive", return_value=(payload, "https://example.test/a.zip")),
                patch.object(archives, "load_cached_verified_archive", return_value=(payload, "https://example.test/a.zip")),
            ):
                result = prefetch.prefetch_one(self.job)
        self.assertEqual(result["status"], "fatal")
        self.assertEqual(result["errorType"], "ValueError")

    def test_404_is_nonfatal_but_transport_error_is_fatal(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory) / "missing.zip"
            with (
                patch.object(archives, "cache_path", return_value=cache),
                patch.object(archives, "load_verified_archive", side_effect=archives.ArchiveUnavailable("404")),
                patch.object(archives, "write_unavailable_sidecar", return_value=cache.with_name("missing.zip.unavailable.json")) as evidence_writer,
            ):
                unavailable = prefetch.prefetch_one(self.job)
            with (
                patch.object(archives, "cache_path", return_value=cache),
                patch.object(archives, "load_verified_archive", side_effect=RuntimeError("transport failed")),
            ):
                fatal = prefetch.prefetch_one(self.job)
        self.assertEqual(unavailable["status"], "unavailable")
        evidence_writer.assert_called_once()
        self.assertEqual(fatal["status"], "fatal")

    def test_online_prefetch_publishes_sidecar_then_offline_loads_without_network(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            digest = hashlib.sha256(self.payload).hexdigest()
            checksum = f"{digest}  TESTUSDT-1m-2024-01.zip\n".encode()
            with (
                patch.object(archives, "CACHE_ROOT", cache_root),
                patch.object(archives, "request_bytes", side_effect=[checksum, self.payload]) as request,
            ):
                online_payload, url = archives.load_verified_archive(
                    "binance", "TESTUSDT", "1m", "2024-01"
                )
                path = archives.cache_path("binance", "TESTUSDT", "1m", "2024-01")
                sidecar = archives.checksum_sidecar_path(path)
                self.assertEqual(online_payload, self.payload)
                self.assertTrue(path.is_file())
                self.assertEqual(json.loads(sidecar.read_text(encoding="utf-8")), {
                    "version": 1,
                    "url": url,
                    "sha256": digest,
                })
                request.reset_mock()
                offline_payload, offline_url = archives.load_cached_verified_archive(
                    "binance", "TESTUSDT", "1m", "2024-01"
                )
            request.assert_not_called()
            self.assertEqual(offline_payload, self.payload)
            self.assertEqual(offline_url, url)

    def test_offline_missing_or_bad_checksum_sidecar_is_fatal_without_network(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            with patch.object(archives, "CACHE_ROOT", cache_root):
                path = archives.cache_path("binance", "TESTUSDT", "1m", "2024-01")
                path.parent.mkdir(parents=True)
                path.write_bytes(self.payload)
                with (
                    patch.object(archives, "request_bytes") as request,
                    self.assertRaisesRegex(RuntimeError, "sidecar is missing"),
                ):
                    archives.load_cached_verified_archive("binance", "TESTUSDT", "1m", "2024-01")
                request.assert_not_called()

                sidecar = archives.checksum_sidecar_path(path)
                sidecar.write_text(json.dumps({
                    "version": 1,
                    "url": "https://wrong.invalid/package.zip",
                    "sha256": hashlib.sha256(self.payload).hexdigest(),
                }), encoding="utf-8")
                with (
                    patch.object(archives, "request_bytes") as request,
                    self.assertRaisesRegex(RuntimeError, "URL mismatch"),
                ):
                    archives.load_cached_verified_archive("binance", "TESTUSDT", "1m", "2024-01")
                request.assert_not_called()

    def test_online_loader_repairs_bad_or_missing_sidecar_from_official_checksum(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            with patch.object(archives, "CACHE_ROOT", cache_root):
                path = archives.cache_path("binance", "TESTUSDT", "1m", "2024-01")
                path.parent.mkdir(parents=True)
                path.write_bytes(self.payload)
                archives.checksum_sidecar_path(path).write_text("{}", encoding="utf-8")
                digest = hashlib.sha256(self.payload).hexdigest()
                with patch.object(
                    archives,
                    "request_bytes",
                    return_value=f"{digest} package.zip\n".encode(),
                ) as request:
                    loaded, _ = archives.load_verified_archive(
                        "binance", "TESTUSDT", "1m", "2024-01"
                    )
                self.assertEqual(loaded, self.payload)
                request.assert_called_once()
                repaired = json.loads(
                    archives.checksum_sidecar_path(path).read_text(encoding="utf-8")
                )
                self.assertEqual(repaired["sha256"], digest)

    def test_negative_sidecar_is_key_bound_and_distinguishes_trusted_404(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            with patch.object(archives, "CACHE_ROOT", cache_root):
                negative = archives.write_unavailable_sidecar(
                    "binance", "TESTUSDT", "1m", "2024-01", "official 404"
                )
                with patch.object(archives, "request_bytes") as request:
                    status = archives.load_cached_archive_status(
                        "binance", "TESTUSDT", "1m", "2024-01"
                    )
                request.assert_not_called()
                self.assertEqual(status["status"], "unavailable")
                self.assertEqual(status["reason"], "official 404")

                value = json.loads(negative.read_text(encoding="utf-8"))
                value["url"] = archives.archive_url(
                    "binance", "OTHERUSDT", "1m", "2024-01"
                )
                negative.write_text(json.dumps(value), encoding="utf-8")
                with self.assertRaisesRegex(RuntimeError, "URL mismatch"):
                    archives.load_cached_archive_status(
                        "binance", "TESTUSDT", "1m", "2024-01"
                    )

    def test_prefetch_reuses_trusted_negative_evidence_without_network(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            with patch.object(archives, "CACHE_ROOT", cache_root):
                negative = archives.write_unavailable_sidecar(
                    "binance", "TESTUSDT", "1m", "2024-01", "official 404"
                )
                with (
                    patch.object(archives, "load_verified_archive") as online,
                    patch.object(archives, "request_bytes") as request,
                ):
                    result = prefetch.prefetch_one(self.job)
            online.assert_not_called()
            request.assert_not_called()
            self.assertEqual(result["status"], "unavailable")
            self.assertTrue(result["cachedEvidence"])
            self.assertEqual(result["evidence"], str(negative))

    def test_parallel_online_publication_leaves_one_offline_verified_pair(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            digest = hashlib.sha256(self.payload).hexdigest()

            def request(url: str) -> bytes:
                if url.endswith(".CHECKSUM"):
                    return f"{digest} package.zip\n".encode()
                return self.payload

            with (
                patch.object(archives, "CACHE_ROOT", cache_root),
                patch.object(archives, "request_bytes", side_effect=request),
            ):
                with ThreadPoolExecutor(max_workers=4) as pool:
                    futures = [
                        pool.submit(
                            archives.load_verified_archive,
                            "binance", "TESTUSDT", "1m", "2024-01",
                        )
                        for _ in range(4)
                    ]
                    results = [future.result(timeout=10) for future in futures]
                cached, url = archives.load_cached_verified_archive(
                    "binance", "TESTUSDT", "1m", "2024-01"
                )
                sidecar_value = json.loads(
                    archives.checksum_sidecar_path(
                        archives.cache_path("binance", "TESTUSDT", "1m", "2024-01")
                    ).read_text(encoding="utf-8")
                )
            self.assertTrue(all(payload == self.payload for payload, _ in results))
            self.assertEqual(cached, self.payload)
            self.assertEqual(sidecar_value["url"], url)

    def test_offline_rejects_conflicting_positive_and_negative_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            with patch.object(archives, "CACHE_ROOT", cache_root):
                path = archives.cache_path("binance", "TESTUSDT", "1m", "2024-01")
                path.parent.mkdir(parents=True)
                path.write_bytes(self.payload)
                archives.write_json_atomic(
                    archives.checksum_sidecar_path(path),
                    archives.checksum_sidecar(
                        archives.archive_url("binance", "TESTUSDT", "1m", "2024-01"),
                        hashlib.sha256(self.payload).hexdigest(),
                    ),
                )
                archives.write_json_atomic(
                    archives.unavailable_sidecar_path(path),
                    archives.unavailable_sidecar(
                        archives.archive_url("binance", "TESTUSDT", "1m", "2024-01"),
                        "stale 404",
                    ),
                )
                with self.assertRaisesRegex(RuntimeError, "conflicting positive"):
                    archives.load_cached_archive_status(
                        "binance", "TESTUSDT", "1m", "2024-01"
                    )


class LegacyDailyFallbackTests(unittest.TestCase):
    # These rows are copied from the official BTCUSDT monthly 2018-02 package.
    # The second row starts at 09:59:14.789Z and is deliberately not rounded.
    MONTHLY_ROWS = [
        "1518049680000,7790.00000000,7794.91000000,7783.81000000,7784.02000000,8.15356400,1518049694788,63515.48081620,100,6.60431900,51454.16786924,0",
        "1518170354789,7789.90000000,8230.46000000,7789.90000000,8230.46000000,148.47541800,1518170414788,1197234.89127694,715,121.86743500,980151.79121367,0",
        "1518170414789,8230.46000000,8317.74000000,8230.45000000,8317.74000000,91.49428200,1518170474788,757250.16076877,673,64.13996500,531003.66129035,0",
    ]
    # Official Spot API / daily-archive semantics for 2018-02-09 10:00-10:01Z.
    DAILY_09_ROWS = [
        "1518170400000,7789.90000000,8290.00000000,7789.90000000,8290.00000000,210.24330700,1518170459999,0,0,0,0,0",
        "1518170460000,8290.00000000,8369.00000000,8289.88000000,8320.14000000,114.17053500,1518170519999,0,0,0,0,0",
    ]
    # Official Spot API rows for 2018-02-10 00:00-00:01Z.
    DAILY_10_ROWS = [
        "1518220800000,8683.93000000,8683.93000000,8650.00000000,8650.00000000,39.39002900,1518220859999,0,0,0,0,0",
        "1518220860000,8661.89000000,8661.90000000,8640.48000000,8641.44000000,19.94628100,1518220919999,0,0,0,0,0",
    ]

    def test_neo_legacy_exceptions_are_exact_month_and_sha_only(self) -> None:
        expected = {
            ("binance_spot", "NEOUSDT", "1m", "2017-12"):
                "2dc41ede71f9255dbd6f65f001c31190e94c01d03fe9c1ccd903784aac1d2ab6",
            ("binance_spot", "NEOUSDT", "1m", "2018-02"):
                "713a65473a370430226e4e519c71f75635c9728e7b300738d7967689e0ebd93c",
        }
        for key, digest in expected.items():
            self.assertEqual(archives.LEGACY_NON_ALIGNED_MONTHLY_SHA256[key], digest)
            self.assertFalse(
                archives.is_known_legacy_non_aligned_archive(*key, b"not-the-official-zip")
            )
        self.assertNotIn(
            ("binance_spot", "NEOUSDT", "1m", "2018-01"),
            archives.LEGACY_NON_ALIGNED_MONTHLY_SHA256,
        )

    def test_real_monthly_fixture_remains_strictly_rejected(self) -> None:
        payload = archive_bytes(self.MONTHLY_ROWS)
        with self.assertRaisesRegex(ValueError, "timestamp is not 1m-aligned"):
            list(archives.iter_archive(payload, 1.0, "1m"))

    def test_exact_digest_uses_daily_candles_offline_without_rounding(self) -> None:
        monthly = archive_bytes(self.MONTHLY_ROWS)
        daily_payloads = {
            "2018-02-09": archive_bytes(self.DAILY_09_ROWS),
            "2018-02-10": archive_bytes(self.DAILY_10_ROWS),
        }
        key = ("binance_spot", "BTCUSDT", "1m", "2018-02")
        digest = hashlib.sha256(monthly).hexdigest()
        job = prefetch.PrefetchJob(*key[:2], key[3], {1.0}, {"BTC"})

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (
                patch.object(archives, "CACHE_ROOT", root),
                patch.object(archives, "month_dates", return_value=list(daily_payloads)),
                patch.dict(archives.LEGACY_NON_ALIGNED_MONTHLY_SHA256, {key: digest}, clear=True),
            ):
                monthly_path = archives.cache_path(*key)
                monthly_url = archives.archive_url(*key)
                publish_verified(monthly_path, monthly_url, monthly)

                def request(url: str) -> bytes:
                    for date, payload in daily_payloads.items():
                        daily_url = archives.daily_archive_url(
                            "binance_spot", "BTCUSDT", "1m", date
                        )
                        if url == f"{daily_url}.CHECKSUM":
                            return f"{hashlib.sha256(payload).hexdigest()}  package.zip\n".encode()
                        if url == daily_url:
                            return payload
                    raise AssertionError(f"unexpected request: {url}")

                with patch.object(archives, "request_bytes", side_effect=request) as network:
                    result = prefetch.prefetch_one(job)
                self.assertEqual(network.call_count, 4)
                self.assertEqual(result["status"], "downloaded")
                self.assertEqual(result["archiveFallback"], "official-daily-packages")
                self.assertEqual(result["fallbackPolicy"], archives.DAILY_FALLBACK_POLICY)
                self.assertEqual(result["dailyPackages"], 2)
                self.assertEqual(result["candleRows"], 4)
                report = prefetch.summary(
                    dry_run=False,
                    timeframe="1m",
                    workers=1,
                    requested_symbols=["BTC"],
                    selected_bases=["BTC"],
                    jobs=[job],
                    results=[result],
                    counts=Counter({"downloaded": 1}),
                )
                self.assertEqual(report["archiveFallbackPackages"], 1)
                self.assertEqual(report["archiveFallbackDailyPackages"], 2)
                self.assertEqual(report["archiveFallbackDownloadedDailyPackages"], 2)
                self.assertEqual(len(report["archiveFallbackDetails"]), 1)

                with patch.object(archives, "request_bytes") as network:
                    status = archives.load_cached_archive_status(*key)
                network.assert_not_called()
                self.assertEqual(status["archiveFallback"], "official-daily-packages")
                candles = list(archives.iter_archive(status["payload"], 1.0, "1m"))

        self.assertEqual(
            [item["time"] for item in candles],
            [1518170400, 1518170460, 1518220800, 1518220860],
        )
        self.assertEqual(candles[0]["high"], 8290.0)
        self.assertNotIn(1518170354, [item["time"] for item in candles])
        self.assertTrue(all(int(item["time"]) % 60 == 0 for item in candles))

    def test_fallback_cannot_mask_an_unexpected_or_modern_failure(self) -> None:
        invalid_ohlc = archive_bytes([
            "1518170400000,10,9,8,11,1,1518170459999,0,0,0,0,0",
        ])
        key = ("binance_spot", "BTCUSDT", "1m", "2018-02")
        with patch.dict(
            archives.LEGACY_NON_ALIGNED_MONTHLY_SHA256,
            {key: hashlib.sha256(invalid_ohlc).hexdigest()},
            clear=True,
        ):
            with self.assertRaisesRegex(RuntimeError, "unexpected reason"):
                archives.prepare_verified_daily_fallback(
                    *key, invalid_ohlc, archives.archive_url(*key)
                )

        modern = archive_bytes([
            "1704067220000,10,12,9,11,1,1704067279999,0,0,0,0,0",
        ])
        self.assertFalse(
            archives.is_known_legacy_non_aligned_archive(
                "binance_spot", "BTCUSDT", "1m", "2024-01", modern
            )
        )
        with self.assertRaisesRegex(ValueError, "not 1m-aligned"):
            list(archives.iter_archive(modern, 1.0, "1m"))

    def test_daily_404_is_evidenced_but_does_not_mark_month_unavailable(self) -> None:
        monthly = archive_bytes(self.MONTHLY_ROWS)
        key = ("binance_spot", "BTCUSDT", "1m", "2018-02")
        digest = hashlib.sha256(monthly).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (
                patch.object(archives, "CACHE_ROOT", root),
                patch.object(archives, "month_dates", return_value=["2018-02-09"]),
                patch.dict(archives.LEGACY_NON_ALIGNED_MONTHLY_SHA256, {key: digest}, clear=True),
                patch.object(
                    archives,
                    "request_bytes",
                    side_effect=archives.ArchiveUnavailable("official daily 404"),
                ),
                self.assertRaisesRegex(RuntimeError, "daily fallback is unavailable"),
            ):
                archives.prepare_verified_daily_fallback(
                    *key, monthly, archives.archive_url(*key)
                )
            daily_path = root / key[0] / key[1] / key[2] / "daily" / "2018-02-09.zip"
            monthly_path = root / key[0] / key[1] / key[2] / f"{key[3]}.zip"
            self.assertTrue(archives.unavailable_sidecar_path(daily_path).is_file())
            self.assertFalse(archives.unavailable_sidecar_path(monthly_path).exists())
            self.assertFalse(archives.daily_fallback_sidecar_path(monthly_path).exists())

    def test_unaligned_daily_payload_never_commits_fallback_manifest(self) -> None:
        monthly = archive_bytes(self.MONTHLY_ROWS)
        bad_daily = archive_bytes([
            "1518170414789,10,12,9,11,1,1518170474788,0,0,0,0,0",
        ])
        key = ("binance_spot", "BTCUSDT", "1m", "2018-02")
        digest = hashlib.sha256(monthly).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (
                patch.object(archives, "CACHE_ROOT", root),
                patch.object(archives, "month_dates", return_value=["2018-02-09"]),
                patch.dict(archives.LEGACY_NON_ALIGNED_MONTHLY_SHA256, {key: digest}, clear=True),
            ):
                daily_url = archives.daily_archive_url(*key[:3], "2018-02-09")

                def request(url: str) -> bytes:
                    if url.endswith(".CHECKSUM"):
                        return f"{hashlib.sha256(bad_daily).hexdigest()} package.zip\n".encode()
                    if url == daily_url:
                        return bad_daily
                    raise AssertionError(url)

                with (
                    patch.object(archives, "request_bytes", side_effect=request),
                    self.assertRaisesRegex(ValueError, "not 1m-aligned"),
                ):
                    archives.prepare_verified_daily_fallback(
                        *key, monthly, archives.archive_url(*key)
                    )
                manifest = archives.daily_fallback_sidecar_path(
                    archives.cache_path(*key)
                )
                self.assertFalse(manifest.exists())


class CliTests(unittest.TestCase):
    def test_dry_run_reads_once_and_never_starts_package_work(self) -> None:
        index = {"symbols": {"TEST": {"timeframes": {"1m": frame()}}}}
        stdout = io.StringIO()
        with (
            patch.object(sys, "argv", ["prefetch_binance_archives.py", "--dry-run", "--symbols", "TEST"]),
            patch.object(prefetch, "read_index", return_value=index) as reader,
            patch.object(prefetch, "run_prefetch") as runner,
            redirect_stdout(stdout),
        ):
            prefetch.main()
        output = json.loads(stdout.getvalue())
        self.assertEqual(output["status"], "planned")
        self.assertEqual(output["timeframe"], "1m")
        reader.assert_called_once_with()
        runner.assert_not_called()

    def test_fatal_worker_result_exits_one_after_final_json(self) -> None:
        job = prefetch.PrefetchJob("binance", "TESTUSDT", "2024-01", {1.0}, {"TEST"})
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            patch.object(sys, "argv", ["prefetch_binance_archives.py", "--workers", "1"]),
            patch.object(prefetch, "read_index", return_value={"symbols": {}}),
            patch.object(prefetch, "build_jobs", return_value=([job], ["TEST"])),
            patch.object(prefetch, "prefetch_one", return_value={
                "status": "fatal", "source": "binance", "marketSymbol": "TESTUSDT",
                "month": "2024-01", "error": "parser failed",
            }),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
            self.assertRaises(SystemExit) as raised,
        ):
            prefetch.main()
        self.assertEqual(raised.exception.code, 1)
        self.assertEqual(json.loads(stdout.getvalue())["fatalPackages"], 1)
        self.assertIn('"fatal":1', stderr.getvalue())

    def test_workers_are_bounded(self) -> None:
        with self.assertRaises(argparse.ArgumentTypeError):
            prefetch.bounded_workers(str(prefetch.MAX_WORKERS + 1))


if __name__ == "__main__":
    unittest.main()
