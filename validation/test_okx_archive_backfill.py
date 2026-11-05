from __future__ import annotations

import io
import http.client
import copy
import sys
import tempfile
import unittest
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch


sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_okx_archives as okx
import okx_exact_duplicate_policy as exact_policy


def package(month: str = "2024-03") -> okx.Package:
    filename = f"BTC-USDT-SWAP-candlesticks-{month}.zip"
    return okx.Package(
        market_symbol="BTC-USDT-SWAP",
        inst_family="BTC-USDT",
        month=month,
        filename=filename,
        url=f"https://static.okx.com/archive/{filename}?v=999",
        size_mb=1.18,
    )


def spot_package(month: str = "2024-03") -> okx.Package:
    filename = f"BTC-USDT-candlesticks-{month}.zip"
    return okx.Package(
        market_symbol="BTC-USDT",
        inst_family="BTC-USDT",
        month=month,
        filename=filename,
        url=f"https://static.okx.com/archive/{filename}?v=999",
        size_mb=1.18,
        inst_type="SPOT",
    )


def archive_bytes(rows: list[list[str]], member: str | None = None) -> bytes:
    output = io.BytesIO()
    csv_rows = [okx.CSV_HEADER, *rows]
    csv_text = "\n".join(",".join(row) for row in csv_rows) + "\n"
    expected = member or "BTC-USDT-SWAP-candlesticks-2024-03.csv"
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(expected, csv_text)
    return output.getvalue()


class ArchiveTransportTests(unittest.TestCase):
    @staticmethod
    def response(read_value: bytes | BaseException) -> MagicMock:
        response = MagicMock()
        if isinstance(read_value, BaseException):
            response.read.side_effect = read_value
        else:
            response.read.return_value = read_value
        context = MagicMock()
        context.__enter__.return_value = response
        context.__exit__.return_value = False
        return context

    def test_incomplete_read_retries_then_returns_only_complete_payload(self) -> None:
        partial = http.client.IncompleteRead(b"half", 8)
        with (
            patch.object(
                okx.urllib.request,
                "urlopen",
                side_effect=[self.response(partial), self.response(b"complete")],
            ) as opened,
            patch.object(okx.time, "sleep"),
        ):
            self.assertEqual(okx.request_bytes("https://static.okx.com/test.zip"), b"complete")
        self.assertEqual(opened.call_count, 2)

    def test_persistent_incomplete_read_is_wrapped_and_never_cached(self) -> None:
        archive_package = package()
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory)
            with (
                patch.object(
                    okx.urllib.request,
                    "urlopen",
                    side_effect=[
                        self.response(http.client.IncompleteRead(b"half", 8))
                        for _ in range(4)
                    ],
                ) as opened,
                patch.object(okx.time, "sleep"),
                self.assertRaisesRegex(RuntimeError, "after retries"),
            ):
                okx.load_validated_archive_payload(archive_package, 1.0, cache_root)
            self.assertEqual(opened.call_count, 4)
            self.assertFalse(okx.cache_path(archive_package, cache_root).exists())
            self.assertEqual(list(cache_root.rglob("*.tmp")), [])


class AtomicCachePublishTests(unittest.TestCase):
    def test_transient_permission_error_retries_then_atomically_publishes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "package.zip"
            real_replace = okx.os.replace
            calls = 0

            def transient_replace(source: Path, destination: Path) -> None:
                nonlocal calls
                calls += 1
                if calls < 3:
                    raise PermissionError(13, "simulated WinError 5")
                real_replace(source, destination)

            with (
                patch.object(okx.os, "replace", side_effect=transient_replace),
                patch.object(okx.time, "sleep") as slept,
            ):
                okx.write_bytes_atomic(target, b"complete-package")

            self.assertEqual(calls, 3)
            self.assertEqual(slept.call_count, 2)
            self.assertEqual(target.read_bytes(), b"complete-package")
            self.assertEqual(list(target.parent.glob("*.tmp")), [])

    def test_explicit_winerror_five_oserror_is_also_bounded_and_retryable(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "package.zip"
            real_replace = okx.os.replace
            denied = OSError("access denied")
            denied.winerror = 5
            calls = 0

            def replace_after_winerror(source: Path, destination: Path) -> None:
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise denied
                real_replace(source, destination)

            with (
                patch.object(okx.os, "replace", side_effect=replace_after_winerror),
                patch.object(okx.time, "sleep") as slept,
            ):
                okx.write_bytes_atomic(target, b"complete-package")
            slept.assert_called_once()
            self.assertEqual(target.read_bytes(), b"complete-package")

    def test_persistent_permission_error_preserves_old_target_and_removes_temp(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "package.zip"
            target.write_bytes(b"last-known-valid")
            with (
                patch.object(
                    okx.os,
                    "replace",
                    side_effect=PermissionError(13, "persistent WinError 5"),
                ) as replaced,
                patch.object(okx.time, "sleep") as slept,
                self.assertRaises(PermissionError),
            ):
                okx.write_bytes_atomic(target, b"new-complete-package")

            self.assertEqual(replaced.call_count, okx.CACHE_REPLACE_ATTEMPTS)
            self.assertEqual(slept.call_count, okx.CACHE_REPLACE_ATTEMPTS - 1)
            self.assertEqual(target.read_bytes(), b"last-known-valid")
            self.assertEqual(list(target.parent.glob("*.tmp")), [])

    def test_non_permission_replace_error_is_never_retried(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "package.zip"
            with (
                patch.object(okx.os, "replace", side_effect=OSError("disk failure")) as replaced,
                patch.object(okx.time, "sleep") as slept,
                self.assertRaisesRegex(OSError, "disk failure"),
            ):
                okx.write_bytes_atomic(target, b"complete-package")
            replaced.assert_called_once()
            slept.assert_not_called()
            self.assertFalse(target.exists())
            self.assertEqual(list(target.parent.glob("*.tmp")), [])


class PublicManifestTests(unittest.TestCase):
    def test_instrument_manifest_accepts_unrelated_coin_margined_families(self) -> None:
        payload = {
            "code": "0",
            "data": {"instList": ["BTC-USDT", "SOL-USD_UM"]},
        }
        self.assertEqual(
            okx.parse_instruments_response(payload),
            {"BTC-USDT", "SOL-USD_UM"},
        )

    def test_parses_observed_public_download_response(self) -> None:
        payload = {
            "code": "0",
            "data": {
                "begin": "1704067200000",
                "end": "1711843200000",
                "details": [
                    {
                        "instFamily": "BTC-USDT",
                        "instId": "",
                        "instType": "SWAP",
                        "groupDetails": [
                            {
                                "dateTs": "1709222400000",
                                "filename": "BTC-USDT-SWAP-candlesticks-2024-03.zip",
                                "sizeMB": "1.18",
                                "url": (
                                    "https://static.okx.com/cdn/okex/traderecords/"
                                    "candlesticks/monthly/202403/"
                                    "BTC-USDT-SWAP-candlesticks-2024-03.zip?v=999"
                                ),
                            }
                        ],
                    }
                ],
                "totalSizeMB": "1.18",
            },
            "msg": "",
        }
        parsed = okx.parse_download_response(
            payload,
            expected_family="BTC-USDT",
            expected_market_symbol="BTC-USDT-SWAP",
            allowed_months={"2024-03"},
        )
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0].month, "2024-03")
        self.assertEqual(parsed[0].size_mb, 1.18)
        self.assertTrue(parsed[0].url.startswith("https://static.okx.com/"))

    def test_rejects_filename_that_does_not_match_instrument_id(self) -> None:
        payload = {
            "code": "0",
            "data": {
                "details": [{
                    "instFamily": "BTC-USDT",
                    "instType": "SWAP",
                    "groupDetails": [{
                        "filename": "ETH-USDT-SWAP-candlesticks-2024-03.zip",
                        "sizeMB": "1",
                        "url": "https://static.okx.com/ETH-USDT-SWAP-candlesticks-2024-03.zip",
                    }],
                }],
            },
        }
        with self.assertRaisesRegex(okx.PublicResponseError, "filename"):
            okx.parse_download_response(
                payload,
                "BTC-USDT",
                "BTC-USDT-SWAP",
                {"2024-03"},
            )

    def test_ignores_valid_adjacent_month_returned_by_live_service(self) -> None:
        payload = {
            "code": "0",
            "data": {"details": [{
                "instFamily": "BTC-USDT",
                "instType": "SWAP",
                "groupDetails": [{
                    "filename": "BTC-USDT-SWAP-candlesticks-2024-04.zip",
                    "sizeMB": "1",
                    "url": "https://static.okx.com/BTC-USDT-SWAP-candlesticks-2024-04.zip",
                }],
            }]},
        }
        self.assertEqual(
            okx.parse_download_response(payload, "BTC-USDT", "BTC-USDT-SWAP", {"2024-03"}),
            [],
        )

    def test_query_batches_never_exceed_six_consecutive_months(self) -> None:
        months = list(okx.iter_months("2023-07", "2024-03"))
        batches = okx.month_batches(months)
        self.assertEqual([len(batch) for batch in batches], [5, 4])
        self.assertEqual(batches[1][0], "2023-12")
        payload = okx.download_payload("BTC-USDT", batches[0])
        self.assertEqual(payload["module"], "2")
        self.assertEqual(payload["dateQuery"]["dateAggrType"], "monthly")

    def test_spot_payload_and_manifest_use_exact_inst_id(self) -> None:
        request = okx.download_payload(
            "CSPR-USDT",
            ["2022-10"],
            inst_type="SPOT",
            market_symbol="CSPR-USDT",
        )
        self.assertEqual(request["instType"], "SPOT")
        self.assertEqual(request["instQueryParam"], {"instIdList": ["CSPR-USDT"]})
        payload = {
            "code": "0",
            "data": {"details": [{
                "instFamily": "",
                "instId": "CSPR-USDT",
                "instType": "SPOT",
                "groupDetails": [{
                    "filename": "CSPR-USDT-candlesticks-2022-10.zip",
                    "sizeMB": "1.25",
                    "url": "https://static.okx.com/candlesticks/monthly/202210/CSPR-USDT-candlesticks-2022-10.zip?v=999",
                }],
            }]},
        }
        packages = okx.parse_download_response(
            payload,
            expected_family="CSPR-USDT",
            expected_market_symbol="CSPR-USDT",
            allowed_months={"2022-10"},
            expected_inst_type="SPOT",
        )
        self.assertEqual(len(packages), 1)
        self.assertEqual(packages[0].inst_type, "SPOT")

    def test_spot_manifest_rejects_family_substitution(self) -> None:
        payload = {
            "code": "0",
            "data": {"details": [{
                "instFamily": "CSPR-USDT",
                "instId": "GODS-USDT",
                "instType": "SPOT",
                "groupDetails": [],
            }]},
        }
        with self.assertRaises(okx.PublicResponseError):
            okx.parse_download_response(
                payload,
                expected_family="CSPR-USDT",
                expected_market_symbol="CSPR-USDT",
                allowed_months={"2022-10"},
                expected_inst_type="SPOT",
            )


class ArchiveCsvTests(unittest.TestCase):
    def test_parses_validated_one_minute_csv_at_utc8_month_boundary(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        payload = archive_bytes([
            ["BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start), "0"],
            ["BTC-USDT-SWAP", "105", "108", "101", "103", "3", "0.03", "309", str(start + 60_000), "1"],
        ])
        parsed = okx.parse_archive(payload, package(), price_factor=1.0)
        self.assertEqual([row["time"] for row in parsed], [start // 1000, start // 1000 + 60])
        self.assertEqual(parsed[0]["high"], 110.0)
        self.assertEqual(parsed[0]["volume"], 2.0)

    def test_skips_only_two_byte_identical_raw_duplicate_rows(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        first = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start), "1",
        ]
        normalized_duplicate = list(first)
        following = [
            "BTC-USDT-SWAP", "105", "108", "101", "103", "3", "0.03", "309", str(start + 60_000), "1",
        ]
        stats: dict[str, int] = {}
        parsed = okx.parse_archive(
            archive_bytes([first, normalized_duplicate, following]),
            package(),
            stats=stats,
        )
        self.assertEqual([row["time"] for row in parsed], [start // 1000, start // 1000 + 60])
        self.assertEqual(stats["exactDuplicateRows"], 1)
        self.assertEqual(stats["legacyMissingAuxVolumeRows"], 0)
        self.assertEqual(stats["legacySpotMissingQuoteVolumeRows"], 0)
        self.assertEqual(stats["timestampMultiplicityHistogram"], {"1": 1, "2": 1})

    def test_complete_parser_audit_contract_rejects_every_missing_field(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        row = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02",
            "210", str(start), "1",
        ]
        stats: dict[str, object] = {}
        okx.parse_archive(archive_bytes([row]), package(), stats=stats)
        self.assertEqual(
            set(okx.strict_audit_stats(stats)), set(okx.OKX_AUDIT_STAT_KEYS)
        )
        for field in okx.OKX_AUDIT_STAT_KEYS:
            candidate = dict(stats)
            candidate.pop(field)
            with self.subTest(field=field), self.assertRaisesRegex(
                okx.ArchiveValidationError, "audit stats are incomplete"
            ):
                okx.strict_audit_stats(candidate)

    def test_accepts_only_paired_exact_none_aux_volumes_and_counts_physical_rows(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        legacy = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "None", "None", str(start), "1",
        ]
        stats: dict[str, int] = {}
        parsed = okx.parse_archive(
            archive_bytes([legacy, list(legacy)]),
            package(),
            stats=stats,
        )
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["volume"], 2.0)
        self.assertEqual(stats["exactDuplicateRows"], 1)
        self.assertEqual(stats["legacyMissingAuxVolumeRows"], 2)
        self.assertEqual(stats["legacySpotMissingQuoteVolumeRows"], 0)

    def test_accepts_only_spot_numeric_ccy_with_exact_none_quote_and_counts_rows(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        archive_package = spot_package()
        member = archive_package.filename.removesuffix(".zip") + ".csv"
        first = [
            "BTC-USDT", "100", "110", "90", "105", "2", "210", "None", str(start), "1",
        ]
        normalized_duplicate = list(first)
        stats: dict[str, int] = {}
        parsed = okx.parse_archive(
            archive_bytes([first, normalized_duplicate], member=member),
            archive_package,
            stats=stats,
        )
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["volume"], 2.0)
        self.assertEqual(stats["exactDuplicateRows"], 1)
        self.assertEqual(stats["legacyMissingAuxVolumeRows"], 0)
        self.assertEqual(stats["legacySpotMissingQuoteVolumeRows"], 2)

    def test_spot_missing_quote_shape_remains_narrow_and_fail_closed(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        archive_package = spot_package()
        member = archive_package.filename.removesuffix(".zip") + ".csv"
        invalid_pairs = [
            ("None", "2"),
            ("None", "none"),
            ("", "None"),
            ("none", "None"),
            ("NULL", "None"),
            ("NaN", "None"),
            ("-1", "None"),
            ("1", "none"),
            ("1", "NULL"),
            ("1", ""),
        ]
        for volume_ccy, volume_quote in invalid_pairs:
            row = [
                "BTC-USDT", "100", "110", "90", "105", "2",
                volume_ccy, volume_quote, str(start), "1",
            ]
            with self.subTest(pair=(volume_ccy, volume_quote)), self.assertRaises(
                okx.ArchiveValidationError
            ):
                okx.parse_archive(
                    archive_bytes([row], member=member), archive_package
                )
        for invalid_main_volume in ("None", "", "NaN", "-1"):
            row = [
                "BTC-USDT", "100", "110", "90", "105", invalid_main_volume,
                "210", "None", str(start), "1",
            ]
            with self.subTest(main_volume=invalid_main_volume), self.assertRaises(
                okx.ArchiveValidationError
            ):
                okx.parse_archive(
                    archive_bytes([row], member=member), archive_package
                )

    def test_spot_duplicate_compares_the_complete_auxiliary_shape(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        archive_package = spot_package()
        member = archive_package.filename.removesuffix(".zip") + ".csv"
        first = [
            "BTC-USDT", "100", "110", "90", "105", "2", "210", "None", str(start), "1",
        ]
        conflicting = list(first)
        conflicting[7] = "210"
        with self.assertRaisesRegex(
            okx.ArchiveValidationError, "conflicting duplicate timestamp"
        ):
            okx.parse_archive(
                archive_bytes([first, conflicting], member=member), archive_package
            )

    def test_rejects_all_other_missing_or_invalid_aux_volume_spellings(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        base = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "1", "2", str(start), "1",
        ]
        invalid_pairs = [
            ("None", "2"),
            ("1", "None"),
            ("none", "none"),
            ("NULL", "NULL"),
            ("", ""),
            ("NaN", "NaN"),
            ("-1", "2"),
        ]
        for volume_ccy, volume_quote in invalid_pairs:
            row = list(base)
            row[6:8] = [volume_ccy, volume_quote]
            with self.subTest(pair=(volume_ccy, volume_quote)), self.assertRaises(
                okx.ArchiveValidationError
            ):
                okx.parse_archive(archive_bytes([row]), package())

    def test_main_volume_remains_strict_when_aux_volumes_are_legacy_none(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        base = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "None", "None", str(start), "1",
        ]
        for invalid_volume in ("None", "", "NaN", "-1"):
            row = list(base)
            row[5] = invalid_volume
            with self.subTest(volume=invalid_volume), self.assertRaises(
                okx.ArchiveValidationError
            ):
                okx.parse_archive(archive_bytes([row]), package())

    def test_same_timestamp_with_any_conflicting_field_is_fatal(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        first = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start), "1",
        ]
        conflicts = {
            "open": (1, "101"),
            "high": (2, "111"),
            "low": (3, "89"),
            "close": (4, "106"),
            "volume": (5, "3"),
            "volume_ccy": (6, "0.03"),
            "volume_quote": (7, "211"),
            "confirm": (9, "0"),
        }
        for label, (index, value) in conflicts.items():
            second = list(first)
            second[index] = value
            with self.subTest(field=label), self.assertRaisesRegex(
                okx.ArchiveValidationError,
                "conflicting duplicate timestamp",
            ):
                okx.parse_archive(archive_bytes([first, second]), package())

    def test_rejects_numeric_spelling_drift_in_an_ordinary_duplicate(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        first = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start), "1",
        ]
        drifted = list(first)
        drifted[1] = "100.0"
        with self.assertRaisesRegex(okx.ArchiveValidationError, "conflicting duplicate"):
            okx.parse_archive(archive_bytes([first, drifted]), package())

    def test_rejects_four_identical_rows_instead_of_aggregating_them(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        row = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start), "1",
        ]
        with self.assertRaisesRegex(okx.ArchiveValidationError, "conflicting duplicate"):
            okx.parse_archive(archive_bytes([row, row, row, row]), package())

    def test_timestamp_that_moves_backwards_remains_fatal(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        later = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start + 60_000), "1",
        ]
        earlier = list(later)
        earlier[8] = str(start)
        with self.assertRaisesRegex(okx.ArchiveValidationError, "move backwards"):
            okx.parse_archive(archive_bytes([later, earlier]), package())

    def test_frame_metadata_and_report_count_exact_archive_duplicates(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        row = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "None", "None", str(start), "1",
        ]
        following = [
            "BTC-USDT-SWAP", "105", "108", "101", "103", "3", "0.03", "309", str(start + 60_000), "1",
        ]
        payload = archive_bytes([row, list(row), following])
        archive_package = package()
        jobs = [{
            "base": "BTC",
            "marketSymbol": archive_package.market_symbol,
            "instFamily": archive_package.inst_family,
            "month": archive_package.month,
            "priceFactor": 1.0,
            "clipRanges": [{"start": start, "end": start + 120_000}],
        }]
        frame = {"file": "/data/history/BTC/1m.json"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache_root = root / "cache"
            original_request = okx.request_bytes
            try:
                okx.request_bytes = lambda url: payload
                report = okx.apply_frame_packages(
                    "BTC",
                    frame,
                    jobs,
                    {(archive_package.market_symbol, archive_package.month): archive_package},
                    workers=1,
                    root=root,
                    cache_root=cache_root,
                )
            finally:
                okx.request_bytes = original_request
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["added"], 2)
        self.assertEqual(report["exactDuplicateRows"], 1)
        self.assertEqual(report["legacyMissingAuxVolumeRows"], 2)
        self.assertEqual(report["legacySpotMissingQuoteVolumeRows"], 0)
        self.assertEqual(frame["okxArchiveBackfill"]["version"], 2)
        self.assertEqual(frame["okxArchiveBackfill"]["exactDuplicateRows"], 1)
        self.assertEqual(frame["okxArchiveBackfill"]["legacyMissingAuxVolumeRows"], 2)
        self.assertEqual(
            frame["okxArchiveBackfill"]["legacySpotMissingQuoteVolumeRows"], 0
        )
        self.assertEqual(
            frame["okxArchiveBackfill"]["legacyAuxVolumePolicy"],
            "accept-paired-exact-None",
        )

    def test_spot_missing_quote_count_reaches_report_and_frame_metadata(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        archive_package = spot_package()
        member = archive_package.filename.removesuffix(".zip") + ".csv"
        row = [
            "BTC-USDT", "100", "110", "90", "105", "2", "210", "None", str(start), "1",
        ]
        payload = archive_bytes([row, list(row)], member=member)
        jobs = [{
            "base": "BTC",
            "marketSymbol": archive_package.market_symbol,
            "instFamily": archive_package.inst_family,
            "month": archive_package.month,
            "priceFactor": 1.0,
            "clipRanges": [{"start": start, "end": start + 60_000}],
        }]
        frame = {"file": "/data/history/BTC/1m.json"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(okx, "request_bytes", return_value=payload):
                report = okx.apply_frame_packages(
                    "BTC",
                    frame,
                    jobs,
                    {(archive_package.market_symbol, archive_package.month): archive_package},
                    workers=1,
                    root=root,
                    cache_root=root / "cache",
                )
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["exactDuplicateRows"], 1)
        self.assertEqual(report["legacyMissingAuxVolumeRows"], 0)
        self.assertEqual(report["legacySpotMissingQuoteVolumeRows"], 2)
        metadata = frame["okxArchiveBackfill"]
        self.assertEqual(metadata["legacyMissingAuxVolumeRows"], 0)
        self.assertEqual(metadata["legacySpotMissingQuoteVolumeRows"], 2)
        self.assertEqual(
            metadata["legacySpotMissingQuoteVolumePolicy"],
            "accept-SPOT-finite-nonnegative-vol_ccy-with-exact-None-vol_quote",
        )

    def test_summary_aggregates_legacy_and_duplicate_counts_independently(self) -> None:
        summary = okx.summarize(
            False,
            [],
            {},
            [],
            0,
            [
                {
                    "status": "complete",
                    "exactDuplicateRows": 3,
                    "legacyMissingAuxVolumeRows": 5,
                    "legacySpotMissingQuoteVolumeRows": 13,
                },
                {
                    "status": "complete",
                    "exactDuplicateRows": 7,
                    "legacyMissingAuxVolumeRows": 11,
                    "legacySpotMissingQuoteVolumeRows": 17,
                },
            ],
        )
        self.assertEqual(summary["exactDuplicateRows"], 10)
        self.assertEqual(summary["legacyMissingAuxVolumeRows"], 16)
        self.assertEqual(summary["legacySpotMissingQuoteVolumeRows"], 30)

    def test_rejects_wrong_csv_instrument_and_member_name(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        wrong_instrument = archive_bytes([[
            "ETH-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start), "1",
        ]])
        with self.assertRaisesRegex(okx.ArchiveValidationError, "instrument mismatch"):
            okx.parse_archive(wrong_instrument, package())

        wrong_member = archive_bytes([[
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start), "1",
        ]], member="nested/data.csv")
        with self.assertRaisesRegex(okx.ArchiveValidationError, "member"):
            okx.parse_archive(wrong_member, package())

    def test_rejects_invalid_ohlc_and_out_of_month_time(self) -> None:
        start, end = okx.archive_month_bounds_ms("2024-03")
        invalid_ohlc = archive_bytes([[
            "BTC-USDT-SWAP", "100", "95", "90", "105", "2", "0.02", "210", str(start), "1",
        ]])
        with self.assertRaisesRegex(okx.ArchiveValidationError, "OHLC"):
            okx.parse_archive(invalid_ohlc, package())

        outside = archive_bytes([[
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(end), "1",
        ]])
        with self.assertRaisesRegex(okx.ArchiveValidationError, "outside"):
            okx.parse_archive(outside, package())

    def test_rejects_member_with_failed_zip_crc(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        row = [
            "BTC-USDT-SWAP", "100", "110", "90", "105", "2", "0.02", "210", str(start), "1",
        ]
        output = io.BytesIO()
        csv_text = "\n".join([",".join(okx.CSV_HEADER), ",".join(row)]) + "\n"
        with zipfile.ZipFile(output, "w", zipfile.ZIP_STORED) as archive:
            archive.writestr("BTC-USDT-SWAP-candlesticks-2024-03.csv", csv_text)
        corrupted = bytearray(output.getvalue())
        offset = corrupted.find(b"BTC-USDT-SWAP,100")
        self.assertGreater(offset, 0)
        corrupted[offset] ^= 1
        with self.assertRaisesRegex(okx.ArchiveValidationError, "CRC"):
            okx.parse_archive(bytes(corrupted), package())


class ExactLegacyConflictPolicyTests(unittest.TestCase):
    @staticmethod
    def identity(item: dict, **overrides: object) -> dict:
        values = {
            "source": item.get("source", "okx_spot"),
            "inst_type": item.get("instType", "SPOT"),
            "market_symbol": item.get("marketSymbol", "UNKNOWN-USDT"),
            "month": item.get("month", "2021-05"),
            "url": item.get("canonicalUrl", "https://example.invalid/a.zip"),
            "filename": item.get("zipFilename", "a.zip"),
            "member": item.get("csvMember", "a.csv"),
            "header": item.get("csvHeader", exact_policy.CSV_HEADER),
            "zip_byte_length": item.get("zipByteLength", 1),
            "zip_sha256": item.get("zipSha256", "0" * 64),
            "csv_sha256": item.get("csvSha256", "1" * 64),
        }
        values.update(overrides)
        return values

    def test_only_three_exact_package_identities_are_reviewed(self) -> None:
        self.assertIsNone(
            exact_policy.package_policy(**self.identity({}))
        )
        for item in exact_policy.EXACT_PACKAGE_POLICIES:
            with self.subTest(symbol=item["marketSymbol"]):
                self.assertIs(exact_policy.package_policy(**self.identity(item)), item)

    def test_reviewed_identity_rejects_every_direct_identity_field_drift(self) -> None:
        item = exact_policy.EXACT_PACKAGE_POLICIES[0]
        drift = {
            "source": "okx",
            "inst_type": "SWAP",
            "url": item["canonicalUrl"] + "&x=1",
            "filename": "wrong.zip",
            "member": "wrong.csv",
            "header": (*exact_policy.CSV_HEADER[:-1], "wrong"),
            "zip_byte_length": item["zipByteLength"] + 1,
            "zip_sha256": "0" * 64,
            "csv_sha256": "1" * 64,
        }
        for field, value in drift.items():
            with self.subTest(field=field), self.assertRaisesRegex(
                exact_policy.ExactDuplicatePolicyError, "identity/digest mismatch"
            ):
                exact_policy.package_policy(**self.identity(item, **{field: value}))

    def test_all_five_frozen_x4_groups_select_only_the_explicit_tuple(self) -> None:
        groups = 0
        for item in exact_policy.EXACT_PACKAGE_POLICIES:
            for group in item["groups"]:
                groups += 1
                selected = exact_policy.resolve_group(
                    item, group["openTime"], group["rows"], group["csvLineNumbers"]
                )
                if item["selectionPolicy"] == "exact-rest-bound-row":
                    record = next(
                        row for row in item["restEvidence"]
                        if row["openTime"] == group["openTime"]
                    )
                    rest = exact_policy.replay_rest_evidence(record)
                    expected = (
                        item["marketSymbol"], *rest[1:7], "None", rest[0], rest[8]
                    )
                    self.assertEqual(selected, expected)
                else:
                    self.assertEqual(selected[0:6] + selected[8:10], group["rows"][1][0:6] + group["rows"][1][8:10])
        self.assertEqual(groups, 5)

    def test_x4_group_rejects_count_order_line_and_every_tuple_field_drift(self) -> None:
        item = exact_policy.EXACT_PACKAGE_POLICIES[1]
        group = item["groups"][0]
        bad_cases: list[tuple[str, list[list[str]], list[int]]] = []
        original = [list(row) for row in group["rows"]]
        bad_cases.append(("count", original[:-1], list(group["csvLineNumbers"])[:-1]))
        reordered = copy.deepcopy(original)
        reordered[1], reordered[2] = reordered[2], reordered[1]
        bad_cases.append(("order", reordered, list(group["csvLineNumbers"])))
        bad_cases.append(("line", copy.deepcopy(original), [1, 2, 3, 4]))
        for field_index in range(10):
            rows = copy.deepcopy(original)
            rows[0][field_index] = rows[0][field_index] + "X"
            bad_cases.append((f"field-{field_index}", rows, list(group["csvLineNumbers"])))
        for label, rows, line_numbers in bad_cases:
            with self.subTest(case=label), self.assertRaises(
                exact_policy.ExactDuplicatePolicyError
            ):
                exact_policy.resolve_group(item, group["openTime"], rows, line_numbers)

    def _replay_temporary_raw(self, record: dict, raw: bytes):
        candidate = copy.deepcopy(record)
        candidate["rawByteLength"] = len(raw)
        candidate["rawSha256"] = __import__("hashlib").sha256(raw).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence_root = root / "validation/evidence/okx_reviewed_duplicates"
            path = root / candidate["rawEvidencePath"]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(__import__("base64").b64encode(raw) + b"\n")
            with patch.multiple(
                exact_policy, ROOT=root, REST_EVIDENCE_ROOT=evidence_root
            ):
                return exact_policy.replay_rest_evidence(candidate)

    def test_all_four_raw_rest_files_replay_exactly_offline(self) -> None:
        exact_policy.validate_evidence()
        rows = [exact_policy.replay_rest_evidence(item) for item in exact_policy._rest_records()]
        self.assertIsNone(rows[0])
        self.assertEqual([row[0] for row in rows[1:]], [
            "1621136160000", "1621154160000", "1621224120000",
        ])

    def test_rest_raw_path_url_length_sha_and_missing_file_drift_fail(self) -> None:
        package = exact_policy.EXACT_PACKAGE_POLICIES[1]
        group = package["groups"][0]
        for field, value in (
            ("canonicalUrl", "https://www.okx.com/wrong"),
            ("rawEvidencePath", "validation/evidence/okx_reviewed_duplicates/wrong.b64"),
            ("rawByteLength", 1),
            ("rawSha256", "0" * 64),
        ):
            candidate = copy.deepcopy(package)
            candidate["restEvidence"][0][field] = value
            with self.subTest(field=field), self.assertRaisesRegex(
                exact_policy.ExactDuplicatePolicyError, "policy was modified"
            ):
                exact_policy.resolve_group(
                    candidate, group["openTime"], group["rows"], group["csvLineNumbers"]
                )
        record = package["restEvidence"][0]
        with tempfile.TemporaryDirectory() as directory, patch.multiple(
            exact_policy,
            ROOT=Path(directory),
            REST_EVIDENCE_ROOT=Path(directory) / "validation/evidence/okx_reviewed_duplicates",
        ), self.assertRaisesRegex(exact_policy.ExactDuplicatePolicyError, "missing"):
            exact_policy.replay_rest_evidence(record)

    def test_rest_url_semantics_are_bound_to_package_target_and_exact_window(self) -> None:
        record = exact_policy.EXACT_PACKAGE_POLICIES[1]["restEvidence"][0]
        changes = {
            "marketSymbol": "CSPR-USDT",
            "openTime": str(int(record["openTime"]) + 60_000),
            "canonicalUrl": record["canonicalUrl"].replace("&bar=1m", "&bar=5m"),
        }
        for field, value in changes.items():
            candidate = copy.deepcopy(record)
            candidate[field] = value
            with self.subTest(field=field), self.assertRaisesRegex(
                exact_policy.ExactDuplicatePolicyError,
                "URL query/package/window drifted",
            ):
                exact_policy.replay_rest_evidence(candidate)

    def test_rest_raw_file_byte_tamper_fails_against_frozen_length_and_sha(self) -> None:
        record = exact_policy.EXACT_PACKAGE_POLICIES[1]["restEvidence"][0]
        raw = bytearray(exact_policy._read_exact_rest_bytes(record))
        raw[-2] ^= 1
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence_root = root / "validation/evidence/okx_reviewed_duplicates"
            path = root / record["rawEvidencePath"]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(__import__("base64").b64encode(bytes(raw)) + b"\n")
            with patch.multiple(
                exact_policy, ROOT=root, REST_EVIDENCE_ROOT=evidence_root
            ), self.assertRaisesRegex(
                exact_policy.ExactDuplicatePolicyError, "raw SHA-256 drifted"
            ):
                exact_policy.replay_rest_evidence(record)

    def test_rest_envelope_and_target_row_drift_fail_after_valid_hash_binding(self) -> None:
        record = exact_policy.EXACT_PACKAGE_POLICIES[1]["restEvidence"][0]
        raw = exact_policy._read_exact_rest_bytes(record)
        payload = __import__("json").loads(raw)
        cases = []
        changed = copy.deepcopy(payload); changed["code"] = "1"; cases.append(changed)
        changed = copy.deepcopy(payload); changed["msg"] = "not-empty"; cases.append(changed)
        changed = copy.deepcopy(payload); changed["extra"] = 1; cases.append(changed)
        changed = copy.deepcopy(payload); changed["data"][0] = ["bad"]; cases.append(changed)
        changed = copy.deepcopy(payload); changed["data"] = changed["data"][:-1]; cases.append(changed)
        changed = copy.deepcopy(payload)
        changed["data"][2][0] = "1621136159999"
        cases.append(changed)
        for index, candidate_payload in enumerate(cases):
            candidate_raw = __import__("json").dumps(
                candidate_payload, separators=(",", ":")
            ).encode()
            with self.subTest(case=index), self.assertRaises(
                exact_policy.ExactDuplicatePolicyError
            ):
                self._replay_temporary_raw(record, candidate_raw)

    def test_forged_rest_selection_from_replayed_row_is_rejected(self) -> None:
        for index in (1, 2):
            item = exact_policy.EXACT_PACKAGE_POLICIES[index]
            group = item["groups"][0]
            wrong = list(exact_policy.replay_rest_evidence(item["restEvidence"][0]))
            wrong[5] = wrong[5] + "9"
            with self.subTest(symbol=item["marketSymbol"]), patch.object(
                exact_policy, "replay_rest_evidence", return_value=wrong
            ), self.assertRaisesRegex(
                exact_policy.ExactDuplicatePolicyError, "selected tuple multiplicity"
            ):
                exact_policy.resolve_group(
                    item, group["openTime"], group["rows"], group["csvLineNumbers"]
                )

    def test_exact_counts_and_conflict_coverage_cannot_drift(self) -> None:
        item = exact_policy.EXACT_PACKAGE_POLICIES[0]
        expected_times = {group["openTime"] for group in item["groups"]}
        exact_policy.validate_package_counts(
            item,
            physical_rows=item["physicalRows"],
            unique_minutes=item["uniqueMinutes"],
            multiplicity_histogram=item["timestampMultiplicityHistogram"],
            resolved_times=expected_times,
        )
        for physical, unique, histogram, times in (
            (item["physicalRows"] + 1, item["uniqueMinutes"], item["timestampMultiplicityHistogram"], expected_times),
            (item["physicalRows"], item["uniqueMinutes"] + 1, item["timestampMultiplicityHistogram"], expected_times),
            (item["physicalRows"], item["uniqueMinutes"], {"2": 44640}, expected_times),
            (item["physicalRows"], item["uniqueMinutes"], item["timestampMultiplicityHistogram"], set()),
        ):
            with self.assertRaises(exact_policy.ExactDuplicatePolicyError):
                exact_policy.validate_package_counts(
                    item, physical_rows=physical, unique_minutes=unique,
                    multiplicity_histogram=histogram, resolved_times=times
                )


class SourceBoundaryTests(unittest.TestCase):
    def test_only_complete_okx_months_after_cutoff_are_planned_and_clipped(self) -> None:
        frame = {
            "requestedEnd": "2023-09-10T00:00:00+00:00",
            "sourceSegments": [
                {
                    "source": "binance_spot",
                    "marketSymbol": "BTCUSDT",
                    "start": "2023-07-01T00:00:00+00:00",
                    "end": "2023-08-01T00:00:00+00:00",
                },
                {
                    "source": "okx",
                    "marketSymbol": "BTC-USDT-SWAP",
                    "priceFactor": 1.0,
                    "start": "2023-07-15T00:00:00+00:00",
                    "end": "2023-08-10T00:00:00+00:00",
                },
                {
                    "source": "okx",
                    "marketSymbol": "BTC-USDT-SWAP",
                    "priceFactor": 1.0,
                    "start": "2023-09-01T00:00:00+00:00",
                    "end": None,
                },
            ],
        }
        now = int(datetime(2023, 9, 15, tzinfo=timezone.utc).timestamp() * 1000)
        jobs = okx.archive_jobs_for_frame("BTC", frame, now)
        self.assertEqual([job["month"] for job in jobs], ["2023-07", "2023-08"])
        july = jobs[0]["clipRanges"][0]
        august = jobs[1]["clipRanges"][0]
        self.assertEqual(july["start"], okx.repair.parse_iso_ms("2023-07-15T00:00:00+00:00"))
        self.assertEqual(july["end"], okx.archive_month_bounds_ms("2023-07")[1])
        self.assertEqual(august["start"], okx.archive_month_bounds_ms("2023-08")[0])
        self.assertEqual(august["end"], okx.repair.parse_iso_ms("2023-08-10T00:00:00+00:00"))

    def test_absent_source_segments_never_falls_back_to_frame_source(self) -> None:
        frame = {
            "source": "okx",
            "marketSymbol": "BTC-USDT-SWAP",
            "requestedStart": "2023-07-01T00:00:00+00:00",
            "requestedEnd": "2023-08-01T00:00:00+00:00",
        }
        now = int(datetime(2023, 9, 1, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(okx.archive_jobs_for_frame("BTC", frame, now), [])

    def test_spot_archives_are_planned_before_swap_archive_cutoff(self) -> None:
        frame = {
            "requestedEnd": "2021-07-10T00:00:00+00:00",
            "sourceSegments": [{
                "source": "okx_spot",
                "marketSymbol": "CSPR-USDT",
                "priceFactor": 1.0,
                "start": "2021-05-11T11:00:00+00:00",
                "end": "2021-07-10T00:01:00+00:00",
            }],
        }
        now = int(datetime(2021, 8, 1, tzinfo=timezone.utc).timestamp() * 1000)
        jobs = okx.archive_jobs_for_frame("CSPR", frame, now)
        self.assertEqual([job["month"] for job in jobs], ["2021-05", "2021-06", "2021-07"])
        self.assertTrue(all(job["instType"] == "SPOT" for job in jobs))
        self.assertTrue(all(job["instFamily"] == "CSPR-USDT" for job in jobs))


class IdempotenceTests(unittest.TestCase):
    def test_existing_rows_win_and_second_merge_adds_nothing(self) -> None:
        start, _ = okx.archive_month_bounds_ms("2024-03")
        first_time = start // 1000
        existing = [{
            "time": first_time,
            "open": 10.0,
            "high": 11.0,
            "low": 9.0,
            "close": 10.5,
            "volume": 7.0,
            "localEvidence": "keep-me",
        }]
        archive_rows = [
            {
                "time": first_time,
                "open": 100.0,
                "high": 110.0,
                "low": 90.0,
                "close": 105.0,
                "volume": 2.0,
            },
            {
                "time": first_time + 60,
                "open": 105.0,
                "high": 108.0,
                "low": 101.0,
                "close": 103.0,
                "volume": 3.0,
            },
        ]
        clips = [{"start": start, "end": start + 120_000}]
        first, added = okx.merge_rows(existing, archive_rows, clips)
        second, added_again = okx.merge_rows(first, archive_rows, clips)
        self.assertEqual(added, 1)
        self.assertEqual(added_again, 0)
        self.assertEqual(first, second)
        self.assertEqual(first[0]["close"], 10.5)
        self.assertEqual(first[0]["localEvidence"], "keep-me")


if __name__ == "__main__":
    unittest.main()
