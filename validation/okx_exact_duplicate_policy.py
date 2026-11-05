"""Frozen, package-exact policy for three reviewed OKX legacy archives.

This is intentionally not a numeric tolerance.  A reviewed exception is
eligible only when the market/month, ZIP digest, uncompressed CSV digest,
physical row count, unique-minute count, and every four-row conflict group
match the frozen evidence byte-for-byte.  For CRO/CSPR the published row is
derived by replaying frozen raw REST bytes; rows are never summed, rounded, or
selected by position.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
from pathlib import Path
from typing import Any, Sequence
from urllib.parse import parse_qsl, urlsplit


ROOT = Path(__file__).resolve().parents[1]
EVIDENCE_PATH = ROOT / "validation" / "reports" / "okx_legacy_duplicate_evidence.json"
EVIDENCE_SCHEMA = "okx-legacy-duplicate-evidence-v2"
REST_EVIDENCE_ROOT = ROOT / "validation" / "evidence" / "okx_reviewed_duplicates"
CSV_HEADER = (
    "instrument_name", "open", "high", "low", "close", "vol",
    "vol_ccy", "vol_quote", "open_time", "confirm",
)


class ExactDuplicatePolicyError(ValueError):
    """A package or duplicate group drifted from the reviewed evidence."""


# Full conflict rows are populated only from the separately captured official
# CSV evidence.  Keeping them as strings preserves distinctions that float
# conversion would erase.
EXACT_PACKAGE_POLICIES: tuple[dict[str, Any], ...] = (
    {
        "marketSymbol": "BSV-USDT",
        "month": "2021-05",
        "source": "okx_spot",
        "instType": "SPOT",
        "canonicalUrl": "https://static.okx.com/cdn/okex/traderecords/candlesticks/monthly/202105/BSV-USDT-candlesticks-2021-05.zip?v=999",
        "zipFilename": "BSV-USDT-candlesticks-2021-05.zip",
        "csvMember": "BSV-USDT-candlesticks-2021-05.csv",
        "csvHeader": CSV_HEADER,
        "zipByteLength": 1363821,
        "zipSha256": "c7f3711dbfcd74d18c88a91c0965d9511ab4b9ffe3eb9ea0401eebe2668a67fa",
        "csvSha256": "8c01bf528efe0c116220b57a7ee2ee38427c9dba6424c788a371ecaa0b9506b7",
        "physicalRows": 89284,
        "uniqueMinutes": 44640,
        "timestampMultiplicityHistogram": {"2": 44638, "4": 2},
        "selectionPolicy": "primary-ohlcv-identical-auxiliary-volume-not-published",
        "restEvidence": {
            "status": "instrument-delisted-code-51001-no-selection",
            "marketSymbol": "BSV-USDT",
            "openTime": "1621167420000",
            "canonicalUrl": "https://www.okx.com/api/v5/market/history-candles?instId=BSV-USDT&bar=1m&before=1621167299999&after=1621167540001&limit=300",
            "rawEvidencePath": "validation/evidence/okx_reviewed_duplicates/bsv_2021-05_1621167420000.code51001.raw.b64",
            "rawByteLength": 97,
            "rawSha256": "81eaffa8b3ca859ddb6a69ca80748b08dc16660b5f6076d724371730a7f58d83",
            "expectedCode": "51001",
            "checkedAtDate": "2026-08-14",
            "provenance": "direct-HTTPS-GET-exact-bytes-replayed-offline",
        },
        "groups": (
            {
                "openTime": "1621167420000",
                "csvLineNumbers": (45636, 45637, 45638, 45639),
                "rows": (
                    ("BSV-USDT", "323.75", "324.28", "323.55", "324.28", "152.46747", "49374.47655476", "None", "1621167420000", "1"),
                    ("BSV-USDT", "323.75", "324.28", "323.55", "324.28", "152.46747", "49374.47655476", "None", "1621167420000", "1"),
                    ("BSV-USDT", "323.75", "324.28", "323.55", "324.28", "152.46747", "49374.476554759996", "None", "1621167420000", "1"),
                    ("BSV-USDT", "323.75", "324.28", "323.55", "324.28", "152.46747", "49374.476554759996", "None", "1621167420000", "1"),
                ),
            },
            {
                "openTime": "1621220640000",
                "csvLineNumbers": (47412, 47413, 47414, 47415),
                "rows": (
                    ("BSV-USDT", "298.62", "299.67", "298.43", "299.43", "481.037243", "143736.07276670999", "None", "1621220640000", "1"),
                    ("BSV-USDT", "298.62", "299.67", "298.43", "299.43", "481.037243", "143736.07276670999", "None", "1621220640000", "1"),
                    ("BSV-USDT", "298.62", "299.67", "298.43", "299.43", "481.037243", "143736.07276671", "None", "1621220640000", "1"),
                    ("BSV-USDT", "298.62", "299.67", "298.43", "299.43", "481.037243", "143736.07276671", "None", "1621220640000", "1"),
                ),
            },
        ),
    },
    {
        "marketSymbol": "CRO-USDT",
        "month": "2021-05",
        "source": "okx_spot",
        "instType": "SPOT",
        "canonicalUrl": "https://static.okx.com/cdn/okex/traderecords/candlesticks/monthly/202105/CRO-USDT-candlesticks-2021-05.zip?v=999",
        "zipFilename": "CRO-USDT-candlesticks-2021-05.zip",
        "csvMember": "CRO-USDT-candlesticks-2021-05.csv",
        "csvHeader": CSV_HEADER,
        "zipByteLength": 1187001,
        "zipSha256": "e750abc3f7f0f4ff2258ac2160d8b83adbd22a602757a5bc45f14909e0347b05",
        "csvSha256": "04020b5365ea5becdc248ef9b7cff957eb59f198171a2c98dfaba41fad01fed3",
        "physicalRows": 89284,
        "uniqueMinutes": 44640,
        "timestampMultiplicityHistogram": {"2": 44638, "4": 2},
        "selectionPolicy": "exact-rest-bound-row",
        "restEvidence": (
            {
                "marketSymbol": "CRO-USDT",
                "openTime": "1621136160000",
                "canonicalUrl": "https://www.okx.com/api/v5/market/history-candles?instId=CRO-USDT&bar=1m&before=1621136039999&after=1621136280001&limit=300",
                "rawEvidencePath": "validation/evidence/okx_reviewed_duplicates/cro_2021-05_1621136160000.raw.b64",
                "rawByteLength": 579,
                "rawSha256": "a20fbcd598152c5c682d06179155db0e2a25cb2c5bdff92a229e5382db9f3195",
                "expectedCode": "0",
                "expectedDataRows": 5,
                "checkedAtDate": "2026-08-14",
                "provenance": "direct-HTTPS-GET-exact-bytes-replayed-offline",
            },
            {
                "marketSymbol": "CRO-USDT",
                "openTime": "1621154160000",
                "canonicalUrl": "https://www.okx.com/api/v5/market/history-candles?instId=CRO-USDT&bar=1m&before=1621154039999&after=1621154280001&limit=300",
                "rawEvidencePath": "validation/evidence/okx_reviewed_duplicates/cro_2021-05_1621154160000.raw.b64",
                "rawByteLength": 578,
                "rawSha256": "a57df3fac0535a046a6464192a7083632ac410dcf9dfcf158a04809b7694e173",
                "expectedCode": "0",
                "expectedDataRows": 5,
                "checkedAtDate": "2026-08-14",
                "provenance": "direct-HTTPS-GET-exact-bytes-replayed-offline",
            },
        ),
        "groups": (
            {
                "openTime": "1621136160000",
                "csvLineNumbers": (44594, 44595, 44596, 44597),
                "rows": (
                    ("CRO-USDT", "0.1586", "0.1587", "0.1586", "0.1586", "28142.631033999998", "4463.4820829924", "None", "1621136160000", "1"),
                    ("CRO-USDT", "0.1586", "0.1587", "0.1586", "0.1586", "28142.631033999998", "4463.4820829924", "None", "1621136160000", "1"),
                    ("CRO-USDT", "0.1586", "0.1587", "0.1586", "0.1586", "28142.631034", "4463.4820829924", "None", "1621136160000", "1"),
                    ("CRO-USDT", "0.1586", "0.1587", "0.1586", "0.1586", "28142.631034", "4463.4820829924", "None", "1621136160000", "1"),
                ),
            },
            {
                "openTime": "1621154160000",
                "csvLineNumbers": (45196, 45197, 45198, 45199),
                "rows": (
                    ("CRO-USDT", "0.163", "0.163", "0.1625", "0.1626", "106787.16476099999", "17369.9698911485", "None", "1621154160000", "1"),
                    ("CRO-USDT", "0.163", "0.163", "0.1625", "0.1626", "106787.16476099999", "17369.9698911485", "None", "1621154160000", "1"),
                    ("CRO-USDT", "0.163", "0.163", "0.1625", "0.1626", "106787.164761", "17369.9698911485", "None", "1621154160000", "1"),
                    ("CRO-USDT", "0.163", "0.163", "0.1625", "0.1626", "106787.164761", "17369.9698911485", "None", "1621154160000", "1"),
                ),
            },
        ),
    },
    {
        "marketSymbol": "CSPR-USDT",
        "month": "2021-05",
        "source": "okx_spot",
        "instType": "SPOT",
        "canonicalUrl": "https://static.okx.com/cdn/okex/traderecords/candlesticks/monthly/202105/CSPR-USDT-candlesticks-2021-05.zip?v=999",
        "zipFilename": "CSPR-USDT-candlesticks-2021-05.zip",
        "csvMember": "CSPR-USDT-candlesticks-2021-05.csv",
        "csvHeader": CSV_HEADER,
        "zipByteLength": 847412,
        "zipSha256": "f1e13dc51bbade80361b7eadd36d7e4170008b34a3a72d94b3d2e5c0870789e7",
        "csvSha256": "5530b629325c2d6f4c980e371bf113bcccc0b4da9bebdf770647bb43b698feaa",
        "physicalRows": 58202,
        "uniqueMinutes": 29100,
        "timestampMultiplicityHistogram": {"2": 29099, "4": 1},
        "selectionPolicy": "exact-rest-bound-row",
        "restEvidence": (
            {
                "marketSymbol": "CSPR-USDT",
                "openTime": "1621224120000",
                "canonicalUrl": "https://www.okx.com/api/v5/market/history-candles?instId=CSPR-USDT&bar=1m&before=1621223999999&after=1621224240001&limit=300",
                "rawEvidencePath": "validation/evidence/okx_reviewed_duplicates/cspr_2021-05_1621224120000.raw.b64",
                "rawByteLength": 569,
                "rawSha256": "65e494fc92db324ae4faa28b65ba858b77218f6329b00c999aa5a1e83e9b3aa7",
                "expectedCode": "0",
                "expectedDataRows": 5,
                "checkedAtDate": "2026-08-14",
                "provenance": "direct-HTTPS-GET-exact-bytes-replayed-offline",
            },
        ),
        "groups": (
            {
                "openTime": "1621224120000",
                "csvLineNumbers": (16446, 16447, 16448, 16449),
                "rows": (
                    ("CSPR-USDT", "0.5305", "0.5305", "0.5299", "0.53", "40581.727980999996", "21508.8283911716", "None", "1621224120000", "1"),
                    ("CSPR-USDT", "0.5305", "0.5305", "0.5299", "0.53", "40581.727980999996", "21508.8283911716", "None", "1621224120000", "1"),
                    ("CSPR-USDT", "0.5305", "0.5305", "0.5299", "0.53", "40581.727981", "21508.8283911716", "None", "1621224120000", "1"),
                    ("CSPR-USDT", "0.5305", "0.5305", "0.5299", "0.53", "40581.727981", "21508.8283911716", "None", "1621224120000", "1"),
                ),
            },
        ),
    },
)


def canonical_policy() -> dict[str, Any]:
    """Return the JSON-shaped immutable policy used by plans and reports."""
    return {
        "schemaVersion": EVIDENCE_SCHEMA,
        "scope": "exactly-three-reviewed-okx-spot-monthly-packages",
        "ordinaryDuplicate": "exactly-two-byte-identical-raw-csv-tuples-collapse-once",
        "reviewedConflict": (
            "exact-source-type-url-filenames-header-zip-csv-row-count-unique-count-"
            "multiplicity-timestamp-full-tuples-order-count-and-offline-rest-replay"
        ),
        "restReplay": "canonical-base64-exact-raw-bytes-strict-envelope-and-target-row",
        "forbidden": [
            "numeric-tolerance",
            "rounding",
            "sum-or-average",
            "generic-first-or-last-row",
            "unreviewed-package-or-timestamp",
        ],
        "packages": json.loads(json.dumps(EXACT_PACKAGE_POLICIES)),
    }


def canonical_bytes(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def policy_sha256() -> str:
    return hashlib.sha256(canonical_bytes(canonical_policy())).hexdigest()


def canonical_evidence_manifest() -> dict[str, Any]:
    return {
        "schemaVersion": EVIDENCE_SCHEMA,
        "scope": "replayable-offline-evidence-for-three-exact-okx-packages",
        "policySha256": policy_sha256(),
        "packages": [
            {
                key: package[key]
                for key in (
                    "source", "instType", "marketSymbol", "month", "canonicalUrl",
                    "zipFilename", "csvMember", "zipByteLength", "zipSha256",
                    "csvSha256", "physicalRows", "uniqueMinutes",
                    "timestampMultiplicityHistogram",
                )
            }
            for package in EXACT_PACKAGE_POLICIES
        ],
        "restResponses": [
            {
                key: record[key]
                for key in (
                    "marketSymbol", "openTime", "canonicalUrl", "rawEvidencePath",
                    "rawByteLength", "rawSha256", "expectedCode", "checkedAtDate",
                    "provenance",
                )
            }
            for record in _rest_records()
        ],
    }


def evidence_sha256(path: Path = EVIDENCE_PATH) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _rest_records() -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for package in EXACT_PACKAGE_POLICIES:
        raw = package["restEvidence"]
        records.extend([raw] if isinstance(raw, dict) else raw)
    return records


def _validate_package_identity_structure(package: dict[str, Any]) -> None:
    """Prove frozen archive URL/file/count/group fields agree with one another."""
    symbol = str(package.get("marketSymbol", ""))
    month = str(package.get("month", ""))
    filename = f"{symbol}-candlesticks-{month}.zip"
    member = filename.removesuffix(".zip") + ".csv"
    split = urlsplit(str(package.get("canonicalUrl", "")))
    expected_path = (
        "/cdn/okex/traderecords/candlesticks/monthly/"
        f"{month.replace('-', '')}/{filename}"
    )
    if (
        package.get("source") != "okx_spot"
        or package.get("instType") != "SPOT"
        or package.get("zipFilename") != filename
        or package.get("csvMember") != member
        or tuple(package.get("csvHeader", ())) != CSV_HEADER
        or split.scheme != "https"
        or split.netloc != "static.okx.com"
        or split.path != expected_path
        or parse_qsl(split.query, keep_blank_values=True) != [("v", "999")]
        or split.fragment
    ):
        raise ExactDuplicatePolicyError("reviewed OKX archive identity structure drifted")
    histogram = package.get("timestampMultiplicityHistogram")
    if (
        not isinstance(histogram, dict)
        or sum(histogram.values()) != package.get("uniqueMinutes")
        or sum(int(key) * count for key, count in histogram.items())
        != package.get("physicalRows")
        or histogram.get("4") != len(package.get("groups", ()))
    ):
        raise ExactDuplicatePolicyError("reviewed OKX archive count structure drifted")
    seen: set[str] = set()
    for group in package.get("groups", ()):
        open_time = str(group.get("openTime", ""))
        rows = tuple(tuple(row) for row in group.get("rows", ()))
        lines = tuple(group.get("csvLineNumbers", ()))
        if (
            open_time in seen
            or len(rows) != 4
            or rows[0] != rows[1]
            or rows[2] != rows[3]
            or rows[0] == rows[2]
            or len(lines) != 4
            or lines != tuple(range(lines[0], lines[0] + 4))
            or any(
                len(row) != len(CSV_HEADER)
                or row[0] != symbol
                or row[8] != open_time
                or row[9] != "1"
                for row in rows
            )
        ):
            raise ExactDuplicatePolicyError("reviewed OKX conflict group structure drifted")
        seen.add(open_time)


def _read_exact_rest_bytes(record: dict[str, Any]) -> bytes:
    relative = Path(str(record.get("rawEvidencePath", "")))
    expected_root = REST_EVIDENCE_ROOT.resolve()
    path = (ROOT / relative).resolve()
    try:
        path.relative_to(expected_root)
    except ValueError as error:
        raise ExactDuplicatePolicyError("REST evidence path escapes frozen evidence root") from error
    if path != (REST_EVIDENCE_ROOT / relative.name).resolve():
        raise ExactDuplicatePolicyError("REST evidence path is not canonical")
    try:
        encoded = path.read_bytes()
    except OSError as error:
        raise ExactDuplicatePolicyError("REST evidence file is missing") from error
    if not encoded.endswith(b"\n") or b"\n" in encoded[:-1] or b"\r" in encoded:
        raise ExactDuplicatePolicyError("REST evidence base64 file is not canonical one-line LF")
    try:
        raw = base64.b64decode(encoded[:-1], validate=True)
    except (binascii.Error, ValueError) as error:
        raise ExactDuplicatePolicyError("REST evidence base64 is invalid") from error
    if base64.b64encode(raw) + b"\n" != encoded:
        raise ExactDuplicatePolicyError("REST evidence base64 representation drifted")
    if len(raw) != int(record.get("rawByteLength", -1)):
        raise ExactDuplicatePolicyError("REST evidence byte length drifted")
    if hashlib.sha256(raw).hexdigest() != str(record.get("rawSha256", "")):
        raise ExactDuplicatePolicyError("REST evidence raw SHA-256 drifted")
    return raw


def _validate_rest_url(record: dict[str, Any]) -> None:
    """Bind each frozen REST URL to its package, target minute, and exact window."""
    url = str(record.get("canonicalUrl", ""))
    split = urlsplit(url)
    if (
        split.scheme != "https"
        or split.netloc != "www.okx.com"
        or split.path != "/api/v5/market/history-candles"
        or split.fragment
        or split.username is not None
        or split.password is not None
        or split.port is not None
    ):
        raise ExactDuplicatePolicyError("REST evidence canonical URL identity drifted")
    target = str(record.get("openTime", ""))
    try:
        target_ms = int(target)
    except ValueError as error:
        raise ExactDuplicatePolicyError("REST evidence target timestamp is invalid") from error
    expected_query = [
        ("instId", str(record.get("marketSymbol", ""))),
        ("bar", "1m"),
        ("before", str(target_ms - 120_001)),
        ("after", str(target_ms + 120_001)),
        ("limit", "300"),
    ]
    if parse_qsl(split.query, keep_blank_values=True) != expected_query:
        raise ExactDuplicatePolicyError("REST evidence URL query/package/window drifted")


def replay_rest_evidence(record: dict[str, Any]) -> list[str] | None:
    """Replay one frozen raw response and return its exact target row."""
    _validate_rest_url(record)
    raw = _read_exact_rest_bytes(record)
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ExactDuplicatePolicyError("REST evidence is not strict UTF-8 JSON") from error
    if not isinstance(payload, dict) or set(payload) != {"code", "msg", "data"}:
        raise ExactDuplicatePolicyError("REST evidence envelope fields drifted")
    expected_code = str(record.get("expectedCode"))
    if payload.get("code") != expected_code or not isinstance(payload.get("data"), list):
        raise ExactDuplicatePolicyError("REST evidence code/data envelope drifted")
    if expected_code == "51001":
        if (
            payload.get("msg")
            != "Instrument ID, Instrument ID code, or Spread ID doesn't exist."
            or payload["data"] != []
        ):
            raise ExactDuplicatePolicyError("REST delisting evidence envelope drifted")
        return None
    if expected_code != "0" or payload.get("msg") != "":
        raise ExactDuplicatePolicyError("REST success evidence envelope drifted")
    rows = payload["data"]
    if len(rows) != int(record.get("expectedDataRows", -1)):
        raise ExactDuplicatePolicyError("REST evidence row count drifted")
    previous: int | None = None
    target = str(record.get("openTime"))
    matched: list[list[str]] = []
    for row in rows:
        if (
            not isinstance(row, list)
            or len(row) != 9
            or not all(isinstance(value, str) for value in row)
        ):
            raise ExactDuplicatePolicyError("REST candle row shape drifted")
        try:
            timestamp = int(row[0])
        except ValueError as error:
            raise ExactDuplicatePolicyError("REST candle timestamp is invalid") from error
        if timestamp % 60_000 or (previous is not None and timestamp >= previous):
            raise ExactDuplicatePolicyError("REST candle order/alignment drifted")
        previous = timestamp
        if row[0] == target:
            matched.append(row)
    if len(matched) != 1:
        raise ExactDuplicatePolicyError("REST target timestamp coverage drifted")
    return matched[0]


def validate_rest_evidence() -> None:
    for package in EXACT_PACKAGE_POLICIES:
        _validate_package_identity_structure(package)
        raw = package["restEvidence"]
        records = [raw] if isinstance(raw, dict) else list(raw)
        group_times = {str(group["openTime"]) for group in package["groups"]}
        for record in records:
            if (
                record.get("marketSymbol") != package["marketSymbol"]
                or str(record.get("openTime")) not in group_times
            ):
                raise ExactDuplicatePolicyError(
                    "REST evidence package/target association drifted"
                )
            replay_rest_evidence(record)
        if package["selectionPolicy"] == "exact-rest-bound-row" and {
            str(record["openTime"]) for record in records
        } != group_times:
            raise ExactDuplicatePolicyError("REST selection evidence coverage drifted")


def evidence_bundle_sha256() -> str:
    """Bind the policy report plus canonical encoded REST evidence files."""
    manifest = {
        "policyReportSha256": evidence_sha256(),
        "rawEvidence": [
            {
                "path": record["rawEvidencePath"],
                "encodedFileSha256": hashlib.sha256(
                    (ROOT / record["rawEvidencePath"]).read_bytes()
                ).hexdigest(),
                "decodedRawSha256": record["rawSha256"],
            }
            for record in _rest_records()
        ],
    }
    return hashlib.sha256(canonical_bytes(manifest)).hexdigest()


def write_evidence(path: Path = EVIDENCE_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_bytes(canonical_evidence_manifest()))


def validate_evidence(path: Path = EVIDENCE_PATH) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise ExactDuplicatePolicyError("OKX exact-duplicate evidence is unreadable") from error
    if payload != canonical_evidence_manifest():
        raise ExactDuplicatePolicyError("OKX exact-duplicate evidence drifted from code policy")
    validate_rest_evidence()
    return payload


def _by_identity(market_symbol: str, month: str) -> dict[str, Any] | None:
    for item in EXACT_PACKAGE_POLICIES:
        if item["marketSymbol"] == market_symbol and item["month"] == month:
            return item
    return None


def validate_policy_candidate(candidate: dict[str, Any]) -> dict[str, Any]:
    """Reject any in-memory reversal or broadening of a frozen package rule."""
    expected = _by_identity(str(candidate.get("marketSymbol")), str(candidate.get("month")))
    if expected is None or canonical_bytes(candidate) != canonical_bytes(expected):
        raise ExactDuplicatePolicyError("reviewed OKX package policy was modified")
    _validate_package_identity_structure(expected)
    return expected


def package_policy(
    *,
    source: str,
    inst_type: str,
    market_symbol: str,
    month: str,
    url: str,
    filename: str,
    member: str,
    header: Sequence[str],
    zip_byte_length: int,
    zip_sha256: str,
    csv_sha256: str,
) -> dict[str, Any] | None:
    """Return a reviewed policy, failing if a reviewed identity has drifted."""
    item = _by_identity(market_symbol, month)
    if item is None:
        return None
    actual_identity = {
        "source": source,
        "instType": inst_type,
        "marketSymbol": market_symbol,
        "month": month,
        "canonicalUrl": url,
        "zipFilename": filename,
        "csvMember": member,
        "csvHeader": tuple(header),
        "zipByteLength": zip_byte_length,
        "zipSha256": zip_sha256,
        "csvSha256": csv_sha256,
    }
    expected_identity = {key: item[key] for key in actual_identity}
    if actual_identity != expected_identity:
        raise ExactDuplicatePolicyError(
            f"reviewed OKX package identity/digest mismatch for {market_symbol}/{month}"
        )
    validate_rest_evidence()
    return item


def resolve_group(
    package: dict[str, Any],
    open_time: str,
    raw_rows: Sequence[Sequence[str]],
    line_numbers: Sequence[int],
) -> tuple[str, ...]:
    """Validate one x4 group and return its explicitly selected raw tuple."""
    package = validate_policy_candidate(package)
    for group in package["groups"]:
        if group["openTime"] != open_time:
            continue
        actual = tuple(tuple(value for value in row) for row in raw_rows)
        expected = tuple(tuple(row) for row in group["rows"])
        if actual != expected:
            raise ExactDuplicatePolicyError(
                f"reviewed OKX conflict tuple/order/count mismatch at {open_time}"
            )
        if tuple(line_numbers) != tuple(group["csvLineNumbers"]):
            raise ExactDuplicatePolicyError(
                f"reviewed OKX conflict CSV line positions drifted at {open_time}"
            )
        if package["selectionPolicy"] == "primary-ohlcv-identical-auxiliary-volume-not-published":
            replay_rest_evidence(package["restEvidence"])
            published_indexes = (0, 1, 2, 3, 4, 5, 8, 9)
            published = tuple(expected[0][index] for index in published_indexes)
            if any(
                tuple(row[index] for index in published_indexes) != published
                for row in expected[1:]
            ):
                raise ExactDuplicatePolicyError(
                    f"BSV reviewed group differs in a published field at {open_time}"
                )
            return expected[0]
        records = [
            record for record in package["restEvidence"]
            if record["openTime"] == open_time
        ]
        if len(records) != 1:
            raise ExactDuplicatePolicyError("REST selection evidence coverage drifted")
        rest_row = replay_rest_evidence(records[0])
        if rest_row is None:
            raise ExactDuplicatePolicyError("REST selection evidence has no candle")
        selected = tuple(
            [package["marketSymbol"], *rest_row[1:7], "None", rest_row[0], rest_row[8]]
        )
        if expected.count(selected) != 2:
            raise ExactDuplicatePolicyError(
                f"REST-replayed selected tuple multiplicity drifted at {open_time}"
            )
        return selected
    raise ExactDuplicatePolicyError(
        f"unreviewed OKX conflicting duplicate timestamp: {open_time}"
    )


def validate_package_counts(
    package: dict[str, Any],
    *,
    physical_rows: int,
    unique_minutes: int,
    multiplicity_histogram: dict[str, int],
    resolved_times: set[str],
) -> None:
    package = validate_policy_candidate(package)
    expected_times = {str(item["openTime"]) for item in package["groups"]}
    if physical_rows != package["physicalRows"]:
        raise ExactDuplicatePolicyError("reviewed OKX physical row count drifted")
    if unique_minutes != package["uniqueMinutes"]:
        raise ExactDuplicatePolicyError("reviewed OKX unique-minute count drifted")
    if multiplicity_histogram != package["timestampMultiplicityHistogram"]:
        raise ExactDuplicatePolicyError("reviewed OKX timestamp multiplicity drifted")
    if resolved_times != expected_times:
        raise ExactDuplicatePolicyError("reviewed OKX conflict timestamp coverage drifted")
