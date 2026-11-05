from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import rebuild_history_okx_first as rebuild


def iso(ms: int) -> str:
    return rebuild.iso_ms(ms)


def test_replace_ranges_does_not_refetch_interval_already_proven_okx() -> None:
    start = 1_700_000_040_000
    end = start + 10 * rebuild.MINUTE_MS
    frame = {
        "sourceSegments": [
            {
                "source": "okx",
                "start": iso(start),
                "end": iso(end),
            }
        ]
    }
    candidate = {"listingMs": start}

    assert rebuild.replace_ranges(frame, candidate, start, end, None, None) == []


def test_replace_ranges_only_checks_non_okx_segment() -> None:
    start = 1_700_000_040_000
    middle = start + 5 * rebuild.MINUTE_MS
    end = start + 10 * rebuild.MINUTE_MS
    frame = {
        "sourceSegments": [
            {"source": "binance", "start": iso(start), "end": iso(middle)},
            {"source": "okx", "start": iso(middle), "end": iso(end)},
        ]
    }
    candidate = {"listingMs": start}

    assert rebuild.replace_ranges(frame, candidate, start, end, None, None) == [(start, middle)]


def test_replace_ranges_full_interval_when_source_map_is_unusable() -> None:
    start = 1_700_000_040_000
    end = start + 10 * rebuild.MINUTE_MS
    candidate = {"listingMs": start}

    assert rebuild.replace_ranges({}, candidate, start, end, None, None) == [(start, end)]
    assert rebuild.replace_ranges({"sourceSegments": [{}]}, candidate, start, end, None, None) == [
        (start, end)
    ]


def test_subtract_ranges_keeps_only_uncovered_minutes() -> None:
    minute = rebuild.MINUTE_MS
    start = 1_700_000_040_000
    end = start + 10 * minute

    assert rebuild.subtract_ranges([(start, end)], [(start + 3 * minute, start + 7 * minute)]) == [
        (start, start + 3 * minute),
        (start + 7 * minute, end),
    ]


def test_static_writer_reports_rows_by_source(tmp_path: Path) -> None:
    path = tmp_path / "1m.json"
    writer = rebuild.StaticArrayWriter(path)
    writer.add(
        {"time": 1_700_000_000, "open": 1, "high": 2, "low": 1, "close": 2, "volume": 3},
        {"source": "okx", "marketSymbol": "BTC-USDT-SWAP", "priceFactor": 1.0},
    )
    writer.add(
        {"time": 1_700_000_060, "open": 2, "high": 3, "low": 2, "close": 3, "volume": 4},
        {"source": "binance", "marketSymbol": "BTCUSDT", "priceFactor": 1.0},
    )
    stats = writer.finish()

    assert stats["sourceRowCounts"] == {"okx": 1, "binance": 1}
    assert stats["sourceSegments"][0]["end"] == "2023-11-14T22:14:20+00:00"
    assert path.read_text(encoding="utf-8").startswith("[{\"time\":1700000000")


@pytest.mark.parametrize("source", ["okx", "binance", "bybit", "gate", "bitget", "kucoin", "mexc"])
def test_adapter_registry_has_a_static_candle_parser(source: str) -> None:
    adapter = rebuild.adapters.adapter_for(source)
    assert adapter.source == source
    assert "1m" in rebuild.adapters._INTERVALS[source]
