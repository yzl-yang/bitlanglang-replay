"""Offline exchange adapters for the OKX-first history rebuild.

The replay page never imports this module.  It is used by the local history
builder to turn public exchange responses into the one candle shape consumed
by the existing static history pipeline.

The important boundary is that a successful empty response is different from
an HTTP error or a transport timeout.  Callers may fall through to the next
exchange only for the former; an unknown response must remain an unknown
response until it is retried or reviewed.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode


HISTORY_TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")
INTERVAL_MS = {
    "1m": 60_000,
    "5m": 5 * 60_000,
    "15m": 15 * 60_000,
    "1h": 60 * 60_000,
    "4h": 4 * 60 * 60_000,
    "1d": 24 * 60 * 60_000,
}


@dataclass(frozen=True)
class ExchangeAdapter:
    """Public metadata and pagination rules for one market-data source."""

    source: str
    priority: int
    market_kind: str
    base_url: str
    page_size: int


# The order is deliberate and is part of the local data contract.  Additional
# exchanges are lower-priority fallbacks; they can never replace a successful
# OKX candle merely because their history begins earlier or is cheaper to
# request.
ADAPTERS: dict[str, ExchangeAdapter] = {
    "okx": ExchangeAdapter("okx", 0, "linear", "https://www.okx.com", 300),
    "okx_spot": ExchangeAdapter("okx_spot", 1, "spot", "https://www.okx.com", 300),
    "binance": ExchangeAdapter("binance", 10, "linear", "https://fapi.binance.com", 1000),
    "binance_spot": ExchangeAdapter("binance_spot", 11, "spot", "https://api.binance.com", 1000),
    "bybit": ExchangeAdapter("bybit", 20, "linear", "https://api.bybit.com", 1000),
    "bybit_spot": ExchangeAdapter("bybit_spot", 21, "spot", "https://api.bybit.com", 1000),
    "gate": ExchangeAdapter("gate", 30, "linear", "https://api.gateio.ws", 2000),
    "bitget": ExchangeAdapter("bitget", 40, "linear", "https://api.bitget.com", 200),
    # These two are intentionally registered even when a particular rebuild
    # does not need them.  Their adapters are fail-closed until an endpoint
    # returns a schema-valid response, so adding a source cannot fabricate
    # candles.
    "kucoin": ExchangeAdapter("kucoin", 50, "linear", "https://api-futures.kucoin.com", 500),
    "mexc": ExchangeAdapter("mexc", 60, "linear", "https://contract.mexc.com", 500),
}

SOURCE_PRIORITY = {name: adapter.priority for name, adapter in ADAPTERS.items()}
SOURCE_ORDER = tuple(sorted(ADAPTERS, key=lambda name: SOURCE_PRIORITY[name]))

_INTERVALS = {
    "okx": {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1Dutc"},
    "okx_spot": {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1Dutc"},
    "binance": {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1h", "4h": "4h", "1d": "1d"},
    "binance_spot": {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1h", "4h": "4h", "1d": "1d"},
    "bybit": {"1m": "1", "5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "D"},
    "bybit_spot": {"1m": "1", "5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "D"},
    "gate": {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1h", "4h": "4h", "1d": "1d"},
    "bitget": {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1D"},
    "kucoin": {"1m": "1", "5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "1440"},
    "mexc": {"1m": "Min1", "5m": "Min5", "15m": "Min15", "1h": "Min60", "4h": "Hour4", "1d": "Day1"},
}


class AdapterPayloadError(ValueError):
    """The HTTP response is not a schema-valid public candle response."""


def adapter_for(source: str) -> ExchangeAdapter:
    try:
        return ADAPTERS[source]
    except KeyError as error:
        raise ValueError(f"unsupported exchange adapter: {source!r}") from error


def default_market_symbol(base: str, source: str) -> str:
    """Return the ordinary USDT linear/spot symbol for one adapter.

    Numeric-unit aliases are supplied by the caller from ``asset_identity``;
    this function deliberately does not guess that ``1000FOO`` means ``FOO``.
    """

    base = str(base).upper()
    if source in {"okx", "okx_spot"}:
        return f"{base}-USDT-SWAP" if source == "okx" else f"{base}-USDT"
    if source == "gate":
        return f"{base}_USDT"
    if source == "kucoin":
        return f"{base}USDT"
    if source == "mexc":
        return f"{base}_USDT"
    return f"{base}USDT"


def history_url(
    source: str,
    market_symbol: str,
    timeframe: str,
    start_ms: int,
    end_ms: int,
) -> str:
    """Build one bounded URL using the source's native timestamp unit."""

    if timeframe not in INTERVAL_MS:
        raise ValueError(f"unsupported timeframe: {timeframe!r}")
    adapter = adapter_for(source)
    interval = _INTERVALS[source][timeframe]
    if end_ms < start_ms:
        raise ValueError("history range end precedes start")
    if source in {"okx", "okx_spot"}:
        # OKX history-candles uses open boundaries: ``after`` pages toward
        # older data and ``before`` pages toward newer data.  Expand an
        # inclusive local range by 1 ms so the endpoints are not dropped.
        query = {
            "instId": market_symbol,
            "bar": interval,
            "before": max(0, start_ms - 1),
            "after": end_ms + 1,
            "limit": adapter.page_size,
        }
        return f"{adapter.base_url}/api/v5/market/history-candles?{urlencode(query)}"
    if source in {"binance", "binance_spot"}:
        path = "/api/v3/klines" if source == "binance_spot" else "/fapi/v1/klines"
        query = {
            "symbol": market_symbol,
            "interval": interval,
            "startTime": start_ms,
            "endTime": end_ms,
            "limit": adapter.page_size,
        }
        return f"{adapter.base_url}{path}?{urlencode(query)}"
    if source in {"bybit", "bybit_spot"}:
        query = {
            "category": "spot" if source == "bybit_spot" else "linear",
            "symbol": market_symbol,
            "interval": interval,
            "start": start_ms,
            "end": end_ms,
            "limit": adapter.page_size,
        }
        return f"{adapter.base_url}/v5/market/kline?{urlencode(query)}"
    if source == "gate":
        # Gate rejects a request containing limit together with from/to.  The
        # endpoint's documented maximum is used implicitly.
        query = {
            "contract": market_symbol,
            "interval": interval,
            "from": start_ms // 1000,
            "to": max(start_ms // 1000, (end_ms - 1) // 1000),
        }
        return f"{adapter.base_url}/api/v4/futures/usdt/candlesticks?{urlencode(query)}"
    if source == "bitget":
        query = {
            "category": "USDT-FUTURES",
            "symbol": market_symbol,
            "interval": interval,
            "startTime": start_ms,
            "endTime": end_ms,
            "limit": adapter.page_size,
        }
        return f"{adapter.base_url}/api/v3/market/history-candles?{urlencode(query)}"
    if source == "kucoin":
        query = {
            "symbol": market_symbol,
            "granularity": interval,
            "from": start_ms // 1000,
            "to": max(start_ms // 1000, (end_ms - 1) // 1000),
        }
        return f"{adapter.base_url}/api/v1/kline/query?{urlencode(query)}"
    if source == "mexc":
        query = {
            "interval": interval,
            "start": start_ms // 1000,
            "end": max(start_ms // 1000, (end_ms - 1) // 1000),
        }
        return f"{adapter.base_url}/api/v1/contract/kline/{market_symbol}?{urlencode(query)}"
    raise ValueError(f"unsupported exchange adapter: {source!r}")


def _number(value: Any, field: str) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError) as error:
        raise AdapterPayloadError(f"{field} is not numeric") from error
    if not math.isfinite(result):
        raise AdapterPayloadError(f"{field} is not finite")
    return result


def _normal_row(timestamp: Any, values: list[Any], *, timestamp_unit: str = "ms") -> dict[str, float | int]:
    if len(values) < 5:
        raise AdapterPayloadError("candle row has fewer than five OHLC values")
    ts = int(_number(timestamp, "timestamp"))
    if timestamp_unit == "s":
        ts *= 1000
    open_value, high, low, close, volume = (_number(value, name) for value, name in zip(values[:5], ("open", "high", "low", "close", "volume")))
    if ts < 0 or min(open_value, high, low, close) <= 0 or volume < 0:
        raise AdapterPayloadError("candle has invalid sign")
    if high < max(open_value, low, close) or low > min(open_value, high, close):
        raise AdapterPayloadError("candle OHLC bounds are inconsistent")
    return {
        "timestamp": ts,
        "open": open_value,
        "high": high,
        "low": low,
        "close": close,
        "volume": volume,
    }


def parse_candles(source: str, payload: Any) -> list[dict[str, float | int]]:
    """Parse one source response into sorted, validated millisecond rows."""

    if source in {"okx", "okx_spot"}:
        if not isinstance(payload, dict) or str(payload.get("code")) != "0":
            raise AdapterPayloadError(f"OKX response error: {payload!r}")
        rows = payload.get("data")
        if not isinstance(rows, list):
            raise AdapterPayloadError("OKX data is not a list")
        parsed = [_normal_row(row[0], [row[1], row[2], row[3], row[4], row[5]]) for row in rows if isinstance(row, list) and len(row) >= 6]
    elif source in {"binance", "binance_spot"}:
        if not isinstance(payload, list):
            raise AdapterPayloadError("Binance response is not a list")
        parsed = [_normal_row(row[0], [row[1], row[2], row[3], row[4], row[5]]) for row in payload if isinstance(row, list) and len(row) >= 6]
    elif source in {"bybit", "bybit_spot"}:
        if not isinstance(payload, dict) or payload.get("retCode") != 0:
            raise AdapterPayloadError(f"Bybit response error: {payload!r}")
        rows = payload.get("result", {}).get("list") if isinstance(payload.get("result"), dict) else None
        if not isinstance(rows, list):
            raise AdapterPayloadError("Bybit result.list is not a list")
        parsed = [_normal_row(row[0], [row[1], row[2], row[3], row[4], row[5]]) for row in rows if isinstance(row, list) and len(row) >= 6]
    elif source == "gate":
        if not isinstance(payload, list):
            raise AdapterPayloadError("Gate response is not a list")
        # Gate futures: [timestamp, volume, close, high, low, open].
        parsed = [_normal_row(row[0], [row[5], row[3], row[4], row[2], row[1]], timestamp_unit="s") for row in payload if isinstance(row, list) and len(row) >= 6]
    elif source == "bitget":
        if not isinstance(payload, dict) or str(payload.get("code")) != "00000":
            raise AdapterPayloadError(f"Bitget response error: {payload!r}")
        rows = payload.get("data")
        if not isinstance(rows, list):
            raise AdapterPayloadError("Bitget data is not a list")
        parsed = [_normal_row(row[0], [row[1], row[2], row[3], row[4], row[5]]) for row in rows if isinstance(row, list) and len(row) >= 6]
    elif source == "kucoin":
        if not isinstance(payload, dict) or payload.get("code") != "200000":
            raise AdapterPayloadError(f"KuCoin response error: {payload!r}")
        rows = payload.get("data")
        if not isinstance(rows, list):
            raise AdapterPayloadError("KuCoin data is not a list")
        parsed = [_normal_row(row[0], [row[1], row[2], row[3], row[4], row[5]], timestamp_unit="s") for row in rows if isinstance(row, list) and len(row) >= 6]
    elif source == "mexc":
        if not isinstance(payload, dict) or payload.get("success") is not True:
            raise AdapterPayloadError(f"MEXC response error: {payload!r}")
        data = payload.get("data")
        if not isinstance(data, dict):
            raise AdapterPayloadError("MEXC data is not an object")
        columns = [data.get(key) for key in ("time", "open", "high", "low", "close", "vol")]
        if any(not isinstance(column, list) for column in columns):
            raise AdapterPayloadError("MEXC kline columns are incomplete")
        length = len(columns[0])
        if any(len(column) != length for column in columns):
            raise AdapterPayloadError("MEXC kline columns have different lengths")
        parsed = [_normal_row(columns[0][index], [columns[1][index], columns[2][index], columns[3][index], columns[4][index], columns[5][index]], timestamp_unit="s") for index in range(length)]
    else:
        raise AdapterPayloadError(f"unsupported source: {source!r}")

    result: dict[int, dict[str, float | int]] = {}
    for row in parsed:
        result[int(row["timestamp"])] = row
    return [result[key] for key in sorted(result)]


def make_static_candle(row: dict[str, float | int], price_factor: float = 1.0) -> dict[str, float | int]:
    """Convert a parsed source row to the existing static JSON candle shape."""

    factor = _number(price_factor, "price_factor")
    if factor <= 0:
        raise ValueError("price_factor must be positive")
    return {
        "time": int(row["timestamp"]) // 1000,
        "open": float(row["open"]) * factor,
        "high": float(row["high"]) * factor,
        "low": float(row["low"]) * factor,
        "close": float(row["close"]) * factor,
        "volume": float(row["volume"]),
    }


def source_priority_key(source: str) -> tuple[int, str]:
    adapter = adapter_for(source)
    return adapter.priority, source

