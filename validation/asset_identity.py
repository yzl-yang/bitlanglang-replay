"""Stable identity-era rules for base tickers that exchanges have reused."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


POLICY_VERSION = 2

# Exchange contracts that quote a fixed bundle of the workbook asset.  This is
# deliberately an allow-list keyed by the *complete* exchange base symbol.
# Numeric prefixes are never inferred: an unlisted ``1000FOO`` remains a
# different asset until somebody adds an evidence-backed entry here.
EXPLICIT_UNIT_ALIASES: dict[str, dict[str, Any]] = {
    "1000SHIB": {"baseSymbol": "SHIB", "priceFactor": 0.001},
    "1000PEPE": {"baseSymbol": "PEPE", "priceFactor": 0.001},
    "1000FLOKI": {"baseSymbol": "FLOKI", "priceFactor": 0.001},
    "1000LUNC": {"baseSymbol": "LUNC", "priceFactor": 0.001},
    "1000SATS": {"baseSymbol": "SATS", "priceFactor": 0.001},
    "10000SATS": {"baseSymbol": "SATS", "priceFactor": 0.0001},
}

# A reused ticker is not proof that two contracts represent the same asset.
# ``notBefore`` is an inclusive lower bound for the selected identity; any
# contract whose first real candle predates it is rejected as a whole.
ASSET_IDENTITY_ERAS: dict[str, dict[str, Any]] = {
    "LUNA": {
        "notBefore": "2022-05-28T00:00:00+00:00",
        "forbiddenBaseSymbols": ("LUNC",),
        "tickerEraRisk": "post-fork LUNA only",
    },
    # These pairs look related but are not interchangeable market identities.
    # The symmetric guards are intentional: neither direction may silently
    # inherit the other's history.
    "LUNC": {"forbiddenBaseSymbols": ("LUNA",)},
    "USTC": {
        "notBefore": "2022-05-29T04:00:00+00:00",
        "forbiddenBaseSymbols": ("UST",),
        "tickerEraRisk": "post-collapse TerraClassicUSD identity only",
    },
    "UST": {"forbiddenBaseSymbols": ("USTC",)},
    "BSV": {"forbiddenBaseSymbols": ("BCH",)},
    "BCH": {"forbiddenBaseSymbols": ("BSV",)},
    "MATIC": {"forbiddenBaseSymbols": ("POL",), "tickerEraRisk": "do not bridge the MATIC-to-POL migration"},
    "MSN": {"tickerEraRisk": "Meson Network identity only"},
}


def not_before_ms(base: str) -> int | None:
    era = ASSET_IDENTITY_ERAS.get(base.upper())
    if era is None or not era.get("notBefore"):
        return None
    parsed = datetime.fromisoformat(str(era["notBefore"]).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def market_base(market_symbol: Any) -> str:
    """Extract the exchange base token without equating 1000-token units."""
    normalized = str(market_symbol or "").upper()
    if "-" in normalized:
        return normalized.split("-", 1)[0]
    for suffix in ("USDT", "USDC", "USD"):
        if normalized.endswith(suffix):
            return normalized[: -len(suffix)]
    return normalized


def forbidden_market_base(base: str, market_symbol: Any) -> bool:
    era = ASSET_IDENTITY_ERAS.get(base.upper())
    if era is None:
        return False
    forbidden = {str(value).upper() for value in era.get("forbiddenBaseSymbols", ())}
    return market_base(market_symbol) in forbidden


def alias_for_market_base(market_base_symbol: Any) -> dict[str, Any] | None:
    """Return a copy of an explicit unit alias, never a numeric guess."""
    alias = EXPLICIT_UNIT_ALIASES.get(str(market_base_symbol or "").upper())
    return dict(alias) if alias is not None else None


def candidate_price_factor(base: str, market_symbol: Any) -> float | None:
    """Validate candidate identity and return its canonical price factor.

    Exact exchange bases use factor 1.  A different base is accepted only when
    it appears in :data:`EXPLICIT_UNIT_ALIASES` and maps to the requested base.
    This function is the fail-closed boundary used by full-history discovery.
    """
    requested = str(base or "").upper()
    candidate = market_base(market_symbol)
    if forbidden_market_base(requested, market_symbol):
        return None
    if candidate == requested:
        return 1.0
    alias = alias_for_market_base(candidate)
    if alias is None or str(alias["baseSymbol"]).upper() != requested:
        return None
    return float(alias["priceFactor"])


def explicit_alias_bases(base: str) -> tuple[str, ...]:
    """Return only registry-backed exchange bases for ``base``."""
    requested = str(base or "").upper()
    return tuple(
        alias
        for alias, record in EXPLICIT_UNIT_ALIASES.items()
        if str(record["baseSymbol"]).upper() == requested
    )


def metadata(base: str) -> dict[str, Any] | None:
    era = ASSET_IDENTITY_ERAS.get(base.upper())
    if era is None:
        return None
    result = {
        "policyVersion": POLICY_VERSION,
        "baseSymbol": base.upper(),
        "policy": "exact-base-or-explicit-unit-alias-with-era-guards",
    }
    if era.get("notBefore"):
        result["notBefore"] = str(era["notBefore"])
    if era.get("tickerEraRisk"):
        result["tickerEraRisk"] = str(era["tickerEraRisk"])
    if era.get("forbiddenBaseSymbols"):
        result["forbiddenBaseSymbols"] = list(era["forbiddenBaseSymbols"])
    return result
