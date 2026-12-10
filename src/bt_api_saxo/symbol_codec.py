"""Two-key `(venue='SAXO', market_type)` lossless `SymbolCodecPort` for Saxo Bank OpenAPI.

Grounded in official Saxo Bank Reference Data specification:
- `https://www.developer.saxo/openapi/learn/reference-data`
- `https://www.developer.saxo/openapi/referencedocs/ref/v1/instruments`

In Saxo Bank OpenAPI, every tradable or priceable instrument is uniquely identified by the pair
`(AssetType, Uic)` (for example `("Stock", 211)` for Apple Inc. `AAPL:xnas`, `("Etf", 15993)` for
`SPY:arcx`, `("CfdOnStock", 211)` for Apple CFD, `("FxSpot", 21)` for `EURUSD`, `("FxSpot", 22)`
for `GBPUSD`, or `("FxSpot", 31)` for `USDJPY`).

Canonical symbol grammar in `bt_api_saxo`:
- Canonical form: `"<AssetType>:<Uic>"` (e.g., `"Stock:211"`, `"FxSpot:21"`, `"CfdOnStock:211"`),
  preserving exact PascalCase Saxo `AssetType` and positive integer `Uic`.
- Human-readable display symbols returned by Saxo (`DisplayAndFormat.Symbol` such as `"AAPL:xnas"`
  or `"EURUSD"`) can also be resolved losslessly when present in the `InstrumentSpec` catalog or
  registered dynamically from `/ref/v1/instruments`. Passing an unmapped bare ticker without `Uic`
  raises `AmbiguousInstrumentError` instead of fabricating fake instruments.
"""

from __future__ import annotations

import threading
from collections.abc import Mapping, Sequence
from decimal import Decimal

from bt_api_base.contracts.errors import AmbiguousInstrumentError, ContractError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec, QuantityUnit
from bt_api_base.contracts.ports import SymbolCodecPort

# Official Saxo OpenAPI PascalCase AssetType enumeration
SAXO_ASSET_TYPES: dict[str, str] = {
    "STOCK": "Stock",
    "ETF": "Etf",
    "ETC": "Etc",
    "ETN": "Etn",
    "FUND": "Fund",
    "MUTUALFUND": "MutualFund",
    "BOND": "Bond",
    "CFDONSTOCK": "CfdOnStock",
    "CFDONINDEX": "CfdOnIndex",
    "CFDONFUTURES": "CfdOnFutures",
    "CFDONETF": "CfdOnEtf",
    "CFDONETC": "CfdOnEtc",
    "CFDONCOMPANYWARRANT": "CfdOnCompanyWarrant",
    "FXSPOT": "FxSpot",
    "FXFORWARDS": "FxForwards",
    "FXSWAP": "FxSwap",
    "FXVANILLAOPTION": "FxVanillaOption",
    "FXBINARYOPTION": "FxBinaryOption",
    "CONTRACTFUTURES": "ContractFutures",
    "FUTURESSTRATEGY": "FuturesStrategy",
    "STOCKOPTION": "StockOption",
    "STOCKINDEXOPTION": "StockIndexOption",
    "FUTURESOPTION": "FuturesOption",
    "STOCKINDEX": "StockIndex",
}

FX_ASSET_TYPES: frozenset[str] = frozenset(
    {
        "FxSpot",
        "FxForwards",
        "FxSwap",
        "FxVanillaOption",
        "FxBinaryOption",
    }
)

_PRIMARY_SPOT_ASSET_TYPES: frozenset[str] = frozenset(
    {
        "Stock",
        "Etf",
        "Etc",
        "Etn",
        "FxSpot",
    }
)

__all__ = [
    "FX_ASSET_TYPES",
    "SAXO_ASSET_TYPES",
    "SaxoSymbolCodec",
    "build_default_saxo_specs",
    "default_quantity_unit_for_asset_type",
    "ensure_symbol_matches_route",
    "is_asset_type_allowed_for_route",
    "normalize_saxo_asset_type",
    "parse_saxo_symbol",
]


def is_asset_type_allowed_for_route(route_or_market_type: str, asset_type: str) -> bool:
    """Return `True` if `asset_type` belongs to `SAXO___FX` (`FX`) vs `SAXO___STK` (`STK`)."""
    norm_at = normalize_saxo_asset_type(asset_type)
    raw_route = str(route_or_market_type or "STK").strip().upper()
    mt = raw_route.split("___", 1)[1].strip() if "___" in raw_route else raw_route
    if mt == "FX":
        return norm_at in FX_ASSET_TYPES
    return norm_at not in FX_ASSET_TYPES


def ensure_symbol_matches_route(
    route_or_market_type: str,
    canon_symbol: str,
) -> tuple[str, int]:
    """Ensure `canon_symbol` (`AssetType:Uic`) belongs to `route_or_market_type` fail-closed."""
    asset_type, uic = parse_saxo_symbol(canon_symbol)
    if not is_asset_type_allowed_for_route(route_or_market_type, asset_type):
        raise ContractError(
            f"[{route_or_market_type}] Saxo AssetType {asset_type!r} ({canon_symbol!r}) "
            f"is not permitted on route {route_or_market_type!r}"
        )
    return asset_type, uic


def normalize_saxo_asset_type(raw_asset_type: str) -> str:
    """Normalize a Saxo `AssetType` string to official PascalCase (fail-closed on unknown types)."""
    key = str(raw_asset_type or "").strip().replace("_", "").replace("-", "").upper()
    if not key or key not in SAXO_ASSET_TYPES:
        raise ContractError(
            f"[SAXO] Unsupported or unknown Saxo AssetType {raw_asset_type!r}; "
            f"expected one of {sorted(SAXO_ASSET_TYPES.values())}"
        )
    return SAXO_ASSET_TYPES[key]


def default_quantity_unit_for_asset_type(asset_type: str, market_type: str = "STK") -> QuantityUnit:
    """Return the native quantity unit (`'shares'`, `'base'`, or `'contracts'`) for an AssetType."""
    norm = normalize_saxo_asset_type(asset_type)
    if norm in FX_ASSET_TYPES or market_type.strip().upper() == "FX":
        return "base"
    if norm in {
        "ContractFutures",
        "FuturesStrategy",
        "StockOption",
        "StockIndexOption",
        "FuturesOption",
        "CfdOnFutures",
        "CfdOnIndex",
    }:
        return "contracts"
    return "shares"


def parse_saxo_symbol(
    symbol: str,
    *,
    default_asset_type: str | None = None,
    display_symbol_map: Mapping[str, str] | None = None,
) -> tuple[str, int]:
    """Parse `'AssetType:Uic'` (or mapped display symbol) into `(PascalAssetType, uic_int)`."""
    raw = str(symbol or "").strip()
    if not raw:
        raise ContractError("[SAXO] Instrument symbol must not be empty")

    if ":" in raw:
        lhs, rhs = raw.split(":", 1)
        lhs_clean = lhs.strip()
        rhs_clean = rhs.strip()
        if rhs_clean.isdigit() and int(rhs_clean) > 0:
            asset_type = normalize_saxo_asset_type(lhs_clean)
            return asset_type, int(rhs_clean)

    if raw.isdigit() and int(raw) > 0 and default_asset_type is not None:
        return normalize_saxo_asset_type(default_asset_type), int(raw)

    if display_symbol_map is not None:
        mapped = display_symbol_map.get(raw.upper())
        if mapped is not None and ":" in mapped:
            m_lhs, m_rhs = mapped.split(":", 1)
            return normalize_saxo_asset_type(m_lhs), int(m_rhs)

    raise AmbiguousInstrumentError("SAXO", raw, candidates=0)


class SaxoSymbolCodec(SymbolCodecPort):
    """Lossless `(venue='SAXO', market_type)` symbol codec (`AssetType:Uic`)."""

    def __init__(
        self,
        market_type: str = "STK",
        *,
        display_symbol_map: Mapping[str, str] | None = None,
    ) -> None:
        norm_mt = str(market_type or "STK").strip().upper()
        if norm_mt not in {"STK", "FX"}:
            raise ContractError(f"[SAXO] Unsupported SaxoSymbolCodec market_type: {market_type!r}")
        self.venue: str = "SAXO"
        self.market_type: str = norm_mt
        self._lock = threading.RLock()
        self._display_map: dict[str, str] = {
            str(k).strip().upper(): str(v).strip()
            for k, v in (display_symbol_map or {}).items()
            if str(k).strip() and str(v).strip()
        }

    def register_display_symbol(self, display_symbol: str, canonical_symbol: str) -> None:
        """Bind a Saxo `DisplayAndFormat.Symbol` (e.g. `'AAPL:xnas'`) to `'Stock:211'`."""
        asset_type, uic = parse_saxo_symbol(canonical_symbol)
        canon = f"{asset_type}:{uic}"
        clean_disp = str(display_symbol or "").strip().upper()
        if clean_disp:
            with self._lock:
                existing = self._display_map.get(clean_disp)
                existing_at = existing.split(":", 1)[0] if existing and ":" in existing else ""
                if not (
                    existing_at in _PRIMARY_SPOT_ASSET_TYPES
                    and asset_type not in _PRIMARY_SPOT_ASSET_TYPES
                ):
                    self._display_map[clean_disp] = canon
                if ":" in clean_disp:
                    ticker_only = clean_disp.split(":", 1)[0].strip()
                    if ticker_only:
                        self._display_map.setdefault(ticker_only, canon)

    def _catalog_lookup(
        self,
        raw: str,
        catalog: Sequence[InstrumentSpec] | None,
    ) -> InstrumentSpec | None:
        if not catalog:
            return None
        upper = raw.strip().upper()
        matches: list[InstrumentSpec] = []
        for spec in catalog:
            iid = spec.instrument_id
            if iid.canonical_symbol.upper() == upper or iid.native_symbol.upper() == upper:
                return spec
            if iid.base_ccy and iid.base_ccy.upper() == upper:
                matches.append(spec)
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            raise AmbiguousInstrumentError("SAXO", raw, candidates=len(matches))
        return None

    def to_canonical_symbol(self, native_symbol: str) -> str:
        with self._lock:
            asset_type, uic = parse_saxo_symbol(
                native_symbol,
                display_symbol_map=self._display_map,
            )
        return f"{asset_type}:{uic}"

    def to_native_symbol(self, canonical_symbol: str) -> str:
        return self.to_canonical_symbol(canonical_symbol)

    def to_instrument_id(
        self,
        symbol: str,
        *,
        catalog: Sequence[InstrumentSpec] | None = None,
    ) -> InstrumentId:
        matched = self._catalog_lookup(symbol, catalog)
        if matched is not None:
            return matched.instrument_id
        with self._lock:
            asset_type, uic = parse_saxo_symbol(symbol, display_symbol_map=self._display_map)
        canon = f"{asset_type}:{uic}"
        return InstrumentId(
            venue=self.venue,
            market_type=self.market_type,
            canonical_symbol=canon,
            native_symbol=canon,
            conid=uic,
        )


def build_default_saxo_specs(market_type: str = "STK") -> dict[str, InstrumentSpec]:
    """Build baseline verified Saxo UIC specs (overridden dynamically by `/ref/v1/instruments`)."""
    mt = str(market_type or "STK").strip().upper()
    if mt == "FX":
        eurusd = InstrumentSpec(
            instrument_id=InstrumentId(
                venue="SAXO",
                market_type="FX",
                canonical_symbol="FxSpot:21",
                native_symbol="FxSpot:21",
                base_ccy="EURUSD",
                quote_ccy="USD",
                conid=21,
            ),
            native_quantity_unit="base",
            tick_size=Decimal("0.00001"),
            lot_size=Decimal("1000"),
            min_qty=Decimal("1000"),
            contract_multiplier=Decimal("1"),
        )
        gbpusd = InstrumentSpec(
            instrument_id=InstrumentId(
                venue="SAXO",
                market_type="FX",
                canonical_symbol="FxSpot:22",
                native_symbol="FxSpot:22",
                base_ccy="GBPUSD",
                quote_ccy="USD",
                conid=22,
            ),
            native_quantity_unit="base",
            tick_size=Decimal("0.00001"),
            lot_size=Decimal("1000"),
            min_qty=Decimal("1000"),
            contract_multiplier=Decimal("1"),
        )
        usdjpy = InstrumentSpec(
            instrument_id=InstrumentId(
                venue="SAXO",
                market_type="FX",
                canonical_symbol="FxSpot:31",
                native_symbol="FxSpot:31",
                base_ccy="USDJPY",
                quote_ccy="JPY",
                conid=31,
            ),
            native_quantity_unit="base",
            tick_size=Decimal("0.001"),
            lot_size=Decimal("1000"),
            min_qty=Decimal("1000"),
            contract_multiplier=Decimal("1"),
        )
        return {
            "FxSpot:21": eurusd,
            "FxSpot:22": gbpusd,
            "FxSpot:31": usdjpy,
        }

    aapl = InstrumentSpec(
        instrument_id=InstrumentId(
            venue="SAXO",
            market_type="STK",
            canonical_symbol="Stock:211",
            native_symbol="Stock:211",
            base_ccy="AAPL:xnas",
            quote_ccy="USD",
            exchange_code="NASDAQ",
            conid=211,
        ),
        native_quantity_unit="shares",
        tick_size=Decimal("0.01"),
        lot_size=Decimal("1"),
        min_qty=Decimal("1"),
        contract_multiplier=Decimal("1"),
    )
    msft = InstrumentSpec(
        instrument_id=InstrumentId(
            venue="SAXO",
            market_type="STK",
            canonical_symbol="Stock:1650",
            native_symbol="Stock:1650",
            base_ccy="MSFT:xnas",
            quote_ccy="USD",
            exchange_code="NASDAQ",
            conid=1650,
        ),
        native_quantity_unit="shares",
        tick_size=Decimal("0.01"),
        lot_size=Decimal("1"),
        min_qty=Decimal("1"),
        contract_multiplier=Decimal("1"),
    )
    aapl_cfd = InstrumentSpec(
        instrument_id=InstrumentId(
            venue="SAXO",
            market_type="STK",
            canonical_symbol="CfdOnStock:211",
            native_symbol="CfdOnStock:211",
            base_ccy="AAPL:xnas",
            quote_ccy="USD",
            exchange_code="NASDAQ",
            conid=211,
        ),
        native_quantity_unit="shares",
        tick_size=Decimal("0.01"),
        lot_size=Decimal("1"),
        min_qty=Decimal("1"),
        contract_multiplier=Decimal("1"),
    )
    return {
        "Stock:211": aapl,
        "Stock:1650": msft,
        "CfdOnStock:211": aapl_cfd,
    }
