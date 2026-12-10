"""Project official Saxo `/ref/v1/instruments/details` payloads into `InstrumentSpec`.

Grounded in official Saxo Reference Data InstrumentDetails schema:
- `https://www.developer.saxo/openapi/referencedocs/ref/v1/instruments/get__ref__details/schema-instrumentdetails`
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.models import InstrumentId, InstrumentSpec

from bt_api_saxo.normalization import to_decimal
from bt_api_saxo.symbol_codec import (
    FX_ASSET_TYPES,
    default_quantity_unit_for_asset_type,
    normalize_saxo_asset_type,
)

__all__ = [
    "extract_saxo_tick_size",
    "project_saxo_instrument_rules",
    "project_single_saxo_instrument_spec",
]


def extract_saxo_tick_size(row: Mapping[str, Any], *, asset_type: str) -> Decimal:
    """Resolve authoritative `tick_size` from `TickSize`, `TickSizeScheme`, or `Format.Decimals`."""
    for key in ("TickSize", "TickSizeLimitOrder", "TickSizeStopOrder"):
        raw = row.get(key)
        if not isinstance(raw, bool) and raw not in (None, "", 0, "0"):
            dec = to_decimal(raw, "0")
            if dec > Decimal("0"):
                return dec

    scheme = row.get("TickSizeScheme")
    if isinstance(scheme, Mapping):
        def_tick = scheme.get("DefaultTickSize")
        if not isinstance(def_tick, bool) and def_tick not in (None, "", 0, "0"):
            dec = to_decimal(def_tick, "0")
            if dec > Decimal("0"):
                return dec
        elems = scheme.get("Elements")
        if isinstance(elems, Sequence) and elems:
            ticks = [
                to_decimal(el.get("TickSize"), "0")
                for el in elems
                if isinstance(el, Mapping)
                and not isinstance(el.get("TickSize"), bool)
                and to_decimal(el.get("TickSize"), "0") > Decimal("0")
            ]
            if ticks:
                return min(ticks)

    fmt = row.get("Format")
    if isinstance(fmt, Mapping):
        decimals_raw = fmt.get("OrderDecimals", fmt.get("Decimals"))
        if (
            isinstance(decimals_raw, int)
            and not isinstance(decimals_raw, bool)
            and 0 <= decimals_raw <= 10
        ):
            frac = fmt.get("Format")
            extra = 1 if frac == "AllowDecimalPips" else 0
            return Decimal(10) ** Decimal(-(decimals_raw + extra))

    return Decimal("0.00001") if asset_type in FX_ASSET_TYPES else Decimal("0.01")


def project_single_saxo_instrument_spec(
    row: Mapping[str, Any],
    *,
    market_type: str = "STK",
) -> InstrumentSpec | None:
    """Project one Saxo `InstrumentDetails` or `InstrumentSummary` dict into `InstrumentSpec`."""
    raw_uic = row.get("Uic") if row.get("Uic") is not None else row.get("Identifier")
    raw_at = row.get("AssetType")
    if raw_uic is None or raw_at is None or isinstance(raw_uic, bool):
        return None
    if str(row.get("SummaryType") or "Instrument") == "ContractOptionRoot":
        return None
    try:
        uic = int(raw_uic)
        if uic <= 0:
            return None
        asset_type = normalize_saxo_asset_type(str(raw_at))
    except Exception:
        return None

    norm_mt = str(market_type or ("FX" if asset_type in FX_ASSET_TYPES else "STK")).strip().upper()
    canon = f"{asset_type}:{uic}"
    disp_sym = str(row.get("Symbol") or "").strip() or None
    ccy = str(row.get("CurrencyCode") or "").strip().upper() or None
    exch_info = row.get("Exchange")
    exch_id = (
        str(exch_info.get("ExchangeId") or "").strip()
        if isinstance(exch_info, Mapping)
        else str(row.get("ExchangeId") or "").strip()
    ) or None

    tick_size = extract_saxo_tick_size(row, asset_type=asset_type)

    inc_dec = to_decimal(row.get("IncrementSize"), "0")
    lot_dec = to_decimal(row.get("LotSize"), "0")
    min_trade_dec = to_decimal(row.get("MinimumTradeSize"), "0")
    min_lot_dec = to_decimal(row.get("MinimumLotSize"), "0")

    lot_size = (
        inc_dec if inc_dec > Decimal("0") else (lot_dec if lot_dec > Decimal("0") else Decimal("1"))
    )
    min_qty = (
        min_trade_dec
        if min_trade_dec > Decimal("0")
        else (min_lot_dec if min_lot_dec > Decimal("0") else lot_size)
    )
    if min_qty < lot_size:
        min_qty = lot_size

    max_qty_dec = to_decimal(row.get("MaximumOrderSize"), "0")
    max_qty = max_qty_dec if max_qty_dec > Decimal("0") else None

    min_notional_dec = to_decimal(row.get("MinimumOrderValue"), "0")
    min_notional = min_notional_dec if min_notional_dec > Decimal("0") else None

    mult_dec = to_decimal(row.get("ContractSize"), "0")
    multiplier = mult_dec if mult_dec > Decimal("0") else Decimal("1")

    q_unit = default_quantity_unit_for_asset_type(asset_type, market_type=norm_mt)
    return InstrumentSpec(
        instrument_id=InstrumentId(
            venue="SAXO",
            market_type=norm_mt,
            canonical_symbol=canon,
            native_symbol=canon,
            base_ccy=disp_sym,
            quote_ccy=ccy,
            exchange_code=exch_id,
            conid=uic,
        ),
        native_quantity_unit=q_unit,
        tick_size=tick_size,
        lot_size=lot_size,
        min_qty=min_qty,
        max_qty=max_qty,
        min_notional=min_notional,
        contract_multiplier=multiplier,
    )


def project_saxo_instrument_rules(
    payload: Any,
    *,
    market_type: str = "STK",
) -> tuple[InstrumentSpec, ...]:
    """Project `GET /ref/v1/instruments/details` response (`{"Data": [...]}` or dict) into specs."""
    rows: list[Mapping[str, Any]] = []
    if isinstance(payload, Mapping):
        data = payload.get("Data")
        if isinstance(data, Sequence) and not isinstance(data, str | bytes):
            rows = [r for r in data if isinstance(r, Mapping)]
        else:
            rows = [payload]
    elif isinstance(payload, Sequence) and not isinstance(payload, str | bytes):
        rows = [r for r in payload if isinstance(r, Mapping)]

    out: list[InstrumentSpec] = []
    for row in rows:
        spec = project_single_saxo_instrument_spec(row, market_type=market_type)
        if spec is not None:
            out.append(spec)
    return tuple(out)
