"""Frozen-safe Saxo Bank OpenAPI Instrument Details container (`/ref/v1/instruments/details`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.symbols.symbol import SymbolData

from bt_api_saxo.containers._helpers import (
    decode_saxo_json,
    opt_decimal_float,
    snapshot_payload,
)
from bt_api_saxo.instrument_rules import extract_saxo_tick_size
from bt_api_saxo.symbol_codec import normalize_saxo_asset_type

__all__ = [
    "SaxoSymbolData",
]


def _extract_instrument_row(raw: Any, *, target_uic: int | None = None) -> Mapping[str, Any]:
    rows: list[Mapping[str, Any]] = []
    if isinstance(raw, list):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        if isinstance(raw.get("Data"), list):
            rows = [r for r in raw["Data"] if isinstance(r, Mapping)]
        else:
            if target_uic is not None:
                uic = raw.get("Uic") if raw.get("Uic") is not None else raw.get("Identifier")
                if uic is not None and (
                    isinstance(uic, bool) or str(uic).strip() != str(target_uic)
                ):
                    return {}
            return raw
    if not rows:
        return {}
    if target_uic is not None:
        for r in rows:
            uic = r.get("Uic") if r.get("Uic") is not None else r.get("Identifier")
            if not isinstance(uic, bool) and str(uic) == str(target_uic):
                return r
        return {}
    return rows[0]


class SaxoSymbolData(SymbolData):
    """Frozen-safe Saxo Bank OpenAPI instrument specification container."""

    def __init__(
        self,
        symbol_info: Any,
        has_been_json_encoded: bool = False,
        *,
        asset_type: str = "STK",
        target_uic: int | None = None,
    ) -> None:
        isolated = snapshot_payload(symbol_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "SAXO"
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_uic = target_uic
        self.symbol_data: Any = isolated if has_been_json_encoded else None
        self.uic: int | None = None
        self.saxo_asset_type: str | None = None
        self.display_symbol: str | None = None
        self.is_tradable: bool | None = None
        self.has_been_init_data = False

    def init_data(self) -> SaxoSymbolData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.symbol_data = decode_saxo_json(
                self.symbol_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = _extract_instrument_row(self.symbol_data, target_uic=self._target_uic)
        raw_uic = row.get("Uic") if row.get("Uic") is not None else row.get("Identifier")
        raw_at = row.get("AssetType")
        if raw_uic is not None and raw_at is not None:
            self.uic = int(raw_uic)
            self.saxo_asset_type = normalize_saxo_asset_type(str(raw_at))
            self.symbol_name = f"{self.saxo_asset_type}:{self.uic}"
        else:
            self.symbol_name = str(row.get("Symbol") or "")

        self.display_symbol = str(row.get("Symbol") or "").strip() or None
        self.base_asset = self.display_symbol
        ccy = str(row.get("CurrencyCode") or "USD").strip().upper() or "USD"
        self.quote_asset = ccy
        self.fee_currency = ccy
        self.is_tradable = (
            bool(row["IsTradable"]) if isinstance(row.get("IsTradable"), bool) else None
        )

        tick_dec = extract_saxo_tick_size(row, asset_type=self.saxo_asset_type or "Stock")
        self.price_unit = float(tick_dec)

        inc = opt_decimal_float(row.get("IncrementSize"))
        lot = opt_decimal_float(row.get("LotSize"))
        min_trd = opt_decimal_float(row.get("MinimumTradeSize"))
        eff_lot = inc if (inc is not None and inc > 0) else (lot if (lot and lot > 0) else 1.0)
        self.qty_unit = eff_lot
        self.min_qty = min_trd if (min_trd is not None and min_trd > 0) else eff_lot
        self.contract_multiplier = opt_decimal_float(row.get("ContractSize")) or 1.0

        raw_otypes = row.get("SupportedOrderTypes")
        if isinstance(raw_otypes, list) and raw_otypes:
            self.order_types = tuple(str(x) for x in raw_otypes)
        else:
            self.order_types = ("Market", "Limit", "Stop", "StopLimit", "TrailingStop")
        self.time_in_force = (
            "DayOrder",
            "GoodTillCancel",
            "GoodTillDate",
            "ImmediateOrCancel",
            "FillOrKill",
        )
        self.has_been_init_data = True
        return self

    def get_price_tick(self) -> float | None:
        return float(self.price_unit) if self.price_unit is not None else None

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["uic"] = self.uic
        data["saxo_asset_type"] = self.saxo_asset_type
        data["display_symbol"] = self.display_symbol
        data["price_tick"] = self.price_unit
        data["is_tradable"] = self.is_tradable
        return data
