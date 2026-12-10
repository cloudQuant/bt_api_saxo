"""Frozen-safe Saxo Bank OpenAPI Position container (`/port/v1/positions` & `/netpositions`).

Grounded in official Saxo `PositionResponse` & `NetPositionResponse` schemas:
- `https://www.developer.saxo/openapi/referencedocs/port/v1/positions`
- `https://www.developer.saxo/openapi/referencedocs/port/v1/netpositions`
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.positions.position import PositionData

from bt_api_saxo.containers._helpers import (
    as_mapping,
    decode_saxo_json,
    opt_decimal_float,
    snapshot_payload,
)
from bt_api_saxo.normalization import to_decimal
from bt_api_saxo.symbol_codec import normalize_saxo_asset_type

__all__ = [
    "SaxoPositionData",
    "extract_saxo_position_row",
]


def extract_saxo_position_row(
    raw: Any,
    *,
    target_position_id: str | None = None,
) -> Mapping[str, Any]:
    rows: list[Mapping[str, Any]] = []
    if isinstance(raw, list):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        data_list = raw.get("Data")
        if isinstance(data_list, list):
            rows = [r for r in data_list if isinstance(r, Mapping)]
        else:
            return raw
    if not rows:
        return {}
    if target_position_id:
        want = target_position_id.strip()
        for r in rows:
            pid = str(r.get("PositionId") or r.get("NetPositionId") or "").strip()
            if pid == want:
                return r
        return {}
    return rows[0]


class SaxoPositionData(PositionData):
    """Frozen-safe Saxo Bank OpenAPI Position / NetPosition container."""

    def __init__(
        self,
        position_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_position_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(position_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "SAXO"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_position_id = target_position_id
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.position_data = decode_saxo_json(
                self.position_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_saxo_position_row(
            self.position_data, target_position_id=self._target_position_id
        )
        base = as_mapping(
            row.get("PositionBase"),
            fallback=as_mapping(row.get("NetPositionBase"), fallback=row),
        )
        view = as_mapping(
            row.get("PositionView"),
            fallback=as_mapping(row.get("NetPositionView")),
        )

        raw_at = base.get("AssetType")
        raw_uic = base.get("Uic")
        if raw_at is not None and raw_uic is not None:
            try:
                norm_at = normalize_saxo_asset_type(str(raw_at))
                self.position_symbol_name = f"{norm_at}:{int(raw_uic)}"
            except Exception:
                self.position_symbol_name = self.symbol_name
        else:
            self.position_symbol_name = self.symbol_name

        amount = to_decimal(base.get("Amount"), "0")
        self.position_volume = float(abs(amount))
        if amount > Decimal("0"):
            self.position_side = "LONG"
        elif amount < Decimal("0"):
            self.position_side = "SHORT"
        else:
            self.position_side = "NET"

        open_px = (
            base.get("OpenPrice")
            if base.get("OpenPrice") is not None
            else view.get("AverageOpenPrice")
        )
        self.avg_price = opt_decimal_float(open_px)
        self.mark_price = opt_decimal_float(view.get("CurrentPrice"))
        self.position_unrealized_pnl = opt_decimal_float(
            view.get("ProfitLossOnTrade")
            if view.get("ProfitLossOnTrade") is not None
            else view.get("ProfitLossOnTradeInBaseCurrency")
        )
        self.position_id = str(
            row.get("PositionId") or row.get("NetPositionId") or self.position_symbol_name
        ).strip()
        self.margin_type = str(base.get("AssetType") or self.asset_type)
        self.has_been_init_data = True
        return self
