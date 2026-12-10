"""Frozen-safe Saxo Bank OpenAPI Trade / OrderActivity fill container.

Grounded in official Saxo `GET /cs/v1/audit/orderactivities` (`Status="Fill,FinalFill"`):
- `https://www.developer.saxo/openapi/referencedocs/cs/v1/audit-orderactivities/get__cs_audit_orderactivities`
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.trades.trade import TradeData

from bt_api_saxo.containers._helpers import (
    as_mapping,
    decode_saxo_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_saxo.symbol_codec import normalize_saxo_asset_type

__all__ = [
    "SaxoTradeData",
    "extract_saxo_trade_row",
]


def extract_saxo_trade_row(
    raw: Any,
    *,
    target_fill_id: str | None = None,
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
    if target_fill_id:
        want = target_fill_id.strip()
        for row in rows:
            fid = str(row.get("LogId") or row.get("FillId") or "").strip()
            if fid == want:
                return row
        return {}
    return rows[0]


class SaxoTradeData(TradeData):
    """Frozen-safe Saxo Bank OpenAPI order activity fill container."""

    def __init__(
        self,
        trade_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_fill_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(trade_info)
        super().__init__(
            isolated,
            has_been_json_encoded=has_been_json_encoded,
            symbol_name=symbol_name,
            asset_type=asset_type,
        )
        self.exchange_name = "SAXO"
        self.local_update_time = time.time()
        self._target_fill_id = target_fill_id
        self.has_been_init_data = False

    def init_data(self) -> SaxoTradeData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.trade_data = decode_saxo_json(
                self.trade_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_saxo_trade_row(self.trade_data, target_fill_id=self._target_fill_id)
        raw_at = row.get("AssetType")
        raw_uic = row.get("Uic")
        if raw_at is not None and raw_uic is not None:
            try:
                norm_at = normalize_saxo_asset_type(str(raw_at))
                self.trade_symbol_name = f"{norm_at}:{int(raw_uic)}"
            except Exception:
                self.trade_symbol_name = str(self.symbol_name or "")
        else:
            self.trade_symbol_name = str(self.symbol_name or "")

        self.trade_id = str(row.get("LogId") or row.get("FillId") or "").strip() or None
        self.order_id = str(row.get("OrderId") or "").strip() or None
        self.client_order_id = str(row.get("ExternalReference") or "").strip() or None
        side_raw = str(row.get("BuySell") or "").strip().upper()
        self.trade_side = side_raw if side_raw in {"BUY", "SELL"} else None
        self.trade_type = str(row.get("OrderType") or "").strip() or None

        px_raw = (
            row.get("ExecutionPrice")
            if row.get("ExecutionPrice") is not None
            else (
                row.get("AveragePrice")
                if row.get("AveragePrice") is not None
                else row.get("Price")
            )
        )
        qty_raw = row.get("FillAmount") if row.get("FillAmount") is not None else row.get("Amount")
        self.trade_price = opt_decimal_float(px_raw)
        self.trade_volume = opt_decimal_float(qty_raw)
        self.trade_time = parse_epoch_seconds(row.get("ActivityTime"))
        self.server_time = self.trade_time

        disp = as_mapping(row.get("DisplayAndFormat"))
        self.trade_fee = opt_decimal_float(row.get("Commission")) or 0.0
        self.trade_fee_symbol = str(disp.get("Currency") or row.get("Currency") or "USD")
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "local_update_time": self.local_update_time,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "trade_symbol_name": self.trade_symbol_name,
            "trade_side": self.trade_side,
            "trade_price": self.trade_price,
            "trade_volume": self.trade_volume,
            "trade_type": self.trade_type,
            "trade_time": self.trade_time,
            "trade_fee_symbol": self.trade_fee_symbol,
            "trade_fee": self.trade_fee,
            "client_order_id": self.client_order_id,
            "order_id": self.order_id,
            "trade_id": self.trade_id,
        }
        self.has_been_init_data = True
        return self
