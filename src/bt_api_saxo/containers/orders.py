"""Frozen-safe Saxo Bank OpenAPI Order container (`/trade/v2/orders` & `/port/v1/orders`).

Grounded in official Saxo Trading & Portfolio Orders documentation:
- `https://www.developer.saxo/openapi/referencedocs/trade/v2/orders`
- `https://www.developer.saxo/openapi/referencedocs/port/v1/orders`
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orders.order import OrderData, OrderStatus

from bt_api_saxo.containers._helpers import (
    as_mapping,
    decode_saxo_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_saxo.symbol_codec import normalize_saxo_asset_type

__all__ = [
    "SaxoOrderData",
    "extract_saxo_order_row",
    "map_saxo_container_order_status",
]

_SAXO_CONTAINER_STATUS_MAP: dict[str, OrderStatus] = {
    "SUBMITTED": OrderStatus.SUBMITTED,
    "PLACED": OrderStatus.SUBMITTED,
    "LOCKEDPLACEMENTPENDING": OrderStatus.SUBMITTED,
    "PARKED": OrderStatus.ACCEPTED,
    "WORKING": OrderStatus.ACCEPTED,
    "NOTWORKING": OrderStatus.ACCEPTED,
    "LOCKEDCANCELPENDING": OrderStatus.ACCEPTED,
    "LOCKEDCHANGEPENDING": OrderStatus.ACCEPTED,
    "OPEN": OrderStatus.ACCEPTED,
    "PARTIALLYFILLED": OrderStatus.PARTIAL,
    "PARTIALFILL": OrderStatus.PARTIAL,
    "FILLED": OrderStatus.COMPLETED,
    "FINALFILL": OrderStatus.COMPLETED,
    "DONEFORDAY": OrderStatus.COMPLETED,
    "CANCELLED": OrderStatus.CANCELED,
    "CANCELED": OrderStatus.CANCELED,
    "REJECTED": OrderStatus.REJECTED,
    "EXPIRED": OrderStatus.EXPIRED,
}


def map_saxo_container_order_status(
    raw_status: Any,
    *,
    is_place_ack: bool = False,
) -> OrderStatus:
    text = str(raw_status or "").strip().replace("_", "").replace(" ", "").upper()
    if not text:
        return OrderStatus.SUBMITTED if is_place_ack else OrderStatus.UNKNOWN
    return _SAXO_CONTAINER_STATUS_MAP.get(text, OrderStatus.UNKNOWN)


def extract_saxo_order_row(
    raw: Any,
    *,
    target_order_id: str | None = None,
) -> tuple[Mapping[str, Any], tuple[str, ...]]:
    """Extract `(primary_row, related_order_ids)` from `/trade/v2/orders` or `/port/v1/orders`."""
    related_ids: list[str] = []
    if isinstance(raw, Mapping):
        data_list = raw.get("Data")
        if isinstance(data_list, list):
            rows = [r for r in data_list if isinstance(r, Mapping)]
        else:
            sub_orders = raw.get("Orders")
            if isinstance(sub_orders, list):
                related_ids.extend(
                    str(item["OrderId"]).strip()
                    for item in sub_orders
                    if isinstance(item, Mapping) and item.get("OrderId")
                )
            rel_open = raw.get("RelatedOpenOrders")
            if isinstance(rel_open, list):
                related_ids.extend(
                    str(item["OrderId"]).strip()
                    for item in rel_open
                    if isinstance(item, Mapping) and item.get("OrderId")
                )
            if target_order_id:
                want_single = target_order_id.strip()
                raw_oid = raw.get("OrderId")
                if raw_oid is not None:
                    if str(raw_oid).strip() == want_single:
                        return raw, tuple(dict.fromkeys(related_ids))
                    if isinstance(sub_orders, list):
                        for sub in sub_orders:
                            if (
                                isinstance(sub, Mapping)
                                and str(sub.get("OrderId") or "").strip() == want_single
                            ):
                                return dict(sub), tuple(dict.fromkeys(related_ids))
                    return {}, ()
                if isinstance(sub_orders, list) and sub_orders:
                    for sub in sub_orders:
                        if (
                            isinstance(sub, Mapping)
                            and str(sub.get("OrderId") or "").strip() == want_single
                        ):
                            return dict(sub), tuple(dict.fromkeys(related_ids))
                    return {}, ()
            if not raw.get("OrderId") and isinstance(sub_orders, list) and sub_orders:
                first_sub = sub_orders[0]
                if isinstance(first_sub, Mapping):
                    return dict(first_sub), tuple(dict.fromkeys(related_ids))
            return raw, tuple(dict.fromkeys(related_ids))
    elif isinstance(raw, list):
        rows = [r for r in raw if isinstance(r, Mapping)]
    else:
        return {}, ()

    if not rows:
        return {}, ()
    selected: Mapping[str, Any] = rows[0]
    if target_order_id:
        want = target_order_id.strip()
        selected = {}
        for row in rows:
            if str(row.get("OrderId") or "").strip() == want:
                selected = row
                break
    rel_open_sel = selected.get("RelatedOpenOrders")
    if isinstance(rel_open_sel, list):
        related_ids.extend(
            str(item["OrderId"]).strip()
            for item in rel_open_sel
            if isinstance(item, Mapping) and item.get("OrderId")
        )
    return selected, tuple(dict.fromkeys(related_ids))


class SaxoOrderData(OrderData):
    """Frozen-safe Saxo Bank OpenAPI order container (including conditional/OCO metadata)."""

    def __init__(
        self,
        order_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_order_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(order_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "SAXO"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_order_id = target_order_id
        self.related_order_ids: tuple[str, ...] = ()
        self.order_relation: str | None = None
        self.stop_limit_price: float | None = None
        self.trailing_stop_distance: float | None = None
        self.trailing_stop_step: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_data = decode_saxo_json(self.order_info, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        row, related_ids = extract_saxo_order_row(
            self.order_data, target_order_id=self._target_order_id
        )
        self.related_order_ids = related_ids
        is_place_ack = bool(row.get("OrderId") and "Status" not in row)

        raw_at = row.get("AssetType")
        raw_uic = row.get("Uic")
        if raw_at is not None and raw_uic is not None:
            try:
                norm_at = normalize_saxo_asset_type(str(raw_at))
                self.order_symbol_name = f"{norm_at}:{int(raw_uic)}"
            except Exception:
                self.order_symbol_name = self.symbol_name
        else:
            self.order_symbol_name = self.symbol_name

        exch_info = as_mapping(row.get("Exchange"))
        self.order_exchange_id = str(exch_info.get("ExchangeId") or "").strip() or None
        self.order_id = str(row.get("OrderId") or "").strip() or None
        ext_ref = str(row.get("ExternalReference") or "").strip()
        self.client_order_id = ext_ref or None

        side_raw = str(row.get("BuySell") or "").strip().upper()
        self.order_side = side_raw if side_raw in {"BUY", "SELL"} else None

        otype_raw = str(row.get("OpenOrderType") or row.get("OrderType") or "").strip()
        self.order_type = otype_raw or None
        self.order_relation = str(row.get("OrderRelation") or "").strip() or None
        self.origin_order_type = self.order_relation

        dur = as_mapping(row.get("Duration"), fallback=as_mapping(row.get("OrderDuration")))
        self.order_time_in_force = str(dur.get("DurationType") or "").strip() or None

        self.order_size = opt_decimal_float(row.get("Amount"))
        self.executed_qty = opt_decimal_float(
            row.get("FilledAmount")
            if row.get("FilledAmount") is not None
            else row.get("ExecutedAmount")
        )
        raw_px = row.get("Price") if row.get("Price") is not None else row.get("OrderPrice")
        self.order_price = opt_decimal_float(raw_px)
        self.order_avg_price = opt_decimal_float(row.get("ExecutionPrice"))
        self.stop_limit_price = opt_decimal_float(row.get("StopLimitPrice"))
        self.trailing_stop_distance = opt_decimal_float(row.get("TrailingStopDistanceToMarket"))
        self.trailing_stop_step = opt_decimal_float(row.get("TrailingStopStep"))
        if otype_raw.lower().startswith(("stop", "trailingstop")):
            self.stop_loss_trigger_price = self.order_price

        self.order_status = map_saxo_container_order_status(
            row.get("Status"), is_place_ack=is_place_ack
        )
        self.server_time = parse_epoch_seconds(row.get("OrderTime") or row.get("ActivityTime"))
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["related_order_ids"] = list(self.related_order_ids)
        data["order_relation"] = self.order_relation
        data["stop_limit_price"] = self.stop_limit_price
        data["trailing_stop_distance"] = self.trailing_stop_distance
        data["trailing_stop_step"] = self.trailing_stop_step
        return data
