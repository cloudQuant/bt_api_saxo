"""Frozen-safe Saxo Bank OpenAPI OrderBook (`MarketDepth`) container.

Grounded in official Saxo `MarketDepth` schema:
- `https://www.developer.saxo/openapi/referencedocs/trade/v1/infoprices/get__trade/schema-marketdepth`
"""

from __future__ import annotations

import time
from collections.abc import Sequence
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orderbooks.orderbook import OrderBookData

from bt_api_saxo.containers._helpers import (
    as_mapping,
    decode_saxo_json,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_saxo.containers.tickers import extract_saxo_quote_row
from bt_api_saxo.normalization import to_decimal
from bt_api_saxo.symbol_codec import normalize_saxo_asset_type

__all__ = [
    "SaxoOrderBookData",
    "parse_saxo_depth_arrays",
]


def parse_saxo_depth_arrays(
    prices: Any,
    sizes: Any,
    orders: Any = None,
    *,
    descending: bool,
) -> tuple[tuple[Decimal, Decimal, int], ...]:
    """Parse parallel `MarketDepth` `Bid`/`BidSize`/`BidOrders` arrays into sorted levels."""
    if not isinstance(prices, Sequence) or isinstance(prices, str | bytes):
        return ()
    sz_list = (
        list(sizes) if isinstance(sizes, Sequence) and not isinstance(sizes, str | bytes) else []
    )
    ord_list = (
        list(orders) if isinstance(orders, Sequence) and not isinstance(orders, str | bytes) else []
    )
    aggregated: dict[Decimal, tuple[Decimal, int]] = {}
    for idx, raw_px in enumerate(prices):
        px = to_decimal(raw_px, "0")
        raw_sz = sz_list[idx] if idx < len(sz_list) else None
        qty = to_decimal(raw_sz, "0") if raw_sz is not None else Decimal("0")
        raw_cnt = ord_list[idx] if idx < len(ord_list) else 0
        cnt = max(0, int(to_decimal(raw_cnt, "0")))
        if px <= Decimal("0") or qty <= Decimal("0"):
            continue
        prev_q, prev_c = aggregated.get(px, (Decimal("0"), 0))
        aggregated[px] = (prev_q + qty, prev_c + cnt)

    sorted_px = sorted(aggregated.keys(), reverse=descending)
    return tuple((px, aggregated[px][0], aggregated[px][1]) for px in sorted_px)


class SaxoOrderBookData(OrderBookData):
    """Frozen-safe Saxo Bank OpenAPI `MarketDepth` container."""

    def __init__(
        self,
        order_book_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(order_book_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "SAXO"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self.server_time: float | None = None
        self.sequence: int | None = None
        self._cached_decimal_levels: (
            tuple[tuple[tuple[Decimal, Decimal], ...], tuple[tuple[Decimal, Decimal], ...]] | None
        ) = None
        self.has_been_init_data = False

    def _resolve_levels(
        self,
    ) -> tuple[
        str,
        float | None,
        tuple[tuple[Decimal, Decimal, int], ...],
        tuple[tuple[Decimal, Decimal, int], ...],
    ]:
        row = extract_saxo_quote_row(self.order_book_data, target_symbol=self.symbol_name)
        srv_time = parse_epoch_seconds(row.get("LastUpdated"))
        raw_at = row.get("AssetType")
        raw_uic = row.get("Uic")
        if raw_at is not None and raw_uic is not None:
            try:
                sym_out = f"{normalize_saxo_asset_type(str(raw_at))}:{int(raw_uic)}"
            except Exception:
                sym_out = str(self.symbol_name or "")
        else:
            sym_out = str(self.symbol_name or "")

        depth = as_mapping(
            row.get("MarketDepth"),
            fallback=(row if "Bid" in row and "BidSize" in row else {}),
        )
        bids = parse_saxo_depth_arrays(
            depth.get("Bid"),
            depth.get("BidSize"),
            depth.get("BidOrders"),
            descending=True,
        )
        asks = parse_saxo_depth_arrays(
            depth.get("Ask"),
            depth.get("AskSize"),
            depth.get("AskOrders"),
            descending=False,
        )

        quote = as_mapping(row.get("Quote"))
        pdet = as_mapping(row.get("PriceInfoDetails"))
        default_sz = to_decimal(quote.get("Amount"), "1")
        if default_sz <= Decimal("0"):
            default_sz = Decimal("1")

        if not bids and quote.get("Bid") is not None:
            b_px = to_decimal(quote.get("Bid"), "0")
            b_sz = to_decimal(
                quote.get("BidSize") if quote.get("BidSize") is not None else pdet.get("BidSize"),
                "0",
            )
            if b_sz <= Decimal("0"):
                b_sz = default_sz
            if b_px > Decimal("0"):
                bids = ((b_px, b_sz, 0),)

        if not asks and quote.get("Ask") is not None:
            a_px = to_decimal(quote.get("Ask"), "0")
            a_sz = to_decimal(
                quote.get("AskSize") if quote.get("AskSize") is not None else pdet.get("AskSize"),
                "0",
            )
            if a_sz <= Decimal("0"):
                a_sz = default_sz
            if a_px > Decimal("0"):
                asks = ((a_px, a_sz, 0),)

        return sym_out, srv_time, bids, asks

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_book_data = decode_saxo_json(
                self.order_book_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        sym_out, srv_time, bids, asks = self._resolve_levels()
        self.order_book_symbol_name = sym_out
        self.server_time = srv_time
        self.bid_price_list = [float(px) for px, _qty, _cnt in bids]
        self.bid_volume_list = [float(qty) for _px, qty, _cnt in bids]
        self.bid_trade_nums = [cnt for _px, _qty, cnt in bids]
        self.ask_price_list = [float(px) for px, _qty, _cnt in asks]
        self.ask_volume_list = [float(qty) for _px, qty, _cnt in asks]
        self.ask_trade_nums = [cnt for _px, _qty, cnt in asks]
        self._cached_decimal_levels = (
            tuple((px, qty) for px, qty, _ in bids),
            tuple((px, qty) for px, qty, _ in asks),
        )
        self.has_been_init_data = True
        return self

    def extract_decimal_levels(
        self,
    ) -> tuple[tuple[tuple[Decimal, Decimal], ...], tuple[tuple[Decimal, Decimal], ...]]:
        """Return exact `(bids, asks)` tuples in `Decimal` without float loss."""
        if not self.has_been_init_data:
            self.init_data()
        if self._cached_decimal_levels is not None:
            return self._cached_decimal_levels
        _sym, _srv, bids, asks = self._resolve_levels()
        return (
            tuple((px, qty) for px, qty, _ in bids),
            tuple((px, qty) for px, qty, _ in asks),
        )
