"""Frozen-safe Saxo Bank OpenAPI Ticker container (`/trade/v1/infoprices` & `/trade/v1/prices`).

Grounded in official Saxo `InfoPriceResponse` & `PriceResponse` schemas:
- `https://www.developer.saxo/openapi/referencedocs/trade/v1/infoprices`
- `https://www.developer.saxo/openapi/referencedocs/trade/v1/prices`
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.tickers.ticker import TickerData

from bt_api_saxo.containers._helpers import (
    as_mapping,
    decode_saxo_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_saxo.normalization import to_decimal
from bt_api_saxo.symbol_codec import normalize_saxo_asset_type, parse_saxo_symbol

__all__ = [
    "SaxoTickerData",
    "extract_saxo_quote_row",
]


def _quote_row_matches_target(
    row: Mapping[str, Any],
    *,
    want_at: str | None,
    want_uic: int | None,
    require_explicit_uic: bool = False,
) -> bool:
    if want_uic is None:
        return True
    raw_uic = row.get("Uic")
    if raw_uic is None:
        return not require_explicit_uic
    if isinstance(raw_uic, bool) or str(raw_uic).strip() != str(want_uic):
        return False
    if want_at and row.get("AssetType") is not None:
        r_at = str(row.get("AssetType") or "").strip()
        if r_at and r_at.lower() != want_at.lower():
            return False
    return True


def extract_saxo_quote_row(
    raw: Any,
    *,
    target_symbol: str | None = None,
) -> Mapping[str, Any]:
    """Extract single `InfoPrice` / `Price` mapping from single response, `/list` `Data`, or WS."""
    want_at: str | None = None
    want_uic: int | None = None
    if target_symbol:
        try:
            want_at, want_uic = parse_saxo_symbol(target_symbol)
        except Exception:
            want_at, want_uic = None, None

    if isinstance(raw, Mapping):
        data_list = raw.get("Data")
        if isinstance(data_list, list):
            rows = [r for r in data_list if isinstance(r, Mapping)]
            if want_uic is not None:
                for r in rows:
                    if _quote_row_matches_target(
                        r,
                        want_at=want_at,
                        want_uic=want_uic,
                        require_explicit_uic=True,
                    ):
                        return r
                return {}
            return rows[0] if rows else {}
        snap = raw.get("Snapshot")
        if isinstance(snap, Mapping):
            return (
                dict(snap)
                if _quote_row_matches_target(snap, want_at=want_at, want_uic=want_uic)
                else {}
            )
        return raw if _quote_row_matches_target(raw, want_at=want_at, want_uic=want_uic) else {}
    if isinstance(raw, list):
        rows = [r for r in raw if isinstance(r, Mapping)]
        if want_uic is not None:
            for r in rows:
                if _quote_row_matches_target(
                    r,
                    want_at=want_at,
                    want_uic=want_uic,
                    require_explicit_uic=True,
                ):
                    return r
            return {}
        return rows[0] if rows else {}
    return {}


class SaxoTickerData(TickerData):
    """Frozen-safe Saxo Bank OpenAPI InfoPrice / Streaming Price Ticker container."""

    def __init__(
        self,
        ticker_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(ticker_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name: str = "SAXO"
        self.local_update_time: float = time.time()
        self.symbol_name: str = symbol_name
        self.asset_type: str = asset_type
        self.ticker_data: Any = isolated if has_been_json_encoded else None
        self.ticker_symbol_name: str | None = None
        self.display_symbol: str | None = None
        self.server_time: float | None = None
        self.bid_price: float | None = None
        self.ask_price: float | None = None
        self.bid_volume: float | None = None
        self.ask_volume: float | None = None
        self.last_price: float | None = None
        self.last_volume: float | None = None
        self.open_24h: float | None = None
        self.high_24h: float | None = None
        self.low_24h: float | None = None
        self.prev_close: float | None = None
        self.vol_24h: float | None = None
        self.all_data: dict[str, Any] | None = None
        self._cached_decimals: Mapping[str, Decimal | None] | None = None
        self.has_been_init_data = False

    @staticmethod
    def _compute_decimals(row: Mapping[str, Any]) -> dict[str, Decimal | None]:
        quote = as_mapping(row.get("Quote"))
        pinfo = as_mapping(row.get("PriceInfo"))
        pdet = as_mapping(row.get("PriceInfoDetails"))
        depth = as_mapping(row.get("MarketDepth"))

        def _pos_dec(val: Any) -> Decimal | None:
            if val is None or isinstance(val, bool) or str(val).strip() == "":
                return None
            dec = to_decimal(val, "0")
            return dec if dec > Decimal("0") else None

        def _non_neg_dec(val: Any) -> Decimal | None:
            if val is None or isinstance(val, bool) or str(val).strip() == "":
                return None
            dec = to_decimal(val, None)
            return dec if dec >= Decimal("0") else None

        bid_px = _pos_dec(quote.get("Bid"))
        ask_px = _pos_dec(quote.get("Ask"))
        mid_px = _pos_dec(quote.get("Mid"))

        depth_bids = depth.get("Bid")
        if bid_px is None and isinstance(depth_bids, list) and depth_bids:
            bid_px = _pos_dec(depth_bids[0])
        depth_asks = depth.get("Ask")
        if ask_px is None and isinstance(depth_asks, list) and depth_asks:
            ask_px = _pos_dec(depth_asks[0])

        bid_sz = _pos_dec(
            quote.get("BidSize") if quote.get("BidSize") is not None else pdet.get("BidSize")
        )
        ask_sz = _pos_dec(
            quote.get("AskSize") if quote.get("AskSize") is not None else pdet.get("AskSize")
        )
        depth_bid_sz = depth.get("BidSize")
        if bid_sz is None and isinstance(depth_bid_sz, list) and depth_bid_sz:
            bid_sz = _pos_dec(depth_bid_sz[0])
        depth_ask_sz = depth.get("AskSize")
        if ask_sz is None and isinstance(depth_ask_sz, list) and depth_ask_sz:
            ask_sz = _pos_dec(depth_ask_sz[0])

        # Official Saxo rule: FX Spot sets LastTraded=0; fall back to Quote.Mid or (Bid+Ask)/2
        last_px = _pos_dec(pdet.get("LastTraded"))
        if last_px is None:
            if mid_px is not None:
                last_px = mid_px
            elif bid_px is not None and ask_px is not None:
                last_px = (bid_px + ask_px) / Decimal("2")
            else:
                last_px = _pos_dec(pdet.get("LastClose"))

        return {
            "last_price": last_px,
            "bid_price": bid_px,
            "ask_price": ask_px,
            "bid_size": bid_sz,
            "ask_size": ask_sz,
            "open": _pos_dec(pdet.get("Open")),
            "high": _pos_dec(pinfo.get("High")),
            "low": _pos_dec(pinfo.get("Low")),
            "prev_close": _pos_dec(pdet.get("LastClose")),
            "volume": _non_neg_dec(pdet.get("Volume")),
            "last_size": _non_neg_dec(pdet.get("LastTradedSize")),
        }

    def extract_decimals(self) -> dict[str, Decimal | None]:
        """Extract exact `Decimal` quote prices & BBO sizes without binary float drift."""
        if not self.has_been_init_data:
            self.init_data()
        if self._cached_decimals is not None:
            return dict(self._cached_decimals)
        row = extract_saxo_quote_row(self.ticker_data, target_symbol=self.symbol_name)
        return self._compute_decimals(row)

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.ticker_data = decode_saxo_json(
                self.ticker_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_saxo_quote_row(self.ticker_data, target_symbol=self.symbol_name)
        raw_at = row.get("AssetType")
        raw_uic = row.get("Uic")
        if raw_at is not None and raw_uic is not None:
            try:
                norm_at = normalize_saxo_asset_type(str(raw_at))
                self.ticker_symbol_name = f"{norm_at}:{int(raw_uic)}"
            except Exception:
                self.ticker_symbol_name = self.symbol_name
        else:
            self.ticker_symbol_name = self.symbol_name

        disp = as_mapping(row.get("DisplayAndFormat"))
        if disp.get("Symbol"):
            self.display_symbol = str(disp["Symbol"]).strip()

        self.server_time = parse_epoch_seconds(row.get("LastUpdated"))
        decs = self._compute_decimals(row)
        self._cached_decimals = decs
        self.has_been_init_data = True

        self.last_price = float(decs["last_price"]) if decs["last_price"] is not None else None
        self.bid_price = float(decs["bid_price"]) if decs["bid_price"] is not None else None
        self.ask_price = float(decs["ask_price"]) if decs["ask_price"] is not None else None
        self.bid_volume = float(decs["bid_size"]) if decs["bid_size"] is not None else None
        self.ask_volume = float(decs["ask_size"]) if decs["ask_size"] is not None else None
        self.open_24h = float(decs["open"]) if decs["open"] is not None else None
        self.high_24h = float(decs["high"]) if decs["high"] is not None else None
        self.low_24h = float(decs["low"]) if decs["low"] is not None else None
        self.prev_close = float(decs["prev_close"]) if decs["prev_close"] is not None else None
        pdet = as_mapping(row.get("PriceInfoDetails"))
        self.vol_24h = opt_decimal_float(pdet.get("Volume"))
        self.last_volume = opt_decimal_float(pdet.get("LastTradedSize"))

        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "ticker_symbol_name": self.ticker_symbol_name,
            "display_symbol": self.display_symbol,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "local_update_time": self.local_update_time,
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "bid_volume": self.bid_volume,
            "ask_volume": self.ask_volume,
            "open_24h": self.open_24h,
            "high_24h": self.high_24h,
            "low_24h": self.low_24h,
            "prev_close": self.prev_close,
            "vol_24h": self.vol_24h,
            "last_volume": self.last_volume,
        }
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name)

    def get_local_update_time(self) -> float:
        return float(self.local_update_time)

    def get_symbol_name(self) -> str:
        return str(self.symbol_name)

    def get_ticker_symbol_name(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ticker_symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type)

    def get_server_time(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.server_time

    def get_bid_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_price

    def get_ask_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_price

    def get_bid_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_volume

    def get_ask_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_volume

    def get_last_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_price

    def get_last_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_volume

    def get_open_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.open_24h

    def get_high_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.high_24h

    def get_low_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.low_24h

    def get_vol_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.vol_24h

    def __str__(self) -> str:
        return json.dumps(self.get_all_data())

    def __repr__(self) -> str:
        return self.__str__()
