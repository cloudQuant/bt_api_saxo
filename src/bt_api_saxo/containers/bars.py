"""Frozen-safe Saxo Bank OpenAPI Historical Chart (`GET /chart/v3/charts`) container.

Grounded in official Saxo Charts v3 specification:
- `https://www.developer.saxo/openapi/referencedocs/chart/v3/charts/get__chart`
  Supports both:
  1. Direct trade-price OHLCV (`Open`, `High`, `Low`, `Close`, `Volume`/`Interest`) for Stocks,
     ETFs, CFDs, and Futures.
  2. Dual Bid/Ask OHLC (`OpenBid`/`OpenAsk`, `HighBid`/`HighAsk`, `LowBid`/`LowAsk`,
     `CloseBid`/`CloseAsk`) for FX instruments (`FxSpot`, `FxForwards`, `CryptoFx`), computing exact
     `Decimal` midpoints `(Bid + Ask) / 2` (or `Bid` when `Ask` is absent).
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal
from typing import Any

from bt_api_base.containers.bars.bar import BarData
from bt_api_base.contracts.models import BarSnapshot

from bt_api_saxo.containers._helpers import (
    decode_saxo_json,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_saxo.normalization import parse_saxo_timestamp_utc, to_decimal

__all__ = [
    "SaxoBarData",
    "extract_saxo_chart_samples",
    "extract_single_bar_ohlcv",
    "project_saxo_bar_snapshots",
]


def extract_saxo_chart_samples(raw: Any) -> tuple[Mapping[str, Any], ...]:
    """Extract `ChartSample` dicts from `GET /chart/v3/charts` payload or single sample."""
    if isinstance(raw, Mapping):
        data = raw.get("Data")
        if isinstance(data, list):
            return tuple(r for r in data if isinstance(r, Mapping))
        if "Time" in raw:
            return (raw,)
        return ()
    if isinstance(raw, list | tuple):
        return tuple(r for r in raw if isinstance(r, Mapping))
    return ()


def extract_single_bar_ohlcv(
    sample: Mapping[str, Any],
) -> tuple[Decimal, Decimal, Decimal, Decimal, Decimal] | None:
    """Resolve `(open, high, low, close, volume)` in `Decimal` from trade or FX Bid/Ask sample."""
    if sample.get("Open") is not None and sample.get("Close") is not None:
        o_px = to_decimal(sample.get("Open"), "0")
        h_px = to_decimal(sample.get("High"), "0")
        l_px = to_decimal(sample.get("Low"), "0")
        c_px = to_decimal(sample.get("Close"), "0")
    elif sample.get("OpenBid") is not None and sample.get("CloseBid") is not None:
        ob = to_decimal(sample.get("OpenBid"), "0")
        oa = to_decimal(sample.get("OpenAsk", ob), "0")
        hb = to_decimal(sample.get("HighBid"), "0")
        ha = to_decimal(sample.get("HighAsk", hb), "0")
        lb = to_decimal(sample.get("LowBid"), "0")
        la = to_decimal(sample.get("LowAsk", lb), "0")
        cb = to_decimal(sample.get("CloseBid"), "0")
        ca = to_decimal(sample.get("CloseAsk", cb), "0")
        two = Decimal("2")
        o_px = (ob + oa) / two
        h_px = (hb + ha) / two
        l_px = (lb + la) / two
        c_px = (cb + ca) / two
    else:
        return None

    vol = to_decimal(sample.get("Volume", 0), "0")
    if min(o_px, h_px, l_px, c_px) <= Decimal("0") or vol < Decimal("0"):
        return None
    return (
        o_px,
        max(h_px, o_px, c_px),
        min(l_px, o_px, c_px),
        c_px,
        vol,
    )


def project_saxo_bar_snapshots(
    raw: Any,
    *,
    route: str,
    symbol: str,
    timeframe: str,
) -> tuple[BarSnapshot, ...]:
    """Project `GET /chart/v3/charts` response into ordered frozen `BarSnapshot` tuples."""
    samples = extract_saxo_chart_samples(raw)
    by_ts: dict[datetime, BarSnapshot] = {}
    for sample in samples:
        if not sample.get("Time"):
            continue
        parsed = extract_single_bar_ohlcv(sample)
        if parsed is None:
            continue
        o_px, h_px, l_px, c_px, vol = parsed
        open_dt = parse_saxo_timestamp_utc(sample["Time"])
        by_ts[open_dt] = BarSnapshot(
            route=route,
            symbol=symbol,
            timeframe=timeframe,
            open_time_utc=open_dt,
            open=o_px,
            high=h_px,
            low=l_px,
            close=c_px,
            volume=vol,
            is_closed=True,
        )
    return tuple(by_ts[k] for k in sorted(by_ts))


class SaxoBarData(BarData):
    """Frozen-safe Saxo Bank OpenAPI Charts v3 OHLCV container."""

    def __init__(
        self,
        bar_info: Any,
        symbol_name: str = "",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        horizon_minutes: int | None = None,
    ) -> None:
        if horizon_minutes is not None and (
            isinstance(horizon_minutes, bool)
            or not isinstance(horizon_minutes, int)
            or horizon_minutes <= 0
        ):
            from bt_api_base.contracts.errors import ContractError

            raise ContractError(
                f"[SAXO] horizon_minutes must be a positive integer, got {horizon_minutes!r}"
            )
        isolated = snapshot_payload(bar_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "SAXO"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.horizon_minutes: int | None = horizon_minutes
        self.local_update_time = time.time()
        self.bar_data: Any = isolated if has_been_json_encoded else None
        self._dec_open: Decimal = Decimal("0")
        self._dec_high: Decimal = Decimal("0")
        self._dec_low: Decimal = Decimal("0")
        self._dec_close: Decimal = Decimal("0")
        self._dec_volume: Decimal = Decimal("0")
        self.has_been_init_data = False

    def init_data(self) -> SaxoBarData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.bar_data = decode_saxo_json(self.bar_info, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        samples = extract_saxo_chart_samples(self.bar_data)
        sample = samples[0] if samples else {}
        parsed = extract_single_bar_ohlcv(sample) if sample else None
        if parsed is not None:
            o_px, h_px, l_px, c_px, vol = parsed
            ts = parse_epoch_seconds(sample.get("Time"))
            self._dec_open = o_px
            self._dec_high = h_px
            self._dec_low = l_px
            self._dec_close = c_px
            self._dec_volume = vol
            self.server_time = ts
            self.open_time = ts
            self.close_time = (
                ts + float(self.horizon_minutes) * 60.0
                if (ts is not None and self.horizon_minutes is not None)
                else ts
            )
            self.open_price = float(o_px)
            self.high_price = float(h_px)
            self.low_price = float(l_px)
            self.close_price = float(c_px)
            self.volume = float(vol)
            self.base_asset_volume = self.volume
            self.bar_status = True
        self.has_been_init_data = True
        return self

    def extract_decimals(self) -> dict[str, Decimal]:
        self._ensure_init()
        return {
            "open": self._dec_open,
            "high": self._dec_high,
            "low": self._dec_low,
            "close": self._dec_close,
            "volume": self._dec_volume,
        }
