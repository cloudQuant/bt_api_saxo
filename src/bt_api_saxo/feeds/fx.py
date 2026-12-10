"""Saxo Bank OpenAPI FX Spot, Forwards, Swap & FX Options REST feed (`SAXO___FX`)."""

from __future__ import annotations

from typing import Any

from bt_api_saxo.feeds.request_base import SaxoRequestData

__all__ = ["SaxoRequestDataFx"]


class SaxoRequestDataFx(SaxoRequestData):
    """REST feed bound to `SAXO___FX` (`FxSpot`, `FxForwards`, `FxSwap`, `FxVanillaOption`)."""

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        normalized = dict(kwargs)
        normalized.setdefault("asset_type", "FX")
        super().__init__(data_queue, **normalized)
