"""Saxo Bank OpenAPI Equities, ETFs & CFDs REST feed (`SaxoRequestDataStock` for `SAXO___STK`)."""

from __future__ import annotations

from typing import Any

from bt_api_saxo.feeds.request_base import SaxoRequestData

__all__ = ["SaxoRequestDataStock"]


class SaxoRequestDataStock(SaxoRequestData):
    """REST feed bound to `SAXO___STK` (`Stock`, `Etf`, `CfdOnStock`, `StockOption`, etc.)."""

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        normalized = dict(kwargs)
        normalized.setdefault("asset_type", "STK")
        super().__init__(data_queue, **normalized)
