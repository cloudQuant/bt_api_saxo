"""Shared pure helpers for frozen Saxo Bank OpenAPI containers."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import MalformedPayloadError

from bt_api_saxo.normalization import parse_saxo_timestamp_utc, to_decimal

__all__ = [
    "as_mapping",
    "decode_saxo_json",
    "extract_saxo_balance_metrics",
    "opt_decimal_float",
    "parse_epoch_seconds",
    "snapshot_payload",
]


def as_mapping(
    value: Any,
    fallback: Mapping[str, Any] | None = None,
) -> Mapping[str, Any]:
    """Narrow an untyped JSON field to `Mapping[str, Any]`, or return `fallback` / `{}`."""
    if isinstance(value, Mapping):
        return value
    return fallback if fallback is not None else {}


def snapshot_payload(value: Any) -> Any:
    """Create a detached deep copy of incoming JSON mappings/lists."""
    if isinstance(value, Mapping):
        return {str(k): snapshot_payload(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [snapshot_payload(v) for v in value]
    return value


def decode_saxo_json(raw: Any, *, container_name: str) -> Any:
    """Decode JSON string/bytes or snapshot an already-parsed mapping/sequence."""
    if isinstance(raw, str | bytes):
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        try:
            parsed = json.loads(text)
        except Exception as exc:
            raise MalformedPayloadError(
                f"[SAXO] {container_name} received malformed JSON payload: {exc}"
            ) from exc
        return snapshot_payload(parsed)
    if isinstance(raw, Mapping | list | tuple):
        return snapshot_payload(raw)
    raise MalformedPayloadError(
        f"[SAXO] {container_name} expected JSON str or Mapping/list, got {type(raw).__name__}"
    )


def opt_decimal_float(raw: Any) -> float | None:
    """Convert numeric field to finite `float` via `Decimal`, or `None` if absent."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text:
        return None
    dec = to_decimal(text, default=None)
    val = float(dec)
    return val if math.isfinite(val) else None


def parse_epoch_seconds(raw_ts: Any) -> float | None:
    """Parse Saxo ISO-8601 UTC timestamp into Unix epoch seconds, or `None` if sentinel/empty."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    text = str(raw_ts).strip()
    if not text or text == "0" or text.startswith("0001-01-01"):
        return None
    return parse_saxo_timestamp_utc(raw_ts).timestamp()


def extract_saxo_balance_metrics(raw: Any) -> dict[str, Any]:
    """Extract canonical margin/cash metrics from `GET /port/v1/balances` or `/balances/me`.

    Official `port/v1/balances` fields (`https://www.developer.saxo/openapi/referencedocs/port/v1/balances`):
    - `Currency`: Account/client base currency (e.g. `"USD"`, `"EUR"`, `"DKK"`)
    - `CashBalance`: Current settled + unsettled cash balance
    - `CashAvailableForTrading`: Cash available for placing new trades
    - `CashBlocked`: Cash reserved/blocked by open orders or corporate actions
    - `TotalValue`: Total account equity (`CashBalance + Positions + UnrealizedMarginProfitLoss`)
    - `MarginAvailableForTrading`: Available margin for new leveraged positions
    - `MarginUsedByOpenPositions`: Margin currently locked by open positions
    - `UnrealizedMarginProfitLoss`: Unrealized PnL on margin positions
    - `UnrealizedPositionsValue`: Current market value / unrealized value of non-margin positions
    """
    data: Mapping[str, Any]
    if isinstance(raw, Mapping) and isinstance(raw.get("Data"), list) and raw["Data"]:
        data = as_mapping(raw["Data"][0])
    else:
        data = as_mapping(raw)

    currency = str(data.get("Currency") or "USD").strip().upper() or "USD"
    cash_balance = to_decimal(data.get("CashBalance"), "0")
    cash_avail_raw = data.get("CashAvailableForTrading")
    cash_blocked = max(Decimal("0"), to_decimal(data.get("CashBlocked"), "0"))
    cash_available = (
        to_decimal(cash_avail_raw, "0")
        if cash_avail_raw is not None
        else max(Decimal("0"), cash_balance - cash_blocked)
    )

    init_margin = as_mapping(data.get("InitialMargin"))
    used_raw = (
        data.get("MarginUsedByOpenPositions")
        if data.get("MarginUsedByOpenPositions") is not None
        else (
            init_margin.get("MarginUsedByCurrentPositions")
            if init_margin.get("MarginUsedByCurrentPositions") is not None
            else init_margin.get("MarginUsedByOpenPositions")
        )
    )
    used_margin = max(Decimal("0"), to_decimal(used_raw, "0"))

    avail_raw = (
        data.get("MarginAvailableForTrading")
        if data.get("MarginAvailableForTrading") is not None
        else init_margin.get("MarginAvailable")
    )
    available_margin = to_decimal(avail_raw, "0") if avail_raw is not None else cash_available

    unrl_margin_pnl = to_decimal(data.get("UnrealizedMarginProfitLoss"), "0")
    unrl_pos_val = to_decimal(data.get("UnrealizedPositionsValue"), "0")
    cost_to_close = to_decimal(data.get("CostToClosePositions"), "0")

    total_raw = data.get("TotalValue")
    if total_raw is not None:
        total_value = to_decimal(total_raw, "0")
    elif data.get("NetEquityForMargin") is not None:
        total_value = to_decimal(data.get("NetEquityForMargin"), "0")
    else:
        total_value = cash_balance + unrl_pos_val + unrl_margin_pnl

    locked_total = used_margin + cash_blocked
    return {
        "currency": currency,
        "cash_balance": cash_balance,
        "cash_available": cash_available,
        "cash_blocked": cash_blocked,
        "total_value": total_value,
        "available_margin": available_margin,
        "used_margin": used_margin,
        "locked_total": locked_total,
        "unrealized_pnl": unrl_margin_pnl,
        "unrealized_positions_value": unrl_pos_val,
        "cost_to_close": cost_to_close,
        "open_positions_count": int(to_decimal(data.get("OpenPositionsCount"), "0")),
        "orders_count": int(to_decimal(data.get("OrdersCount"), "0")),
    }
