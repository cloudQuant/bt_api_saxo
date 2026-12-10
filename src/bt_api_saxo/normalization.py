"""Saxo Bank OpenAPI Decimal normalization, chart horizons, & conditional/OCO order builders.

Grounded in official Saxo Bank OpenAPI specifications:
- Charts v3 Horizons (`1..518400` minutes):
  `https://www.developer.saxo/openapi/referencedocs/chart/v3/charts/get__chart`
- Order Placement, Conditional Orders (`Stop`, `StopIfTraded`, `StopLimit`, `TrailingStop`,
  `TrailingStopIfTraded`), Attached Slave Orders (`Orders` bracket), & OCO Orders:
  `https://www.developer.saxo/openapi/learn/order-placement`
  `https://www.developer.saxo/openapi/referencedocs/trade/v2/orders/post__trade`
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
)
from bt_api_base.contracts.models import (
    InstrumentSpec,
    OrderRequest,
    OrderSide,
    OrderType,
    TimeInForce,
)
from bt_api_base.contracts.plugins import VenueNormalizationSpec

from bt_api_saxo.symbol_codec import (
    default_quantity_unit_for_asset_type,
    is_asset_type_allowed_for_route,
    normalize_saxo_asset_type,
    parse_saxo_symbol,
)

SAXO_MAX_EXTERNAL_REFERENCE_LEN = 50

# Official `GET /chart/v3/charts` Horizon values (in minutes)
SAXO_VALID_HORIZONS: frozenset[int] = frozenset(
    {
        1,
        2,
        3,
        5,
        10,
        15,
        30,
        60,
        120,
        180,
        240,
        300,
        360,
        480,
        1440,
        10080,
        43200,
        129600,
        518400,
    }
)

_TIMEFRAME_TO_HORIZON: dict[str, int] = {
    "1m": 1,
    "1min": 1,
    "minute": 1,
    "2m": 2,
    "2min": 2,
    "3m": 3,
    "3min": 3,
    "5m": 5,
    "5min": 5,
    "10m": 10,
    "10min": 10,
    "15m": 15,
    "15min": 15,
    "30m": 30,
    "30min": 30,
    "1h": 60,
    "60m": 60,
    "hour": 60,
    "2h": 120,
    "120m": 120,
    "3h": 180,
    "180m": 180,
    "4h": 240,
    "240m": 240,
    "5h": 300,
    "6h": 360,
    "8h": 480,
    "1d": 1440,
    "day": 1440,
    "1440m": 1440,
    "1w": 10080,
    "week": 10080,
    "1mo": 43200,
    "month": 43200,
    "3mo": 129600,
    "1y": 518400,
}

SAXO_PLACEABLE_ORDER_TYPES: dict[str, str] = {
    "MARKET": "Market",
    "LIMIT": "Limit",
    "STOP": "Stop",
    "STOPIFTRADED": "StopIfTraded",
    "STOPIFBID": "StopIfBid",
    "STOPIFOFFERED": "StopIfOffered",
    "STOPLIMIT": "StopLimit",
    "STOP_LIMIT": "StopLimit",
    "STOP_MARKET": "Stop",
    "TRAILINGSTOP": "TrailingStop",
    "TRAILING_STOP": "TrailingStop",
    "TRAILINGSTOPIFTRADED": "TrailingStopIfTraded",
    "TRAILINGSTOPIFBID": "TrailingStopIfBid",
    "TRAILINGSTOPIFOFFERED": "TrailingStopIfOffered",
}

SAXO_DURATION_TYPES: dict[str, str] = {
    "DAY": "DayOrder",
    "DAYORDER": "DayOrder",
    "GTC": "GoodTillCancel",
    "GOODTILLCANCEL": "GoodTillCancel",
    "GTD": "GoodTillDate",
    "GOODTILLDATE": "GoodTillDate",
    "IOC": "ImmediateOrCancel",
    "IMMEDIATEORCANCEL": "ImmediateOrCancel",
    "FOK": "FillOrKill",
    "FILLORKILL": "FillOrKill",
    "ATTHEOPENING": "AtTheOpening",
    "ATTHECLOSE": "AtTheClose",
}

__all__ = [
    "SAXO_DURATION_TYPES",
    "SAXO_MAX_EXTERNAL_REFERENCE_LEN",
    "SAXO_PLACEABLE_ORDER_TYPES",
    "SAXO_VALID_HORIZONS",
    "build_saxo_normalization_spec",
    "build_saxo_order_duration",
    "build_saxo_place_order_body",
    "derive_saxo_external_reference",
    "format_saxo_number",
    "is_fill_after_cursor",
    "natural_fill_id_key",
    "parse_saxo_fills_cursor",
    "parse_saxo_timestamp_utc",
    "resolve_order_amount",
    "resolve_saxo_chart_horizon",
    "resolve_saxo_order_type",
    "to_decimal",
    "validate_saxo_quantity_unit",
    "validate_saxo_quantity_unit_value",
]


def to_decimal(value: Any, default: str | None = "0") -> Decimal:
    """Safely convert JSON int/str/Decimal/float into bounded finite `Decimal`."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ContractError(f"[SAXO] Non-finite Decimal value: {value!r}")
        if abs(int(value.as_tuple().exponent)) > 30:
            raise ContractError(f"[SAXO] Decimal exponent out of bounds: {value!r}")
        return value
    if value is None or isinstance(value, bool):
        if default is None:
            raise ContractError(f"[SAXO] Cannot convert {value!r} to Decimal")
        return Decimal(default)
    text = str(value).strip()
    if text.startswith("- ") or text.startswith("+ "):
        text = text[0] + text[2:].strip()
    if not text:
        if default is None:
            raise ContractError("[SAXO] Empty string cannot be converted to Decimal")
        return Decimal(default)
    if len(text) > 64:
        raise ContractError(
            f"[SAXO] Numeric literal exceeds 64-character maximum (len={len(text)})"
        )
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        if default is None:
            raise ContractError(f"[SAXO] Invalid Decimal literal {value!r}") from exc
        return Decimal(default)
    if not dec.is_finite():
        raise ContractError(f"[SAXO] Non-finite numeric literal {value!r}")
    if abs(int(dec.as_tuple().exponent)) > 30:
        raise ContractError(f"[SAXO] Numeric exponent out of bounds: {value!r}")
    return dec


def format_saxo_number(val: Decimal) -> int | float:
    """Format a validated finite `Decimal` into JSON-native `int` or `float` for Saxo bodies.

    Note: Saxo OpenAPI `/trade/v2/orders` schema requires JSON `Number` (not JSON string) for
    `Uic`, `Amount`, `OrderPrice`, `StopLimitPrice`, `TrailingStopDistanceToMarket`, and
    `TrailingStopStep`. Internal accounting always remains `Decimal`.
    """
    if isinstance(val, bool) or not isinstance(val, Decimal) or not val.is_finite():
        raise ContractError(f"[SAXO] Expected finite Decimal for JSON number, got {val!r}")
    norm = val.normalize()
    if norm == norm.to_integral_value():
        return int(norm)
    return float(val)


_UPPERCASE_MONTH_HORIZONS: dict[str, int] = {
    "1M": 43200,
    "3M": 129600,
}


def resolve_saxo_chart_horizon(timeframe: str | int) -> int:
    """Map timeframe (`'1m'`, `'1h'`, `'1d'`, `'1M'`, `'3M'`, or int minutes) to Saxo Horizon."""
    if isinstance(timeframe, bool):
        raise ContractError("[SAXO] Chart timeframe must not be bool")
    if isinstance(timeframe, int):
        if timeframe in SAXO_VALID_HORIZONS:
            return timeframe
        raise ContractError(
            f"[SAXO] Unsupported Saxo chart Horizon {timeframe}; "
            f"expected one of {sorted(SAXO_VALID_HORIZONS)}"
        )
    raw = str(timeframe or "").strip()
    if not raw:
        raise ContractError("[SAXO] Chart timeframe must not be empty")
    if len(raw) >= 2 and raw.endswith("M") and raw[:-1].isdigit():
        if raw in _UPPERCASE_MONTH_HORIZONS:
            return _UPPERCASE_MONTH_HORIZONS[raw]
        raise ContractError(
            f"[SAXO] Unsupported uppercase month timeframe {timeframe!r}; "
            "supported month horizons are '1M' (43200) and '3M' (129600) "
            "(use lowercase 'm' for minutes)"
        )
    if raw.isdigit() and int(raw) in SAXO_VALID_HORIZONS:
        return int(raw)
    key = raw.lower()
    if key in _TIMEFRAME_TO_HORIZON:
        return _TIMEFRAME_TO_HORIZON[key]
    raise ContractError(
        f"[SAXO] Unsupported Saxo chart timeframe {timeframe!r}; "
        f"supported horizons (minutes): {sorted(SAXO_VALID_HORIZONS)}"
    )


def derive_saxo_external_reference(
    client_order_id: str | None,
    *,
    explicit_reference: str | None = None,
) -> str:
    """Validate Saxo `ExternalReference` (`<= 50` chars; Saxo rejects orders with `> 50` chars)."""
    for raw_in in (explicit_reference, client_order_id):
        if raw_in is not None and any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in str(raw_in)):
            raise ContractError("[SAXO] ExternalReference contains illegal control characters")
    candidate = (
        str(explicit_reference).strip()
        if explicit_reference is not None and str(explicit_reference).strip()
        else str(client_order_id or "").strip()
    )
    if not candidate:
        return ""
    if len(candidate) > SAXO_MAX_EXTERNAL_REFERENCE_LEN:
        raise ContractError(
            f"[SAXO] ExternalReference length {len(candidate)} exceeds Saxo OpenAPI "
            f"50-character maximum: {candidate!r}"
        )
    return candidate


def parse_saxo_timestamp_utc(raw_ts: Any) -> datetime:
    """Parse Saxo ISO-8601 UTC timestamp (`2026-12-10T08:15:30.123456Z`) or epoch seconds/ms."""
    if isinstance(raw_ts, datetime):
        return raw_ts.astimezone(UTC) if raw_ts.tzinfo else raw_ts.replace(tzinfo=UTC)
    if isinstance(raw_ts, int | float) and not isinstance(raw_ts, bool):
        val = float(raw_ts)
        if val > 1e12:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=UTC)
    text = str(raw_ts or "").strip()
    if not text or text.startswith("0001-01-01"):
        return datetime.now(UTC)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # Truncate >6 fractional second digits (e.g. .NET 7-digit ticks `.8459031+00:00`)
    if "." in text:
        head, tail = text.split(".", 1)
        tz_sep = "+" if "+" in tail else ("-" if "-" in tail else "")
        if tz_sep:
            frac, tz_part = tail.split(tz_sep, 1)
            text = f"{head}.{frac[:6]}{tz_sep}{tz_part}"
        else:
            text = f"{head}.{tail[:6]}"
    try:
        parsed = datetime.fromisoformat(text)
        return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    except ValueError:
        return datetime.now(UTC)


def parse_saxo_fills_cursor(cursor: str | None) -> tuple[int, str]:
    """Parse monotonic fills cursor `'<epoch_ms>:<fill_id>'`."""
    if not cursor or not str(cursor).strip():
        return (0, "")
    raw = str(cursor).strip()
    if ":" not in raw:
        raise ContractError(f"[SAXO] Invalid fills cursor {cursor!r}; expected '<ms>:<fill_id>'")
    lhs, rhs = raw.split(":", 1)
    if not lhs.isdigit():
        raise ContractError(f"[SAXO] Invalid fills cursor timestamp in {cursor!r}")
    return (int(lhs), rhs)


def natural_fill_id_key(fill_id: str) -> tuple[tuple[int, int | str], ...]:
    """Return natural numeric/alphanumeric comparison key so `'1000000' > '999999'`."""
    return tuple(
        (0, int(tok)) if tok.isdigit() else (1, tok)
        for tok in re.findall(r"\d+|\D+", str(fill_id))
    )


def is_fill_after_cursor(
    *,
    exec_ms: int,
    fill_id: str,
    cursor_ms: int,
    cursor_fid: str,
) -> bool:
    if exec_ms > cursor_ms:
        return True
    if exec_ms < cursor_ms:
        return False
    if not cursor_fid:
        return bool(fill_id)
    return natural_fill_id_key(fill_id) > natural_fill_id_key(cursor_fid)


def build_saxo_normalization_spec(route: str = "SAXO___STK") -> VenueNormalizationSpec:
    """Declarative `VenueNormalizationSpec` for `SAXO___STK` and `SAXO___FX`."""
    norm_route = str(route or "SAXO___STK").strip().upper()
    market_type = norm_route.split("___", 1)[1] if "___" in norm_route else "STK"
    default_unit = "base" if market_type == "FX" else "shares"
    return VenueNormalizationSpec(
        venue="SAXO",
        market_type=market_type,
        default_quantity_unit=default_unit,
        requires_explicit_close_offset=False,
        supports_client_order_id=True,
    )


def validate_saxo_quantity_unit_value(
    route: str,
    symbol: str,
    quantity_unit: str,
) -> None:
    """Validate `quantity_unit` and asset-domain match against `route` for orders and amends."""
    norm_route = str(route or "SAXO___STK").strip().upper()
    market_type = norm_route.split("___", 1)[1] if "___" in norm_route else "STK"
    parsed_explicit = False
    try:
        asset_type, _uic = parse_saxo_symbol(symbol)
        parsed_explicit = True
    except Exception:
        asset_type = "FxSpot" if market_type == "FX" else "Stock"

    if parsed_explicit and not is_asset_type_allowed_for_route(norm_route, asset_type):
        raise ContractError(
            f"[{norm_route}] Instrument {symbol!r} (AssetType={asset_type!r}) "
            f"does not belong to route {norm_route!r}"
        )

    expected_primary = default_quantity_unit_for_asset_type(asset_type, market_type=market_type)
    allowed: set[str] = {expected_primary, "lots"}
    if expected_primary in {"shares", "contracts"}:
        allowed.add("shares")
        allowed.add("contracts")
    if expected_primary == "base":
        allowed.add("base")
    if quantity_unit not in allowed:
        raise UnsupportedQuantityConversionError(
            f"[{norm_route}] Unsupported quantity_unit={quantity_unit!r} for "
            f"Saxo AssetType={asset_type!r}; allowed: {sorted(allowed)}"
        )


def validate_saxo_quantity_unit(route: str, request: OrderRequest) -> None:
    """Validate `OrderRequest.quantity_unit` against target Saxo `AssetType`."""
    validate_saxo_quantity_unit_value(route, request.symbol, request.quantity_unit)


def resolve_order_amount(request: OrderRequest, spec: InstrumentSpec | None = None) -> Decimal:
    """Resolve `OrderRequest.quantity` into Saxo `Amount` enforcing `min_qty` & `lot_size`."""
    qty = request.quantity
    if qty <= Decimal("0"):
        raise ContractError("[SAXO] Order quantity must be > 0")
    if spec is None:
        return qty
    if request.quantity_unit == "lots" and spec.native_quantity_unit != "lots":
        qty = qty * spec.lot_size
    if qty < spec.min_qty:
        raise ContractError(
            f"[SAXO] Order quantity {qty} is below instrument min_qty {spec.min_qty}"
        )
    if spec.lot_size > Decimal("0") and (qty % spec.lot_size) != Decimal("0"):
        raise ContractError(
            f"[SAXO] Order quantity {qty} is not a multiple of lot_size/increment {spec.lot_size}"
        )
    if spec.max_qty is not None and qty > spec.max_qty:
        raise ContractError(
            f"[SAXO] Order quantity {qty} exceeds instrument max_qty {spec.max_qty}"
        )
    return qty


def resolve_saxo_order_type(
    order_type: OrderType,
    venue_extensions: Mapping[str, Any] | None = None,
    *,
    post_only: bool = False,
) -> str:
    """Map L0 `OrderType` + optional `venue_extensions['saxo_order_type']` to Saxo `OrderType`."""
    if post_only or order_type == OrderType.POST_ONLY:
        raise CapabilityNotSupportedError(
            "[SAXO] Saxo Bank OpenAPI does not support crypto-style post_only maker orders"
        )
    ext = venue_extensions or {}
    explicit = str(ext.get("saxo_order_type") or "").strip()
    if explicit:
        key = explicit.replace("_", "").replace("-", "").upper()
        if key not in SAXO_PLACEABLE_ORDER_TYPES:
            raise ContractError(
                f"[SAXO] Unsupported saxo_order_type={explicit!r}; "
                f"expected one of {sorted(set(SAXO_PLACEABLE_ORDER_TYPES.values()))}"
            )
        return SAXO_PLACEABLE_ORDER_TYPES[key]

    if order_type == OrderType.MARKET:
        return "Market"
    if order_type == OrderType.LIMIT:
        return "Limit"
    if order_type == OrderType.STOP_MARKET:
        return "Stop"
    if order_type == OrderType.STOP_LIMIT:
        return "StopLimit"
    raise CapabilityNotSupportedError(f"[SAXO] Unsupported order_type: {order_type!r}")


def build_saxo_order_duration(
    time_in_force: TimeInForce,
    venue_extensions: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build official Saxo `OrderDuration` object (`DurationType`, `ExpirationDateTime`)."""
    ext = venue_extensions or {}
    raw_dur = str(ext.get("duration_type") or time_in_force.value).strip()
    key = raw_dur.replace("_", "").replace("-", "").upper()
    if key not in SAXO_DURATION_TYPES:
        raise ContractError(f"[SAXO] Unsupported OrderDuration type: {raw_dur!r}")
    dur_type = SAXO_DURATION_TYPES[key]
    result: dict[str, Any] = {"DurationType": dur_type}
    if dur_type == "GoodTillDate":
        exp_dt = str(ext.get("expiration_date_time") or "").strip()
        if not exp_dt:
            raise ContractError(
                "[SAXO] GoodTillDate OrderDuration requires "
                "venue_extensions['expiration_date_time'] (ISO-8601 UTC)"
            )
        result["ExpirationDateTime"] = exp_dt
        result["ExpirationDateContainsTime"] = bool(
            ext.get("expiration_date_contains_time", "T" in exp_dt)
        )
    return result


def _validate_leg_spec_bounds(
    *,
    leg_spec: InstrumentSpec | None,
    amount_dec: Decimal,
    order_price: Decimal | None,
    stop_limit_price: Decimal | None = None,
) -> None:
    if leg_spec is None:
        return
    if amount_dec < leg_spec.min_qty:
        raise ContractError(
            f"[SAXO] Related/OCO leg quantity {amount_dec} is below instrument "
            f"min_qty {leg_spec.min_qty}"
        )
    if leg_spec.lot_size > Decimal("0") and (amount_dec % leg_spec.lot_size) != Decimal("0"):
        raise ContractError(
            f"[SAXO] Related/OCO leg quantity {amount_dec} is not aligned to "
            f"lot_size {leg_spec.lot_size}"
        )
    if leg_spec.max_qty is not None and amount_dec > leg_spec.max_qty:
        raise ContractError(
            f"[SAXO] Related/OCO leg quantity {amount_dec} exceeds instrument "
            f"max_qty {leg_spec.max_qty}"
        )
    if leg_spec.tick_size > Decimal("0"):
        if order_price is not None and (order_price % leg_spec.tick_size) != Decimal("0"):
            raise ContractError(
                f"[SAXO] Related/OCO leg OrderPrice {order_price} is not aligned to "
                f"tick_size {leg_spec.tick_size}"
            )
        if (
            stop_limit_price is not None
            and (stop_limit_price % leg_spec.tick_size) != Decimal("0")
        ):
            raise ContractError(
                f"[SAXO] Related/OCO leg StopLimitPrice {stop_limit_price} is not aligned to "
                f"tick_size {leg_spec.tick_size}"
            )


def _build_leg_dict(
    leg: Mapping[str, Any],
    *,
    default_account_key: str | None,
    default_uic: int,
    default_asset_type: str,
    default_manual_order: bool,
    spec: InstrumentSpec | None = None,
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> dict[str, Any]:
    """Build one Saxo `PlaceRelatedOrOcoOrder` child order dictionary."""
    raw_otype = str(leg.get("order_type") or leg.get("OrderType") or "").strip()
    okey = raw_otype.replace("_", "").replace("-", "").upper()
    if not okey or okey not in SAXO_PLACEABLE_ORDER_TYPES:
        raise ContractError(
            f"[SAXO] Related/OCO order leg requires valid OrderType, got {raw_otype!r}"
        )
    saxo_otype = SAXO_PLACEABLE_ORDER_TYPES[okey]

    raw_side = str(leg.get("side") or leg.get("BuySell") or "").strip().upper()
    if raw_side not in {"BUY", "SELL"}:
        raise ContractError(
            f"[SAXO] Related/OCO order leg requires BuySell ('Buy' or 'Sell'), got {raw_side!r}"
        )
    buy_sell = "Buy" if raw_side == "BUY" else "Sell"

    amount_dec = to_decimal(leg.get("amount", leg.get("Amount", leg.get("quantity"))), None)
    if amount_dec <= Decimal("0"):
        raise ContractError("[SAXO] Related/OCO order leg Amount must be > 0")

    raw_uic = leg.get("uic", leg.get("Uic", default_uic))
    if isinstance(raw_uic, bool):
        raise ContractError("[SAXO] Related/OCO order leg Uic must be a positive integer")
    uic = int(raw_uic)
    if uic <= 0:
        raise ContractError("[SAXO] Related/OCO order leg Uic must be > 0")
    asset_type = normalize_saxo_asset_type(
        str(leg.get("asset_type") or leg.get("AssetType") or default_asset_type)
    )
    leg_spec: InstrumentSpec | None = None
    if spec_resolver is not None:
        leg_spec = spec_resolver(f"{asset_type}:{uic}")
    if (
        leg_spec is None
        and spec is not None
        and uic == default_uic
        and asset_type == default_asset_type
    ):
        leg_spec = spec

    dur_raw = str(
        leg.get("duration_type")
        or (
            leg["OrderDuration"].get("DurationType")
            if isinstance(leg.get("OrderDuration"), Mapping)
            else ""
        )
        or "GoodTillCancel"
    ).strip()
    dur_key = dur_raw.replace("_", "").replace("-", "").upper()
    if dur_key not in SAXO_DURATION_TYPES:
        raise ContractError(f"[SAXO] Unsupported leg DurationType: {dur_raw!r}")

    out: dict[str, Any] = {
        "Uic": uic,
        "AssetType": asset_type,
        "BuySell": buy_sell,
        "Amount": format_saxo_number(amount_dec),
        "OrderType": saxo_otype,
        "ManualOrder": bool(leg.get("manual_order", leg.get("ManualOrder", default_manual_order))),
        "OrderDuration": {"DurationType": SAXO_DURATION_TYPES[dur_key]},
    }
    acct_key = str(
        leg.get("account_key") or leg.get("AccountKey") or default_account_key or ""
    ).strip()
    if acct_key:
        out["AccountKey"] = acct_key

    px_dec: Decimal | None = None
    raw_px = leg.get("order_price", leg.get("OrderPrice", leg.get("price")))
    if raw_px is not None:
        px_dec = to_decimal(raw_px, None)
        if px_dec <= Decimal("0"):
            raise ContractError("[SAXO] Related/OCO order leg OrderPrice must be > 0")
        out["OrderPrice"] = format_saxo_number(px_dec)
    elif saxo_otype != "Market":
        raise ContractError(
            f"[SAXO] Related/OCO leg with OrderType={saxo_otype} requires OrderPrice"
        )

    sl_dec: Decimal | None = None
    if saxo_otype == "StopLimit":
        raw_sl = leg.get("stop_limit_price", leg.get("StopLimitPrice"))
        if raw_sl is None:
            raise ContractError("[SAXO] Related/OCO StopLimit leg requires StopLimitPrice")
        sl_dec = to_decimal(raw_sl, None)
        if sl_dec <= Decimal("0"):
            raise ContractError("[SAXO] StopLimitPrice must be > 0")
        out["StopLimitPrice"] = format_saxo_number(sl_dec)

    _validate_leg_spec_bounds(
        leg_spec=leg_spec,
        amount_dec=amount_dec,
        order_price=px_dec,
        stop_limit_price=sl_dec,
    )

    if saxo_otype.startswith("TrailingStop"):
        raw_dist = leg.get(
            "trailing_stop_distance_to_market",
            leg.get("TrailingStopDistanceToMarket"),
        )
        raw_step = leg.get("trailing_stop_step", leg.get("TrailingStopStep"))
        if raw_dist is None or raw_step is None:
            raise ContractError(
                f"[SAXO] {saxo_otype} leg requires TrailingStopDistanceToMarket "
                "and TrailingStopStep"
            )
        dist_dec = to_decimal(raw_dist, None)
        step_dec = to_decimal(raw_step, None)
        if dist_dec <= Decimal("0") or step_dec <= Decimal("0"):
            raise ContractError("[SAXO] TrailingStop distance and step must be > 0")
        out["TrailingStopDistanceToMarket"] = format_saxo_number(dist_dec)
        out["TrailingStopStep"] = format_saxo_number(step_dec)

    ext_ref = derive_saxo_external_reference(
        None,
        explicit_reference=str(leg.get("external_reference") or leg.get("ExternalReference") or ""),
    )
    if ext_ref:
        out["ExternalReference"] = ext_ref

    return out


def build_saxo_place_order_body(
    request: OrderRequest,
    *,
    uic: int,
    asset_type: str,
    amount: Decimal,
    account_key: str | None = None,
    external_reference: str = "",
    spec: InstrumentSpec | None = None,
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> dict[str, Any]:
    """Construct an official Saxo `POST /trade/v2/orders` JSON payload.

    Supports:
    1. Standard orders (`Market`, `Limit`).
    2. Conditional entry orders (`Stop`, `StopIfTraded`, `StopIfBid`, `StopIfOffered`, `StopLimit`
       with trigger `OrderPrice` + limit `StopLimitPrice`, and `TrailingStop*` with
       `TrailingStopDistanceToMarket` & `TrailingStopStep`).
    3. Entry order with 1–2 attached slave orders (`venue_extensions['related_orders']` ->
       `Orders: [...]`, e.g. Take-Profit `Limit` + Stop-Loss `Stop`/`TrailingStop` bracket).
    4. Standalone OCO dual-entry order (`venue_extensions['oco_orders']` with 2 legs -> root
       `{"Orders": [leg1, leg2]}`).
    5. Attaching a conditional order to an open position (`venue_extensions['position_id']`)
       or existing entry order (`venue_extensions['parent_order_id']`).
    """
    ext = request.venue_extensions
    eff_acct = str(ext.get("account_key") or account_key or "").strip() or None
    manual_order = bool(ext.get("manual_order", False))

    # Case A: Standalone OCO dual-entry order (`Orders` list of 2 entry orders at root)
    oco_raw = ext.get("oco_orders")
    if oco_raw is not None:
        if not isinstance(oco_raw, Sequence) or len(oco_raw) != 2:
            raise ContractError(
                "[SAXO] OCO placement requires venue_extensions['oco_orders'] "
                "with exactly 2 legs"
            )
        legs = [
            _build_leg_dict(
                leg,
                default_account_key=eff_acct,
                default_uic=uic,
                default_asset_type=asset_type,
                default_manual_order=manual_order,
                spec=spec,
                spec_resolver=spec_resolver,
            )
            for leg in oco_raw
            if isinstance(leg, Mapping)
        ]
        if len(legs) != 2:
            raise ContractError("[SAXO] Each entry in oco_orders must be a mapping")
        return {"Orders": legs}

    # Case B: Single / Conditional / Bracket Entry Order
    saxo_otype = resolve_saxo_order_type(
        request.order_type,
        ext,
        post_only=request.post_only,
    )
    buy_sell = "Buy" if request.side == OrderSide.BUY else "Sell"
    duration = build_saxo_order_duration(request.time_in_force, ext)

    body: dict[str, Any] = {
        "Uic": int(uic),
        "AssetType": asset_type,
        "BuySell": buy_sell,
        "Amount": format_saxo_number(amount),
        "OrderType": saxo_otype,
        "ManualOrder": manual_order,
        "OrderDuration": duration,
    }
    if eff_acct:
        body["AccountKey"] = eff_acct
    if external_reference:
        body["ExternalReference"] = external_reference

    if saxo_otype == "Market":
        pass
    elif saxo_otype == "Limit":
        if request.price is None:
            raise ContractError("[SAXO] Limit order requires price")
        body["OrderPrice"] = format_saxo_number(request.price)
    elif saxo_otype == "StopLimit":
        # Official Saxo StopLimit semantics: `OrderPrice` is the stop trigger price,
        # `StopLimitPrice` is the limit execution price once triggered!
        trig_px = request.stop_price or (
            to_decimal(ext.get("trigger_price"), None)
            if ext.get("trigger_price") is not None
            else None
        )
        lim_px = request.price or (
            to_decimal(ext.get("stop_limit_price"), None)
            if ext.get("stop_limit_price") is not None
            else None
        )
        if trig_px is None or lim_px is None:
            raise ContractError(
                "[SAXO] StopLimit order requires stop_price (OrderPrice trigger) and "
                "price (StopLimitPrice)"
            )
        if (
            spec is not None
            and spec.tick_size > Decimal("0")
            and (
                (trig_px % spec.tick_size) != Decimal("0")
                or (lim_px % spec.tick_size) != Decimal("0")
            )
        ):
            raise ContractError(
                f"[SAXO] StopLimit prices ({trig_px}, {lim_px}) must align to "
                f"tick_size {spec.tick_size}"
            )
        body["OrderPrice"] = format_saxo_number(trig_px)
        body["StopLimitPrice"] = format_saxo_number(lim_px)
    elif saxo_otype.startswith("TrailingStop"):
        trig_px = request.stop_price or request.price
        if trig_px is None:
            raise ContractError(
                f"[SAXO] {saxo_otype} requires initial OrderPrice (stop_price/price)"
            )
        raw_dist = ext.get("trailing_stop_distance_to_market")
        raw_step = ext.get("trailing_stop_step")
        if raw_dist is None or raw_step is None:
            raise ContractError(
                f"[SAXO] {saxo_otype} requires trailing_stop_distance_to_market "
                "and trailing_stop_step in venue_extensions"
            )
        dist_dec = to_decimal(raw_dist, None)
        step_dec = to_decimal(raw_step, None)
        if dist_dec <= Decimal("0") or step_dec <= Decimal("0"):
            raise ContractError("[SAXO] TrailingStop distance and step must be > 0")
        body["OrderPrice"] = format_saxo_number(trig_px)
        body["TrailingStopDistanceToMarket"] = format_saxo_number(dist_dec)
        body["TrailingStopStep"] = format_saxo_number(step_dec)
    else:
        # Stop / StopIfTraded / StopIfBid / StopIfOffered
        trig_px = request.stop_price or request.price
        if trig_px is None:
            raise ContractError(f"[SAXO] {saxo_otype} order requires stop_price or price")
        body["OrderPrice"] = format_saxo_number(trig_px)

    if ext.get("position_id"):
        body["PositionId"] = str(ext["position_id"]).strip()
    if ext.get("parent_order_id"):
        body["OrderId"] = str(ext["parent_order_id"]).strip()
    if ext.get("to_open_close"):
        toc = str(ext["to_open_close"]).strip()
        if toc not in {"ToOpen", "ToClose"}:
            raise ContractError("[SAXO] to_open_close must be 'ToOpen' or 'ToClose'")
        body["ToOpenClose"] = toc
    if "is_force_open" in ext:
        body["IsForceOpen"] = bool(ext["is_force_open"])

    related_raw = ext.get("related_orders")
    if related_raw is not None:
        if not isinstance(related_raw, Sequence) or not (1 <= len(related_raw) <= 2):
            raise ContractError(
                "[SAXO] venue_extensions['related_orders'] must contain 1 or 2 slave orders"
            )
        slave_legs = [
            _build_leg_dict(
                leg,
                default_account_key=eff_acct,
                default_uic=uic,
                default_asset_type=asset_type,
                default_manual_order=manual_order,
                spec=spec,
                spec_resolver=spec_resolver,
            )
            for leg in related_raw
            if isinstance(leg, Mapping)
        ]
        if len(slave_legs) != len(related_raw):
            raise ContractError("[SAXO] Each item in related_orders must be a mapping")
        body["Orders"] = slave_legs

    return body
