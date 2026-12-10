"""Single-attempt `DirectWriteProviderPort` for Saxo Bank OpenAPI (`SAXO___STK` & `SAXO___FX`).

Enforces L0 write-safety and official Saxo Bank OpenAPI `/trade/v2/orders` invariants:
1. Atomically consumes `WriteAdmissionGrant.consume(expected_generation=...)` ONCE before wire I/O.
2. Never auto-fills `POST /trade/v2/orders` responses: Saxo returns `{"OrderId": "..."}` (and/or
   `{"Orders": [{"OrderId": "..."}]}` for related conditional / OCO orders) without fill status;
   placement acks project as `OrderLifecycleStatus.SUBMITTED` (`filled_quantity=0`).
3. Supports standalone Market/Limit orders, conditional orders (`Stop`, `StopIfTraded`,
   `StopLimit` with `OrderPrice` + `StopLimitPrice`, `TrailingStop*` with
   `TrailingStopDistanceToMarket` + `TrailingStopStep`), attached slave bracket orders (`Orders`),
   and standalone OCO dual-entry orders (`oco_orders`).
4. Detects HTTP-200 OMS rejections embedded in root `ErrorInfo` or `Orders[*].ErrorInfo`.
5. Maps `AmbiguousWriteError`, post-connect timeouts/5xx, and Saxo `InternalServerError` /
   `ServiceUnavailable` / `GatewayTimeout` to `WriteStatus.EXECUTION_UNKNOWN` without retrying.
"""

from __future__ import annotations

import inspect
import json
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import (
    AmbiguousWriteError,
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionEffect,
    QuantityUnit,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)
from bt_api_base.error import UnifiedRateLimitError
from bt_api_base.exceptions import RequestFailedError

from bt_api_saxo.containers import as_mapping, extract_saxo_order_row
from bt_api_saxo.errors import (
    classify_saxo_error,
    extract_saxo_error_from_exception,
    is_saxo_payload_success,
    redact_saxo_sensitive_data,
)
from bt_api_saxo.feeds.fx import SaxoRequestDataFx
from bt_api_saxo.feeds.request_base import SaxoRequestData
from bt_api_saxo.feeds.stock import SaxoRequestDataStock
from bt_api_saxo.normalization import (
    SAXO_MAX_EXTERNAL_REFERENCE_LEN,
    build_saxo_place_order_body,
    derive_saxo_external_reference,
    parse_saxo_timestamp_utc,
    resolve_order_amount,
    to_decimal,
    validate_saxo_quantity_unit,
)
from bt_api_saxo.symbol_codec import (
    SaxoSymbolCodec,
    default_quantity_unit_for_asset_type,
    normalize_saxo_asset_type,
    parse_saxo_symbol,
)

__all__ = [
    "SAXO_MAX_CLIENT_ORDER_ID_LEN",
    "SAXO_MAX_TRACKED_ORDERS",
    "SaxoDirectWriteProvider",
    "create_saxo_direct_write_provider",
    "create_saxo_fx_direct_write_provider",
    "map_saxo_lifecycle_status",
    "project_saxo_order_snapshot",
]

SAXO_MAX_CLIENT_ORDER_ID_LEN = SAXO_MAX_EXTERNAL_REFERENCE_LEN
SAXO_MAX_TRACKED_ORDERS = 10_000
_ACTIVE_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)
_ALLOWED_RAW_WRITES: frozenset[str] = frozenset(
    {
        "place_order",
        "place_order_payload",
        "make_order",
        "modify_order",
        "cancel_order",
        "cancel_order_by_ids",
        "set_session_capabilities",
    }
)


def _clean_id(raw: object) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    return text if text and text.lower() != "null" else None


def map_saxo_lifecycle_status(
    raw_status: Any,
    *,
    filled_qty: Decimal,
    orig_qty: Decimal,
    is_place_ack: bool = False,
) -> OrderLifecycleStatus:
    """Map Saxo `Status` (`Working`, `Placed`, `Filled`, `Cancelled`, etc.) to L0 lifecycle."""
    text = str(raw_status or "").strip().replace("_", "").replace(" ", "").upper()
    if not text and is_place_ack:
        return OrderLifecycleStatus.SUBMITTED

    if text in {"CANCELLED", "CANCELED"}:
        return OrderLifecycleStatus.CANCELED
    if text in {"FILLED", "FINALFILL", "DONEFORDAY"}:
        return OrderLifecycleStatus.FILLED
    if text in {"PARTIALLYFILLED", "PARTIALFILL"}:
        return OrderLifecycleStatus.PARTIALLY_FILLED
    if text == "REJECTED":
        return OrderLifecycleStatus.REJECTED
    if text == "EXPIRED":
        return OrderLifecycleStatus.EXPIRED
    if text in {"PLACED", "SUBMITTED", "LOCKEDPLACEMENTPENDING"}:
        return OrderLifecycleStatus.SUBMITTED
    if text in {
        "WORKING",
        "PARKED",
        "NOTWORKING",
        "LOCKEDCANCELPENDING",
        "LOCKEDCHANGEPENDING",
        "OPEN",
    }:
        if filled_qty > Decimal("0"):
            if orig_qty > Decimal("0") and filled_qty >= orig_qty:
                return OrderLifecycleStatus.FILLED
            return OrderLifecycleStatus.PARTIALLY_FILLED
        return OrderLifecycleStatus.OPEN
    if text == "UNKNOWN":
        return OrderLifecycleStatus.EXECUTION_UNKNOWN
    return OrderLifecycleStatus.SUBMITTED if is_place_ack else OrderLifecycleStatus.OPEN


def _map_saxo_to_l0_order_type(raw_type: Any, fallback: OrderType | None = None) -> OrderType:
    text = str(raw_type or "").strip().replace("_", "").upper()
    if text == "MARKET":
        return OrderType.MARKET
    if text == "LIMIT":
        return OrderType.LIMIT
    if text == "STOPLIMIT":
        return OrderType.STOP_LIMIT
    if text.startswith(("STOP", "TRAILINGSTOP")):
        return OrderType.STOP_MARKET
    return fallback if fallback is not None else OrderType.LIMIT


def project_saxo_order_snapshot(
    payload: Mapping[str, Any],
    *,
    route: str,
    account_id: str,
    codec: SaxoSymbolCodec,
    symbol_fallback: str,
    fallback_order_id: str | None = None,
    client_order_id: str | None = None,
    strategy_id: str | None = None,
    fallback_side: OrderSide = OrderSide.BUY,
    fallback_order_type: OrderType | None = None,
    fallback_qty: Decimal | None = None,
    fallback_quantity_unit: QuantityUnit | None = None,
    fallback_price: Decimal | None = None,
    fallback_filled_qty: Decimal | None = None,
    fallback_avg_fill_price: Decimal | None = None,
    position_effect: PositionEffect = PositionEffect.AUTO,
    force_status: OrderLifecycleStatus | None = None,
    is_place_ack: bool = False,
    extra_extensions: Mapping[str, Any] | None = None,
) -> OrderSnapshot:
    """Project a Saxo `/trade/v2/orders` or `/port/v1/orders` payload into `OrderSnapshot`."""
    row, related_ids = extract_saxo_order_row(payload, target_order_id=fallback_order_id)
    raw_at = row.get("AssetType")
    raw_uic = row.get("Uic")

    canon_sym: str | None = None
    norm_at: str | None = None
    if raw_at is not None and raw_uic is not None:
        try:
            norm_at = normalize_saxo_asset_type(str(raw_at))
            canon_sym = codec.to_canonical_symbol(f"{norm_at}:{int(raw_uic)}")
        except Exception:
            canon_sym = None
    if canon_sym is None:
        canon_sym = codec.to_canonical_symbol(symbol_fallback)
        norm_at, _ = parse_saxo_symbol(canon_sym)

    oid = _clean_id(row.get("OrderId")) or _clean_id(fallback_order_id) or ""
    ext_ref = _clean_id(row.get("ExternalReference"))
    eff_coid = client_order_id or ext_ref

    side_raw = str(row.get("BuySell") or "").strip().upper()
    if side_raw == "SELL":
        side = OrderSide.SELL
    elif side_raw == "BUY":
        side = OrderSide.BUY
    else:
        side = fallback_side

    raw_otype = (
        row.get("OpenOrderType") if row.get("OpenOrderType") is not None else row.get("OrderType")
    )
    o_type = _map_saxo_to_l0_order_type(raw_otype, fallback_order_type)

    orig_qty = (
        to_decimal(row.get("Amount"), "0")
        if row.get("Amount") not in (None, "")
        else (fallback_qty if fallback_qty is not None else Decimal("0"))
    )
    filled_raw = (
        row.get("FilledAmount")
        if row.get("FilledAmount") is not None
        else row.get("ExecutedAmount")
    )
    filled_qty = (
        to_decimal(filled_raw, "0")
        if filled_raw not in (None, "")
        else (fallback_filled_qty if fallback_filled_qty is not None else Decimal("0"))
    )

    px_raw = row.get("Price") if row.get("Price") is not None else row.get("OrderPrice")
    price: Decimal | None = None
    if px_raw not in (None, ""):
        px_dec = to_decimal(px_raw, "0")
        if px_dec > Decimal("0"):
            price = px_dec
    if price is None and fallback_price is not None and fallback_price > Decimal("0"):
        price = fallback_price

    avg_fill_px: Decimal | None = None
    if row.get("ExecutionPrice") not in (None, ""):
        avg_dec = to_decimal(row.get("ExecutionPrice"), "0")
        if avg_dec > Decimal("0"):
            avg_fill_px = avg_dec
    if (
        avg_fill_px is None
        and fallback_avg_fill_price is not None
        and fallback_avg_fill_price > Decimal("0")
    ):
        avg_fill_px = fallback_avg_fill_price

    status = (
        force_status
        if force_status is not None
        else map_saxo_lifecycle_status(
            row.get("Status"),
            filled_qty=filled_qty,
            orig_qty=orig_qty,
            is_place_ack=is_place_ack,
        )
    )

    q_unit: QuantityUnit = (
        fallback_quantity_unit
        if fallback_quantity_unit is not None
        else default_quantity_unit_for_asset_type(
            norm_at or "Stock",
            market_type=("FX" if route.endswith("___FX") else "STK"),
        )
    )

    ts_raw = row.get("OrderTime") or row.get("ActivityTime")
    updated_at = parse_saxo_timestamp_utc(ts_raw) if ts_raw not in (None, "") else datetime.now(UTC)

    extensions: dict[str, Any] = {"exchange": "SAXO"}
    if norm_at:
        extensions["saxo_asset_type"] = norm_at
    if raw_otype:
        extensions["saxo_order_type"] = str(raw_otype)
    if row.get("OrderRelation"):
        extensions["order_relation"] = str(row["OrderRelation"])
    if row.get("AccountKey"):
        extensions["account_key"] = str(row["AccountKey"])
    if row.get("ClientKey"):
        extensions["client_key"] = str(row["ClientKey"])
    dur = as_mapping(row.get("Duration"), fallback=as_mapping(row.get("OrderDuration")))
    if dur.get("DurationType"):
        extensions["duration_type"] = str(dur["DurationType"])
    if row.get("StopLimitPrice") is not None:
        extensions["stop_limit_price"] = str(to_decimal(row["StopLimitPrice"], "0"))
    if row.get("TrailingStopDistanceToMarket") is not None:
        extensions["trailing_stop_distance_to_market"] = str(
            to_decimal(row["TrailingStopDistanceToMarket"], "0")
        )
    if row.get("TrailingStopStep") is not None:
        extensions["trailing_stop_step"] = str(to_decimal(row["TrailingStopStep"], "0"))
    if related_ids:
        extensions["related_order_ids"] = tuple(related_ids)
    if extra_extensions:
        for k, v in extra_extensions.items():
            extensions[str(k)] = v

    return OrderSnapshot(
        route=route,
        account_id=account_id,
        symbol=canon_sym,
        order_id=oid,
        client_order_id=eff_coid,
        side=side,
        order_type=o_type,
        status=status,
        quantity=orig_qty,
        filled_quantity=filled_qty,
        quantity_unit=q_unit,
        price=price,
        avg_fill_price=avg_fill_px,
        position_effect=position_effect,
        strategy_id=strategy_id,
        updated_at_utc=updated_at,
        venue_extensions=extensions,
    )


class SaxoDirectWriteProvider:
    """Single-attempt Saxo OpenAPI writer implementing L0 `DirectWriteProviderPort`."""

    def __init__(
        self,
        feed: SaxoRequestData | None = None,
        *,
        route: str = "SAXO___STK",
        max_tracked_orders: int = SAXO_MAX_TRACKED_ORDERS,
        spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
    ) -> None:
        self.route = str(route or "SAXO___STK").strip().upper()
        market_type = "FX" if self.route.endswith("___FX") else "STK"
        if feed is not None:
            self._feed = feed
        elif market_type == "FX":
            self._feed = SaxoRequestDataFx(exchange_name=self.route)
        else:
            self._feed = SaxoRequestDataStock(exchange_name=self.route)

        self.execution_ids_trading_day_scoped: bool = False
        self._codec = self._feed._codec
        self._spec_resolver = spec_resolver
        self._lock = threading.RLock()
        self._generation = 1
        self._seq = 0
        self._max_tracked_orders = max(16, int(max_tracked_orders))
        self._order_id_by_coid: OrderedDict[str, str] = OrderedDict()
        self._order_id_by_acct_coid: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._coid_by_order_id: OrderedDict[str, str] = OrderedDict()
        self._strategy_by_order_id: OrderedDict[str, str | None] = OrderedDict()
        self._last_order_by_id: OrderedDict[str, OrderSnapshot] = OrderedDict()

    @property
    def feed(self) -> SaxoRequestData:
        return self._feed

    def current_session_generation(self) -> int:
        with self._lock:
            return self._generation

    def bump_session_generation(self) -> int:
        with self._lock:
            self._generation += 1
            return self._generation

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        with self._lock:
            self._seq += 1
            coid = client_order_id or f"saxo-{self._seq:08d}"
            return NativeOrderIdentity(
                route=self.route,
                account_id=account_id,
                client_order_id=coid,
                execution_ids_trading_day_scoped=False,
            )

    def lookup_venue_order_id(
        self,
        identifier: str,
        *,
        account_id: str | None = None,
    ) -> str | None:
        with self._lock:
            if identifier in self._last_order_by_id:
                return identifier
            if account_id is not None:
                found = self._order_id_by_acct_coid.get((account_id, identifier))
                if found is not None:
                    return found
            return self._order_id_by_coid.get(identifier)

    def lookup_client_order_id(
        self,
        venue_order_id: str,
        *,
        external_reference: str | None = None,
    ) -> str | None:
        with self._lock:
            coid = self._coid_by_order_id.get(str(venue_order_id))
            if coid is not None:
                return coid
            return external_reference

    def lookup_strategy_id(self, venue_order_id: str) -> str | None:
        with self._lock:
            return self._strategy_by_order_id.get(str(venue_order_id))

    def lookup_tracked_order(
        self,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
        account_id: str | None = None,
    ) -> OrderSnapshot | None:
        oid_clean = _clean_id(order_id)
        with self._lock:
            found: OrderSnapshot | None = None
            if oid_clean is not None:
                found = self._last_order_by_id.get(oid_clean)
            elif client_order_id:
                oid = self.lookup_venue_order_id(client_order_id, account_id=account_id)
                if oid is not None:
                    found = self._last_order_by_id.get(oid)
            if found is not None and account_id is not None and found.account_id != account_id:
                return None
            return found

    def _record_tracked_order(
        self,
        *,
        oid_str: str,
        coid_str: str,
        snap: OrderSnapshot,
        strategy_id: str | None,
    ) -> None:
        acct_key = (snap.account_id, coid_str)
        with self._lock:
            self._order_id_by_coid[coid_str] = oid_str
            self._order_id_by_coid.move_to_end(coid_str)
            self._order_id_by_acct_coid[acct_key] = oid_str
            self._order_id_by_acct_coid.move_to_end(acct_key)
            self._coid_by_order_id[oid_str] = coid_str
            self._coid_by_order_id.move_to_end(oid_str)
            self._last_order_by_id[oid_str] = snap
            self._last_order_by_id.move_to_end(oid_str)
            if strategy_id is not None:
                self._strategy_by_order_id[oid_str] = strategy_id
                self._strategy_by_order_id.move_to_end(oid_str)

            while len(self._coid_by_order_id) > self._max_tracked_orders:
                evict_oid = next(
                    (
                        cand
                        for cand in self._coid_by_order_id
                        if (s := self._last_order_by_id.get(cand)) is None
                        or s.status not in _ACTIVE_STATUSES
                    ),
                    None,
                )
                if evict_oid is not None:
                    evicted_oid = evict_oid
                    evicted_coid = self._coid_by_order_id.pop(evicted_oid)
                else:
                    evicted_oid, evicted_coid = self._coid_by_order_id.popitem(last=False)
                evicted_snap = self._last_order_by_id.pop(evicted_oid, None)
                self._strategy_by_order_id.pop(evicted_oid, None)
                if self._order_id_by_coid.get(evicted_coid) == evicted_oid:
                    self._order_id_by_coid.pop(evicted_coid, None)
                if evicted_snap is not None:
                    ev_acct = (evicted_snap.account_id, evicted_coid)
                    if self._order_id_by_acct_coid.get(ev_acct) == evicted_oid:
                        self._order_id_by_acct_coid.pop(ev_acct, None)

    def _redact(self, msg: object) -> str:
        return redact_saxo_sensitive_data(str(msg), self._feed.credential_binding)

    def _reject(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.DEFINITE_REJECT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
        )

    def _unknown(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.EXECUTION_UNKNOWN,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
            execution_unknown=True,
        )

    def _classify_exception(
        self,
        exc: Exception,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> WriteOutcome:
        if isinstance(exc, WriteAdmissionDeniedError):
            raise exc
        if isinstance(exc, AmbiguousWriteError):
            return self._unknown(grant, native_id, "EXECUTION_UNKNOWN", exc)
        if isinstance(exc, UnifiedRateLimitError):
            return self._reject(grant, native_id, "RateLimitExceeded", exc)
        if isinstance(exc, RequestFailedError):
            extracted = extract_saxo_error_from_exception(
                exc, binding=self._feed.credential_binding
            )
            if extracted is not None:
                if extracted.execution_unknown:
                    return self._unknown(grant, native_id, extracted.code, extracted.message)
                return self._reject(grant, native_id, extracted.code, extracted.message)
            sc = getattr(exc, "status_code", None)
            if sc is not None and (int(sc) >= 500 or int(sc) == 408):
                return self._unknown(grant, native_id, f"HTTP_{sc}", exc)
            return self._reject(
                grant,
                native_id,
                f"HTTP_{sc}" if sc else "WRITE_NOT_SENT",
                exc,
            )
        return self._unknown(grant, native_id, type(exc).__name__, exc)

    def _classify_payload(
        self,
        resp: Any,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> tuple[Mapping[str, Any] | None, WriteOutcome | None]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            return None, self._unknown(
                grant,
                native_id,
                "MALFORMED_WRITE_RESPONSE",
                "Non-mapping JSON payload returned by Saxo write endpoint",
            )
        if not is_saxo_payload_success(payload):
            classified = classify_saxo_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.definite_reject:
                return None, self._reject(grant, native_id, classified.code, classified.message)
            return None, self._unknown(
                grant,
                native_id,
                classified.code if classified else "EXECUTION_UNKNOWN",
                classified.message if classified else "Unconfirmed Saxo write response",
            )
        return payload, None

    def _precheck(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> None:
        if grant.route != self.route:
            raise WriteAdmissionDeniedError(
                f"[{self.route}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if not self._feed.is_connected():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Saxo feed is disconnected; cannot execute {operation!r}"
            )
        if not self._feed.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Missing or expired Saxo OAuth Bearer token for {operation!r}"
            )
        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                f"[{self.route}] Saxo OpenAPI provides no account-wide blind cancel_all endpoint"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError(f"[{self.route}] place_order requires OrderRequest")
            return
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError(f"[{self.route}] cancel_order requires CancelOrderRequest")
            return
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError(f"[{self.route}] amend_order requires AmendOrderRequest")
            return
        if operation.startswith("raw:"):
            raw_method = operation[4:].strip()
            if raw_method not in _ALLOWED_RAW_WRITES:
                raise CapabilityNotSupportedError(
                    f"[{self.route}] Unsupported Saxo raw write method {raw_method!r}"
                )
            return
        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported Saxo write operation {operation!r}"
        )

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._precheck(grant, operation, request)
        native_id = grant.consume(expected_generation=self.current_session_generation())

        if operation == "place_order" and isinstance(request, OrderRequest):
            return self._send_place_order(grant, native_id, request)
        if operation == "cancel_order" and isinstance(request, CancelOrderRequest):
            return self._send_cancel_order(grant, native_id, request)
        if operation == "amend_order" and isinstance(request, AmendOrderRequest):
            return self._send_amend_order(grant, native_id, request)
        if operation.startswith("raw:"):
            return self._send_raw_write(grant, native_id, operation[4:].strip(), request)

        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported Saxo write operation {operation!r}"
        )

    @staticmethod
    def _validate_price_against_spec(
        price: Decimal | None,
        stop_price: Decimal | None,
        spec: InstrumentSpec | None,
    ) -> tuple[str, str] | None:
        if spec is None or spec.tick_size <= Decimal("0"):
            return None
        if price is not None and (price % spec.tick_size) != Decimal("0"):
            return (
                "PriceNotInTickSizeIncrements",
                f"Order price {price} is not aligned to tick_size {spec.tick_size}",
            )
        if stop_price is not None and (stop_price % spec.tick_size) != Decimal("0"):
            return (
                "PriceNotInTickSizeIncrements",
                f"Stop/trigger price {stop_price} is not aligned to tick_size {spec.tick_size}",
            )
        return None

    def _send_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return self._reject(
                grant,
                native_id,
                "UNSUPPORTED_ORDER_TYPE",
                f"[{self.route}] Saxo OpenAPI does not support post_only orders",
            )

        try:
            validate_saxo_quantity_unit(self.route, request)
            saxo_at, uic, canon_sym = self._feed.resolve_symbol(request.symbol)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return self._reject(grant, native_id, "IllegalInstrumentId", exc)

        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        ext = request.venue_extensions

        try:
            amount_dec = resolve_order_amount(request, spec)
            coid = request.client_order_id or native_id.client_order_id
            explicit_ref = (
                str(ext.get("external_reference")).strip()
                if ext.get("external_reference") is not None
                else None
            )
            ext_ref = derive_saxo_external_reference(coid, explicit_reference=explicit_ref)
        except ContractError as exc:
            code = (
                "ExternalReferenceTooLong"
                if "ExternalReference" in str(exc) or "50-character" in str(exc)
                else "AmountBelowMinimumLotSize"
            )
            return self._reject(grant, native_id, code, exc)

        px_err = self._validate_price_against_spec(request.price, request.stop_price, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        eff_ak = str(ext.get("account_key") or self._feed.account_key).strip()
        if not eff_ak:
            eff_ak, _ck = self._feed.ensure_account_and_client_keys()

        try:
            order_body = build_saxo_place_order_body(
                request,
                uic=uic,
                asset_type=saxo_at,
                amount=amount_dec,
                account_key=eff_ak or None,
                external_reference=ext_ref,
            )
        except (CapabilityNotSupportedError, ContractError) as exc:
            return self._reject(grant, native_id, "InvalidRequest", exc)

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.place_order_payload(
                    order_body,
                    client_order_id=ext_ref or coid,
                    symbol_name=canon_sym,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "InvalidRequest", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        row, related_ids = extract_saxo_order_row(payload)
        oid = _clean_id(row.get("OrderId"))
        if oid is None and related_ids:
            oid = related_ids[0]
        if oid is None:
            return self._unknown(
                grant,
                native_id,
                "MISSING_ORDER_ID",
                "Saxo POST /trade/v2/orders response omitted OrderId",
            )

        extra_ext: dict[str, Any] = {}
        if order_body.get("OrderType"):
            extra_ext["saxo_order_type"] = str(order_body["OrderType"])
        if order_body.get("StopLimitPrice") is not None:
            extra_ext["stop_limit_price"] = str(order_body["StopLimitPrice"])
        if order_body.get("TrailingStopDistanceToMarket") is not None:
            extra_ext["trailing_stop_distance_to_market"] = str(
                order_body["TrailingStopDistanceToMarket"]
            )
        if order_body.get("TrailingStopStep") is not None:
            extra_ext["trailing_stop_step"] = str(order_body["TrailingStopStep"])
        if "oco_orders" in ext:
            extra_ext["order_relation"] = "Oco"
        elif "related_orders" in ext:
            extra_ext["order_relation"] = "IfDoneMaster"

        snap = project_saxo_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=oid,
            client_order_id=coid,
            strategy_id=request.strategy_id,
            fallback_side=request.side,
            fallback_order_type=request.order_type,
            fallback_qty=amount_dec,
            fallback_quantity_unit=request.quantity_unit,
            fallback_price=request.price or request.stop_price,
            fallback_filled_qty=Decimal("0"),
            position_effect=request.position_effect,
            force_status=OrderLifecycleStatus.SUBMITTED,
            is_place_ack=True,
            extra_extensions=extra_ext,
        )
        self._record_tracked_order(
            oid_str=oid,
            coid_str=coid,
            snap=snap,
            strategy_id=request.strategy_id,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        raw_oid = _clean_id(request.order_id)
        target_oid = (
            self.lookup_venue_order_id(raw_oid, account_id=native_id.account_id) or raw_oid
            if raw_oid
            else (
                self.lookup_venue_order_id(request.client_order_id, account_id=native_id.account_id)
                if request.client_order_id
                else None
            )
        )
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "OrderNotFound",
                "Saxo PATCH /trade/v2/orders requires OrderId (or tracked client_order_id)",
            )

        try:
            saxo_at, _uic, canon_sym = self._feed.resolve_symbol(request.symbol)
        except ContractError as exc:
            return self._reject(grant, native_id, "IllegalInstrumentId", exc)

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        ext = request.venue_extensions

        eff_price = (
            request.new_price
            if request.new_price is not None
            else (prior.price if prior is not None else None)
        )
        eff_qty = (
            request.new_quantity
            if request.new_quantity is not None
            else (prior.quantity if prior is not None else None)
        )
        if eff_qty is not None:
            if eff_qty <= Decimal("0"):
                return self._reject(grant, native_id, "InvalidOrderSize", "Amended quantity <= 0")
            if (
                spec is not None
                and spec.lot_size > Decimal("0")
                and (eff_qty % spec.lot_size) != Decimal("0")
            ):
                return self._reject(
                    grant,
                    native_id,
                    "AmountBelowMinimumLotSize",
                    f"Amended quantity {eff_qty} is not aligned to lot_size {spec.lot_size}",
                )

        px_err = self._validate_price_against_spec(eff_price, None, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        saxo_otype = str(
            ext.get("saxo_order_type")
            or (prior.venue_extensions.get("saxo_order_type") if prior is not None else "")
            or (
                "StopLimit"
                if (prior and prior.order_type == OrderType.STOP_LIMIT)
                else ("Stop" if (prior and prior.order_type == OrderType.STOP_MARKET) else "Limit")
            )
        )
        dur_type = str(
            ext.get("duration_type")
            or (prior.venue_extensions.get("duration_type") if prior is not None else "")
            or TimeInForce.GTC.value
        )

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.modify_order(
                    target_oid,
                    asset_type=saxo_at,
                    order_type=saxo_otype,
                    amount=eff_qty,
                    price=eff_price,
                    stop_limit_price=ext.get("stop_limit_price"),
                    trailing_stop_distance=ext.get("trailing_stop_distance_to_market"),
                    trailing_stop_step=ext.get("trailing_stop_step"),
                    duration_type=dur_type,
                    expiration_date_time=(
                        str(ext["expiration_date_time"])
                        if ext.get("expiration_date_time")
                        else None
                    ),
                    account_key=(str(ext["account_key"]) if ext.get("account_key") else None),
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "InvalidRequest", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid)
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid)
        )
        q_unit: QuantityUnit = (
            request.quantity_unit
            if request.quantity_unit is not None
            else (
                prior.quantity_unit
                if prior is not None
                else default_quantity_unit_for_asset_type(saxo_at)
            )
        )
        snap = project_saxo_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=eff_qty if eff_qty is not None else Decimal("0"),
            fallback_quantity_unit=q_unit,
            fallback_price=eff_price,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=prior.status if prior is not None else OrderLifecycleStatus.OPEN,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            coid_str=coid_out or native_id.client_order_id,
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        raw_oid = _clean_id(request.order_id)
        target_oid = (
            self.lookup_venue_order_id(raw_oid, account_id=native_id.account_id) or raw_oid
            if raw_oid
            else (
                self.lookup_venue_order_id(request.client_order_id, account_id=native_id.account_id)
                if request.client_order_id
                else None
            )
        )
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "OrderNotFound",
                "Saxo DELETE /trade/v2/orders/{OrderId} requires OrderId "
                "or tracked client_order_id",
            )

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is not None and request.symbol and request.symbol.strip():
            try:
                _at, _uic, cancel_canon = self._feed.resolve_symbol(request.symbol)
            except ContractError as exc:
                return self._reject(grant, native_id, "IllegalInstrumentId", exc)
            if cancel_canon != prior.symbol:
                return self._reject(
                    grant,
                    native_id,
                    "ORDER_SYMBOL_MISMATCH",
                    f"Cancel symbol {cancel_canon!r} != tracked order symbol {prior.symbol!r}",
                )

        ext = request.venue_extensions
        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.cancel_order_by_ids(
                    target_oid,
                    account_key=str(ext["account_key"]) if ext.get("account_key") else None,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "InvalidRequest", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid)
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid)
        )
        default_fb = "FxSpot:21" if self.route.endswith("___FX") else "Stock:211"
        sym_fb = prior.symbol if prior is not None else (request.symbol or default_fb)
        snap = project_saxo_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=sym_fb,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=prior.quantity if prior is not None else Decimal("0"),
            fallback_quantity_unit=prior.quantity_unit if prior is not None else None,
            fallback_price=prior.price if prior is not None else None,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=OrderLifecycleStatus.CANCELED,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            coid_str=coid_out or native_id.client_order_id,
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_raw_write(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        raw_method: str,
        request: object,
    ) -> WriteOutcome:
        target_fn = getattr(self._feed, raw_method, None)
        if not callable(target_fn):
            raise CapabilityNotSupportedError(
                f"[{self.route}] Raw write method {raw_method!r} is not available"
            )
        call_args: tuple[Any, ...] = ()
        call_kwargs: dict[str, Any] = {}
        if isinstance(request, tuple) and len(request) == 3:
            _name, raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 3-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, tuple) and len(request) == 2:
            raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 2-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, Mapping):
            call_kwargs = {str(k): v for k, v in request.items()}
        elif request is not None:
            return self._reject(
                grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Unsupported raw request type"
            )

        try:
            inspect.signature(target_fn).bind(*call_args, **call_kwargs)
        except TypeError as sig_exc:
            return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", sig_exc)

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = target_fn(*call_args, **call_kwargs)
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (json.JSONDecodeError, UnicodeError) as dec_exc:
                if wire_state.entered:
                    return self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", dec_exc)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", dec_exc)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=None,
        )


def create_saxo_direct_write_provider(
    feed: SaxoRequestData | None = None,
    *,
    route: str = "SAXO___STK",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> SaxoDirectWriteProvider:
    """Factory bound to `RouteDescriptor.direct_write_provider_ref` for `SAXO___STK`."""
    return SaxoDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)


def create_saxo_fx_direct_write_provider(
    feed: SaxoRequestData | None = None,
    *,
    route: str = "SAXO___FX",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> SaxoDirectWriteProvider:
    """Factory bound to `RouteDescriptor.direct_write_provider_ref` for `SAXO___FX`."""
    return SaxoDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)
