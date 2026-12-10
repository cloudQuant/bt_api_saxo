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
    validate_saxo_quantity_unit_value,
)
from bt_api_saxo.symbol_codec import (
    SaxoSymbolCodec,
    default_quantity_unit_for_asset_type,
    ensure_symbol_matches_route,
    is_asset_type_allowed_for_route,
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
_TERMINAL_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.FILLED,
        OrderLifecycleStatus.CANCELED,
        OrderLifecycleStatus.REJECTED,
        OrderLifecycleStatus.EXPIRED,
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
    if dur.get("ExpirationDateTime"):
        extensions["expiration_date_time"] = str(dur["ExpirationDateTime"])
    if px_raw not in (None, ""):
        extensions["saxo_order_price"] = str(to_decimal(px_raw, "0"))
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
        self._aliases_by_order_id: dict[str, set[tuple[str, str]]] = {}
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
                for al_acct, al_coid in self._aliases_by_order_id.pop(evicted_oid, set()):
                    if self._order_id_by_coid.get(al_coid) == evicted_oid:
                        self._order_id_by_coid.pop(al_coid, None)
                    if self._order_id_by_acct_coid.get((al_acct, al_coid)) == evicted_oid:
                        self._order_id_by_acct_coid.pop((al_acct, al_coid), None)

    def _record_coid_alias(
        self,
        *,
        oid_str: str,
        coid_str: str,
        account_id: str,
    ) -> None:
        clean_alias = _clean_id(coid_str)
        if not clean_alias:
            return
        with self._lock:
            self._order_id_by_coid[clean_alias] = oid_str
            self._order_id_by_coid.move_to_end(clean_alias)
            acct_key = (account_id, clean_alias)
            self._order_id_by_acct_coid[acct_key] = oid_str
            self._order_id_by_acct_coid.move_to_end(acct_key)
            self._aliases_by_order_id.setdefault(oid_str, set()).add(acct_key)

    @staticmethod
    def _extract_body_order_extensions(
        body_row: Mapping[str, Any],
        *,
        order_relation: str | None = None,
    ) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if body_row.get("OrderType"):
            out["saxo_order_type"] = str(body_row["OrderType"])
        if body_row.get("OrderPrice") is not None:
            out["saxo_order_price"] = str(to_decimal(body_row["OrderPrice"], "0"))
        if body_row.get("StopLimitPrice") is not None:
            out["stop_limit_price"] = str(to_decimal(body_row["StopLimitPrice"], "0"))
        if body_row.get("TrailingStopDistanceToMarket") is not None:
            out["trailing_stop_distance_to_market"] = str(
                to_decimal(body_row["TrailingStopDistanceToMarket"], "0")
            )
        if body_row.get("TrailingStopStep") is not None:
            out["trailing_stop_step"] = str(to_decimal(body_row["TrailingStopStep"], "0"))
        if body_row.get("AccountKey"):
            out["account_key"] = str(body_row["AccountKey"])
        dur_map = as_mapping(body_row.get("OrderDuration"))
        if dur_map.get("DurationType"):
            out["duration_type"] = str(dur_map["DurationType"])
        if dur_map.get("ExpirationDateTime"):
            out["expiration_date_time"] = str(dur_map["ExpirationDateTime"])
        if order_relation:
            out["order_relation"] = order_relation
        return out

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
            ensure_symbol_matches_route(self.route, canon_sym)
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

        for cand_coid in (coid, ext_ref):
            if cand_coid:
                dup_ord = self.lookup_tracked_order(
                    client_order_id=cand_coid,
                    account_id=native_id.account_id,
                )
                if dup_ord is not None and dup_ord.status in _ACTIVE_STATUSES:
                    return self._reject(
                        grant,
                        native_id,
                        "DuplicateClientOrderId",
                        f"Active order {dup_ord.order_id!r} already uses "
                        f"client_order_id={cand_coid!r}",
                    )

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
                spec=spec,
                spec_resolver=self._spec_resolver,
            )
            if isinstance(order_body.get("Orders"), list):
                for leg_item in order_body["Orders"]:
                    if isinstance(leg_item, Mapping) and leg_item.get("AssetType") is not None:
                        leg_at = normalize_saxo_asset_type(str(leg_item["AssetType"]))
                        if not is_asset_type_allowed_for_route(self.route, leg_at):
                            return self._reject(
                                grant,
                                native_id,
                                "IllegalInstrumentId",
                                f"[{self.route}] Leg AssetType {leg_at!r} is not permitted "
                                f"on route {self.route!r}",
                            )
        except (CapabilityNotSupportedError, ContractError) as exc:
            err_txt = str(exc)
            if "tick_size" in err_txt:
                err_code = "PriceNotInTickSizeIncrements"
            elif "max_qty" in err_txt:
                err_code = "AmountExceedsMaximumOrderSize"
            elif "min_qty" in err_txt or "lot_size" in err_txt:
                err_code = "AmountBelowMinimumLotSize"
            else:
                err_code = "InvalidRequest"
            return self._reject(grant, native_id, err_code, exc)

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

        eff_unit_out: QuantityUnit = (
            spec.native_quantity_unit
            if (
                spec is not None
                and request.quantity_unit == "lots"
                and spec.native_quantity_unit != "lots"
            )
            else request.quantity_unit
        )

        is_standalone_oco = "Uic" not in order_body and isinstance(order_body.get("Orders"), list)
        rel_kind = (
            "Oco"
            if is_standalone_oco
            else ("IfDoneMaster" if "related_orders" in ext else None)
        )
        body_legs = (
            [lg for lg in order_body["Orders"] if isinstance(lg, Mapping)]
            if isinstance(order_body.get("Orders"), list)
            else []
        )
        resp_legs = (
            [lg for lg in payload["Orders"] if isinstance(lg, Mapping)]
            if isinstance(payload.get("Orders"), list)
            else []
        )

        primary_body: Mapping[str, Any] = (
            body_legs[0] if (is_standalone_oco and body_legs) else order_body
        )
        extra_ext = self._extract_body_order_extensions(primary_body, order_relation=rel_kind)

        primary_side: OrderSide = request.side
        primary_otype: OrderType = request.order_type
        primary_qty = amount_dec
        primary_px = request.price or request.stop_price
        if is_standalone_oco and body_legs:
            leg0 = body_legs[0]
            primary_side = (
                OrderSide.SELL
                if str(leg0.get("BuySell") or "").strip().upper() == "SELL"
                else OrderSide.BUY
            )
            primary_otype = _map_saxo_to_l0_order_type(leg0.get("OrderType"), request.order_type)
            if leg0.get("Amount") is not None:
                primary_qty = to_decimal(leg0["Amount"], "0")
            if leg0.get("StopLimitPrice") is not None:
                primary_px = to_decimal(leg0["StopLimitPrice"], "0")
            elif leg0.get("OrderPrice") is not None:
                primary_px = to_decimal(leg0["OrderPrice"], "0")

        snap = project_saxo_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=oid,
            client_order_id=coid,
            strategy_id=request.strategy_id,
            fallback_side=primary_side,
            fallback_order_type=primary_otype,
            fallback_qty=primary_qty,
            fallback_quantity_unit=eff_unit_out,
            fallback_price=primary_px,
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
        if is_standalone_oco and body_legs:
            leg0_ref = _clean_id(body_legs[0].get("ExternalReference"))
            if leg0_ref and leg0_ref != coid:
                self._record_coid_alias(
                    oid_str=oid,
                    coid_str=leg0_ref,
                    account_id=native_id.account_id,
                )

        # Index secondary OCO legs (idx >= 1) and attached bracket slave legs (`IfDoneSlave`)
        start_idx = 1 if is_standalone_oco else 0
        child_rel = "Oco" if is_standalone_oco else "IfDoneSlave"
        all_rel_ids = tuple(dict.fromkeys([oid, *related_ids]))
        for idx in range(start_idx, min(len(body_legs), len(resp_legs))):
            leg_body = body_legs[idx]
            leg_resp = resp_legs[idx]
            leg_oid = _clean_id(leg_resp.get("OrderId"))
            if not leg_oid or leg_oid == oid:
                continue
            leg_ext_ref = _clean_id(leg_body.get("ExternalReference"))
            leg_coid = leg_ext_ref or f"{coid}:leg{idx + 1}"
            leg_side = (
                OrderSide.SELL
                if str(leg_body.get("BuySell") or "").strip().upper() == "SELL"
                else OrderSide.BUY
            )
            leg_otype = _map_saxo_to_l0_order_type(leg_body.get("OrderType"), OrderType.LIMIT)
            leg_qty = to_decimal(leg_body.get("Amount"), "0")
            leg_px: Decimal | None = None
            if leg_body.get("StopLimitPrice") is not None:
                leg_px = to_decimal(leg_body["StopLimitPrice"], "0")
            elif leg_body.get("OrderPrice") is not None:
                leg_px = to_decimal(leg_body["OrderPrice"], "0")
            leg_sym = canon_sym
            if leg_body.get("AssetType") is not None and leg_body.get("Uic") is not None:
                try:
                    l_at = normalize_saxo_asset_type(str(leg_body["AssetType"]))
                    leg_sym = self._codec.to_canonical_symbol(f"{l_at}:{int(leg_body['Uic'])}")
                except Exception:
                    leg_sym = canon_sym
            leg_extra = self._extract_body_order_extensions(leg_body, order_relation=child_rel)
            if all_rel_ids:
                leg_extra["related_order_ids"] = all_rel_ids
            leg_snap = project_saxo_order_snapshot(
                leg_resp,
                route=self.route,
                account_id=native_id.account_id,
                codec=self._codec,
                symbol_fallback=leg_sym,
                fallback_order_id=leg_oid,
                client_order_id=leg_coid,
                strategy_id=request.strategy_id,
                fallback_side=leg_side,
                fallback_order_type=leg_otype,
                fallback_qty=leg_qty,
                fallback_quantity_unit=eff_unit_out,
                fallback_price=leg_px,
                fallback_filled_qty=Decimal("0"),
                position_effect=request.position_effect,
                force_status=OrderLifecycleStatus.SUBMITTED,
                is_place_ack=True,
                extra_extensions=leg_extra,
            )
            self._record_tracked_order(
                oid_str=leg_oid,
                coid_str=leg_coid,
                snap=leg_snap,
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
            ensure_symbol_matches_route(self.route, canon_sym)
            if request.quantity_unit is not None:
                validate_saxo_quantity_unit_value(self.route, canon_sym, request.quantity_unit)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return self._reject(grant, native_id, "IllegalInstrumentId", exc)

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is not None and prior.status in _TERMINAL_STATUSES:
            term_code = (
                "OrderAlreadyFilled"
                if prior.status == OrderLifecycleStatus.FILLED
                else "OrderAlreadyCancelled"
            )
            return self._reject(
                grant,
                native_id,
                term_code,
                f"Order {target_oid!r} is already in terminal status {prior.status.value!r}",
            )
        prior_ext: Mapping[str, Any] = prior.venue_extensions if prior is not None else {}
        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        ext = request.venue_extensions
        market_type = "FX" if self.route.endswith("___FX") else "STK"
        default_unit = default_quantity_unit_for_asset_type(saxo_at, market_type=market_type)

        q_unit: QuantityUnit
        eff_qty: Decimal | None
        if request.new_quantity is not None:
            raw_qty = request.new_quantity
            if raw_qty <= Decimal("0"):
                return self._reject(grant, native_id, "InvalidOrderSize", "Amended quantity <= 0")
            in_unit: QuantityUnit = (
                request.quantity_unit
                if request.quantity_unit is not None
                else (prior.quantity_unit if prior is not None else default_unit)
            )
            if (
                in_unit == "lots"
                and spec is not None
                and spec.native_quantity_unit != "lots"
            ):
                eff_qty = raw_qty * spec.lot_size
                q_unit = spec.native_quantity_unit
            else:
                eff_qty = raw_qty
                q_unit = in_unit
        else:
            eff_qty = prior.quantity if prior is not None else None
            q_unit = (
                request.quantity_unit
                if request.quantity_unit is not None
                else (prior.quantity_unit if prior is not None else default_unit)
            )

        if eff_qty is not None:
            if eff_qty <= Decimal("0"):
                return self._reject(grant, native_id, "InvalidOrderSize", "Amended quantity <= 0")
            if spec is not None:
                if eff_qty < spec.min_qty:
                    return self._reject(
                        grant,
                        native_id,
                        "AmountBelowMinimumLotSize",
                        f"Amended quantity {eff_qty} is below min_qty {spec.min_qty}",
                    )
                if spec.lot_size > Decimal("0") and (eff_qty % spec.lot_size) != Decimal("0"):
                    return self._reject(
                        grant,
                        native_id,
                        "AmountBelowMinimumLotSize",
                        f"Amended quantity {eff_qty} is not aligned to lot_size {spec.lot_size}",
                    )
                if spec.max_qty is not None and eff_qty > spec.max_qty:
                    return self._reject(
                        grant,
                        native_id,
                        "AmountExceedsMaximumOrderSize",
                        f"Amended quantity {eff_qty} exceeds max_qty {spec.max_qty}",
                    )

        saxo_otype = str(
            ext.get("saxo_order_type")
            or prior_ext.get("saxo_order_type")
            or (
                "StopLimit"
                if (prior and prior.order_type == OrderType.STOP_LIMIT)
                else ("Stop" if (prior and prior.order_type == OrderType.STOP_MARKET) else "Limit")
            )
        )
        dur_type = str(
            ext.get("duration_type")
            or prior_ext.get("duration_type")
            or TimeInForce.GTC.value
        )
        eff_exp_dt = (
            str(ext["expiration_date_time"])
            if ext.get("expiration_date_time")
            else (
                str(prior_ext["expiration_date_time"])
                if prior_ext.get("expiration_date_time")
                else None
            )
        )
        eff_acct_key = (
            str(ext["account_key"])
            if ext.get("account_key")
            else (str(prior_ext["account_key"]) if prior_ext.get("account_key") else None)
        )
        eff_trail_dist = (
            ext["trailing_stop_distance_to_market"]
            if ext.get("trailing_stop_distance_to_market") is not None
            else prior_ext.get("trailing_stop_distance_to_market")
        )
        eff_trail_step = (
            ext["trailing_stop_step"]
            if ext.get("trailing_stop_step") is not None
            else prior_ext.get("trailing_stop_step")
        )

        is_stop_limit = saxo_otype.replace("_", "").replace("-", "").upper() == "STOPLIMIT"
        eff_wire_price: Decimal | None
        eff_stop_limit_px: Decimal | None = None
        eff_snap_price: Decimal | None
        try:
            if is_stop_limit:
                prior_wire_px = (
                    to_decimal(prior_ext["saxo_order_price"], None)
                    if prior_ext.get("saxo_order_price") is not None
                    else None
                )
                prior_sl_px = (
                    to_decimal(prior_ext["stop_limit_price"], None)
                    if prior_ext.get("stop_limit_price") is not None
                    else (prior.price if prior is not None else None)
                )
                if ext.get("trigger_price") is not None:
                    eff_wire_price = to_decimal(ext["trigger_price"], None)
                    eff_stop_limit_px = (
                        to_decimal(ext["stop_limit_price"], None)
                        if ext.get("stop_limit_price") is not None
                        else (request.new_price if request.new_price is not None else prior_sl_px)
                    )
                elif ext.get("stop_limit_price") is not None:
                    eff_stop_limit_px = to_decimal(ext["stop_limit_price"], None)
                    eff_wire_price = (
                        request.new_price
                        if request.new_price is not None
                        else (prior_wire_px if prior_wire_px is not None else prior_sl_px)
                    )
                elif prior_wire_px is not None and prior_sl_px is not None:
                    eff_wire_price = prior_wire_px
                    eff_stop_limit_px = (
                        request.new_price if request.new_price is not None else prior_sl_px
                    )
                else:
                    eff_wire_price = (
                        request.new_price
                        if request.new_price is not None
                        else (prior.price if prior is not None else None)
                    )
                    eff_stop_limit_px = prior_sl_px
                eff_snap_price = eff_stop_limit_px or eff_wire_price
            else:
                eff_wire_price = (
                    request.new_price
                    if request.new_price is not None
                    else (
                        to_decimal(prior_ext["saxo_order_price"], None)
                        if prior_ext.get("saxo_order_price") is not None
                        else (prior.price if prior is not None else None)
                    )
                )
                eff_snap_price = eff_wire_price
        except ContractError as exc:
            return self._reject(grant, native_id, "InvalidRequest", exc)

        norm_otype_upper = saxo_otype.replace("_", "").replace("-", "").upper()
        if norm_otype_upper != "MARKET" and eff_wire_price is None:
            return self._reject(
                grant,
                native_id,
                "InvalidOrderPrice",
                f"Amending untracked {saxo_otype} order requires explicit new_price",
            )
        if is_stop_limit and eff_stop_limit_px is None:
            return self._reject(
                grant,
                native_id,
                "InvalidOrderPrice",
                "Amending untracked StopLimit order requires stop_limit_price",
            )

        px_err = self._validate_price_against_spec(eff_wire_price, eff_stop_limit_px, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.modify_order(
                    target_oid,
                    asset_type=saxo_at,
                    order_type=saxo_otype,
                    amount=eff_qty,
                    price=eff_wire_price,
                    stop_limit_price=eff_stop_limit_px,
                    trailing_stop_distance=eff_trail_dist,
                    trailing_stop_step=eff_trail_step,
                    duration_type=dur_type,
                    expiration_date_time=eff_exp_dt,
                    account_key=eff_acct_key,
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
        amend_extra_ext: dict[str, Any] = {
            k: v
            for k, v in prior_ext.items()
            if k
            in {
                "order_relation",
                "related_order_ids",
            }
        }
        amend_extra_ext["saxo_order_type"] = saxo_otype
        amend_extra_ext["duration_type"] = dur_type
        if eff_exp_dt:
            amend_extra_ext["expiration_date_time"] = eff_exp_dt
        if eff_acct_key:
            amend_extra_ext["account_key"] = eff_acct_key
        if eff_wire_price is not None:
            amend_extra_ext["saxo_order_price"] = str(eff_wire_price)
        if eff_stop_limit_px is not None:
            amend_extra_ext["stop_limit_price"] = str(eff_stop_limit_px)
        if eff_trail_dist is not None:
            amend_extra_ext["trailing_stop_distance_to_market"] = str(
                to_decimal(eff_trail_dist, "0")
            )
        if eff_trail_step is not None:
            amend_extra_ext["trailing_stop_step"] = str(to_decimal(eff_trail_step, "0"))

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
            fallback_price=eff_snap_price,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=prior.status if prior is not None else OrderLifecycleStatus.OPEN,
            extra_extensions=amend_extra_ext,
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
        if prior is not None and prior.status in _TERMINAL_STATUSES:
            term_code = (
                "OrderAlreadyFilled"
                if prior.status == OrderLifecycleStatus.FILLED
                else "OrderAlreadyCancelled"
            )
            return self._reject(
                grant,
                native_id,
                term_code,
                f"Order {target_oid!r} is already in terminal status {prior.status.value!r}",
            )
        cancel_canon: str | None = None
        if request.symbol and request.symbol.strip():
            try:
                _at, _uic, cancel_canon = self._feed.resolve_symbol(request.symbol)
                ensure_symbol_matches_route(self.route, cancel_canon)
            except ContractError as exc:
                return self._reject(grant, native_id, "IllegalInstrumentId", exc)
            if prior is not None and cancel_canon != prior.symbol:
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
        sym_fb = prior.symbol if prior is not None else (cancel_canon or default_fb)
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
