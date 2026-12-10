"""Isolated local paper execution ledger (`simulated=True`, strictly forbidden on `live`).

Used ONLY when `environment == 'simulation'` and `execution_backend == 'local_paper'` (offline
dry-runs without a Saxo SIM 24-hour/OAuth token). Every emitted `BalanceSnapshot`,
`AccountSummary`, `OrderSnapshot`, `PositionSnapshot`, and `FillSnapshot` carries
`venue_extensions={'simulated': True, 'execution_backend': 'local_paper'}` so offline simulation
is never conflated with broker-hosted Saxo Simulation or Live.
"""

from __future__ import annotations

from collections import OrderedDict
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)

from bt_api_saxo.normalization import SAXO_MAX_EXTERNAL_REFERENCE_LEN

ACTIVE_PAPER_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)

DEFAULT_PAPER_REF_PRICES: dict[str, str] = {
    "Stock:211": "242.50",
    "Stock:1650": "430.00",
    "CfdOnStock:211": "242.50",
    "FxSpot:21": "1.05450",
    "FxSpot:22": "1.27350",
    "FxSpot:31": "151.250",
}

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES",
    "SaxoPaperExecutionMixin",
]


class SaxoPaperExecutionMixin:
    """Deterministic local paper ledger mixin for `SaxoLiveRouteDriver` (`local_paper` only)."""

    descriptor: Any
    _lock: Any
    _account_id: str
    _paper_currency: str
    _initial_equity: Decimal
    _paper_balances: dict[str, dict[str, Decimal]]
    _paper_locked_by_oid: dict[str, tuple[str, Decimal]]
    _paper_orders: OrderedDict[str, OrderSnapshot]
    _paper_order_id_by_coid: dict[tuple[str, str], str]
    _paper_fills: list[FillSnapshot]
    _paper_positions: dict[tuple[str, str], PositionSnapshot]
    _paper_seq: int
    _tickers: OrderedDict[str, TickerSnapshot]

    def canonical_symbol(self, symbol: str) -> str:  # pragma: no cover
        raise NotImplementedError

    def get_instrument_spec(
        self, symbol: str, *, force_refresh: bool = False
    ) -> InstrumentSpec:  # pragma: no cover
        raise NotImplementedError

    def get_ticker(self, symbol: str) -> TickerSnapshot:  # pragma: no cover
        raise NotImplementedError

    def _ensure_paper_account_locked(self, account_id: str) -> dict[str, Decimal]:
        bal = self._paper_balances.get(account_id)
        if bal is None:
            bal = {"free": self._initial_equity, "locked": Decimal("0")}
            self._paper_balances[account_id] = bal
        return bal

    def _paper_reject(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: str,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.DEFINITE_REJECT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            error_code=code,
            error_message=message,
        )

    def _paper_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return self._paper_reject(
                grant,
                native_id,
                "UNSUPPORTED_ORDER_TYPE",
                "Saxo OpenAPI does not support post_only orders",
            )
        coid = request.client_order_id or native_id.client_order_id
        if len(coid) > SAXO_MAX_EXTERNAL_REFERENCE_LEN:
            return self._paper_reject(
                grant,
                native_id,
                "ExternalReferenceTooLong",
                f"ExternalReference exceeds {SAXO_MAX_EXTERNAL_REFERENCE_LEN} characters",
            )
        try:
            canon = self.canonical_symbol(request.symbol)
            spec = self.get_instrument_spec(canon)
        except Exception as exc:
            return self._paper_reject(grant, native_id, "IllegalInstrumentId", str(exc))

        qty = (
            request.quantity * spec.lot_size
            if request.quantity_unit == "lots"
            else request.quantity
        )
        if qty < spec.min_qty or (qty % spec.lot_size) != Decimal("0"):
            return self._paper_reject(
                grant,
                native_id,
                "AmountBelowMinimumLotSize",
                f"Quantity {qty} violates min_qty={spec.min_qty} or lot_size={spec.lot_size}",
            )
        if request.price is not None and (request.price % spec.tick_size) != Decimal("0"):
            return self._paper_reject(
                grant,
                native_id,
                "PriceNotInTickSizeIncrements",
                f"Price {request.price} not aligned to tick_size {spec.tick_size}",
            )

        tk = self.get_ticker(canon)
        now = datetime.now(UTC)
        with self._lock:
            self._paper_seq += 1
            oid = f"SIMPAPER-{self._paper_seq:06d}"
            bal = self._ensure_paper_account_locked(native_id.account_id)

            market_ask = tk.ask_price or tk.last_price or Decimal("100")
            market_bid = tk.bid_price or tk.last_price or Decimal("100")
            should_fill = False
            exec_px = request.price or market_ask
            if request.order_type == OrderType.MARKET:
                should_fill = True
                exec_px = market_ask if request.side == OrderSide.BUY else market_bid
            elif request.order_type == OrderType.LIMIT and request.price is not None:
                if request.side == OrderSide.BUY and request.price >= market_ask:
                    should_fill = True
                    exec_px = market_ask
                elif request.side == OrderSide.SELL and request.price <= market_bid:
                    should_fill = True
                    exec_px = market_bid

            reserve_notional = qty * (request.price or request.stop_price or exec_px)
            if request.side == OrderSide.BUY and bal["free"] < reserve_notional:
                return self._paper_reject(
                    grant,
                    native_id,
                    "InsufficientFunds",
                    f"Insufficient local paper funds ({bal['free']} < {reserve_notional})",
                )

            ext: dict[str, Any] = {
                "exchange": "SAXO",
                "environment": "simulation",
                "execution_backend": "local_paper",
                "simulated": True,
            }
            if request.stop_price is not None:
                ext["stop_trigger_price"] = str(request.stop_price)

            if should_fill:
                snap = OrderSnapshot(
                    route=self.descriptor.route_key,
                    account_id=native_id.account_id,
                    symbol=canon,
                    order_id=oid,
                    client_order_id=coid,
                    side=request.side,
                    order_type=request.order_type,
                    status=OrderLifecycleStatus.FILLED,
                    quantity=qty,
                    filled_quantity=qty,
                    quantity_unit=request.quantity_unit,
                    price=request.price,
                    avg_fill_price=exec_px,
                    position_effect=request.position_effect,
                    strategy_id=request.strategy_id,
                    updated_at_utc=now,
                    venue_extensions=ext,
                )
                self._paper_orders[oid] = snap
                self._paper_order_id_by_coid[(native_id.account_id, coid)] = oid
                self._apply_paper_fill_locked(snap, exec_px=exec_px, now=now)
            else:
                if request.side == OrderSide.BUY:
                    bal["free"] -= reserve_notional
                    bal["locked"] += reserve_notional
                    self._paper_locked_by_oid[oid] = (native_id.account_id, reserve_notional)
                snap = OrderSnapshot(
                    route=self.descriptor.route_key,
                    account_id=native_id.account_id,
                    symbol=canon,
                    order_id=oid,
                    client_order_id=coid,
                    side=request.side,
                    order_type=request.order_type,
                    status=OrderLifecycleStatus.OPEN,
                    quantity=qty,
                    filled_quantity=Decimal("0"),
                    quantity_unit=request.quantity_unit,
                    price=request.price or request.stop_price,
                    avg_fill_price=None,
                    position_effect=request.position_effect,
                    strategy_id=request.strategy_id,
                    updated_at_utc=now,
                    venue_extensions=ext,
                )
                self._paper_orders[oid] = snap
                self._paper_order_id_by_coid[(native_id.account_id, coid)] = oid

            return WriteOutcome(
                status=WriteStatus.SENT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                order=snap,
            )

    def _paper_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        with self._lock:
            oid = request.order_id or (
                self._paper_order_id_by_coid.get(
                    (native_id.account_id, request.client_order_id or "")
                )
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.status not in ACTIVE_PAPER_STATUSES:
                return self._paper_reject(
                    grant, native_id, "OrderNotFound", "Active paper order not found for amend"
                )
            new_qty = (
                request.new_quantity if request.new_quantity is not None else existing.quantity
            )
            new_px = request.new_price if request.new_price is not None else existing.price
            if existing.side == OrderSide.BUY and new_px is not None:
                bal = self._ensure_paper_account_locked(existing.account_id)
                _acct, old_locked = self._paper_locked_by_oid.get(
                    existing.order_id, (existing.account_id, Decimal("0"))
                )
                new_locked = new_qty * new_px
                delta = new_locked - old_locked
                if bal["free"] < delta:
                    return self._paper_reject(
                        grant, native_id, "InsufficientFunds", "Insufficient funds for amend"
                    )
                bal["free"] -= delta
                bal["locked"] += delta
                self._paper_locked_by_oid[existing.order_id] = (existing.account_id, new_locked)

            amended = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=existing.status,
                quantity=new_qty,
                filled_quantity=existing.filled_quantity,
                quantity_unit=request.quantity_unit or existing.quantity_unit,
                price=new_px,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=existing.venue_extensions,
            )
            self._paper_orders[amended.order_id] = amended
            return WriteOutcome(
                status=WriteStatus.SENT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                order=amended,
            )

    def _paper_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        with self._lock:
            oid = request.order_id or (
                self._paper_order_id_by_coid.get(
                    (native_id.account_id, request.client_order_id or "")
                )
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.status not in ACTIVE_PAPER_STATUSES:
                return self._paper_reject(
                    grant, native_id, "OrderNotFound", "Active paper order not found for cancel"
                )
            locked_info = self._paper_locked_by_oid.pop(existing.order_id, None)
            if locked_info is not None:
                acct, locked_amt = locked_info
                bal = self._ensure_paper_account_locked(acct)
                bal["locked"] = max(Decimal("0"), bal["locked"] - locked_amt)
                bal["free"] += locked_amt

            canceled = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=OrderLifecycleStatus.CANCELED,
                quantity=existing.quantity,
                filled_quantity=existing.filled_quantity,
                quantity_unit=existing.quantity_unit,
                price=existing.price,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=existing.venue_extensions,
            )
            self._paper_orders[canceled.order_id] = canceled
            return WriteOutcome(
                status=WriteStatus.SENT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                order=canceled,
            )

    def _apply_paper_fill_locked(
        self,
        order: OrderSnapshot,
        *,
        exec_px: Decimal,
        now: datetime,
    ) -> FillSnapshot:
        bal = self._ensure_paper_account_locked(order.account_id)
        locked_info = self._paper_locked_by_oid.pop(order.order_id, None)
        if locked_info is not None:
            _acct, locked_amt = locked_info
            bal["locked"] = max(Decimal("0"), bal["locked"] - locked_amt)
            bal["free"] += locked_amt

        notional = order.quantity * exec_px
        if order.side == OrderSide.BUY:
            bal["free"] = max(Decimal("0"), bal["free"] - notional)
        else:
            bal["free"] += notional

        fill_id = f"SIMFILL-{len(self._paper_fills) + 1:06d}"
        fill = FillSnapshot(
            route=order.route,
            account_id=order.account_id,
            symbol=order.symbol,
            fill_id=fill_id,
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            price=exec_px,
            quantity=order.quantity,
            quantity_unit=order.quantity_unit,
            fee=Decimal("0"),
            fee_currency=self._paper_currency,
            strategy_id=order.strategy_id,
            occurred_at_utc=now,
            venue_extensions={"simulated": True, "execution_backend": "local_paper"},
        )
        self._paper_fills.append(fill)

        pos_key = (order.account_id, order.symbol)
        prev = self._paper_positions.get(pos_key)
        signed_prev = (
            Decimal("0")
            if prev is None
            else (prev.quantity if prev.position_side == "LONG" else -prev.quantity)
        )
        signed_delta = order.quantity if order.side == OrderSide.BUY else -order.quantity
        new_signed = signed_prev + signed_delta
        if new_signed == Decimal("0"):
            self._paper_positions.pop(pos_key, None)
        else:
            new_side: Literal["LONG", "SHORT"] = (
                "LONG" if new_signed > Decimal("0") else "SHORT"
            )
            if (
                prev is not None
                and prev.position_side == new_side
                and prev.avg_entry_price is not None
            ):
                avg_px = (prev.quantity * prev.avg_entry_price + order.quantity * exec_px) / abs(
                    new_signed
                )
            else:
                avg_px = exec_px
            self._paper_positions[pos_key] = PositionSnapshot(
                route=order.route,
                account_id=order.account_id,
                symbol=order.symbol,
                position_side=new_side,
                quantity=abs(new_signed),
                quantity_unit=order.quantity_unit,
                avg_entry_price=avg_px,
                mark_price=exec_px,
                unrealized_pnl=Decimal("0"),
                strategy_id=order.strategy_id,
                observed_at_utc=now,
                venue_extensions={"simulated": True, "execution_backend": "local_paper"},
            )
        return fill

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        events: list[tuple[str | None, object]] = []
        ask = ticker.ask_price or ticker.last_price
        bid = ticker.bid_price or ticker.last_price
        now = ticker.observed_at_utc
        for oid, order in list(self._paper_orders.items()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            if order.price is None:
                continue
            crossed_px: Decimal | None = None
            if order.order_type == OrderType.LIMIT:
                if order.side == OrderSide.BUY and ask is not None and ask <= order.price:
                    crossed_px = ask
                elif order.side == OrderSide.SELL and bid is not None and bid >= order.price:
                    crossed_px = bid
            elif order.order_type in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT}:
                if order.side == OrderSide.BUY and ask is not None and ask >= order.price:
                    crossed_px = ask
                elif order.side == OrderSide.SELL and bid is not None and bid <= order.price:
                    crossed_px = bid
            if crossed_px is not None:
                filled_ord = OrderSnapshot(
                    route=order.route,
                    account_id=order.account_id,
                    symbol=order.symbol,
                    order_id=order.order_id,
                    client_order_id=order.client_order_id,
                    side=order.side,
                    order_type=order.order_type,
                    status=OrderLifecycleStatus.FILLED,
                    quantity=order.quantity,
                    filled_quantity=order.quantity,
                    quantity_unit=order.quantity_unit,
                    price=order.price,
                    avg_fill_price=crossed_px,
                    position_effect=order.position_effect,
                    strategy_id=order.strategy_id,
                    updated_at_utc=now,
                    venue_extensions=order.venue_extensions,
                )
                self._paper_orders[oid] = filled_ord
                fill = self._apply_paper_fill_locked(filled_ord, exec_px=crossed_px, now=now)
                events.append((filled_ord.strategy_id, filled_ord))
                events.append((filled_ord.strategy_id, fill))
        return events
