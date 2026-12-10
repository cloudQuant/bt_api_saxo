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

from bt_api_base.contracts.errors import ContractError, UnsupportedQuantityConversionError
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
    QuantityUnit,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)

from bt_api_saxo.normalization import (
    SAXO_MAX_EXTERNAL_REFERENCE_LEN,
    validate_saxo_quantity_unit,
    validate_saxo_quantity_unit_value,
)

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

    def _emit_event(
        self,
        *,
        strategy_scope: str | None,
        payload: object,
        allow_coalesce: bool = False,
    ) -> None:  # pragma: no cover
        raise NotImplementedError

    def _ensure_paper_account_locked(self, account_id: str) -> dict[str, Decimal]:
        bal = self._paper_balances.get(account_id)
        if bal is None:
            bal = {"free": self._initial_equity, "locked": Decimal("0")}
            self._paper_balances[account_id] = bal
        return bal

    def _compute_paper_order_reserve_locked(
        self,
        *,
        account_id: str,
        symbol: str,
        side: OrderSide,
        qty: Decimal,
        price: Decimal,
        exclude_order_id: str | None = None,
    ) -> Decimal:
        """Compute cash/collateral reserve required for an active BUY or short-opening SELL."""
        pos = self._paper_positions.get((account_id, symbol))
        other_same_side_qty = sum(
            (
                o.quantity - o.filled_quantity
                for oid, o in self._paper_orders.items()
                if oid != exclude_order_id
                and o.account_id == account_id
                and o.symbol == symbol
                and o.side == side
                and o.status in ACTIVE_PAPER_STATUSES
            ),
            Decimal("0"),
        )
        if side == OrderSide.BUY:
            short_qty = (
                pos.quantity if (pos is not None and pos.position_side == "SHORT") else Decimal("0")
            )
            avail_cover = max(Decimal("0"), short_qty - other_same_side_qty)
            cover_qty = min(qty, avail_cover)
            open_long_qty = qty - cover_qty
            short_entry = (
                pos.avg_entry_price
                if (pos is not None and pos.avg_entry_price is not None)
                else price
            )
            loss_reserve = cover_qty * max(Decimal("0"), price - short_entry)
            return open_long_qty * price + loss_reserve

        long_qty = (
            pos.quantity if (pos is not None and pos.position_side == "LONG") else Decimal("0")
        )
        avail_close = max(Decimal("0"), long_qty - other_same_side_qty)
        close_qty = min(qty, avail_close)
        open_short_qty = qty - close_qty
        return open_short_qty * price

    def _compute_paper_fill_free_requirement_locked(
        self,
        *,
        account_id: str,
        symbol: str,
        side: OrderSide,
        qty: Decimal,
        exec_px: Decimal,
    ) -> Decimal:
        """Compute net `bal['free']` required to execute an immediate fill at `exec_px`."""
        pos = self._paper_positions.get((account_id, symbol))
        if side == OrderSide.BUY:
            if pos is not None and pos.position_side == "SHORT":
                cover_qty = min(qty, pos.quantity)
                open_long_qty = qty - cover_qty
                entry_px = pos.avg_entry_price if pos.avg_entry_price is not None else exec_px
                released = cover_qty * (Decimal("2") * entry_px - exec_px)
                needed = open_long_qty * exec_px - released
                return max(Decimal("0"), needed)
            return qty * exec_px

        if pos is not None and pos.position_side == "LONG":
            close_qty = min(qty, pos.quantity)
            open_short_qty = qty - close_qty
            proceeds = close_qty * exec_px
            needed = open_short_qty * exec_px - proceeds
            return max(Decimal("0"), needed)
        return qty * exec_px

    def _compute_paper_account_metrics_locked(self, account_id: str) -> dict[str, Decimal]:
        """Compute mark-to-market equity, available cash, locked margin, and unrealized PnL."""
        bal = self._ensure_paper_account_locked(account_id)
        free = bal["free"]
        order_locked = bal["locked"]
        position_margin = Decimal("0")
        positions_equity = Decimal("0")
        unrealized_pnl = Decimal("0")

        for (acct, _sym), pos in self._paper_positions.items():
            if acct != account_id or pos.quantity <= Decimal("0"):
                continue
            entry_px = pos.avg_entry_price or pos.mark_price or Decimal("0")
            mark_px = pos.mark_price or entry_px
            cost_basis = pos.quantity * entry_px
            position_margin += cost_basis
            if pos.position_side == "LONG":
                pnl = pos.quantity * (mark_px - entry_px)
                positions_equity += pos.quantity * mark_px
            else:
                pnl = pos.quantity * (entry_px - mark_px)
                positions_equity += max(Decimal("0"), cost_basis + pnl)
            unrealized_pnl += pnl

        return {
            "free": free,
            "order_locked": order_locked,
            "position_margin": position_margin,
            "locked_total": order_locked + position_margin,
            "unrealized_pnl": unrealized_pnl,
            "positions_equity": positions_equity,
            "total_equity": free + order_locked + positions_equity,
        }

    def _revalue_paper_positions_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> None:
        mark_px = ticker.last_price
        if mark_px is None:
            if ticker.bid_price is not None and ticker.ask_price is not None:
                mark_px = (ticker.bid_price + ticker.ask_price) / Decimal("2")
            else:
                mark_px = ticker.bid_price or ticker.ask_price
        if mark_px is None or mark_px <= Decimal("0"):
            return

        for pos_key, pos in list(self._paper_positions.items()):
            if pos.symbol != canon_symbol:
                continue
            entry_px = pos.avg_entry_price if pos.avg_entry_price is not None else mark_px
            pnl = (
                pos.quantity * (mark_px - entry_px)
                if pos.position_side == "LONG"
                else pos.quantity * (entry_px - mark_px)
            )
            self._paper_positions[pos_key] = PositionSnapshot(
                route=pos.route,
                account_id=pos.account_id,
                symbol=pos.symbol,
                position_side=pos.position_side,
                quantity=pos.quantity,
                quantity_unit=pos.quantity_unit,
                avg_entry_price=entry_px,
                mark_price=mark_px,
                unrealized_pnl=pnl,
                strategy_id=pos.strategy_id,
                observed_at_utc=ticker.observed_at_utc,
                venue_extensions=pos.venue_extensions,
            )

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
            validate_saxo_quantity_unit(self.descriptor.route_key, request)
            spec = self.get_instrument_spec(request.symbol)
            canon = spec.instrument_id.canonical_symbol
        except (UnsupportedQuantityConversionError, ContractError, Exception) as exc:
            return self._paper_reject(grant, native_id, "IllegalInstrumentId", str(exc))

        if request.order_type == OrderType.LIMIT and (
            request.price is None or request.price <= Decimal("0")
        ):
            return self._paper_reject(
                grant, native_id, "InvalidOrderPrice", "Limit order requires price > 0"
            )
        if request.order_type == OrderType.STOP_MARKET and (
            request.stop_price is None or request.stop_price <= Decimal("0")
        ):
            return self._paper_reject(
                grant, native_id, "InvalidOrderPrice", "Stop order requires stop_price > 0"
            )
        if request.order_type == OrderType.STOP_LIMIT and (
            request.stop_price is None
            or request.stop_price <= Decimal("0")
            or request.price is None
            or request.price <= Decimal("0")
        ):
            return self._paper_reject(
                grant,
                native_id,
                "InvalidOrderPrice",
                "StopLimit order requires both stop_price and price > 0",
            )

        if request.quantity_unit == "lots" and spec.native_quantity_unit != "lots":
            qty = request.quantity * spec.lot_size
            eff_unit: QuantityUnit = spec.native_quantity_unit
        else:
            qty = request.quantity
            eff_unit = request.quantity_unit

        if qty < spec.min_qty or (qty % spec.lot_size) != Decimal("0"):
            return self._paper_reject(
                grant,
                native_id,
                "AmountBelowMinimumLotSize",
                f"Quantity {qty} violates min_qty={spec.min_qty} or lot_size={spec.lot_size}",
            )
        if spec.max_qty is not None and qty > spec.max_qty:
            return self._paper_reject(
                grant,
                native_id,
                "AmountExceedsMaximumOrderSize",
                f"Quantity {qty} exceeds max_qty={spec.max_qty}",
            )
        if request.price is not None and (request.price % spec.tick_size) != Decimal("0"):
            return self._paper_reject(
                grant,
                native_id,
                "PriceNotInTickSizeIncrements",
                f"Price {request.price} not aligned to tick_size {spec.tick_size}",
            )
        if request.stop_price is not None and (request.stop_price % spec.tick_size) != Decimal("0"):
            return self._paper_reject(
                grant,
                native_id,
                "PriceNotInTickSizeIncrements",
                f"Stop price {request.stop_price} not aligned to tick_size {spec.tick_size}",
            )

        tk = self.get_ticker(canon)
        now = datetime.now(UTC)
        with self._lock:
            existing_oid = self._paper_order_id_by_coid.get((native_id.account_id, coid))
            if existing_oid is not None:
                existing_ord = self._paper_orders.get(existing_oid)
                if existing_ord is not None and existing_ord.status in ACTIVE_PAPER_STATUSES:
                    return self._paper_reject(
                        grant,
                        native_id,
                        "DuplicateClientOrderId",
                        f"Active paper order {existing_oid!r} already uses "
                        f"client_order_id={coid!r}",
                    )
            self._paper_seq += 1
            oid = f"SIMPAPER-{self._paper_seq:06d}"
            bal = self._ensure_paper_account_locked(native_id.account_id)

            market_ask = tk.ask_price or tk.last_price or Decimal("100")
            market_bid = tk.bid_price or tk.last_price or Decimal("100")
            should_fill = False
            stop_triggered_on_entry = False
            exec_px = request.price or (market_ask if request.side == OrderSide.BUY else market_bid)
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
            elif request.order_type == OrderType.STOP_MARKET and request.stop_price is not None:
                if request.side == OrderSide.BUY and market_ask >= request.stop_price:
                    should_fill = True
                    exec_px = market_ask
                elif request.side == OrderSide.SELL and market_bid <= request.stop_price:
                    should_fill = True
                    exec_px = market_bid
            elif (
                request.order_type == OrderType.STOP_LIMIT
                and request.stop_price is not None
                and request.price is not None
            ):
                if request.side == OrderSide.BUY and market_ask >= request.stop_price:
                    stop_triggered_on_entry = True
                    if market_ask <= request.price:
                        should_fill = True
                        exec_px = market_ask
                elif request.side == OrderSide.SELL and market_bid <= request.stop_price:
                    stop_triggered_on_entry = True
                    if market_bid >= request.price:
                        should_fill = True
                        exec_px = market_bid

            ext: dict[str, Any] = {
                "exchange": "SAXO",
                "environment": "simulation",
                "execution_backend": "local_paper",
                "simulated": True,
            }
            if request.stop_price is not None:
                ext["stop_trigger_price"] = str(request.stop_price)
            if stop_triggered_on_entry:
                ext["stop_triggered"] = True

            if should_fill:
                req_free = self._compute_paper_fill_free_requirement_locked(
                    account_id=native_id.account_id,
                    symbol=canon,
                    side=request.side,
                    qty=qty,
                    exec_px=exec_px,
                )
                if bal["free"] < req_free:
                    return self._paper_reject(
                        grant,
                        native_id,
                        "InsufficientFunds",
                        f"Insufficient local paper funds ({bal['free']} < {req_free})",
                    )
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
                    quantity_unit=eff_unit,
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
                ref_px = request.price or request.stop_price or exec_px
                reserve_notional = self._compute_paper_order_reserve_locked(
                    account_id=native_id.account_id,
                    symbol=canon,
                    side=request.side,
                    qty=qty,
                    price=ref_px,
                )
                if bal["free"] < reserve_notional:
                    return self._paper_reject(
                        grant,
                        native_id,
                        "InsufficientFunds",
                        f"Insufficient local paper funds ({bal['free']} < {reserve_notional})",
                    )
                if reserve_notional > Decimal("0"):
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
                    quantity_unit=eff_unit,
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
        emitted: list[tuple[str | None, object]] = []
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
            try:
                req_spec = self.get_instrument_spec(request.symbol)
                req_canon = req_spec.instrument_id.canonical_symbol
                if req_canon != existing.symbol:
                    return self._paper_reject(
                        grant,
                        native_id,
                        "ORDER_SYMBOL_MISMATCH",
                        f"Amend symbol {req_canon!r} != order symbol {existing.symbol!r}",
                    )
                if request.quantity_unit is not None:
                    validate_saxo_quantity_unit_value(
                        self.descriptor.route_key, existing.symbol, request.quantity_unit
                    )
                spec = req_spec
            except (UnsupportedQuantityConversionError, ContractError, Exception) as exc:
                return self._paper_reject(grant, native_id, "IllegalInstrumentId", str(exc))

            if request.new_quantity is not None:
                if request.new_quantity <= Decimal("0"):
                    return self._paper_reject(
                        grant, native_id, "InvalidOrderSize", "Amended quantity <= 0"
                    )
                in_unit: QuantityUnit = request.quantity_unit or existing.quantity_unit
                if in_unit == "lots" and spec.native_quantity_unit != "lots":
                    new_qty = request.new_quantity * spec.lot_size
                    out_unit: QuantityUnit = spec.native_quantity_unit
                else:
                    new_qty = request.new_quantity
                    out_unit = in_unit
            else:
                new_qty = existing.quantity
                out_unit = existing.quantity_unit

            if new_qty < spec.min_qty or (new_qty % spec.lot_size) != Decimal("0"):
                return self._paper_reject(
                    grant,
                    native_id,
                    "AmountBelowMinimumLotSize",
                    f"Amended quantity {new_qty} violates min_qty={spec.min_qty} or "
                    f"lot_size={spec.lot_size}",
                )
            if spec.max_qty is not None and new_qty > spec.max_qty:
                return self._paper_reject(
                    grant,
                    native_id,
                    "AmountExceedsMaximumOrderSize",
                    f"Amended quantity {new_qty} exceeds max_qty={spec.max_qty}",
                )

            new_px = request.new_price if request.new_price is not None else existing.price
            if new_px is not None:
                if new_px <= Decimal("0"):
                    return self._paper_reject(
                        grant, native_id, "IllegalPrice", "Amended price must be > 0"
                    )
                if (new_px % spec.tick_size) != Decimal("0"):
                    return self._paper_reject(
                        grant,
                        native_id,
                        "PriceNotInTickSizeIncrements",
                        f"Amended price {new_px} not aligned to tick_size {spec.tick_size}",
                    )

            tk = self.get_ticker(existing.symbol)
            market_ask = tk.ask_price or tk.last_price
            market_bid = tk.bid_price or tk.last_price
            cross_exec_px: Decimal | None = None
            if existing.order_type == OrderType.LIMIT and new_px is not None:
                if (
                    existing.side == OrderSide.BUY
                    and market_ask is not None
                    and new_px >= market_ask
                ):
                    cross_exec_px = market_ask
                elif (
                    existing.side == OrderSide.SELL
                    and market_bid is not None
                    and new_px <= market_bid
                ):
                    cross_exec_px = market_bid

            now = datetime.now(UTC)
            if cross_exec_px is not None:
                bal = self._ensure_paper_account_locked(existing.account_id)
                _acct, old_locked = self._paper_locked_by_oid.get(
                    existing.order_id, (existing.account_id, Decimal("0"))
                )
                req_free = self._compute_paper_fill_free_requirement_locked(
                    account_id=existing.account_id,
                    symbol=existing.symbol,
                    side=existing.side,
                    qty=new_qty,
                    exec_px=cross_exec_px,
                )
                if bal["free"] + old_locked < req_free:
                    return self._paper_reject(
                        grant, native_id, "InsufficientFunds", "Insufficient funds for amend"
                    )
                amended = OrderSnapshot(
                    route=existing.route,
                    account_id=existing.account_id,
                    symbol=existing.symbol,
                    order_id=existing.order_id,
                    client_order_id=existing.client_order_id,
                    side=existing.side,
                    order_type=existing.order_type,
                    status=OrderLifecycleStatus.FILLED,
                    quantity=new_qty,
                    filled_quantity=new_qty,
                    quantity_unit=out_unit,
                    price=new_px,
                    avg_fill_price=cross_exec_px,
                    position_effect=existing.position_effect,
                    strategy_id=existing.strategy_id,
                    updated_at_utc=now,
                    venue_extensions=existing.venue_extensions,
                )
                self._paper_orders[amended.order_id] = amended
                fill = self._apply_paper_fill_locked(amended, exec_px=cross_exec_px, now=now)
                emitted.append((amended.strategy_id, amended))
                emitted.append((amended.strategy_id, fill))
            else:
                if new_px is not None:
                    bal = self._ensure_paper_account_locked(existing.account_id)
                    _acct, old_locked = self._paper_locked_by_oid.get(
                        existing.order_id, (existing.account_id, Decimal("0"))
                    )
                    new_locked = self._compute_paper_order_reserve_locked(
                        account_id=existing.account_id,
                        symbol=existing.symbol,
                        side=existing.side,
                        qty=new_qty,
                        price=new_px,
                        exclude_order_id=existing.order_id,
                    )
                    delta = new_locked - old_locked
                    if bal["free"] < delta:
                        return self._paper_reject(
                            grant, native_id, "InsufficientFunds", "Insufficient funds for amend"
                        )
                    bal["free"] -= delta
                    bal["locked"] = max(Decimal("0"), bal["locked"] + delta)
                    if new_locked > Decimal("0"):
                        self._paper_locked_by_oid[existing.order_id] = (
                            existing.account_id,
                            new_locked,
                        )
                    else:
                        self._paper_locked_by_oid.pop(existing.order_id, None)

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
                    quantity_unit=out_unit,
                    price=new_px,
                    avg_fill_price=existing.avg_fill_price,
                    position_effect=existing.position_effect,
                    strategy_id=existing.strategy_id,
                    updated_at_utc=now,
                    venue_extensions=existing.venue_extensions,
                )
                self._paper_orders[amended.order_id] = amended
            outcome = WriteOutcome(
                status=WriteStatus.SENT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                order=amended,
            )
        for scope, ev in emitted:
            self._emit_event(strategy_scope=scope, payload=ev, allow_coalesce=False)
        return outcome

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
            if request.symbol and request.symbol.strip():
                try:
                    req_spec = self.get_instrument_spec(request.symbol)
                    req_canon = req_spec.instrument_id.canonical_symbol
                except (ContractError, Exception) as exc:
                    return self._paper_reject(grant, native_id, "IllegalInstrumentId", str(exc))
                if req_canon != existing.symbol:
                    return self._paper_reject(
                        grant,
                        native_id,
                        "ORDER_SYMBOL_MISMATCH",
                        f"Cancel symbol {req_canon!r} != order symbol {existing.symbol!r}",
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

        pos_key = (order.account_id, order.symbol)
        prev = self._paper_positions.get(pos_key)
        prev_entry = (
            prev.avg_entry_price
            if (prev is not None and prev.avg_entry_price is not None)
            else exec_px
        )

        # Collateralized double-entry cash settlement (conserves equity across LONG, SHORT & flips)
        if order.side == OrderSide.BUY:
            if prev is not None and prev.position_side == "SHORT":
                cover_qty = min(order.quantity, prev.quantity)
                open_long_qty = order.quantity - cover_qty
                released = cover_qty * (Decimal("2") * prev_entry - exec_px)
                bal["free"] = max(
                    Decimal("0"),
                    bal["free"] + released - open_long_qty * exec_px,
                )
            else:
                bal["free"] = max(Decimal("0"), bal["free"] - order.quantity * exec_px)
        else:
            if prev is not None and prev.position_side == "LONG":
                close_qty = min(order.quantity, prev.quantity)
                open_short_qty = order.quantity - close_qty
                bal["free"] = max(
                    Decimal("0"),
                    bal["free"] + close_qty * exec_px - open_short_qty * exec_px,
                )
            else:
                # Opening or adding to SHORT locks 100% notional collateral out of free cash
                bal["free"] = max(Decimal("0"), bal["free"] - order.quantity * exec_px)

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
            new_qty_abs = abs(new_signed)
            unrl = (
                new_qty_abs * (exec_px - avg_px)
                if new_side == "LONG"
                else new_qty_abs * (avg_px - exec_px)
            )
            self._paper_positions[pos_key] = PositionSnapshot(
                route=order.route,
                account_id=order.account_id,
                symbol=order.symbol,
                position_side=new_side,
                quantity=new_qty_abs,
                quantity_unit=order.quantity_unit,
                avg_entry_price=avg_px,
                mark_price=exec_px,
                unrealized_pnl=unrl,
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
            eff_ext = dict(order.venue_extensions)
            if order.order_type == OrderType.LIMIT:
                if order.side == OrderSide.BUY and ask is not None and ask <= order.price:
                    crossed_px = ask
                elif order.side == OrderSide.SELL and bid is not None and bid >= order.price:
                    crossed_px = bid
            elif order.order_type == OrderType.STOP_MARKET:
                trig_raw = eff_ext.get("stop_trigger_price")
                trig_px = Decimal(str(trig_raw)) if trig_raw is not None else order.price
                if order.side == OrderSide.BUY and ask is not None and ask >= trig_px:
                    crossed_px = ask
                elif order.side == OrderSide.SELL and bid is not None and bid <= trig_px:
                    crossed_px = bid
            elif order.order_type == OrderType.STOP_LIMIT:
                trig_raw = eff_ext.get("stop_trigger_price")
                trig_px = Decimal(str(trig_raw)) if trig_raw is not None else order.price
                lim_px = order.price
                already_trig = bool(eff_ext.get("stop_triggered"))
                now_trig = already_trig or (
                    (order.side == OrderSide.BUY and ask is not None and ask >= trig_px)
                    or (order.side == OrderSide.SELL and bid is not None and bid <= trig_px)
                )
                if now_trig:
                    if not already_trig:
                        eff_ext["stop_triggered"] = True
                        self._paper_orders[oid] = OrderSnapshot(
                            route=order.route,
                            account_id=order.account_id,
                            symbol=order.symbol,
                            order_id=order.order_id,
                            client_order_id=order.client_order_id,
                            side=order.side,
                            order_type=order.order_type,
                            status=order.status,
                            quantity=order.quantity,
                            filled_quantity=order.filled_quantity,
                            quantity_unit=order.quantity_unit,
                            price=order.price,
                            avg_fill_price=order.avg_fill_price,
                            position_effect=order.position_effect,
                            strategy_id=order.strategy_id,
                            updated_at_utc=now,
                            venue_extensions=eff_ext,
                        )
                    if order.side == OrderSide.BUY and ask is not None and ask <= lim_px:
                        crossed_px = ask
                    elif order.side == OrderSide.SELL and bid is not None and bid >= lim_px:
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
                    venue_extensions=eff_ext,
                )
                self._paper_orders[oid] = filled_ord
                fill = self._apply_paper_fill_locked(filled_ord, exec_px=crossed_px, now=now)
                events.append((filled_ord.strategy_id, filled_ord))
                events.append((filled_ord.strategy_id, fill))
        return events
