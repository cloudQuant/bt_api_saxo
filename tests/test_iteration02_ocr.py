"""Iteration 02 Alibaba Open Code Review (`open-code-review-delegate`) regression tests."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_saxo.auth import (
    SaxoTokenState,
    build_basic_auth_header,
    build_saxo_bearer_headers,
    normalize_bearer_token,
    validate_redirect_uri,
)
from bt_api_saxo.direct_write_provider import SaxoDirectWriteProvider
from bt_api_saxo.errors import SaxoErrorTranslator
from bt_api_saxo.exchange_data import encode_saxo_path_param, validate_saxo_relative_path
from bt_api_saxo.feeds.fx import SaxoRequestDataFx
from bt_api_saxo.feeds.stock import SaxoRequestDataStock
from bt_api_saxo.live_route_driver import SaxoLiveRouteDriver
from bt_api_saxo.manifest import build_manifest
from bt_api_saxo.normalization import derive_saxo_external_reference
from bt_api_saxo.symbol_codec import build_default_saxo_specs
from bt_api_saxo.websocket import SaxoMarketStream, encode_saxo_ws_frame
from tests.conftest import SaxoMockRouter


def _grant_for(
    target: Any,
    *,
    account_id: str = "saxo-sim",
    client_order_id: str | None = None,
) -> WriteAdmissionGrant:
    native = target.reserve_native_identity(
        account_id=account_id,
        client_order_id=client_order_id,
    )
    route_key = (
        target.route
        if hasattr(target, "route")
        else target.descriptor.route_key
    )
    return WriteAdmissionGrant(
        intent_id=f"intent-{native.client_order_id}",
        route=route_key,
        session_generation=target.current_session_generation(),
        native_identity=native,
    )


def test_ocr01_pre_strip_control_chars_expired_token_wire_gate_and_context_redaction(
    saxo_router: SaxoMockRouter,
) -> None:
    """OCR-01: Reject trailing/leading CRLF before strip(), block expired token on wire, redact."""
    crlf = "\r\n"
    with pytest.raises(ContractError, match="control characters"):
        normalize_bearer_token(f"tok_valid{crlf}")
    with pytest.raises(ContractError, match="control characters"):
        build_saxo_bearer_headers(access_token="tok_ok", request_id=f"req1{crlf}")
    with pytest.raises(ContractError, match="control characters"):
        build_basic_auth_header(f"ak1{crlf}", "sec1")
    cb_url = "http://" + "localhost:8080/cb"
    with pytest.raises(ContractError, match="control characters"):
        validate_redirect_uri(f"{cb_url}{crlf}")
    with pytest.raises(ContractError, match="control characters"):
        encode_saxo_path_param("OrderId", f"5008901{crlf}")
    with pytest.raises(ContractError, match="control characters"):
        validate_saxo_relative_path(f"/port/v1/balances{crlf}")
    with pytest.raises(ContractError, match="control characters"):
        derive_saxo_external_reference(f"coid-001{crlf}")

    feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="tok_initial",
        transport=saxo_router.sync_transport,
        async_transport=saxo_router.async_transport,
    )
    try:
        expired_state = SaxoTokenState(
            access_token="tok_expired_123",
            refresh_token="rt_123",
            expires_in=60,
            issued_at_monotonic=10.0,
        )
        feed._update_tokens_and_metadata(token_state=expired_state)
        req_before = len(saxo_router.requests)
        with pytest.raises(ContractError, match="expired"):
            feed.get_balances()
        with pytest.raises(ContractError, match="expired"):
            asyncio.run(feed.async_request("get_balances_me"))
        assert len(saxo_router.requests) == req_before
    finally:
        asyncio.run(feed.aclose())

    translated = SaxoErrorTranslator.translate(
        {
            "error": "invalid_grant",
            "error_description": "Failed for refresh_token=raw_rt_987654",
            "refresh_token": "raw_rt_987654",
            "nested": {
                "access_token": "raw_at_123456",
                "client_secret": "raw_cs_555555",
            },
        }
    )
    assert translated is not None
    serialized = f"{translated.message} {translated.original_error} {translated.context}"
    assert "raw_rt_987654" not in serialized
    assert "raw_at_123456" not in serialized
    assert "raw_cs_555555" not in serialized
    assert "***" in serialized


def test_ocr02_route_asset_domain_isolation_across_driver_writer_and_ws(
    saxo_router: SaxoMockRouter,
) -> None:
    """OCR-02: Enforce strict SAXO___STK vs SAXO___FX asset-domain isolation everywhere."""
    m = build_manifest()
    stk_desc = m.routes["SAXO___STK"]
    fx_desc = m.routes["SAXO___FX"]

    # 1. SaxoLiveRouteDriver rejects cross-route reads, subscriptions, seeds, and spec loads
    with (
        SaxoLiveRouteDriver(manifest=m, descriptor=stk_desc) as stk_drv,
        SaxoLiveRouteDriver(manifest=m, descriptor=fx_desc) as fx_drv,
    ):
        with pytest.raises(ContractError, match="not permitted on route"):
            stk_drv.get_ticker("FxSpot:21")
        with pytest.raises(ContractError, match="not permitted on route"):
            stk_drv.get_orderbook("FxSpot:21")
        with pytest.raises(ContractError, match="not permitted on route"):
            stk_drv.get_bars("FxSpot:21", "1h")
        with pytest.raises(ContractError, match="not permitted on route"):
            stk_drv.get_instrument_spec("FxSpot:21")
        with pytest.raises(ContractError, match="not permitted on route"):
            stk_drv.get_order("saxo-sim", "FxSpot:21", order_id="5001")
        with pytest.raises(ContractError, match="not permitted on route"):
            stk_drv.subscribe_symbols_batch(["FxSpot:21"])
        with pytest.raises(ContractError, match="not permitted on route"):
            stk_drv.seed_ticker(
                TickerSnapshot(
                    route="SAXO___STK",
                    symbol="FxSpot:21",
                    last_price=Decimal("1.05450"),
                    bid_price=Decimal("1.05445"),
                    ask_price=Decimal("1.05455"),
                    observed_at_utc=datetime.now(UTC),
                )
            )
        assert stk_drv.load_instrument_specs({"Data": [saxo_router.details_fx]}) == 0
        assert fx_drv.load_instrument_specs({"Data": [saxo_router.details_stock]}) == 0

        with pytest.raises(ContractError, match="not permitted on route"):
            fx_drv.get_ticker("Stock:211")
        with pytest.raises(ContractError, match="not permitted on route"):
            fx_drv.subscribe_symbols_batch(["Stock:211"])

    # 2. SaxoDirectWriteProvider rejects cross-route place, amend, cancel, and OCO legs pre-wire
    stk_feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    fx_feed = SaxoRequestDataFx(
        environment="simulation",
        access_token="sim_bearer_001",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    stk_writer = SaxoDirectWriteProvider(
        stk_feed,
        route="SAXO___STK",
        spec_resolver=build_default_saxo_specs("STK").get,
    )
    fx_writer = SaxoDirectWriteProvider(
        fx_feed,
        route="SAXO___FX",
        spec_resolver=build_default_saxo_specs("FX").get,
    )
    try:
        before_wire = len(saxo_router.requests)
        out_stk_fx = stk_writer.send_single_write(
            _grant_for(stk_writer),
            "place_order",
            OrderRequest(
                symbol="FxSpot:21",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="lots",
                price=Decimal("1.05000"),
            ),
        )
        assert out_stk_fx.status == WriteStatus.DEFINITE_REJECT
        assert out_stk_fx.error_code == "IllegalInstrumentId"

        out_stk_oco = stk_writer.send_single_write(
            _grant_for(stk_writer),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("240.00"),
                venue_extensions={
                    "oco_orders": [
                        {
                            "uic": 211,
                            "asset_type": "Stock",
                            "side": "Buy",
                            "order_type": "Limit",
                            "amount": "10",
                            "price": "240.00",
                        },
                        {
                            "uic": 21,
                            "asset_type": "FxSpot",
                            "side": "Buy",
                            "order_type": "Limit",
                            "amount": "1000",
                            "price": "1.05000",
                        },
                    ]
                },
            ),
        )
        assert out_stk_oco.status == WriteStatus.DEFINITE_REJECT
        assert out_stk_oco.error_code == "IllegalInstrumentId"

        out_stk_amend = stk_writer.send_single_write(
            _grant_for(stk_writer),
            "amend_order",
            AmendOrderRequest(
                symbol="FxSpot:21",
                order_id="5008901",
                new_price=Decimal("1.06000"),
            ),
        )
        assert out_stk_amend.status == WriteStatus.DEFINITE_REJECT
        assert out_stk_amend.error_code == "IllegalInstrumentId"

        out_stk_cancel = stk_writer.send_single_write(
            _grant_for(stk_writer),
            "cancel_order",
            CancelOrderRequest(
                symbol="FxSpot:21",
                order_id="5008901",
            ),
        )
        assert out_stk_cancel.status == WriteStatus.DEFINITE_REJECT
        assert out_stk_cancel.error_code == "IllegalInstrumentId"

        out_fx_stk = fx_writer.send_single_write(
            _grant_for(fx_writer),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="lots",
                price=Decimal("240.00"),
            ),
        )
        assert out_fx_stk.status == WriteStatus.DEFINITE_REJECT
        assert out_fx_stk.error_code == "IllegalInstrumentId"
        assert len(saxo_router.requests) == before_wire
    finally:
        stk_feed.disconnect()
        fx_feed.disconnect()

    # 3. SaxoMarketStream rejects cross-route symbol topics and filters cross-route order/position
    ws = SaxoMarketStream(route="SAXO___STK", account_id="saxo-sim")
    ws.start()
    try:
        with pytest.raises(ContractError, match="not permitted on route"):
            ws.subscribe(["quote:FxSpot:21"])
        ws.subscribe(["orders", "positions"])
        ord_ref = ws.reference_id_for_topic("orders")
        pos_ref = ws.reference_id_for_topic("positions")
        assert ord_ref is not None and pos_ref is not None

        fx_order_frame = encode_saxo_ws_frame(
            message_id=1,
            reference_id=ord_ref,
            payload=[
                {
                    "OrderId": "9001",
                    "Uic": 21,
                    "AssetType": "FxSpot",
                    "BuySell": "Buy",
                    "Amount": 10000,
                    "Status": "Working",
                },
                {
                    "OrderId": "9002",
                    "AssetType": "FxSpot",
                    "__meta_deleted": True,
                },
                {
                    "OrderId": "9003",
                    "Uic": 211,
                    "AssetType": "Stock",
                    "BuySell": "Buy",
                    "Amount": 25,
                    "Price": 241.5,
                    "Status": "Working",
                },
            ],
        )
        fx_pos_frame = encode_saxo_ws_frame(
            message_id=2,
            reference_id=pos_ref,
            payload=[
                {
                    "PositionBase": {
                        "Uic": 21,
                        "AssetType": "FxSpot",
                        "Amount": 10000,
                        "OpenPrice": 1.05,
                    }
                },
                {
                    "PositionBase": {
                        "Uic": 211,
                        "AssetType": "Stock",
                        "Amount": 10,
                        "OpenPrice": 240.0,
                    }
                },
            ],
        )
        ws.ingest_binary_message(fx_order_frame + fx_pos_frame)
        page = ws.poll_events()
        assert len(page.events) == 2
        ev0 = page.events[0].payload
        ev1 = page.events[1].payload
        assert isinstance(ev0, OrderSnapshot) and ev0.symbol == "Stock:211"
        assert isinstance(ev1, PositionSnapshot) and ev1.symbol == "Stock:211"
    finally:
        ws.stop()


def test_ocr03_direct_write_provider_idempotency_terminal_untracked_oco_and_lru(
    saxo_router: SaxoMockRouter,
) -> None:
    """OCR-03: Guard duplicate active coid, terminal orders, untracked amend, OCO spec, LRU."""
    from bt_api_base.contracts.models import OrderLifecycleStatus

    specs = build_default_saxo_specs("FX")
    fx_feed = SaxoRequestDataFx(
        environment="simulation",
        access_token="sim_bearer_001",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    writer = SaxoDirectWriteProvider(
        fx_feed,
        route="SAXO___FX",
        max_tracked_orders=16,
        spec_resolver=specs.get,
    )
    try:
        # 1. Place active order and reject duplicate active client_order_id pre-wire
        place_req = OrderRequest(
            symbol="FxSpot:21",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("10000"),
            quantity_unit="base",
            price=Decimal("1.05000"),
            client_order_id="coid-fx-dup-1",
        )
        out1 = writer.send_single_write(
            _grant_for(writer, client_order_id="coid-fx-dup-1"),
            "place_order",
            place_req,
        )
        assert out1.status == WriteStatus.SENT
        assert out1.order is not None
        oid1 = out1.order.order_id

        before_wire = len(saxo_router.requests)
        out_dup = writer.send_single_write(
            _grant_for(writer, client_order_id="coid-fx-dup-1"),
            "place_order",
            place_req,
        )
        assert out_dup.status == WriteStatus.DEFINITE_REJECT
        assert out_dup.error_code == "DuplicateClientOrderId"
        assert len(saxo_router.requests) == before_wire

        # 2. Cancel order, then verify terminal amend & terminal cancel are rejected pre-wire
        out_cancel = writer.send_single_write(
            _grant_for(writer),
            "cancel_order",
            CancelOrderRequest(symbol="FxSpot:21", order_id=oid1),
        )
        assert out_cancel.status == WriteStatus.SENT
        assert out_cancel.order is not None
        assert out_cancel.order.status == OrderLifecycleStatus.CANCELED

        before_term = len(saxo_router.requests)
        out_amend_canceled = writer.send_single_write(
            _grant_for(writer),
            "amend_order",
            AmendOrderRequest(
                symbol="FxSpot:21",
                order_id=oid1,
                new_price=Decimal("1.05100"),
            ),
        )
        assert out_amend_canceled.status == WriteStatus.DEFINITE_REJECT
        assert out_amend_canceled.error_code == "OrderAlreadyCancelled"

        out_cancel_again = writer.send_single_write(
            _grant_for(writer),
            "cancel_order",
            CancelOrderRequest(symbol="FxSpot:21", order_id=oid1),
        )
        assert out_cancel_again.status == WriteStatus.DEFINITE_REJECT
        assert out_cancel_again.error_code == "OrderAlreadyCancelled"
        assert len(saxo_router.requests) == before_term

        # Re-using client_order_id after terminal CANCELED is allowed
        out_reuse = writer.send_single_write(
            _grant_for(writer, client_order_id="coid-fx-dup-1"),
            "place_order",
            place_req,
        )
        assert out_reuse.status == WriteStatus.SENT

        # 3. Untracked Limit & StopLimit amend without required price rejected pre-wire
        before_untracked = len(saxo_router.requests)
        out_untracked_lim = writer.send_single_write(
            _grant_for(writer),
            "amend_order",
            AmendOrderRequest(
                symbol="FxSpot:21",
                order_id="999111222",
                new_quantity=Decimal("20000"),
                quantity_unit="base",
            ),
        )
        assert out_untracked_lim.status == WriteStatus.DEFINITE_REJECT
        assert out_untracked_lim.error_code == "InvalidOrderPrice"

        out_untracked_sl = writer.send_single_write(
            _grant_for(writer),
            "amend_order",
            AmendOrderRequest(
                symbol="FxSpot:21",
                order_id="999111223",
                new_price=Decimal("1.05200"),
                venue_extensions={"saxo_order_type": "StopLimit"},
            ),
        )
        assert out_untracked_sl.status == WriteStatus.DEFINITE_REJECT
        assert out_untracked_sl.error_code == "InvalidOrderPrice"
        assert len(saxo_router.requests) == before_untracked

        # 4. OCO & bracket slave leg InstrumentSpec validation (lot_size=1000, tick_size=0.00001)
        before_oco = len(saxo_router.requests)
        out_bad_oco_lot = writer.send_single_write(
            _grant_for(writer),
            "place_order",
            OrderRequest(
                symbol="FxSpot:21",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1000"),
                quantity_unit="base",
                price=Decimal("1.05000"),
                venue_extensions={
                    "oco_orders": [
                        {
                            "side": "Buy",
                            "order_type": "Limit",
                            "amount": "500",
                            "price": "1.05000",
                        },
                        {
                            "side": "Sell",
                            "order_type": "Limit",
                            "amount": "1000",
                            "price": "1.06000",
                        },
                    ]
                },
            ),
        )
        assert out_bad_oco_lot.status == WriteStatus.DEFINITE_REJECT
        assert out_bad_oco_lot.error_code == "AmountBelowMinimumLotSize"

        out_bad_slave_tick = writer.send_single_write(
            _grant_for(writer),
            "place_order",
            OrderRequest(
                symbol="FxSpot:21",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1000"),
                quantity_unit="base",
                price=Decimal("1.05000"),
                venue_extensions={
                    "related_orders": [
                        {
                            "side": "Sell",
                            "order_type": "Limit",
                            "amount": "1000",
                            "price": "1.060004",
                        }
                    ]
                },
            ),
        )
        assert out_bad_slave_tick.status == WriteStatus.DEFINITE_REJECT
        assert out_bad_slave_tick.error_code == "PriceNotInTickSizeIncrements"
        assert len(saxo_router.requests) == before_oco

        # 5. OCO leg0 ExternalReference alias is purged upon LRU eviction
        out_oco_ok = writer.send_single_write(
            _grant_for(writer, client_order_id="oco-root-coid"),
            "place_order",
            OrderRequest(
                symbol="FxSpot:21",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1000"),
                quantity_unit="base",
                price=Decimal("1.05000"),
                client_order_id="oco-root-coid",
                venue_extensions={
                    "oco_orders": [
                        {
                            "side": "Buy",
                            "order_type": "Limit",
                            "amount": "1000",
                            "price": "1.05000",
                            "external_reference": "oco-leg0-alias",
                        },
                        {
                            "side": "Sell",
                            "order_type": "Limit",
                            "amount": "1000",
                            "price": "1.06000",
                            "external_reference": "oco-leg1-ref",
                        },
                    ]
                },
            ),
        )
        assert out_oco_ok.status == WriteStatus.SENT
        assert out_oco_ok.order is not None
        oco_oid0 = out_oco_ok.order.order_id
        assert writer.lookup_venue_order_id("oco-leg0-alias", account_id="saxo-sim") == oco_oid0

        # Mark oco_oid0 terminal and push 20 more terminal orders to trigger LRU eviction
        writer.send_single_write(
            _grant_for(writer),
            "cancel_order",
            CancelOrderRequest(symbol="FxSpot:21", order_id=oco_oid0),
        )
        for idx in range(20):
            o_tmp = writer.send_single_write(
                _grant_for(writer, client_order_id=f"lru-tmp-{idx}"),
                "place_order",
                OrderRequest(
                    symbol="FxSpot:21",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("1000"),
                    quantity_unit="base",
                    price=Decimal("1.05000"),
                    client_order_id=f"lru-tmp-{idx}",
                ),
            )
            assert o_tmp.order is not None
            writer.send_single_write(
                _grant_for(writer),
                "cancel_order",
                CancelOrderRequest(symbol="FxSpot:21", order_id=o_tmp.order.order_id),
            )

        assert writer.lookup_venue_order_id("oco-leg0-alias", account_id="saxo-sim") is None
        assert writer.lookup_venue_order_id("oco-leg0-alias") is None
    finally:
        fx_feed.disconnect()


def test_ocr04_local_paper_amend_spread_crossing_stop_limit_two_stage_dup_coid_and_cancel_symbol(
) -> None:
    """OCR-04: Local paper spread-crossing amend, 2-stage STOP_LIMIT, dup coid, cancel symbol."""
    from types import SimpleNamespace

    from bt_api_base.contracts.models import FillSnapshot, OrderLifecycleStatus

    m = build_manifest()
    stk_desc = m.routes["SAXO___STK"]
    emitted_events: list[object] = []

    def _sink(**kwargs: Any) -> None:
        emitted_events.append(kwargs.get("payload"))

    cfg = SimpleNamespace(
        account_id="saxo-paper-1",
        write_enabled=True,
        environment="simulation",
        options={"execution_backend": "local_paper", "initial_equity": "100000"},
    )
    with SaxoLiveRouteDriver(
        manifest=m,
        descriptor=stk_desc,
        route_config=cfg,
        event_sink=_sink,
    ) as drv:
        drv.seed_ticker(
            TickerSnapshot(
                route="SAXO___STK",
                symbol="Stock:211",
                last_price=Decimal("240.00"),
                bid_price=Decimal("239.90"),
                ask_price=Decimal("240.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # 1. Missing stop_price on STOP_MARKET / STOP_LIMIT rejected
        bad_stop = drv.send_single_write(
            _grant_for(drv, account_id="saxo-paper-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
            ),
        )
        assert bad_stop.status == WriteStatus.DEFINITE_REJECT
        assert bad_stop.error_code == "InvalidOrderPrice"

        # 2. Place resting BUY LIMIT at 235.00 and reject duplicate active client_order_id
        place_lim = drv.send_single_write(
            _grant_for(drv, account_id="saxo-paper-1", client_order_id="paper-lim-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("235.00"),
                client_order_id="paper-lim-1",
            ),
        )
        assert place_lim.status == WriteStatus.SENT
        assert place_lim.order is not None
        assert place_lim.order.status == OrderLifecycleStatus.OPEN
        lim_oid = place_lim.order.order_id

        dup_lim = drv.send_single_write(
            _grant_for(drv, account_id="saxo-paper-1", client_order_id="paper-lim-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("236.00"),
                client_order_id="paper-lim-1",
            ),
        )
        assert dup_lim.status == WriteStatus.DEFINITE_REJECT
        assert dup_lim.error_code == "DuplicateClientOrderId"

        # 3. Cancel with mismatched symbol rejects without canceling resting order
        bad_cancel = drv.send_single_write(
            _grant_for(drv, account_id="saxo-paper-1"),
            "cancel_order",
            CancelOrderRequest(symbol="Stock:1650", order_id=lim_oid),
        )
        assert bad_cancel.status == WriteStatus.DEFINITE_REJECT
        assert bad_cancel.error_code == "ORDER_SYMBOL_MISMATCH"
        assert len(drv.fetch_open_orders("saxo-paper-1")) == 1

        # 4. Amend resting BUY LIMIT to 241.00 (>= ask 240.00) -> immediate FILLED at 240.00
        amend_cross = drv.send_single_write(
            _grant_for(drv, account_id="saxo-paper-1"),
            "amend_order",
            AmendOrderRequest(
                symbol="Stock:211",
                order_id=lim_oid,
                new_price=Decimal("241.00"),
            ),
        )
        assert amend_cross.status == WriteStatus.SENT
        assert amend_cross.order is not None
        assert amend_cross.order.status == OrderLifecycleStatus.FILLED
        assert amend_cross.order.avg_fill_price == Decimal("240.00")
        assert len(drv.fetch_open_orders("saxo-paper-1")) == 0
        fills_now, _cur = drv.fetch_fills("saxo-paper-1")
        assert len(fills_now) == 1 and fills_now[0].price == Decimal("240.00")
        assert any(isinstance(e, FillSnapshot) for e in emitted_events)

        # 5. Two-stage STOP_LIMIT: stop_price=245.00, limit price=245.50
        sl_out = drv.send_single_write(
            _grant_for(drv, account_id="saxo-paper-1", client_order_id="paper-sl-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                stop_price=Decimal("245.00"),
                price=Decimal("245.50"),
                client_order_id="paper-sl-1",
            ),
        )
        assert sl_out.status == WriteStatus.SENT
        assert sl_out.order is not None
        assert sl_out.order.status == OrderLifecycleStatus.OPEN
        sl_oid = sl_out.order.order_id

        # Market gaps up to ask=247.00 (> stop 245.00 AND > limit 245.50): triggers, does NOT fill!
        drv.seed_ticker(
            TickerSnapshot(
                route="SAXO___STK",
                symbol="Stock:211",
                last_price=Decimal("247.00"),
                bid_price=Decimal("246.90"),
                ask_price=Decimal("247.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        resting_sl = drv.get_order("saxo-paper-1", "Stock:211", order_id=sl_oid)
        assert resting_sl is not None
        assert resting_sl.status == OrderLifecycleStatus.OPEN
        assert resting_sl.venue_extensions.get("stop_triggered") is True

        # Subsequent pullback to ask=245.20 (<= limit 245.50) fills at 245.20
        drv.seed_ticker(
            TickerSnapshot(
                route="SAXO___STK",
                symbol="Stock:211",
                last_price=Decimal("245.20"),
                bid_price=Decimal("245.10"),
                ask_price=Decimal("245.20"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        filled_sl = drv.get_order("saxo-paper-1", "Stock:211", order_id=sl_oid)
        assert filled_sl is not None
        assert filled_sl.status == OrderLifecycleStatus.FILLED
        assert filled_sl.avg_fill_price == Decimal("245.20")


def test_ocr05_borrowed_feed_lifecycle_bounded_bars_cache_and_natural_fill_cursor(
    saxo_router: SaxoMockRouter,
) -> None:
    """OCR-05: Preserve borrowed feed on close, bound _bars LRU, and sort LogId naturally."""
    from types import SimpleNamespace

    m = build_manifest()
    stk_desc = m.routes["SAXO___STK"]

    # 1. Borrowed feed remains connected after driver.close(), while owned feed disconnects
    shared_feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        transport=saxo_router.sync_transport,
    )
    try:
        drv_borrowed = SaxoLiveRouteDriver(
            manifest=m,
            descriptor=stk_desc,
            feed=shared_feed,
        )
        drv_borrowed.close()
        assert shared_feed.is_connected() is True
    finally:
        shared_feed.disconnect()

    drv_owned = SaxoLiveRouteDriver(
        manifest=m,
        descriptor=stk_desc,
        route_config=SimpleNamespace(environment="simulation", options={}),
    )
    owned_feed = drv_owned.raw_target()
    assert isinstance(owned_feed, SaxoRequestDataStock)
    drv_owned.close()
    assert owned_feed.is_connected() is False

    # 2. Bounded _bars LRU cache (capped at 512 entries)
    with SaxoLiveRouteDriver(manifest=m, descriptor=stk_desc) as drv_bars:
        for idx in range(1, 560):
            drv_bars.seed_bars(f"Stock:{idx}", "1h", ())
        assert len(drv_bars._bars) == 512
        assert ("Stock:1", "1h") not in drv_bars._bars
        assert ("Stock:559", "1h") in drv_bars._bars

    # 3. Same-millisecond LogId natural numeric ordering ('999999' < '1000000')
    saxo_router.order_activities = {
        "Data": [
            {
                "LogId": "1000000",
                "OrderId": "5008901",
                "Uic": 211,
                "AssetType": "Stock",
                "BuySell": "Buy",
                "Status": "FinalFill",
                "FillAmount": 10,
                "ExecutionPrice": 241.50,
                "ActivityTime": "2026-12-10T10:00:00.123Z",
            },
            {
                "LogId": "999999",
                "OrderId": "5008901",
                "Uic": 211,
                "AssetType": "Stock",
                "BuySell": "Buy",
                "Status": "Fill",
                "FillAmount": 5,
                "ExecutionPrice": 241.00,
                "ActivityTime": "2026-12-10T10:00:00.123Z",
            },
        ]
    }
    remote_feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        transport=saxo_router.sync_transport,
    )
    try:
        with SaxoLiveRouteDriver(
            manifest=m,
            descriptor=stk_desc,
            feed=remote_feed,
        ) as drv_remote:
            all_fills, next_cur = drv_remote.fetch_fills("saxo-sim")
            assert [f.fill_id for f in all_fills] == ["999999", "1000000"]
            assert next_cur is not None and next_cur.endswith(":1000000")

            ms_prefix = next_cur.split(":", 1)[0]
            after_999999, cur2 = drv_remote.fetch_fills(
                "saxo-sim",
                cursor=f"{ms_prefix}:999999",
            )
            assert [f.fill_id for f in after_999999] == ["1000000"]
            assert cur2 == f"{ms_prefix}:1000000"
    finally:
        remote_feed.disconnect()


def test_ocr06_strict_make_order_side_bool_param_rejection_and_async_feed_surface(
    saxo_router: SaxoMockRouter,
) -> None:
    """OCR-06: Reject ambiguous make_order side, bool-as-int params, and verify async_* freeze."""
    from bt_api_saxo.instrument_rules import (
        extract_saxo_tick_size,
        project_single_saxo_instrument_spec,
    )

    assert (
        extract_saxo_tick_size({"Format": {"Decimals": True}}, asset_type="Stock")
        == Decimal("0.01")
    )
    assert project_single_saxo_instrument_spec({"Uic": True, "AssetType": "Stock"}) is None

    feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        client_key="Cf4xZ9kLmNpQ2r==",
        transport=saxo_router.sync_transport,
        async_transport=saxo_router.async_transport,
    )
    try:
        before_wire = len(saxo_router.requests)
        # 1. make_order rejects missing/ambiguous/conflicting side fail-closed
        with pytest.raises(ContractError, match="make_order requires explicit side"):
            feed.make_order("Stock:211", 10, 240.0, order_type="limit")
        with pytest.raises(ContractError, match="make_order requires explicit side"):
            feed.make_order("Stock:211", 10, 240.0, order_type="short-limit")
        with pytest.raises(ContractError, match="side must be 'buy' or 'sell'"):
            feed.make_order("Stock:211", 10, 240.0, order_type="limit", side="hold")
        with pytest.raises(ContractError, match="conflicts with order_type"):
            feed.make_order("Stock:211", 10, 240.0, order_type="sell-limit", side="buy")

        # 2. bool-as-int rejected across integer parameters
        bool_true: Any = True
        with pytest.raises(ContractError, match="must be an integer"):
            feed.search_instruments("AAPL", top=bool_true)
        with pytest.raises(ContractError, match="must be an integer"):
            feed.get_charts("Stock:211", "1h", count=bool_true)
        with pytest.raises(ContractError, match="must be an integer"):
            feed.list_instrument_details([bool_true], ["Stock"])
        with pytest.raises(ContractError, match="at least one AssetType"):
            feed.list_instrument_details([211], [])
        with pytest.raises(ContractError, match="must be an integer"):
            feed.create_infoprice_subscription(
                ["Stock:211"],
                context_id="ctx1",
                reference_id="ref1",
                refresh_rate_ms=bool_true,
            )
        with pytest.raises(ContractError, match="must be an integer"):
            feed.get_closed_positions(top=bool_true)
        with pytest.raises(ContractError, match="must be an integer"):
            feed.get_depth("Stock:211", count=bool_true)
        assert len(saxo_router.requests) == before_wire

        # Explicit hyphenated side works cleanly
        sell_resp = feed.make_order("Stock:211", 10, 242.0, order_type="sell-limit")
        assert sell_resp.get_status() is True

        # 3. Async convenience methods return frozen normalized containers via AsyncHttpEngine
        async def _exercise_async() -> None:
            tk = await feed.async_get_tick("Stock:211")
            dp = await feed.async_get_depth("Stock:211", count=5)
            kl = await feed.async_get_kline("Stock:211", "1h", count=5)
            ei = await feed.async_get_exchange_info("Stock:211")
            bl = await feed.async_get_balance()
            ac = await feed.async_get_account()
            ps = await feed.async_get_position()
            oo = await feed.async_get_open_orders()
            dl = await feed.async_get_deals(count=10)
            mo = await feed.async_make_order(
                "Stock:211",
                12,
                241.0,
                order_type="buy-limit",
                client_order_id="async-coid-1",
            )
            mo_data = mo.get_data()
            assert mo_data and mo_data[0]._frozen is True
            created_oid = mo_data[0].get_order_id()
            qo = await feed.async_query_order("Stock:211", created_oid)
            co = await feed.async_cancel_order("Stock:211", created_oid)
            assert co.get_input_data()["Orders"][0]["OrderId"] == created_oid

            for r in (tk, dp, kl, ei, bl, ac, ps, oo, dl, qo):
                items = r.get_data()
                assert items, f"Expected non-empty normalized data for {r.get_extra_data()}"
                assert all(getattr(item, "_frozen", False) is True for item in items)

        asyncio.run(_exercise_async())
    finally:
        asyncio.run(feed.aclose())


def test_ocr07_to_decimal_dos_guard_cross_symbol_container_isolation_and_bar_close_time(
    saxo_router: SaxoMockRouter,
) -> None:
    """OCR-07: Bound to_decimal DoS, prevent cross-symbol/ID container fallback, set close_time."""
    from bt_api_saxo.containers import (
        SaxoBarData,
        SaxoOrderData,
        SaxoSymbolData,
        SaxoTickerData,
        extract_saxo_order_row,
        extract_saxo_quote_row,
    )
    from bt_api_saxo.normalization import to_decimal

    # 1. to_decimal rejects extreme exponents & >64-char numeric DoS payloads
    with pytest.raises(ContractError, match="exponent out of bounds"):
        to_decimal("1e99999999")
    with pytest.raises(ContractError, match="exponent out of bounds"):
        to_decimal(Decimal("1E+500"))
    with pytest.raises(ContractError, match="64-character maximum"):
        to_decimal("9" * 65)

    # 2. Cross-symbol / cross-ID fallback isolation in quote, symbol, and order extractors
    assert (
        extract_saxo_quote_row(
            {"Data": [{"Uic": 1650, "AssetType": "Stock", "Quote": {"Bid": 430.0}}]},
            target_symbol="Stock:211",
        )
        == {}
    )
    assert (
        extract_saxo_quote_row(
            {"Uic": 1650, "AssetType": "Stock", "Quote": {"Bid": 430.0}},
            target_symbol="Stock:211",
        )
        == {}
    )
    tk_mismatch = SaxoTickerData(
        {"Uic": 1650, "AssetType": "Stock", "Quote": {"Bid": 430.0, "Ask": 430.1}},
        "Stock:211",
        has_been_json_encoded=True,
    ).init_data()
    assert tk_mismatch.get_bid_price() is None

    sym_mismatch = SaxoSymbolData(
        {"Uic": 1650, "AssetType": "Stock", "Symbol": "MSFT:xnas"},
        has_been_json_encoded=True,
        target_uic=211,
    ).init_data()
    assert sym_mismatch.uic is None

    assert (
        extract_saxo_order_row(
            {"OrderId": "5008901", "Uic": 211, "AssetType": "Stock"},
            target_order_id="9999999",
        )
        == ({}, ())
    )
    ord_mismatch = SaxoOrderData(
        {"OrderId": "5008901", "Uic": 211, "AssetType": "Stock", "Amount": 10},
        "Stock:211",
        has_been_json_encoded=True,
        target_order_id="9999999",
    ).init_data()
    assert ord_mismatch.get_order_id() is None

    # 3. SaxoBarData close_time reflects horizon_minutes (both direct and via get_charts)
    bar_1h = SaxoBarData(
        {
            "Time": "2026-12-10T14:00:00.000000Z",
            "Open": 240.0,
            "High": 242.0,
            "Low": 239.5,
            "Close": 241.5,
            "Volume": 1200,
        },
        "Stock:211",
        has_been_json_encoded=True,
        horizon_minutes=60,
    ).init_data()
    assert bar_1h.open_time is not None and bar_1h.close_time is not None
    assert bar_1h.close_time - bar_1h.open_time == pytest.approx(3600.0)

    feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        transport=saxo_router.sync_transport,
    )
    try:
        charts = feed.get_charts("Stock:211", "1h", count=3).get_data()
        assert charts
        b0 = charts[0]
        assert b0.get_close_time() - b0.get_open_time() == pytest.approx(3600.0)
    finally:
        feed.disconnect()


def test_ocr08_ws_frame_uint64_bounds_subscribe_rollback_and_quote_state_reset_purge() -> None:
    """OCR-08: Enforce WS frame uint64/ASCII checks, subscribe rollback, and reset state purge."""
    from bt_api_saxo.websocket import CONTROL_REF_RESET_SUBSCRIPTIONS

    # 1. encode_saxo_ws_frame rejects bool, >uint64, >uint16, non-ASCII, and control chars
    bool_id: Any = True
    with pytest.raises(ContractError, match="uint64"):
        encode_saxo_ws_frame(message_id=bool_id, reference_id="ref_1", payload={})
    with pytest.raises(ContractError, match="uint64"):
        encode_saxo_ws_frame(message_id=1 << 64, reference_id="ref_1", payload={})
    with pytest.raises(ContractError, match="uint16"):
        encode_saxo_ws_frame(message_id=1, reference_id="ref_1", payload={}, reserved=70000)
    with pytest.raises(ContractError, match="ASCII"):
        encode_saxo_ws_frame(message_id=1, reference_id="ref_中文", payload={})
    with pytest.raises(ContractError, match="illegal characters"):
        encode_saxo_ws_frame(message_id=1, reference_id="ref_1\r\n", payload={})

    # 2. subscribe() rolls back uncommitted topic/ref mapping if subscription_sender fails
    attempts = 0
    dispatched: list[tuple[str, str]] = []

    def _flaky_sender(topic: str, ref_id: str) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("Transient REST subscription POST failure")
        dispatched.append((topic, ref_id))

    ws = SaxoMarketStream(
        route="SAXO___STK",
        account_id="saxo-sim",
        subscription_sender=_flaky_sender,
    )
    ws.start()
    try:
        with pytest.raises(RuntimeError, match="Transient REST subscription POST failure"):
            ws.subscribe(["quote:Stock:211"])
        assert ws.reference_id_for_topic("quote:Stock:211") is None

        # Retry succeeds and actually dispatches to sender instead of silently skipping!
        accepted = ws.subscribe(["quote:Stock:211"])
        assert accepted == ("quote:Stock:211",)
        ref = ws.reference_id_for_topic("quote:Stock:211")
        assert ref is not None
        assert dispatched == [("quote:Stock:211", ref)]

        # 3. _resetsubscriptions purges cached delta state and _quote_state_by_ref is bounded
        f1 = encode_saxo_ws_frame(
            message_id=10,
            reference_id=ref,
            payload={"Quote": {"Bid": 240.0, "Ask": 240.2}},
        )
        ws.ingest_binary_message(f1)
        assert ref in ws._quote_state_by_ref

        reset_frame = encode_saxo_ws_frame(
            message_id=11,
            reference_id=CONTROL_REF_RESET_SUBSCRIPTIONS,
            payload=[{"TargetReferenceIds": [ref]}],
        )
        ws.ingest_binary_message(reset_frame)
        assert ref not in ws._quote_state_by_ref

        # Post-reset partial frame with only Bid does NOT inherit stale pre-reset Ask=240.2!
        f2 = encode_saxo_ws_frame(
            message_id=12,
            reference_id=ref,
            payload={"Quote": {"Bid": 241.0}},
        )
        ws.ingest_binary_message(f2)
        events = ws.poll_events().events
        latest_tk = events[-1].payload
        assert isinstance(latest_tk, TickerSnapshot)
        assert latest_tk.bid_price == Decimal("241.0")
        assert latest_tk.ask_price is None

        # LRU bound on _quote_state_by_ref (1024 entries max)
        for idx in range(1100):
            ws._merge_quote_delta_locked(f"ref_bulk_{idx}", {"Quote": {"Bid": 100 + idx}})
        assert len(ws._quote_state_by_ref) == 1024
        assert "ref_bulk_0" not in ws._quote_state_by_ref
    finally:
        ws.stop()


def test_ocr09_ci_workflow_hardening_fx_asset_doc_alignment_and_all_golden_fixtures() -> None:
    """OCR-09: Verify hardened release workflow, FX asset doc alignment, and 15/15 golden JSONs."""
    from pathlib import Path

    from bt_api_base.containers.orders.order import OrderStatus
    from bt_api_base.contracts.models import OrderLifecycleStatus

    from bt_api_saxo.containers import SaxoOrderData
    from bt_api_saxo.direct_write_provider import project_saxo_order_snapshot
    from bt_api_saxo.symbol_codec import SaxoSymbolCodec
    from tests.conftest import GOLDEN_DIR, load_golden

    repo_root = Path(__file__).resolve().parent.parent

    # 1. Verify release.yml supply-chain & least-privilege invariants
    workflow_txt = (repo_root / ".github" / "workflows" / "release.yml").read_text(
        encoding="utf-8"
    )
    assert "persist-credentials: false" in workflow_txt
    assert "pytest -W error::ResourceWarning tests/" in workflow_txt
    assert "PYPI_API_TOKEN" not in workflow_txt

    # 2. Verify non-existent CryptoFx is purged from README and source docstrings
    readme_txt = (repo_root / "README.md").read_text(encoding="utf-8")
    assert "CryptoFx" not in readme_txt
    for py_file in (repo_root / "src" / "bt_api_saxo").rglob("*.py"):
        assert "CryptoFx" not in py_file.read_text(encoding="utf-8"), f"Stale CryptoFx in {py_file}"

    # 3. Exercise place_order_ack.json and place_bracket_and_oco_ack.json + all 16 golden fixtures
    all_goldens = sorted(p.name for p in GOLDEN_DIR.glob("*.json"))
    assert len(all_goldens) == 16
    for g_name in all_goldens:
        loaded = load_golden(g_name)
        assert isinstance(loaded, dict) and loaded

    codec = SaxoSymbolCodec("STK")
    single_ack = load_golden("place_order_ack.json")
    single_ord = SaxoOrderData(single_ack, "Stock:211", has_been_json_encoded=True).freeze()
    assert single_ord.get_order_id() == "5008901"
    assert single_ord.get_client_order_id() == "coid-aapl-001"
    assert single_ord.get_order_status() == OrderStatus.SUBMITTED

    single_snap = project_saxo_order_snapshot(
        single_ack,
        route="SAXO___STK",
        account_id="saxo-sim",
        codec=codec,
        symbol_fallback="Stock:211",
        is_place_ack=True,
    )
    assert single_snap.order_id == "5008901"
    assert single_snap.status == OrderLifecycleStatus.SUBMITTED
    assert single_snap.filled_quantity == Decimal("0")

    combo_ack = load_golden("place_bracket_and_oco_ack.json")
    bracket_snap = project_saxo_order_snapshot(
        combo_ack["bracket_ack"],
        route="SAXO___STK",
        account_id="saxo-sim",
        codec=codec,
        symbol_fallback="Stock:211",
        is_place_ack=True,
    )
    assert bracket_snap.order_id == "5008910"
    assert bracket_snap.venue_extensions["related_order_ids"] == ("5008911", "5008912")

    oco_snap = project_saxo_order_snapshot(
        combo_ack["oco_ack"],
        route="SAXO___STK",
        account_id="saxo-sim",
        codec=codec,
        symbol_fallback="Stock:211",
        is_place_ack=True,
    )
    assert oco_snap.order_id == "5008920"
    assert oco_snap.client_order_id == "coid-oco-tp"
    assert oco_snap.venue_extensions["related_order_ids"] == ("5008920", "5008921")







