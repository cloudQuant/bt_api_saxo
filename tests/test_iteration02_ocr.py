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
