"""Tests for Saxo OpenAPI REST feeds, conditional/OCO orders, containers, & binary WebSocket."""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal

import pytest
from bt_api_base.contracts.envelopes import StreamGapNotice
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    MalformedPayloadError,
)
from bt_api_base.contracts.models import (
    BalanceSnapshot,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    TickerSnapshot,
    TimeInForce,
)

from bt_api_saxo.containers import (
    SaxoAccountData,
    SaxoBalanceData,
    SaxoBarData,
    SaxoOrderBookData,
    SaxoOrderData,
    SaxoPositionData,
    SaxoSymbolData,
    SaxoTickerData,
    SaxoTradeData,
)
from bt_api_saxo.feeds import SaxoRequestDataFx, SaxoRequestDataStock
from bt_api_saxo.normalization import build_saxo_place_order_body, resolve_saxo_chart_horizon
from bt_api_saxo.websocket import (
    CONTROL_REF_DISCONNECT,
    CONTROL_REF_HEARTBEAT,
    CONTROL_REF_RESET_SUBSCRIPTIONS,
    SaxoMarketStream,
    decode_saxo_ws_frames,
    encode_saxo_ws_frame,
)
from tests.conftest import SaxoMockRouter


def test_stock_and_fx_rest_feeds_and_immutable_containers(
    saxo_router: SaxoMockRouter,
) -> None:
    asyncio.run(_exercise_stock_and_fx_rest_feeds(saxo_router))


async def _exercise_stock_and_fx_rest_feeds(
    saxo_router: SaxoMockRouter,
) -> None:
    """Verify sync & async REST methods and all 9 frozen/immutable Saxo container types."""
    stk_feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        transport=saxo_router.sync_transport,
        async_transport=saxo_router.async_transport,
    )
    fx_feed = SaxoRequestDataFx(
        environment="simulation",
        access_token="sim_bearer_001",
        transport=saxo_router.sync_transport,
        async_transport=saxo_router.async_transport,
    )
    try:
        # 1. Search instruments & register display symbols (`AAPL:xnas` -> `Stock:211`)
        srch = stk_feed.search_instruments("AAPL", asset_types=["Stock", "FxSpot"])
        assert srch.get_input_data()["Data"][0]["Identifier"] == 211
        assert stk_feed.resolve_symbol("AAPL:xnas") == ("Stock", 211, "Stock:211")

        # 2. Instrument details -> SaxoSymbolData
        det = stk_feed.get_instrument_details("Stock:211")
        sym_items = det.get_data()
        assert det.get_status() is True
        assert isinstance(sym_items[0], SaxoSymbolData)
        assert sym_items[0].get_symbol_name() == "Stock:211"
        assert sym_items[0].get_price_tick() == 0.01
        with pytest.raises(AttributeError):
            sym_items[0].uic = 999  # type: ignore[misc]

        # 3. Stock InfoPrice & Depth -> SaxoTickerData & SaxoOrderBookData
        tick_resp = stk_feed.get_tick("Stock:211")
        tk_item = tick_resp.get_data()[0]
        assert isinstance(tk_item, SaxoTickerData)
        assert tk_item.extract_decimals()["last_price"] == Decimal("242.52")
        assert tk_item.extract_decimals()["bid_price"] == Decimal("242.5")
        assert tk_item.extract_decimals()["ask_price"] == Decimal("242.55")

        depth_resp = stk_feed.get_depth("Stock:211")
        ob_item = depth_resp.get_data()[0]
        assert isinstance(ob_item, SaxoOrderBookData)
        bids, asks = ob_item.extract_decimal_levels()
        assert len(bids) == 3 and len(asks) == 3
        assert bids[0] == (Decimal("242.5"), Decimal("400"))
        assert asks[0] == (Decimal("242.55"), Decimal("300"))

        # 4. FX InfoPrice where `PriceInfoDetails.LastTraded == 0` falls back cleanly to Quote.Mid
        fx_tick = fx_feed.get_tick("FxSpot:21").get_data()[0]
        assert isinstance(fx_tick, SaxoTickerData)
        assert fx_tick.extract_decimals()["last_price"] == Decimal("1.05452")
        assert fx_tick.extract_decimals()["bid_price"] == Decimal("1.05448")
        assert fx_tick.extract_decimals()["ask_price"] == Decimal("1.05456")

        # 5. Charts v3 Stock OHLCV & FX Bid/Ask midpoint OHLC
        assert resolve_saxo_chart_horizon("1m") == 1
        assert resolve_saxo_chart_horizon("1h") == 60
        assert resolve_saxo_chart_horizon("1d") == 1440
        assert resolve_saxo_chart_horizon("1M") == 43200
        bars_stk = stk_feed.get_kline("Stock:211", "1m", count=3).get_data()
        assert len(bars_stk) == 3
        assert isinstance(bars_stk[0], SaxoBarData)
        assert bars_stk[-1].get_close_price() == 242.52
        assert bars_stk[-1].get_volume() == 129800.0

        bars_fx = fx_feed.get_kline("FxSpot:21", "1h", count=2).get_data()
        assert len(bars_fx) == 2
        assert bars_fx[-1].extract_decimals()["close"] == Decimal("1.05452")

        # 6. Balances, Account, Positions, Open Orders, Fills Audit & Async request
        bal_item = stk_feed.get_balance().get_data()[0]
        assert isinstance(bal_item, SaxoBalanceData)
        assert bal_item.get_currency() == "USD"
        acct_item = stk_feed.get_account().get_data()[0]
        assert isinstance(acct_item, SaxoAccountData)
        assert acct_item.get_margin() == 119790.75

        pos_items = stk_feed.get_position().get_data()
        assert len(pos_items) == 2
        assert isinstance(pos_items[0], SaxoPositionData)
        assert pos_items[0].get_position_symbol_name() == "Stock:211"

        ord_items = stk_feed.get_open_orders().get_data()
        assert len(ord_items) >= 3
        assert isinstance(ord_items[0], SaxoOrderData)

        fill_items = stk_feed.get_deals().get_data()
        assert len(fill_items) == 2
        assert isinstance(fill_items[0], SaxoTradeData)
        assert fill_items[0].get_trade_volume() == 60.0

        async_resp = await stk_feed.async_request("get_balances_me")
        assert async_resp.get_input_data()["Currency"] == "USD"

        # 7. Subscription deletion does NOT send April-2026 deprecated `Tag` parameter
        del_sub = stk_feed.delete_context_subscriptions("ctx-sim-001")
        assert del_sub.get_input_data() == {}
        assert "Tag" not in dict(saxo_router.requests[-1].url.params)

        with pytest.raises(CapabilityNotSupportedError):
            stk_feed.cancel_all()
    finally:
        await stk_feed.aclose()
        await fx_feed.aclose()


def test_conditional_stop_limit_trailing_bracket_and_oco_order_builders(
    saxo_router: SaxoMockRouter,
) -> None:
    """Verify official `/trade/v2/orders` payloads for conditional, slave bracket, & OCO orders."""
    # 1. StopLimit: OrderPrice is trigger, StopLimitPrice is limit price
    sl_req = OrderRequest(
        symbol="Stock:211",
        side=OrderSide.SELL,
        order_type=OrderType.STOP_LIMIT,
        quantity=Decimal("25"),
        quantity_unit="shares",
        stop_price=Decimal("238.50"),
        price=Decimal("238.00"),
        time_in_force=TimeInForce.GTC,
        venue_extensions={
            "duration_type": "GoodTillDate",
            "expiration_date_time": "2026-12-31T20:00:00Z",
        },
    )
    sl_body = build_saxo_place_order_body(
        sl_req,
        uic=211,
        asset_type="Stock",
        amount=Decimal("25"),
        account_key="Ak1==",
        external_reference="coid-stoplimit-01",
    )
    assert sl_body["OrderType"] == "StopLimit"
    assert sl_body["OrderPrice"] == 238.5
    assert sl_body["StopLimitPrice"] == 238
    assert sl_body["OrderDuration"] == {
        "DurationType": "GoodTillDate",
        "ExpirationDateTime": "2026-12-31T20:00:00Z",
        "ExpirationDateContainsTime": True,
    }

    # 2. TrailingStopIfTraded
    tr_req = OrderRequest(
        symbol="FxSpot:21",
        side=OrderSide.SELL,
        order_type=OrderType.STOP_MARKET,
        quantity=Decimal("10000"),
        quantity_unit="base",
        stop_price=Decimal("1.0510"),
        venue_extensions={
            "saxo_order_type": "TrailingStopIfTraded",
            "trailing_stop_distance_to_market": "0.0035",
            "trailing_stop_step": "0.0005",
        },
    )
    tr_body = build_saxo_place_order_body(
        tr_req,
        uic=21,
        asset_type="FxSpot",
        amount=Decimal("10000"),
        account_key="Ak1==",
    )
    assert tr_body["OrderType"] == "TrailingStopIfTraded"
    assert tr_body["OrderPrice"] == 1.051
    assert tr_body["TrailingStopDistanceToMarket"] == 0.0035
    assert tr_body["TrailingStopStep"] == 0.0005

    # 3. Master entry order with 2 attached related orders (Take-Profit + Stop-Loss bracket)
    brk_req = OrderRequest(
        symbol="Stock:211",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        quantity=Decimal("10"),
        quantity_unit="shares",
        price=Decimal("240.00"),
        venue_extensions={
            "related_orders": [
                {
                    "order_type": "Limit",
                    "side": "Sell",
                    "amount": "10",
                    "order_price": "255.00",
                },
                {
                    "order_type": "StopIfTraded",
                    "side": "Sell",
                    "amount": "10",
                    "order_price": "232.00",
                },
            ]
        },
    )
    brk_body = build_saxo_place_order_body(
        brk_req,
        uic=211,
        asset_type="Stock",
        amount=Decimal("10"),
        account_key="Ak1==",
    )
    assert len(brk_body["Orders"]) == 2
    assert brk_body["Orders"][0]["OrderType"] == "Limit"
    assert brk_body["Orders"][1]["OrderType"] == "StopIfTraded"

    # 4. Standalone OCO 2-leg root order via REST feed
    oco_req = OrderRequest(
        symbol="Stock:211",
        side=OrderSide.SELL,
        order_type=OrderType.LIMIT,
        quantity=Decimal("10"),
        quantity_unit="shares",
        price=Decimal("250.00"),
        venue_extensions={
            "oco_orders": [
                {
                    "order_type": "Limit",
                    "side": "Sell",
                    "amount": "10",
                    "order_price": "250.00",
                    "external_reference": "oco-leg-tp",
                },
                {
                    "order_type": "StopIfTraded",
                    "side": "Sell",
                    "amount": "10",
                    "order_price": "235.00",
                    "external_reference": "oco-leg-sl",
                },
            ]
        },
    )
    oco_body = build_saxo_place_order_body(
        oco_req, uic=211, asset_type="Stock", amount=Decimal("10"), account_key="Ak1=="
    )
    assert set(oco_body.keys()) == {"Orders"}
    assert len(oco_body["Orders"]) == 2

    feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    try:
        resp = feed.place_order_payload(oco_body, symbol_name="Stock:211")
        sent_json = json.loads(saxo_router.requests[-1].content.decode("utf-8"))
        assert len(sent_json["Orders"]) == 2
        assert len(resp.get_input_data()["Orders"]) == 2
    finally:
        feed.disconnect()


def test_binary_websocket_framing_delta_merge_control_messages_and_reauth(
    saxo_router: SaxoMockRouter,
) -> None:
    """Verify official Saxo little-endian binary WS frames, delta quotes, controls, & PUT reauth."""
    dispatched: list[tuple[str, str]] = []
    stream = SaxoMarketStream(
        route="SAXO___FX",
        account_id="saxo-sim",
        environment="simulation",
        access_token="tok_initial",
        context_id="ctx_ws_001",
        subscription_sender=lambda topic, ref: dispatched.append((topic, ref)),
        reauth_transport=saxo_router.sync_transport,
    )

    with pytest.raises(ContractError, match="before SaxoMarketStream.start"):
        stream.subscribe(["quote:FxSpot:21"])

    stream.start(connect_network=False)
    assert stream.is_healthy is True
    assert "contextId=ctx_ws_001" in stream.build_connect_url()

    accepted = stream.subscribe(
        ["quote:FxSpot:21", "depth:FxSpot:21", "balances", "orders", "positions"]
    )
    assert accepted == ("quote:FxSpot:21", "depth:FxSpot:21", "balances", "orders", "positions")
    assert len(dispatched) == 5

    q_ref = stream.reference_id_for_topic("quote:FxSpot:21") or "ref_0001"
    d_ref = stream.reference_id_for_topic("depth:FxSpot:21") or "ref_0002"
    b_ref = stream.reference_id_for_topic("balances") or "ref_0003"
    o_ref = stream.reference_id_for_topic("orders") or "ref_0004"
    p_ref = stream.reference_id_for_topic("positions") or "ref_0005"

    # Concatenated binary frames: initial quote + partial delta quote (Ask-only update) + depth
    f1 = encode_saxo_ws_frame(
        message_id=101,
        reference_id=q_ref,
        payload={"Uic": 21, "AssetType": "FxSpot", "Quote": {"Bid": 1.05440, "Ask": 1.05450}},
    )
    f2 = encode_saxo_ws_frame(
        message_id=102,
        reference_id=q_ref,
        payload={"Quote": {"Ask": 1.05446}},
    )
    f3 = encode_saxo_ws_frame(
        message_id=103,
        reference_id=d_ref,
        payload={
            "MarketDepth": {
                "Bid": [1.05440, 1.05438],
                "BidSize": [1000000, 2000000],
                "Ask": [1.05446, 1.05449],
                "AskSize": [1000000, 2000000],
            }
        },
    )
    decoded = stream.ingest_binary_message(f1 + f2 + f3)
    assert len(decoded) == 3
    assert stream.last_message_id == 103
    assert "messageId=103" in stream.build_connect_url()

    # Portfolio frames: balance, order, order deletion, position
    f4 = encode_saxo_ws_frame(
        message_id=104,
        reference_id=b_ref,
        payload={
            "Currency": "USD",
            "TotalValue": 100500.0,
            "CashBalance": 100500.0,
            "MarginAvailableForTrading": 95000.0,
            "MarginUsedByOpenPositions": 5500.0,
        },
    )
    f5 = encode_saxo_ws_frame(
        message_id=105,
        reference_id=o_ref,
        payload=[
            {
                "OrderId": "7001",
                "Uic": 21,
                "AssetType": "FxSpot",
                "BuySell": "Buy",
                "OpenOrderType": "Limit",
                "Status": "Working",
                "Amount": 10000,
                "Price": 1.0500,
                "ExternalReference": "ws-coid-1",
            },
            {"OrderId": "7000", "__meta_deleted": True},
        ],
    )
    f6 = encode_saxo_ws_frame(
        message_id=106,
        reference_id=p_ref,
        payload=[
            {
                "PositionBase": {
                    "Uic": 21,
                    "AssetType": "FxSpot",
                    "Amount": 25000,
                    "OpenPrice": 1.0520,
                },
                "PositionView": {"CurrentPrice": 1.0544, "ProfitLossOnTrade": 60.0},
            }
        ],
    )
    stream.ingest_binary_message(f4 + f5 + f6)

    # Control frames: _heartbeat (permanently disabled ref), _resetsubscriptions, _disconnect
    hb = encode_saxo_ws_frame(
        message_id=107,
        reference_id=CONTROL_REF_HEARTBEAT,
        payload=[
            {
                "ReferenceId": CONTROL_REF_HEARTBEAT,
                "Heartbeats": [
                    {
                        "OriginatingReferenceId": q_ref,
                        "Reason": "SubscriptionPermanentlyDisabled",
                    }
                ],
            }
        ],
    )
    rst = encode_saxo_ws_frame(
        message_id=108,
        reference_id=CONTROL_REF_RESET_SUBSCRIPTIONS,
        payload={"TargetReferenceIds": [o_ref]},
    )
    stream.ingest_binary_message(hb + rst)
    assert stream.permanently_disabled_reference_ids == (q_ref,)
    assert o_ref in stream.pending_reset_reference_ids

    # Reauthorize stream token via `PUT .../streaming/ws/authorize?contextid=ctx_ws_001`
    status_code = stream.reauthorize("tok_fresh_002")
    assert status_code == 202

    disc = encode_saxo_ws_frame(
        message_id=109,
        reference_id=CONTROL_REF_DISCONNECT,
        payload={},
    )
    stream.ingest_binary_message(disc)
    assert stream.is_healthy is False

    page = stream.poll_events(after_sequence=0, limit=50)
    assert page.recovery_required is True
    payloads = [ev.payload for ev in page.events]
    tickers = [p for p in payloads if isinstance(p, TickerSnapshot)]
    # Second merged delta retained Bid=1.05440 while updating Ask=1.05446!
    assert tickers[1].bid_price == Decimal("1.0544")
    assert tickers[1].ask_price == Decimal("1.05446")
    assert any(isinstance(p, OrderBookSnapshot) for p in payloads)
    assert any(isinstance(p, BalanceSnapshot) for p in payloads)
    assert any(
        isinstance(p, OrderSnapshot) and p.status == OrderLifecycleStatus.CANCELED for p in payloads
    )
    assert any(isinstance(p, PositionSnapshot) and p.quantity == Decimal("25000") for p in payloads)
    assert sum(1 for p in payloads if isinstance(p, StreamGapNotice)) == 2

    # Truncated binary frame raises MalformedPayloadError
    with pytest.raises(MalformedPayloadError):
        decode_saxo_ws_frames(b"\x01\x02\x03")
    stream.stop()
