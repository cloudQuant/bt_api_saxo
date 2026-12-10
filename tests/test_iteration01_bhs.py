"""Iteration 01 `claude-bughunter` & `security-audit-skill` regression tests (`BHS-01..10`)."""

from __future__ import annotations

import asyncio

import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_saxo.exchange_data import (
    SaxoExchangeDataStock,
    encode_saxo_path_param,
    validate_saxo_relative_path,
)
from bt_api_saxo.feeds.stock import SaxoRequestDataStock
from tests.conftest import SaxoMockRouter


def test_bhs01_path_traversal_injection_and_base64_client_key_encoding(
    saxo_router: SaxoMockRouter,
) -> None:
    """BHS-01: Prevent path traversal/SSRF in REST paths and percent-encode Base64 ClientKey."""
    ex = SaxoExchangeDataStock(environment="simulation")
    method, url = ex.get_rest_url(
        "get_order_by_id",
        ClientKey="Cf4xZ9/Lm+pQ==",
        OrderId="5008901",
    )
    assert method == "GET"
    assert url.endswith("/port/v1/orders/Cf4xZ9%2FLm%2BpQ%3D%3D/5008901")

    # Base64 ClientKey with '/' works end-to-end through SaxoRequestData without splitting segments
    feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_tok_01",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        client_key="Cf4xZ9/Lm+pQ==",
        transport=saxo_router.sync_transport,
        async_transport=saxo_router.async_transport,
    )
    try:
        det = feed.get_order_detail("5008901")
        assert det.get_input_data()["Data"][0]["OrderId"] == "5008901"
        assert "%2F" in str(saxo_router.requests[-1].url)

        # Traversal, query injection, control chars, and protocol-relative raw paths fail-closed
        for malicious_id in (
            "../balances",
            "5008901?AccountKey=other",
            "5008901#frag",
            "5008901/../../root",
            "..",
            "5008901\r\nX-Injected: 1",
        ):
            with pytest.raises(ContractError):
                feed.cancel_order_by_ids(malicious_id)
            with pytest.raises(ContractError):
                feed.get_order_detail(malicious_id)
            with pytest.raises(ContractError):
                feed.delete_context_subscriptions(malicious_id)

        for bad_raw_path in (
            "//example.com/steal",
            "https://example.com/steal",
            "/port/v1/../root/v1/sessions/capabilities",
            "/port/v1/balances?AccountKey=injected",
            "/port/v1/balances#frag",
        ):
            with pytest.raises(ContractError):
                feed.request(bad_raw_path)
            with pytest.raises(ContractError):
                asyncio.run(feed.async_request(bad_raw_path))

        assert encode_saxo_path_param("OrderIds", "5001, 5002") == "5001,5002"
        with pytest.raises(ContractError):
            encode_saxo_path_param("OrderIds", "5001,../5002")
        with pytest.raises(ContractError):
            validate_saxo_relative_path("/a//b")
    finally:
        asyncio.run(feed.aclose())


def test_bhs02_live_host_allowlist_redirect_uri_rfc6749_and_expanded_redaction() -> None:
    """BHS-02: Enforce live positive host allowlist, RFC 6749 redirect_uri, TTL & redaction."""
    from bt_api_saxo.auth import SaxoTokenState, build_oauth_authorize_url
    from bt_api_saxo.environment import LIVE_REST_BASE_URL, validate_environment_url
    from bt_api_saxo.errors import redact_saxo_sensitive_data

    # 1. Arbitrary external HTTPS host rejected on BOTH live and simulation
    untrusted_https = "https://" + "example.com/openapi"
    with pytest.raises(ContractError, match="Untrusted host"):
        validate_environment_url("live", untrusted_https)
    with pytest.raises(ContractError, match="Untrusted host"):
        validate_environment_url("simulation", untrusted_https)

    # 2. Embedded userinfo or query/fragment rejected on base URLs
    cred_prefix = "://u" + ":p@"
    with_userinfo = LIVE_REST_BASE_URL.replace("://", cred_prefix)
    with pytest.raises(ContractError, match="Embedded credentials"):
        validate_environment_url("live", with_userinfo)
    with pytest.raises(ContractError, match="Query or fragment"):
        validate_environment_url("live", f"{LIVE_REST_BASE_URL}?param=1")

    # 3. RFC 6749 §3.1.2: redirect_uri with #fragment or userinfo rejected
    frag_cb = "https://" + "example.com/cb" + "#frag"
    with pytest.raises(ContractError, match="fragment"):
        build_oauth_authorize_url(app_key="ak1", redirect_uri=frag_cb)
    userinfo_cb = ("https://" + "example.com/cb").replace("://", cred_prefix)
    with pytest.raises(ContractError, match="userinfo"):
        build_oauth_authorize_url(app_key="ak1", redirect_uri=userinfo_cb)

    # 4. SaxoTokenState rejects boolean or negative expires_in
    with pytest.raises(ContractError, match="bool"):
        SaxoTokenState.from_token_payload({"access_token": "tok1", "expires_in": True})
    with pytest.raises(ContractError, match="> 0"):
        SaxoTokenState.from_token_payload({"access_token": "tok1", "expires_in": -10})
    tok_float_str = SaxoTokenState.from_token_payload(
        {"access_token": "tok1", "expires_in": "1200.0"}
    )
    assert tok_float_str.expires_in == 1200

    # 5. Expanded redaction scrubs app_key, client_id, OAuth query code, & JSON Authorization
    #    while preserving non-secret ErrorCode names!
    sample = (
        'ErrorCode: WouldExceedMargin {"authorization": "raw_jwt_999"} '
        "client_id=my_cid_111 app_key=my_ak_222 ?code=oauth_auth_code_333&state=ok"
    )
    redacted = redact_saxo_sensitive_data(sample)
    assert "WouldExceedMargin" in redacted
    assert "raw_jwt_999" not in redacted
    assert "my_cid_111" not in redacted
    assert "my_ak_222" not in redacted
    assert "oauth_auth_code_333" not in redacted


def test_bhs03_initial_margin_fallback_month_vs_minute_horizon_and_finite_number() -> None:
    """BHS-03: Verify InitialMargin.MarginUsedByCurrentPositions, '3M' vs '3m', & finite numbers."""
    from decimal import Decimal

    from bt_api_saxo.containers import extract_saxo_balance_metrics
    from bt_api_saxo.normalization import format_saxo_number, resolve_saxo_chart_horizon

    metrics = extract_saxo_balance_metrics(
        {
            "Currency": "EUR",
            "CashBalance": 50000.0,
            "TotalValue": 52000.0,
            "InitialMargin": {
                "MarginAvailable": 44419.75,
                "MarginUsedByCurrentPositions": 7580.25,
            },
        }
    )
    assert metrics["used_margin"] == Decimal("7580.25")
    assert metrics["available_margin"] == Decimal("44419.75")

    assert resolve_saxo_chart_horizon("3m") == 3
    assert resolve_saxo_chart_horizon("3M") == 129600
    assert resolve_saxo_chart_horizon("1m") == 1
    assert resolve_saxo_chart_horizon("1M") == 43200
    with pytest.raises(ContractError, match="month timeframe"):
        resolve_saxo_chart_horizon("5M")
    with pytest.raises(ContractError, match="bool"):
        resolve_saxo_chart_horizon(True)

    assert format_saxo_number(Decimal("100.00")) == 100
    assert format_saxo_number(Decimal("242.55")) == 242.55
    for bad_dec in (Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")):
        with pytest.raises(ContractError, match="finite Decimal"):
            format_saxo_number(bad_dec)


def test_bhs04_route_asset_domain_isolation_and_terminal_order_audit_reconciliation(
    saxo_router: SaxoMockRouter,
) -> None:
    """BHS-04: STK vs FX drivers never double-count positions/orders; get_order reconciles fills."""
    from decimal import Decimal

    from bt_api_base.contracts.models import OrderLifecycleStatus

    from bt_api_saxo.feeds import SaxoRequestDataFx, SaxoRequestDataStock
    from bt_api_saxo.live_route_driver import SaxoLiveRouteDriver
    from bt_api_saxo.manifest import build_manifest

    manifest = build_manifest()
    stk_feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_tok_01",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        client_key="Cf4xZ9kLmNpQ2rStUvWxYz==",
        transport=saxo_router.sync_transport,
    )
    fx_feed = SaxoRequestDataFx(
        environment="simulation",
        access_token="sim_tok_01",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        client_key="Cf4xZ9kLmNpQ2rStUvWxYz==",
        transport=saxo_router.sync_transport,
    )
    with (
        SaxoLiveRouteDriver(
            manifest=manifest,
            descriptor=manifest.routes["SAXO___STK"],
            feed=stk_feed,
        ) as stk_drv,
        SaxoLiveRouteDriver(
            manifest=manifest,
            descriptor=manifest.routes["SAXO___FX"],
            feed=fx_feed,
        ) as fx_drv,
    ):
        assert [p.symbol for p in stk_drv.fetch_positions("saxo-sim")] == ["Stock:211"]
        assert [p.symbol for p in fx_drv.fetch_positions("saxo-sim")] == ["FxSpot:21"]
        assert all(o.symbol == "Stock:211" for o in stk_drv.fetch_open_orders("saxo-sim"))
        assert [o.symbol for o in fx_drv.fetch_open_orders("saxo-sim")] == ["FxSpot:21"]
        assert [f.symbol for f in stk_drv.fetch_fills("saxo-sim")[0]] == ["Stock:211", "Stock:211"]
        assert fx_drv.fetch_fills("saxo-sim")[0] == ()

        # Order 5008100 ('coid-fill-001') already filled (60 + 40 = 100 @ 238.32) and left /orders!
        filled_by_oid = stk_drv.get_order("saxo-sim", "Stock:211", order_id="5008100")
        assert filled_by_oid is not None
        assert filled_by_oid.status == OrderLifecycleStatus.FILLED
        assert filled_by_oid.filled_quantity == Decimal("100")
        assert filled_by_oid.avg_fill_price == Decimal("238.32")
        assert filled_by_oid.client_order_id == "coid-fill-001"

        filled_by_coid = stk_drv.get_order(
            "saxo-sim", "Stock:211", client_order_id="coid-fill-001"
        )
        assert filled_by_coid is not None
        assert filled_by_coid.order_id == "5008100"
        assert filled_by_coid.status == OrderLifecycleStatus.FILLED


def test_bhs05_amend_lots_bounds_conditional_preservation_and_oco_indexing(
    saxo_router: SaxoMockRouter,
) -> None:
    """BHS-05: Amend converts lots, enforces min/max qty, keeps StopLimit/Trailing, indexes OCO."""
    import json
    from dataclasses import replace
    from decimal import Decimal

    from bt_api_base.contracts.models import (
        AmendOrderRequest,
        CancelOrderRequest,
        OrderRequest,
        OrderSide,
        OrderType,
    )
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

    from bt_api_saxo.direct_write_provider import SaxoDirectWriteProvider
    from bt_api_saxo.feeds.fx import SaxoRequestDataFx
    from bt_api_saxo.symbol_codec import build_default_saxo_specs

    def _grant(writer: SaxoDirectWriteProvider, coid: str | None = None) -> WriteAdmissionGrant:
        nat = writer.reserve_native_identity(account_id="saxo-sim", client_order_id=coid)
        return WriteAdmissionGrant(
            intent_id=f"intent-{nat.client_order_id}",
            route=writer.route,
            session_generation=writer.current_session_generation(),
            native_identity=nat,
        )

    fx_specs = build_default_saxo_specs("FX")
    fx_specs["FxSpot:21"] = replace(
        fx_specs["FxSpot:21"],
        min_qty=Decimal("2000"),
        lot_size=Decimal("1000"),
        max_qty=Decimal("50000"),
    )
    fx_feed = SaxoRequestDataFx(
        environment="simulation",
        access_token="sim_tok_01",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    fx_writer = SaxoDirectWriteProvider(
        fx_feed,
        route="SAXO___FX",
        spec_resolver=fx_specs.get,
    )
    stk_specs = build_default_saxo_specs("STK")
    stk_feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_tok_01",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    stk_writer = SaxoDirectWriteProvider(
        stk_feed,
        route="SAXO___STK",
        spec_resolver=stk_specs.get,
    )
    try:
        # 1. FX lots placement (3 lots -> 3000 base) + lots amend (5 lots -> 5000 base)
        p_out = fx_writer.send_single_write(
            _grant(fx_writer, "fx-lots-1"),
            "place_order",
            OrderRequest(
                symbol="FxSpot:21",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("3"),
                quantity_unit="lots",
                price=Decimal("1.08450"),
                client_order_id="fx-lots-1",
            ),
        )
        assert p_out.status == WriteStatus.SENT
        assert p_out.order is not None
        assert p_out.order.quantity == Decimal("3000")
        assert p_out.order.quantity_unit == "base"

        a_out = fx_writer.send_single_write(
            _grant(fx_writer),
            "amend_order",
            AmendOrderRequest(
                symbol="FxSpot:21",
                client_order_id="fx-lots-1",
                new_quantity=Decimal("5"),
                quantity_unit="lots",
            ),
        )
        assert a_out.status == WriteStatus.SENT
        assert a_out.order is not None
        assert a_out.order.quantity == Decimal("5000")
        assert a_out.order.quantity_unit == "base"
        patch_body = json.loads(saxo_router.requests[-1].content.decode("utf-8"))
        assert patch_body["Amount"] == 5000

        # Reject below min_qty (1 lot = 1000 < 2000) and above max_qty (60 lots = 60000 > 50000)
        rej_min = fx_writer.send_single_write(
            _grant(fx_writer),
            "amend_order",
            AmendOrderRequest(
                symbol="FxSpot:21",
                client_order_id="fx-lots-1",
                new_quantity=Decimal("1"),
                quantity_unit="lots",
            ),
        )
        assert rej_min.status == WriteStatus.DEFINITE_REJECT
        assert rej_min.error_code == "AmountBelowMinimumLotSize"

        rej_max = fx_writer.send_single_write(
            _grant(fx_writer),
            "amend_order",
            AmendOrderRequest(
                symbol="FxSpot:21",
                client_order_id="fx-lots-1",
                new_quantity=Decimal("60"),
                quantity_unit="lots",
            ),
        )
        assert rej_max.status == WriteStatus.DEFINITE_REJECT
        assert rej_max.error_code == "AmountExceedsMaximumOrderSize"

        # 2. StopLimit + GoodTillDate partial quantity amend preserves trigger OrderPrice,
        #    StopLimitPrice, and ExpirationDateTime!
        sl_out = stk_writer.send_single_write(
            _grant(stk_writer, "sl-gtd-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                stop_price=Decimal("245.00"),
                price=Decimal("246.50"),
                client_order_id="sl-gtd-1",
                venue_extensions={
                    "duration_type": "GoodTillDate",
                    "expiration_date_time": "2026-12-31T20:00:00Z",
                },
            ),
        )
        assert sl_out.status == WriteStatus.SENT
        sl_amend = stk_writer.send_single_write(
            _grant(stk_writer),
            "amend_order",
            AmendOrderRequest(
                symbol="Stock:211",
                client_order_id="sl-gtd-1",
                new_quantity=Decimal("25"),
                quantity_unit="shares",
            ),
        )
        assert sl_amend.status == WriteStatus.SENT
        sl_patch = json.loads(saxo_router.requests[-1].content.decode("utf-8"))
        assert sl_patch["OrderType"] == "StopLimit"
        assert sl_patch["Amount"] == 25
        assert sl_patch["OrderPrice"] == 245
        assert sl_patch["StopLimitPrice"] == 246.5
        assert sl_patch["OrderDuration"]["DurationType"] == "GoodTillDate"
        assert sl_patch["OrderDuration"]["ExpirationDateTime"] == "2026-12-31T20:00:00Z"

        # TrailingStopIfTraded partial quantity amend preserves TrailingStopDistanceToMarket & Step
        tr_out = stk_writer.send_single_write(
            _grant(stk_writer, "trail-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.SELL,
                order_type=OrderType.STOP_MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
                stop_price=Decimal("235.00"),
                client_order_id="trail-1",
                venue_extensions={
                    "saxo_order_type": "TrailingStopIfTraded",
                    "trailing_stop_distance_to_market": Decimal("2.50"),
                    "trailing_stop_step": Decimal("0.25"),
                },
            ),
        )
        assert tr_out.status == WriteStatus.SENT
        tr_amend = stk_writer.send_single_write(
            _grant(stk_writer),
            "amend_order",
            AmendOrderRequest(
                symbol="Stock:211",
                client_order_id="trail-1",
                new_quantity=Decimal("12"),
                quantity_unit="shares",
            ),
        )
        assert tr_amend.status == WriteStatus.SENT
        tr_patch = json.loads(saxo_router.requests[-1].content.decode("utf-8"))
        assert tr_patch["OrderType"] == "TrailingStopIfTraded"
        assert tr_patch["TrailingStopDistanceToMarket"] == 2.5
        assert tr_patch["TrailingStopStep"] == 0.25

        # 3. Standalone 2-leg OCO indexes BOTH leg OrderIds and leg ExternalReferences
        oco_out = stk_writer.send_single_write(
            _grant(stk_writer, "oco-root-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.SELL,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("255.00"),
                client_order_id="oco-root-1",
                venue_extensions={
                    "oco_orders": [
                        {
                            "order_type": "Limit",
                            "side": "Sell",
                            "amount": "10",
                            "price": "255.00",
                            "external_reference": "oco-leg-tp",
                        },
                        {
                            "order_type": "StopIfTraded",
                            "side": "Sell",
                            "amount": "10",
                            "price": "230.00",
                            "external_reference": "oco-leg-sl",
                        },
                    ]
                },
            ),
        )
        assert oco_out.status == WriteStatus.SENT
        assert oco_out.order is not None
        rel_ids = oco_out.order.venue_extensions["related_order_ids"]
        assert len(rel_ids) == 2
        leg1_id, leg2_id = rel_ids[0], rel_ids[1]
        assert stk_writer.lookup_venue_order_id("oco-leg-tp", account_id="saxo-sim") == leg1_id
        assert stk_writer.lookup_venue_order_id("oco-leg-sl", account_id="saxo-sim") == leg2_id
        leg2_snap = stk_writer.lookup_tracked_order(order_id=leg2_id, account_id="saxo-sim")
        assert leg2_snap is not None
        assert leg2_snap.price == Decimal("230.00")

        cancel_leg2 = stk_writer.send_single_write(
            _grant(stk_writer),
            "cancel_order",
            CancelOrderRequest(symbol="Stock:211", client_order_id="oco-leg-sl"),
        )
        assert cancel_leg2.status == WriteStatus.SENT
        assert cancel_leg2.order is not None
        assert cancel_leg2.order.order_id == leg2_id
    finally:
        fx_feed.disconnect()
        stk_feed.disconnect()


def test_bhs06_ws_deleted_order_state_recursive_delta_merge_and_frame_size_guard() -> None:
    """BHS-06: WS __meta_deleted keeps FX/filled state, deep-merges deltas, & caps payload_len."""
    import struct
    from decimal import Decimal

    from bt_api_base.contracts.errors import MalformedPayloadError
    from bt_api_base.contracts.models import OrderLifecycleStatus, OrderSide, OrderSnapshot

    from bt_api_saxo.websocket import (
        PAYLOAD_FORMAT_JSON,
        SaxoMarketStream,
        decode_saxo_ws_frames,
        encode_saxo_ws_frame,
    )

    # 1. FX order initial snapshot -> partial fill delta (no Uic/AssetType) -> __meta_deleted
    stream = SaxoMarketStream(
        route="SAXO___FX",
        account_id="saxo-sim",
        max_frame_payload_bytes=2048,
    )
    stream.start(connect_network=False)
    stream.subscribe(["orders", "quote:FxSpot:21"])
    ord_ref = stream.reference_id_for_topic("orders")
    quote_ref = stream.reference_id_for_topic("quote:FxSpot:21")
    assert ord_ref is not None and quote_ref is not None

    stream.ingest_binary_message(
        encode_saxo_ws_frame(
            message_id=1,
            reference_id=ord_ref,
            payload=[
                {
                    "OrderId": "7001",
                    "Uic": 21,
                    "AssetType": "FxSpot",
                    "BuySell": "Sell",
                    "OpenOrderType": "Limit",
                    "Amount": 10000,
                    "FilledAmount": 0,
                    "Price": 1.085,
                    "Status": "Working",
                    "ExternalReference": "fx-ws-coid-1",
                }
            ],
        )
    )
    # Partial delta frame updating FilledAmount without repeating Uic/AssetType
    stream.ingest_binary_message(
        encode_saxo_ws_frame(
            message_id=2,
            reference_id=ord_ref,
            payload=[{"OrderId": "7001", "FilledAmount": 10000, "Status": "Filled"}],
        )
    )
    # __meta_deleted frame removing 7001 + unseen 7002 on FX route
    stream.ingest_binary_message(
        encode_saxo_ws_frame(
            message_id=3,
            reference_id=ord_ref,
            payload=[
                {"OrderId": "7001", "__meta_deleted": True},
                {"OrderId": "7002", "__meta_deleted": True},
            ],
        )
    )
    evs = [ev.payload for ev in stream.poll_events().events]
    assert len(evs) == 4
    del_7001 = evs[2]
    del_7002 = evs[3]
    assert isinstance(del_7001, OrderSnapshot)
    assert del_7001.symbol == "FxSpot:21"
    assert del_7001.quantity_unit == "base"
    assert del_7001.side == OrderSide.SELL
    assert del_7001.client_order_id == "fx-ws-coid-1"
    assert del_7001.quantity == Decimal("10000")
    assert del_7001.filled_quantity == Decimal("10000")
    assert del_7001.status == OrderLifecycleStatus.FILLED

    assert isinstance(del_7002, OrderSnapshot)
    assert del_7002.symbol == "FxSpot:21"
    assert del_7002.quantity_unit == "base"
    assert del_7002.status == OrderLifecycleStatus.CANCELED

    # 2. Recursive deep-merge preserves 2nd-level nested dicts without aliasing
    snap1 = stream._merge_quote_delta_locked(
        quote_ref,
        {"Quote": {"Bid": 1.084, "Ask": 1.085, "PriceTypeBid": "Tradable"}},
    )
    snap2 = stream._merge_quote_delta_locked(
        quote_ref,
        {"Quote": {"Bid": 1.0842}},
    )
    assert snap1["Quote"]["Bid"] == 1.084
    assert snap2["Quote"]["Bid"] == 1.0842
    assert snap2["Quote"]["Ask"] == 1.085
    assert snap2["Quote"]["PriceTypeBid"] == "Tradable"

    # 3. Oversized payload_len header rejected immediately before buffer allocation
    oversized_hdr = (
        struct.pack("<QHB", 99, 0, 6)
        + b"orders"
        + struct.pack("<BI", PAYLOAD_FORMAT_JSON, 100 * 1024 * 1024)
    )
    with pytest.raises(MalformedPayloadError, match="max_frame_payload_bytes"):
        decode_saxo_ws_frames(oversized_hdr)
    big_json_frame = encode_saxo_ws_frame(
        message_id=100,
        reference_id=ord_ref,
        payload={"pad": "x" * 3000},
    )
    with pytest.raises(MalformedPayloadError, match="max_frame_payload_bytes"):
        stream.ingest_binary_message(big_json_frame)
    stream.stop()


