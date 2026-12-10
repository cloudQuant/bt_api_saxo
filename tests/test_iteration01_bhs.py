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


def test_bhs07_paper_short_collateral_mtm_equity_and_amend_validation() -> None:
    """BHS-07: Paper short sales lock collateral (no phantom cash), revalue MTM, & check amend."""
    from dataclasses import dataclass, field
    from datetime import UTC, datetime
    from decimal import Decimal

    from bt_api_base.contracts.models import (
        AmendOrderRequest,
        OrderRequest,
        OrderSide,
        OrderType,
        TickerSnapshot,
    )
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

    from bt_api_saxo.live_route_driver import SaxoLiveRouteDriver
    from bt_api_saxo.manifest import build_manifest

    @dataclass
    class _PaperCfg:
        account_id: str = "saxo-paper"
        environment: str = "simulation"
        write_enabled: bool = True
        credentials: dict[str, str] = field(default_factory=dict)
        options: dict[str, str] = field(
            default_factory=lambda: {
                "execution_backend": "local_paper",
                "initial_equity": "10000",
            }
        )

    def _pgrant(drv: SaxoLiveRouteDriver, coid: str) -> WriteAdmissionGrant:
        nat = drv.reserve_native_identity(account_id="saxo-paper", client_order_id=coid)
        return WriteAdmissionGrant(
            intent_id=f"intent-{coid}",
            route=drv.descriptor.route_key,
            session_generation=drv.current_session_generation(),
            native_identity=nat,
        )

    manifest = build_manifest()
    with SaxoLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["SAXO___STK"],
        route_config=_PaperCfg(),
    ) as drv:
        drv.seed_ticker(
            TickerSnapshot(
                route="SAXO___STK",
                symbol="Stock:211",
                last_price=Decimal("200.00"),
                bid_price=Decimal("200.00"),
                ask_price=Decimal("200.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        # 1. Naked short exceeding free cash (100 shares * 200 = 20000 > 10000) rejected
        over_short = drv.send_single_write(
            _pgrant(drv, "short-too-big"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("100"),
                quantity_unit="shares",
                client_order_id="short-too-big",
            ),
        )
        assert over_short.status == WriteStatus.DEFINITE_REJECT
        assert over_short.error_code == "InsufficientFunds"

        # 2. Short 10 shares @ 200 locks 2000 collateral (available=8000, total equity=10000)
        ok_short = drv.send_single_write(
            _pgrant(drv, "short-10"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
                client_order_id="short-10",
            ),
        )
        assert ok_short.status == WriteStatus.SENT
        bal_entry = drv.fetch_balances("saxo-paper")[0]
        assert bal_entry.available == Decimal("8000")
        assert bal_entry.total == Decimal("10000")

        # 3. Price drops from 200 -> 185: short unrealized PnL = +150, total equity = 10150
        drv.seed_ticker(
            TickerSnapshot(
                route="SAXO___STK",
                symbol="Stock:211",
                last_price=Decimal("185.00"),
                bid_price=Decimal("185.00"),
                ask_price=Decimal("185.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        pos = drv.fetch_positions("saxo-paper")[0]
        assert pos.position_side == "SHORT"
        assert pos.unrealized_pnl == Decimal("150")
        acct_mtm = drv.get_account_summary("saxo-paper")
        assert acct_mtm.equity == Decimal("10150")
        assert acct_mtm.used_margin == Decimal("2000")

        # 4. Cover 10 short @ 185 -> realized +150, flat position, available=10150, equity=10150
        cover_out = drv.send_single_write(
            _pgrant(drv, "cover-10"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
                client_order_id="cover-10",
            ),
        )
        assert cover_out.status == WriteStatus.SENT
        assert drv.fetch_positions("saxo-paper") == ()
        bal_flat = drv.fetch_balances("saxo-paper")[0]
        assert bal_flat.available == Decimal("10150")
        assert bal_flat.total == Decimal("10150")

        # 5. Resting order amend enforces tick_size & lot_size rules
        rest_out = drv.send_single_write(
            _pgrant(drv, "rest-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("170.00"),
                client_order_id="rest-1",
            ),
        )
        assert rest_out.status == WriteStatus.SENT
        bad_tick_amend = drv.send_single_write(
            _pgrant(drv, "amend-bad-tick"),
            "amend_order",
            AmendOrderRequest(
                symbol="Stock:211",
                client_order_id="rest-1",
                new_price=Decimal("170.004"),
            ),
        )
        assert bad_tick_amend.status == WriteStatus.DEFINITE_REJECT
        assert bad_tick_amend.error_code == "PriceNotInTickSizeIncrements"

        bad_lot_amend = drv.send_single_write(
            _pgrant(drv, "amend-bad-lot"),
            "amend_order",
            AmendOrderRequest(
                symbol="Stock:211",
                client_order_id="rest-1",
                new_quantity=Decimal("2.5"),
                quantity_unit="shares",
            ),
        )
        assert bad_lot_amend.status == WriteStatus.DEFINITE_REJECT
        assert bad_lot_amend.error_code == "AmountBelowMinimumLotSize"


def test_bhs08_thread_safety_codec_session_adapter_and_oauth_refresh_serialization() -> None:
    """BHS-08: Verify concurrent display-symbol registration & single-use OAuth refresh locking."""
    import threading
    import urllib.parse
    from concurrent.futures import ThreadPoolExecutor

    import httpx

    from bt_api_saxo.symbol_codec import SaxoSymbolCodec
    from bt_api_saxo.typed_ports import SaxoAccountSessionAdapter

    # 1. Concurrent register_display_symbol + to_canonical_symbol / to_instrument_id
    codec = SaxoSymbolCodec("STK")
    codec.register_display_symbol("AAPL:xnas", "Stock:211")

    def _codec_worker(idx: int) -> str:
        for step in range(25):
            uic = 1000 + idx * 30 + step
            sym = f"SYM{idx}_{step}:xnas"
            codec.register_display_symbol(sym, f"Stock:{uic}")
            assert codec.to_canonical_symbol(sym) == f"Stock:{uic}"
            assert codec.to_instrument_id("AAPL:xnas").conid == 211
        return "ok"

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_codec_worker, range(8)))
    assert results == ["ok"] * 8

    # 2. Single-use rotating refresh_token transport: concurrent refresh_and_bump must serialize!
    tok_lock = threading.Lock()
    active_rt = ["rt_step_0"]
    seq = [0]

    def _rotating_oauth_handler(request: httpx.Request) -> httpx.Response:
        form = dict(urllib.parse.parse_qsl(request.content.decode("utf-8")))
        with tok_lock:
            if form.get("refresh_token") != active_rt[0]:
                return httpx.Response(400, json={"error": "invalid_grant"})
            seq[0] += 1
            next_rt = f"rt_step_{seq[0]}"
            next_at = f"at_step_{seq[0]}"
            active_rt[0] = next_rt
            return httpx.Response(
                200,
                json={
                    "access_token": next_at,
                    "token_type": "bearer",
                    "expires_in": 1200,
                    "refresh_token": next_rt,
                    "refresh_token_expires_in": 3600,
                },
            )

    rotating_transport = httpx.MockTransport(_rotating_oauth_handler)
    feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="at_step_0",
        refresh_token="rt_step_0",
        app_key="app_01",
        app_secret="sec_01",
        transport=rotating_transport,
        auth_transport=rotating_transport,
    )
    adapter = SaxoAccountSessionAdapter(feed)
    try:
        with ThreadPoolExecutor(max_workers=6) as pool:
            outcomes = list(pool.map(lambda _: adapter.refresh_and_bump(), range(6)))
        assert outcomes == [True] * 6
        assert adapter.session_generation() == 7
        assert feed.refresh_token == "rt_step_6"
        assert feed.access_token == "at_step_6"
    finally:
        feed.disconnect()


def test_bhs09_container_zero_volume_decimal_caching_server_time_and_trade_coid() -> None:
    """BHS-09: Preserve 0.0 volume, cache frozen Decimals, set book server_time & trade coid."""
    from decimal import Decimal

    from bt_api_saxo.containers import SaxoOrderBookData, SaxoTickerData, SaxoTradeData
    from tests.conftest import load_golden

    # 1. Market-open 0.0 Volume & LastTradedSize preserved as Decimal('0.0') on frozen TickerData
    tk_payload = load_golden("infoprice_stock.json")
    tk_payload["PriceInfoDetails"]["Volume"] = 0.0
    tk_payload["PriceInfoDetails"]["LastTradedSize"] = 0
    tk = SaxoTickerData(tk_payload, "Stock:211", "STK", has_been_json_encoded=True)
    tk.freeze()
    assert tk.is_frozen() is True
    decs = tk.extract_decimals()
    assert decs["volume"] == Decimal("0.0")
    assert decs["last_size"] == Decimal("0")
    # Returned dict copy cannot mutate frozen cached decimals
    decs["volume"] = Decimal("999")
    assert tk.extract_decimals()["volume"] == Decimal("0.0")

    # 2. SaxoOrderBookData preserves LastUpdated server_time & freeze-safe cached Decimal levels
    fx_depth = load_golden("infoprice_fx_depth.json")
    ob = SaxoOrderBookData(fx_depth, "FxSpot:21", "FX", has_been_json_encoded=True)
    ob.freeze()
    assert ob.is_frozen() is True
    srv_ts = ob.get_server_time()
    assert srv_ts is not None and srv_ts > 0
    bids, asks = ob.extract_decimal_levels()
    assert len(bids) == 3 and len(asks) == 3
    assert bids[0][0] < asks[0][0]

    # 3. SaxoTradeData extracts ExternalReference -> client_order_id and freeze-safe get_all_data()
    acts = load_golden("order_activities_and_errors.json")["order_activities"]
    tr = SaxoTradeData(acts, "Stock:211", "STK", has_been_json_encoded=True)
    tr.freeze()
    assert tr.is_frozen() is True
    assert tr.get_client_order_id() == "coid-fill-001"
    assert tr.get_all_data()["client_order_id"] == "coid-fill-001"


def test_bhs10_ci_workflow_least_privilege_and_gitignore_secret_hygiene() -> None:
    """BHS-10: Verify least-privilege CI workflow and secret hygiene .gitignore rules."""
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[1]
    ci_file = repo_root / ".github" / "workflows" / "ci.yml"
    gitignore_file = repo_root / ".gitignore"

    assert ci_file.is_file()
    ci_text = ci_file.read_text(encoding="utf-8")
    assert "permissions:\n  contents: read" in ci_text
    assert "persist-credentials: false" in ci_text
    assert '"3.11"' in ci_text and '"3.12"' in ci_text
    assert "ruff check --no-cache src tests" in ci_text
    assert "mypy --config-file pyproject.toml src/bt_api_saxo tests" in ci_text
    assert "pytest -W error::ResourceWarning tests/" in ci_text

    gi_text = gitignore_file.read_text(encoding="utf-8")
    for pattern in (".env.*", "*.pem", "*.key", "*secret*.json", "!tests/golden/*.json"):
        assert pattern in gi_text






