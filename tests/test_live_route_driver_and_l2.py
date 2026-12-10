"""Tests for `SaxoLiveRouteDriver` (11+ methods), 6 L0 typed ports, local paper, & L2 `BtApi`."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_saxo.environment import LIVE_REST_BASE_URL, SIM_REST_BASE_URL
from bt_api_saxo.feeds import SaxoRequestDataFx, SaxoRequestDataStock
from bt_api_saxo.live_route_driver import SaxoLiveRouteDriver
from bt_api_saxo.manifest import build_manifest
from bt_api_saxo.typed_ports import (
    create_saxo_account_session_port,
    create_saxo_identity_assurance_port,
    create_saxo_market_session_port,
    create_saxo_market_stream_port,
    create_saxo_order_position_evidence_port,
)
from tests.conftest import SaxoMockRouter


@dataclass
class _StubRouteConfig:
    account_id: str = "saxo-sim"
    environment: str = "simulation"
    write_enabled: bool = True
    credentials: dict[str, str] = field(default_factory=dict)
    options: dict[str, str] = field(default_factory=dict)

    def resolve_credentials(self, *, allow_keyring: bool = False) -> dict[str, str]:
        del allow_keyring
        return dict(self.credentials)


def _grant_for_driver(
    driver: SaxoLiveRouteDriver,
    *,
    account_id: str = "saxo-sim",
    client_order_id: str = "coid-drv-01",
) -> WriteAdmissionGrant:
    native = driver.reserve_native_identity(
        account_id=account_id,
        client_order_id=client_order_id,
    )
    return WriteAdmissionGrant(
        intent_id=f"intent-{client_order_id}",
        route=driver.descriptor.route_key,
        session_generation=driver.current_session_generation(),
        native_identity=native,
    )


def test_route_driver_11_plus_methods_and_six_typed_ports_on_stk_and_fx(
    saxo_router: SaxoMockRouter,
) -> None:
    """Exercise all 11+ `RouteDriverPort` methods and 6 L0 typed ports against real wire router."""
    manifest = build_manifest()
    stk_feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_tok_01",
        refresh_token="sim_rt_01",
        app_key="app_01",
        app_secret="sec_01",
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
    cfg = _StubRouteConfig(
        account_id="saxo-sim",
        environment="simulation",
        write_enabled=True,
        options={"execution_backend": "venue_sim"},
    )
    stk_driver = SaxoLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["SAXO___STK"],
        route_config=cfg,
        feed=stk_feed,
    )
    fx_driver = SaxoLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["SAXO___FX"],
        route_config=cfg,
        feed=fx_feed,
    )
    try:
        assert stk_driver.active_backend == "venue_sim"
        assert stk_driver.export_hot_state()["rest_base_url"] == SIM_REST_BASE_URL
        assert stk_driver.raw_target() is stk_feed
        assert stk_driver.subscribe_symbols_batch(["Stock:211", "AAPL:xnas"]) == ("Stock:211",)

        # 1. get_instrument_spec (with remote force_refresh)
        stk_spec = stk_driver.get_instrument_spec("Stock:211", force_refresh=True)
        assert stk_spec.tick_size == Decimal("0.01")
        assert stk_spec.lot_size == Decimal("1")
        fx_spec = fx_driver.get_instrument_spec("FxSpot:21", force_refresh=True)
        assert fx_spec.tick_size == Decimal("0.00001")
        assert fx_spec.lot_size == Decimal("1000")

        # 2. get_ticker & 3. get_orderbook & 4. get_bars
        tk = stk_driver.get_ticker("AAPL:xnas")
        assert tk.symbol == "Stock:211"
        assert tk.last_price == Decimal("242.52")
        ob = fx_driver.get_orderbook("EURUSD", depth=2)
        assert len(ob.bids) == 2 and len(ob.asks) == 2
        assert ob.bids[0][0] < ob.asks[0][0]
        bars = stk_driver.get_bars("Stock:211", "1m", limit=2)
        assert len(bars) == 2
        assert bars[-1].close == Decimal("242.52")

        # 5. fetch_balances & 6. get_account_summary
        bals = stk_driver.fetch_balances("saxo-sim")
        assert len(bals) == 1
        assert bals[0].currency == "USD"
        assert bals[0].total == Decimal("119790.75")
        assert "simulated" not in bals[0].venue_extensions
        acct = stk_driver.get_account_summary("saxo-sim")
        assert acct.equity == Decimal("119790.75")
        assert acct.used_margin == Decimal("7580.25")

        # 7. fetch_positions & fetch_net_positions (strict STK vs FX route asset-domain isolation)
        pos = stk_driver.fetch_positions("saxo-sim")
        assert len(pos) == 1
        assert pos[0].symbol == "Stock:211"
        assert pos[0].position_side == "LONG"
        fx_pos = fx_driver.fetch_positions("saxo-sim")
        assert len(fx_pos) == 1
        assert fx_pos[0].symbol == "FxSpot:21"
        assert fx_pos[0].position_side == "SHORT"
        net_pos = stk_driver.fetch_net_positions("saxo-sim")
        assert len(net_pos) == 1
        assert net_pos[0].avg_entry_price == Decimal("238.32")

        # 8. fetch_open_orders & 9. get_order
        open_ords = stk_driver.fetch_open_orders("saxo-sim")
        assert len(open_ords) == 2
        fx_open_ords = fx_driver.fetch_open_orders("saxo-sim")
        assert len(fx_open_ords) == 1
        assert fx_open_ords[0].symbol == "FxSpot:21"
        found_ord = stk_driver.get_order("saxo-sim", "Stock:211", order_id="5008902")
        assert found_ord is not None
        assert found_ord.order_type == OrderType.STOP_LIMIT
        assert found_ord.venue_extensions["stop_limit_price"] == "238.0"

        # 10. fetch_fills with cursor advancement
        fills_all, cursor1 = stk_driver.fetch_fills("saxo-sim")
        assert len(fills_all) == 2
        assert cursor1 is not None
        fills_after, cursor2 = stk_driver.fetch_fills("saxo-sim", cursor=cursor1)
        assert fills_after == ()
        assert cursor2 == cursor1

        # 11. Typed ports verification (AccountSession, MarketSession, IdentityAssurance, Evidence)
        acct_port = create_saxo_account_session_port(stk_feed)
        assert acct_port.verify_once() is True
        assert acct_port.is_ready() is True
        gen_before = acct_port.session_generation()
        assert acct_port.refresh_and_bump() is True
        assert acct_port.session_generation() == gen_before + 1

        stream_port = create_saxo_market_stream_port(
            route="SAXO___STK", environment="simulation", access_token="sim_tok_01"
        )
        mkt_port = create_saxo_market_session_port(stk_feed, stream=stream_port)
        assert mkt_port.is_market_ready() is True

        id_port = create_saxo_identity_assurance_port(stk_feed, account_id="saxo-sim")
        assert id_port.verify_account_identity("saxo-sim", "simulation") is True
        assert id_port.verify_account_identity("saxo-sim", "live") is False
        assert id_port.verify_account_identity("wrong-account", "simulation") is False

        ev_port = create_saxo_order_position_evidence_port(stk_feed, account_id="saxo-sim")
        assert ev_port.has_authoritative_cut("saxo-sim") is True
        assert ev_port.has_authoritative_cut("wrong-account") is False
    finally:
        stk_driver.close()
        fx_driver.close()


def test_live_production_guards_and_isolated_local_paper_backend(
    saxo_router: SaxoMockRouter,
) -> None:
    """Verify `live` blocks unguarded writes/paper, and `local_paper` sets simulated=True."""
    manifest = build_manifest()
    stk_desc = manifest.routes["SAXO___STK"]

    # 1. `environment='live'` blocks `local_paper`/`venue_sim` and checks allow_production_write
    with pytest.raises(ContractError, match="forbidden when environment='live'"):
        SaxoLiveRouteDriver(
            manifest=manifest,
            descriptor=stk_desc,
            route_config=_StubRouteConfig(
                environment="live",
                write_enabled=False,
                options={"execution_backend": "local_paper"},
            ),
        )

    with pytest.raises(ContractError, match="allow_production_write"):
        SaxoLiveRouteDriver(
            manifest=manifest,
            descriptor=stk_desc,
            route_config=_StubRouteConfig(
                environment="live",
                write_enabled=True,
                credentials={"access_token": "live_tok_01"},
            ),
        )

    live_feed = SaxoRequestDataStock(
        environment="live",
        access_token="live_tok_01",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    with SaxoLiveRouteDriver(
        manifest=manifest,
        descriptor=stk_desc,
        route_config=_StubRouteConfig(
            account_id="saxo-live",
            environment="live",
            write_enabled=True,
            options={"allow_production_write": "true"},
        ),
        feed=live_feed,
    ) as live_drv:
        assert live_drv.active_backend == "venue_live"
        assert live_drv.export_hot_state()["rest_base_url"] == LIVE_REST_BASE_URL
        assert live_drv.get_ticker("Stock:211").last_price == Decimal("242.52")

    # 2. Offline `local_paper` explicitly marks every balance/order/position/fill `simulated=True`
    emitted: list[object] = []
    with SaxoLiveRouteDriver(
        manifest=manifest,
        descriptor=stk_desc,
        route_config=_StubRouteConfig(
            account_id="saxo-paper",
            environment="simulation",
            write_enabled=True,
            options={"execution_backend": "local_paper", "initial_equity": "50000"},
        ),
        event_sink=lambda **kw: emitted.append(kw["payload"]),
    ) as paper_drv:
        assert paper_drv.active_backend == "local_paper"
        bal0 = paper_drv.fetch_balances("saxo-paper")[0]
        assert bal0.venue_extensions["simulated"] is True
        assert bal0.total == Decimal("50000")

        paper_drv.seed_ticker(
            TickerSnapshot(
                route="SAXO___STK",
                symbol="Stock:211",
                last_price=Decimal("242.50"),
                bid_price=Decimal("242.45"),
                ask_price=Decimal("242.55"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        out_open = paper_drv.send_single_write(
            _grant_for_driver(paper_drv, account_id="saxo-paper", client_order_id="p-coid-1"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("240.00"),
                client_order_id="p-coid-1",
            ),
        )
        assert out_open.status == WriteStatus.SENT
        assert out_open.order is not None
        assert out_open.order.status == OrderLifecycleStatus.OPEN
        assert out_open.order.venue_extensions["simulated"] is True

        paper_drv.seed_ticker(
            TickerSnapshot(
                route="SAXO___STK",
                symbol="Stock:211",
                last_price=Decimal("239.90"),
                bid_price=Decimal("239.85"),
                ask_price=Decimal("239.90"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        pos_list = paper_drv.fetch_positions("saxo-paper")
        assert len(pos_list) == 1
        assert pos_list[0].quantity == Decimal("10")
        assert pos_list[0].venue_extensions["simulated"] is True

        paper_drv.send_single_write(
            _grant_for_driver(paper_drv, account_id="saxo-paper", client_order_id="p-coid-2"),
            "place_order",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("230.00"),
                client_order_id="p-coid-2",
            ),
        )
        out_cancel = paper_drv.send_single_write(
            _grant_for_driver(paper_drv, account_id="saxo-paper", client_order_id="p-cancel-2"),
            "cancel_order",
            CancelOrderRequest(
                symbol="Stock:211",
                client_order_id="p-coid-2",
            ),
        )
        assert out_cancel.status == WriteStatus.SENT
        assert out_cancel.order is not None
        assert out_cancel.order.status == OrderLifecycleStatus.CANCELED


def test_l2_bt_api_discovery_and_end_to_end_integration() -> None:
    """Verify L2 `BtApi` discovers `SAXO` manifest and executes end-to-end read & write flows."""
    bt_api_py = pytest.importorskip("bt_api_py")
    from bt_api_py.config import BtApiConfig, RouteConfig
    from bt_api_py.discovery import PluginCatalog

    manifest = build_manifest()
    catalog = PluginCatalog([manifest])
    config = BtApiConfig(
        write_enabled=True,
        routes=(
            RouteConfig(
                route="SAXO___STK",
                account_id="saxo-l2-paper",
                environment="paper",
                driver_mode="live",
                write_enabled=True,
                options={"execution_backend": "local_paper", "initial_equity": "100000"},
            ),
        ),
    )
    api = bt_api_py.BtApi(config, catalog=catalog)
    try:
        cap = api.capabilities("SAXO___STK")
        assert cap.supports("cancel_all") is False
        assert cap.supports("amend_order") is True

        tk = api.get_ticker("SAXO___STK", "Stock:211")
        assert tk.symbol == "Stock:211"
        out = api.place_order(
            "SAXO___STK",
            OrderRequest(
                symbol="Stock:211",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("200.00"),
                client_order_id="l2-coid-001",
                strategy_id="strat-saxo-1",
            ),
        )
        assert out.status == WriteStatus.SENT
        assert out.order is not None
        assert out.order.order_id.startswith("SIMPAPER-")

        # Even though `cancel_all` is excluded from manifest capabilities, BtApi.cancel_all_orders
        # safely queries verified open orders and cancels each individually!
        canceled = api.cancel_all_orders(
            "SAXO___STK",
            symbol="Stock:211",
            strategy_id="strat-saxo-1",
            scope="strategy_only",
        )
        assert len(canceled) == 1
        assert canceled[0].order is not None
        assert canceled[0].order.status == OrderLifecycleStatus.CANCELED
    finally:
        api.close()
