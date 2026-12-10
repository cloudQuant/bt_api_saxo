"""Write-safety contract tests for `SaxoDirectWriteProvider` (`DirectWriteProviderPort`)."""

from __future__ import annotations

from decimal import Decimal

import httpx
import pytest
from bt_api_base.contracts.errors import (
    AmbiguousWriteError,
    CapabilityNotSupportedError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_saxo.direct_write_provider import SaxoDirectWriteProvider
from bt_api_saxo.feeds.stock import SaxoRequestDataStock
from bt_api_saxo.symbol_codec import build_default_saxo_specs
from tests.conftest import SaxoMockRouter


def _make_grant(
    provider: SaxoDirectWriteProvider,
    *,
    account_id: str = "saxo-sim",
    client_order_id: str | None = None,
    generation: int | None = None,
) -> WriteAdmissionGrant:
    native = provider.reserve_native_identity(
        account_id=account_id,
        client_order_id=client_order_id,
    )
    return WriteAdmissionGrant(
        intent_id=f"intent-{native.client_order_id}",
        route=provider.route,
        session_generation=(
            provider.current_session_generation() if generation is None else generation
        ),
        native_identity=native,
    )


def test_place_amend_cancel_lifecycle_and_no_fake_autofill(
    saxo_router: SaxoMockRouter,
) -> None:
    """Verify placement acks stay `SUBMITTED` (`filled_quantity=0`) and amend/cancel succeed."""
    specs = build_default_saxo_specs("STK")
    feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    writer = SaxoDirectWriteProvider(
        feed,
        route="SAXO___STK",
        spec_resolver=specs.get,
    )
    try:
        place_req = OrderRequest(
            symbol="Stock:211",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("15"),
            quantity_unit="shares",
            price=Decimal("240.25"),
            client_order_id="coid-stk-001",
            strategy_id="alpha-1",
        )
        grant1 = _make_grant(writer, client_order_id="coid-stk-001")
        out1 = writer.send_single_write(grant1, "place_order", place_req)

        assert grant1.is_consumed is True
        assert out1.status == WriteStatus.SENT
        assert out1.order is not None
        assert out1.order.status == OrderLifecycleStatus.SUBMITTED
        assert out1.order.filled_quantity == Decimal("0")
        assert out1.order.client_order_id == "coid-stk-001"
        assert out1.order.strategy_id == "alpha-1"
        oid = out1.order.order_id

        # Replaying a consumed grant raises WriteAdmissionDeniedError without wire I/O
        req_count_before = len(saxo_router.requests)
        with pytest.raises(WriteAdmissionDeniedError, match="already consumed"):
            writer.send_single_write(grant1, "place_order", place_req)
        assert len(saxo_router.requests) == req_count_before

        # Stale session generation raises WriteAdmissionDeniedError
        stale_grant = _make_grant(writer, client_order_id="coid-stale", generation=99)
        with pytest.raises(WriteAdmissionDeniedError, match="Session generation changed"):
            writer.send_single_write(stale_grant, "place_order", place_req)

        # Atomic amend by client_order_id (`PATCH /trade/v2/orders`)
        amend_req = AmendOrderRequest(
            symbol="Stock:211",
            client_order_id="coid-stk-001",
            new_quantity=Decimal("20"),
            quantity_unit="shares",
            new_price=Decimal("241.00"),
            strategy_id="alpha-1",
        )
        out2 = writer.send_single_write(
            _make_grant(writer, client_order_id="coid-amend-1"),
            "amend_order",
            amend_req,
        )
        assert out2.status == WriteStatus.SENT
        assert out2.order is not None
        assert out2.order.order_id == oid
        assert out2.order.quantity == Decimal("20")
        assert out2.order.price == Decimal("241.00")

        # Cancel by client_order_id (`DELETE /trade/v2/orders/{OrderIds}?AccountKey=...`)
        cancel_req = CancelOrderRequest(
            symbol="Stock:211",
            client_order_id="coid-stk-001",
        )
        out3 = writer.send_single_write(
            _make_grant(writer, client_order_id="coid-cancel-1"),
            "cancel_order",
            cancel_req,
        )
        assert out3.status == WriteStatus.SENT
        assert out3.order is not None
        assert out3.order.status == OrderLifecycleStatus.CANCELED
    finally:
        feed.disconnect()


def test_http_200_error_info_definite_reject_and_single_attempt_execution_unknown(
    saxo_router: SaxoMockRouter,
) -> None:
    """Verify HTTP-200 `ErrorInfo` -> `DEFINITE_REJECT` & timeout/503 -> 1 wire call `UNKNOWN`."""
    specs = build_default_saxo_specs("STK")
    feed = SaxoRequestDataStock(
        environment="simulation",
        access_token="sim_bearer_001",
        account_key="Ak8mN3pQrStUvWxYz12345==",
        transport=saxo_router.sync_transport,
    )
    writer = SaxoDirectWriteProvider(feed, route="SAXO___STK", spec_resolver=specs.get)
    try:
        valid_req = OrderRequest(
            symbol="Stock:211",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("10"),
            quantity_unit="shares",
            price=Decimal("240.00"),
            client_order_id="coid-valid",
        )

        # 1. HTTP-200 root `ErrorInfo` (`WouldExceedMargin`) -> DEFINITE_REJECT
        saxo_router.next_write_override = httpx.Response(
            200, json=saxo_router.errors["http_200_root_error_info"]
        )
        out_root_err = writer.send_single_write(_make_grant(writer), "place_order", valid_req)
        assert out_root_err.status == WriteStatus.DEFINITE_REJECT
        assert out_root_err.error_code == "WouldExceedMargin"

        # 2. HTTP-200 child `Orders[*].ErrorInfo` (`IllegalPrice`) -> DEFINITE_REJECT
        saxo_router.next_write_override = httpx.Response(
            200, json=saxo_router.errors["http_200_child_order_error_info"]
        )
        out_child_err = writer.send_single_write(_make_grant(writer), "place_order", valid_req)
        assert out_child_err.status == WriteStatus.DEFINITE_REJECT
        assert out_child_err.error_code == "IllegalPrice"

        # 3. Post-connect read timeout / AmbiguousWriteError -> 1 wire attempt EXECUTION_UNKNOWN
        before_calls = len(saxo_router.requests)
        saxo_router.next_write_override = AmbiguousWriteError("SAXO", "ReadTimeout after POST sent")
        out_timeout = writer.send_single_write(_make_grant(writer), "place_order", valid_req)
        assert len(saxo_router.requests) - before_calls == 1
        assert out_timeout.status == WriteStatus.EXECUTION_UNKNOWN
        assert out_timeout.execution_unknown is True

        # 4. HTTP 503 ServiceUnavailable -> single wire attempt EXECUTION_UNKNOWN
        before_503 = len(saxo_router.requests)
        saxo_router.next_write_override = httpx.Response(
            503,
            json={"ErrorCode": "ServiceUnavailable", "Message": "Backend temporarily busy"},
        )
        out_503 = writer.send_single_write(_make_grant(writer), "place_order", valid_req)
        assert len(saxo_router.requests) - before_503 == 1
        assert out_503.status == WriteStatus.EXECUTION_UNKNOWN

        # 5. Pre-wire rules: ExternalReference > 50 chars, post_only, bad tick_size, cancel_all
        long_coid = "x" * 51
        long_req = OrderRequest(
            symbol="Stock:211",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("10"),
            quantity_unit="shares",
            price=Decimal("240.00"),
            client_order_id=long_coid,
        )
        out_long = writer.send_single_write(
            _make_grant(writer, client_order_id=long_coid), "place_order", long_req
        )
        assert out_long.status == WriteStatus.DEFINITE_REJECT
        assert out_long.error_code == "ExternalReferenceTooLong"

        post_only_req = OrderRequest(
            symbol="Stock:211",
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            quantity=Decimal("10"),
            quantity_unit="shares",
            price=Decimal("240.00"),
            post_only=True,
        )
        out_po = writer.send_single_write(_make_grant(writer), "place_order", post_only_req)
        assert out_po.status == WriteStatus.DEFINITE_REJECT
        assert out_po.error_code == "UNSUPPORTED_ORDER_TYPE"

        bad_tick_req = OrderRequest(
            symbol="Stock:211",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("10"),
            quantity_unit="shares",
            price=Decimal("240.003"),
        )
        out_tick = writer.send_single_write(_make_grant(writer), "place_order", bad_tick_req)
        assert out_tick.status == WriteStatus.DEFINITE_REJECT
        assert out_tick.error_code == "PriceNotInTickSizeIncrements"

        with pytest.raises(CapabilityNotSupportedError):
            writer.send_single_write(_make_grant(writer), "cancel_all", None)

        # Disconnected feed denies admission before grant consumption
        feed.disconnect()
        unconsumed_grant = _make_grant(writer)
        with pytest.raises(WriteAdmissionDeniedError):
            writer.send_single_write(unconsumed_grant, "place_order", valid_req)
        assert unconsumed_grant.is_consumed is False
    finally:
        feed.disconnect()
