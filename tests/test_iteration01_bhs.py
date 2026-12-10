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
