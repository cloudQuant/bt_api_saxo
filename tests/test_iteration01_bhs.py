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
