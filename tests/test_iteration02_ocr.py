"""Iteration 02 Alibaba Open Code Review (`open-code-review-delegate`) regression tests."""

from __future__ import annotations

import asyncio

import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_saxo.auth import (
    SaxoTokenState,
    build_basic_auth_header,
    build_saxo_bearer_headers,
    normalize_bearer_token,
    validate_redirect_uri,
)
from bt_api_saxo.errors import SaxoErrorTranslator
from bt_api_saxo.exchange_data import encode_saxo_path_param, validate_saxo_relative_path
from bt_api_saxo.feeds.stock import SaxoRequestDataStock
from bt_api_saxo.normalization import derive_saxo_external_reference
from tests.conftest import SaxoMockRouter


def test_ocr01_pre_strip_control_chars_expired_token_wire_gate_and_context_redaction(
    saxo_router: SaxoMockRouter,
) -> None:
    """OCR-01: Reject trailing/leading CRLF before strip(), block expired token on wire, redact."""
    # 1. Trailing/leading CRLF & tab control characters rejected BEFORE .strip()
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

    # 2. Expired OAuth access_token blocked at request() and async_request() wire boundary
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

    # 3. SaxoErrorTranslator.translate recursively scrubs sensitive fields in UnifiedError.context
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
