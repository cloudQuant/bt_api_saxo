"""Tests for Saxo SIM vs LIVE environment separation, OAuth 2.0 / PKCE `S256`, & redaction."""

from __future__ import annotations

import urllib.parse

import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_saxo.auth import (
    SaxoTokenState,
    build_basic_auth_header,
    build_oauth_authorize_url,
    build_oauth_refresh_token_request,
    build_oauth_token_exchange_request,
    build_saxo_bearer_headers,
    compute_pkce_code_challenge_s256,
    generate_pkce_code_verifier,
    generate_pkce_pair,
    validate_pkce_code_verifier,
)
from bt_api_saxo.environment import (
    DEPRECATED_STREAMING_HOST,
    LIVE_AUTH_BASE_URL,
    LIVE_AUTHORIZE_URL,
    LIVE_REST_BASE_URL,
    LIVE_STREAMING_AUTH_URL,
    LIVE_STREAMING_WS_URL,
    LIVE_TOKEN_URL,
    SIM_AUTH_BASE_URL,
    SIM_AUTHORIZE_URL,
    SIM_REST_BASE_URL,
    SIM_STREAMING_AUTH_URL,
    SIM_STREAMING_WS_URL,
    SIM_TOKEN_URL,
    parse_saxo_environment,
    resolve_endpoint_profile,
    validate_environment_url,
)
from bt_api_saxo.errors import redact_saxo_sensitive_data
from bt_api_saxo.feeds.stock import SaxoRequestDataStock
from tests.conftest import SaxoMockRouter


def test_simulation_vs_live_endpoint_profiles_are_strictly_distinct() -> None:
    """Verify official SIM and LIVE REST, OAuth, WebSocket, & WS re-auth URLs never overlap."""
    sim = resolve_endpoint_profile("simulation")
    live = resolve_endpoint_profile("live")

    assert sim.environment == "simulation"
    assert sim.is_simulation is True
    assert sim.is_live is False
    assert sim.rest_base_url == SIM_REST_BASE_URL
    assert sim.auth_base_url == SIM_AUTH_BASE_URL
    assert sim.authorize_url == SIM_AUTHORIZE_URL
    assert sim.token_url == SIM_TOKEN_URL
    assert sim.streaming_ws_url == SIM_STREAMING_WS_URL
    assert sim.streaming_auth_url == SIM_STREAMING_AUTH_URL
    assert "/sim/openapi" in sim.rest_base_url

    assert live.environment == "live"
    assert live.is_live is True
    assert live.is_simulation is False
    assert live.rest_base_url == LIVE_REST_BASE_URL
    assert live.auth_base_url == LIVE_AUTH_BASE_URL
    assert live.authorize_url == LIVE_AUTHORIZE_URL
    assert live.token_url == LIVE_TOKEN_URL
    assert live.streaming_ws_url == LIVE_STREAMING_WS_URL
    assert live.streaming_auth_url == LIVE_STREAMING_AUTH_URL
    assert "/sim/" not in live.rest_base_url
    assert "/sim/" not in live.streaming_ws_url
    assert sim.rest_base_url != live.rest_base_url
    assert sim.auth_base_url != live.auth_base_url
    assert sim.streaming_ws_url != live.streaming_ws_url


def test_cross_environment_and_deprecated_urls_fail_closed() -> None:
    """Verify `live` rejects `sim`/localhost URLs, `simulation` rejects `live`, & deprecated WS."""
    with pytest.raises(ContractError, match="Conflicting environment"):
        parse_saxo_environment("live", paper=True)
    with pytest.raises(ContractError, match="Conflicting environment"):
        parse_saxo_environment("simulation", paper=False)

    with pytest.raises(ContractError, match="simulation path"):
        validate_environment_url("live", SIM_REST_BASE_URL)
    with pytest.raises(ContractError, match="simulation host"):
        validate_environment_url("live", SIM_AUTH_BASE_URL)
    with pytest.raises(ContractError, match="simulation host"):
        validate_environment_url("live", SIM_STREAMING_WS_URL)
    local_plain = "http://" + "localhost:8080/openapi"
    with pytest.raises(ContractError, match="local mock host"):
        validate_environment_url("live", local_plain)

    with pytest.raises(ContractError, match="/sim/openapi"):
        validate_environment_url("simulation", LIVE_REST_BASE_URL)
    with pytest.raises(ContractError, match="live host"):
        validate_environment_url("simulation", LIVE_AUTH_BASE_URL)
    with pytest.raises(ContractError, match="live host"):
        validate_environment_url("simulation", LIVE_STREAMING_WS_URL)

    deprecated_ws = SIM_STREAMING_WS_URL.replace("sim-streaming", "streaming")
    assert DEPRECATED_STREAMING_HOST in deprecated_ws
    with pytest.raises(ContractError, match="deprecated"):
        validate_environment_url("simulation", deprecated_ws)
    with pytest.raises(ContractError, match="deprecated"):
        validate_environment_url("live", deprecated_ws)


def test_rfc7636_pkce_s256_challenge_and_authorize_url() -> None:
    """Verify RFC 7636 Appendix B `S256` vector, verifier bounds, and dynamic localhost port."""
    rfc7636_verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
    assert compute_pkce_code_challenge_s256(rfc7636_verifier) == (
        "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
    )

    pair = generate_pkce_pair()
    assert 43 <= len(pair.code_verifier) <= 128
    assert pair.code_challenge_method == "S256"
    assert pair.code_challenge == compute_pkce_code_challenge_s256(pair.code_verifier)

    with pytest.raises(ContractError, match="43..128"):
        validate_pkce_code_verifier("too-short-verifier")
    with pytest.raises(ContractError, match="num_bytes"):
        generate_pkce_code_verifier(16)

    loopback_redirect = "http://" + "127.0.0.1:53921/cb"
    auth_url = build_oauth_authorize_url(
        app_key="app_pkce_001",
        redirect_uri=loopback_redirect,
        environment="simulation",
        state="state-token-123",
        code_verifier=pair.code_verifier,
    )
    parsed = urllib.parse.urlparse(auth_url)
    qs = dict(urllib.parse.parse_qsl(parsed.query))
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == SIM_AUTHORIZE_URL
    assert qs["response_type"] == "code"
    assert qs["client_id"] == "app_pkce_001"
    assert qs["redirect_uri"] == loopback_redirect
    assert qs["code_challenge"] == pair.code_challenge
    assert qs["code_challenge_method"] == "S256"
    assert "scope" not in qs

    non_tls_remote = "http://" + "example.com/cb"
    with pytest.raises(ContractError, match="localhost/loopback"):
        build_oauth_authorize_url(
            app_key="app_pkce_001",
            redirect_uri=non_tls_remote,
            environment="simulation",
        )


def test_oauth_token_exchange_and_refresh_pkce_and_confidential(
    saxo_router: SaxoMockRouter,
) -> None:
    """Verify full PKCE `S256` & Confidential `Basic` OAuth exchange + refresh round-trip."""
    tls_cb = "https://" + "example.com/cb"
    conf_req = build_oauth_token_exchange_request(
        code="auth_code_xyz",
        app_key="my_app_key",
        app_secret="my_app_secret",
        redirect_uri=tls_cb,
        environment="live",
    )
    assert conf_req.url == LIVE_TOKEN_URL
    assert conf_req.headers["Authorization"] == build_basic_auth_header(
        "my_app_key", "my_app_secret"
    )
    assert conf_req.form_body["grant_type"] == "authorization_code"

    local_cb = "http://" + "localhost:49152/cb"
    feed = SaxoRequestDataStock(
        environment="simulation",
        app_key="pkce_client_001",
        redirect_uri=local_cb,
        transport=saxo_router.sync_transport,
    )
    try:
        assert feed.has_credentials() is False
        session = feed.create_oauth_authorization_session(state="st-01", use_pkce=True)
        assert session["authorize_url"].startswith(SIM_AUTHORIZE_URL)
        assert len(session["code_verifier"]) >= 43

        exch = feed.exchange_authorization_code("sim_auth_code_001")
        raw_tok = exch.get_input_data()
        assert raw_tok["access_token"] == "saxo_sim_access_token_sample_001"
        assert feed.has_credentials() is True
        assert feed.has_refresh_token() is True

        last_req = saxo_router.requests[-1]
        sent_form = dict(urllib.parse.parse_qsl(last_req.content.decode("utf-8")))
        assert sent_form["grant_type"] == "authorization_code"
        assert sent_form["client_id"] == "pkce_client_001"
        assert sent_form["code_verifier"] == session["code_verifier"]

        ref_resp = feed.refresh_access_token()
        assert ref_resp.get_input_data()["access_token"] == "saxo_refreshed_access_token_002"
        assert feed.access_token == "saxo_refreshed_access_token_002"
        ref_form = dict(urllib.parse.parse_qsl(saxo_router.requests[-1].content.decode("utf-8")))
        assert ref_form["grant_type"] == "refresh_token"
        assert ref_form["code_verifier"] == session["code_verifier"]
    finally:
        feed.disconnect()

    with pytest.raises(ContractError, match="refresh_token grant requires"):
        build_oauth_refresh_token_request(refresh_token="rt_01")


def test_token_expiry_headers_and_secret_redaction() -> None:
    """Verify `SaxoTokenState` expiry math, control-char rejection, and credential scrubbing."""
    state = SaxoTokenState.from_token_payload(
        {
            "access_token": "tok_secret_value_999",
            "refresh_token": "ref_secret_value_888",
            "expires_in": 1200,
            "refresh_token_expires_in": 2400,
        },
        now_monotonic=100.0,
    )
    assert state.is_access_token_expired(now_monotonic=1200.0) is False
    assert state.is_access_token_expired(now_monotonic=1275.0) is True
    assert state.is_refresh_token_expired(now_monotonic=2400.0) is False
    assert state.is_refresh_token_expired(now_monotonic=2480.0) is True

    headers = build_saxo_bearer_headers(access_token="Bearer tok_secret_value_999", request_id="r1")
    assert headers["Authorization"] == "Bearer tok_secret_value_999"
    assert headers["X-Request-Id"] == "r1"

    bad_tok = "tok" + chr(10) + "extra"
    with pytest.raises(ContractError, match="control characters"):
        build_saxo_bearer_headers(access_token=bad_tok)

    leaked = (
        "Failed with Authorization: Bearer tok_secret_value_999 and "
        "refresh_token=ref_secret_value_888 Basic dXNlcjpwYXNz"
    )
    scrubbed = redact_saxo_sensitive_data(leaked)
    assert "tok_secret_value_999" not in scrubbed
    assert "ref_secret_value_888" not in scrubbed
    assert "dXNlcjpwYXNz" not in scrubbed
    assert "***REDACTED***" in scrubbed
