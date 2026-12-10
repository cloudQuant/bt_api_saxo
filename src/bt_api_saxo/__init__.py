"""Saxo Bank OpenAPI L1 provider package for `bt_api` (`bt_api_base` 1.x)."""

from __future__ import annotations

from bt_api_saxo.auth import (
    PkceChallengePair,
    SaxoTokenState,
    build_oauth_authorize_url,
    build_oauth_refresh_token_request,
    build_oauth_token_exchange_request,
    build_saxo_bearer_headers,
    compute_pkce_code_challenge_s256,
    generate_pkce_code_verifier,
    generate_pkce_pair,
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
from bt_api_saxo.direct_write_provider import (
    SaxoDirectWriteProvider,
    create_saxo_direct_write_provider,
    create_saxo_fx_direct_write_provider,
)
from bt_api_saxo.environment import (
    LIVE_AUTH_BASE_URL,
    LIVE_REST_BASE_URL,
    LIVE_STREAMING_AUTH_URL,
    LIVE_STREAMING_WS_URL,
    SIM_AUTH_BASE_URL,
    SIM_REST_BASE_URL,
    SIM_STREAMING_AUTH_URL,
    SIM_STREAMING_WS_URL,
    SaxoEndpointProfile,
    SaxoEnvironment,
    parse_saxo_environment,
    resolve_endpoint_profile,
)
from bt_api_saxo.errors import SaxoClassifiedError, SaxoErrorTranslator, classify_saxo_error
from bt_api_saxo.exchange_data import SaxoExchangeData, SaxoExchangeDataFx, SaxoExchangeDataStock
from bt_api_saxo.feeds import SaxoRequestData, SaxoRequestDataFx, SaxoRequestDataStock
from bt_api_saxo.live_route_driver import SaxoLiveRouteDriver, create_saxo_live_route_driver
from bt_api_saxo.manifest import build_manifest
from bt_api_saxo.symbol_codec import SaxoSymbolCodec
from bt_api_saxo.websocket import SaxoMarketStream, decode_saxo_ws_frames, encode_saxo_ws_frame

__version__ = "1.0.0"

__all__ = [
    "LIVE_AUTH_BASE_URL",
    "LIVE_REST_BASE_URL",
    "LIVE_STREAMING_AUTH_URL",
    "LIVE_STREAMING_WS_URL",
    "PkceChallengePair",
    "SIM_AUTH_BASE_URL",
    "SIM_REST_BASE_URL",
    "SIM_STREAMING_AUTH_URL",
    "SIM_STREAMING_WS_URL",
    "SaxoAccountData",
    "SaxoBalanceData",
    "SaxoBarData",
    "SaxoClassifiedError",
    "SaxoDirectWriteProvider",
    "SaxoEndpointProfile",
    "SaxoEnvironment",
    "SaxoErrorTranslator",
    "SaxoExchangeData",
    "SaxoExchangeDataFx",
    "SaxoExchangeDataStock",
    "SaxoLiveRouteDriver",
    "SaxoMarketStream",
    "SaxoOrderBookData",
    "SaxoOrderData",
    "SaxoPositionData",
    "SaxoRequestData",
    "SaxoRequestDataFx",
    "SaxoRequestDataStock",
    "SaxoSymbolCodec",
    "SaxoSymbolData",
    "SaxoTickerData",
    "SaxoTokenState",
    "SaxoTradeData",
    "__version__",
    "build_manifest",
    "build_oauth_authorize_url",
    "build_oauth_refresh_token_request",
    "build_oauth_token_exchange_request",
    "build_saxo_bearer_headers",
    "classify_saxo_error",
    "compute_pkce_code_challenge_s256",
    "create_saxo_direct_write_provider",
    "create_saxo_fx_direct_write_provider",
    "create_saxo_live_route_driver",
    "decode_saxo_ws_frames",
    "encode_saxo_ws_frame",
    "generate_pkce_code_verifier",
    "generate_pkce_pair",
    "parse_saxo_environment",
    "resolve_endpoint_profile",
]
