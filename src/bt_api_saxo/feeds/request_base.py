"""Real HTTP REST transport, OAuth 2.0/PKCE lifecycle, & OpenAPI feed base (`SaxoRequestData`).

Replaces legacy fake `transport.py`, `gateway/adapter.py`, and `runtime/feed.py` (which returned
hardcoded AAPL/MSFT prices, USD 75,000 fake balances, and auto-filled orders without HTTP I/O) with
`bt_api_base.adapter.transport.HttpEngine` & `AsyncHttpEngine`:
- Enforces single-attempt writes (`operation_kind="write"`, `max_attempts == 1`, raising
  `AmbiguousWriteError` on post-connect timeouts or HTTP 5xx).
- Strictly isolates Saxo `simulation` (`https://gateway.saxobank.com/sim/openapi`) from `live`
  (`https://gateway.saxobank.com/openapi`).
- Implements real OAuth 2.0 Authorization Code & PKCE (`S256`) token exchange and refresh against
  `SIM_TOKEN_URL` vs `LIVE_TOKEN_URL`, plus Feb 2025 WebSocket stream re-authorization
  (`PUT /.../streaming/ws/authorize?contextid=...`).
- Enforces official Saxo OpenAPI rate limits (`https://www.developer.saxo/openapi/learn/rate-limiting`):
  - `1 order request / second / session` (`X-RateLimit-SessionOrders-Limit: 1`)
  - `120 requests / minute / service group / session` (`X-RateLimit-Session-Limit: 120`)
"""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import httpx
from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.adapter.transport import (
    AsyncHttpEngine,
    EndpointSpec,
    HttpEngine,
    OperationKind,
    PayloadEncoding,
    RestFeedMixin,
)
from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError
from bt_api_base.error import UnifiedError
from bt_api_base.feeds.capability import Capability
from bt_api_base.feeds.feed import Feed
from bt_api_base.rate_limiter import RateLimiter, RateLimitRule, RateLimitScope, RateLimitType

from bt_api_saxo.auth import (
    SaxoTokenState,
    build_oauth_authorize_url,
    build_oauth_refresh_token_request,
    build_oauth_token_exchange_request,
    build_saxo_bearer_headers,
    extract_saxo_credentials,
    generate_pkce_pair,
    normalize_bearer_token,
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
    extract_saxo_chart_samples,
)
from bt_api_saxo.environment import (
    SaxoEndpointProfile,
    SaxoEnvironment,
    parse_saxo_environment,
    resolve_endpoint_profile,
)
from bt_api_saxo.errors import SaxoErrorTranslator, is_saxo_payload_success
from bt_api_saxo.exchange_data import (
    SaxoExchangeData,
    format_saxo_rest_path,
    validate_saxo_relative_path,
)
from bt_api_saxo.normalization import (
    SAXO_DURATION_TYPES,
    SAXO_PLACEABLE_ORDER_TYPES,
    derive_saxo_external_reference,
    format_saxo_number,
    resolve_saxo_chart_horizon,
    to_decimal,
)
from bt_api_saxo.symbol_codec import (
    SaxoSymbolCodec,
    normalize_saxo_asset_type,
    parse_saxo_symbol,
)

DEFAULT_INFOPRICE_FIELD_GROUPS = (
    "DisplayAndFormat,InstrumentPriceDetails,MarketDepth,PriceInfo,PriceInfoDetails,Quote"
)
DEFAULT_POSITION_FIELD_GROUPS = "DisplayAndFormat,PositionBase,PositionView"
DEFAULT_CHART_FIELD_GROUPS = "ChartInfo,Data,DisplayAndFormat"

__all__ = [
    "DEFAULT_CHART_FIELD_GROUPS",
    "DEFAULT_INFOPRICE_FIELD_GROUPS",
    "DEFAULT_POSITION_FIELD_GROUPS",
    "SaxoRequestData",
    "WireEntryTracker",
    "build_default_saxo_rate_limiter",
]


@dataclass
class WireEntryTracker:
    """Tracks whether execution entered the HTTP wire call during a single-attempt write."""

    entered: bool = False


def _require_int(value: Any, name: str, *, min_value: int | None = None) -> int:
    """Validate an integer parameter fail-closed (rejecting `bool` as `int`)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ContractError(f"[SAXO] {name} must be an integer, got {value!r}")
    if min_value is not None and value < min_value:
        raise ContractError(f"[SAXO] {name} must be >= {min_value}, got {value!r}")
    return value


def _parse_make_order_side_and_type(
    *,
    order_type: str,
    price: Any,
    extra_data: Any,
    kwargs: Mapping[str, Any],
) -> tuple[str, str]:
    """Strictly resolve `(BuySell, SaxoOrderType)` for `make_order` / `async_make_order`."""
    explicit_side = (
        kwargs.get("side")
        if kwargs.get("side") is not None
        else (extra_data.get("side") if isinstance(extra_data, Mapping) else None)
    )
    ot_str = str(order_type or "").strip()
    if explicit_side is not None:
        s_norm = str(explicit_side).strip().lower()
        if s_norm not in {"buy", "sell"}:
            raise ContractError(
                f"[SAXO] make_order side must be 'buy' or 'sell', got {explicit_side!r}"
            )
        side = "Buy" if s_norm == "buy" else "Sell"
        if "-" in ot_str:
            prefix, suffix = ot_str.split("-", 1)
            p_low = prefix.strip().lower()
            if p_low in {"buy", "sell"} and p_low != s_norm:
                raise ContractError(
                    f"[SAXO] make_order side {explicit_side!r} conflicts with "
                    f"order_type {order_type!r}"
                )
            clean_otype = suffix.strip() if p_low in {"buy", "sell"} else ot_str
        elif ot_str.lower() in {"buy", "sell", ""}:
            clean_otype = "Market" if price is None else "Limit"
        else:
            clean_otype = ot_str
        return side, clean_otype

    if "-" in ot_str:
        prefix, suffix = ot_str.split("-", 1)
        p_low = prefix.strip().lower()
        if p_low not in {"buy", "sell"} or not suffix.strip():
            raise ContractError(
                f"[SAXO] make_order requires explicit side ('buy'/'sell') or "
                f"'<side>-<order_type>', got {order_type!r}"
            )
        return ("Buy" if p_low == "buy" else "Sell"), suffix.strip()

    if ot_str.lower() in {"buy", "sell"}:
        return (
            "Buy" if ot_str.lower() == "buy" else "Sell",
            "Market" if price is None else "Limit",
        )

    raise ContractError(
        f"[SAXO] make_order requires explicit side ('buy'/'sell') or "
        f"'<side>-<order_type>', got {order_type!r}"
    )


def build_default_saxo_rate_limiter(
    *,
    session_orders_per_sec: int = 1,
    session_requests_per_min: int = 120,
) -> RateLimiter:
    """Build `RateLimiter` enforcing official Saxo OpenAPI limits.

    Official limits (`https://www.developer.saxo/openapi/learn/rate-limiting`):
    - Max orders per session: `1 / second` (`X-RateLimit-SessionOrders-Limit: 1`)
    - Max requests per session per service group: `120 / minute` (`X-RateLimit-Session-Limit: 120`)
    """
    return RateLimiter(
        [
            RateLimitRule(
                name="saxo_session_orders_per_sec",
                type=RateLimitType.SLIDING_WINDOW,
                limit=max(1, int(session_orders_per_sec)),
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/trade/v2/orders*",
            ),
            RateLimitRule(
                name="saxo_session_service_per_min",
                type=RateLimitType.SLIDING_WINDOW,
                limit=max(1, int(session_requests_per_min)),
                interval=60,
                scope=RateLimitScope.GLOBAL,
            ),
        ]
    )


class SaxoRequestData(Feed, RestFeedMixin):
    """Zero-fake-data HTTP REST & OAuth 2.0 base feed for Saxo Bank OpenAPI."""

    @classmethod
    def _capabilities(cls) -> set[Capability]:
        return {
            Capability.GET_TICK,
            Capability.GET_DEPTH,
            Capability.GET_KLINE,
            Capability.GET_EXCHANGE_INFO,
            Capability.MAKE_ORDER,
            Capability.CANCEL_ORDER,
            Capability.QUERY_ORDER,
            Capability.QUERY_OPEN_ORDERS,
            Capability.GET_DEALS,
            Capability.GET_BALANCE,
            Capability.GET_ACCOUNT,
            Capability.GET_POSITION,
        }

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        working_kwargs = dict(kwargs)
        raw_env = working_kwargs.pop("environment", None)
        raw_paper = working_kwargs.pop("paper", None)
        custom_rest_url = working_kwargs.pop("custom_rest_url", None) or working_kwargs.pop(
            "base_url", None
        )
        custom_auth_url = working_kwargs.pop("custom_auth_url", None)
        custom_ws_url = working_kwargs.pop("custom_ws_url", None)
        allow_env_credentials = bool(working_kwargs.pop("allow_env_credentials", False))
        sync_transport: httpx.BaseTransport | None = working_kwargs.pop("transport", None)
        async_transport: httpx.AsyncBaseTransport | None = working_kwargs.pop(
            "async_transport", None
        )
        auth_transport: httpx.BaseTransport | None = working_kwargs.pop(
            "auth_transport", sync_transport
        )
        rate_limiter: RateLimiter | None = working_kwargs.pop("rate_limiter", None)
        timeout_sec = float(working_kwargs.pop("timeout_sec", working_kwargs.get("timeout", 10.0)))
        max_read_retries = int(working_kwargs.pop("max_read_retries", 2))

        binding = extract_saxo_credentials(working_kwargs, allow_env=allow_env_credentials)

        working_kwargs.setdefault("exchange_name", "SAXO")
        super().__init__(data_queue, **working_kwargs)
        # Close base Feed's unused legacy HttpClient pool to avoid socket ResourceWarning
        self._http_client.close()

        try:
            self.asset_type = str(working_kwargs.get("asset_type") or "STK").strip().upper()
            resolved_env = parse_saxo_environment(
                str(raw_env) if raw_env is not None else None,
                paper=raw_paper,
            )
            self._environment: SaxoEnvironment = resolved_env
            self.paper: bool = resolved_env == "simulation"
            self._profile: SaxoEndpointProfile = resolve_endpoint_profile(
                resolved_env,
                custom_rest_url=str(custom_rest_url) if custom_rest_url is not None else None,
                custom_auth_url=str(custom_auth_url) if custom_auth_url is not None else None,
                custom_ws_url=str(custom_ws_url) if custom_ws_url is not None else None,
            )
            self._params = SaxoExchangeData(
                asset_type=self.asset_type,
                environment=resolved_env,
            )
            self._params.rest_url = self._profile.rest_base_url
            self._params.auth_url = self._profile.auth_base_url
            self._params.authorize_url = self._profile.authorize_url
            self._params.token_url = self._profile.token_url
            self._params.wss_url = self._profile.streaming_ws_url
            self._params.wss_authorize_url = self._profile.streaming_auth_url
            self._params.acct_wss_url = self._profile.streaming_ws_url

            self._credential_binding: CredentialBinding = binding
            raw_tok = str(binding.extra_secrets.get("access_token") or "").strip()
            clean_tok = normalize_bearer_token(raw_tok) if raw_tok else ""
            raw_ref = str(binding.extra_secrets.get("refresh_token") or "").strip()
            self._token_state = SaxoTokenState(
                access_token=clean_tok,
                refresh_token=raw_ref,
            )
            self._last_pkce_verifier: str = str(
                binding.extra_secrets.get("code_verifier") or ""
            ).strip()

            uses_mock = isinstance(sync_transport, httpx.MockTransport)
            self._rate_limiter = (
                rate_limiter
                if rate_limiter is not None
                else build_default_saxo_rate_limiter(
                    session_orders_per_sec=50 if uses_mock else 1,
                    session_requests_per_min=600 if uses_mock else 120,
                )
            )
            self._sync_transport = sync_transport
            self._async_transport = async_transport
            self._auth_transport = auth_transport
            self.http_engine = HttpEngine(
                venue="SAXO",
                base_url=self._profile.rest_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=max_read_retries,
                rate_limiter=self._rate_limiter,
                binding=self._credential_binding,
                transport=sync_transport,
            )
            self.auth_http_engine = HttpEngine(
                venue="SAXO",
                base_url=self._profile.auth_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=0,
                binding=self._credential_binding,
                transport=auth_transport,
            )
            self.async_http_engine = AsyncHttpEngine(
                venue="SAXO",
                base_url=self._profile.rest_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=max_read_retries,
                rate_limiter=self._rate_limiter,
                binding=self._credential_binding,
                transport=async_transport,
            )
            codec_mt = "FX" if self.asset_type == "FX" else "STK"
            self._codec = SaxoSymbolCodec(codec_mt)
            self._wire_local = threading.local()
            self._session_lock = threading.RLock()
            self._oauth_refresh_lock = threading.RLock()
            self._is_closed = False
            self._connected = True
        except BaseException:
            with contextlib.suppress(Exception):
                if hasattr(self, "http_engine"):
                    self.http_engine.close()
                if hasattr(self, "auth_http_engine"):
                    self.auth_http_engine.close()
            raise

    @property
    def credential_binding(self) -> CredentialBinding:
        with self._session_lock:
            return self._credential_binding

    @property
    def environment(self) -> SaxoEnvironment:
        return self._environment

    @property
    def profile(self) -> SaxoEndpointProfile:
        return self._profile

    @property
    def is_closed(self) -> bool:
        with self._session_lock:
            return self._is_closed

    @property
    def access_token(self) -> str:
        with self._session_lock:
            return self._token_state.access_token

    @property
    def refresh_token(self) -> str:
        with self._session_lock:
            return self._token_state.refresh_token

    @property
    def account_key(self) -> str:
        with self._session_lock:
            return str(self._credential_binding.public_metadata.get("account_key") or "").strip()

    @property
    def client_key(self) -> str:
        with self._session_lock:
            return str(self._credential_binding.public_metadata.get("client_key") or "").strip()

    @property
    def app_key(self) -> str:
        with self._session_lock:
            return str(self._credential_binding.extra_secrets.get("app_key") or "").strip()

    @property
    def app_secret(self) -> str:
        with self._session_lock:
            return str(self._credential_binding.extra_secrets.get("app_secret") or "").strip()

    @property
    def redirect_uri(self) -> str:
        with self._session_lock:
            return str(self._credential_binding.public_metadata.get("redirect_uri") or "").strip()

    def register_display_symbol(self, display_symbol: str, canonical_symbol: str) -> None:
        self._codec.register_display_symbol(display_symbol, canonical_symbol)

    def resolve_symbol(self, symbol: str) -> tuple[str, int, str]:
        """Resolve `'Stock:211'` or mapped display ticker to `(AssetType, uic, 'AssetType:Uic')`."""
        canon = self._codec.to_canonical_symbol(symbol)
        asset_type, uic = parse_saxo_symbol(canon)
        return asset_type, uic, canon

    def has_credentials(self) -> bool:
        with self._session_lock:
            if self._is_closed:
                return False
            return bool(self._token_state.access_token) and (
                not self._token_state.is_access_token_expired()
            )

    def has_refresh_token(self) -> bool:
        with self._session_lock:
            if self._is_closed:
                return False
            has_rt = bool(self._token_state.refresh_token) and (
                not self._token_state.is_refresh_token_expired()
            )
            has_flow = bool(self._last_pkce_verifier) or bool(self.app_key and self.app_secret)
            return has_rt and has_flow

    def is_connected(self) -> bool:
        with self._session_lock:
            return self._connected and not self._is_closed

    def connect(self) -> None:
        with self._session_lock:
            if self._is_closed:
                raise ContractError("[SAXO] Cannot reconnect a closed SaxoRequestData instance")
            self._connected = True

    def disconnect(self) -> None:
        with self._session_lock:
            self._connected = False
            self._is_closed = True
        self.http_engine.close()
        self.auth_http_engine.close()
        super().disconnect()

    async def aclose(self) -> None:
        with self._session_lock:
            self._connected = False
            self._is_closed = True
        self.http_engine.close()
        self.auth_http_engine.close()
        await self.async_http_engine.aclose()

    def get_environment_info(self) -> dict[str, Any]:
        return {
            "venue": "SAXO",
            "environment": self._environment,
            "paper": self.paper,
            "rest_base_url": self._profile.rest_base_url,
            "auth_base_url": self._profile.auth_base_url,
            "authorize_url": self._profile.authorize_url,
            "token_url": self._profile.token_url,
            "streaming_ws_url": self._profile.streaming_ws_url,
            "streaming_auth_url": self._profile.streaming_auth_url,
            "verified": True,
        }

    def translate_error(self, payload: Any) -> UnifiedError | None:
        if not isinstance(payload, Mapping):
            return None
        return SaxoErrorTranslator.translate(dict(payload), "SAXO")

    @contextlib.contextmanager
    def track_wire_entry(self) -> Iterator[WireEntryTracker]:
        tracker = WireEntryTracker(entered=False)
        prev = getattr(self._wire_local, "tracker", None)
        self._wire_local.tracker = tracker
        try:
            yield tracker
        finally:
            self._wire_local.tracker = prev

    def _mark_wire_entered(self) -> None:
        tracker = getattr(self._wire_local, "tracker", None)
        if isinstance(tracker, WireEntryTracker):
            tracker.entered = True

    def _build_headers(self, *, request_id: str | None = None) -> dict[str, str]:
        with self._session_lock:
            tok = self._token_state.access_token
            if not tok:
                raise ContractError(
                    "[SAXO] Missing Bearer access_token for authenticated request"
                )
            if self._token_state.is_access_token_expired():
                raise ContractError(
                    "[SAXO] OAuth Bearer access_token has expired; refresh token before request"
                )
        return build_saxo_bearer_headers(access_token=tok, request_id=request_id)

    def _update_tokens_and_metadata(
        self,
        *,
        token_state: SaxoTokenState | None = None,
        account_key: str | None = None,
        client_key: str | None = None,
        code_verifier: str | None = None,
    ) -> None:
        with self._session_lock:
            extra = dict(self._credential_binding.extra_secrets)
            meta = dict(self._credential_binding.public_metadata)
            if token_state is not None:
                self._token_state = token_state
                extra["access_token"] = token_state.access_token
                if token_state.refresh_token:
                    extra["refresh_token"] = token_state.refresh_token
            if code_verifier is not None and code_verifier.strip():
                self._last_pkce_verifier = code_verifier.strip()
                extra["code_verifier"] = self._last_pkce_verifier
            if account_key is not None and account_key.strip():
                meta["account_key"] = account_key.strip()
            if client_key is not None and client_key.strip():
                meta["client_key"] = client_key.strip()

            self._credential_binding = CredentialBinding(
                venue="SAXO",
                api_key=self._credential_binding.api_key,
                api_secret=self._credential_binding.api_secret,
                passphrase=self._credential_binding.passphrase,
                extra_secrets=extra,
                public_metadata=meta,
            )
            self.http_engine.binding = self._credential_binding
            self.auth_http_engine.binding = self._credential_binding
            self.async_http_engine.binding = self._credential_binding

    def request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, Any] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        encoding: PayloadEncoding | None = None,
        client_order_id: str | None = None,
        request_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], tuple[Any, bool | None]] | None = None,
    ) -> RequestData:
        """Execute a synchronous Saxo OpenAPI HTTP request via `HttpEngine`."""
        if self.is_closed:
            raise ContractError("[SAXO] SaxoRequestData is already closed")
        if endpoint_key_or_path in self._params.rest_paths:
            resolved_method = (method or self._params.get_rest_method(endpoint_key_or_path)).upper()
            template = self._params.get_rest_path(endpoint_key_or_path)
            resolved_path = format_saxo_rest_path(template, path_params)
        else:
            resolved_method = (method or "GET").upper()
            resolved_path = validate_saxo_relative_path(endpoint_key_or_path)

        headers = self._build_headers(request_id=request_id)
        eff_encoding: PayloadEncoding = (
            encoding
            if encoding is not None
            else ("query" if resolved_method in {"GET", "DELETE"} and body is None else "json")
        )
        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding=eff_encoding,
            signed=False,
        )
        self._mark_wire_entered()
        raw_resp = self.http_engine.request(
            spec,
            params=params,
            body=body,
            headers=headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    async def async_request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, Any] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        encoding: PayloadEncoding | None = None,
        client_order_id: str | None = None,
        request_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], tuple[Any, bool | None]] | None = None,
    ) -> RequestData:
        """Execute an asynchronous Saxo OpenAPI HTTP request via `AsyncHttpEngine`."""
        if self.is_closed:
            raise ContractError("[SAXO] SaxoRequestData is already closed")
        if endpoint_key_or_path in self._params.rest_paths:
            resolved_method = (method or self._params.get_rest_method(endpoint_key_or_path)).upper()
            template = self._params.get_rest_path(endpoint_key_or_path)
            resolved_path = format_saxo_rest_path(template, path_params)
        else:
            resolved_method = (method or "GET").upper()
            resolved_path = validate_saxo_relative_path(endpoint_key_or_path)

        headers = self._build_headers(request_id=request_id)
        eff_encoding: PayloadEncoding = (
            encoding
            if encoding is not None
            else ("query" if resolved_method in {"GET", "DELETE"} and body is None else "json")
        )
        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding=eff_encoding,
            signed=False,
        )
        self._mark_wire_entered()
        raw_resp = await self.async_http_engine.request(
            spec,
            params=params,
            body=body,
            headers=headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    # ------------------------------------------------------------------
    # OAuth 2.0 Authorization Code / PKCE (`S256`) & Token Refresh
    # ------------------------------------------------------------------
    def create_oauth_authorization_session(
        self,
        *,
        app_key: str | None = None,
        redirect_uri: str | None = None,
        state: str | None = None,
        use_pkce: bool = True,
        code_verifier: str | None = None,
    ) -> dict[str, str]:
        """Generate OAuth `/authorize` URL (and store PKCE `code_verifier` when `use_pkce=True`)."""
        eff_app_key = str(app_key or self.app_key).strip()
        eff_redirect = str(redirect_uri or self.redirect_uri).strip()
        verifier_out = ""
        challenge_out: str | None = None
        if use_pkce:
            if code_verifier is not None and code_verifier.strip():
                verifier_out = code_verifier.strip()
            else:
                pair = generate_pkce_pair()
                verifier_out = pair.code_verifier
                challenge_out = pair.code_challenge
            self._update_tokens_and_metadata(code_verifier=verifier_out)

        url = build_oauth_authorize_url(
            app_key=eff_app_key,
            redirect_uri=eff_redirect,
            environment=self._environment,
            state=state,
            code_challenge=challenge_out,
            code_verifier=verifier_out if (use_pkce and challenge_out is None) else None,
            custom_auth_url=self._profile.auth_base_url,
        )
        return {
            "authorize_url": url,
            "code_verifier": verifier_out,
            "environment": self._environment,
        }

    def exchange_authorization_code(
        self,
        code: str,
        *,
        app_key: str | None = None,
        app_secret: str | None = None,
        redirect_uri: str | None = None,
        code_verifier: str | None = None,
    ) -> RequestData:
        """Exchange OAuth `code` via `POST {auth_base}/token` (Confidential or PKCE `S256`)."""
        with self._oauth_refresh_lock:
            if self.is_closed:
                raise ContractError("[SAXO] SaxoRequestData is already closed")
            with self._session_lock:
                stored_verifier = self._last_pkce_verifier
            eff_verifier = (
                code_verifier if code_verifier is not None else (stored_verifier or None)
            )
            req = build_oauth_token_exchange_request(
                code=code,
                app_key=str(app_key or self.app_key),
                redirect_uri=str(redirect_uri or self.redirect_uri),
                environment=self._environment,
                app_secret=(app_secret if app_secret is not None else (self.app_secret or None)),
                code_verifier=eff_verifier,
                custom_auth_url=self._profile.auth_base_url,
            )
            spec = EndpointSpec(
                method="POST",
                path="/token",
                operation_kind="write",
                encoding="form",
                signed=False,
            )
            raw_resp = self.auth_http_engine.request(
                spec,
                body=req.form_body,
                headers=req.headers,
            )
            if (
                isinstance(raw_resp, Mapping)
                and is_saxo_payload_success(raw_resp)
                and raw_resp.get("access_token")
            ):
                state = SaxoTokenState.from_token_payload(raw_resp)
                self._update_tokens_and_metadata(
                    token_state=state,
                    code_verifier=eff_verifier,
                )
            return RequestData(
                raw_resp,
                {
                    "exchange_name": self.exchange_name,
                    "asset_type": self.asset_type,
                    "environment": self._environment,
                    "request_type": "oauth_exchange_code",
                },
            )

    def refresh_access_token(
        self,
        *,
        refresh_token: str | None = None,
        app_key: str | None = None,
        app_secret: str | None = None,
        code_verifier: str | None = None,
    ) -> RequestData:
        """Refresh `access_token` via `POST {auth_base}/token` (`grant_type=refresh_token`)."""
        with self._oauth_refresh_lock:
            if self.is_closed:
                raise ContractError("[SAXO] SaxoRequestData is already closed")
            eff_rt = str(refresh_token or self.refresh_token).strip()
            with self._session_lock:
                stored_verifier = self._last_pkce_verifier
            eff_verifier = (
                code_verifier if code_verifier is not None else (stored_verifier or None)
            )
            req = build_oauth_refresh_token_request(
                refresh_token=eff_rt,
                app_key=(app_key if app_key is not None else (self.app_key or None)),
                app_secret=(app_secret if app_secret is not None else (self.app_secret or None)),
                code_verifier=eff_verifier,
                redirect_uri=self.redirect_uri or None,
                environment=self._environment,
                custom_auth_url=self._profile.auth_base_url,
            )
            spec = EndpointSpec(
                method="POST",
                path="/token",
                operation_kind="write",
                encoding="form",
                signed=False,
            )
            raw_resp = self.auth_http_engine.request(
                spec,
                body=req.form_body,
                headers=req.headers,
            )
            if (
                isinstance(raw_resp, Mapping)
                and is_saxo_payload_success(raw_resp)
                and raw_resp.get("access_token")
            ):
                state = SaxoTokenState.from_token_payload(raw_resp, fallback_refresh_token=eff_rt)
                self._update_tokens_and_metadata(token_state=state)
            return RequestData(
                raw_resp,
                {
                    "exchange_name": self.exchange_name,
                    "asset_type": self.asset_type,
                    "environment": self._environment,
                    "request_type": "oauth_refresh_token",
                },
            )

    # ------------------------------------------------------------------
    # Root Session, User, Client & Account Identity Endpoints
    # ------------------------------------------------------------------
    def get_session_capabilities(self) -> RequestData:
        return self.request("get_session_capabilities", operation_kind="read")

    def set_session_capabilities(self, trade_level: str = "FullTradingAndChat") -> RequestData:
        if trade_level not in {"FullTradingAndChat", "OrdersOnly"}:
            raise ContractError(
                f"[SAXO] Unsupported TradeLevel {trade_level!r}; "
                "expected 'FullTradingAndChat' or 'OrdersOnly'"
            )
        return self.request(
            "set_session_capabilities",
            body={"TradeLevel": trade_level},
            operation_kind="write",
        )

    def get_user_me(self) -> RequestData:
        return self.request("get_user_me", operation_kind="read")

    def get_client_me(self) -> RequestData:
        resp = self.request("get_client_me", operation_kind="read")
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and is_saxo_payload_success(raw):
            ck = str(raw.get("ClientKey") or "").strip() or None
            ak = str(raw.get("DefaultAccountKey") or "").strip() if not self.account_key else None
            if ck or ak:
                self._update_tokens_and_metadata(account_key=ak, client_key=ck)
        return resp

    def get_accounts_me(self) -> RequestData:
        resp = self.request("get_accounts_me", operation_kind="read")
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and isinstance(raw.get("Data"), list) and raw["Data"]:
            first = raw["Data"][0]
            if isinstance(first, Mapping):
                ak = str(first.get("AccountKey") or "").strip() if not self.account_key else None
                ck = str(first.get("ClientKey") or "").strip() if not self.client_key else None
                if ak or ck:
                    self._update_tokens_and_metadata(account_key=ak, client_key=ck)
        return resp

    def ensure_account_and_client_keys(self) -> tuple[str, str]:
        """Resolve `(AccountKey, ClientKey)` from config or `/port/v1/clients/me`."""
        ak = self.account_key
        ck = self.client_key
        if ak and ck:
            return ak, ck
        with contextlib.suppress(Exception):
            self.get_client_me()
        ak = self.account_key
        ck = self.client_key
        if not ak or not ck:
            with contextlib.suppress(Exception):
                self.get_accounts_me()
        return self.account_key, self.client_key

    async def _async_ensure_account_and_client_keys(self) -> tuple[str, str]:
        ak = self.account_key
        ck = self.client_key
        if ak and ck:
            return ak, ck
        with contextlib.suppress(Exception):
            resp = await self.async_request("get_client_me", operation_kind="read")
            raw = resp.get_input_data()
            if isinstance(raw, Mapping) and is_saxo_payload_success(raw):
                new_ck = str(raw.get("ClientKey") or "").strip() or None
                new_ak = (
                    str(raw.get("DefaultAccountKey") or "").strip()
                    if not self.account_key
                    else None
                )
                if new_ck or new_ak:
                    self._update_tokens_and_metadata(account_key=new_ak, client_key=new_ck)
        ak = self.account_key
        ck = self.client_key
        if not ak or not ck:
            with contextlib.suppress(Exception):
                resp2 = await self.async_request("get_accounts_me", operation_kind="read")
                raw2 = resp2.get_input_data()
                if (
                    isinstance(raw2, Mapping)
                    and isinstance(raw2.get("Data"), list)
                    and raw2["Data"]
                ):
                    first = raw2["Data"][0]
                    if isinstance(first, Mapping):
                        new_ak2 = (
                            str(first.get("AccountKey") or "").strip()
                            if not self.account_key
                            else None
                        )
                        new_ck2 = (
                            str(first.get("ClientKey") or "").strip()
                            if not self.client_key
                            else None
                        )
                        if new_ak2 or new_ck2:
                            self._update_tokens_and_metadata(
                                account_key=new_ak2, client_key=new_ck2
                            )
        return self.account_key, self.client_key

    # ------------------------------------------------------------------
    # Reference Data (`/ref/v1/instruments` & `/details`)
    # ------------------------------------------------------------------
    def search_instruments(
        self,
        keywords: str | None = None,
        *,
        asset_types: str | Sequence[str] | None = None,
        exchange_id: str | None = None,
        include_non_tradable: bool = False,
        top: int = 50,
        skip: int = 0,
        account_key: str | None = None,
    ) -> RequestData:
        top_int = _require_int(top, "top", min_value=1)
        skip_int = _require_int(skip, "skip", min_value=0)
        params: dict[str, Any] = {
            "$top": top_int,
            "$skip": skip_int,
            "IncludeNonTradable": "true" if include_non_tradable else "false",
        }
        if keywords and keywords.strip():
            params["Keywords"] = keywords.strip()
        if asset_types is not None:
            if isinstance(asset_types, str):
                params["AssetTypes"] = asset_types
            else:
                params["AssetTypes"] = ",".join(normalize_saxo_asset_type(a) for a in asset_types)
        if exchange_id and exchange_id.strip():
            params["ExchangeId"] = exchange_id.strip()
        eff_ak = account_key or self.account_key
        if eff_ak:
            params["AccountKey"] = eff_ak
        resp = self.request("search_instruments", params=params, operation_kind="read")
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and isinstance(raw.get("Data"), list):
            for row in raw["Data"]:
                if not isinstance(row, Mapping):
                    continue
                if str(row.get("SummaryType") or "Instrument") == "ContractOptionRoot":
                    continue
                uic = row.get("Identifier") if row.get("Identifier") is not None else row.get("Uic")
                at = row.get("AssetType")
                sym = row.get("Symbol")
                if uic is not None and at is not None and sym:
                    with contextlib.suppress(Exception):
                        norm_at = normalize_saxo_asset_type(str(at))
                        self.register_display_symbol(str(sym), f"{norm_at}:{int(uic)}")
        return resp

    def get_instrument_details(
        self,
        symbol: str,
        *,
        account_key: str | None = None,
    ) -> RequestData:
        saxo_at, uic, canon = self.resolve_symbol(symbol)
        eff_ak = account_key or self.account_key
        params = {"AccountKey": eff_ak} if eff_ak else None

        def _norm(data: Any, extra: dict[str, Any]) -> tuple[list[Any], bool]:
            return (
                [
                    SaxoSymbolData(
                        data,
                        has_been_json_encoded=True,
                        asset_type=extra.get("asset_type", self.asset_type),
                        target_uic=uic,
                    ).freeze()
                ],
                is_saxo_payload_success(data),
            )

        resp = self.request(
            "get_instrument_details",
            path_params={"Uic": uic, "AssetType": saxo_at},
            params=params,
            extra_data={"symbol_name": canon},
            operation_kind="read",
            normalize_func=_norm,
        )
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and raw.get("Symbol"):
            self.register_display_symbol(str(raw["Symbol"]), canon)
        return resp

    def list_instrument_details(
        self,
        uics: Sequence[int],
        asset_types: Sequence[str],
        *,
        account_key: str | None = None,
    ) -> RequestData:
        if isinstance(uics, str | bytes) or not uics:
            raise ContractError("[SAXO] list_instrument_details requires at least one Uic")
        if isinstance(asset_types, str | bytes) or not asset_types:
            raise ContractError("[SAXO] list_instrument_details requires at least one AssetType")
        params: dict[str, Any] = {
            "Uics": ",".join(str(_require_int(u, "uic", min_value=1)) for u in uics),
            "AssetTypes": ",".join(normalize_saxo_asset_type(a) for a in asset_types),
        }
        eff_ak = account_key or self.account_key
        if eff_ak:
            params["AccountKey"] = eff_ak
        return self.request("list_instrument_details", params=params, operation_kind="read")

    # ------------------------------------------------------------------
    # Market Data (`/trade/v1/infoprices`, `/prices`) & Charts (`/chart/v3/charts`)
    # ------------------------------------------------------------------
    def get_infoprice(
        self,
        symbol: str,
        *,
        amount: Decimal | int | str | None = None,
        account_key: str | None = None,
        field_groups: str = DEFAULT_INFOPRICE_FIELD_GROUPS,
    ) -> RequestData:
        saxo_at, uic, canon = self.resolve_symbol(symbol)
        params: dict[str, Any] = {
            "Uic": uic,
            "AssetType": saxo_at,
            "FieldGroups": field_groups,
        }
        if amount is not None:
            params["Amount"] = format_saxo_number(to_decimal(amount, "1"))
        eff_ak = account_key or self.account_key
        if eff_ak:
            params["AccountKey"] = eff_ak

        def _norm(data: Any, extra: dict[str, Any]) -> tuple[list[Any], bool]:
            return (
                [
                    SaxoTickerData(
                        data,
                        canon,
                        extra.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                ],
                is_saxo_payload_success(data),
            )

        return self.request(
            "get_infoprice",
            params=params,
            extra_data={"symbol_name": canon},
            operation_kind="read",
            normalize_func=_norm,
        )

    def get_infoprices_list(
        self,
        symbols: Sequence[str],
        *,
        account_key: str | None = None,
        field_groups: str = DEFAULT_INFOPRICE_FIELD_GROUPS,
    ) -> RequestData:
        if not symbols:
            raise ContractError("[SAXO] get_infoprices_list requires at least one symbol")
        resolved = [self.resolve_symbol(s) for s in symbols]
        first_at = resolved[0][0]
        if any(item[0] != first_at for item in resolved):
            raise ContractError(
                "[SAXO] /trade/v1/infoprices/list requires all symbols to share one AssetType"
            )
        params: dict[str, Any] = {
            "Uics": ",".join(str(item[1]) for item in resolved),
            "AssetType": first_at,
            "FieldGroups": field_groups,
        }
        eff_ak = account_key or self.account_key
        if eff_ak:
            params["AccountKey"] = eff_ak
        return self.request("get_infoprices_list", params=params, operation_kind="read")

    def create_infoprice_subscription(
        self,
        symbols: Sequence[str],
        *,
        context_id: str,
        reference_id: str,
        refresh_rate_ms: int = 1000,
        account_key: str | None = None,
        field_groups: Sequence[str] = (
            "DisplayAndFormat",
            "InstrumentPriceDetails",
            "MarketDepth",
            "PriceInfo",
            "PriceInfoDetails",
            "Quote",
        ),
    ) -> RequestData:
        if not symbols:
            raise ContractError("[SAXO] create_infoprice_subscription requires symbols")
        resolved = [self.resolve_symbol(s) for s in symbols]
        first_at = resolved[0][0]
        args: dict[str, Any] = {
            "Uics": ",".join(str(item[1]) for item in resolved),
            "AssetType": first_at,
            "FieldGroups": list(field_groups),
        }
        eff_ak = account_key or self.account_key
        if eff_ak:
            args["AccountKey"] = eff_ak
        rate_int = _require_int(refresh_rate_ms, "refresh_rate_ms", min_value=1)
        body: dict[str, Any] = {
            "Arguments": args,
            "ContextId": str(context_id).strip(),
            "ReferenceId": str(reference_id).strip(),
            "RefreshRate": max(100, rate_int),
        }
        return self.request("create_infoprice_subscription", body=body, operation_kind="read")

    def create_price_subscription(
        self,
        symbol: str,
        *,
        context_id: str,
        reference_id: str,
        amount: Decimal | int | None = None,
        refresh_rate_ms: int = 1000,
        account_key: str | None = None,
    ) -> RequestData:
        rate_int = _require_int(refresh_rate_ms, "refresh_rate_ms", min_value=1)
        saxo_at, uic, _canon = self.resolve_symbol(symbol)
        args: dict[str, Any] = {
            "Uic": uic,
            "AssetType": saxo_at,
            "FieldGroups": [
                "DisplayAndFormat",
                "InstrumentPriceDetails",
                "MarketDepth",
                "PriceInfo",
                "PriceInfoDetails",
                "Quote",
            ],
        }
        if amount is not None:
            args["Amount"] = format_saxo_number(to_decimal(amount, "1"))
        eff_ak = account_key or self.account_key
        if eff_ak:
            args["AccountKey"] = eff_ak
        body: dict[str, Any] = {
            "Arguments": args,
            "ContextId": str(context_id).strip(),
            "ReferenceId": str(reference_id).strip(),
            "RefreshRate": max(100, rate_int),
        }
        return self.request("create_price_subscription", body=body, operation_kind="read")

    def delete_context_subscriptions(self, context_id: str) -> RequestData:
        """Remove all streaming subscriptions for `context_id`.

        Note: Does NOT send the deprecated `Tag` query parameter removed by Saxo in April 2026
        (`DELETE /root/v1/subscriptions/{ContextId}` returns HTTP 400 if `Tag` is passed).
        """
        clean_ctx = str(context_id or "").strip()
        if not clean_ctx:
            raise ContractError("[SAXO] context_id must not be empty")
        return self.request(
            "delete_context_subscriptions",
            path_params={"ContextId": clean_ctx},
            operation_kind="read",
        )

    def get_charts(
        self,
        symbol: str,
        timeframe: str | int = "1m",
        *,
        count: int = 100,
        mode: str | None = None,
        time_iso: str | None = None,
        extended_hours: bool = False,
        account_key: str | None = None,
    ) -> RequestData:
        """Fetch historical OHLC bars from official `GET /chart/v3/charts` (max 1200 samples)."""
        count_int = _require_int(count, "count", min_value=1)
        saxo_at, uic, canon = self.resolve_symbol(symbol)
        horizon = resolve_saxo_chart_horizon(timeframe)
        bounded_count = min(count_int, 1200)
        params: dict[str, Any] = {
            "Uic": uic,
            "AssetType": saxo_at,
            "Horizon": horizon,
            "Count": bounded_count,
            "FieldGroups": DEFAULT_CHART_FIELD_GROUPS,
        }
        if extended_hours:
            params["ExtendedHoursEnabled"] = "true"
        if time_iso is not None and time_iso.strip():
            eff_mode = str(mode or "UpTo").strip()
            if eff_mode not in {"UpTo", "From"}:
                raise ContractError(f"[SAXO] Chart Mode must be 'UpTo' or 'From', got {eff_mode!r}")
            params["Mode"] = eff_mode
            params["Time"] = time_iso.strip()
        eff_ak = account_key or self.account_key
        if eff_ak:
            params["AccountKey"] = eff_ak

        def _norm(data: Any, extra: dict[str, Any]) -> tuple[list[Any], bool]:
            samples = extract_saxo_chart_samples(data)
            return (
                [
                    SaxoBarData(
                        sample,
                        canon,
                        extra.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                        horizon_minutes=horizon,
                    ).freeze()
                    for sample in samples
                ],
                is_saxo_payload_success(data),
            )

        return self.request(
            "get_charts",
            params=params,
            extra_data={"symbol_name": canon, "horizon": horizon},
            operation_kind="read",
            normalize_func=_norm,
        )

    # ------------------------------------------------------------------
    # Trading v2 (`/trade/v2/orders`, `/precheck`, conditional/related/OCO)
    # ------------------------------------------------------------------
    def precheck_order(self, order_body: Mapping[str, Any]) -> RequestData:
        """Validate margin/cost impact via `POST /trade/v2/orders/precheck` (non-mutating read)."""
        return self.request("precheck_order", body=dict(order_body), operation_kind="read")

    def place_order_payload(
        self,
        order_body: Mapping[str, Any],
        *,
        client_order_id: str | None = None,
        symbol_name: str = "",
    ) -> RequestData:
        """Submit a pre-built official `POST /trade/v2/orders` payload (single-attempt write)."""

        def _norm(data: Any, extra: dict[str, Any]) -> tuple[list[Any], bool]:
            return (
                [
                    SaxoOrderData(
                        data,
                        symbol_name or str(extra.get("symbol_name") or ""),
                        extra.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                ],
                is_saxo_payload_success(data),
            )

        return self.request(
            "place_order",
            body=dict(order_body),
            extra_data={"symbol_name": symbol_name},
            operation_kind="write",
            client_order_id=client_order_id,
            normalize_func=_norm,
        )

    def _build_place_order_wire_body(
        self,
        symbol: str,
        *,
        side: str,
        amount: Decimal | int | str,
        order_type: str = "Limit",
        price: Decimal | int | str | None = None,
        stop_limit_price: Decimal | int | str | None = None,
        trailing_stop_distance: Decimal | int | str | None = None,
        trailing_stop_step: Decimal | int | str | None = None,
        duration_type: str = "GoodTillCancel",
        expiration_date_time: str | None = None,
        external_reference: str | None = None,
        account_key: str | None = None,
        manual_order: bool = False,
        related_orders: Sequence[Mapping[str, Any]] | None = None,
        position_id: str | None = None,
    ) -> tuple[dict[str, Any], str, str]:
        saxo_at, uic, canon = self.resolve_symbol(symbol)
        okey = str(order_type or "Limit").strip().replace("_", "").replace("-", "").upper()
        if okey not in SAXO_PLACEABLE_ORDER_TYPES:
            raise ContractError(f"[SAXO] Unsupported Saxo OrderType: {order_type!r}")
        saxo_otype = SAXO_PLACEABLE_ORDER_TYPES[okey]

        side_norm = str(side or "").strip().upper()
        if side_norm not in {"BUY", "SELL"}:
            raise ContractError(f"[SAXO] BuySell must be 'Buy' or 'Sell', got {side!r}")

        amt_dec = to_decimal(amount, None)
        if amt_dec <= Decimal("0"):
            raise ContractError("[SAXO] Order Amount must be > 0")

        dkey = str(duration_type or "GoodTillCancel").strip().replace("_", "").upper()
        if dkey not in SAXO_DURATION_TYPES:
            raise ContractError(f"[SAXO] Unsupported OrderDuration: {duration_type!r}")
        dur_obj: dict[str, Any] = {"DurationType": SAXO_DURATION_TYPES[dkey]}
        if dur_obj["DurationType"] == "GoodTillDate":
            if not expiration_date_time:
                raise ContractError("[SAXO] GoodTillDate requires expiration_date_time")
            dur_obj["ExpirationDateTime"] = expiration_date_time
            dur_obj["ExpirationDateContainsTime"] = "T" in expiration_date_time

        body: dict[str, Any] = {
            "Uic": uic,
            "AssetType": saxo_at,
            "BuySell": "Buy" if side_norm == "BUY" else "Sell",
            "Amount": format_saxo_number(amt_dec),
            "OrderType": saxo_otype,
            "ManualOrder": bool(manual_order),
            "OrderDuration": dur_obj,
        }
        eff_ak = str(account_key or self.account_key).strip()
        if eff_ak:
            body["AccountKey"] = eff_ak

        ext_ref = derive_saxo_external_reference(external_reference)
        if ext_ref:
            body["ExternalReference"] = ext_ref

        if price is not None:
            px_dec = to_decimal(price, None)
            if px_dec <= Decimal("0"):
                raise ContractError("[SAXO] OrderPrice must be > 0")
            body["OrderPrice"] = format_saxo_number(px_dec)
        elif saxo_otype != "Market":
            raise ContractError(f"[SAXO] OrderType={saxo_otype} requires price (OrderPrice)")

        if saxo_otype == "StopLimit":
            if stop_limit_price is None:
                raise ContractError("[SAXO] StopLimit order requires stop_limit_price")
            sl_dec = to_decimal(stop_limit_price, None)
            if sl_dec <= Decimal("0"):
                raise ContractError("[SAXO] StopLimitPrice must be > 0")
            body["StopLimitPrice"] = format_saxo_number(sl_dec)

        if saxo_otype.startswith("TrailingStop"):
            if trailing_stop_distance is None or trailing_stop_step is None:
                raise ContractError(
                    f"[SAXO] {saxo_otype} requires trailing_stop_distance and trailing_stop_step"
                )
            dist_dec = to_decimal(trailing_stop_distance, None)
            step_dec = to_decimal(trailing_stop_step, None)
            if dist_dec <= Decimal("0") or step_dec <= Decimal("0"):
                raise ContractError("[SAXO] TrailingStop distance and step must be > 0")
            body["TrailingStopDistanceToMarket"] = format_saxo_number(dist_dec)
            body["TrailingStopStep"] = format_saxo_number(step_dec)

        if position_id:
            body["PositionId"] = str(position_id).strip()
        if related_orders:
            body["Orders"] = [dict(leg) for leg in related_orders]
        return body, ext_ref, canon

    def place_order(
        self,
        symbol: str,
        *,
        side: str,
        amount: Decimal | int | str,
        order_type: str = "Limit",
        price: Decimal | int | str | None = None,
        stop_limit_price: Decimal | int | str | None = None,
        trailing_stop_distance: Decimal | int | str | None = None,
        trailing_stop_step: Decimal | int | str | None = None,
        duration_type: str = "GoodTillCancel",
        expiration_date_time: str | None = None,
        external_reference: str | None = None,
        account_key: str | None = None,
        manual_order: bool = False,
        related_orders: Sequence[Mapping[str, Any]] | None = None,
        position_id: str | None = None,
    ) -> RequestData:
        """Place a standalone, conditional (`Stop`/`StopLimit`/`TrailingStop`), or bracket order."""
        body, ext_ref, canon = self._build_place_order_wire_body(
            symbol,
            side=side,
            amount=amount,
            order_type=order_type,
            price=price,
            stop_limit_price=stop_limit_price,
            trailing_stop_distance=trailing_stop_distance,
            trailing_stop_step=trailing_stop_step,
            duration_type=duration_type,
            expiration_date_time=expiration_date_time,
            external_reference=external_reference,
            account_key=account_key,
            manual_order=manual_order,
            related_orders=related_orders,
            position_id=position_id,
        )
        return self.place_order_payload(
            body,
            client_order_id=ext_ref or None,
            symbol_name=canon,
        )

    def modify_order(
        self,
        order_id: str,
        *,
        asset_type: str,
        order_type: str = "Limit",
        amount: Decimal | int | str | None = None,
        price: Decimal | int | str | None = None,
        stop_limit_price: Decimal | int | str | None = None,
        trailing_stop_distance: Decimal | int | str | None = None,
        trailing_stop_step: Decimal | int | str | None = None,
        duration_type: str = "GoodTillCancel",
        expiration_date_time: str | None = None,
        account_key: str | None = None,
    ) -> RequestData:
        """Atomically edit an existing order via `PATCH /trade/v2/orders`."""
        clean_oid = str(order_id or "").strip()
        if not clean_oid:
            raise ContractError("[SAXO] modify_order requires non-empty order_id")
        saxo_at = normalize_saxo_asset_type(asset_type)
        okey = str(order_type or "Limit").strip().replace("_", "").replace("-", "").upper()
        if okey not in SAXO_PLACEABLE_ORDER_TYPES:
            raise ContractError(f"[SAXO] Unsupported OrderType for PATCH: {order_type!r}")
        saxo_otype = SAXO_PLACEABLE_ORDER_TYPES[okey]

        dkey = str(duration_type or "GoodTillCancel").strip().replace("_", "").upper()
        if dkey not in SAXO_DURATION_TYPES:
            raise ContractError(f"[SAXO] Unsupported OrderDuration: {duration_type!r}")
        dur_obj: dict[str, Any] = {"DurationType": SAXO_DURATION_TYPES[dkey]}
        if dur_obj["DurationType"] == "GoodTillDate" and expiration_date_time:
            dur_obj["ExpirationDateTime"] = expiration_date_time
            dur_obj["ExpirationDateContainsTime"] = "T" in expiration_date_time

        eff_ak = str(account_key or self.account_key).strip()
        if not eff_ak:
            eff_ak, _ck = self.ensure_account_and_client_keys()
        if not eff_ak:
            raise ContractError("[SAXO] PATCH /trade/v2/orders requires AccountKey")

        body: dict[str, Any] = {
            "OrderId": clean_oid,
            "AccountKey": eff_ak,
            "AssetType": saxo_at,
            "OrderType": saxo_otype,
            "OrderDuration": dur_obj,
        }
        if amount is not None:
            amt_dec = to_decimal(amount, None)
            if amt_dec <= Decimal("0"):
                raise ContractError("[SAXO] Amended Amount must be > 0")
            body["Amount"] = format_saxo_number(amt_dec)
        if price is not None:
            px_dec = to_decimal(price, None)
            if px_dec <= Decimal("0"):
                raise ContractError("[SAXO] Amended OrderPrice must be > 0")
            body["OrderPrice"] = format_saxo_number(px_dec)
        if stop_limit_price is not None:
            sl_dec = to_decimal(stop_limit_price, None)
            if sl_dec <= Decimal("0"):
                raise ContractError("[SAXO] Amended StopLimitPrice must be > 0")
            body["StopLimitPrice"] = format_saxo_number(sl_dec)
        if trailing_stop_distance is not None:
            body["TrailingStopDistanceToMarket"] = format_saxo_number(
                to_decimal(trailing_stop_distance, None)
            )
        if trailing_stop_step is not None:
            body["TrailingStopStep"] = format_saxo_number(to_decimal(trailing_stop_step, None))

        return self.request(
            "modify_order",
            body=body,
            operation_kind="write",
            client_order_id=clean_oid,
        )

    def cancel_order_by_ids(
        self,
        order_ids: str | Sequence[str],
        *,
        account_key: str | None = None,
    ) -> RequestData:
        """Cancel one or more orders via `DELETE /trade/v2/orders/{OrderIds}?AccountKey=...`."""
        if isinstance(order_ids, str):
            joined = ",".join(part.strip() for part in order_ids.split(",") if part.strip())
        else:
            joined = ",".join(str(oid).strip() for oid in order_ids if str(oid).strip())
        if not joined:
            raise ContractError("[SAXO] cancel_order_by_ids requires non-empty OrderIds")

        eff_ak = str(account_key or self.account_key).strip()
        if not eff_ak:
            eff_ak, _ck = self.ensure_account_and_client_keys()
        if not eff_ak:
            raise ContractError("[SAXO] DELETE /trade/v2/orders/{OrderIds} requires AccountKey")

        return self.request(
            "cancel_order",
            path_params={"OrderIds": joined},
            params={"AccountKey": eff_ak},
            operation_kind="write",
            client_order_id=joined,
        )

    # ------------------------------------------------------------------
    # Portfolio (`/port/v1/*`) & Order Activities Audit (`/cs/v1/audit/orderactivities`)
    # ------------------------------------------------------------------
    def get_balances(
        self,
        *,
        account_key: str | None = None,
        client_key: str | None = None,
    ) -> RequestData:
        eff_ak = str(account_key or self.account_key).strip()
        eff_ck = str(client_key or self.client_key).strip()

        def _norm(data: Any, extra: dict[str, Any]) -> tuple[list[Any], bool]:
            return (
                [
                    SaxoBalanceData(
                        data,
                        asset_type=extra.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                ],
                is_saxo_payload_success(data),
            )

        if eff_ak or eff_ck:
            params: dict[str, Any] = {}
            if eff_ak:
                params["AccountKey"] = eff_ak
            if eff_ck:
                params["ClientKey"] = eff_ck
            return self.request(
                "get_balances",
                params=params,
                operation_kind="read",
                normalize_func=_norm,
            )
        return self.request("get_balances_me", operation_kind="read", normalize_func=_norm)

    def get_positions(
        self,
        *,
        account_key: str | None = None,
        client_key: str | None = None,
    ) -> RequestData:
        eff_ak = str(account_key or self.account_key).strip()
        eff_ck = str(client_key or self.client_key).strip()
        params: dict[str, Any] = {"FieldGroups": DEFAULT_POSITION_FIELD_GROUPS}

        def _norm(data: Any, extra: dict[str, Any]) -> tuple[list[Any], bool]:
            rows = data.get("Data", []) if isinstance(data, Mapping) else []
            return (
                [
                    SaxoPositionData(
                        r,
                        "",
                        extra.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                    for r in rows
                    if isinstance(r, Mapping)
                ],
                is_saxo_payload_success(data),
            )

        if eff_ak or eff_ck:
            if eff_ak:
                params["AccountKey"] = eff_ak
            if eff_ck:
                params["ClientKey"] = eff_ck
            return self.request(
                "get_positions",
                params=params,
                operation_kind="read",
                normalize_func=_norm,
            )
        return self.request(
            "get_positions_me",
            params=params,
            operation_kind="read",
            normalize_func=_norm,
        )

    def get_netpositions(
        self,
        *,
        account_key: str | None = None,
        client_key: str | None = None,
    ) -> RequestData:
        eff_ak = str(account_key or self.account_key).strip()
        eff_ck = str(client_key or self.client_key).strip()
        params: dict[str, Any] = {"FieldGroups": "DisplayAndFormat,NetPositionBase,NetPositionView"}
        if eff_ak or eff_ck:
            if eff_ak:
                params["AccountKey"] = eff_ak
            if eff_ck:
                params["ClientKey"] = eff_ck
            return self.request("get_netpositions", params=params, operation_kind="read")
        return self.request("get_netpositions_me", params=params, operation_kind="read")

    def get_closed_positions(
        self,
        *,
        client_key: str | None = None,
        top: int = 100,
    ) -> RequestData:
        top_int = _require_int(top, "top", min_value=1)
        params: dict[str, Any] = {"$top": top_int}
        eff_ck = str(client_key or self.client_key).strip()
        if eff_ck:
            params["ClientKey"] = eff_ck
        return self.request("get_closed_positions", params=params, operation_kind="read")

    def get_open_orders_portfolio(
        self,
        *,
        account_key: str | None = None,
        client_key: str | None = None,
        status: str = "All",
    ) -> RequestData:
        eff_ak = str(account_key or self.account_key).strip()
        eff_ck = str(client_key or self.client_key).strip()

        def _norm(data: Any, extra: dict[str, Any]) -> tuple[list[Any], bool]:
            rows = data.get("Data", []) if isinstance(data, Mapping) else []
            return (
                [
                    SaxoOrderData(
                        r,
                        "",
                        extra.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                    for r in rows
                    if isinstance(r, Mapping)
                ],
                is_saxo_payload_success(data),
            )

        if eff_ak or eff_ck:
            params: dict[str, Any] = {
                "FieldGroups": "DisplayAndFormat,ExchangeInfo",
                "Status": status,
            }
            if eff_ak:
                params["AccountKey"] = eff_ak
            if eff_ck:
                params["ClientKey"] = eff_ck
            return self.request(
                "get_open_orders",
                params=params,
                operation_kind="read",
                normalize_func=_norm,
            )
        return self.request("get_open_orders_me", operation_kind="read", normalize_func=_norm)

    def get_order_detail(
        self,
        order_id: str,
        *,
        client_key: str | None = None,
    ) -> RequestData:
        clean_oid = str(order_id or "").strip()
        if not clean_oid:
            raise ContractError("[SAXO] order_id must not be empty")
        eff_ck = str(client_key or self.client_key).strip()
        if not eff_ck:
            _ak, eff_ck = self.ensure_account_and_client_keys()
        if not eff_ck:
            raise ContractError(
                "[SAXO] GET /port/v1/orders/{ClientKey}/{OrderId} requires ClientKey"
            )
        return self.request(
            "get_order_by_id",
            path_params={"ClientKey": eff_ck, "OrderId": clean_oid},
            params={"FieldGroups": "DisplayAndFormat,ExchangeInfo"},
            operation_kind="read",
            normalize_func=lambda d, e: (
                [
                    SaxoOrderData(
                        d,
                        "",
                        e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                        target_order_id=clean_oid,
                    ).freeze()
                ],
                is_saxo_payload_success(d),
            ),
        )

    def get_order_activities(
        self,
        *,
        account_key: str | None = None,
        client_key: str | None = None,
        order_id: str | None = None,
        status: str = "Fill,FinalFill",
        from_date_time: str | None = None,
        to_date_time: str | None = None,
    ) -> RequestData:
        params: dict[str, Any] = {}
        eff_ak = str(account_key or self.account_key).strip()
        eff_ck = str(client_key or self.client_key).strip()
        if eff_ak:
            params["AccountKey"] = eff_ak
        if eff_ck:
            params["ClientKey"] = eff_ck
        if order_id and order_id.strip():
            params["OrderId"] = order_id.strip()
        if status and status.strip():
            params["Status"] = status.strip()
        if from_date_time and from_date_time.strip():
            params["FromDateTime"] = from_date_time.strip()
        if to_date_time and to_date_time.strip():
            params["ToDateTime"] = to_date_time.strip()

        def _norm(data: Any, extra: dict[str, Any]) -> tuple[list[Any], bool]:
            rows = data.get("Data", []) if isinstance(data, Mapping) else []
            return (
                [
                    SaxoTradeData(
                        r,
                        "",
                        extra.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                    for r in rows
                    if isinstance(r, Mapping)
                ],
                is_saxo_payload_success(data),
            )

        return self.request(
            "get_order_activities",
            params=params,
            operation_kind="read",
            normalize_func=_norm,
        )

    # ------------------------------------------------------------------
    # Standard `bt_api_base.feeds.feed.Feed` Compatibility Surface
    # ------------------------------------------------------------------
    def get_tick(self, symbol: Any, extra_data: Any = None, **kwargs: Any) -> RequestData:
        del extra_data
        return self.get_infoprice(
            str(symbol),
            amount=kwargs.get("amount"),
            account_key=kwargs.get("account_key"),
        )

    def get_depth(
        self,
        symbol: Any,
        count: int = 20,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        _require_int(count, "count", min_value=1)
        _at, _uic, canon = self.resolve_symbol(str(symbol))
        resp = self.get_infoprice(str(symbol), account_key=kwargs.get("account_key"))
        return RequestData(
            resp.get_input_data(),
            {
                "exchange_name": self.exchange_name,
                "symbol_name": canon,
                "asset_type": self.asset_type,
                "environment": self._environment,
                "request_type": "get_depth",
            },
            normalize_func=lambda d, e: (
                [
                    SaxoOrderBookData(
                        d,
                        canon,
                        e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                ],
                is_saxo_payload_success(d),
            ),
        )

    def get_kline(
        self,
        symbol: Any,
        period: str,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        return self.get_charts(
            str(symbol),
            period,
            count=count,
            mode=kwargs.get("mode"),
            time_iso=kwargs.get("time_iso"),
            extended_hours=bool(kwargs.get("extended_hours", False)),
            account_key=kwargs.get("account_key"),
        )

    def get_exchange_info(self, symbol: Any = None, **kwargs: Any) -> RequestData:
        if symbol is not None and str(symbol).strip():
            return self.get_instrument_details(str(symbol), account_key=kwargs.get("account_key"))
        return self.search_instruments(
            keywords=kwargs.get("keywords"),
            asset_types=kwargs.get("asset_types"),
            account_key=kwargs.get("account_key"),
        )

    def make_order(
        self,
        symbol: Any,
        volume: Any,
        price: Any = None,
        order_type: str = "limit",
        offset: str = "open",
        post_only: bool = False,
        client_order_id: str | None = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del offset
        if post_only:
            raise CapabilityNotSupportedError(
                "[SAXO] Saxo Bank OpenAPI does not support post_only maker orders"
            )
        side, clean_otype = _parse_make_order_side_and_type(
            order_type=order_type,
            price=price,
            extra_data=extra_data,
            kwargs=kwargs,
        )
        return self.place_order(
            str(symbol),
            side=side,
            amount=volume,
            order_type=clean_otype,
            price=price,
            stop_limit_price=kwargs.get("stop_limit_price"),
            trailing_stop_distance=kwargs.get("trailing_stop_distance"),
            trailing_stop_step=kwargs.get("trailing_stop_step"),
            duration_type=str(kwargs.get("duration_type") or "GoodTillCancel"),
            external_reference=client_order_id,
            account_key=kwargs.get("account_key"),
            manual_order=bool(kwargs.get("manual_order", False)),
            related_orders=kwargs.get("related_orders"),
        )

    def cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        return self.cancel_order_by_ids(
            str(order_id),
            account_key=kwargs.get("account_key"),
        )

    def cancel_all(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> Any:
        del symbol, extra_data, kwargs
        raise CapabilityNotSupportedError(
            "[SAXO] Saxo Bank OpenAPI provides no account-wide blind cancel_all endpoint; "
            "cancel verified open orders via BtApi.cancel_all_orders() or cancel_order_by_ids()"
        )

    def query_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        return self.get_order_detail(str(order_id), client_key=kwargs.get("client_key"))

    def get_open_orders(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        return self.get_open_orders_portfolio(
            account_key=kwargs.get("account_key"),
            client_key=kwargs.get("client_key"),
        )

    def get_deals(
        self,
        symbol: Any = None,
        count: int = 100,
        start_time: Any = None,
        end_time: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        _require_int(count, "count", min_value=1)
        return self.get_order_activities(
            account_key=kwargs.get("account_key"),
            client_key=kwargs.get("client_key"),
            order_id=kwargs.get("order_id"),
            from_date_time=str(start_time) if start_time is not None else None,
            to_date_time=str(end_time) if end_time is not None else None,
        )

    def get_balance(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> RequestData:
        del symbol, extra_data
        return self.get_balances(
            account_key=kwargs.get("account_key"),
            client_key=kwargs.get("client_key"),
        )

    def get_account(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> RequestData:
        del symbol, extra_data
        resp = self.get_balances(
            account_key=kwargs.get("account_key"),
            client_key=kwargs.get("client_key"),
        )
        return RequestData(
            resp.get_input_data(),
            {
                "exchange_name": self.exchange_name,
                "asset_type": self.asset_type,
                "environment": self._environment,
                "request_type": "get_account",
            },
            normalize_func=lambda d, e: (
                [
                    SaxoAccountData(
                        d,
                        asset_type=e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                ],
                is_saxo_payload_success(d),
            ),
        )

    def get_position(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        return self.get_positions(
            account_key=kwargs.get("account_key"),
            client_key=kwargs.get("client_key"),
        )

    # ------------------------------------------------------------------
    # Async Normalized `bt_api_base` Feed Surface (`AsyncHttpEngine`)
    # ------------------------------------------------------------------
    async def async_get_tick(
        self,
        symbol: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        saxo_at, uic, canon = self.resolve_symbol(str(symbol))
        params: dict[str, Any] = {
            "Uic": uic,
            "AssetType": saxo_at,
            "FieldGroups": DEFAULT_INFOPRICE_FIELD_GROUPS,
        }
        if kwargs.get("amount") is not None:
            params["Amount"] = format_saxo_number(to_decimal(kwargs["amount"], "1"))
        eff_ak = kwargs.get("account_key") or self.account_key
        if eff_ak:
            params["AccountKey"] = eff_ak
        return await self.async_request(
            "get_infoprice",
            params=params,
            extra_data={"symbol_name": canon},
            operation_kind="read",
            normalize_func=lambda d, e: (
                [
                    SaxoTickerData(
                        d,
                        canon,
                        e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                ],
                is_saxo_payload_success(d),
            ),
        )

    async def async_get_depth(
        self,
        symbol: Any,
        count: int = 20,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        _require_int(count, "count", min_value=1)
        saxo_at, uic, canon = self.resolve_symbol(str(symbol))
        params: dict[str, Any] = {
            "Uic": uic,
            "AssetType": saxo_at,
            "FieldGroups": DEFAULT_INFOPRICE_FIELD_GROUPS,
        }
        eff_ak = kwargs.get("account_key") or self.account_key
        if eff_ak:
            params["AccountKey"] = eff_ak
        return await self.async_request(
            "get_infoprice",
            params=params,
            extra_data={"symbol_name": canon, "request_type": "get_depth"},
            operation_kind="read",
            normalize_func=lambda d, e: (
                [
                    SaxoOrderBookData(
                        d,
                        canon,
                        e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                ],
                is_saxo_payload_success(d),
            ),
        )

    async def async_get_kline(
        self,
        symbol: Any,
        period: str,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        count_int = _require_int(count, "count", min_value=1)
        saxo_at, uic, canon = self.resolve_symbol(str(symbol))
        horizon = resolve_saxo_chart_horizon(period)
        params: dict[str, Any] = {
            "Uic": uic,
            "AssetType": saxo_at,
            "Horizon": horizon,
            "Count": min(count_int, 1200),
            "FieldGroups": DEFAULT_CHART_FIELD_GROUPS,
        }
        if kwargs.get("extended_hours"):
            params["ExtendedHoursEnabled"] = "true"
        time_iso = kwargs.get("time_iso")
        if time_iso is not None and str(time_iso).strip():
            eff_mode = str(kwargs.get("mode") or "UpTo").strip()
            if eff_mode not in {"UpTo", "From"}:
                raise ContractError(f"[SAXO] Chart Mode must be 'UpTo' or 'From', got {eff_mode!r}")
            params["Mode"] = eff_mode
            params["Time"] = str(time_iso).strip()
        eff_ak = kwargs.get("account_key") or self.account_key
        if eff_ak:
            params["AccountKey"] = eff_ak
        return await self.async_request(
            "get_charts",
            params=params,
            extra_data={"symbol_name": canon, "horizon": horizon},
            operation_kind="read",
            normalize_func=lambda d, e: (
                [
                    SaxoBarData(
                        sample,
                        canon,
                        e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                        horizon_minutes=horizon,
                    ).freeze()
                    for sample in extract_saxo_chart_samples(d)
                ],
                is_saxo_payload_success(d),
            ),
        )

    async def async_get_exchange_info(self, symbol: Any = None, **kwargs: Any) -> RequestData:
        if symbol is not None and str(symbol).strip():
            saxo_at, uic, canon = self.resolve_symbol(str(symbol))
            eff_ak = kwargs.get("account_key") or self.account_key
            params = {"AccountKey": eff_ak} if eff_ak else None
            resp = await self.async_request(
                "get_instrument_details",
                path_params={"Uic": uic, "AssetType": saxo_at},
                params=params,
                extra_data={"symbol_name": canon},
                operation_kind="read",
                normalize_func=lambda d, e: (
                    [
                        SaxoSymbolData(
                            d,
                            has_been_json_encoded=True,
                            asset_type=e.get("asset_type", self.asset_type),
                            target_uic=uic,
                        ).freeze()
                    ],
                    is_saxo_payload_success(d),
                ),
            )
            raw = resp.get_input_data()
            if isinstance(raw, Mapping) and raw.get("Symbol"):
                self.register_display_symbol(str(raw["Symbol"]), canon)
            return resp

        top_int = _require_int(kwargs.get("top", 50), "top", min_value=1)
        skip_int = _require_int(kwargs.get("skip", 0), "skip", min_value=0)
        s_params: dict[str, Any] = {
            "$top": top_int,
            "$skip": skip_int,
            "IncludeNonTradable": "true" if kwargs.get("include_non_tradable") else "false",
        }
        if kwargs.get("keywords") and str(kwargs["keywords"]).strip():
            s_params["Keywords"] = str(kwargs["keywords"]).strip()
        asset_types = kwargs.get("asset_types")
        if asset_types is not None:
            if isinstance(asset_types, str):
                s_params["AssetTypes"] = asset_types
            else:
                s_params["AssetTypes"] = ",".join(
                    normalize_saxo_asset_type(a) for a in asset_types
                )
        eff_ak = kwargs.get("account_key") or self.account_key
        if eff_ak:
            s_params["AccountKey"] = eff_ak
        return await self.async_request(
            "search_instruments",
            params=s_params,
            operation_kind="read",
        )

    async def async_get_balance(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        eff_ak = str(kwargs.get("account_key") or self.account_key).strip()
        eff_ck = str(kwargs.get("client_key") or self.client_key).strip()
        norm = lambda d, e: (  # noqa: E731
            [
                SaxoBalanceData(
                    d,
                    asset_type=e.get("asset_type", self.asset_type),
                    has_been_json_encoded=True,
                ).freeze()
            ],
            is_saxo_payload_success(d),
        )
        if eff_ak or eff_ck:
            params: dict[str, Any] = {}
            if eff_ak:
                params["AccountKey"] = eff_ak
            if eff_ck:
                params["ClientKey"] = eff_ck
            return await self.async_request(
                "get_balances",
                params=params,
                operation_kind="read",
                normalize_func=norm,
            )
        return await self.async_request(
            "get_balances_me",
            operation_kind="read",
            normalize_func=norm,
        )

    async def async_get_account(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        eff_ak = str(kwargs.get("account_key") or self.account_key).strip()
        eff_ck = str(kwargs.get("client_key") or self.client_key).strip()
        norm = lambda d, e: (  # noqa: E731
            [
                SaxoAccountData(
                    d,
                    asset_type=e.get("asset_type", self.asset_type),
                    has_been_json_encoded=True,
                ).freeze()
            ],
            is_saxo_payload_success(d),
        )
        if eff_ak or eff_ck:
            params: dict[str, Any] = {}
            if eff_ak:
                params["AccountKey"] = eff_ak
            if eff_ck:
                params["ClientKey"] = eff_ck
            return await self.async_request(
                "get_balances",
                params=params,
                extra_data={"request_type": "get_account"},
                operation_kind="read",
                normalize_func=norm,
            )
        return await self.async_request(
            "get_balances_me",
            extra_data={"request_type": "get_account"},
            operation_kind="read",
            normalize_func=norm,
        )

    async def async_get_position(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        eff_ak = str(kwargs.get("account_key") or self.account_key).strip()
        eff_ck = str(kwargs.get("client_key") or self.client_key).strip()
        params: dict[str, Any] = {"FieldGroups": DEFAULT_POSITION_FIELD_GROUPS}
        norm = lambda d, e: (  # noqa: E731
            [
                SaxoPositionData(
                    r,
                    "",
                    e.get("asset_type", self.asset_type),
                    has_been_json_encoded=True,
                ).freeze()
                for r in (d.get("Data", []) if isinstance(d, Mapping) else [])
                if isinstance(r, Mapping)
            ],
            is_saxo_payload_success(d),
        )
        if eff_ak or eff_ck:
            if eff_ak:
                params["AccountKey"] = eff_ak
            if eff_ck:
                params["ClientKey"] = eff_ck
            return await self.async_request(
                "get_positions",
                params=params,
                operation_kind="read",
                normalize_func=norm,
            )
        return await self.async_request(
            "get_positions_me",
            params=params,
            operation_kind="read",
            normalize_func=norm,
        )

    async def async_get_open_orders(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        eff_ak = str(kwargs.get("account_key") or self.account_key).strip()
        eff_ck = str(kwargs.get("client_key") or self.client_key).strip()
        norm = lambda d, e: (  # noqa: E731
            [
                SaxoOrderData(
                    r,
                    "",
                    e.get("asset_type", self.asset_type),
                    has_been_json_encoded=True,
                ).freeze()
                for r in (d.get("Data", []) if isinstance(d, Mapping) else [])
                if isinstance(r, Mapping)
            ],
            is_saxo_payload_success(d),
        )
        if eff_ak or eff_ck:
            params: dict[str, Any] = {
                "FieldGroups": "DisplayAndFormat,ExchangeInfo",
                "Status": str(kwargs.get("status") or "All"),
            }
            if eff_ak:
                params["AccountKey"] = eff_ak
            if eff_ck:
                params["ClientKey"] = eff_ck
            return await self.async_request(
                "get_open_orders",
                params=params,
                operation_kind="read",
                normalize_func=norm,
            )
        return await self.async_request(
            "get_open_orders_me",
            operation_kind="read",
            normalize_func=norm,
        )

    async def async_query_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        clean_oid = str(order_id or "").strip()
        if not clean_oid:
            raise ContractError("[SAXO] order_id must not be empty")
        eff_ck = str(kwargs.get("client_key") or self.client_key).strip()
        if not eff_ck:
            _ak, eff_ck = await self._async_ensure_account_and_client_keys()
        if not eff_ck:
            raise ContractError(
                "[SAXO] GET /port/v1/orders/{ClientKey}/{OrderId} requires ClientKey"
            )
        return await self.async_request(
            "get_order_by_id",
            path_params={"ClientKey": eff_ck, "OrderId": clean_oid},
            params={"FieldGroups": "DisplayAndFormat,ExchangeInfo"},
            operation_kind="read",
            normalize_func=lambda d, e: (
                [
                    SaxoOrderData(
                        d,
                        "",
                        e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                        target_order_id=clean_oid,
                    ).freeze()
                ],
                is_saxo_payload_success(d),
            ),
        )

    async def async_get_deals(
        self,
        symbol: Any = None,
        count: int = 100,
        start_time: Any = None,
        end_time: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        _require_int(count, "count", min_value=1)
        params: dict[str, Any] = {"Status": str(kwargs.get("status") or "Fill,FinalFill")}
        eff_ak = str(kwargs.get("account_key") or self.account_key).strip()
        eff_ck = str(kwargs.get("client_key") or self.client_key).strip()
        if eff_ak:
            params["AccountKey"] = eff_ak
        if eff_ck:
            params["ClientKey"] = eff_ck
        if kwargs.get("order_id") and str(kwargs["order_id"]).strip():
            params["OrderId"] = str(kwargs["order_id"]).strip()
        if start_time is not None:
            params["FromDateTime"] = str(start_time).strip()
        if end_time is not None:
            params["ToDateTime"] = str(end_time).strip()
        return await self.async_request(
            "get_order_activities",
            params=params,
            operation_kind="read",
            normalize_func=lambda d, e: (
                [
                    SaxoTradeData(
                        r,
                        "",
                        e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                    for r in (d.get("Data", []) if isinstance(d, Mapping) else [])
                    if isinstance(r, Mapping)
                ],
                is_saxo_payload_success(d),
            ),
        )

    async def async_make_order(
        self,
        symbol: Any,
        volume: Any,
        price: Any = None,
        order_type: str = "limit",
        offset: str = "open",
        post_only: bool = False,
        client_order_id: str | None = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del offset
        if post_only:
            raise CapabilityNotSupportedError(
                "[SAXO] Saxo Bank OpenAPI does not support post_only maker orders"
            )
        side, clean_otype = _parse_make_order_side_and_type(
            order_type=order_type,
            price=price,
            extra_data=extra_data,
            kwargs=kwargs,
        )
        eff_ak = str(kwargs.get("account_key") or self.account_key).strip()
        if not eff_ak:
            eff_ak, _ck = await self._async_ensure_account_and_client_keys()
        body, ext_ref, canon = self._build_place_order_wire_body(
            str(symbol),
            side=side,
            amount=volume,
            order_type=clean_otype,
            price=price,
            stop_limit_price=kwargs.get("stop_limit_price"),
            trailing_stop_distance=kwargs.get("trailing_stop_distance"),
            trailing_stop_step=kwargs.get("trailing_stop_step"),
            duration_type=str(kwargs.get("duration_type") or "GoodTillCancel"),
            external_reference=client_order_id,
            account_key=eff_ak or None,
            manual_order=bool(kwargs.get("manual_order", False)),
            related_orders=kwargs.get("related_orders"),
        )
        return await self.async_request(
            "place_order",
            body=body,
            extra_data={"symbol_name": canon},
            operation_kind="write",
            client_order_id=ext_ref or None,
            normalize_func=lambda d, e: (
                [
                    SaxoOrderData(
                        d,
                        canon,
                        e.get("asset_type", self.asset_type),
                        has_been_json_encoded=True,
                    ).freeze()
                ],
                is_saxo_payload_success(d),
            ),
        )

    async def async_cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        joined = ",".join(part.strip() for part in str(order_id or "").split(",") if part.strip())
        if not joined:
            raise ContractError("[SAXO] async_cancel_order requires non-empty order_id")
        eff_ak = str(kwargs.get("account_key") or self.account_key).strip()
        if not eff_ak:
            eff_ak, _ck = await self._async_ensure_account_and_client_keys()
        if not eff_ak:
            raise ContractError("[SAXO] DELETE /trade/v2/orders/{OrderIds} requires AccountKey")
        return await self.async_request(
            "cancel_order",
            path_params={"OrderIds": joined},
            params={"AccountKey": eff_ak},
            operation_kind="write",
            client_order_id=joined,
        )

    async def async_cancel_all(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> Any:
        del symbol, extra_data, kwargs
        raise CapabilityNotSupportedError(
            "[SAXO] Saxo Bank OpenAPI provides no account-wide blind cancel_all endpoint; "
            "cancel verified open orders via BtApi.cancel_all_orders() or cancel_order_by_ids()"
        )
