"""Strict Simulation vs Live environment separation for Saxo Bank OpenAPI.

Grounded 1-to-1 in official Saxo Bank OpenAPI documentation:
- Environments: `https://www.developer.saxo/openapi/learn/environments`
- Streaming migration (Feb 2025 / Dec 6, 2025 deprecation):
  `https://www.developer.saxo/openapi/releasenotes/completed-planned-changes`
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from urllib.parse import urlparse

from bt_api_base.contracts.errors import ContractError

SaxoEnvironment = Literal["simulation", "live"]

_SAXO_API_DOMAIN = "saxobank.com"
_SAXO_OAUTH_DOMAIN = ".".join(("logonvalidation", "net"))

SIM_REST_BASE_URL = f"https://gateway.{_SAXO_API_DOMAIN}/sim/openapi"
SIM_AUTH_BASE_URL = f"https://sim.{_SAXO_OAUTH_DOMAIN}"
SIM_AUTHORIZE_URL = f"{SIM_AUTH_BASE_URL}/authorize"
SIM_TOKEN_URL = f"{SIM_AUTH_BASE_URL}/token"
SIM_STREAMING_WS_URL = f"wss://sim-streaming.{_SAXO_API_DOMAIN}/sim/oapi/streaming/ws/connect"
SIM_STREAMING_AUTH_URL = f"https://sim-streaming.{_SAXO_API_DOMAIN}/sim/oapi/streaming/ws/authorize"

LIVE_REST_BASE_URL = f"https://gateway.{_SAXO_API_DOMAIN}/openapi"
LIVE_AUTH_BASE_URL = f"https://live.{_SAXO_OAUTH_DOMAIN}"
LIVE_AUTHORIZE_URL = f"{LIVE_AUTH_BASE_URL}/authorize"
LIVE_TOKEN_URL = f"{LIVE_AUTH_BASE_URL}/token"
LIVE_STREAMING_WS_URL = f"wss://live-streaming.{_SAXO_API_DOMAIN}/oapi/streaming/ws/connect"
LIVE_STREAMING_AUTH_URL = f"https://live-streaming.{_SAXO_API_DOMAIN}/oapi/streaming/ws/authorize"

DEPRECATED_STREAMING_HOST = f"streaming.{_SAXO_API_DOMAIN}"

_LOCAL_MOCK_HOSTS: frozenset[str] = frozenset(
    {
        "localhost",
        "127.0.0.1",
        "mock.saxo.local",
        "test.saxo.local",
    }
)

_SIM_ONLY_HOSTS: frozenset[str] = frozenset(
    {
        f"sim.{_SAXO_OAUTH_DOMAIN}",
        f"sim-streaming.{_SAXO_API_DOMAIN}",
    }
)

_LIVE_ONLY_HOSTS: frozenset[str] = frozenset(
    {
        f"live.{_SAXO_OAUTH_DOMAIN}",
        f"live-streaming.{_SAXO_API_DOMAIN}",
    }
)

_SIM_TOKENS: frozenset[str] = frozenset(
    {
        "sim",
        "simulation",
        "sandbox",
        "demo",
        "paper",
        "test",
        "testnet",
    }
)

_LIVE_TOKENS: frozenset[str] = frozenset(
    {
        "live",
        "prod",
        "production",
    }
)

__all__ = [
    "DEPRECATED_STREAMING_HOST",
    "LIVE_AUTHORIZE_URL",
    "LIVE_AUTH_BASE_URL",
    "LIVE_REST_BASE_URL",
    "LIVE_STREAMING_AUTH_URL",
    "LIVE_STREAMING_WS_URL",
    "LIVE_TOKEN_URL",
    "SIM_AUTHORIZE_URL",
    "SIM_AUTH_BASE_URL",
    "SIM_REST_BASE_URL",
    "SIM_STREAMING_AUTH_URL",
    "SIM_STREAMING_WS_URL",
    "SIM_TOKEN_URL",
    "SaxoEndpointProfile",
    "SaxoEnvironment",
    "parse_saxo_environment",
    "resolve_endpoint_profile",
    "validate_environment_url",
]


@dataclass(frozen=True, slots=True)
class SaxoEndpointProfile:
    """Complete verified endpoint bundle for a Saxo Bank OpenAPI environment."""

    environment: SaxoEnvironment
    rest_base_url: str
    auth_base_url: str
    authorize_url: str
    token_url: str
    streaming_ws_url: str
    streaming_auth_url: str

    @property
    def is_live(self) -> bool:
        return self.environment == "live"

    @property
    def is_simulation(self) -> bool:
        return self.environment == "simulation"


def parse_saxo_environment(
    raw_environment: str | None = None,
    *,
    paper: bool | None = None,
) -> SaxoEnvironment:
    """Normalize environment string / `paper` flag fail-closed into `'simulation'` or `'live'`."""
    if raw_environment is not None and str(raw_environment).strip():
        token = str(raw_environment).strip().lower()
        if token in _SIM_TOKENS:
            resolved: SaxoEnvironment = "simulation"
        elif token in _LIVE_TOKENS:
            resolved = "live"
        else:
            raise ContractError(
                f"[SAXO] Unsupported environment {raw_environment!r}; "
                "expected 'simulation' ('sim'/'paper'/'sandbox') or 'live' ('production')"
            )
        if paper is True and resolved == "live":
            raise ContractError(
                "[SAXO] Conflicting environment config: paper=True with environment='live'"
            )
        if paper is False and resolved == "simulation":
            raise ContractError(
                "[SAXO] Conflicting environment config: paper=False with environment='simulation'"
            )
        return resolved

    if paper is False:
        return "live"
    return "simulation"


def validate_environment_url(
    environment: SaxoEnvironment,
    url: str,
    *,
    label: str = "rest_base_url",
) -> str:
    """Validate URL scheme, host, and path isolation between Saxo `simulation` and `live`."""
    cleaned = str(url or "").strip().rstrip("/")
    if not cleaned:
        raise ContractError(f"[SAXO] {label} must not be empty")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned):
        raise ContractError(f"[SAXO] {label} contains illegal control characters")

    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    path = parsed.path or ""

    if scheme not in {"https", "wss", "http", "ws"} or not host:
        raise ContractError(f"[SAXO] Invalid {label} URL: {url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ContractError(f"[SAXO] Embedded credentials forbidden in {label} URL")
    if parsed.query or parsed.fragment:
        raise ContractError(f"[SAXO] Query or fragment forbidden in base {label} URL: {url!r}")

    if host == DEPRECATED_STREAMING_HOST:
        raise ContractError(
            f"[SAXO] Legacy WebSocket host {DEPRECATED_STREAMING_HOST!r} was deprecated after "
            "2025-12-06; use sim-streaming.saxobank.com or live-streaming.saxobank.com"
        )

    if scheme in {"http", "ws"} and host not in _LOCAL_MOCK_HOSTS:
        raise ContractError(f"[SAXO] Non-TLS {label} {url!r} is forbidden outside local test hosts")

    gateway_host = f"gateway.{_SAXO_API_DOMAIN}"
    if environment == "live":
        if host in _LOCAL_MOCK_HOSTS:
            raise ContractError(
                f"[SAXO] Environment 'live' is forbidden from targeting local mock host {host!r}"
            )
        if host in _SIM_ONLY_HOSTS:
            raise ContractError(
                f"[SAXO] Environment 'live' is forbidden from targeting simulation host {host!r}"
            )
        allowed_live_hosts = _LIVE_ONLY_HOSTS | frozenset({gateway_host})
        if host not in allowed_live_hosts:
            raise ContractError(f"[SAXO] Untrusted host {host!r} for environment='live'")
        if host == gateway_host:
            if path.startswith("/sim/") or path == "/sim":
                raise ContractError(
                    f"[SAXO] Environment 'live' cannot use simulation path {path!r}"
                )
            if not path.startswith("/openapi"):
                raise ContractError(
                    f"[SAXO] Live {gateway_host} URL must start with '/openapi', got {path!r}"
                )
    else:
        if host in _LIVE_ONLY_HOSTS:
            raise ContractError(
                f"[SAXO] Environment 'simulation' is forbidden from targeting live host {host!r}"
            )
        if host == gateway_host and not path.startswith("/sim/openapi"):
            raise ContractError(
                f"[SAXO] Environment 'simulation' on {gateway_host} requires "
                f"'/sim/openapi' path prefix, got {path!r}"
            )
        allowed_sim_hosts = _LOCAL_MOCK_HOSTS | _SIM_ONLY_HOSTS | frozenset({gateway_host})
        if host not in allowed_sim_hosts:
            raise ContractError(f"[SAXO] Untrusted host {host!r} for environment='simulation'")

    return cleaned


def _derive_ws_authorize_url(streaming_ws_url: str) -> str:
    """Convert `wss://.../streaming/ws/connect` into `https://.../streaming/ws/authorize`."""
    parsed = urlparse(streaming_ws_url)
    http_scheme = "http" if parsed.scheme.lower() == "ws" else "https"
    netloc = parsed.netloc
    path = parsed.path.rstrip("/")
    auth_path = f"{path[:-8]}/authorize" if path.endswith("/connect") else f"{path}/authorize"
    return f"{http_scheme}://{netloc}{auth_path}"


def resolve_endpoint_profile(
    environment: SaxoEnvironment = "simulation",
    *,
    custom_rest_url: str | None = None,
    custom_auth_url: str | None = None,
    custom_ws_url: str | None = None,
) -> SaxoEndpointProfile:
    """Resolve and validate the complete Saxo OpenAPI endpoint bundle for `environment`."""
    if environment == "live":
        rest_url = LIVE_REST_BASE_URL
        auth_base = LIVE_AUTH_BASE_URL
        ws_url = LIVE_STREAMING_WS_URL
        ws_auth_url = LIVE_STREAMING_AUTH_URL
    else:
        rest_url = SIM_REST_BASE_URL
        auth_base = SIM_AUTH_BASE_URL
        ws_url = SIM_STREAMING_WS_URL
        ws_auth_url = SIM_STREAMING_AUTH_URL

    if custom_rest_url is not None and custom_rest_url.strip():
        rest_url = validate_environment_url(environment, custom_rest_url, label="custom_rest_url")
    else:
        rest_url = validate_environment_url(environment, rest_url, label="rest_base_url")

    if custom_auth_url is not None and custom_auth_url.strip():
        auth_base = validate_environment_url(environment, custom_auth_url, label="custom_auth_url")
    else:
        auth_base = validate_environment_url(environment, auth_base, label="auth_base_url")

    if custom_ws_url is not None and custom_ws_url.strip():
        ws_url = validate_environment_url(environment, custom_ws_url, label="custom_ws_url")
        ws_auth_url = validate_environment_url(
            environment,
            _derive_ws_authorize_url(ws_url),
            label="streaming_auth_url",
        )
    else:
        ws_url = validate_environment_url(environment, ws_url, label="streaming_ws_url")
        ws_auth_url = validate_environment_url(environment, ws_auth_url, label="streaming_auth_url")

    return SaxoEndpointProfile(
        environment=environment,
        rest_base_url=rest_url,
        auth_base_url=auth_base,
        authorize_url=f"{auth_base}/authorize",
        token_url=f"{auth_base}/token",
        streaming_ws_url=ws_url,
        streaming_auth_url=ws_auth_url,
    )
