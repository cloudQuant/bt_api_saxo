"""Official Saxo Bank OpenAPI REST & Streaming endpoint catalog (`ExchangeData`).

Grounded in official Saxo Bank OpenAPI Reference Documentation:
- Root Services: `/root/v1/sessions/capabilities`, `/root/v1/subscriptions/{ContextId}`
- Reference Data: `/ref/v1/instruments`, `/ref/v1/instruments/details`,
  `/ref/v1/instruments/details/{Uic}/{AssetType}`
- Market Data & Charts: `/trade/v1/infoprices`, `/trade/v1/infoprices/list`,
  `/trade/v1/infoprices/subscriptions`, `/trade/v1/prices/subscriptions`, `/chart/v3/charts`
- Trading (v2): `POST /trade/v2/orders`, `PATCH /trade/v2/orders`,
  `DELETE /trade/v2/orders/{OrderIds}`, `POST /trade/v2/orders/precheck`
- Portfolio & Audit: `/port/v1/users/me`, `/port/v1/clients/me`, `/port/v1/accounts/me`,
  `/port/v1/balances`, `/port/v1/balances/me`, `/port/v1/positions`, `/port/v1/positions/me`,
  `/port/v1/netpositions`, `/port/v1/netpositions/me`, `/port/v1/closedpositions`,
  `/port/v1/orders`, `/port/v1/orders/me`, `/port/v1/orders/{ClientKey}/{OrderId}`,
  `/cs/v1/audit/orderactivities`
"""

from __future__ import annotations

import re
import urllib.parse
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.exchanges.exchange_data import ExchangeData
from bt_api_base.contracts.errors import ContractError

from bt_api_saxo.environment import (
    SaxoEnvironment,
    parse_saxo_environment,
    resolve_endpoint_profile,
)

SAXO_REST_PATHS: dict[str, tuple[str, str]] = {
    # Session & Root Services
    "get_session_capabilities": ("GET", "/root/v1/sessions/capabilities"),
    "set_session_capabilities": ("PATCH", "/root/v1/sessions/capabilities"),
    "delete_context_subscriptions": ("DELETE", "/root/v1/subscriptions/{ContextId}"),
    # Reference Data
    "search_instruments": ("GET", "/ref/v1/instruments"),
    "get_instrument_details": ("GET", "/ref/v1/instruments/details/{Uic}/{AssetType}"),
    "list_instrument_details": ("GET", "/ref/v1/instruments/details"),
    # Market Data & Charts
    "get_infoprice": ("GET", "/trade/v1/infoprices"),
    "get_infoprices_list": ("GET", "/trade/v1/infoprices/list"),
    "create_infoprice_subscription": ("POST", "/trade/v1/infoprices/subscriptions"),
    "delete_infoprice_subscription": (
        "DELETE",
        "/trade/v1/infoprices/subscriptions/{ContextId}/{ReferenceId}",
    ),
    "create_price_subscription": ("POST", "/trade/v1/prices/subscriptions"),
    "delete_price_subscription": (
        "DELETE",
        "/trade/v1/prices/subscriptions/{ContextId}/{ReferenceId}",
    ),
    "get_charts": ("GET", "/chart/v3/charts"),
    # Trading (v2)
    "precheck_order": ("POST", "/trade/v2/orders/precheck"),
    "place_order": ("POST", "/trade/v2/orders"),
    "modify_order": ("PATCH", "/trade/v2/orders"),
    "cancel_order": ("DELETE", "/trade/v2/orders/{OrderIds}"),
    # Portfolio & Audit
    "get_user_me": ("GET", "/port/v1/users/me"),
    "get_client_me": ("GET", "/port/v1/clients/me"),
    "get_accounts_me": ("GET", "/port/v1/accounts/me"),
    "get_balances": ("GET", "/port/v1/balances"),
    "get_balances_me": ("GET", "/port/v1/balances/me"),
    "create_balance_subscription": ("POST", "/port/v1/balances/subscriptions"),
    "get_positions": ("GET", "/port/v1/positions"),
    "get_positions_me": ("GET", "/port/v1/positions/me"),
    "create_position_subscription": ("POST", "/port/v1/positions/subscriptions"),
    "get_netpositions": ("GET", "/port/v1/netpositions"),
    "get_netpositions_me": ("GET", "/port/v1/netpositions/me"),
    "get_closed_positions": ("GET", "/port/v1/closedpositions"),
    "get_open_orders": ("GET", "/port/v1/orders"),
    "get_open_orders_me": ("GET", "/port/v1/orders/me"),
    "get_order_by_id": ("GET", "/port/v1/orders/{ClientKey}/{OrderId}"),
    "create_order_subscription": ("POST", "/port/v1/orders/subscriptions"),
    "get_order_activities": ("GET", "/cs/v1/audit/orderactivities"),
}

SAXO_KLINE_HORIZONS: dict[str, int] = {
    "1m": 1,
    "2m": 2,
    "3m": 3,
    "5m": 5,
    "10m": 10,
    "15m": 15,
    "30m": 30,
    "1h": 60,
    "2h": 120,
    "3h": 180,
    "4h": 240,
    "6h": 360,
    "8h": 480,
    "1d": 1440,
    "1w": 10080,
    "1M": 43200,
}

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")

__all__ = [
    "SAXO_KLINE_HORIZONS",
    "SAXO_REST_PATHS",
    "SaxoExchangeData",
    "SaxoExchangeDataFx",
    "SaxoExchangeDataStock",
    "encode_saxo_path_param",
    "format_saxo_rest_path",
    "validate_saxo_relative_path",
]


def _reject_control_chars(value: str, *, label: str) -> None:
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ContractError(f"[SAXO] {label} contains illegal control characters")


def encode_saxo_path_param(name: str, value: object) -> str:
    """Validate and percent-encode a Saxo OpenAPI path parameter against traversal/injection."""
    if value is None or isinstance(value, bool):
        raise ContractError(f"[SAXO] Path parameter {name!r} must be a non-empty string or int")
    raw_unstripped = str(value)
    _reject_control_chars(raw_unstripped, label=f"path_param[{name}]")
    raw = raw_unstripped.strip()
    if not raw:
        raise ContractError(f"[SAXO] Path parameter {name!r} must not be empty")
    if any(ch in raw for ch in ("\\", "?", "#")):
        raise ContractError(f"[SAXO] Illegal URI metacharacters in {name!r}: {raw!r}")

    if name == "OrderIds":
        parts = [part.strip() for part in raw.split(",") if part.strip()]
        if not parts:
            raise ContractError("[SAXO] OrderIds must contain at least one OrderId")
        for part in parts:
            if part in {".", ".."} or not _SAFE_ID_RE.fullmatch(part):
                raise ContractError(f"[SAXO] Invalid OrderId {part!r} inside OrderIds")
        return ",".join(urllib.parse.quote(part, safe="") for part in parts)

    if any(ch.isspace() for ch in raw) or raw in {".", ".."}:
        raise ContractError(f"[SAXO] Unsafe path segment for {name!r}: {raw!r}")

    if name == "ClientKey":
        # Saxo ClientKey is Base64-like and may legitimately include '/', '+', '='
        if ".." in raw:
            raise ContractError(f"[SAXO] Unsafe traversal sequence in ClientKey: {raw!r}")
        return urllib.parse.quote(raw, safe="")

    if "/" in raw or "%" in raw or ".." in raw or not _SAFE_ID_RE.fullmatch(raw):
        raise ContractError(f"[SAXO] Invalid path parameter {name!r}: {raw!r}")
    return urllib.parse.quote(raw, safe="")


def validate_saxo_relative_path(raw_path: str) -> str:
    """Validate a relative Saxo OpenAPI path against SSRF scheme/host overrides & traversal."""
    raw_unstripped = str(raw_path or "")
    _reject_control_chars(raw_unstripped, label="request_path")
    cleaned = raw_unstripped.strip()
    if not cleaned:
        raise ContractError("[SAXO] Request path must not be empty")
    if "://" in cleaned or cleaned.startswith("//"):
        raise ContractError(f"[SAXO] Absolute or protocol-relative path forbidden: {raw_path!r}")
    if any(ch in cleaned for ch in ("\\", "?", "#")) or any(ch.isspace() for ch in cleaned):
        raise ContractError(
            f"[SAXO] Path must not contain query/fragment/backslash/whitespace: {raw_path!r}"
        )
    normalized = cleaned if cleaned.startswith("/") else f"/{cleaned}"
    if "//" in normalized:
        raise ContractError(f"[SAXO] Empty double-slash segment forbidden in path: {raw_path!r}")
    segments = normalized.split("/")[1:]
    if any(seg in {".", ".."} for seg in segments):
        raise ContractError(f"[SAXO] Directory traversal forbidden in path: {raw_path!r}")
    return normalized


def format_saxo_rest_path(
    template: str,
    path_params: Mapping[str, Any] | None = None,
) -> str:
    """Format a Saxo OpenAPI path template using strictly encoded path parameters."""
    if not path_params:
        if "{" in template or "}" in template:
            raise ContractError(f"[SAXO] Missing path_params for template {template!r}")
        return validate_saxo_relative_path(template)
    encoded = {str(k): encode_saxo_path_param(str(k), v) for k, v in path_params.items()}
    formatted = template.format(**encoded)
    return validate_saxo_relative_path(formatted)


class SaxoExchangeData(ExchangeData):
    """Official Saxo Bank OpenAPI endpoint metadata bound to `simulation` or `live`."""

    def __init__(
        self,
        asset_type: str = "STK",
        *,
        environment: SaxoEnvironment | str | None = None,
        paper: bool | None = None,
    ) -> None:
        super().__init__()
        resolved_env = parse_saxo_environment(
            str(environment) if environment is not None else None,
            paper=paper,
        )
        profile = resolve_endpoint_profile(resolved_env)
        self.environment: SaxoEnvironment = resolved_env
        self.exchange_name = "SAXO"
        self.asset_type = asset_type
        self.rest_url = profile.rest_base_url
        self.auth_url = profile.auth_base_url
        self.authorize_url = profile.authorize_url
        self.token_url = profile.token_url
        self.wss_url = profile.streaming_ws_url
        self.wss_authorize_url = profile.streaming_auth_url
        self.acct_wss_url = profile.streaming_ws_url
        self.rest_paths: dict[str, str] = {k: v[1] for k, v in SAXO_REST_PATHS.items()}
        self.rest_methods: dict[str, str] = {k: v[0] for k, v in SAXO_REST_PATHS.items()}
        self.kline_horizons: dict[str, int] = dict(SAXO_KLINE_HORIZONS)
        self.kline_periods: dict[str, str] = {
            k: str(v) for k, v in SAXO_KLINE_HORIZONS.items()
        }
        self.reverse_kline_periods: dict[str, str] = {
            str(v): k for k, v in SAXO_KLINE_HORIZONS.items()
        }
        self.legal_currency = ["USD", "EUR", "GBP", "JPY", "DKK", "CHF", "AUD", "CAD", "SGD", "HKD"]

    def get_rest_path(self, key: str) -> str:
        path = self.rest_paths.get(key)
        if not path:
            self.raise_path_error(self.exchange_name, key)
        return str(path)

    def get_rest_method(self, key: str) -> str:
        if key not in self.rest_methods:
            self.raise_path_error(self.exchange_name, key)
        return self.rest_methods[key]

    def get_rest_url(self, key: str, **params: object) -> tuple[str, str]:
        method = self.get_rest_method(key)
        path = format_saxo_rest_path(self.get_rest_path(key), params if params else None)
        return method, f"{self.rest_url}{path}"


class SaxoExchangeDataStock(SaxoExchangeData):
    """Saxo OpenAPI Stock/ETF/CFD exchange configuration (`SAXO___STK`)."""

    def __init__(
        self,
        *,
        environment: SaxoEnvironment | str | None = None,
        paper: bool | None = None,
    ) -> None:
        super().__init__(asset_type="STK", environment=environment, paper=paper)


class SaxoExchangeDataFx(SaxoExchangeData):
    """Saxo OpenAPI FX Spot/Forwards/Swap/Options exchange configuration (`SAXO___FX`)."""

    def __init__(
        self,
        *,
        environment: SaxoEnvironment | str | None = None,
        paper: bool | None = None,
    ) -> None:
        super().__init__(asset_type="FX", environment=environment, paper=paper)
