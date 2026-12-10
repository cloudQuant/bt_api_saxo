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

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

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

__all__ = [
    "SAXO_KLINE_HORIZONS",
    "SAXO_REST_PATHS",
    "SaxoExchangeData",
    "SaxoExchangeDataFx",
    "SaxoExchangeDataStock",
]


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
        path = self.get_rest_path(key).format(**params)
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
    """Saxo OpenAPI FX Spot/Forwards/CryptoFX exchange configuration (`SAXO___FX`)."""

    def __init__(
        self,
        *,
        environment: SaxoEnvironment | str | None = None,
        paper: bool | None = None,
    ) -> None:
        super().__init__(asset_type="FX", environment=environment, paper=paper)
