"""Single `VenuePluginManifest` entry point for `bt_api_saxo` under `bt_api.providers`.

Grounded 1-to-1 in official Saxo Bank OpenAPI documentation (`https://www.developer.saxo/openapi/`):
- Declared routes:
  - `SAXO___STK`: Equities, ETFs, Stock CFDs, Index CFDs, Stock Options (`AssetType:Uic`)
  - `SAXO___FX`: FX Spot, FX Forwards, FX Swaps, FX Options (`FxSpot:Uic`, `FxForwards:Uic`)
- Declared capabilities (backed by verified official Saxo OpenAPI REST & binary WS endpoints):
  - `market_stream`: Official binary WebSocket streaming (`/sim/oapi/streaming/ws/connect` &
    `/oapi/streaming/ws/connect` + `/trade/v1/infoprices/subscriptions` & `/prices/subscriptions`)
  - `kline_history`: `GET /chart/v3/charts` (official Horizons `1..518400` minutes, max 1200 bars)
  - `account_snapshot`: `GET /port/v1/balances` & `GET /port/v1/balances/me`
  - `positions_snapshot`: `GET /port/v1/positions`, `/positions/me` & `/port/v1/netpositions`
  - `orders_snapshot`: `GET /port/v1/orders`, `/orders/me` & `/port/v1/orders/{ClientKey}/{OrderId}`
  - `place_order`: `POST /trade/v2/orders` (standalone, conditional `Stop`/`StopLimit`/
    `TrailingStop`, attached related bracket orders, and OCO orders)
  - `cancel_order`: `DELETE /trade/v2/orders/{OrderIds}?AccountKey={AccountKey}`
  - `amend_order`: `PATCH /trade/v2/orders` (`amend_semantics="amend_atomic"`)
- Intentionally EXCLUDED from `capabilities` (zero fake capability claims):
  - `cancel_all`: EXCLUDED. Saxo OpenAPI has no blind account-wide `DELETE /trade/v2/orders`
    endpoint without explicit `OrderIds`, and comma-separated `OrderIds` halts mid-batch on the
    first locked/errored order (`learn/order-placement`). `BtApi.cancel_all_orders` safely queries
    verified open orders and cancels each individually through the 5-step write coordinator.
"""

from __future__ import annotations

from bt_api_base.contracts.plugins import (
    MANIFEST_SCHEMA_VERSION,
    RouteDescriptor,
    VenuePluginManifest,
)
from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
    SymbolCodecPort,
)

__all__ = ["build_manifest"]

_SAXO_ROUTE_CAPABILITIES: frozenset[str] = frozenset(
    {
        "market_stream",
        "kline_history",
        "account_snapshot",
        "positions_snapshot",
        "orders_snapshot",
        "place_order",
        "cancel_order",
        "amend_order",
    }
)


def build_manifest() -> VenuePluginManifest:
    """Return the L1 `VenuePluginManifest` for Saxo Bank OpenAPI (`SAXO___STK` & `SAXO___FX`)."""
    stk_route = RouteDescriptor(
        route_key="SAXO___STK",
        market_type="STK",
        feed_ref="bt_api_saxo.feeds.stock:SaxoRequestDataStock",
        exchange_data_ref="bt_api_saxo.exchange_data:SaxoExchangeDataStock",
        market_stream_ref="bt_api_saxo.typed_ports:create_saxo_market_stream_port",
        history_provider_ref=None,
        symbol_codec_ref="bt_api_saxo.typed_ports:create_saxo_symbol_codec",
        normalization_spec_ref="bt_api_saxo.normalization:build_saxo_normalization_spec",
        quantity_unit_validator_ref="bt_api_saxo.normalization:validate_saxo_quantity_unit",
        instrument_rules_mapper_ref="bt_api_saxo.instrument_rules:project_saxo_instrument_rules",
        direct_write_provider_ref=(
            "bt_api_saxo.direct_write_provider:create_saxo_direct_write_provider"
        ),
        route_driver_ref="bt_api_saxo.live_route_driver:create_saxo_live_route_driver",
        execution_ids_trading_day_scoped=False,
        amend_semantics="amend_atomic",
        capabilities=_SAXO_ROUTE_CAPABILITIES,
        typed_ports={
            SymbolCodecPort: "bt_api_saxo.typed_ports:create_saxo_symbol_codec",
            MarketStreamPort: "bt_api_saxo.typed_ports:create_saxo_market_stream_port",
            AccountSessionPort: "bt_api_saxo.typed_ports:create_saxo_account_session_port",
            MarketSessionProviderPort: "bt_api_saxo.typed_ports:create_saxo_market_session_port",
            ExecutionIdentityAssurancePort: (
                "bt_api_saxo.typed_ports:create_saxo_identity_assurance_port"
            ),
            OrderPositionEvidencePort: (
                "bt_api_saxo.typed_ports:create_saxo_order_position_evidence_port"
            ),
        },
    )

    fx_route = RouteDescriptor(
        route_key="SAXO___FX",
        market_type="FX",
        feed_ref="bt_api_saxo.feeds.fx:SaxoRequestDataFx",
        exchange_data_ref="bt_api_saxo.exchange_data:SaxoExchangeDataFx",
        market_stream_ref="bt_api_saxo.typed_ports:create_saxo_fx_market_stream_port",
        history_provider_ref=None,
        symbol_codec_ref="bt_api_saxo.typed_ports:create_saxo_fx_symbol_codec",
        normalization_spec_ref="bt_api_saxo.normalization:build_saxo_normalization_spec",
        quantity_unit_validator_ref="bt_api_saxo.normalization:validate_saxo_quantity_unit",
        instrument_rules_mapper_ref="bt_api_saxo.instrument_rules:project_saxo_instrument_rules",
        direct_write_provider_ref=(
            "bt_api_saxo.direct_write_provider:create_saxo_fx_direct_write_provider"
        ),
        route_driver_ref="bt_api_saxo.live_route_driver:create_saxo_live_route_driver",
        execution_ids_trading_day_scoped=False,
        amend_semantics="amend_atomic",
        capabilities=_SAXO_ROUTE_CAPABILITIES,
        typed_ports={
            SymbolCodecPort: "bt_api_saxo.typed_ports:create_saxo_fx_symbol_codec",
            MarketStreamPort: "bt_api_saxo.typed_ports:create_saxo_fx_market_stream_port",
            AccountSessionPort: "bt_api_saxo.typed_ports:create_saxo_account_session_port",
            MarketSessionProviderPort: "bt_api_saxo.typed_ports:create_saxo_market_session_port",
            ExecutionIdentityAssurancePort: (
                "bt_api_saxo.typed_ports:create_saxo_identity_assurance_port"
            ),
            OrderPositionEvidencePort: (
                "bt_api_saxo.typed_ports:create_saxo_order_position_evidence_port"
            ),
        },
    )

    return VenuePluginManifest(
        venue="SAXO",
        schema_version=MANIFEST_SCHEMA_VERSION,
        supported_base_range=">=1.0.0,<2.0.0",
        credential_slots=(
            "access_token",
            "refresh_token",
            "app_key",
            "app_secret",
            "account_key",
            "client_key",
            "code_verifier",
            "redirect_uri",
        ),
        error_translator_ref="bt_api_saxo.errors:SaxoErrorTranslator",
        routes={
            "SAXO___STK": stk_route,
            "SAXO___FX": fx_route,
        },
    )
