# bt_api_saxo

Saxo Bank OpenAPI L1 provider for `bt_api` (`bt_api_base >= 1.0.0, < 2.0.0`, Python `>= 3.11`, `src/` layout).

## Highlights

- **Single `bt_api.providers` Entry Point**: Exposes `saxo = "bt_api_saxo.manifest:build_manifest"` with routes `SAXO___STK` (`Stock`, `Etf`, `CfdOnStock`, `StockOption`, etc.) and `SAXO___FX` (`FxSpot`, `FxForwards`, `FxSwap`, `FxVanillaOption`, `FxBinaryOption`).
- **Strict Simulation vs Live Environment Separation**:
  - `simulation` (`SIM`): REST `/sim/openapi`, OAuth `sim` auth server, and Feb-2025 upgraded binary WebSocket streaming (`/sim/oapi/streaming/ws/connect`).
  - `live` (`LIVE`): REST `/openapi`, OAuth `live` auth server, and upgraded binary WebSocket streaming (`/oapi/streaming/ws/connect`), guarded by `options["allow_production_write"] = "true"`.
  - Cross-environment hosts and legacy deprecated `streaming` subdomains (deprecated December 6, 2025) fail closed with `ContractError`.
- **OAuth 2.0 Authorization Code & PKCE (`S256`)**: Full RFC 7636 PKCE `code_verifier` / `code_challenge` generation, Confidential App HTTP Basic Auth token exchange, `refresh_token` rotation, and WebSocket stream `PUT .../authorize` re-authorization.
- **Official REST & Conditional Orders**: Real `HttpEngine` single-attempt writes across `/trade/v2/orders` (`Market`, `Limit`, `Stop`, `StopIfTraded`, `StopLimit`, `TrailingStop`, attached related bracket orders, OCO dual-entry orders, `PATCH` atomic modify, `DELETE` cancel, `/precheck`), `/trade/v1/infoprices` (`MarketDepth`), `/chart/v3/charts`, `/ref/v1/instruments`, `/port/v1/balances|positions|netpositions|orders`, and `/cs/v1/audit/orderactivities`.

## Verification

```bash
PYTHONPATH="/Users/yunjinqi/Documents/new_projects/bt_api_base/src:/Users/yunjinqi/Documents/new_projects/bt_api_py/src:$PWD/src:$PWD" \
  python -m pytest -W error::ResourceWarning tests/ -v
```
