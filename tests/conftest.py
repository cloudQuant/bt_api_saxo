"""Shared Saxo Bank OpenAPI golden payload loader & `httpx.MockTransport` router."""

from __future__ import annotations

import copy
import json
import urllib.parse
from pathlib import Path
from typing import Any

import httpx
import pytest

GOLDEN_DIR = Path(__file__).resolve().parent / "golden"


def load_golden(filename: str) -> dict[str, Any]:
    """Load and deep-copy a sanitized Saxo OpenAPI golden JSON fixture."""
    raw = json.loads((GOLDEN_DIR / filename).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise TypeError(f"Expected JSON object in {filename}")
    return copy.deepcopy(raw)


class SaxoAsyncMockTransport(httpx.AsyncBaseTransport):
    """Bridge `SaxoMockRouter.handle_request` into `httpx.AsyncClient`."""

    def __init__(self, router: SaxoMockRouter) -> None:
        self._router = router

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self._router.handle_request(request)


class SaxoMockRouter:
    """Stateful deterministic router mimicking official Saxo SIM & LIVE OpenAPI endpoints."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.oauth_token: dict[str, Any] = load_golden("oauth_token.json")
        self.clients_me: dict[str, Any] = load_golden("clients_me.json")
        self.accounts_me: dict[str, Any] = load_golden("accounts_me.json")
        self.balances: dict[str, Any] = load_golden("balances.json")
        self.instruments_search: dict[str, Any] = load_golden("instruments_search.json")
        self.details_stock: dict[str, Any] = load_golden("instrument_details_stock.json")
        self.details_fx: dict[str, Any] = load_golden("instrument_details_fx.json")
        self.infoprice_stock: dict[str, Any] = load_golden("infoprice_stock.json")
        self.infoprice_fx: dict[str, Any] = load_golden("infoprice_fx_depth.json")
        self.charts_stock: dict[str, Any] = load_golden("charts_v3_stock.json")
        self.charts_fx: dict[str, Any] = load_golden("charts_v3_fx.json")
        self.open_orders: list[dict[str, Any]] = list(load_golden("open_orders.json")["Data"])
        pos_bundle = load_golden("positions_and_netpositions.json")
        self.positions: dict[str, Any] = pos_bundle["positions"]
        self.netpositions: dict[str, Any] = pos_bundle["netpositions"]
        act_bundle = load_golden("order_activities_and_errors.json")
        self.order_activities: dict[str, Any] = act_bundle["order_activities"]
        self.errors: dict[str, Any] = act_bundle["errors"]

        self.next_order_seq: int = 5009000
        self.trade_level: str = "FullTradingAndChat"
        self.next_write_override: httpx.Response | Exception | None = None

        self.sync_transport = httpx.MockTransport(self.handle_request)
        self.async_transport = SaxoAsyncMockTransport(self)

    @staticmethod
    def _strip_api_prefix(path: str) -> str:
        if path.startswith("/sim/openapi/"):
            return path[len("/sim/openapi") :]
        if path.startswith("/openapi/"):
            return path[len("/openapi") :]
        return path

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        method = request.method.upper()
        raw_path = request.url.path

        # 1. OAuth 2.0 `/token` endpoint
        if raw_path.endswith("/token") and method == "POST":
            body_str = request.content.decode("utf-8")
            form = dict(urllib.parse.parse_qsl(body_str))
            grant_type = form.get("grant_type")
            if grant_type == "authorization_code":
                if form.get("code") == "bad_code":
                    return httpx.Response(400, json=self.errors["oauth_invalid_grant"])
                payload = copy.deepcopy(self.oauth_token)
                return httpx.Response(200, json=payload)
            if grant_type == "refresh_token":
                if form.get("refresh_token") == "expired_rt":
                    return httpx.Response(400, json=self.errors["oauth_invalid_grant"])
                payload = copy.deepcopy(self.oauth_token)
                payload["access_token"] = "saxo_refreshed_access_token_002"
                payload["refresh_token"] = "saxo_refreshed_refresh_token_002"
                return httpx.Response(200, json=payload)
            return httpx.Response(400, json={"error": "unsupported_grant_type"})

        # 2. WebSocket Streaming Re-authorization `PUT .../streaming/ws/authorize?contextid=...`
        if raw_path.endswith("/streaming/ws/authorize") and method == "PUT":
            auth_hdr = request.headers.get("Authorization", "")
            if not auth_hdr.startswith("Bearer ") or not request.url.params.get("contextid"):
                return httpx.Response(401, json={"ErrorCode": "Unauthorized", "Message": "Bad WS"})
            return httpx.Response(202, content=b"")

        # Require Bearer header on all OpenAPI endpoints
        auth_header = request.headers.get("Authorization", "")
        if not auth_header.startswith("Bearer "):
            return httpx.Response(
                401,
                json={"ErrorCode": "Unauthorized", "Message": "Missing Bearer token"},
            )

        path = self._strip_api_prefix(raw_path)
        params = dict(request.url.params)

        # 3. Root services
        if path == "/root/v1/sessions/capabilities":
            if method == "GET":
                return httpx.Response(200, json={"TradeLevel": self.trade_level})
            if method == "PATCH":
                body = json.loads(request.content.decode("utf-8"))
                self.trade_level = str(body.get("TradeLevel") or "OrdersOnly")
                return httpx.Response(202, json={"TradeLevel": self.trade_level})

        if path.startswith("/root/v1/subscriptions/") and method == "DELETE":
            # April 2026 Saxo breaking change: `Tag` query param causes HTTP 400
            if "Tag" in params:
                return httpx.Response(
                    400,
                    json={"ErrorCode": "InvalidRequest", "Message": "Tag parameter removed"},
                )
            return httpx.Response(202, json={})

        # 4. Reference Data
        if path == "/ref/v1/instruments" and method == "GET":
            return httpx.Response(200, json=copy.deepcopy(self.instruments_search))

        if path.startswith("/ref/v1/instruments/details/") and method == "GET":
            parts = path.strip("/").split("/")
            uic_str = parts[-2]
            if uic_str == "21":
                return httpx.Response(200, json=copy.deepcopy(self.details_fx))
            return httpx.Response(200, json=copy.deepcopy(self.details_stock))

        if path == "/ref/v1/instruments/details" and method == "GET":
            return httpx.Response(
                200,
                json={"Data": [copy.deepcopy(self.details_stock), copy.deepcopy(self.details_fx)]},
            )

        # 5. Market Data & Charts
        if path == "/trade/v1/infoprices" and method == "GET":
            if str(params.get("Uic")) == "21" or params.get("AssetType") == "FxSpot":
                return httpx.Response(200, json=copy.deepcopy(self.infoprice_fx))
            return httpx.Response(200, json=copy.deepcopy(self.infoprice_stock))

        if path == "/trade/v1/infoprices/list" and method == "GET":
            return httpx.Response(200, json={"Data": [copy.deepcopy(self.infoprice_stock)]})

        if path in {"/trade/v1/infoprices/subscriptions", "/trade/v1/prices/subscriptions"}:
            body = json.loads(request.content.decode("utf-8"))
            snap = (
                self.infoprice_fx
                if body.get("Arguments", {}).get("AssetType") == "FxSpot"
                else self.infoprice_stock
            )
            return httpx.Response(
                201,
                json={
                    "ContextId": body["ContextId"],
                    "ReferenceId": body["ReferenceId"],
                    "Snapshot": copy.deepcopy(snap),
                    "State": "Active",
                },
            )

        if path == "/chart/v3/charts" and method == "GET":
            if str(params.get("Uic")) == "21" or params.get("AssetType") == "FxSpot":
                return httpx.Response(200, json=copy.deepcopy(self.charts_fx))
            return httpx.Response(200, json=copy.deepcopy(self.charts_stock))

        # 6. Portfolio & Audit
        if path == "/port/v1/users/me" and method == "GET":
            return httpx.Response(200, json={"UserId": "9901234", "ClientKey": "Cf4xZ9kLmNpQ2r=="})
        if path == "/port/v1/clients/me" and method == "GET":
            return httpx.Response(200, json=copy.deepcopy(self.clients_me))
        if path == "/port/v1/accounts/me" and method == "GET":
            return httpx.Response(200, json=copy.deepcopy(self.accounts_me))
        if path in {"/port/v1/balances", "/port/v1/balances/me"} and method == "GET":
            return httpx.Response(200, json=copy.deepcopy(self.balances))
        if path in {"/port/v1/positions", "/port/v1/positions/me"} and method == "GET":
            return httpx.Response(200, json=copy.deepcopy(self.positions))
        if path in {"/port/v1/netpositions", "/port/v1/netpositions/me"} and method == "GET":
            return httpx.Response(200, json=copy.deepcopy(self.netpositions))
        if path == "/port/v1/closedpositions" and method == "GET":
            return httpx.Response(200, json={"Data": []})

        if path in {"/port/v1/orders", "/port/v1/orders/me"} and method == "GET":
            return httpx.Response(200, json={"Data": copy.deepcopy(self.open_orders)})

        if path.startswith("/port/v1/orders/") and method == "GET":
            target_oid = path.rstrip("/").split("/")[-1]
            for row in self.open_orders:
                if str(row.get("OrderId")) == target_oid:
                    return httpx.Response(200, json={"Data": [copy.deepcopy(row)]})
            return httpx.Response(
                404,
                json={"ErrorCode": "OrderNotFound", "Message": f"Order {target_oid} not found"},
            )

        if path == "/cs/v1/audit/orderactivities" and method == "GET":
            return httpx.Response(200, json=copy.deepcopy(self.order_activities))

        # 7. Trading v2
        if path == "/trade/v2/orders/precheck" and method == "POST":
            return httpx.Response(
                200,
                json={"EstimatedCashRequired": 2400.0, "PreCheckResult": "Ok"},
            )

        if path.startswith("/trade/v2/orders"):
            if self.next_write_override is not None:
                override = self.next_write_override
                self.next_write_override = None
                if isinstance(override, Exception):
                    raise override
                return override

            if path == "/trade/v2/orders" and method == "POST":
                body = json.loads(request.content.decode("utf-8"))
                # Standalone OCO dual-entry order (no root Uic, 2 legs in Orders)
                if "Uic" not in body and isinstance(body.get("Orders"), list):
                    child_acks: list[dict[str, Any]] = []
                    for leg in body["Orders"]:
                        self.next_order_seq += 1
                        leg_id = str(self.next_order_seq)
                        self.open_orders.append(
                            {
                                "OrderId": leg_id,
                                "Uic": leg["Uic"],
                                "AssetType": leg["AssetType"],
                                "BuySell": leg["BuySell"],
                                "Amount": leg["Amount"],
                                "OpenOrderType": leg["OrderType"],
                                "Price": leg.get("OrderPrice"),
                                "Status": "Working",
                                "OrderRelation": "Oco",
                                "Duration": leg.get("OrderDuration", {}),
                                "ExternalReference": leg.get("ExternalReference", ""),
                                "FilledAmount": 0.0,
                            }
                        )
                        child_acks.append({"OrderId": leg_id})
                    return httpx.Response(200, json={"Orders": child_acks})

                self.next_order_seq += 1
                oid = str(self.next_order_seq)
                new_row: dict[str, Any] = {
                    "OrderId": oid,
                    "Uic": body["Uic"],
                    "AssetType": body["AssetType"],
                    "BuySell": body["BuySell"],
                    "Amount": body["Amount"],
                    "OpenOrderType": body["OrderType"],
                    "Price": body.get("OrderPrice"),
                    "StopLimitPrice": body.get("StopLimitPrice"),
                    "TrailingStopDistanceToMarket": body.get("TrailingStopDistanceToMarket"),
                    "TrailingStopStep": body.get("TrailingStopStep"),
                    "Status": "Working",
                    "OrderRelation": "IfDoneMaster" if body.get("Orders") else "StandAlone",
                    "Duration": body.get("OrderDuration", {}),
                    "ExternalReference": body.get("ExternalReference", ""),
                    "AccountKey": body.get("AccountKey", "Ak8mN3pQrStUvWxYz12345=="),
                    "FilledAmount": 0.0,
                }
                self.open_orders.append(new_row)
                ack: dict[str, Any] = {"OrderId": oid}
                if body.get("ExternalReference"):
                    ack["ExternalReference"] = body["ExternalReference"]
                if isinstance(body.get("Orders"), list):
                    rel_acks: list[dict[str, Any]] = []
                    for _leg in body["Orders"]:
                        self.next_order_seq += 1
                        rel_acks.append({"OrderId": str(self.next_order_seq)})
                    ack["Orders"] = rel_acks
                return httpx.Response(200, json=ack)

            if path == "/trade/v2/orders" and method == "PATCH":
                body = json.loads(request.content.decode("utf-8"))
                oid = str(body.get("OrderId") or "")
                for row in self.open_orders:
                    if str(row.get("OrderId")) == oid:
                        if "Amount" in body:
                            row["Amount"] = body["Amount"]
                        if "OrderPrice" in body:
                            row["Price"] = body["OrderPrice"]
                        if "StopLimitPrice" in body:
                            row["StopLimitPrice"] = body["StopLimitPrice"]
                        return httpx.Response(200, json={"OrderId": oid})
                return httpx.Response(
                    200,
                    json={
                        "ErrorInfo": {
                            "ErrorCode": "OrderNotFound",
                            "Message": f"Order {oid} not found",
                        }
                    },
                )

            if path.startswith("/trade/v2/orders/") and method == "DELETE":
                oids_raw = path.rsplit("/", 1)[-1]
                target_oids = [p.strip() for p in oids_raw.split(",") if p.strip()]
                if not params.get("AccountKey"):
                    return httpx.Response(
                        400,
                        json={"ErrorCode": "InvalidRequest", "Message": "AccountKey is required"},
                    )
                self.open_orders = [
                    r for r in self.open_orders if str(r.get("OrderId")) not in set(target_oids)
                ]
                return httpx.Response(
                    200,
                    json={"Orders": [{"OrderId": t} for t in target_oids]},
                )

        return httpx.Response(404, json={"ErrorCode": "NotFound", "Message": f"No route {path}"})


@pytest.fixture
def saxo_router() -> SaxoMockRouter:
    return SaxoMockRouter()
