"""Concrete L0 typed ports for Saxo Bank OpenAPI (`SAXO___STK` & `SAXO___FX`).

Implements all 6 neutral L0 provider ports from `bt_api_base.contracts.ports`:
1. `SaxoSymbolCodec` (`SymbolCodecPort` for `STK` and `FX`)
2. `SaxoMarketStream` (`MarketStreamPort` — official Saxo binary WebSocket streaming protocol)
3. `SaxoAccountSessionAdapter` (`AccountSessionPort` — verifies via `GET /port/v1/clients/me`
   and supports OAuth 2.0 / PKCE `refresh_access_token` with `session_generation` bump)
4. `SaxoMarketSessionAdapter` (`MarketSessionProviderPort`)
5. `SaxoExecutionIdentityAssuranceAdapter` (`ExecutionIdentityAssurancePort` — verifies remote
   `ClientKey`/`AccountKey` via `/port/v1/accounts/me` AND enforces strict `simulation` vs `live`
   environment match fail-closed)
6. `SaxoOrderPositionEvidenceAdapter` (`OrderPositionEvidencePort` — verifies authoritative
   `/port/v1/orders` + `/port/v1/positions` cuts)
"""

from __future__ import annotations

import threading
from collections.abc import Mapping
from typing import Any

from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
)

from bt_api_saxo.environment import parse_saxo_environment
from bt_api_saxo.errors import is_saxo_payload_success
from bt_api_saxo.feeds.request_base import SaxoRequestData
from bt_api_saxo.symbol_codec import SaxoSymbolCodec
from bt_api_saxo.websocket import SaxoMarketStream

__all__ = [
    "SaxoAccountSessionAdapter",
    "SaxoExecutionIdentityAssuranceAdapter",
    "SaxoMarketSessionAdapter",
    "SaxoMarketStream",
    "SaxoOrderPositionEvidenceAdapter",
    "SaxoSymbolCodec",
    "create_saxo_account_session_port",
    "create_saxo_fx_market_stream_port",
    "create_saxo_fx_symbol_codec",
    "create_saxo_identity_assurance_port",
    "create_saxo_market_session_port",
    "create_saxo_market_stream_port",
    "create_saxo_order_position_evidence_port",
    "create_saxo_symbol_codec",
]


class SaxoAccountSessionAdapter(AccountSessionPort):
    """Account session port verified via `GET /port/v1/clients/me` with OAuth refresh rotation."""

    def __init__(self, feed: SaxoRequestData) -> None:
        self._feed = feed
        self._lock = threading.RLock()
        self._generation = 1
        self._verified_ok = False

    def bump_generation(self) -> int:
        with self._lock:
            self._generation += 1
            self._verified_ok = False
            return self._generation

    def session_generation(self) -> int:
        with self._lock:
            return self._generation

    def refresh_and_bump(self) -> bool:
        """Refresh OAuth `access_token` via `POST /token` and increment `session_generation`."""
        with self._lock:
            if self._feed.is_closed or not self._feed.has_refresh_token():
                self._verified_ok = False
                return False
            try:
                resp = self._feed.refresh_access_token()
                raw = resp.get_input_data()
                ok = (
                    isinstance(raw, Mapping)
                    and is_saxo_payload_success(raw)
                    and bool(raw.get("access_token"))
                )
                if ok:
                    self._generation += 1
                self._verified_ok = ok
                return ok
            except Exception:
                self._verified_ok = False
                return False

    def verify_once(self) -> bool:
        with self._lock:
            if self._feed.is_closed or not self._feed.has_credentials():
                self._verified_ok = False
                return False
            try:
                resp = self._feed.get_client_me()
                raw = resp.get_input_data()
                ok = (
                    isinstance(raw, Mapping)
                    and is_saxo_payload_success(raw)
                    and bool(raw.get("ClientKey"))
                )
                self._verified_ok = ok
                return ok
            except Exception:
                self._verified_ok = False
                return False

    def is_ready(self) -> bool:
        with self._lock:
            if self._feed.is_closed or not self._feed.has_credentials():
                return False
            return self._verified_ok


class SaxoMarketSessionAdapter(MarketSessionProviderPort):
    """Market data session readiness port checking stream health or verified REST session."""

    def __init__(
        self,
        feed: SaxoRequestData,
        stream: MarketStreamPort | None = None,
    ) -> None:
        self._feed = feed
        self._stream = stream

    def is_market_ready(self) -> bool:
        if self._feed.is_closed:
            return False
        if self._stream is not None and self._stream.is_healthy:
            return True
        return self._feed.is_connected() and self._feed.has_credentials()


class SaxoExecutionIdentityAssuranceAdapter(ExecutionIdentityAssurancePort):
    """Verify environment (`simulation` vs `live`) and remote `ClientKey`/`AccountKey`."""

    def __init__(
        self,
        feed: SaxoRequestData,
        account_id: str = "saxo-sim",
        *,
        expected_account_key: str | None = None,
        expected_client_key: str | None = None,
    ) -> None:
        self._feed = feed
        self._account_id = account_id
        self._expected_account_key = (
            expected_account_key.strip()
            if expected_account_key and expected_account_key.strip()
            else (feed.account_key or None)
        )
        self._expected_client_key = (
            expected_client_key.strip()
            if expected_client_key and expected_client_key.strip()
            else (feed.client_key or None)
        )

    def verify_account_identity(self, expected_account_id: str, expected_environment: str) -> bool:
        if self._feed.is_closed or expected_account_id != self._account_id:
            return False
        try:
            norm_env = parse_saxo_environment(expected_environment)
        except Exception:
            return False
        env_info = self._feed.get_environment_info()
        if not env_info.get("verified") or env_info.get("environment") != norm_env:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            acct_resp = self._feed.get_accounts_me()
            raw = acct_resp.get_input_data()
            if not isinstance(raw, Mapping) or not is_saxo_payload_success(raw):
                return False
            rows = raw.get("Data")
            if not isinstance(rows, list) or not rows:
                return False
            account_keys = {
                str(r.get("AccountKey") or "").strip()
                for r in rows
                if isinstance(r, Mapping) and r.get("AccountKey")
            }
            client_keys = {
                str(r.get("ClientKey") or "").strip()
                for r in rows
                if isinstance(r, Mapping) and r.get("ClientKey")
            }
            if not account_keys:
                return False
            if self._expected_account_key and self._expected_account_key not in account_keys:
                return False
            return not (self._expected_client_key and self._expected_client_key not in client_keys)
        except Exception:
            return False


class SaxoOrderPositionEvidenceAdapter(OrderPositionEvidencePort):
    """Verify authoritative `/port/v1/orders` and `/port/v1/positions` snapshot cuts."""

    def __init__(
        self,
        feed: SaxoRequestData,
        account_id: str = "saxo-sim",
    ) -> None:
        self._feed = feed
        self._account_id = account_id

    def has_authoritative_cut(self, account_id: str) -> bool:
        if self._feed.is_closed or account_id != self._account_id:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            ord_raw = self._feed.get_open_orders_portfolio().get_input_data()
            pos_raw = self._feed.get_positions().get_input_data()
            if not (is_saxo_payload_success(ord_raw) and is_saxo_payload_success(pos_raw)):
                return False
            ord_data = ord_raw.get("Data") if isinstance(ord_raw, Mapping) else None
            pos_data = pos_raw.get("Data") if isinstance(pos_raw, Mapping) else None
            return isinstance(ord_data, list) and isinstance(pos_data, list)
        except Exception:
            return False


def create_saxo_symbol_codec() -> SaxoSymbolCodec:
    return SaxoSymbolCodec("STK")


def create_saxo_fx_symbol_codec() -> SaxoSymbolCodec:
    return SaxoSymbolCodec("FX")


def create_saxo_market_stream_port(route: str = "SAXO___STK", **kwargs: Any) -> SaxoMarketStream:
    return SaxoMarketStream(route=route, **kwargs)


def create_saxo_fx_market_stream_port(route: str = "SAXO___FX", **kwargs: Any) -> SaxoMarketStream:
    return SaxoMarketStream(route=route, **kwargs)


def create_saxo_account_session_port(
    feed: SaxoRequestData,
) -> SaxoAccountSessionAdapter:
    return SaxoAccountSessionAdapter(feed)


def create_saxo_market_session_port(
    feed: SaxoRequestData,
    stream: MarketStreamPort | None = None,
) -> SaxoMarketSessionAdapter:
    return SaxoMarketSessionAdapter(feed, stream=stream)


def create_saxo_identity_assurance_port(
    feed: SaxoRequestData,
    account_id: str = "saxo-sim",
    *,
    expected_account_key: str | None = None,
    expected_client_key: str | None = None,
) -> SaxoExecutionIdentityAssuranceAdapter:
    return SaxoExecutionIdentityAssuranceAdapter(
        feed,
        account_id=account_id,
        expected_account_key=expected_account_key,
        expected_client_key=expected_client_key,
    )


def create_saxo_order_position_evidence_port(
    feed: SaxoRequestData,
    account_id: str = "saxo-sim",
) -> SaxoOrderPositionEvidenceAdapter:
    return SaxoOrderPositionEvidenceAdapter(feed, account_id=account_id)
