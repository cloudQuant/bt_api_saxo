"""Saxo Bank OpenAPI route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`.

Strict Simulation vs Live environment & execution-backend separation:
1. `environment='live'` (`execution_backend='venue_live'`):
   - Targets official Saxo Bank OpenAPI Live (`https://gateway.saxobank.com/openapi`).
   - Requires explicit `options['allow_production_write'] = 'true'` when `write_enabled=True`
     over a non-mock network transport.
   - Strictly refuses `execution_backend='venue_sim'`, `'venue_mock'`, or `'local_paper'`.
2. `environment='simulation'` (`execution_backend='venue_sim'` or `'local_paper'`):
   - `'venue_sim'` targets official Saxo Bank Simulation (`https://gateway.saxobank.com/sim/openapi`,
     or a local `MockTransport` in deterministic contract tests), exercising 100% real Saxo REST
     wire protocols (`/ref/v1/instruments`, `/trade/v1/infoprices`, `/chart/v3/charts`,
     `/trade/v2/orders`, `/port/v1/balances|positions|orders`, `/cs/v1/audit/orderactivities`).
   - `'local_paper'` (used ONLY when no Saxo SIM credentials or feed are supplied offline) tags all
     snapshots with `simulated=True` so local dry-runs are never mistaken for real Saxo SIM/LIVE.
"""

from __future__ import annotations

import contextlib
import queue
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal, Self, TypeVar

import httpx
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    SnapshotUnavailableError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AccountSummary,
    AmendOrderRequest,
    BalanceSnapshot,
    BarSnapshot,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.plugins import RouteDescriptor, VenuePluginManifest
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
)
from bt_api_base.exceptions import RequestFailedError

from bt_api_saxo._paper_mixin import (
    ACTIVE_PAPER_STATUSES,
    DEFAULT_PAPER_REF_PRICES,
    SaxoPaperExecutionMixin,
)
from bt_api_saxo.containers import (
    SaxoOrderBookData,
    SaxoTickerData,
    as_mapping,
    extract_saxo_balance_metrics,
    project_saxo_bar_snapshots,
)
from bt_api_saxo.direct_write_provider import (
    SaxoDirectWriteProvider,
    project_saxo_order_snapshot,
)
from bt_api_saxo.environment import SaxoEnvironment, parse_saxo_environment
from bt_api_saxo.errors import (
    classify_saxo_error,
    is_saxo_payload_success,
    redact_saxo_sensitive_data,
)
from bt_api_saxo.feeds.fx import SaxoRequestDataFx
from bt_api_saxo.feeds.request_base import SaxoRequestData
from bt_api_saxo.feeds.stock import SaxoRequestDataStock
from bt_api_saxo.instrument_rules import project_saxo_instrument_rules
from bt_api_saxo.normalization import (
    is_fill_after_cursor,
    natural_fill_id_key,
    parse_saxo_fills_cursor,
    parse_saxo_timestamp_utc,
    resolve_saxo_chart_horizon,
    to_decimal,
)
from bt_api_saxo.symbol_codec import (
    FX_ASSET_TYPES,
    build_default_saxo_specs,
    default_quantity_unit_for_asset_type,
    ensure_symbol_matches_route,
    normalize_saxo_asset_type,
    parse_saxo_symbol,
)

__all__ = [
    "SaxoLiveRouteDriver",
    "create_saxo_live_route_driver",
]

_T = TypeVar("_T")
_MAX_SNAPSHOT_CACHE = 512


def _try_resolve_canonical_uic(raw_at: Any, raw_uic: Any) -> tuple[str, str] | None:
    if raw_at is None or raw_uic is None:
        return None
    with contextlib.suppress(Exception):
        norm_at = normalize_saxo_asset_type(str(raw_at))
        return norm_at, f"{norm_at}:{int(raw_uic)}"
    return None


class SaxoLiveRouteDriver(SaxoPaperExecutionMixin):
    """`SAXO___STK` & `SAXO___FX` route driver (`RouteDriverPort` & `DirectWriteProviderPort`)."""

    def __init__(
        self,
        *,
        manifest: VenuePluginManifest,
        descriptor: RouteDescriptor,
        route_config: Any = None,
        allow_keyring: bool = False,
        event_sink: Callable[..., Any] | None = None,
        feed: SaxoRequestData | None = None,
    ) -> None:
        self.manifest = manifest
        self.descriptor = descriptor
        self.execution_ids_trading_day_scoped: bool = descriptor.execution_ids_trading_day_scoped
        self._market_type = descriptor.market_type.strip().upper()
        if self._market_type not in {"STK", "FX"}:
            raise ContractError(f"[SAXO] Unsupported route market_type: {self._market_type!r}")

        self._account_id = str(getattr(route_config, "account_id", "saxo-sim"))
        self._write_enabled = bool(getattr(route_config, "write_enabled", False))
        raw_options = getattr(route_config, "options", None) or {}
        self._options: dict[str, str] = {str(k): str(v) for k, v in dict(raw_options).items()}
        self._event_sink = event_sink
        self._lock = threading.RLock()
        self._closed = False

        rc_env = getattr(route_config, "environment", None)
        opt_env = self._options.get("environment")
        if feed is not None and rc_env is None and opt_env is None:
            self._environment: SaxoEnvironment = feed.environment
        else:
            env_str = (
                opt_env
                if (opt_env is not None and opt_env.strip())
                else (str(rc_env) if rc_env is not None else "simulation")
            )
            self._environment = parse_saxo_environment(env_str)

        if feed is not None and feed.environment != self._environment:
            raise ContractError(
                f"[SAXO] Injected feed environment {feed.environment!r} conflicts with "
                f"driver environment {self._environment!r}"
            )

        creds = self._resolve_route_credentials(route_config, allow_keyring=allow_keyring)
        req_backend = self._options.get("execution_backend", "auto").strip().lower() or "auto"
        if req_backend not in {"auto", "venue_live", "venue_sim", "venue_mock", "local_paper"}:
            raise ContractError(
                f"[SAXO] Unsupported execution_backend {req_backend!r}; "
                "expected 'auto', 'venue_live', 'venue_sim', 'venue_mock', or 'local_paper'"
            )

        if req_backend == "venue_live":
            if self._environment != "live":
                raise ContractError(
                    f"[SAXO] execution_backend='venue_live' requires environment='live', "
                    f"got {self._environment!r}"
                )
            self._active_backend = "venue_live"
        elif req_backend in {"venue_sim", "venue_mock"}:
            if self._environment == "live":
                raise ContractError(
                    f"[SAXO] execution_backend={req_backend!r} is forbidden when environment='live'"
                )
            self._active_backend = req_backend
        elif req_backend == "local_paper":
            if self._environment == "live":
                raise ContractError(
                    "[SAXO] execution_backend='local_paper' is forbidden when environment='live'"
                )
            self._active_backend = "local_paper"
        else:
            if self._environment == "live":
                self._active_backend = "venue_live"
            elif feed is not None or bool(creds.get("access_token")):
                self._active_backend = "venue_sim"
            else:
                self._active_backend = "local_paper"

        self._owns_feed: bool = feed is None
        if feed is not None:
            self._feed = feed
        else:
            is_remote = self._active_backend in {"venue_live", "venue_sim", "venue_mock"}
            feed_kwargs: dict[str, Any] = {
                "exchange_name": descriptor.route_key,
                "asset_type": self._market_type,
                "environment": self._environment,
                "allow_env_credentials": is_remote,
                "custom_rest_url": getattr(route_config, "custom_rest_url", None),
                "custom_ws_url": getattr(route_config, "custom_ws_url", None),
            }
            if is_remote:
                feed_kwargs.update(creds)
            for opt_key in ("account_key", "client_key", "redirect_uri"):
                if self._options.get(opt_key) and opt_key not in feed_kwargs:
                    feed_kwargs[opt_key] = self._options[opt_key]
            q: queue.Queue[Any] = queue.Queue(maxsize=1024)
            self._feed = (
                SaxoRequestDataFx(q, **feed_kwargs)
                if self._market_type == "FX"
                else SaxoRequestDataStock(q, **feed_kwargs)
            )

        self._codec = self._feed._codec
        allow_prod_write = self._options.get("allow_production_write", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        uses_mock = isinstance(getattr(self._feed, "_sync_transport", None), httpx.MockTransport)
        if (
            self._write_enabled
            and self._active_backend == "venue_live"
            and not uses_mock
            and not allow_prod_write
        ):
            if self._owns_feed:
                self._feed.disconnect()
            raise ContractError(
                "[SAXO] Live production writes require options['allow_production_write']='true'"
            )

        self._specs: dict[str, InstrumentSpec] = build_default_saxo_specs(self._market_type)
        for sp in self._specs.values():
            if sp.instrument_id.base_ccy:
                self._feed.register_display_symbol(
                    sp.instrument_id.base_ccy, sp.instrument_id.canonical_symbol
                )
        self._specs_fetched_at: dict[str, float] = {}
        self._specs_ttl_sec: float = max(
            0.0, float(to_decimal(self._options.get("specs_cache_ttl_sec", "300"), "300"))
        )
        self._direct_writer = SaxoDirectWriteProvider(
            self._feed,
            route=descriptor.route_key,
            spec_resolver=self._lookup_cached_spec,
        )
        self._tickers: OrderedDict[str, TickerSnapshot] = OrderedDict()
        self._books: OrderedDict[str, OrderBookSnapshot] = OrderedDict()
        self._bars: OrderedDict[tuple[str, str], tuple[BarSnapshot, ...]] = OrderedDict()
        self._subscribed: set[str] = set()

        # Isolated local paper state (`simulated=True` only)
        self._paper_currency = (
            str(self._options.get("paper_currency", "USD")).strip().upper() or "USD"
        )
        self._initial_equity: Decimal = to_decimal(
            self._options.get("initial_equity", "100000"), "100000"
        )
        self._paper_balances: dict[str, dict[str, Decimal]] = {}
        self._ensure_paper_account_locked(self._account_id)
        self._paper_locked_by_oid: dict[str, tuple[str, Decimal]] = {}
        self._paper_orders: OrderedDict[str, OrderSnapshot] = OrderedDict()
        self._paper_order_id_by_coid: dict[tuple[str, str], str] = {}
        self._paper_fills: list[FillSnapshot] = []
        self._paper_positions: dict[tuple[str, str], PositionSnapshot] = {}
        self._paper_seq: int = 0

    @property
    def active_backend(self) -> str:
        return self._active_backend

    @property
    def is_remote_backend(self) -> bool:
        return self._active_backend in {"venue_live", "venue_sim", "venue_mock"}

    @property
    def environment(self) -> SaxoEnvironment:
        return self._environment

    @staticmethod
    def _resolve_route_credentials(
        route_config: Any,
        *,
        allow_keyring: bool,
    ) -> dict[str, str]:
        resolved: dict[str, str] = {}
        resolver = getattr(route_config, "resolve_credentials", None)
        if callable(resolver) and getattr(route_config, "credentials", None):
            for k, v in dict(resolver(allow_keyring=allow_keyring)).items():
                if v and str(v).strip():
                    resolved[str(k)] = str(v).strip()
        return resolved

    def _ensure_open(self) -> None:
        with self._lock:
            if self._closed:
                raise ContractError(
                    f"[{self.descriptor.route_key}] SaxoLiveRouteDriver is already closed"
                )

    def _require_remote_credentials(self, method_name: str) -> None:
        if not self._feed.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Missing or expired Saxo OAuth Bearer access_token "
                f"for {method_name}"
            )

    def _call_remote_read(self, reason: str, fn: Callable[[], _T]) -> _T:
        try:
            return fn()
        except (WriteAdmissionDeniedError, CapabilityNotSupportedError, SnapshotUnavailableError):
            raise
        except Exception as exc:
            safe = redact_saxo_sensitive_data(str(exc), self._feed.credential_binding)
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}: {safe}") from None

    def _unwrap_remote_payload(self, resp: Any, *, reason: str) -> Mapping[str, Any]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:non_mapping")
        if not is_saxo_payload_success(payload):
            classified = classify_saxo_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.is_auth_error:
                raise WriteAdmissionDeniedError(
                    f"[{self.descriptor.route_key}] Saxo auth error ({classified.code}): "
                    f"{classified.message}"
                )
            code = classified.code if classified else "SAXO_ERROR"
            msg = classified.message if classified else reason
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:{code}:{msg}")
        return payload

    @staticmethod
    def _cache_put_locked(
        cache: OrderedDict[Any, _T],
        key: Any,
        value: _T,
    ) -> None:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > _MAX_SNAPSHOT_CACHE:
            cache.popitem(last=False)

    def _belongs_to_route(self, norm_asset_type: str) -> bool:
        if self._market_type == "FX":
            return norm_asset_type in FX_ASSET_TYPES
        return norm_asset_type not in FX_ASSET_TYPES

    def canonical_symbol(self, symbol: str) -> str:
        return self._codec.to_canonical_symbol(symbol)

    def _resolve_route_symbol(self, symbol: str) -> str:
        canon = self.canonical_symbol(symbol)
        ensure_symbol_matches_route(self.descriptor.route_key, canon)
        return canon

    def native_symbol(self, symbol: str) -> str:
        return self._codec.to_native_symbol(symbol)

    def subscribe_symbols_batch(self, symbols: Sequence[str]) -> tuple[str, ...]:
        added: list[str] = []
        with self._lock:
            for sym in symbols:
                if sym and str(sym).strip():
                    canon = self._resolve_route_symbol(str(sym))
                    if canon not in self._subscribed:
                        self._subscribed.add(canon)
                        added.append(canon)
        return tuple(added)

    def _emit_event(
        self,
        *,
        strategy_scope: str | None,
        payload: object,
        allow_coalesce: bool = False,
    ) -> None:
        if self._event_sink is None:
            return
        try:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
                allow_coalesce=allow_coalesce,
            )
        except TypeError:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
            )

    # ------------------------------------------------------------------
    # Offline / Local Paper Deterministic Seeding Hooks
    # ------------------------------------------------------------------
    def seed_ticker(self, ticker: TickerSnapshot) -> None:
        canon = self._resolve_route_symbol(ticker.symbol)
        if (
            ticker.bid_price is not None
            and ticker.ask_price is not None
            and ticker.bid_price > ticker.ask_price
        ):
            raise ContractError(
                f"[{self.descriptor.route_key}] Inverted BBO on {canon}: "
                f"{ticker.bid_price} > {ticker.ask_price}"
            )
        normalized = TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ticker.last_price,
            bid_price=ticker.bid_price,
            ask_price=ticker.ask_price,
            bid_size=ticker.bid_size,
            ask_size=ticker.ask_size,
            observed_at_utc=ticker.observed_at_utc,
        )
        matched: list[tuple[str | None, object]] = []
        with self._lock:
            self._cache_put_locked(self._tickers, canon, normalized)
            if self._active_backend == "local_paper":
                matched = self._match_resting_paper_orders_locked(canon, normalized)
                self._revalue_paper_positions_locked(canon, normalized)
        self._emit_event(strategy_scope=None, payload=normalized, allow_coalesce=True)
        for scope, ev in matched:
            self._emit_event(strategy_scope=scope, payload=ev, allow_coalesce=False)

    def seed_orderbook(self, book: OrderBookSnapshot) -> None:
        canon = self._resolve_route_symbol(book.symbol)
        normalized = OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=book.bids,
            asks=book.asks,
            sequence=book.sequence,
            observed_at_utc=book.observed_at_utc,
        )
        with self._lock:
            self._cache_put_locked(self._books, canon, normalized)

    def seed_bars(self, symbol: str, timeframe: str, bars: Sequence[BarSnapshot]) -> None:
        canon = self._resolve_route_symbol(symbol)
        resolve_saxo_chart_horizon(timeframe)
        with self._lock:
            self._cache_put_locked(self._bars, (canon, str(timeframe).strip()), tuple(bars))

    def load_instrument_specs(self, payload: Any) -> int:
        """Ingest `/ref/v1/instruments/details` payload into spec & display-symbol caches."""
        projected = project_saxo_instrument_rules(payload, market_type=self._market_type)
        now_mono = time.monotonic()
        ingested = 0
        with self._lock:
            for sp in projected:
                canon = sp.instrument_id.canonical_symbol
                norm_at, _uic = parse_saxo_symbol(canon)
                if not self._belongs_to_route(norm_at):
                    continue
                self._specs[canon] = sp
                self._specs_fetched_at[canon] = now_mono
                if sp.instrument_id.base_ccy:
                    self._feed.register_display_symbol(sp.instrument_id.base_ccy, canon)
                ingested += 1
        return ingested

    # ------------------------------------------------------------------
    # DirectWriteProviderPort (4 members)
    # ------------------------------------------------------------------
    def current_session_generation(self) -> int:
        return self._direct_writer.current_session_generation()

    def bump_session_generation(self) -> int:
        return self._direct_writer.bump_session_generation()

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        self._ensure_open()
        return self._direct_writer.reserve_native_identity(
            account_id=account_id, client_order_id=client_order_id
        )

    def _lookup_cached_spec(self, canon_symbol: str) -> InstrumentSpec | None:
        with self._lock:
            return self._specs.get(canon_symbol)

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._ensure_open()
        if not self._write_enabled:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Write operations disabled (write_enabled=False)"
            )
        if grant.route != self.descriptor.route_key:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if self.is_remote_backend:
            return self._direct_writer.send_single_write(grant, operation, request)

        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                f"[{self.descriptor.route_key}] Saxo OpenAPI provides no blind cancel_all endpoint"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError(
                    f"[{self.descriptor.route_key}] place_order requires OrderRequest"
                )
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_place_order(grant, native_id, request)
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError(
                    f"[{self.descriptor.route_key}] amend_order requires AmendOrderRequest"
                )
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_amend_order(grant, native_id, request)
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError(
                    f"[{self.descriptor.route_key}] cancel_order requires CancelOrderRequest"
                )
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_cancel_order(grant, native_id, request)

        raise CapabilityNotSupportedError(
            f"[{self.descriptor.route_key}] Unsupported write operation {operation!r}"
        )

    # ------------------------------------------------------------------
    # RouteDriverPort (11+ mandatory read & lifecycle methods)
    # ------------------------------------------------------------------
    def get_instrument_spec(self, symbol: str, *, force_refresh: bool = False) -> InstrumentSpec:
        self._ensure_open()
        canon = self._resolve_route_symbol(symbol)
        asset_type, _uic = parse_saxo_symbol(canon)

        if self.is_remote_backend and self._feed.has_credentials():
            now_mono = time.monotonic()
            with self._lock:
                fetched_at = self._specs_fetched_at.get(canon)
                fresh = (
                    not force_refresh
                    and fetched_at is not None
                    and (now_mono - fetched_at) < self._specs_ttl_sec
                    and canon in self._specs
                )
            if not fresh and force_refresh:
                resp = self._call_remote_read(
                    "instrument_details_unavailable",
                    lambda: self._feed.get_instrument_details(canon),
                )
                payload = self._unwrap_remote_payload(resp, reason="instrument_details_unavailable")
                self.load_instrument_specs(payload)
            elif not fresh and canon not in self._specs:
                with contextlib.suppress(Exception):
                    resp = self._feed.get_instrument_details(canon)
                    payload = self._unwrap_remote_payload(
                        resp, reason="instrument_details_unavailable"
                    )
                    self.load_instrument_specs(payload)

        with self._lock:
            existing = self._specs.get(canon)
            if existing is not None:
                return existing
            default_tick = Decimal("0.00001") if asset_type in FX_ASSET_TYPES else Decimal("0.01")
            default_lot = Decimal("1000") if asset_type in FX_ASSET_TYPES else Decimal("1")
            fallback = InstrumentSpec(
                instrument_id=self._codec.to_instrument_id(canon),
                native_quantity_unit=default_quantity_unit_for_asset_type(
                    asset_type, market_type=self._market_type
                ),
                tick_size=default_tick,
                lot_size=default_lot,
                min_qty=default_lot,
                contract_multiplier=Decimal("1"),
            )
            self._specs[canon] = fallback
            return fallback

    def get_ticker(self, symbol: str) -> TickerSnapshot:
        self._ensure_open()
        canon = self._resolve_route_symbol(symbol)

        if self.is_remote_backend:
            self._require_remote_credentials("get_ticker")
            resp = self._call_remote_read(
                "ticker_unavailable",
                lambda: self._feed.get_infoprice(canon),
            )
            payload = self._unwrap_remote_payload(resp, reason="ticker_unavailable")
            container = SaxoTickerData(
                payload, canon, self._market_type, has_been_json_encoded=True
            )
            decs = container.extract_decimals()
            if container.display_symbol:
                self._feed.register_display_symbol(container.display_symbol, canon)
            last_px = decs["last_price"]
            bid_px = decs["bid_price"]
            ask_px = decs["ask_price"]
            if last_px is None and bid_px is None and ask_px is None:
                raise SnapshotUnavailableError(self.descriptor.route_key, "ticker_empty")
            if bid_px is not None and ask_px is not None and bid_px > ask_px:
                raise SnapshotUnavailableError(self.descriptor.route_key, f"inverted_bbo:{canon}")
            snap = TickerSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                last_price=last_px,
                bid_price=bid_px,
                ask_price=ask_px,
                bid_size=decs["bid_size"],
                ask_size=decs["ask_size"],
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._tickers, canon, snap)
            return snap

        with self._lock:
            seeded = self._tickers.get(canon)
        if seeded is not None:
            return seeded
        spec = self.get_instrument_spec(canon)
        ref = to_decimal(DEFAULT_PAPER_REF_PRICES.get(canon, "100.00"), "100.00")
        return TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ref,
            bid_price=max(spec.tick_size, ref - spec.tick_size),
            ask_price=ref + spec.tick_size,
            bid_size=spec.lot_size * Decimal("10"),
            ask_size=spec.lot_size * Decimal("10"),
            observed_at_utc=datetime.now(UTC),
        )

    def get_orderbook(self, symbol: str, *, depth: int = 20) -> OrderBookSnapshot:
        self._ensure_open()
        if isinstance(depth, bool) or not isinstance(depth, int) or depth <= 0:
            raise ContractError(f"[SAXO] depth must be a positive integer, got {depth!r}")
        canon = self._resolve_route_symbol(symbol)
        bounded = min(depth, 50)

        if self.is_remote_backend:
            self._require_remote_credentials("get_orderbook")
            resp = self._call_remote_read(
                "orderbook_unavailable",
                lambda: self._feed.get_infoprice(canon),
            )
            payload = self._unwrap_remote_payload(resp, reason="orderbook_unavailable")
            ob = SaxoOrderBookData(payload, canon, self._market_type, has_been_json_encoded=True)
            bids, asks = ob.extract_decimal_levels()
            bids = bids[:bounded]
            asks = asks[:bounded]
            if bids and asks and bids[0][0] >= asks[0][0]:
                raise SnapshotUnavailableError(
                    self.descriptor.route_key, f"crossed_orderbook:{canon}"
                )
            snap = OrderBookSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                bids=bids,
                asks=asks,
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._books, canon, snap)
            return snap

        with self._lock:
            seeded = self._books.get(canon)
        if seeded is not None:
            return OrderBookSnapshot(
                route=seeded.route,
                symbol=seeded.symbol,
                bids=seeded.bids[:bounded],
                asks=seeded.asks[:bounded],
                sequence=seeded.sequence,
                observed_at_utc=seeded.observed_at_utc,
            )
        tk = self.get_ticker(canon)
        return OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=((tk.bid_price, tk.bid_size or Decimal("10")),) if tk.bid_price else (),
            asks=((tk.ask_price, tk.ask_size or Decimal("10")),) if tk.ask_price else (),
            observed_at_utc=tk.observed_at_utc,
        )

    def get_bars(
        self,
        symbol: str,
        timeframe: str,
        *,
        limit: int = 100,
    ) -> tuple[BarSnapshot, ...]:
        self._ensure_open()
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ContractError(f"[SAXO] limit must be a positive integer, got {limit!r}")
        canon = self._resolve_route_symbol(symbol)
        resolve_saxo_chart_horizon(timeframe)

        if self.is_remote_backend:
            self._require_remote_credentials("get_bars")
            resp = self._call_remote_read(
                "bars_unavailable",
                lambda: self._feed.get_charts(canon, timeframe, count=limit),
            )
            payload = self._unwrap_remote_payload(resp, reason="bars_unavailable")
            bars = project_saxo_bar_snapshots(
                payload,
                route=self.descriptor.route_key,
                symbol=canon,
                timeframe=str(timeframe),
            )
            sliced = bars[-min(limit, 1200) :]
            with self._lock:
                self._cache_put_locked(self._bars, (canon, str(timeframe).strip()), sliced)
            return sliced

        with self._lock:
            seeded = self._bars.get((canon, str(timeframe).strip()))
        if seeded is not None:
            return seeded[-min(limit, 1200) :]
        return ()

    def fetch_balances(self, account_id: str) -> tuple[BalanceSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_balances")
            resp = self._call_remote_read("balances_unavailable", self._feed.get_balances)
            payload = self._unwrap_remote_payload(resp, reason="balances_unavailable")
            metrics = extract_saxo_balance_metrics(payload)
            return (
                BalanceSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    currency=str(metrics["currency"]),
                    total=metrics["total_value"],
                    available=metrics["available_margin"],
                    locked=metrics["locked_total"],
                    observed_at_utc=datetime.now(UTC),
                    venue_extensions={
                        "exchange": "SAXO",
                        "environment": self._environment,
                        "execution_backend": self._active_backend,
                        "cash_balance": str(metrics["cash_balance"]),
                        "cash_available_for_trading": str(metrics["cash_available"]),
                        "margin_used_by_open_positions": str(metrics["used_margin"]),
                        "unrealized_pnl": str(metrics["unrealized_pnl"]),
                        "unrealized_positions_value": str(metrics["unrealized_positions_value"]),
                    },
                ),
            )

        with self._lock:
            p_metrics = self._compute_paper_account_metrics_locked(account_id)
        return (
            BalanceSnapshot(
                route=self.descriptor.route_key,
                account_id=account_id,
                currency=self._paper_currency,
                total=p_metrics["total_equity"],
                available=p_metrics["free"],
                locked=p_metrics["locked_total"],
                observed_at_utc=datetime.now(UTC),
                venue_extensions={
                    "exchange": "SAXO",
                    "environment": "simulation",
                    "execution_backend": "local_paper",
                    "simulated": True,
                    "order_locked": str(p_metrics["order_locked"]),
                    "margin_used_by_open_positions": str(p_metrics["position_margin"]),
                    "unrealized_pnl": str(p_metrics["unrealized_pnl"]),
                    "unrealized_positions_value": str(p_metrics["positions_equity"]),
                },
            ),
        )

    def get_account_summary(self, account_id: str) -> AccountSummary:
        self._ensure_open()
        balances = self.fetch_balances(account_id)
        bal0 = balances[0]
        unrl = to_decimal(bal0.venue_extensions.get("unrealized_pnl"), "0")
        used = to_decimal(
            bal0.venue_extensions.get("margin_used_by_open_positions"),
            str(bal0.locked),
        )
        ext: dict[str, Any] = {
            "exchange": "SAXO",
            "environment": self._environment,
            "execution_backend": self._active_backend,
            "unrealized_pnl": str(unrl),
        }
        if self._active_backend == "local_paper":
            ext["simulated"] = True
        return AccountSummary(
            route=self.descriptor.route_key,
            account_id=account_id,
            valuation_currency=bal0.currency,
            equity=bal0.total,
            available_margin=bal0.available,
            used_margin=used,
            observed_at_utc=bal0.observed_at_utc,
            venue_extensions=ext,
        )

    def fetch_positions(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_positions")
            resp = self._call_remote_read("positions_unavailable", self._feed.get_positions)
            payload = self._unwrap_remote_payload(resp, reason="positions_unavailable")
            raw_data = payload.get("Data")
            if raw_data is None:
                return ()
            if not isinstance(raw_data, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "positions_malformed")
            now_utc = datetime.now(UTC)
            out: list[PositionSnapshot] = []
            for row in raw_data:
                if not isinstance(row, Mapping):
                    continue
                base = as_mapping(row.get("PositionBase"), fallback=row)
                view = as_mapping(row.get("PositionView"))
                disp = as_mapping(row.get("DisplayAndFormat"))
                resolved_pair = _try_resolve_canonical_uic(base.get("AssetType"), base.get("Uic"))
                if resolved_pair is None:
                    continue
                norm_at, canon = resolved_pair
                if not self._belongs_to_route(norm_at):
                    continue
                if disp.get("Symbol"):
                    self._feed.register_display_symbol(str(disp["Symbol"]), canon)

                amt = to_decimal(base.get("Amount"), "0")
                if amt == Decimal("0"):
                    continue
                side: Literal["LONG", "SHORT"] = "LONG" if amt > Decimal("0") else "SHORT"
                open_px = to_decimal(base.get("OpenPrice"), "0")
                cur_px = to_decimal(view.get("CurrentPrice"), "0")
                pnl_raw = (
                    view.get("ProfitLossOnTrade")
                    if view.get("ProfitLossOnTrade") is not None
                    else view.get("ProfitLossOnTradeInBaseCurrency")
                )
                pnl_dec = to_decimal(pnl_raw, "0") if pnl_raw is not None else None
                out.append(
                    PositionSnapshot(
                        route=self.descriptor.route_key,
                        account_id=account_id,
                        symbol=canon,
                        position_side=side,
                        quantity=abs(amt),
                        quantity_unit=default_quantity_unit_for_asset_type(
                            norm_at, market_type=self._market_type
                        ),
                        avg_entry_price=open_px if open_px > Decimal("0") else None,
                        mark_price=cur_px if cur_px > Decimal("0") else None,
                        unrealized_pnl=pnl_dec,
                        observed_at_utc=now_utc,
                        venue_extensions={
                            "exchange": "SAXO",
                            "position_id": str(row.get("PositionId") or ""),
                            "net_position_id": str(row.get("NetPositionId") or ""),
                            "saxo_asset_type": norm_at,
                            "account_key": str(base.get("AccountKey") or ""),
                        },
                    )
                )
            return tuple(out)

        with self._lock:
            return tuple(p for p in self._paper_positions.values() if p.account_id == account_id)

    def fetch_net_positions(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        """Fetch aggregated net positions via `GET /port/v1/netpositions` or `/netpositions/me`."""
        self._ensure_open()
        if not self.is_remote_backend:
            return self.fetch_positions(account_id)
        self._require_remote_credentials("fetch_net_positions")
        resp = self._call_remote_read("netpositions_unavailable", self._feed.get_netpositions)
        payload = self._unwrap_remote_payload(resp, reason="netpositions_unavailable")
        raw_data = payload.get("Data")
        if raw_data is None:
            return ()
        if not isinstance(raw_data, list):
            raise SnapshotUnavailableError(self.descriptor.route_key, "netpositions_malformed")
        now_utc = datetime.now(UTC)
        out: list[PositionSnapshot] = []
        for row in raw_data:
            if not isinstance(row, Mapping):
                continue
            base = as_mapping(row.get("NetPositionBase"), fallback=row)
            view = as_mapping(row.get("NetPositionView"))
            resolved_pair = _try_resolve_canonical_uic(base.get("AssetType"), base.get("Uic"))
            if resolved_pair is None:
                continue
            norm_at, canon = resolved_pair
            if not self._belongs_to_route(norm_at):
                continue
            amt = to_decimal(base.get("Amount"), "0")
            if amt == Decimal("0"):
                continue
            side: Literal["LONG", "SHORT"] = "LONG" if amt > Decimal("0") else "SHORT"
            avg_px = to_decimal(view.get("AverageOpenPrice", base.get("OpenPrice")), "0")
            cur_px = to_decimal(view.get("CurrentPrice"), "0")
            pnl_dec = to_decimal(view.get("ProfitLossOnTrade"), "0")
            out.append(
                PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    position_side=side,
                    quantity=abs(amt),
                    quantity_unit=default_quantity_unit_for_asset_type(
                        norm_at, market_type=self._market_type
                    ),
                    avg_entry_price=avg_px if avg_px > Decimal("0") else None,
                    mark_price=cur_px if cur_px > Decimal("0") else None,
                    unrealized_pnl=pnl_dec,
                    observed_at_utc=now_utc,
                    venue_extensions={
                        "exchange": "SAXO",
                        "net_position_id": str(row.get("NetPositionId") or ""),
                        "saxo_asset_type": norm_at,
                    },
                )
            )
        return tuple(out)

    def fetch_open_orders(self, account_id: str) -> tuple[OrderSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_open_orders")
            resp = self._call_remote_read(
                "open_orders_unavailable", self._feed.get_open_orders_portfolio
            )
            payload = self._unwrap_remote_payload(resp, reason="open_orders_unavailable")
            raw_data = payload.get("Data")
            if raw_data is None:
                return ()
            if not isinstance(raw_data, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "open_orders_malformed")
            default_fb = "FxSpot:21" if self._market_type == "FX" else "Stock:211"
            active: list[OrderSnapshot] = []
            for row in raw_data:
                if not isinstance(row, Mapping):
                    continue
                row_pair = _try_resolve_canonical_uic(row.get("AssetType"), row.get("Uic"))
                if row_pair is not None and not self._belongs_to_route(row_pair[0]):
                    continue
                oid = str(row.get("OrderId") or "").strip()
                ext_ref = str(row.get("ExternalReference") or "").strip() or None
                coid = self._direct_writer.lookup_client_order_id(oid, external_reference=ext_ref)
                strat = self._direct_writer.lookup_strategy_id(oid)
                snap = project_saxo_order_snapshot(
                    row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=default_fb,
                    fallback_order_id=oid,
                    client_order_id=coid,
                    strategy_id=strat,
                )
                if oid:
                    self._direct_writer._record_tracked_order(
                        oid_str=oid,
                        coid_str=coid or oid,
                        snap=snap,
                        strategy_id=strat,
                    )
                if snap.status in {
                    OrderLifecycleStatus.SUBMITTED,
                    OrderLifecycleStatus.OPEN,
                    OrderLifecycleStatus.PARTIALLY_FILLED,
                }:
                    active.append(snap)
            return tuple(active)

        with self._lock:
            return tuple(
                o
                for o in self._paper_orders.values()
                if o.account_id == account_id and o.status in ACTIVE_PAPER_STATUSES
            )

    def fetch_fills(
        self,
        account_id: str,
        *,
        cursor: str | None = None,
    ) -> tuple[tuple[FillSnapshot, ...], str | None]:
        self._ensure_open()
        cur_ms, cur_fid = parse_saxo_fills_cursor(cursor)

        if self.is_remote_backend:
            self._require_remote_credentials("fetch_fills")
            resp = self._call_remote_read(
                "fills_unavailable",
                lambda: self._feed.get_order_activities(status="Fill,FinalFill"),
            )
            payload = self._unwrap_remote_payload(resp, reason="fills_unavailable")
            raw_data = payload.get("Data")
            if raw_data is None:
                return (), cursor
            if not isinstance(raw_data, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "fills_malformed")
            matching: list[tuple[int, FillSnapshot]] = []
            for row in raw_data:
                if not isinstance(row, Mapping):
                    continue
                st_str = str(row.get("Status") or "").strip()
                if st_str and st_str not in {"Fill", "FinalFill"}:
                    continue
                resolved_pair = _try_resolve_canonical_uic(row.get("AssetType"), row.get("Uic"))
                if resolved_pair is None:
                    continue
                norm_at, canon = resolved_pair
                if not self._belongs_to_route(norm_at):
                    continue
                fid = str(row.get("LogId") or row.get("FillId") or "").strip()
                oid = str(row.get("OrderId") or "").strip()
                if not fid or not oid:
                    continue
                px_raw = (
                    row.get("ExecutionPrice")
                    if row.get("ExecutionPrice") is not None
                    else (
                        row.get("AveragePrice")
                        if row.get("AveragePrice") is not None
                        else row.get("Price")
                    )
                )
                qty_raw = (
                    row.get("FillAmount")
                    if row.get("FillAmount") is not None
                    else row.get("Amount")
                )
                px = to_decimal(px_raw, "0")
                qty = to_decimal(qty_raw, "0")
                if px <= Decimal("0") or qty <= Decimal("0"):
                    continue
                ts_utc = parse_saxo_timestamp_utc(row.get("ActivityTime"))
                exec_ms = int(ts_utc.timestamp() * 1000)
                if not is_fill_after_cursor(
                    exec_ms=exec_ms, fill_id=fid, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    continue
                side = (
                    OrderSide.SELL
                    if str(row.get("BuySell") or "").strip().upper() == "SELL"
                    else OrderSide.BUY
                )
                ext_ref = str(row.get("ExternalReference") or "").strip() or None
                coid = self._direct_writer.lookup_client_order_id(oid, external_reference=ext_ref)
                strat = self._direct_writer.lookup_strategy_id(oid)
                disp = as_mapping(row.get("DisplayAndFormat"))
                fee_ccy = str(disp.get("Currency") or row.get("Currency") or "USD")
                fee_dec = to_decimal(row.get("Commission"), "0")
                snap = FillSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    fill_id=fid,
                    order_id=oid,
                    client_order_id=coid,
                    side=side,
                    price=px,
                    quantity=qty,
                    quantity_unit=default_quantity_unit_for_asset_type(
                        norm_at, market_type=self._market_type
                    ),
                    fee=fee_dec,
                    fee_currency=fee_ccy,
                    strategy_id=strat,
                    occurred_at_utc=ts_utc,
                    venue_extensions={
                        "exchange": "SAXO",
                        "saxo_asset_type": norm_at,
                        "position_id": str(row.get("PositionId") or ""),
                        "log_status": st_str or "Fill",
                    },
                )
                matching.append((exec_ms, snap))

            matching.sort(key=lambda it: (it[0], natural_fill_id_key(it[1].fill_id)))
            fills_out = tuple(it[1] for it in matching)
            next_cur = f"{matching[-1][0]}:{matching[-1][1].fill_id}" if matching else cursor
            return fills_out, next_cur

        with self._lock:
            paper_matching: list[tuple[int, FillSnapshot]] = []
            for f in self._paper_fills:
                if f.account_id != account_id:
                    continue
                ms = int(f.occurred_at_utc.timestamp() * 1000)
                if is_fill_after_cursor(
                    exec_ms=ms, fill_id=f.fill_id, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    paper_matching.append((ms, f))
        paper_matching.sort(key=lambda it: (it[0], natural_fill_id_key(it[1].fill_id)))
        out_p = tuple(it[1] for it in paper_matching)
        next_p = (
            f"{paper_matching[-1][0]}:{paper_matching[-1][1].fill_id}" if paper_matching else cursor
        )
        return out_p, next_p

    def get_order(
        self,
        account_id: str,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderSnapshot | None:
        self._ensure_open()
        canon = self._resolve_route_symbol(symbol)
        oid_clean = (
            str(order_id).strip() if order_id is not None and str(order_id).strip() else None
        )
        coid_clean = (
            client_order_id.strip()
            if client_order_id is not None and client_order_id.strip()
            else None
        )
        if oid_clean is None and coid_clean is None:
            return None

        if self.is_remote_backend:
            self._require_remote_credentials("get_order")
            resolved_oid = oid_clean or (
                self._direct_writer.lookup_venue_order_id(coid_clean, account_id=account_id)
                if coid_clean
                else None
            )
            if resolved_oid is not None and self._feed.client_key:
                with contextlib.suppress(ContractError, TypeError, ValueError, KeyError):
                    try:
                        det_resp = self._feed.get_order_detail(resolved_oid)
                    except RequestFailedError as rf_exc:
                        det_resp = None
                        if getattr(rf_exc, "status_code", None) != 404:
                            safe_err = redact_saxo_sensitive_data(
                                str(rf_exc), self._feed.credential_binding
                            )
                            raise SnapshotUnavailableError(
                                self.descriptor.route_key,
                                f"order_detail_unavailable: {safe_err}",
                            ) from None
                    if det_resp is not None:
                        det_raw = det_resp.get_input_data()
                        if isinstance(det_raw, Mapping) and is_saxo_payload_success(det_raw):
                            rows = det_raw.get("Data")
                            target_row = (
                                rows[0]
                                if isinstance(rows, list) and rows and isinstance(rows[0], Mapping)
                                else (det_raw if det_raw.get("OrderId") else None)
                            )
                            if target_row is not None:
                                coid = coid_clean or self._direct_writer.lookup_client_order_id(
                                    resolved_oid,
                                    external_reference=str(
                                        target_row.get("ExternalReference") or ""
                                    ).strip()
                                    or None,
                                )
                                strat = self._direct_writer.lookup_strategy_id(resolved_oid)
                                snap = project_saxo_order_snapshot(
                                    target_row,
                                    route=self.descriptor.route_key,
                                    account_id=account_id,
                                    codec=self._codec,
                                    symbol_fallback=canon,
                                    fallback_order_id=resolved_oid,
                                    client_order_id=coid,
                                    strategy_id=strat,
                                )
                                return snap if snap.symbol == canon else None

            # Scan `/port/v1/orders` by `OrderId` or `ExternalReference`
            list_resp = self._call_remote_read(
                "open_orders_unavailable", self._feed.get_open_orders_portfolio
            )
            list_payload = self._unwrap_remote_payload(list_resp, reason="open_orders_unavailable")
            rows = list_payload.get("Data")
            if isinstance(rows, list):
                for row in rows:
                    if not isinstance(row, Mapping):
                        continue
                    r_oid = str(row.get("OrderId") or "").strip()
                    r_ref = str(row.get("ExternalReference") or "").strip()
                    oid_match = resolved_oid is not None and r_oid == resolved_oid
                    ref_match = coid_clean is not None and r_ref == coid_clean
                    if oid_match or ref_match:
                        snap = project_saxo_order_snapshot(
                            row,
                            route=self.descriptor.route_key,
                            account_id=account_id,
                            codec=self._codec,
                            symbol_fallback=canon,
                            fallback_order_id=r_oid,
                            client_order_id=coid_clean or (r_ref or None),
                        )
                        if snap.symbol == canon:
                            return snap

            reconciled = self._reconcile_order_from_activities(
                account_id=account_id,
                canon=canon,
                resolved_oid=resolved_oid,
                coid_clean=coid_clean,
            )
            if reconciled is not None:
                return reconciled

            tracked = self._direct_writer.lookup_tracked_order(
                order_id=resolved_oid,
                client_order_id=coid_clean,
                account_id=account_id,
            )
            if tracked is not None and tracked.symbol == canon:
                return tracked
            return None

        with self._lock:
            oid = (
                oid_clean
                if oid_clean is not None
                else self._paper_order_id_by_coid.get((account_id, coid_clean or ""))
            )
            cand = self._paper_orders.get(oid or "")
            if cand is not None and cand.account_id == account_id and cand.symbol == canon:
                return cand
        return None

    def _reconcile_order_from_activities(
        self,
        *,
        account_id: str,
        canon: str,
        resolved_oid: str | None,
        coid_clean: str | None,
    ) -> OrderSnapshot | None:
        """Reconcile terminal filled/cancelled/expired order from `/cs/v1/audit/orderactivities`."""
        with contextlib.suppress(Exception):
            act_resp = self._feed.get_order_activities(order_id=resolved_oid, status="")
            act_raw = act_resp.get_input_data()
            if not isinstance(act_raw, Mapping) or not is_saxo_payload_success(act_raw):
                return None
            act_rows = act_raw.get("Data")
            if not isinstance(act_rows, list) or not act_rows:
                return None

            matched_rows: list[Mapping[str, Any]] = []
            for row in act_rows:
                if not isinstance(row, Mapping):
                    continue
                r_oid = str(row.get("OrderId") or "").strip()
                r_ref = str(row.get("ExternalReference") or "").strip()
                if (resolved_oid and r_oid == resolved_oid) or (coid_clean and r_ref == coid_clean):
                    matched_rows.append(row)
            if not matched_rows:
                return None

            target_oid = str(matched_rows[-1].get("OrderId") or resolved_oid or "").strip()
            if target_oid:
                matched_rows = [
                    r
                    for r in act_rows
                    if isinstance(r, Mapping) and str(r.get("OrderId") or "").strip() == target_oid
                ] or matched_rows

            matched_rows.sort(
                key=lambda r: (
                    parse_saxo_timestamp_utc(r.get("ActivityTime")),
                    natural_fill_id_key(str(r.get("LogId") or "")),
                )
            )
            latest = matched_rows[-1]
            sum_fills = Decimal("0")
            notional_fills = Decimal("0")
            max_cum_filled = Decimal("0")
            for r in matched_rows:
                cum_dec = to_decimal(r.get("FilledAmount"), "0")
                if cum_dec > max_cum_filled:
                    max_cum_filled = cum_dec
                st = str(r.get("Status") or "").strip()
                if st in {"Fill", "FinalFill"}:
                    f_qty = to_decimal(
                        r.get("FillAmount")
                        if r.get("FillAmount") is not None
                        else r.get("Amount"),
                        "0",
                    )
                    f_px = to_decimal(
                        r.get("ExecutionPrice")
                        if r.get("ExecutionPrice") is not None
                        else r.get("AveragePrice"),
                        "0",
                    )
                    if f_qty > Decimal("0"):
                        sum_fills += f_qty
                        if f_px > Decimal("0"):
                            notional_fills += f_qty * f_px

            filled_qty = max(max_cum_filled, sum_fills)
            avg_px: Decimal | None = None
            if latest.get("AveragePrice") not in (None, ""):
                ap = to_decimal(latest.get("AveragePrice"), "0")
                if ap > Decimal("0"):
                    avg_px = ap
            if avg_px is None and sum_fills > Decimal("0") and notional_fills > Decimal("0"):
                avg_px = notional_fills / sum_fills

            orig_qty = to_decimal(latest.get("Amount"), "0")
            if orig_qty < filled_qty:
                orig_qty = filled_qty
            latest_st = str(latest.get("Status") or "").strip().upper()
            force_st: OrderLifecycleStatus | None = None
            if latest_st == "FILL":
                force_st = (
                    OrderLifecycleStatus.FILLED
                    if (orig_qty > Decimal("0") and filled_qty >= orig_qty)
                    else OrderLifecycleStatus.PARTIALLY_FILLED
                )

            ext_ref = str(latest.get("ExternalReference") or "").strip() or None
            coid = coid_clean or self._direct_writer.lookup_client_order_id(
                target_oid, external_reference=ext_ref
            )
            strat = self._direct_writer.lookup_strategy_id(target_oid)
            snap = project_saxo_order_snapshot(
                latest,
                route=self.descriptor.route_key,
                account_id=account_id,
                codec=self._codec,
                symbol_fallback=canon,
                fallback_order_id=target_oid,
                client_order_id=coid,
                strategy_id=strat,
                fallback_qty=orig_qty,
                fallback_filled_qty=filled_qty,
                fallback_avg_fill_price=avg_px,
                force_status=force_st,
            )
            return snap if snap.symbol == canon else None
        return None

    def export_hot_state(self) -> dict[str, Any]:
        with self._lock:
            return {
                "route": self.descriptor.route_key,
                "account_id": self._account_id,
                "environment": self._environment,
                "execution_backend": self._active_backend,
                "rest_base_url": self._feed.get_environment_info()["rest_base_url"],
                "streaming_ws_url": self._feed.get_environment_info()["streaming_ws_url"],
                "write_enabled": self._write_enabled,
                "subscribed_symbols": sorted(self._subscribed),
            }

    def raw_target(self) -> object:
        return self._feed

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        if self._owns_feed:
            self._feed.disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()


def create_saxo_live_route_driver(
    *,
    manifest: VenuePluginManifest,
    descriptor: RouteDescriptor,
    route_config: Any = None,
    allow_keyring: bool = False,
    event_sink: Callable[..., Any] | None = None,
) -> SaxoLiveRouteDriver:
    """Factory bound to `RouteDescriptor.route_driver_ref` for `SAXO___STK` & `SAXO___FX`."""
    return SaxoLiveRouteDriver(
        manifest=manifest,
        descriptor=descriptor,
        route_config=route_config,
        allow_keyring=allow_keyring,
        event_sink=event_sink,
    )
