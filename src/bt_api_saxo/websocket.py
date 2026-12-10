"""Official Saxo Bank OpenAPI Binary WebSocket Streaming client (`MarketStreamPort`).

Grounded 1-to-1 in official Saxo Bank OpenAPI Streaming documentation & Feb 2025 release notes:
- `https://www.developer.saxo/openapi/learn/streaming`
- `https://www.developer.saxo/openapi/releasenotes/completed-planned-changes`

Uses `SIM_STREAMING_WS_URL` / `LIVE_STREAMING_WS_URL` and `SIM_STREAMING_AUTH_URL` /
`LIVE_STREAMING_AUTH_URL` resolved via `bt_api_saxo.environment.resolve_endpoint_profile`
(superseding the legacy `streaming` subdomain deprecated after December 6, 2025).

Binary Frame Layout (Little-Endian):
- Bytes `0..7`   (`uint64`, `<Q`): `message_id` (passed as `messageId` query param on reconnect)
- Bytes `8..9`   (`uint16`, `<H`): `reserved` (`0x0000`, ignored by client)
- Byte  `10`     (`uint8`,  `B` ): `ref_id_size` (`N`)
- Bytes `11..11+N` (ASCII bytes):  `reference_id` (subscription ReferenceId or `_heartbeat` /
  `_disconnect` / `_resetsubscriptions`)
- Byte  `11+N`   (`uint8`,  `B` ): `payload_format` (`0` = UTF-8 JSON, `1` = Protobuf)
- Bytes `12+N..16+N` (`uint32`, `<I`): `payload_size` (`M`)
- Bytes `16+N..16+N+M`: `payload` bytes
"""

from __future__ import annotations

import contextlib
import json
import struct
import threading
import time
import urllib.parse
import uuid
from collections import OrderedDict, deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
from bt_api_base.contracts.envelopes import EventPage, StreamEventEnvelope, StreamGapNotice
from bt_api_base.contracts.errors import (
    ConsumerCapacityExceededError,
    ContractError,
    MalformedPayloadError,
)
from bt_api_base.contracts.models import (
    BalanceSnapshot,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    QuantityUnit,
    TickerSnapshot,
)
from bt_api_base.contracts.ports import MarketStreamPort

from bt_api_saxo.auth import build_saxo_bearer_headers
from bt_api_saxo.containers import (
    SaxoOrderBookData,
    SaxoTickerData,
    as_mapping,
    extract_saxo_balance_metrics,
)
from bt_api_saxo.environment import (
    SaxoEndpointProfile,
    SaxoEnvironment,
    parse_saxo_environment,
    resolve_endpoint_profile,
)
from bt_api_saxo.normalization import parse_saxo_timestamp_utc, to_decimal
from bt_api_saxo.symbol_codec import (
    SaxoSymbolCodec,
    default_quantity_unit_for_asset_type,
    ensure_symbol_matches_route,
    is_asset_type_allowed_for_route,
    normalize_saxo_asset_type,
)

PAYLOAD_FORMAT_JSON = 0
PAYLOAD_FORMAT_PROTOBUF = 1
DEFAULT_MAX_WS_FRAME_PAYLOAD_BYTES = 16 * 1024 * 1024

CONTROL_REF_HEARTBEAT = "_heartbeat"
CONTROL_REF_DISCONNECT = "_disconnect"
CONTROL_REF_RESET_SUBSCRIPTIONS = "_resetsubscriptions"

__all__ = [
    "CONTROL_REF_DISCONNECT",
    "CONTROL_REF_HEARTBEAT",
    "CONTROL_REF_RESET_SUBSCRIPTIONS",
    "DEFAULT_MAX_WS_FRAME_PAYLOAD_BYTES",
    "PAYLOAD_FORMAT_JSON",
    "PAYLOAD_FORMAT_PROTOBUF",
    "SaxoDecodedWsFrame",
    "SaxoMarketStream",
    "decode_saxo_ws_frames",
    "encode_saxo_ws_frame",
]


def _deep_copy_json_value(val: Any) -> Any:
    if isinstance(val, Mapping):
        return {
            str(k): _deep_copy_json_value(v)
            for k, v in val.items()
            if str(k) != "__meta_deleted"
        }
    if isinstance(val, list):
        return [_deep_copy_json_value(item) for item in val]
    return val


def _deep_merge_dicts(base: Mapping[str, Any], delta: Mapping[str, Any]) -> dict[str, Any]:
    """Pure recursive copy-on-write merge for Saxo streaming JSON delta payloads."""
    merged: dict[str, Any] = {str(k): _deep_copy_json_value(v) for k, v in base.items()}
    for raw_k, val in delta.items():
        key = str(raw_k)
        if key == "__meta_deleted":
            continue
        if isinstance(val, Mapping):
            if val.get("__meta_deleted"):
                merged.pop(key, None)
                continue
            existing = merged.get(key)
            if isinstance(existing, Mapping):
                merged[key] = _deep_merge_dicts(existing, val)
            else:
                merged[key] = _deep_copy_json_value(val)
        else:
            merged[key] = _deep_copy_json_value(val)
    return merged


@dataclass(frozen=True, slots=True)
class SaxoDecodedWsFrame:
    """One decoded Saxo OpenAPI binary WebSocket frame."""

    message_id: int
    reference_id: str
    payload_format: int
    raw_payload: bytes
    json_payload: Any | None


def encode_saxo_ws_frame(
    *,
    message_id: int,
    reference_id: str,
    payload: Any,
    payload_format: int = PAYLOAD_FORMAT_JSON,
    reserved: int = 0,
) -> bytes:
    """Encode a Saxo OpenAPI binary WebSocket frame (for testing and mock stream servers)."""
    if (
        isinstance(message_id, bool)
        or not isinstance(message_id, int)
        or not (0 <= message_id <= 0xFFFFFFFFFFFFFFFF)
    ):
        raise ContractError("[SAXO] WebSocket message_id must be a uint64 integer (0..2^64-1)")
    if (
        isinstance(reserved, bool)
        or not isinstance(reserved, int)
        or not (0 <= reserved <= 0xFFFF)
    ):
        raise ContractError("[SAXO] WebSocket reserved field must be a uint16 integer (0..65535)")
    if isinstance(payload_format, bool) or payload_format not in {
        PAYLOAD_FORMAT_JSON,
        PAYLOAD_FORMAT_PROTOBUF,
    }:
        raise ContractError(f"[SAXO] Unsupported WebSocket payload_format={payload_format!r}")
    if not isinstance(reference_id, str) or any(
        ord(ch) < 0x20 or ord(ch) == 0x7F for ch in reference_id
    ):
        raise ContractError("[SAXO] WebSocket reference_id contains illegal characters")
    try:
        ref_bytes = reference_id.encode("ascii")
    except UnicodeEncodeError as exc:
        raise ContractError("[SAXO] WebSocket reference_id must be ASCII") from exc
    if not (1 <= len(ref_bytes) <= 255):
        raise ContractError("[SAXO] WebSocket reference_id length must be 1..255 ASCII bytes")
    if payload_format == PAYLOAD_FORMAT_JSON:
        if isinstance(payload, bytes):
            body_bytes = payload
        elif isinstance(payload, str):
            body_bytes = payload.encode("utf-8")
        else:
            body_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    elif isinstance(payload, bytes):
        body_bytes = payload
    else:
        raise ContractError("[SAXO] Protobuf payload_format=1 requires raw bytes")
    if len(body_bytes) > 0xFFFFFFFF:
        raise ContractError("[SAXO] WebSocket frame payload exceeds uint32 maximum")

    header = struct.pack("<QHB", message_id, reserved, len(ref_bytes))
    meta = struct.pack("<BI", payload_format, len(body_bytes))
    return header + ref_bytes + meta + body_bytes


def decode_saxo_ws_frames(
    buffer: bytes | bytearray | memoryview,
    *,
    max_frame_payload_bytes: int = DEFAULT_MAX_WS_FRAME_PAYLOAD_BYTES,
) -> tuple[SaxoDecodedWsFrame, ...]:
    """Decode one or more concatenated Saxo binary WebSocket frames from a binary WS message."""
    if max_frame_payload_bytes <= 0:
        raise ContractError("[SAXO] max_frame_payload_bytes must be > 0")
    mv = memoryview(buffer)
    total = len(mv)
    offset = 0
    frames: list[SaxoDecodedWsFrame] = []

    while offset < total:
        if offset + 11 > total:
            raise MalformedPayloadError(
                f"[SAXO] Truncated WebSocket binary header at byte {offset} (len={total})"
            )
        msg_id, _reserved, ref_len = struct.unpack_from("<QHB", mv, offset)
        offset += 11
        if ref_len == 0 or offset + ref_len + 5 > total:
            raise MalformedPayloadError(
                f"[SAXO] Truncated WebSocket reference_id/meta at byte {offset} (ref_len={ref_len})"
            )
        try:
            ref_id = bytes(mv[offset : offset + ref_len]).decode("ascii")
        except UnicodeDecodeError as exc:
            raise MalformedPayloadError("[SAXO] Non-ASCII WebSocket reference_id") from exc
        offset += ref_len

        payload_fmt, payload_len = struct.unpack_from("<BI", mv, offset)
        offset += 5
        if payload_len > max_frame_payload_bytes:
            raise MalformedPayloadError(
                f"[SAXO] WebSocket frame payload_len={payload_len} exceeds "
                f"max_frame_payload_bytes={max_frame_payload_bytes}"
            )
        if offset + payload_len > total:
            raise MalformedPayloadError(
                f"[SAXO] Truncated WebSocket payload: expected {payload_len} bytes, "
                f"remaining {total - offset}"
            )
        payload_bytes = bytes(mv[offset : offset + payload_len])
        offset += payload_len

        parsed_json: Any | None = None
        if payload_fmt == PAYLOAD_FORMAT_JSON and payload_len > 0:
            try:
                parsed_json = json.loads(payload_bytes.decode("utf-8"))
            except Exception as exc:
                raise MalformedPayloadError(
                    f"[SAXO] Malformed UTF-8 JSON in WebSocket frame ref={ref_id!r}: {exc}"
                ) from exc
        frames.append(
            SaxoDecodedWsFrame(
                message_id=msg_id,
                reference_id=ref_id,
                payload_format=payload_fmt,
                raw_payload=payload_bytes,
                json_payload=parsed_json,
            )
        )

    return tuple(frames)


class SaxoMarketStream(MarketStreamPort):
    """Protocol-compliant Saxo OpenAPI binary WebSocket stream (`MarketStreamPort`)."""

    def __init__(
        self,
        *,
        route: str = "SAXO___STK",
        account_id: str = "saxo-sim",
        environment: SaxoEnvironment | str = "simulation",
        access_token: str = "",
        context_id: str | None = None,
        custom_ws_url: str | None = None,
        max_queue_size: int = 4096,
        max_frame_payload_bytes: int = DEFAULT_MAX_WS_FRAME_PAYLOAD_BYTES,
        subscription_sender: Callable[[str, str], None] | None = None,
        reauth_transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.route = str(route or "SAXO___STK").strip().upper()
        self.account_id = str(account_id or "saxo-sim").strip()
        market_type = self.route.split("___", 1)[1] if "___" in self.route else "STK"
        self._market_type = "FX" if market_type == "FX" else "STK"
        self._codec = SaxoSymbolCodec(self._market_type)
        self._environment: SaxoEnvironment = parse_saxo_environment(str(environment))
        self._profile: SaxoEndpointProfile = resolve_endpoint_profile(
            self._environment, custom_ws_url=custom_ws_url
        )
        self._access_token = str(access_token or "").strip()
        self._context_id = (
            str(context_id).strip()
            if context_id and str(context_id).strip()
            else f"btapi-{uuid.uuid4().hex[:12]}"
        )
        self._max_queue_size = max(16, int(max_queue_size))
        self._max_frame_payload_bytes = max(1024, int(max_frame_payload_bytes))
        self._subscription_sender = subscription_sender
        self._reauth_transport = reauth_transport

        self._lock = threading.RLock()
        self._epoch = f"saxo-ws-{uuid.uuid4().hex[:12]}"
        self._running = False
        self._disconnected_by_server = False
        self._recovery_required = False
        self._session_generation = 1
        self._sequence = 0
        self._last_message_id: int | None = None
        self._last_heartbeat_monotonic: float = 0.0
        self._events: deque[StreamEventEnvelope] = deque()
        self._ref_seq: int = 0
        self._topic_by_ref: dict[str, str] = {}
        self._ref_by_topic: dict[str, str] = {}
        self._disabled_refs: set[str] = set()
        self._pending_reset_refs: set[str] = set()
        self._quote_state_by_ref: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._max_tracked_quote_refs: int = 1024
        self._ws_raw_orders_by_id: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._ws_orders_by_id: OrderedDict[str, OrderSnapshot] = OrderedDict()
        self._max_tracked_ws_orders: int = 4096
        self._ws_app: Any = None
        self._ws_thread: threading.Thread | None = None

    @property
    def context_id(self) -> str:
        return self._context_id

    @property
    def stream_epoch(self) -> str:
        with self._lock:
            return self._epoch

    @property
    def is_healthy(self) -> bool:
        with self._lock:
            return (
                self._running and not self._disconnected_by_server and not self._recovery_required
            )

    @property
    def last_message_id(self) -> int | None:
        with self._lock:
            return self._last_message_id

    @property
    def pending_reset_reference_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._pending_reset_refs))

    @property
    def permanently_disabled_reference_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._disabled_refs))

    def build_connect_url(self, *, include_last_message_id: bool = True) -> str:
        """Build official WebSocket connect URL with `contextId` (and optional `messageId`)."""
        params: list[tuple[str, str]] = [("contextId", self._context_id)]
        with self._lock:
            if include_last_message_id and self._last_message_id is not None:
                params.append(("messageId", str(self._last_message_id)))
        return f"{self._profile.streaming_ws_url}?{urllib.parse.urlencode(params)}"

    def build_reauthorize_url(self) -> str:
        """Build official Feb-2025 WebSocket `PUT .../authorize?contextid=...` URL."""
        query = urllib.parse.urlencode([("contextid", self._context_id)])
        return f"{self._profile.streaming_auth_url}?{query}"

    def reauthorize(self, new_access_token: str, *, timeout_sec: float = 10.0) -> int:
        """Send `PUT .../streaming/ws/authorize?contextid=...` with fresh Bearer token."""
        headers = build_saxo_bearer_headers(access_token=new_access_token)
        url = self.build_reauthorize_url()
        with httpx.Client(
            timeout=timeout_sec,
            follow_redirects=False,
            verify=True,
            transport=self._reauth_transport,
        ) as client:
            resp = client.put(url, headers=headers)
        if resp.status_code >= 400:
            raise ContractError(
                f"[SAXO] Streaming re-authorization failed with HTTP {resp.status_code}"
            )
        with self._lock:
            self._access_token = headers["Authorization"].split(" ", 1)[1]
            self._session_generation += 1
        return resp.status_code

    def start(self, *, connect_network: bool = False) -> None:
        """Start the stream lifecycle (opens background `websocket-client` only if requested)."""
        with self._lock:
            if self._running:
                return
            self._epoch = f"saxo-ws-{uuid.uuid4().hex[:12]}"
            self._running = True
            self._disconnected_by_server = False
            self._recovery_required = False
            self._last_heartbeat_monotonic = time.monotonic()

        if connect_network:
            self._start_network_socket()

    def _start_network_socket(self) -> None:
        try:
            import websocket  # type: ignore[import-untyped]
        except ImportError as exc:  # pragma: no cover
            raise ContractError(
                "[SAXO] Install optional dependency 'websocket-client>=1.6.0' for live WS"
            ) from exc

        headers = build_saxo_bearer_headers(access_token=self._access_token)
        ws_headers = [f"{k}: {v}" for k, v in headers.items()]
        url = self.build_connect_url()

        def _on_message(_ws: Any, data: Any) -> None:
            if isinstance(data, bytes | bytearray | memoryview):
                with contextlib.suppress(Exception):
                    self.ingest_binary_message(data)

        def _on_close(_ws: Any, _code: Any, _msg: Any) -> None:
            with self._lock:
                self._running = False

        app = websocket.WebSocketApp(
            url,
            header=ws_headers,
            on_message=_on_message,
            on_close=_on_close,
        )
        self._ws_app = app
        thread = threading.Thread(target=app.run_forever, name="saxo-ws", daemon=True)
        self._ws_thread = thread
        thread.start()

    def stop(self) -> None:
        with self._lock:
            self._running = False
            ws_app = self._ws_app
            self._ws_app = None
        if ws_app is not None:
            with contextlib.suppress(Exception):
                ws_app.close()

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        ack_timeout_sec: float = 5.0,
    ) -> tuple[str, ...]:
        """Register streaming topics (`quote:Stock:211`, `depth:FxSpot:21`, `orders`, etc.)."""
        del ack_timeout_sec
        accepted: list[str] = []
        to_dispatch: list[tuple[str, str]] = []
        with self._lock:
            if not self._running:
                raise ContractError("[SAXO] Cannot subscribe before SaxoMarketStream.start()")
            normalized_topics = [self._normalize_topic(raw_topic) for raw_topic in topics]
            for topic in normalized_topics:
                ref_id = self._ref_by_topic.get(topic)
                if ref_id is None:
                    self._ref_seq += 1
                    ref_id = f"ref_{self._ref_seq:04d}"
                    self._ref_by_topic[topic] = ref_id
                    self._topic_by_ref[ref_id] = topic
                    to_dispatch.append((topic, ref_id))
                accepted.append(topic)

        if self._subscription_sender is not None:
            for idx, (topic, ref_id) in enumerate(to_dispatch):
                try:
                    self._subscription_sender(topic, ref_id)
                except BaseException:
                    with self._lock:
                        for rb_topic, rb_ref in to_dispatch[idx:]:
                            if self._ref_by_topic.get(rb_topic) == rb_ref:
                                self._ref_by_topic.pop(rb_topic, None)
                            if self._topic_by_ref.get(rb_ref) == rb_topic:
                                self._topic_by_ref.pop(rb_ref, None)
                    raise
        return tuple(accepted)

    def reference_id_for_topic(self, topic: str) -> str | None:
        norm = self._normalize_topic(topic)
        with self._lock:
            return self._ref_by_topic.get(norm)

    def _normalize_topic(self, raw_topic: str) -> str:
        clean = str(raw_topic or "").strip()
        if not clean:
            raise ContractError("[SAXO] Subscription topic must not be empty")
        lower = clean.lower()
        if lower in {"orders", "positions", "balances"}:
            return lower
        if ":" in clean:
            prefix, rest = clean.split(":", 1)
            p_low = prefix.strip().lower()
            if p_low in {"quote", "ticker", "price", "depth", "orderbook"}:
                canon = self._codec.to_canonical_symbol(rest.strip())
                ensure_symbol_matches_route(self.route, canon)
                kind = "depth" if p_low in {"depth", "orderbook"} else "quote"
                return f"{kind}:{canon}"
        canon = self._codec.to_canonical_symbol(clean)
        ensure_symbol_matches_route(self.route, canon)
        return f"quote:{canon}"

    def _enqueue_locked(
        self,
        *,
        payload: object,
        dedup_key: str,
        coalesceable: bool,
    ) -> StreamEventEnvelope:
        if coalesceable and len(self._events) >= self._max_queue_size:
            for idx, existing in enumerate(self._events):
                if existing.coalesceable:
                    del self._events[idx]
                    break
        if len(self._events) >= self._max_queue_size:
            raise ConsumerCapacityExceededError(
                f"[{self.route}] Non-coalesceable Saxo stream buffer reached capacity "
                f"({self._max_queue_size})"
            )
        self._sequence += 1
        env = StreamEventEnvelope(
            route=self.route,
            account_id=self.account_id,
            strategy_scope=None,
            session_generation=self._session_generation,
            stream_epoch=self._epoch,
            sequence=self._sequence,
            dedup_key=dedup_key,
            payload=payload,
            coalesceable=coalesceable,
            occurred_at_utc=datetime.now(UTC),
        )
        self._events.append(env)
        return env

    def ingest_binary_message(
        self,
        raw_bytes: bytes | bytearray | memoryview,
    ) -> tuple[SaxoDecodedWsFrame, ...]:
        """Decode binary WebSocket message, process control frames, and enqueue L0 envelopes."""
        frames = decode_saxo_ws_frames(
            raw_bytes,
            max_frame_payload_bytes=self._max_frame_payload_bytes,
        )
        with self._lock:
            for frame in frames:
                self._last_message_id = frame.message_id
                self._process_frame_locked(frame)
        return frames

    def _process_frame_locked(self, frame: SaxoDecodedWsFrame) -> None:
        ref = frame.reference_id
        data = frame.json_payload

        if ref == CONTROL_REF_HEARTBEAT:
            self._last_heartbeat_monotonic = time.monotonic()
            if isinstance(data, list):
                for item in data:
                    if isinstance(item, Mapping) and isinstance(item.get("Heartbeats"), list):
                        for hb in item["Heartbeats"]:
                            if (
                                isinstance(hb, Mapping)
                                and hb.get("Reason") == "SubscriptionPermanentlyDisabled"
                                and hb.get("OriginatingReferenceId")
                            ):
                                dis_ref = str(hb["OriginatingReferenceId"])
                                self._disabled_refs.add(dis_ref)
                                self._quote_state_by_ref.pop(dis_ref, None)
            return

        if ref == CONTROL_REF_DISCONNECT:
            self._disconnected_by_server = True
            self._recovery_required = True
            self._running = False
            gap = StreamGapNotice(
                route=self.route,
                stream_epoch=self._epoch,
                expected_sequence=self._sequence + 1,
                observed_sequence=self._sequence + 1,
                recovery_required=True,
                reason="server_disconnect",
            )
            self._enqueue_locked(
                payload=gap,
                dedup_key=f"disconnect:{frame.message_id}",
                coalesceable=False,
            )
            return

        if ref == CONTROL_REF_RESET_SUBSCRIPTIONS:
            targets: list[str] = []
            items = (
                data if isinstance(data, list) else ([data] if isinstance(data, Mapping) else [])
            )
            for item in items:
                if isinstance(item, Mapping) and isinstance(item.get("TargetReferenceIds"), list):
                    targets.extend(str(t) for t in item["TargetReferenceIds"] if t)
            if not targets:
                targets = list(self._topic_by_ref.keys())
            self._pending_reset_refs.update(targets)
            for t_ref in targets:
                self._quote_state_by_ref.pop(t_ref, None)
            if any(
                self._topic_by_ref.get(t) in {"orders", "positions", "balances"} for t in targets
            ):
                self._recovery_required = True
                gap = StreamGapNotice(
                    route=self.route,
                    stream_epoch=self._epoch,
                    expected_sequence=self._sequence + 1,
                    observed_sequence=self._sequence + 1,
                    recovery_required=True,
                    reason="reset_subscriptions",
                )
                self._enqueue_locked(
                    payload=gap,
                    dedup_key=f"reset:{frame.message_id}",
                    coalesceable=False,
                )
            return

        if frame.payload_format != PAYLOAD_FORMAT_JSON or data is None:
            return

        topic = self._topic_by_ref.get(ref, ref)
        if topic.startswith("quote:") or topic.startswith("depth:"):
            kind, canon = topic.split(":", 1)
            merged = self._merge_quote_delta_locked(ref, data)
            if kind == "depth":
                ob = SaxoOrderBookData(merged, canon, has_been_json_encoded=True)
                bids, asks = ob.extract_decimal_levels()
                snap_ob = OrderBookSnapshot(
                    route=self.route,
                    symbol=canon,
                    bids=bids,
                    asks=asks,
                    sequence=frame.message_id,
                    observed_at_utc=datetime.now(UTC),
                )
                self._enqueue_locked(
                    payload=snap_ob,
                    dedup_key=f"depth:{canon}:{frame.message_id}",
                    coalesceable=True,
                )
            else:
                tk = SaxoTickerData(merged, canon, has_been_json_encoded=True)
                decs = tk.extract_decimals()
                snap_tk = TickerSnapshot(
                    route=self.route,
                    symbol=canon,
                    last_price=decs["last_price"],
                    bid_price=decs["bid_price"],
                    ask_price=decs["ask_price"],
                    bid_size=decs["bid_size"],
                    ask_size=decs["ask_size"],
                    observed_at_utc=datetime.now(UTC),
                )
                self._enqueue_locked(
                    payload=snap_tk,
                    dedup_key=f"quote:{canon}:{frame.message_id}",
                    coalesceable=True,
                )
            return

        if topic == "balances" and isinstance(data, Mapping):
            metrics = extract_saxo_balance_metrics(data)
            bal = BalanceSnapshot(
                route=self.route,
                account_id=self.account_id,
                currency=str(metrics["currency"]),
                total=metrics["total_value"],
                available=metrics["available_margin"],
                locked=metrics["locked_total"],
                observed_at_utc=datetime.now(UTC),
            )
            self._enqueue_locked(
                payload=bal,
                dedup_key=f"balance:{frame.message_id}",
                coalesceable=False,
            )
            return

        if topic == "orders":
            rows = data if isinstance(data, list) else ([data] if isinstance(data, Mapping) else [])
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                oid_raw = str(row.get("OrderId") or "").strip()
                if row.get("__meta_deleted"):
                    if oid_raw:
                        self._ws_raw_orders_by_id.pop(oid_raw, None)
                        prev = self._ws_orders_by_id.pop(oid_raw, None)
                        if prev is None and row.get("AssetType") is not None:
                            try:
                                del_at = normalize_saxo_asset_type(str(row["AssetType"]))
                            except ContractError:
                                continue
                            if not is_asset_type_allowed_for_route(self.route, del_at):
                                continue
                        del_snap = self._build_deleted_ws_order_locked(oid_raw, row, prev)
                        self._enqueue_locked(
                            payload=del_snap,
                            dedup_key=f"order_del:{oid_raw}:{frame.message_id}",
                            coalesceable=False,
                        )
                    continue
                effective_row: Mapping[str, Any] = row
                if oid_raw:
                    prev_raw = self._ws_raw_orders_by_id.get(oid_raw, {})
                    merged_raw = _deep_merge_dicts(prev_raw, row)
                    self._ws_raw_orders_by_id[oid_raw] = merged_raw
                    self._ws_raw_orders_by_id.move_to_end(oid_raw)
                    while len(self._ws_raw_orders_by_id) > self._max_tracked_ws_orders:
                        self._ws_raw_orders_by_id.popitem(last=False)
                    effective_row = merged_raw
                ord_snap = self._project_ws_order(effective_row)
                if ord_snap is not None:
                    self._ws_orders_by_id[ord_snap.order_id] = ord_snap
                    self._ws_orders_by_id.move_to_end(ord_snap.order_id)
                    while len(self._ws_orders_by_id) > self._max_tracked_ws_orders:
                        self._ws_orders_by_id.popitem(last=False)
                    self._enqueue_locked(
                        payload=ord_snap,
                        dedup_key=f"order:{ord_snap.order_id}:{frame.message_id}",
                        coalesceable=False,
                    )
            return

        if topic == "positions":
            rows = data if isinstance(data, list) else ([data] if isinstance(data, Mapping) else [])
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                pos_snap = self._project_ws_position(row)
                if pos_snap is not None:
                    self._enqueue_locked(
                        payload=pos_snap,
                        dedup_key=f"pos:{pos_snap.symbol}:{frame.message_id}",
                        coalesceable=False,
                    )

    def _build_deleted_ws_order_locked(
        self,
        oid_del: str,
        row: Mapping[str, Any],
        prev: OrderSnapshot | None,
    ) -> OrderSnapshot:
        st_raw = str(row.get("Status") or "").strip().upper()
        if st_raw in {"FILLED", "FINALFILL"}:
            del_status = OrderLifecycleStatus.FILLED
        elif st_raw == "EXPIRED":
            del_status = OrderLifecycleStatus.EXPIRED
        elif st_raw == "REJECTED":
            del_status = OrderLifecycleStatus.REJECTED
        elif st_raw in {"CANCELLED", "CANCELED"}:
            del_status = OrderLifecycleStatus.CANCELED
        elif prev is not None and (
            prev.status == OrderLifecycleStatus.FILLED
            or (prev.quantity > Decimal("0") and prev.filled_quantity >= prev.quantity)
        ):
            del_status = OrderLifecycleStatus.FILLED
        elif prev is not None and prev.status in {
            OrderLifecycleStatus.EXPIRED,
            OrderLifecycleStatus.REJECTED,
        }:
            del_status = prev.status
        else:
            del_status = OrderLifecycleStatus.CANCELED

        if prev is not None:
            return OrderSnapshot(
                route=self.route,
                account_id=self.account_id,
                symbol=prev.symbol,
                order_id=oid_del,
                client_order_id=prev.client_order_id,
                side=prev.side,
                order_type=prev.order_type,
                status=del_status,
                quantity=prev.quantity,
                filled_quantity=prev.filled_quantity,
                quantity_unit=prev.quantity_unit,
                price=prev.price,
                avg_fill_price=prev.avg_fill_price,
                position_effect=prev.position_effect,
                strategy_id=prev.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=prev.venue_extensions,
            )

        default_sym = "FxSpot:21" if self._market_type == "FX" else "Stock:211"
        default_unit: QuantityUnit = "base" if self._market_type == "FX" else "shares"
        if row.get("Uic") is not None and row.get("AssetType") is not None:
            with contextlib.suppress(Exception):
                norm_at = normalize_saxo_asset_type(str(row["AssetType"]))
                default_sym = f"{norm_at}:{int(row['Uic'])}"
                default_unit = default_quantity_unit_for_asset_type(
                    norm_at, market_type=self._market_type
                )
        return OrderSnapshot(
            route=self.route,
            account_id=self.account_id,
            symbol=default_sym,
            order_id=oid_del,
            client_order_id=str(row.get("ExternalReference") or "").strip() or None,
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            status=del_status,
            quantity=Decimal("0"),
            filled_quantity=Decimal("0"),
            quantity_unit=default_unit,
            updated_at_utc=datetime.now(UTC),
        )

    def _merge_quote_delta_locked(self, ref: str, delta: Any) -> dict[str, Any]:
        """Recursively copy-on-write merge Saxo partial delta frames onto cached state."""
        if not isinstance(delta, Mapping):
            return {}
        prev_state = self._quote_state_by_ref.get(ref, {})
        merged = _deep_merge_dicts(prev_state, delta)
        self._quote_state_by_ref[ref] = merged
        self._quote_state_by_ref.move_to_end(ref)
        while len(self._quote_state_by_ref) > self._max_tracked_quote_refs:
            self._quote_state_by_ref.popitem(last=False)
        return _deep_merge_dicts(merged, {})

    def _project_ws_order(self, row: Mapping[str, Any]) -> OrderSnapshot | None:
        oid = str(row.get("OrderId") or "").strip()
        raw_uic = row.get("Uic")
        raw_at = row.get("AssetType")
        if not oid or raw_uic is None or raw_at is None:
            return None
        try:
            norm_at = normalize_saxo_asset_type(str(raw_at))
        except ContractError:
            return None
        if not is_asset_type_allowed_for_route(self.route, norm_at):
            return None
        canon = f"{norm_at}:{int(raw_uic)}"
        side = (
            OrderSide.SELL
            if str(row.get("BuySell") or "").strip().upper() == "SELL"
            else OrderSide.BUY
        )
        raw_ot = str(row.get("OpenOrderType") or row.get("OrderType") or "Limit").upper()
        if raw_ot == "MARKET":
            otype = OrderType.MARKET
        elif raw_ot == "STOPLIMIT":
            otype = OrderType.STOP_LIMIT
        elif raw_ot.startswith(("STOP", "TRAILINGSTOP")):
            otype = OrderType.STOP_MARKET
        else:
            otype = OrderType.LIMIT

        st_raw = str(row.get("Status") or "Working").strip().upper()
        if st_raw in {"FILLED", "FINALFILL"}:
            status = OrderLifecycleStatus.FILLED
        elif st_raw in {"PARTIALLYFILLED", "PARTIALFILL"}:
            status = OrderLifecycleStatus.PARTIALLY_FILLED
        elif st_raw in {"CANCELLED", "CANCELED"}:
            status = OrderLifecycleStatus.CANCELED
        elif st_raw == "REJECTED":
            status = OrderLifecycleStatus.REJECTED
        elif st_raw == "EXPIRED":
            status = OrderLifecycleStatus.EXPIRED
        elif st_raw in {"PLACED", "LOCKEDPLACEMENTPENDING"}:
            status = OrderLifecycleStatus.SUBMITTED
        else:
            status = OrderLifecycleStatus.OPEN

        qty = to_decimal(row.get("Amount"), "0")
        filled = to_decimal(row.get("FilledAmount"), "0")
        px_raw = row.get("Price") if row.get("Price") is not None else row.get("OrderPrice")
        px = to_decimal(px_raw, "0") if px_raw is not None else None
        q_unit = default_quantity_unit_for_asset_type(norm_at)
        return OrderSnapshot(
            route=self.route,
            account_id=self.account_id,
            symbol=canon,
            order_id=oid,
            client_order_id=str(row.get("ExternalReference") or "").strip() or None,
            side=side,
            order_type=otype,
            status=status,
            quantity=qty,
            filled_quantity=filled,
            quantity_unit=q_unit,
            price=px if (px is not None and px > Decimal("0")) else None,
            updated_at_utc=parse_saxo_timestamp_utc(row.get("OrderTime")),
        )

    def _project_ws_position(self, row: Mapping[str, Any]) -> PositionSnapshot | None:
        base = as_mapping(row.get("PositionBase"), fallback=row)
        view = as_mapping(row.get("PositionView"))
        raw_uic = base.get("Uic")
        raw_at = base.get("AssetType")
        if raw_uic is None or raw_at is None:
            return None
        try:
            norm_at = normalize_saxo_asset_type(str(raw_at))
        except ContractError:
            return None
        if not is_asset_type_allowed_for_route(self.route, norm_at):
            return None
        canon = f"{norm_at}:{int(raw_uic)}"
        amt = to_decimal(base.get("Amount"), "0")
        if amt == Decimal("0"):
            return None
        open_px = to_decimal(base.get("OpenPrice"), "0")
        mark_px = to_decimal(view.get("CurrentPrice"), "0")
        pnl = (
            to_decimal(view.get("ProfitLossOnTrade"), "0")
            if view.get("ProfitLossOnTrade") is not None
            else None
        )
        return PositionSnapshot(
            route=self.route,
            account_id=self.account_id,
            symbol=canon,
            position_side="LONG" if amt > Decimal("0") else "SHORT",
            quantity=abs(amt),
            quantity_unit=default_quantity_unit_for_asset_type(norm_at),
            avg_entry_price=open_px if open_px > Decimal("0") else None,
            mark_price=mark_px if mark_px > Decimal("0") else None,
            unrealized_pnl=pnl,
            observed_at_utc=datetime.now(UTC),
        )

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        """Poll buffered `StreamEventEnvelope` items strictly after `after_sequence`."""
        bounded_limit = max(1, int(limit))
        with self._lock:
            matching = [ev for ev in self._events if ev.sequence > after_sequence]
            sliced = tuple(matching[:bounded_limit])
            has_more = len(matching) > bounded_limit
            next_seq = sliced[-1].sequence if sliced else after_sequence
            return EventPage(
                stream_epoch=self._epoch,
                events=sliced,
                next_after_sequence=next_seq,
                has_more=has_more,
                recovery_required=self._recovery_required,
            )
