"""Saxo Bank OpenAPI error taxonomy, HTTP-200 `ErrorInfo` detector, & redaction.

Grounded in official Saxo Bank OpenAPI documentation:
- Request/Response & Error Formats (`ErrorCode`, `Message`, `ModelState`):
  `https://www.developer.saxo/openapi/learn/openapi-request-response`
- Order Placement / Edit / Cancel HTTP-200 `ErrorInfo` responses:
  `https://www.developer.saxo/openapi/referencedocs/trade/v2/orders`

Critical Saxo OpenAPI error behavior handled here:
1. Standard HTTP 4xx/5xx responses carry `{"ErrorCode": "...", "Message": "..."}` +
   optional `ModelState` (or OAuth 2.0 `{"error": "...", "error_description": "..."}`).
2. `POST /trade/v2/orders`, `PATCH /trade/v2/orders`, and `DELETE /trade/v2/orders/{OrderIds}`
   can return **HTTP `200 OK`** with an embedded `ErrorInfo: {"ErrorCode": "...", "Message": "..."}`
   either at the root object OR inside `Orders[i]["ErrorInfo"]`! `extract_saxo_error_entry` and
   `is_saxo_payload_success` inspect both root and child `Orders[*].ErrorInfo` so OMS rejections
   are never misclassified as successful order submissions.
"""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

from bt_api_base.adapter.errors import DeclarativeErrorTranslator
from bt_api_base.adapter.security import CredentialBinding, redact_sensitive_text
from bt_api_base.error import ErrorCategory, UnifiedError, UnifiedErrorCode
from bt_api_base.exceptions import RequestFailedError

_BEARER_HEADER_RE = re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9\-._~+/]+=*")
_BASIC_HEADER_RE = re.compile(r"(?i)(Basic\s+)[A-Za-z0-9+/]+=*")
_AUTH_FIELD_RE = re.compile(
    r"(?i)([\"']?authorization[\"']?\s*[:=]\s*[\"']?(?:(?:Bearer|Basic)\s+)?)([^\s\"'&,}&]+)"
)
_OAUTH_CODE_QUERY_RE = re.compile(r"(?i)((?:^|[?&])code=)([^\s\"'&,}&]+)")
_TOKEN_KV_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_-])((?:access_token|refresh_token|code_verifier|client_secret"
    r"|app_secret|app_key|client_id|authorization_code))([\"'\s:=]+)([^\s\"'&,}&]+)"
)

__all__ = [
    "SaxoClassifiedError",
    "SaxoErrorTranslator",
    "classify_saxo_error",
    "extract_saxo_error_entry",
    "extract_saxo_error_from_exception",
    "is_saxo_payload_success",
    "redact_saxo_sensitive_data",
    "redact_saxo_structure",
]


@dataclass(frozen=True, slots=True)
class SaxoClassifiedError:
    """Classified Saxo error distinguishing definite business rejects from ambiguous failures."""

    code: str
    message: str
    unified_code: UnifiedErrorCode
    definite_reject: bool
    execution_unknown: bool
    is_auth_error: bool = False
    is_rate_limit: bool = False


_AMBIGUOUS_CODES: frozenset[str] = frozenset(
    {
        "INTERNALSERVERERROR",
        "SERVICEUNAVAILABLE",
        "GATEWAYTIMEOUT",
        "REQUESTTIMEOUT",
        "BACKENDUNAVAILABLE",
        "ORDERCOMMUNICATIONERROR",
    }
)

_AUTH_CODES: frozenset[str] = frozenset(
    {
        "UNAUTHORIZED",
        "FORBIDDEN",
        "INVALIDTOKEN",
        "TOKENEXPIRED",
        "INVALID_CLIENT",
        "INVALID_GRANT",
        "UNAUTHORIZED_CLIENT",
    }
)

_RATE_LIMIT_CODES: frozenset[str] = frozenset(
    {
        "RATELIMITEXCEEDED",
        "TOOMANYREQUESTS",
    }
)


_SENSITIVE_MAP_KEYS: frozenset[str] = frozenset(
    {
        "access_token",
        "refresh_token",
        "code_verifier",
        "client_secret",
        "app_secret",
        "app_key",
        "client_id",
        "authorization",
        "authorization_code",
        "password",
    }
)


def redact_saxo_sensitive_data(
    text: str,
    binding: CredentialBinding | None = None,
) -> str:
    """Scrub Bearer tokens, Basic credentials, PKCE verifiers, OAuth codes, and client secrets."""
    redacted = str(text or "")
    redacted = _BEARER_HEADER_RE.sub(r"\1***REDACTED***", redacted)
    redacted = _BASIC_HEADER_RE.sub(r"\1***REDACTED***", redacted)
    redacted = _AUTH_FIELD_RE.sub(r"\1***REDACTED***", redacted)
    redacted = _OAUTH_CODE_QUERY_RE.sub(r"\1***REDACTED***", redacted)
    redacted = _TOKEN_KV_RE.sub(r"\1\2***REDACTED***", redacted)
    return redact_sensitive_text(redacted, binding)


def redact_saxo_structure(
    value: Any,
    binding: CredentialBinding | None = None,
) -> Any:
    """Recursively scrub sensitive credentials inside error context dicts, lists, and strings."""
    if isinstance(value, str):
        return redact_saxo_sensitive_data(value, binding)
    if isinstance(value, Mapping):
        scrubbed: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if key_str.strip().lower() in _SENSITIVE_MAP_KEYS:
                scrubbed[key_str] = "***REDACTED***"
            else:
                scrubbed[key_str] = redact_saxo_structure(v, binding)
        return scrubbed
    if isinstance(value, list):
        return [redact_saxo_structure(item, binding) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_saxo_structure(item, binding) for item in value)
    return value


def _format_model_state(model_state: Any) -> str:
    if not isinstance(model_state, Mapping):
        return ""
    parts: list[str] = []
    for field_name, msgs in model_state.items():
        if isinstance(msgs, list | tuple):
            joined = "; ".join(str(m) for m in msgs if m)
        else:
            joined = str(msgs)
        if joined:
            parts.append(f"{field_name}: {joined}")
    return " | ".join(parts)


def extract_saxo_error_entry(payload: Any) -> tuple[str, str] | None:
    """Extract `(ErrorCode, Message)` from a Saxo REST/OAuth/OMS response, or `None` if clean."""
    if not isinstance(payload, Mapping):
        return None

    # 1. Embedded `ErrorInfo` at root (`POST`/`PATCH`/`DELETE /trade/v2/orders` HTTP 200 reject)
    err_info = payload.get("ErrorInfo")
    if isinstance(err_info, Mapping):
        code = str(err_info.get("ErrorCode") or "").strip()
        msg = str(err_info.get("Message") or "").strip()
        if code or msg:
            return (code or "OrderRejected", msg or code or "Saxo OMS order rejected")

    # 2. Embedded `ErrorInfo` inside child/OCO `Orders` list
    orders = payload.get("Orders")
    if isinstance(orders, list):
        for item in orders:
            if isinstance(item, Mapping) and isinstance(item.get("ErrorInfo"), Mapping):
                c_err = item["ErrorInfo"]
                code = str(c_err.get("ErrorCode") or "").strip()
                msg = str(c_err.get("Message") or "").strip()
                if code or msg:
                    return (code or "OrderRejected", msg or code or "Saxo child order rejected")

    # 3. Root `ErrorCode` / `Message` / `ModelState`
    root_code = payload.get("ErrorCode")
    if root_code is not None and str(root_code).strip():
        code_str = str(root_code).strip()
        msg_str = str(payload.get("Message") or payload.get("ErrorMessage") or "").strip()
        ms_detail = _format_model_state(payload.get("ModelState"))
        if ms_detail:
            msg_str = f"{msg_str} ({ms_detail})" if msg_str else ms_detail
        return (code_str, msg_str or code_str)

    # 4. OAuth 2.0 token error (`{"error": "invalid_grant", "error_description": "..."}`)
    oauth_err = payload.get("error")
    if isinstance(oauth_err, str) and oauth_err.strip():
        desc = str(payload.get("error_description") or payload.get("message") or "").strip()
        return (oauth_err.strip(), desc or oauth_err.strip())

    return None


def is_saxo_payload_success(payload: Any) -> bool:
    """Return `True` if a Saxo response mapping/list contains no root or child OMS errors."""
    if isinstance(payload, list):
        return True
    if not isinstance(payload, Mapping):
        return False
    return extract_saxo_error_entry(payload) is None


class SaxoErrorTranslator(DeclarativeErrorTranslator):
    """Translate Saxo Bank OpenAPI `ErrorCode`/`ErrorInfo`/OAuth errors into `UnifiedError`."""

    CODE_FIELDS: ClassVar[tuple[str, ...]] = ("ErrorCode", "error", "code")
    MESSAGE_FIELDS: ClassVar[tuple[str, ...]] = (
        "Message",
        "ErrorMessage",
        "error_description",
        "message",
    )
    normalize_code_to_str: ClassVar[bool] = True

    ERROR_MAP: ClassVar[dict[str, tuple[UnifiedErrorCode | None, str]]] = {
        # Auth & Session
        "Unauthorized": (UnifiedErrorCode.INVALID_API_KEY, "Missing or invalid Bearer token"),
        "Forbidden": (UnifiedErrorCode.PERMISSION_DENIED, "Insufficient OpenAPI permissions"),
        "InvalidToken": (UnifiedErrorCode.INVALID_API_KEY, "Invalid access token"),
        "TokenExpired": (UnifiedErrorCode.SESSION_EXPIRED, "Access token has expired"),
        "invalid_client": (UnifiedErrorCode.INVALID_API_KEY, "Invalid OAuth client credentials"),
        "invalid_grant": (
            UnifiedErrorCode.SESSION_EXPIRED,
            "Invalid or expired authorization code / refresh token / PKCE verifier",
        ),
        "unauthorized_client": (UnifiedErrorCode.PERMISSION_DENIED, "Unauthorized OAuth client"),
        # Rate Limiting (120/min/service-group, 1 order/sec/session, 10M/day/app)
        "RateLimitExceeded": (UnifiedErrorCode.RATE_LIMIT_EXCEEDED, "Saxo rate limit exceeded"),
        "TooManyRequests": (UnifiedErrorCode.RATE_LIMIT_EXCEEDED, "Too many requests (HTTP 429)"),
        # Validation & Instrument Rules
        "InvalidRequest": (UnifiedErrorCode.INVALID_PARAMETER, "Malformed OpenAPI request"),
        "ModelStateInvalid": (
            UnifiedErrorCode.INVALID_PARAMETER,
            "Request model validation failed",
        ),
        "ExternalReferenceTooLong": (
            UnifiedErrorCode.INVALID_PARAMETER,
            "ExternalReference exceeds 50 characters",
        ),
        "IllegalInstrumentId": (UnifiedErrorCode.INVALID_SYMBOL, "Unknown Uic or AssetType"),
        "UnknownInstrument": (UnifiedErrorCode.INVALID_SYMBOL, "Instrument does not exist"),
        "InstrumentNotAllowed": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "Account is not permitted to trade or price this instrument",
        ),
        "InstrumentNotTradable": (
            UnifiedErrorCode.UNSUPPORTED_OPERATION,
            "Instrument is not tradable",
        ),
        # Order, Price, Lot, Margin & Market State
        "InsufficientFunds": (UnifiedErrorCode.INSUFFICIENT_BALANCE, "Insufficient cash funds"),
        "WouldExceedMargin": (
            UnifiedErrorCode.INSUFFICIENT_MARGIN,
            "Order would exceed available margin",
        ),
        "InsufficientMargin": (UnifiedErrorCode.INSUFFICIENT_MARGIN, "Insufficient margin"),
        "OrderValueTooSmall": (UnifiedErrorCode.MIN_NOTIONAL, "Order notional below minimum"),
        "AmountBelowMinimumLotSize": (
            UnifiedErrorCode.MINIMUM_NOT_MET,
            "Order amount is below minimum lot/trade size",
        ),
        "InvalidOrderSize": (UnifiedErrorCode.INVALID_VOLUME, "Invalid order amount/lot increment"),
        "InvalidOrderPrice": (UnifiedErrorCode.INVALID_PRICE, "Invalid order price"),
        "PriceNotInTickSizeIncrements": (
            UnifiedErrorCode.PRECISION_ERROR,
            "Order price does not conform to instrument tick size scheme",
        ),
        "IllegalPrice": (UnifiedErrorCode.INVALID_PRICE, "Order price outside allowed band"),
        "InvalidOrderType": (UnifiedErrorCode.INVALID_ORDER_TYPE, "Order type not supported"),
        "OrderNotFound": (UnifiedErrorCode.ORDER_NOT_FOUND, "Order not found"),
        "PositionNotFound": (UnifiedErrorCode.POSITION_NOT_FOUND, "Position not found"),
        "OrderAlreadyFilled": (UnifiedErrorCode.ORDER_ALREADY_FILLED, "Order already filled"),
        "OrderAlreadyCancelled": (UnifiedErrorCode.ORDER_CANCELLED, "Order already cancelled"),
        "OrderLocked": (
            UnifiedErrorCode.ORDER_CANCEL_FAILED,
            "Order is temporarily locked for execution",
        ),
        "AlreadyPendingCancelReplace": (
            UnifiedErrorCode.DUPLICATE_ORDER,
            "Cancel or replace request is already pending on this order",
        ),
        "MarketClosed": (UnifiedErrorCode.MARKET_CLOSED, "Market is currently closed"),
        "CrossCurrencyTransferNotAllowedWhenMarketIsClosed": (
            UnifiedErrorCode.MARKET_CLOSED,
            "Cross-currency transfer not allowed when FX market is closed",
        ),
        "AmendmentsNotSupportedInBreakSession": (
            UnifiedErrorCode.MARKET_CLOSED,
            "Order amendments are not supported during exchange break session",
        ),
        "ActiveFollowerCannotPlaceOrderManually": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "Active trade follower cannot place order manually",
        ),
        "ActiveFollowerCannotChangeOrderManually": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "Active trade follower cannot change order manually",
        ),
        "ActiveFollowerCannotCancelOrderManually": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "Active trade follower cannot cancel order manually",
        ),
        "ClientCannotCancelStopOutOrder": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "Client cannot cancel a market stop-out order",
        ),
        # Server / System
        "ServiceUnavailable": (UnifiedErrorCode.EXCHANGE_OVERLOADED, "Saxo service unavailable"),
        "InternalServerError": (UnifiedErrorCode.INTERNAL_ERROR, "Saxo internal server error"),
        "GatewayTimeout": (UnifiedErrorCode.NETWORK_TIMEOUT, "Saxo gateway timeout"),
        "Unknown": (UnifiedErrorCode.ORDER_ERROR, "Order request rejected by Saxo OMS"),
    }

    @classmethod
    def translate(cls, raw_error: dict[str, Any], venue: str = "SAXO") -> UnifiedError | None:
        extracted = extract_saxo_error_entry(raw_error)
        if extracted is None:
            return None
        code_str, raw_msg_str = extracted
        msg_str = redact_saxo_sensitive_data(raw_msg_str)
        safe_raw = redact_saxo_structure(raw_error)
        normalized = dict(safe_raw) if isinstance(safe_raw, Mapping) else {}
        normalized["ErrorCode"] = code_str
        normalized["Message"] = msg_str
        if code_str in cls.ERROR_MAP:
            err = super().translate(normalized, venue)
            if err is not None:
                return UnifiedError(
                    code=err.code,
                    category=err.category,
                    venue=err.venue,
                    message=redact_saxo_sensitive_data(err.message),
                    original_error=(
                        redact_saxo_sensitive_data(err.original_error)
                        if err.original_error is not None
                        else None
                    ),
                    context=redact_saxo_structure(err.context),
                )
            return None
        # Case-insensitive fallback lookup
        upper_code = code_str.upper()
        for k, (u_code, def_msg) in cls.ERROR_MAP.items():
            if k.upper() == upper_code and u_code is not None:
                return UnifiedError(
                    code=u_code,
                    category=cls._get_category(u_code),
                    venue=venue,
                    message=msg_str or def_msg,
                    original_error=f"{code_str}: {msg_str}",
                    context={"raw_response": safe_raw},
                )
        return UnifiedError(
            code=UnifiedErrorCode.ORDER_ERROR
            if "ErrorInfo" in raw_error or "Orders" in raw_error
            else UnifiedErrorCode.API_ERROR,
            category=ErrorCategory.ORDER
            if "ErrorInfo" in raw_error or "Orders" in raw_error
            else ErrorCategory.API,
            venue=venue,
            message=msg_str or code_str,
            original_error=f"{code_str}: {msg_str}",
            context={"raw_response": safe_raw},
        )


def classify_saxo_error(
    payload: Any,
    *,
    binding: CredentialBinding | None = None,
) -> SaxoClassifiedError | None:
    """Classify a Saxo error payload into `DEFINITE_REJECT` vs `EXECUTION_UNKNOWN`."""
    if not isinstance(payload, Mapping):
        return None
    extracted = extract_saxo_error_entry(payload)
    if extracted is None:
        return None
    raw_code, raw_msg = extracted
    safe_msg = redact_saxo_sensitive_data(raw_msg, binding)
    translated = SaxoErrorTranslator.translate(dict(payload), "SAXO")
    u_code = translated.code if translated is not None else UnifiedErrorCode.API_ERROR

    upper_code = raw_code.strip().upper()
    is_ambiguous = upper_code in _AMBIGUOUS_CODES
    is_auth = upper_code in _AUTH_CODES
    is_rl = upper_code in _RATE_LIMIT_CODES

    return SaxoClassifiedError(
        code=raw_code,
        message=safe_msg,
        unified_code=u_code,
        definite_reject=not is_ambiguous,
        execution_unknown=is_ambiguous,
        is_auth_error=is_auth,
        is_rate_limit=is_rl,
    )


def extract_saxo_error_from_exception(
    exc: RequestFailedError,
    *,
    binding: CredentialBinding | None = None,
) -> SaxoClassifiedError | None:
    """Parse JSON error payload embedded in `HttpEngine` `RequestFailedError` text."""
    sc = getattr(exc, "status_code", None)
    text = str(exc or "").strip()
    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end > start:
        with contextlib.suppress(Exception):
            parsed = json.loads(text[start : end + 1])
            if isinstance(parsed, Mapping):
                classified = classify_saxo_error(parsed, binding=binding)
                if classified is not None:
                    if sc is not None and (int(sc) >= 500 or int(sc) == 408):
                        return SaxoClassifiedError(
                            code=classified.code,
                            message=classified.message,
                            unified_code=classified.unified_code,
                            definite_reject=False,
                            execution_unknown=True,
                            is_auth_error=classified.is_auth_error,
                            is_rate_limit=classified.is_rate_limit,
                        )
                    return classified

    if sc == 401:
        return SaxoClassifiedError(
            code="Unauthorized",
            message=redact_saxo_sensitive_data(text or "HTTP 401 Unauthorized", binding),
            unified_code=UnifiedErrorCode.INVALID_API_KEY,
            definite_reject=True,
            execution_unknown=False,
            is_auth_error=True,
        )
    if sc == 403:
        return SaxoClassifiedError(
            code="Forbidden",
            message=redact_saxo_sensitive_data(text or "HTTP 403 Forbidden", binding),
            unified_code=UnifiedErrorCode.PERMISSION_DENIED,
            definite_reject=True,
            execution_unknown=False,
            is_auth_error=True,
        )
    return None
