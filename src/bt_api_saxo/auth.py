"""Saxo Bank OpenAPI OAuth 2.0 Authorization Code Grant, PKCE (RFC 7636), & Bearer auth.

Grounded in official Saxo Bank OpenAPI documentation:
- OAuth 2.0 Authorization Code Grant (Confidential Web Apps):
  `https://www.developer.saxo/openapi/learn/oauth-authorization-code-grant`
- OAuth 2.0 Authorization Code Grant with PKCE (`S256`, Native Apps):
  `https://www.developer.saxo/openapi/learn/oauth-authorization-code-grant-pkce`
- Security & Token Lifecycle (`expires_in=1200`, `refresh_token_expires_in=2400`):
  `https://www.developer.saxo/openapi/learn/security`

Key Saxo OAuth 2.0 rules enforced:
1. `response_type` MUST always be `'code'`; `scope` is NOT used by Saxo OpenAPI.
2. PKCE `code_verifier`: high-entropy random string of length `43..128` using RFC 7636 unreserved
   characters `[A-Za-z0-9-._~]`; `code_challenge_method` MUST be `'S256'`
   (`BASE64URL-ENCODE(SHA256(ASCII(code_verifier)))` without `'='` padding).
3. PKCE `redirect_uri`: registered without port in Saxo App Registration; runtime localhost/loopback
   redirect URLs may carry dynamic ephemeral ports as long as scheme, host, and path match.
4. Token exchange (`POST {auth_base}/token`, `application/x-www-form-urlencoded`):
   - Confidential Flow: `Authorization: Basic base64(app_key:app_secret)` +
     `grant_type=authorization_code&code=...&redirect_uri=...`
   - PKCE Flow: `grant_type=authorization_code&code=...&client_id={app_key}`
     `&redirect_uri=...&code_verifier=...`
5. Token refresh (`POST {auth_base}/token`, `application/x-www-form-urlencoded`):
   - Confidential Flow: `Authorization: Basic base64(app_key:app_secret)` +
     `grant_type=refresh_token&refresh_token=...` (+ optional `redirect_uri`)
   - PKCE Flow: `grant_type=refresh_token&refresh_token=...&client_id={app_key}&code_verifier=...`
"""

from __future__ import annotations

import base64
import hashlib
import os
import re
import secrets
import time
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from bt_api_base.adapter.security import (
    CredentialBinding,
    CredentialSlotSpec,
    extract_credentials_from_kwargs,
)
from bt_api_base.contracts.errors import ContractError

from bt_api_saxo.environment import SaxoEnvironment, resolve_endpoint_profile

_PKCE_VERIFIER_RE = re.compile(r"^[A-Za-z0-9\-._~]{43,128}$")

SAXO_CREDENTIAL_SLOTS: tuple[CredentialSlotSpec, ...] = (
    CredentialSlotSpec("access_token", ("bearer_token", "token", "oauth_token"), secret=True),
    CredentialSlotSpec("refresh_token", (), secret=True),
    CredentialSlotSpec("app_key", ("api_key", "client_id", "public_key"), secret=True),
    CredentialSlotSpec("app_secret", ("api_secret", "client_secret", "private_key"), secret=True),
    CredentialSlotSpec("code_verifier", ("pkce_verifier",), secret=True),
    CredentialSlotSpec("account_key", ("saxo_account_key",), secret=False),
    CredentialSlotSpec("client_key", ("saxo_client_key",), secret=False),
    CredentialSlotSpec("redirect_uri", ("app_url",), secret=False),
)

_ENV_CREDENTIAL_VARS: tuple[tuple[str, str], ...] = (
    ("access_token", "SAXO_ACCESS_TOKEN"),
    ("refresh_token", "SAXO_REFRESH_TOKEN"),
    ("app_key", "SAXO_APP_KEY"),
    ("app_secret", "SAXO_APP_SECRET"),
    ("account_key", "SAXO_ACCOUNT_KEY"),
    ("client_key", "SAXO_CLIENT_KEY"),
    ("code_verifier", "SAXO_CODE_VERIFIER"),
    ("redirect_uri", "SAXO_REDIRECT_URI"),
)

__all__ = [
    "PkceChallengePair",
    "SAXO_CREDENTIAL_SLOTS",
    "SaxoOAuthTokenRequest",
    "SaxoTokenState",
    "build_basic_auth_header",
    "build_oauth_authorize_url",
    "build_oauth_refresh_token_request",
    "build_oauth_token_exchange_request",
    "build_saxo_bearer_headers",
    "compute_pkce_code_challenge_s256",
    "extract_saxo_credentials",
    "generate_pkce_code_verifier",
    "generate_pkce_pair",
    "normalize_bearer_token",
    "validate_pkce_code_verifier",
]


@dataclass(frozen=True, slots=True)
class PkceChallengePair:
    """RFC 7636 PKCE `S256` verifier and challenge pair."""

    code_verifier: str
    code_challenge: str
    code_challenge_method: str = "S256"


@dataclass(frozen=True, slots=True)
class SaxoOAuthTokenRequest:
    """Prepared HTTP form request for Saxo `POST /token`."""

    url: str
    headers: Mapping[str, str]
    form_body: Mapping[str, str]


@dataclass(slots=True)
class SaxoTokenState:
    """In-memory OAuth 2.0 token lifecycle tracker (`expires_in` & `refresh_token_expires_in`)."""

    access_token: str = ""
    refresh_token: str = ""
    token_type: str = "Bearer"  # noqa: S105
    expires_in: int | None = None
    refresh_token_expires_in: int | None = None
    issued_at_monotonic: float = 0.0

    def is_access_token_expired(
        self,
        *,
        leeway_sec: float = 30.0,
        now_monotonic: float | None = None,
    ) -> bool:
        if not self.access_token:
            return True
        if self.expires_in is None or self.issued_at_monotonic <= 0.0:
            return False
        now = time.monotonic() if now_monotonic is None else now_monotonic
        return (now - self.issued_at_monotonic) >= max(0.0, float(self.expires_in) - leeway_sec)

    def is_refresh_token_expired(
        self,
        *,
        leeway_sec: float = 30.0,
        now_monotonic: float | None = None,
    ) -> bool:
        if not self.refresh_token:
            return True
        if self.refresh_token_expires_in is None or self.issued_at_monotonic <= 0.0:
            return False
        now = time.monotonic() if now_monotonic is None else now_monotonic
        return (now - self.issued_at_monotonic) >= max(
            0.0, float(self.refresh_token_expires_in) - leeway_sec
        )

    @classmethod
    def from_token_payload(
        cls,
        payload: Mapping[str, Any],
        *,
        fallback_refresh_token: str = "",
        now_monotonic: float | None = None,
    ) -> SaxoTokenState:
        raw_access_in = str(payload.get("access_token") or "")
        _reject_header_injection(raw_access_in, label="access_token")
        raw_access = raw_access_in.strip()
        if not raw_access:
            raise ContractError("[SAXO] OAuth token response missing non-empty 'access_token'")
        clean_access = normalize_bearer_token(raw_access)
        raw_refresh_in = str(payload.get("refresh_token") or fallback_refresh_token or "")
        _reject_header_injection(raw_refresh_in, label="refresh_token")
        raw_refresh = raw_refresh_in.strip()
        tok_type = str(payload.get("token_type") or "Bearer").strip() or "Bearer"
        exp_in = _parse_positive_ttl(payload.get("expires_in"), label="expires_in")
        ref_exp_in = _parse_positive_ttl(
            payload.get("refresh_token_expires_in"),
            label="refresh_token_expires_in",
        )
        return cls(
            access_token=clean_access,
            refresh_token=raw_refresh,
            token_type=tok_type,
            expires_in=exp_in,
            refresh_token_expires_in=ref_exp_in,
            issued_at_monotonic=(time.monotonic() if now_monotonic is None else now_monotonic),
        )


def _parse_positive_ttl(raw_val: Any, *, label: str) -> int | None:
    if raw_val is None:
        return None
    if isinstance(raw_val, bool):
        raise ContractError(f"[SAXO] OAuth {label} must be a positive integer, got bool")
    if isinstance(raw_val, int):
        if raw_val <= 0:
            raise ContractError(f"[SAXO] OAuth {label} must be > 0, got {raw_val}")
        return raw_val
    text = str(raw_val).strip()
    if not text:
        return None
    try:
        num = float(text)
    except ValueError as exc:
        raise ContractError(f"[SAXO] Invalid OAuth {label}: {raw_val!r}") from exc
    if not num.is_integer() or int(num) <= 0:
        raise ContractError(f"[SAXO] OAuth {label} must be a positive integer, got {raw_val!r}")
    return int(num)


def _reject_header_injection(value: str, *, label: str) -> None:
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ContractError(f"[SAXO] {label} contains illegal control characters")


def normalize_bearer_token(raw_token: str) -> str:
    """Strip redundant `Bearer ` prefixes and reject empty or control-char tokens."""
    raw_str = str(raw_token or "")
    _reject_header_injection(raw_str, label="access_token")
    text = raw_str.strip()
    while text.lower().startswith("bearer "):
        text = text[7:].strip()
    if not text:
        raise ContractError("[SAXO] access_token must not be empty")
    if any(ch.isspace() for ch in text):
        raise ContractError("[SAXO] access_token must not contain whitespace")
    return text


def build_saxo_bearer_headers(
    *,
    access_token: str,
    request_id: str | None = None,
    extra_headers: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build sanitized `Authorization: Bearer <token>` headers for Saxo OpenAPI."""
    token = normalize_bearer_token(access_token)
    headers: dict[str, str] = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    if request_id is not None:
        _reject_header_injection(request_id, label="X-Request-Id")
        if request_id.strip():
            headers["X-Request-Id"] = request_id.strip()
    if extra_headers:
        for k, v in extra_headers.items():
            raw_k = str(k)
            raw_v = str(v)
            _reject_header_injection(raw_k, label="header_name")
            _reject_header_injection(raw_v, label=f"header[{raw_k.strip()}]")
            headers[raw_k.strip()] = raw_v.strip()
    return headers


def validate_pkce_code_verifier(code_verifier: str) -> str:
    """Validate RFC 7636 PKCE `code_verifier` (`43..128` unreserved ASCII chars)."""
    raw_str = str(code_verifier or "")
    _reject_header_injection(raw_str, label="code_verifier")
    cleaned = raw_str.strip()
    if not _PKCE_VERIFIER_RE.fullmatch(cleaned):
        raise ContractError(
            "[SAXO] PKCE code_verifier must be 43..128 characters from [A-Za-z0-9-._~]"
        )
    return cleaned


def generate_pkce_code_verifier(num_bytes: int = 32) -> str:
    """Generate a high-entropy RFC 7636 base64url `code_verifier` (32 octets -> 43 chars)."""
    if isinstance(num_bytes, bool) or num_bytes < 32 or num_bytes > 96:
        raise ContractError("[SAXO] PKCE num_bytes must be in 32..96 to yield 43..128 chars")
    verifier = base64.urlsafe_b64encode(secrets.token_bytes(num_bytes)).rstrip(b"=").decode("ascii")
    return validate_pkce_code_verifier(verifier)


def compute_pkce_code_challenge_s256(code_verifier: str) -> str:
    """Compute RFC 7636 `S256` challenge: `BASE64URL-ENCODE(SHA256(ASCII(code_verifier)))`."""
    clean_verifier = validate_pkce_code_verifier(code_verifier)
    digest = hashlib.sha256(clean_verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def generate_pkce_pair(num_bytes: int = 32) -> PkceChallengePair:
    """Generate a cryptographically secure PKCE `(code_verifier, code_challenge, 'S256')` pair."""
    verifier = generate_pkce_code_verifier(num_bytes=num_bytes)
    challenge = compute_pkce_code_challenge_s256(verifier)
    return PkceChallengePair(
        code_verifier=verifier,
        code_challenge=challenge,
        code_challenge_method="S256",
    )


def validate_redirect_uri(redirect_uri: str, *, allow_pkce_dynamic_port: bool = True) -> str:
    """Validate OAuth `redirect_uri` (TLS or localhost/loopback)."""
    raw_str = str(redirect_uri or "")
    _reject_header_injection(raw_str, label="redirect_uri")
    cleaned = raw_str.strip()
    if not cleaned:
        raise ContractError("[SAXO] redirect_uri must not be empty")
    parsed = urllib.parse.urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if scheme not in {"https", "http"} or not host:
        raise ContractError(f"[SAXO] Invalid OAuth redirect_uri: {redirect_uri!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ContractError("[SAXO] OAuth redirect_uri must not contain embedded userinfo")
    if parsed.fragment:
        raise ContractError(
            "[SAXO] OAuth redirect_uri must not contain a URI fragment (RFC 6749 §3.1.2)"
        )
    if scheme == "http" and host not in {"localhost", "127.0.0.1", "::1"}:
        raise ContractError(
            f"[SAXO] Non-HTTPS OAuth redirect_uri is only allowed on localhost/loopback, "
            f"got {redirect_uri!r}"
        )
    if not allow_pkce_dynamic_port and parsed.port is not None:
        raise ContractError(
            "[SAXO] PKCE registration AppUrl cannot fix a port when allow_pkce_dynamic_port=False"
        )
    return cleaned


def build_oauth_authorize_url(
    *,
    app_key: str,
    redirect_uri: str,
    environment: SaxoEnvironment = "simulation",
    state: str | None = None,
    code_challenge: str | None = None,
    code_verifier: str | None = None,
    custom_auth_url: str | None = None,
) -> str:
    """Construct Saxo OAuth 2.0 `/authorize` URL (Standard Auth Code or PKCE `S256`)."""
    raw_ak = str(app_key or "")
    _reject_header_injection(raw_ak, label="app_key")
    client_id = raw_ak.strip()
    if not client_id:
        raise ContractError("[SAXO] app_key (client_id) must not be empty")
    clean_redirect = validate_redirect_uri(redirect_uri)
    profile = resolve_endpoint_profile(environment, custom_auth_url=custom_auth_url)

    eff_challenge = code_challenge
    if eff_challenge is None and code_verifier is not None:
        eff_challenge = compute_pkce_code_challenge_s256(code_verifier)

    params: list[tuple[str, str]] = [
        ("response_type", "code"),
        ("client_id", client_id),
    ]
    if state is not None:
        _reject_header_injection(state, label="state")
        if state.strip():
            params.append(("state", state.strip()))
    params.append(("redirect_uri", clean_redirect))
    if eff_challenge is not None:
        raw_chal = str(eff_challenge)
        _reject_header_injection(raw_chal, label="code_challenge")
        clean_chal = raw_chal.strip()
        if not clean_chal:
            raise ContractError("[SAXO] PKCE code_challenge must not be empty")
        params.append(("code_challenge", clean_chal))
        params.append(("code_challenge_method", "S256"))

    query = urllib.parse.urlencode(params)
    return f"{profile.authorize_url}?{query}"


def build_basic_auth_header(app_key: str, app_secret: str) -> str:
    """Encode Confidential App credentials as `Basic base64(app_key:app_secret)`."""
    raw_k = str(app_key or "")
    raw_s = str(app_secret or "")
    _reject_header_injection(raw_k, label="app_key")
    _reject_header_injection(raw_s, label="app_secret")
    k = raw_k.strip()
    s = raw_s.strip()
    if not k or not s:
        raise ContractError("[SAXO] Confidential OAuth requires both app_key and app_secret")
    b64 = base64.b64encode(f"{k}:{s}".encode()).decode("ascii")
    return f"Basic {b64}"


def build_oauth_token_exchange_request(
    *,
    code: str,
    app_key: str,
    redirect_uri: str,
    environment: SaxoEnvironment = "simulation",
    app_secret: str | None = None,
    code_verifier: str | None = None,
    custom_auth_url: str | None = None,
) -> SaxoOAuthTokenRequest:
    """Prepare `POST {auth_base}/token` for exchanging an authorization `code`."""
    raw_code = str(code or "")
    _reject_header_injection(raw_code, label="code")
    clean_code = raw_code.strip()
    if not clean_code:
        raise ContractError("[SAXO] authorization code must not be empty")
    raw_ak = str(app_key or "")
    _reject_header_injection(raw_ak, label="app_key")
    clean_client_id = raw_ak.strip()
    if not clean_client_id:
        raise ContractError("[SAXO] app_key (client_id) must not be empty")
    clean_redirect = validate_redirect_uri(redirect_uri)
    profile = resolve_endpoint_profile(environment, custom_auth_url=custom_auth_url)

    has_secret = bool(app_secret and str(app_secret).strip())
    has_verifier = bool(code_verifier and str(code_verifier).strip())
    if not has_secret and not has_verifier:
        raise ContractError(
            "[SAXO] OAuth token exchange requires either code_verifier (PKCE) or "
            "app_secret (Confidential Authorization Code flow)"
        )

    headers: dict[str, str] = {
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
    }
    form: dict[str, str] = {
        "grant_type": "authorization_code",
        "code": clean_code,
        "redirect_uri": clean_redirect,
    }
    if has_verifier:
        form["client_id"] = clean_client_id
        form["code_verifier"] = validate_pkce_code_verifier(str(code_verifier))
    if has_secret:
        headers["Authorization"] = build_basic_auth_header(clean_client_id, str(app_secret))

    return SaxoOAuthTokenRequest(url=profile.token_url, headers=headers, form_body=form)


def build_oauth_refresh_token_request(
    *,
    refresh_token: str,
    app_key: str | None = None,
    app_secret: str | None = None,
    code_verifier: str | None = None,
    redirect_uri: str | None = None,
    environment: SaxoEnvironment = "simulation",
    custom_auth_url: str | None = None,
) -> SaxoOAuthTokenRequest:
    """Prepare `POST {auth_base}/token` (`grant_type=refresh_token`) for Confidential or PKCE."""
    raw_rt = str(refresh_token or "")
    _reject_header_injection(raw_rt, label="refresh_token")
    clean_refresh = raw_rt.strip()
    if not clean_refresh:
        raise ContractError("[SAXO] refresh_token must not be empty")
    if app_key is not None:
        _reject_header_injection(str(app_key), label="app_key")
    profile = resolve_endpoint_profile(environment, custom_auth_url=custom_auth_url)

    has_secret = bool(app_key and str(app_key).strip() and app_secret and str(app_secret).strip())
    has_verifier = bool(code_verifier and str(code_verifier).strip())
    if not has_secret and not has_verifier:
        raise ContractError(
            "[SAXO] OAuth refresh_token grant requires either code_verifier (PKCE) or "
            "(app_key, app_secret) (Confidential flow)"
        )

    headers: dict[str, str] = {
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
    }
    form: dict[str, str] = {
        "grant_type": "refresh_token",
        "refresh_token": clean_refresh,
    }
    if redirect_uri is not None and redirect_uri.strip():
        form["redirect_uri"] = validate_redirect_uri(redirect_uri)
    if has_verifier:
        if app_key and str(app_key).strip():
            form["client_id"] = str(app_key).strip()
        form["code_verifier"] = validate_pkce_code_verifier(str(code_verifier))
    if has_secret:
        headers["Authorization"] = build_basic_auth_header(str(app_key), str(app_secret))

    return SaxoOAuthTokenRequest(url=profile.token_url, headers=headers, form_body=form)


def extract_saxo_credentials(
    kwargs: dict[str, Any],
    *,
    allow_env: bool = False,
) -> CredentialBinding:
    """Extract Saxo credential slots from `kwargs` (and optionally `SAXO_*` env vars)."""
    if allow_env:
        for slot_name, env_key in _ENV_CREDENTIAL_VARS:
            env_val = os.environ.get(env_key, "").strip()
            if env_val and slot_name not in kwargs:
                kwargs[slot_name] = env_val
    return extract_credentials_from_kwargs("SAXO", kwargs, slot_specs=SAXO_CREDENTIAL_SLOTS)
