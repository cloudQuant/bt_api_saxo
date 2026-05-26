from __future__ import annotations

SIM_BASE_URL = "https://gateway.saxobank.com/sim/openapi"
LIVE_BASE_URL = "https://gateway.saxobank.com/openapi"


def resolve_base_url(paper: bool) -> str:
    return SIM_BASE_URL if paper else LIVE_BASE_URL


def validate_credentials(*, access_token: str) -> None:
    if not access_token:
        raise ValueError("saxo access_token must not be empty")


def build_auth_headers(*, access_token: str) -> dict[str, str]:
    validate_credentials(access_token=access_token)
    return {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
    }
