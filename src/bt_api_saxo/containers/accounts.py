"""Frozen-safe Saxo Bank OpenAPI Balance & Account containers (`GET /port/v1/balances`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.accounts.account import AccountData
from bt_api_base.containers.balances.balance import BalanceData

from bt_api_saxo.containers._helpers import (
    decode_saxo_json,
    extract_saxo_balance_metrics,
    snapshot_payload,
)

__all__ = [
    "SaxoAccountData",
    "SaxoBalanceData",
]


class SaxoBalanceData(BalanceData):
    """Frozen-safe Saxo Bank OpenAPI client/account balance container."""

    def __init__(
        self,
        balance_info: Any,
        symbol_name: str = "USD",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        account_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(balance_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "SAXO"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._explicit_account_id = account_id
        self.balance_data: Any = isolated if has_been_json_encoded else None
        self.cash_balance: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.balance_data = decode_saxo_json(
                self.balance_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        metrics = extract_saxo_balance_metrics(self.balance_data)
        raw = self.balance_data if isinstance(self.balance_data, Mapping) else {}
        self.account_id = self._explicit_account_id or str(
            raw.get("AccountId") or raw.get("AccountKey") or raw.get("ClientKey") or ""
        )
        self.account_type = str(metrics["currency"])
        self.symbol_name = str(metrics["currency"])
        self.margin = float(metrics["total_value"])
        self.available_margin = float(metrics["available_margin"])
        self.used_margin = float(metrics["used_margin"])
        self.unrealized_profit = float(metrics["unrealized_pnl"])
        self.max_withdraw_amount = float(metrics["cash_available"])
        self.cash_balance = float(metrics["cash_balance"])
        self.has_been_init_data = True
        return self

    def get_currency(self) -> str:
        return str(self.symbol_name or "")

    def get_cash_balance(self) -> float | None:
        return self.cash_balance

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["cash_balance"] = self.cash_balance
        return data


class SaxoAccountData(AccountData):
    """Frozen-safe Saxo Bank OpenAPI account summary container."""

    def __init__(
        self,
        account_info: Any,
        symbol_name: str = "USD",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        account_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(account_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "SAXO"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._explicit_account_id = account_id
        self.account_data: Any = isolated if has_been_json_encoded else None
        self.total_margin: float = 0.0
        self.total_available_margin: float = 0.0
        self.total_used_margin: float = 0.0
        self.total_unrealized_profit: float = 0.0
        self.total_wallet_balance: float = 0.0
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.account_data = decode_saxo_json(
                self.account_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        metrics = extract_saxo_balance_metrics(self.account_data)
        raw = self.account_data if isinstance(self.account_data, Mapping) else {}
        self.account_id = self._explicit_account_id or str(
            raw.get("AccountId") or raw.get("AccountKey") or raw.get("ClientKey") or ""
        )
        self.account_type = str(metrics["currency"])
        self.symbol_name = str(metrics["currency"])
        self.total_margin = float(metrics["total_value"])
        self.total_available_margin = float(metrics["available_margin"])
        self.total_used_margin = float(metrics["used_margin"])
        self.total_unrealized_profit = float(metrics["unrealized_pnl"])
        self.total_wallet_balance = float(metrics["cash_balance"])
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "local_update_time": self.local_update_time,
            "account_id": self.account_id,
            "account_type": self.account_type,
            "total_margin": self.total_margin,
            "total_available_margin": self.total_available_margin,
            "total_used_margin": self.total_used_margin,
            "total_unrealized_profit": self.total_unrealized_profit,
            "total_wallet_balance": self.total_wallet_balance,
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name or "SAXO")

    def get_symbol_name(self) -> str | None:
        return self.symbol_name

    def get_currency(self) -> str:
        return str(self.symbol_name or "")

    def get_asset_type(self) -> str:
        return str(self.asset_type or "STK")

    def get_server_time(self) -> float | None:
        return self.server_time

    def get_local_update_time(self) -> float:
        return float(self.local_update_time or 0.0)

    def get_account_id(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.account_id

    def get_account_type(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.account_type

    def get_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_margin

    def get_total_margin(self) -> float | None:
        return self.get_margin()

    def get_used_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_used_margin

    def get_total_used_margin(self) -> float | None:
        return self.get_used_margin()

    def get_available_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_available_margin

    def get_total_available_margin(self) -> float | None:
        return self.get_available_margin()

    def get_unrealized_profit(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_unrealized_profit

    def get_total_unrealized_profit(self) -> float | None:
        return self.get_unrealized_profit()

    def get_total_wallet_balance(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_wallet_balance
