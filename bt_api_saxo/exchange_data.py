from __future__ import annotations

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

from bt_api_saxo.auth import LIVE_BASE_URL, SIM_BASE_URL

SIM_WSS_URL = "wss://streaming.saxobank.com/sim/openapi/streamingws/connect"
LIVE_WSS_URL = "wss://streaming.saxobank.com/openapi/streamingws/connect"

__all__ = ["SaxoExchangeData", "SaxoExchangeDataStock"]


class SaxoExchangeData(ExchangeData):
    def __init__(self, asset_type: str = "STK", paper: bool = True) -> None:
        super().__init__()
        self.exchange_name = "SAXO"
        self.asset_type = asset_type
        self.rest_url = SIM_BASE_URL if paper else LIVE_BASE_URL
        self.wss_url = SIM_WSS_URL if paper else LIVE_WSS_URL
        self.acct_wss_url = self.wss_url
        self.rest_paths = {
            "get_account": "/port/v1/accounts/me",
            "get_balances": "/port/v1/balances/me",
            "get_positions": "/port/v1/positions/me",
            "get_orders": "/trade/v2/orders",
            "get_quote": "/trade/v1/infoprices",
            "get_history": "/chart/v1/charts",
        }
        self.kline_periods = {
            "1Min": "Minute",
            "1D": "Day",
            "1W": "Week",
        }
        self.reverse_kline_periods = {value: key for key, value in self.kline_periods.items()}
        self.legal_currency = ["USD"]

    def get_rest_path(self, key: str) -> str:
        path = self.rest_paths.get(key)
        if not path:
            self.raise_path_error(self.exchange_name, key)
        return str(path)

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        path = self.get_rest_path(key).format(**params)
        return "GET", f"{self.rest_url}{path}"


class SaxoExchangeDataStock(SaxoExchangeData):
    def __init__(self) -> None:
        super().__init__(asset_type="STK", paper=True)
