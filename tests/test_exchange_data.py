from bt_api_saxo import SaxoExchangeDataStock
from bt_api_saxo.exchange_data import SaxoExchangeData


def test_exchange_data_stock_exposes_expected_rest_url_and_exchange_name() -> None:
    data = SaxoExchangeDataStock()

    assert isinstance(data, SaxoExchangeData)
    assert data.exchange_name == "SAXO"
    assert data.rest_url.startswith("https://")
    assert data.wss_url.startswith("wss://")
