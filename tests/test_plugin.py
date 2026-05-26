from bt_api_base.plugins.protocol import PluginInfo
from bt_api_base.registry import ExchangeRegistry

from bt_api_saxo import __version__
from bt_api_saxo.exchange_data import SaxoExchangeDataStock
from bt_api_saxo.gateway.adapter import SaxoGatewayAdapter
from bt_api_saxo.plugin import register_plugin
from bt_api_saxo.runtime.feed import SaxoRequestDataStock


class _RuntimeFactory:
    adapters: dict[str, type] = {}

    @classmethod
    def register_adapter(cls, exchange: str, adapter: type) -> None:
        cls.adapters[exchange] = adapter


def test_register_plugin_returns_plugin_info() -> None:
    _RuntimeFactory.adapters = {}
    ExchangeRegistry.clear()

    info = register_plugin(ExchangeRegistry, _RuntimeFactory)

    assert isinstance(info, PluginInfo)
    assert info.name == "bt_api_saxo"
    assert info.version == __version__
    assert info.core_requires == ">=0.15,<1.0"
    assert info.supported_exchanges == ("SAXO___STK",)
    assert info.supported_asset_types == ("STK",)
    assert _RuntimeFactory.adapters["SAXO"] is SaxoGatewayAdapter
    assert ExchangeRegistry.get_feed_class("SAXO___STK") is SaxoRequestDataStock
    assert ExchangeRegistry.get_exchange_data_class("SAXO___STK") is SaxoExchangeDataStock
    assert ExchangeRegistry.get_balance_handler("SAXO___STK") is not None
    assert ExchangeRegistry.get_stream_class("SAXO___STK", "subscribe") is not None
