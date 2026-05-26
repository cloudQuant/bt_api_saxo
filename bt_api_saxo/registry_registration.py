from __future__ import annotations

from bt_api_base.balance_utils import simple_balance_handler
from bt_api_base.registry import ExchangeRegistry

from bt_api_saxo.exchange_data import SaxoExchangeDataStock
from bt_api_saxo.runtime.feed import SaxoRequestDataStock


def _saxo_subscribe_handler(data_queue, exchange_params, topics, bt_api):
    kwargs = dict(exchange_params.items()) if hasattr(exchange_params, "items") else dict(exchange_params or {})
    feed = SaxoRequestDataStock(data_queue, **kwargs)
    for topic in topics:
        topic_name = str(topic.get("topic") or "").strip().lower()
        symbol = str(topic.get("symbol") or "").strip().upper()
        if topic_name in {"ticker", "market_data"} and symbol:
            data_queue.put(feed.get_tick(symbol))
        elif topic_name == "kline" and symbol:
            period = str(topic.get("period") or "1D")
            count = int(topic.get("count") or 1)
            bars = feed.get_kline(symbol, period, count=count)
            bars.init_data()
            for row in bars.get_data():
                data_queue.put(row)


def register_saxo(registry: ExchangeRegistry) -> None:
    registry.register_feed("SAXO___STK", SaxoRequestDataStock)
    registry.register_exchange_data("SAXO___STK", SaxoExchangeDataStock)
    registry.register_balance_handler("SAXO___STK", simple_balance_handler)
    registry.register_stream("SAXO___STK", "subscribe", _saxo_subscribe_handler)
