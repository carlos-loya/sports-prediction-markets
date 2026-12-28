"""Run against the code as it was, to confirm each problem."""

from unittest.mock import AsyncMock

import pytest

from sports_pipeline.realtime.app import edge_to_order_request
from sports_pipeline.realtime.config import EntropyConfig, RiskConfig, TargetSeriesConfig
from sports_pipeline.realtime.discovery import DiscoveredMarket, MarketDiscoveryService
from sports_pipeline.realtime.events import EdgeEvent, FillEvent, OrderRequestEvent
from sports_pipeline.realtime.execution.kalshi_rest import AsyncKalshiClient
from sports_pipeline.realtime.execution.order_manager import OrderManager
from sports_pipeline.realtime.model_loader import ModelCacheLoader
from sports_pipeline.realtime.risk.risk_manager import RiskManager
from sports_pipeline.realtime.websocket.messages import TickerMsg


def req(ticker="T1", count=50, price=50.0, side="yes"):
    return OrderRequestEvent(ticker=ticker, side=side, action="buy", price=price, count=count)


def fill(action, price, count):
    return FillEvent(order_id="o", ticker="T1", side="yes", action=action, price=price, count=count)


def manager(**kw):
    return OrderManager(client=AsyncMock(), risk_config=RiskConfig(), **kw)


async def test_manager_defaults_to_paper():
    client = AsyncMock()
    client.place_order.return_value = {"order": {"order_id": "live"}}
    await OrderManager(client=client, risk_config=RiskConfig()).handle_order_request(req())
    client.place_order.assert_not_called()


async def test_paper_orders_fill_and_limits_apply():
    om = manager(paper_mode=True)
    for _ in range(3):
        await om.handle_order_request(req(count=90))
    assert om.positions["T1"].yes_count <= 100


async def test_loss_stops_new_orders():
    om = manager(paper_mode=True)
    om.handle_fill(fill("buy", 90.0, 1000))
    om.handle_fill(fill("sell", 1.0, 1000))
    assert await om.handle_order_request(req(ticker="T2")) is None


def test_manager_has_kill_switch_and_risk_manager():
    om = manager(paper_mode=True)
    assert om.kill_switch and om.risk


def test_emergency_loss_is_reachable():
    risk = RiskManager(RiskConfig())
    risk.update_pnl(-1500.0)
    assert risk.check().level == "emergency"


async def test_no_order_price_on_the_wire():
    client = AsyncKalshiClient("", "")
    client._post = AsyncMock(return_value={})
    await client.place_order("T1", "no", "buy", 10, 40)
    assert client._post.call_args.args[1].get("yes_price") != 40


def test_size_is_in_contracts():
    edge = EdgeEvent(ticker="T1", model_prob=0.65, market_prob=0.5, raw_edge=0.15,
                     tradable_edge=0.07, kelly_fraction=0.10, suggested_side="yes",
                     confidence="high")
    # 10% of $10,000 is $1,000, which buys about 2,000 contracts at $0.50
    assert edge_to_order_request(edge, bankroll=10000.0).count > 1900


def test_current_ticker_message_is_read():
    msg = TickerMsg.model_validate({"market_ticker": "T1", "yes_bid_dollars": "0.4500",
                                    "yes_ask_dollars": "0.4700", "price_dollars": "0.4600"})
    assert getattr(msg, "yes_ask", 0) > 0


async def test_discovery_reads_current_markets():
    client = AsyncMock()
    client.list_markets.return_value = {"markets": [{"ticker": "T1", "yes_bid_dollars": "0.4500",
                                                     "yes_ask_dollars": "0.4700"}]}
    service = MarketDiscoveryService(client, TargetSeriesConfig(series_tickers=["KXNBA"]),
                                     EntropyConfig())
    assert await service.discover()
    assert client.list_markets.call_args.kwargs["status"] == "open"


def test_unknown_teams_get_no_probability():
    market = DiscoveredMarket("T1", "Nobody vs Nothing", 0.5, "KXNBA")
    assert ModelCacheLoader()._compute_entry(market) is None
