"""The order path: what gets ordered, how much, at what price, and when nothing does.

Everything here uses fakes. No test talks to Kalshi.
"""

from __future__ import annotations

import asyncio
import signal
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from sports_pipeline.realtime.app import edge_to_order_request, install_shutdown_handlers
from sports_pipeline.realtime.config import (
    EntropyConfig,
    FeeConfig,
    RealtimeConfig,
    RiskConfig,
    TargetSeriesConfig,
)
from sports_pipeline.realtime.discovery import DiscoveredMarket, MarketDiscoveryService
from sports_pipeline.realtime.events import (
    EdgeEvent,
    FillEvent,
    LifecycleEvent,
    OrderRequestEvent,
    TickEvent,
)
from sports_pipeline.realtime.execution.gateway import (
    OrderRejectedError,
    OrderResult,
    PaperGateway,
)
from sports_pipeline.realtime.execution.kalshi_payload import build_create_order
from sports_pipeline.realtime.execution.kalshi_rest import AsyncKalshiClient
from sports_pipeline.realtime.execution.order_manager import OrderManager
from sports_pipeline.realtime.model_loader import ModelCacheLoader
from sports_pipeline.realtime.processors.edge_processor import (
    EdgeProcessor,
    ModelCache,
    ModelCacheEntry,
)
from sports_pipeline.realtime.risk.risk_manager import RiskManager
from sports_pipeline.realtime.sizing.fee_model import taker_fee
from sports_pipeline.realtime.websocket.messages import TickerMsg, ts_to_datetime


def tick(ticker="T1", bid=0.49, ask=0.50, size=10_000, **kw) -> TickEvent:
    return TickEvent(
        ticker=ticker,
        yes_price=ask,
        no_price=1 - ask,
        yes_bid=bid,
        yes_ask=ask,
        yes_bid_size=size,
        yes_ask_size=size,
        **kw,
    )


def order(ticker="T1", count=50, price=50.0, side="yes") -> OrderRequestEvent:
    return OrderRequestEvent(ticker=ticker, side=side, action="buy", price=price, count=count)


def manager(*tickers, **kw) -> OrderManager:
    om = OrderManager(risk_config=kw.pop("risk_config", RiskConfig()), **kw)
    for name in tickers or ("T1",):
        om.update_quote(tick(name))
    return om


def edge(**kw) -> EdgeEvent:
    values = dict(
        ticker="T1",
        model_prob=0.65,
        market_prob=0.495,
        entry_price=0.50,
        raw_edge=0.15,
        tradable_edge=0.12,
        kelly_fraction=0.10,
        suggested_side="yes",
        confidence="high",
    )
    return EdgeEvent(**(values | kw))


class TestPaperOnly:
    async def test_default_gateway_is_paper(self):
        om = manager()
        assert isinstance(om._gateway, PaperGateway)
        assert (await om.handle_order_request(order())).startswith("paper-")

    def test_rest_client_cannot_write_orders(self):
        for name in ("place_order", "cancel_order", "cancel_all_orders", "_post", "_delete"):
            assert not hasattr(AsyncKalshiClient, name)

    @pytest.mark.parametrize("setting", [{"paper_mode": False}, {"papr_mode": True}])
    def test_old_or_mistyped_settings_are_errors(self, setting):
        with pytest.raises(ValidationError):
            RealtimeConfig(**setting)


class TestFillsAndLimits:
    async def test_paper_fill_is_booked_with_its_fee(self):
        om = manager()
        await om.handle_order_request(order(count=90))
        position = om.positions["T1"]
        assert (position.side, position.count) == ("yes", 90)
        assert position.cost == pytest.approx(45.0 + taker_fee(0.50, 90, FeeConfig()))

    async def test_redelivered_fill_counts_once(self):
        om = manager()
        fill = FillEvent(
            trade_id="x", order_id="o", ticker="T1", side="yes", action="buy", price=50, count=10
        )
        om.handle_fill(fill)
        om.handle_fill(fill)
        assert om.positions["T1"].count == 10

    async def test_repeated_ticks_give_one_order(self):
        om = manager()
        results = [await om.handle_order_request(order()) for _ in range(5)]
        assert sum(r is not None for r in results) == 1

    async def test_concurrent_requests_give_one_order(self):
        om = manager()
        results = await asyncio.gather(*(om.handle_order_request(order()) for _ in range(5)))
        assert sum(r is not None for r in results) == 1

    async def test_position_limit(self):
        om = manager()
        assert await om.handle_order_request(order(count=101)) is None

    async def test_exposure_limit_is_in_dollars(self):
        om = manager("T1", "T2", risk_config=RiskConfig(max_total_exposure=60.0))
        assert await om.handle_order_request(order("T1", count=80))
        assert await om.handle_order_request(order("T2", count=80)) is None

    async def test_fill_size_is_capped_by_the_quote(self):
        om = manager()
        om.update_quote(tick(size=7))
        await om.handle_order_request(order(count=50))
        assert om.positions["T1"].count == 7

    async def test_limit_below_the_ask_does_not_fill(self):
        om = manager()
        await om.handle_order_request(order(price=49.0))
        assert om.positions == {}


class TestLossLimits:
    async def test_losing_settlement_stops_new_orders(self):
        om = manager("T1", "T2", risk_config=RiskConfig(daily_loss_limit=20.0))
        await om.handle_order_request(order(count=100))
        om.handle_lifecycle(LifecycleEvent(ticker="T1", status="determined", result="no"))
        assert om.positions == {}
        assert om.risk.daily_pnl == pytest.approx(-50 - taker_fee(0.5, 100, FeeConfig()))
        assert not om.kill_switch.is_active
        assert await om.handle_order_request(order("T2")) is None

    async def test_winning_settlement_is_counted_once(self):
        om = manager()
        await om.handle_order_request(order(count=100))
        for status in ("determined", "settled"):
            om.handle_lifecycle(LifecycleEvent(ticker="T1", status=status, result="yes"))
        assert om.risk.daily_pnl == pytest.approx(50 - taker_fee(0.5, 100, FeeConfig()))

    async def test_falling_price_trips_before_settlement(self):
        om = manager("T1", "T2", risk_config=RiskConfig(daily_loss_limit=20.0))
        await om.handle_order_request(order(count=100))
        om.update_quote(tick(bid=0.20, ask=0.21))
        assert await om.handle_order_request(order("T2")) is None

    async def test_unknown_settlement_trips(self):
        om = manager()
        await om.handle_order_request(order())
        om.handle_lifecycle(LifecycleEvent(ticker="T1", status="determined", result="scalar"))
        assert not om.kill_switch.is_active

    def test_emergency_level_is_reachable(self):
        risk = RiskManager(RiskConfig())
        risk.state.realized_pnl = -1500.0
        assert risk.check().level == "emergency"


class Gateway:
    def __init__(self, error: BaseException) -> None:
        self.place = AsyncMock(side_effect=error)


class TestFailsClosed:
    async def test_tripped_kill_switch(self):
        om = manager()
        om.kill_switch.trip("test")
        assert await om.handle_order_request(order()) is None

    async def test_no_quote(self):
        assert await OrderManager(RiskConfig()).handle_order_request(order()) is None

    async def test_one_sided_quote_drops_the_old_one(self):
        om = manager()
        om.update_quote(tick(bid=0.0))
        assert await om.handle_order_request(order()) is None

    async def test_old_quote(self):
        om = manager()
        om.update_quote(tick(timestamp=datetime.now(UTC) - timedelta(minutes=5)))
        assert await om.handle_order_request(order()) is None

    async def test_quote_without_a_timestamp(self):
        om = manager()
        om.update_quote(tick(timestamp=ts_to_datetime(0)))
        assert await om.handle_order_request(order()) is None

    async def test_after_disconnect(self):
        om = manager()
        om.on_disconnect()
        assert await om.handle_order_request(order()) is None

    async def test_risk_check_that_raises(self):
        om = manager()
        om.risk.check_order = None  # calling it raises
        assert await om.handle_order_request(order()) is None
        assert om.positions == {}

    async def test_timeout_is_not_retried_and_stops_everything(self):
        gateway = Gateway(TimeoutError())
        om = manager("T1", "T2", gateway=gateway)
        assert await om.handle_order_request(order()) is None
        assert await om.handle_order_request(order("T2")) is None
        gateway.place.assert_awaited_once()
        assert not om.kill_switch.is_active

    async def test_cancellation_mid_order_stops_everything(self):
        om = manager(gateway=Gateway(asyncio.CancelledError()))
        with pytest.raises(asyncio.CancelledError):
            await om.handle_order_request(order())
        assert not om.kill_switch.is_active

    async def test_repeated_rejections_stop_everything(self):
        names = [f"T{i}" for i in range(5)]
        om = manager(*names, gateway=Gateway(OrderRejectedError("no")))
        for name in names:
            await om.handle_order_request(order(name))
        assert not om.kill_switch.is_active

    async def test_overfill_stops_everything(self):
        fill = FillEvent(
            trade_id="x", order_id="o", ticker="T1", side="yes", action="buy", price=50, count=99
        )
        om = manager(
            gateway=type("G", (), {"place": AsyncMock(return_value=OrderResult("o", [fill]))})()
        )
        await om.handle_order_request(order(count=10))
        assert not om.kill_switch.is_active


class TestPricesAndSizes:
    def test_no_is_sent_as_an_ask_at_the_yes_price(self):
        body = build_create_order(order(side="no", price=40.0, count=10), "id-1")
        assert (body["side"], body["price"], body["count"]) == ("ask", "0.6000", "10.00")

    def test_yes_is_sent_as_a_bid(self):
        body = build_create_order(order(price=56.5), "id-1")
        assert (body["side"], body["price"]) == ("bid", "0.5650")

    def test_size_is_dollars_staked_over_dollars_per_contract(self):
        # $1,000 at $0.50 plus a $0.0175 fee a contract
        assert edge_to_order_request(edge(), bankroll=10_000).count == 1932

    def test_size_respects_the_position_limit(self):
        assert edge_to_order_request(edge(), bankroll=10_000, max_contracts=100).count == 100

    def test_fee_rounds_up_to_a_cent(self):
        assert taker_fee(0.50, 100, FeeConfig()) == 1.75
        assert taker_fee(0.50, 1, FeeConfig()) == 0.02

    async def test_no_side_is_priced_from_the_yes_bid(self):
        cache = ModelCache()
        cache.put(ModelCacheEntry("T1", 0.30, 0.0, "elo"))
        result = EdgeProcessor(RealtimeConfig(), cache).evaluate(tick(bid=0.48, ask=0.52))
        assert (result.suggested_side, result.entry_price) == ("no", 0.52)

    def test_edge_inside_the_spread_is_not_an_edge(self):
        cache = ModelCache()
        cache.put(ModelCacheEntry("T1", 0.50, 0.0, "elo"))
        result = EdgeProcessor(RealtimeConfig(), cache).evaluate(tick(bid=0.40, ask=0.60))
        assert result.reject_reason == "zero_edge"


class TestMarketData:
    def test_current_ticker_fields(self):
        msg = TickerMsg.model_validate(
            {"market_ticker": "T1", "yes_bid_dollars": "0.4500", "yes_ask_dollars": "0.4700"}
        )
        assert (msg.yes_bid_dollars, msg.yes_ask_dollars) == (0.45, 0.47)

    async def test_discovery_reads_current_fields(self):
        client = AsyncMock()
        client.list_markets.return_value = {
            "markets": [{"ticker": "T1", "yes_bid_dollars": "0.4500", "yes_ask_dollars": "0.4700"}]
        }
        service = MarketDiscoveryService(
            client, TargetSeriesConfig(series_tickers=["KXNBA"]), EntropyConfig()
        )
        assert [m.ticker for m in await service.discover()] == ["T1"]
        assert client.list_markets.call_args.kwargs["status"] == "open"

    def test_unrated_teams_get_no_probability(self):
        market = DiscoveredMarket("T1", "Nobody vs Nothing", 0.5, "KXNBA")
        assert ModelCacheLoader()._compute_entry(market) is None


async def test_ctrl_c_stops_on_every_platform():
    previous = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
    stopped = asyncio.Event()
    try:
        install_shutdown_handlers(asyncio.get_running_loop(), stopped.set)
        signal.raise_signal(signal.SIGINT)
        await asyncio.wait_for(stopped.wait(), timeout=5)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
