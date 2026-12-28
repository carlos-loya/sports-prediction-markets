"""Runs the real app.main() with in-memory stand-ins for Kafka and Kalshi, then stops it."""

from __future__ import annotations

import asyncio
import signal

from sports_pipeline.config import Settings
from sports_pipeline.constants import TOPIC_LIFECYCLE, TOPIC_TICKS
from sports_pipeline.realtime import app
from sports_pipeline.realtime.events import LifecycleEvent, TickEvent, deserialize_event
from sports_pipeline.realtime.processors.edge_processor import ModelCacheEntry


class Bus:
    def __init__(self) -> None:
        self.queues: dict[str, list[asyncio.Queue]] = {}

    async def publish(self, topic, event) -> None:
        for queue in self.queues.get(topic, []):
            queue.put_nowait(event.to_json())


async def test_app_orders_through_the_risk_checks_and_stops_on_ctrl_c(monkeypatch, tmp_path):
    bus = Bus()
    managers = []

    class Producer:
        def __init__(self, config): ...
        async def start(self): ...
        async def stop(self): ...
        async def send(self, topic, event, key=None):
            await bus.publish(topic, event)

    class Consumer:
        def __init__(self, config, topics, group_id, handler):
            self.queue, self.handler = asyncio.Queue(), handler
            for topic in topics:
                bus.queues.setdefault(topic, []).append(self.queue)

        async def start(self): ...
        async def stop(self): ...
        async def consume(self):
            while True:
                await self.handler(deserialize_event(await self.queue.get()))

    class Rest:
        def __init__(self, **kwargs): ...
        async def start(self): ...
        async def stop(self): ...
        async def list_markets(self, **kwargs):
            return {"markets": []}

    class Manager(app.OrderManager):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            managers.append(self)

    def load(self, markets, cache):
        for ticker in ("T1", "T2"):
            cache.put(ModelCacheEntry(ticker, 0.65, 0.0, "made_up"))

    async def no_topics(servers): ...

    settings = Settings(storage={"duckdb_path": str(tmp_path / "none.duckdb")})
    settings.kalshi_api_key_id = settings.kalshi_private_key_path = ""
    settings.realtime.risk.daily_loss_limit = 20.0
    for name, fake in [("KafkaEventProducer", Producer), ("KafkaEventConsumer", Consumer),
                       ("AsyncKalshiClient", Rest), ("OrderManager", Manager),
                       ("create_topics", no_topics), ("get_settings", lambda: settings)]:
        monkeypatch.setattr(app, name, fake)
    monkeypatch.setattr(app.ModelCacheLoader, "load", load)
    previous = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}

    def tick(ticker):
        return TickEvent(ticker=ticker, yes_price=0.5, no_price=0.5, yes_bid=0.49,
                         yes_ask=0.5, yes_bid_size=500, yes_ask_size=500)

    async def until(condition):
        async with asyncio.timeout(5):
            while not condition():
                await asyncio.sleep(0.01)

    running = asyncio.create_task(app.main())
    try:
        await until(lambda: managers and TOPIC_LIFECYCLE in bus.queues)
        manager = managers[0]
        # let discovery run once, which loads the models
        await asyncio.sleep(0.05)

        await bus.publish(TOPIC_TICKS, tick("T1"))
        await bus.publish(TOPIC_TICKS, tick("T1"))
        await until(lambda: "T1" in manager.positions)
        await asyncio.sleep(0.05)
        assert manager.orders_placed == 1
        assert manager.positions["T1"].count == 100  # the position limit

        await bus.publish(
            TOPIC_LIFECYCLE, LifecycleEvent(ticker="T1", status="determined", result="no")
        )
        await until(lambda: not manager.kill_switch.is_active)
        await bus.publish(TOPIC_TICKS, tick("T2"))
        await asyncio.sleep(0.1)
        assert manager.orders_placed == 1

        signal.raise_signal(signal.SIGINT)
        await asyncio.wait_for(running, timeout=5)
    finally:
        running.cancel()
        for sig, handler in previous.items():
            signal.signal(sig, handler)
