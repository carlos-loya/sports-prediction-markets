#!/usr/bin/env python
"""Offline walk through the order path with made-up prices and probabilities.

No network, no Kafka, no database, no credentials. Run: uv run python scripts/demo_paper.py
"""

from __future__ import annotations

import asyncio
import logging

import structlog

from sports_pipeline.realtime.app import edge_to_order_request
from sports_pipeline.realtime.config import RealtimeConfig, RiskConfig
from sports_pipeline.realtime.events import LifecycleEvent, TickEvent
from sports_pipeline.realtime.execution.order_manager import OrderManager
from sports_pipeline.realtime.processors.edge_processor import (
    EdgeProcessor,
    ModelCache,
    ModelCacheEntry,
)


def tick(ticker: str, bid: float, ask: float) -> TickEvent:
    return TickEvent(
        ticker=ticker,
        yes_price=ask,
        no_price=1 - ask,
        yes_bid=bid,
        yes_ask=ask,
        yes_bid_size=500,
        yes_ask_size=500,
    )


async def main() -> None:
    structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(logging.CRITICAL))
    config = RealtimeConfig(risk=RiskConfig(daily_loss_limit=40.0))
    models = ModelCache()
    # "The model thinks YES is 65% likely" (invented)
    for ticker in ("DEMO-GAME-1", "DEMO-GAME-2"):
        models.put(ModelCacheEntry(ticker, 0.65, 0.02, "made_up"))
    processor = EdgeProcessor(config, models)
    manager = OrderManager(risk_config=config.risk, fees=config.fees)

    async def see(label: str, quote: TickEvent) -> None:
        manager.update_quote(quote)
        edge = processor.evaluate(quote)
        order = edge_to_order_request(
            edge, config.bankroll, config.risk.max_position_per_market, config.fees
        )
        if order is None:
            print(f"{label}: no order ({edge.reject_reason})")
            return
        placed = await manager.handle_order_request(order)
        outcome = f"paper order {placed}" if placed else "refused"
        print(f"{label}: want {order.count} {order.side.upper()} at {order.price:g}c -> {outcome}")

    await see("1. game 1, edge found  ", tick("DEMO-GAME-1", 0.49, 0.50))
    held = manager.positions["DEMO-GAME-1"]
    print(f"   position: {held.count} {held.side}, ${held.cost:.2f} at risk with fee")
    await see("2. same market again   ", tick("DEMO-GAME-1", 0.49, 0.50))
    manager.handle_lifecycle(LifecycleEvent(ticker="DEMO-GAME-1", status="determined", result="no"))
    print(f"3. game 1 lost          : day P&L ${manager.risk.daily_pnl:.2f}, limit -$40")
    print(f"   kill switch          : {manager.kill_switch.state.value}")
    await see("4. game 2, edge found  ", tick("DEMO-GAME-2", 0.49, 0.50))


if __name__ == "__main__":
    asyncio.run(main())
