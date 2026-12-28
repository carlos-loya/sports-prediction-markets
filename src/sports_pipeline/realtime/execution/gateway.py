"""Where approved orders go. The only gateway in this repository is a simulation.

There is no live gateway, so no setting, environment variable or typo can send a real order.
Adding one is a code change, and it would also have to reconcile positions with the exchange
before trading, which nothing here does.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Protocol

from sports_pipeline.realtime.config import FeeConfig
from sports_pipeline.realtime.events import FillEvent, OrderRequestEvent, OrderSide, Quote
from sports_pipeline.realtime.execution.kalshi_payload import build_create_order
from sports_pipeline.realtime.sizing.fee_model import taker_fee
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)


class OrderRejectedError(Exception):
    """The order was definitely not accepted. Any other error means the outcome is unknown."""


@dataclass
class OrderResult:
    order_id: str
    fills: list[FillEvent] = field(default_factory=list)


class OrderGateway(Protocol):
    async def place(
        self, order: OrderRequestEvent, quote: Quote, client_order_id: str
    ) -> OrderResult: ...


class PaperGateway:
    """Simulates an immediate-or-cancel order against the best quote.

    Fills at the current ask if the limit reaches it, up to the size shown there, and charges
    the estimated taker fee. It ignores queue position, latency and market impact.
    """

    def __init__(self, fees: FeeConfig | None = None) -> None:
        self._fees = fees or FeeConfig()

    async def place(
        self, order: OrderRequestEvent, quote: Quote, client_order_id: str
    ) -> OrderResult:
        payload = build_create_order(order, client_order_id)
        order_id = f"paper-{uuid.uuid4().hex[:12]}"
        ask = quote.ask_cents(order.side)
        available = int(quote.yes_ask_size if order.side == OrderSide.YES else quote.yes_bid_size)
        count = min(order.count, available) if order.price >= ask else 0
        log.info("paper_order", order_id=order_id, filled=count, would_send=payload)
        if count < 1:
            return OrderResult(order_id)
        fill = FillEvent(
            trade_id=f"{order_id}-1",
            order_id=order_id,
            ticker=order.ticker,
            side=order.side,
            action=order.action,
            price=ask,
            count=count,
            fee=taker_fee(ask / 100, count, self._fees),
        )
        return OrderResult(order_id, [fill])
