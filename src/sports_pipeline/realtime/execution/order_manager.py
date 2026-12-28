"""The one path an order can take: checks, gateway, then fills into the risk book.

It fails closed. No order is placed when a check fails or raises, when the quote is missing or
old, or once the kill switch has tripped. An order whose outcome is unknown is never retried:
it trips the kill switch. The kill switch stays tripped until the process is restarted.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable
from datetime import UTC, datetime

from sports_pipeline.realtime.config import FeeConfig, RiskConfig
from sports_pipeline.realtime.events import (
    FillEvent,
    LifecycleEvent,
    OrderAction,
    OrderRequestEvent,
    Quote,
    TickEvent,
)
from sports_pipeline.realtime.execution.gateway import (
    OrderGateway,
    OrderRejectedError,
    PaperGateway,
)
from sports_pipeline.realtime.risk.kill_switch import KillSwitch
from sports_pipeline.realtime.risk.risk_manager import Position, RiskManager
from sports_pipeline.realtime.sizing.fee_model import taker_fee
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)


class OrderManager:
    """Owns the risk manager and kill switch. Paper trading unless given another gateway."""

    def __init__(
        self,
        risk_config: RiskConfig,
        gateway: OrderGateway | None = None,
        fees: FeeConfig | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._config = risk_config
        self._fees = fees or FeeConfig()
        self._gateway = gateway or PaperGateway(self._fees)
        self._clock = clock
        self.risk = RiskManager(risk_config)
        self.kill_switch = KillSwitch(config=risk_config)
        self._quotes: dict[str, Quote] = {}
        self._tried: set[str] = set()  # one entry per market: a repeated tick is not a new order
        self._seen_trades: set[str] = set()
        self._day = clock().date()
        self._lock = asyncio.Lock()
        self.orders_placed = 0

    @property
    def positions(self) -> dict[str, Position]:
        return dict(self.risk.state.positions)

    # -- market data --

    def update_quote(self, tick: TickEvent) -> None:
        quote = Quote.from_tick(tick)
        if quote is None:
            self._quotes.pop(tick.ticker, None)
            return
        self._quotes[tick.ticker] = quote
        self.risk.mark(tick.ticker, quote)
        self._check_losses()

    def on_disconnect(self) -> None:
        """Forget quotes, so nothing trades until fresh ones arrive. Marks are kept."""
        self._quotes.clear()

    def handle_lifecycle(self, event: LifecycleEvent) -> None:
        if event.status in ("determined", "settled"):
            self._quotes.pop(event.ticker, None)
            self._tried.add(event.ticker)
            if event.ticker not in self.risk.state.positions:
                return
            if event.result not in ("yes", "no"):
                self.kill_switch.trip(f"unknown settlement for {event.ticker}: {event.result!r}")
                return
            self._roll_day()
            self.risk.settle(event.ticker, event.result)
            self._check_losses()
        elif event.status in ("deactivated", "closed"):
            self._quotes.pop(event.ticker, None)

    def handle_fill(self, event: FillEvent) -> None:
        """The only way a fill enters the book. Redelivered fills are ignored."""
        key = event.trade_id or f"{event.order_id}:{event.count}:{event.price}"
        if key in self._seen_trades:
            return
        self._seen_trades.add(key)
        self._roll_day()
        try:
            self.risk.apply_fill(event)
        except ValueError as exc:
            self.kill_switch.trip(f"fill could not be booked: {exc}")
            return
        self._check_losses()

    # -- orders --

    async def handle_order_request(self, order: OrderRequestEvent) -> str | None:
        """Place an order if every check passes. Returns its id, or None."""
        async with self._lock:
            try:
                reason = self._check(order)
            except Exception:
                log.exception("order_check_failed", ticker=order.ticker)
                self.kill_switch.on_error("order check raised")
                return None
            if reason:
                log.info("order_refused", ticker=order.ticker, reason=reason)
                return None

            self._tried.add(order.ticker)
            client_order_id = str(uuid.uuid4())
            try:
                result = await self._gateway.place(
                    order, self._quotes[order.ticker], client_order_id
                )
            except OrderRejectedError as exc:
                log.warning("order_rejected", ticker=order.ticker, reason=str(exc))
                self.kill_switch.on_error(str(exc))
                return None
            except BaseException as exc:
                # Timeout, dropped connection, cancellation: it may have been accepted.
                self.kill_switch.trip(f"order outcome unknown ({client_order_id}): {exc!r}")
                if not isinstance(exc, Exception):
                    raise
                return None

            if sum(f.count for f in result.fills) > order.count:
                self.kill_switch.trip(f"overfill on {order.ticker}")
            self.orders_placed += 1
            for fill in result.fills:
                self.handle_fill(fill)
            return result.order_id

    def _check(self, order: OrderRequestEvent) -> str | None:
        self._roll_day()
        self._check_losses()
        if not self.kill_switch.is_active:
            return "kill_switch"
        if order.action != OrderAction.BUY:
            return "only_entries_supported"
        if order.count < 1 or not 0 < order.price < 100:
            return "invalid_order"
        quote = self._quotes.get(order.ticker)
        if quote is None:
            return "no_quote"
        age = (self._clock() - quote.timestamp).total_seconds()
        if not -5 <= age <= self._config.max_quote_age_seconds:
            return "stale_quote"
        if order.ticker in self._tried or order.ticker in self.risk.state.positions:
            return "already_traded"
        cost = order.count * order.price / 100
        cost += taker_fee(order.price / 100, order.count, self._fees)
        return self.risk.check_order(order.ticker, order.count, cost)

    def _roll_day(self) -> None:
        today = self._clock().date()
        if today != self._day:
            self._day = today
            self.risk.reset_daily()

    def _check_losses(self) -> None:
        self.kill_switch.on_daily_loss(self.risk.daily_pnl)
