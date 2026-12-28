"""Risk book: positions, dollar exposure and the day's profit and loss."""

from __future__ import annotations

from dataclasses import dataclass, field

from sports_pipeline.realtime.config import RiskConfig
from sports_pipeline.realtime.events import (
    FillEvent,
    OrderAction,
    Quote,
    RiskAlertEvent,
    RiskLevel,
)
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)


@dataclass
class Position:
    ticker: str
    side: str
    count: int = 0
    cost: float = 0.0  # dollars paid, fees included
    mark: float = 0.0  # dollars per contract that could be got for it now


@dataclass
class RiskState:
    positions: dict[str, Position] = field(default_factory=dict)
    realized_pnl: float = 0.0  # today
    level: RiskLevel = RiskLevel.NORMAL


class RiskManager:
    """Dollar limits. A settled contract pays $1 to the winning side and $0 to the other."""

    def __init__(self, config: RiskConfig) -> None:
        self._config = config
        self.state = RiskState()

    @property
    def level(self) -> RiskLevel:
        return self.state.level

    @property
    def total_exposure(self) -> float:
        """Dollars at risk: the most the open positions can lose."""
        return sum(p.cost for p in self.state.positions.values())

    @property
    def daily_pnl(self) -> float:
        """Realized today, plus open positions marked to the bid."""
        unrealized = sum(p.count * p.mark - p.cost for p in self.state.positions.values())
        return self.state.realized_pnl + unrealized

    def apply_fill(self, fill: FillEvent) -> None:
        if fill.action != OrderAction.BUY or fill.count < 1 or not 0 < fill.price < 100:
            raise ValueError(f"unexpected fill: {fill.action} {fill.count} at {fill.price}")
        position = self.state.positions.get(fill.ticker)
        if position is None:
            position = Position(fill.ticker, fill.side, mark=fill.price / 100)
            self.state.positions[fill.ticker] = position
        elif position.side != fill.side:
            raise ValueError(f"fill on the opposite side of an open position: {fill.ticker}")
        position.count += fill.count
        position.cost += fill.count * fill.price / 100 + fill.fee

    def mark(self, ticker: str, quote: Quote) -> None:
        position = self.state.positions.get(ticker)
        if position:
            position.mark = quote.bid_cents(position.side) / 100

    def settle(self, ticker: str, result: str) -> None:
        position = self.state.positions.pop(ticker)
        payout = position.count if position.side == result else 0
        self.state.realized_pnl += payout - position.cost

    def check_order(self, ticker: str, count: int, cost: float) -> str | None:
        """Why an order would break a limit, or None."""
        position = self.state.positions.get(ticker)
        if (position.count if position else 0) + count > self._config.max_position_per_market:
            return "position_limit"
        if self.total_exposure + cost > self._config.max_total_exposure:
            return "exposure_limit"
        if self.daily_pnl <= -self._config.daily_loss_limit:
            return "daily_loss_limit"
        return None

    def check(self) -> RiskAlertEvent | None:
        """The most serious limit currently breached, if any."""
        pnl = self.daily_pnl
        alert = None
        if pnl <= -self._config.emergency_loss_limit:
            alert = RiskAlertEvent(
                level=RiskLevel.EMERGENCY, reason=f"Emergency loss {pnl:.2f}", action="shutdown"
            )
        elif pnl <= -self._config.daily_loss_limit:
            alert = RiskAlertEvent(
                level=RiskLevel.CRITICAL, reason=f"Daily loss {pnl:.2f}", action="cancel_all"
            )
        elif self.total_exposure > self._config.max_total_exposure:
            alert = RiskAlertEvent(
                level=RiskLevel.CRITICAL,
                reason=f"Total exposure {self.total_exposure:.2f}",
                action="cancel_all",
            )
        else:
            for ticker, position in self.state.positions.items():
                if position.count > self._config.max_position_per_market:
                    alert = RiskAlertEvent(
                        level=RiskLevel.ELEVATED,
                        reason=f"Position limit exceeded: {ticker} = {position.count}",
                        ticker=ticker,
                        action="cancel_ticker",
                    )
                    break
        self.state.level = alert.level if alert else RiskLevel.NORMAL
        return alert

    def reset_daily(self) -> None:
        self.state.realized_pnl = 0.0
        self.state.level = RiskLevel.NORMAL
