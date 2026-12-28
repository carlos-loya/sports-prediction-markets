"""Kalshi taker fee and slippage model.

The general taker fee is ``0.07 x contracts x price x (1 - price)`` dollars, with price in
dollars, rounded up. Some series use a different multiplier or fee type, so this is an estimate
for paper trading, not a statement of what an account would be charged. Fees are rounded up to
the next cent, which errs on the expensive side.
"""

from __future__ import annotations

from decimal import ROUND_CEILING, Decimal

from sports_pipeline.realtime.config import FeeConfig


def fee_per_contract(price: float, config: FeeConfig) -> float:
    """Unrounded taker fee in dollars for one contract at ``price`` dollars."""
    return config.taker_fee_coefficient * price * (1.0 - price)


def taker_fee(price: float, count: int, config: FeeConfig) -> float:
    """Taker fee in dollars for a whole order, rounded up to the next cent."""
    p = Decimal(str(price))
    raw = Decimal(str(config.taker_fee_coefficient)) * count * p * (1 - p)
    return float(raw.quantize(Decimal("0.01"), rounding=ROUND_CEILING))


def compute_tradable_edge(raw_edge: float, price: float, config: FeeConfig) -> float:
    """Edge left after the fee at ``price`` and an allowance for slippage."""
    return raw_edge - fee_per_contract(price, config) - config.slippage_cents / 100.0


def is_tradable(raw_edge: float, price: float, config: FeeConfig) -> bool:
    return compute_tradable_edge(raw_edge, price, config) >= config.min_tradable_edge
