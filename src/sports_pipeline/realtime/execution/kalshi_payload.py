"""The request body Kalshi's Create Order (V2) endpoint documents. Nothing here sends it.

https://docs.kalshi.com/api-reference/orders/create-order-v2 (checked 2026-12-28): one book,
quoted from the YES side. ``bid`` buys YES, ``ask`` sells YES, which is how NO is bought at
``1 - price``. ``price`` is the YES price in fixed-point dollars and ``count`` is a fixed-point
number of contracts, both sent as strings.
"""

from __future__ import annotations

from decimal import Decimal

from sports_pipeline.realtime.events import OrderAction, OrderRequestEvent, OrderSide


def build_create_order(order: OrderRequestEvent, client_order_id: str) -> dict[str, str]:
    """Build the body for a buy order. ``order.price`` is in cents for the side being bought."""
    if order.action != OrderAction.BUY:
        raise ValueError("only entry (buy) orders are supported")
    if not 0 < order.price < 100 or order.count < 1:
        raise ValueError(f"invalid price or count: {order.price}, {order.count}")

    price = Decimal(str(order.price)) / 100
    if order.side == OrderSide.NO:
        price = 1 - price

    return {
        "ticker": order.ticker,
        "client_order_id": client_order_id,
        "side": "bid" if order.side == OrderSide.YES else "ask",
        "count": f"{order.count}.00",
        "price": f"{price:.4f}",
        "time_in_force": "immediate_or_cancel",
        "self_trade_prevention_type": "taker_at_cross",
    }
