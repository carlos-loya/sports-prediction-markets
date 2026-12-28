"""Tests for the edge to order bridge in app.py."""

from __future__ import annotations

from sports_pipeline.realtime.app import edge_to_order_request
from sports_pipeline.realtime.events import EdgeEvent


def _make_edge(
    ticker: str = "T1",
    model_prob: float = 0.65,
    market_prob: float = 0.50,
    raw_edge: float = 0.15,
    tradable_edge: float = 0.07,
    kelly_fraction: float = 0.10,
    suggested_side: str = "yes",
    confidence: str = "high",
    rejected: bool = False,
    reject_reason: str = "",
) -> EdgeEvent:
    return EdgeEvent(
        ticker=ticker,
        model_prob=model_prob,
        market_prob=market_prob,
        entry_price=market_prob if suggested_side == "yes" else 1 - market_prob,
        raw_edge=raw_edge,
        tradable_edge=tradable_edge,
        kelly_fraction=kelly_fraction,
        suggested_side=suggested_side,
        confidence=confidence,
        rejected=rejected,
        reject_reason=reject_reason,
    )


class TestEdgeToOrderRequest:
    def test_basic_yes_order(self) -> None:
        edge = _make_edge()
        order = edge_to_order_request(edge, bankroll=10000.0)

        assert order is not None
        assert order.ticker == "T1"
        assert order.side == "yes"
        assert order.action == "buy"
        assert order.price == 50.0  # cents
        assert order.count == 1932  # $1,000 / ($0.50 + fee)
        assert order.source == "edge_processor"

    def test_no_side_order(self) -> None:
        edge = _make_edge(
            suggested_side="no",
            market_prob=0.60,
            kelly_fraction=0.08,
        )
        order = edge_to_order_request(edge, bankroll=10000.0)

        assert order is not None
        assert order.side == "no"
        assert order.price == 40.0  # (1 - 0.60) * 100

    def test_rejected_edge_returns_none(self) -> None:
        edge = _make_edge(rejected=True, reject_reason="no_model")
        order = edge_to_order_request(edge, bankroll=10000.0)
        assert order is None

    def test_zero_kelly_returns_none(self) -> None:
        edge = _make_edge(kelly_fraction=0.0)
        order = edge_to_order_request(edge, bankroll=10000.0)
        assert order is None

    def test_tiny_kelly_returns_none(self) -> None:
        """When kelly * bankroll / price < 1, returns None."""
        edge = _make_edge(kelly_fraction=0.001, market_prob=0.99)
        order = edge_to_order_request(edge, bankroll=100.0)
        # 0.001 * 100 / 99 = 0.001 → floor = 0
        assert order is None

    def test_sub_cent_price_is_kept(self) -> None:
        edge = _make_edge(market_prob=0.005, kelly_fraction=0.10)
        order = edge_to_order_request(edge, bankroll=10000.0)

        assert order is not None
        assert order.price == 0.5

    def test_count_floor(self) -> None:
        edge = _make_edge(kelly_fraction=0.07, market_prob=0.50)
        order = edge_to_order_request(edge, bankroll=10000.0)

        # floor($700 / $0.5175)
        assert order is not None
        assert order.count == 1352
