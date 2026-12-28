"""Tests for fee model."""

from __future__ import annotations

import pytest

from sports_pipeline.realtime.config import FeeConfig
from sports_pipeline.realtime.sizing.fee_model import compute_tradable_edge, is_tradable


class TestComputeTradableEdge:
    def test_basic(self):
        # fee at $0.50 is 0.07 * 0.5 * 0.5 = 0.0175, plus 1 cent slippage
        assert compute_tradable_edge(0.15, 0.5, FeeConfig()) == pytest.approx(0.1225)

    def test_fee_is_smaller_away_from_the_middle(self):
        assert compute_tradable_edge(0.15, 0.9, FeeConfig()) > compute_tradable_edge(
            0.15, 0.5, FeeConfig()
        )


class TestIsTradable:
    def test_threshold(self):
        config = FeeConfig(min_tradable_edge=0.03)
        assert is_tradable(0.06, 0.5, config) is True
        assert is_tradable(0.05, 0.5, config) is False
