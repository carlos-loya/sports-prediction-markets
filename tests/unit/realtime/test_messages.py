"""Tests for WebSocket message parsing."""

from __future__ import annotations

import pytest

from sports_pipeline.realtime.websocket.messages import (
    MarketLifecycleMsg,
    TickerMsg,
    parse_channel_message,
    ts_to_datetime,
)


class TestParseChannelMessage:
    def test_ticker_channel(self):
        msg = parse_channel_message(
            "ticker", {"market_ticker": "T1", "price_dollars": "0.6500", "ts_ms": 1}
        )
        assert isinstance(msg, TickerMsg)
        assert msg.price_dollars == 0.65

    def test_lifecycle_channel(self):
        msg = parse_channel_message(
            "market_lifecycle_v2",
            {"market_ticker": "T1", "event_type": "determined", "result": "yes"},
        )
        assert isinstance(msg, MarketLifecycleMsg)
        assert (msg.event_type, msg.result) == ("determined", "yes")

    def test_unknown_channel_raises(self):
        with pytest.raises(ValueError, match="Unknown channel"):
            parse_channel_message("fill", {})


class TestTsToDatetime:
    def test_valid_timestamp(self):
        dt = ts_to_datetime(1709136000000)
        assert (dt.year, dt.month) == (2024, 2)

    def test_missing_timestamp_is_very_old(self):
        assert ts_to_datetime(0).year == 1970
