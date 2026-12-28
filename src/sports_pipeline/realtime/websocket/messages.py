"""Kalshi WebSocket messages this project reads: ticker and market lifecycle.

Field names follow docs.kalshi.com as of 2026-12-28. Prices are dollar strings.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pydantic import BaseModel


class TickerMsg(BaseModel):
    market_ticker: str
    price_dollars: float = 0
    yes_bid_dollars: float = 0
    yes_ask_dollars: float = 0
    yes_bid_size_fp: float = 0
    yes_ask_size_fp: float = 0
    ts_ms: int = 0


class MarketLifecycleMsg(BaseModel):
    market_ticker: str
    event_type: str = ""  # "determined", "settled", "deactivated", ...
    result: str = ""  # "yes", "no", "scalar" or ""


def parse_channel_message(channel: str, data: dict) -> BaseModel:
    parsers: dict[str, type[BaseModel]] = {
        "ticker": TickerMsg,
        "market_lifecycle_v2": MarketLifecycleMsg,
    }
    parser = parsers.get(channel)
    if parser is None:
        raise ValueError(f"Unknown channel: {channel}")
    return parser.model_validate(data)


def ts_to_datetime(ts_ms: int) -> datetime:
    """Milliseconds to UTC. A missing timestamp becomes 1970, so it counts as stale."""
    return datetime.fromtimestamp(ts_ms / 1000, UTC)
