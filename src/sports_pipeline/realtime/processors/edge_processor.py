"""Real-time edge detection processor.

Consumes tick events from Kafka, computes edges between model probabilities
and market prices, applies entropy and fee filters, sizes with Kelly,
and produces edge events for downstream consumption.

Every evaluated market is logged (traded or rejected with reason).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from sports_pipeline.realtime.config import RealtimeConfig
from sports_pipeline.realtime.events import EdgeEvent, Quote, TickEvent
from sports_pipeline.realtime.processors.entropy_filter import EntropyFilter
from sports_pipeline.realtime.sizing.empirical_kelly import empirical_kelly
from sports_pipeline.realtime.sizing.fee_model import compute_tradable_edge, is_tradable
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)


@dataclass
class ModelCacheEntry:
    """Cached model probability for a market."""

    ticker: str
    model_prob: float
    model_uncertainty: float  # std dev across sub-models
    model_name: str
    updated_at: float = field(default_factory=time.monotonic)


class ModelCache:
    """Bridges batch model outputs to real-time processing.

    Loads model probabilities from DuckDB and caches them in memory.
    Refreshes periodically (default every 5 minutes).
    """

    def __init__(self, refresh_interval: int = 300) -> None:
        self._cache: dict[str, ModelCacheEntry] = {}
        self._refresh_interval = refresh_interval
        self._last_refresh: float = 0.0

    def get(self, ticker: str) -> ModelCacheEntry | None:
        return self._cache.get(ticker)

    def put(self, entry: ModelCacheEntry) -> None:
        self._cache[entry.ticker] = entry

    def needs_refresh(self) -> bool:
        return (time.monotonic() - self._last_refresh) >= self._refresh_interval

    def mark_refreshed(self) -> None:
        self._last_refresh = time.monotonic()

    @property
    def size(self) -> int:
        return len(self._cache)

    def refresh_from_dict(self, entries: dict[str, ModelCacheEntry]) -> None:
        """Bulk update cache from a dictionary of entries."""
        self._cache.update(entries)
        self.mark_refreshed()


class EdgeProcessor:
    """Real-time edge detection from tick events.

    Flow: tick → model cache lookup → entropy check → raw edge →
          fee adjustment → Kelly sizing → produce EdgeEvent
    """

    def __init__(self, config: RealtimeConfig, model_cache: ModelCache) -> None:
        self._config = config
        self._model_cache = model_cache
        self._entropy_filter = EntropyFilter(config.entropy)
        self._stats = {"evaluated": 0, "traded": 0, "rejected": 0}

    @property
    def stats(self) -> dict[str, int]:
        return self._stats.copy()

    def evaluate(self, tick: TickEvent) -> EdgeEvent:
        """Evaluate a tick for edge and return an EdgeEvent.

        Always returns an EdgeEvent — rejected edges have `rejected=True`
        with a `reject_reason` explaining why.
        """
        self._stats["evaluated"] += 1

        # 1. Check model cache
        model = self._model_cache.get(tick.ticker)
        if model is None:
            return self._reject(tick, 0.0, 0.0, "no_model")

        age = time.monotonic() - model.updated_at
        if age > 2 * self._config.model_cache_refresh_seconds:
            return self._reject(tick, model.model_prob, 0.0, "stale_model")

        quote = Quote.from_tick(tick)
        if quote is None:
            return self._reject(tick, model.model_prob, 0.0, "bad_quote")
        market_prob = (quote.yes_bid + quote.yes_ask) / 200

        # 2. Entropy filter
        if not self._entropy_filter.evaluate(tick.ticker, market_prob):
            return self._reject(tick, model.model_prob, market_prob, "entropy_filter")

        # 3. Edge against the price that could actually be paid, on each side
        yes_price = quote.ask_cents("yes") / 100
        no_price = quote.ask_cents("no") / 100
        yes_edge = model.model_prob - yes_price
        no_edge = (1.0 - model.model_prob) - no_price
        if yes_edge <= 0 and no_edge <= 0:
            return self._reject(tick, model.model_prob, market_prob, "zero_edge")
        suggested_side = "yes" if yes_edge >= no_edge else "no"
        raw_edge = max(yes_edge, no_edge)
        price = yes_price if suggested_side == "yes" else no_price
        side_prob = model.model_prob if suggested_side == "yes" else 1.0 - model.model_prob

        # 4. Fee adjustment
        tradable_edge = compute_tradable_edge(raw_edge, price, self._config.fees)
        if not is_tradable(raw_edge, price, self._config.fees):
            return self._reject(
                tick,
                model.model_prob,
                market_prob,
                "below_min_edge",
                raw_edge=raw_edge,
                tradable_edge=tradable_edge,
                suggested_side=suggested_side,
            )

        # 5. Kelly sizing
        kelly_f = empirical_kelly(
            model_prob=side_prob,
            market_price=price,
            model_uncertainty=model.model_uncertainty,
            config=self._config.kelly,
        )

        self._stats["traded"] += 1
        return EdgeEvent(
            ticker=tick.ticker,
            model_prob=model.model_prob,
            market_prob=market_prob,
            entry_price=price,
            raw_edge=raw_edge,
            tradable_edge=tradable_edge,
            kelly_fraction=kelly_f,
            suggested_side=suggested_side,
            confidence=self._classify_confidence(raw_edge),
            model_name=model.model_name,
            rejected=False,
            timestamp=tick.timestamp,
        )

    def _classify_confidence(self, edge: float) -> str:
        if edge >= 0.10:
            return "high"
        elif edge >= 0.07:
            return "medium"
        return "low"

    def _reject(
        self,
        tick: TickEvent,
        model_prob: float,
        market_prob: float,
        reason: str,
        raw_edge: float = 0.0,
        tradable_edge: float = 0.0,
        suggested_side: str = "",
    ) -> EdgeEvent:
        self._stats["rejected"] += 1
        return EdgeEvent(
            ticker=tick.ticker,
            model_prob=model_prob,
            market_prob=market_prob,
            raw_edge=raw_edge,
            tradable_edge=tradable_edge,
            kelly_fraction=0.0,
            suggested_side=suggested_side or "yes",
            confidence="low",
            rejected=True,
            reject_reason=reason,
        )
