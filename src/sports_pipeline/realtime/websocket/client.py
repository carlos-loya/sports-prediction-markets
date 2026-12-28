"""Kalshi WebSocket client: market data only, with reconnect, forwarding to Kafka."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from itertools import count
from urllib.parse import urlsplit

import websockets
from websockets.asyncio.client import ClientConnection

from sports_pipeline.constants import TOPIC_LIFECYCLE, TOPIC_TICKS
from sports_pipeline.realtime.config import WebSocketConfig
from sports_pipeline.realtime.events import LifecycleEvent, TickEvent
from sports_pipeline.realtime.kafka.producer import KafkaEventProducer
from sports_pipeline.realtime.websocket.auth import load_private_key, signed_headers
from sports_pipeline.realtime.websocket.messages import (
    MarketLifecycleMsg,
    TickerMsg,
    parse_channel_message,
    ts_to_datetime,
)
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)

CHANNEL_TOPIC_MAP: dict[str, str] = {
    "ticker": TOPIC_TICKS,
    "market_lifecycle_v2": TOPIC_LIFECYCLE,
}


class KalshiWebSocketClient:
    """Subscribes to market data. ``on_disconnect`` runs whenever a connection ends."""

    def __init__(
        self,
        config: WebSocketConfig,
        api_key_id: str,
        private_key_path: str,
        producer: KafkaEventProducer,
        tickers: list[str] | None = None,
        on_disconnect: Callable[[], None] | None = None,
    ) -> None:
        self._config = config
        self._api_key_id = api_key_id
        self._private_key_path = private_key_path
        self._producer = producer
        self._tickers = tickers or []
        self._on_disconnect = on_disconnect
        self._ws: ClientConnection | None = None
        self._running = False
        self._msg_id = count(1)
        self._reconnect_delay = config.reconnect_delay_initial

    async def start(self) -> None:
        """Connect and consume, reconnecting with backoff until stopped."""
        if not self._api_key_id or not self._private_key_path:
            log.warning("ws_disabled", reason="Kalshi requires credentials; none configured")
            return
        self._running = True
        while self._running:
            try:
                await self._connect_and_consume()
            except Exception:
                log.warning("ws_disconnected", exc_info=True)
            finally:
                self._ws = None
                if self._on_disconnect:
                    self._on_disconnect()
            if self._running:
                await asyncio.sleep(self._reconnect_delay)
                self._reconnect_delay = min(
                    self._reconnect_delay * 2, self._config.reconnect_delay_max
                )

    async def stop(self) -> None:
        self._running = False
        if self._ws:
            await self._ws.close()

    async def update_subscriptions(self, tickers: list[str]) -> None:
        new_tickers = [t for t in tickers if t not in self._tickers]
        self._tickers = tickers
        if self._ws and new_tickers and "ticker" in self._config.channels:
            await self._subscribe("ticker", new_tickers)

    async def _connect_and_consume(self) -> None:
        headers = signed_headers(
            load_private_key(self._private_key_path),
            self._api_key_id,
            "GET",
            urlsplit(self._config.url).path,
        )
        async with websockets.connect(
            self._config.url,
            additional_headers=headers,
            ping_interval=self._config.ping_interval,
        ) as ws:
            self._ws = ws
            await self._subscribe_all()
            log.info("ws_connected", tickers=len(self._tickers))
            async for raw_msg in ws:
                self._reconnect_delay = self._config.reconnect_delay_initial
                await self._handle_message(raw_msg)

    async def _subscribe_all(self) -> None:
        for channel in self._config.channels:
            if channel == "ticker":
                if self._tickers:
                    await self._subscribe(channel, self._tickers)
            else:
                await self._subscribe(channel)  # lifecycle takes no market filter

    async def _subscribe(self, channel: str, tickers: list[str] | None = None) -> None:
        params: dict[str, object] = {"channels": [channel]}
        if tickers:
            params["market_tickers"] = tickers
        await self._ws.send(
            json.dumps({"id": next(self._msg_id), "cmd": "subscribe", "params": params})
        )

    async def _handle_message(self, raw: str | bytes) -> None:
        try:
            data = json.loads(raw)
            msg_type = data.get("type", "")
            topic = CHANNEL_TOPIC_MAP.get(msg_type)
            if not topic:
                if msg_type == "error":
                    log.warning("ws_error", data=data)
                return
            event = self._to_event(parse_channel_message(msg_type, data["msg"]))
            if event:
                await self._producer.send(topic, event, key=event.ticker)
        except Exception:
            log.exception("ws_message_processing_error")

    def _to_event(self, msg: object) -> TickEvent | LifecycleEvent | None:
        if isinstance(msg, TickerMsg):
            return TickEvent(
                ticker=msg.market_ticker,
                yes_price=msg.price_dollars,
                no_price=1 - msg.price_dollars,
                yes_bid=msg.yes_bid_dollars,
                yes_ask=msg.yes_ask_dollars,
                yes_bid_size=msg.yes_bid_size_fp,
                yes_ask_size=msg.yes_ask_size_fp,
                timestamp=ts_to_datetime(msg.ts_ms),
            )
        if isinstance(msg, MarketLifecycleMsg):
            return LifecycleEvent(
                ticker=msg.market_ticker, status=msg.event_type, result=msg.result
            )
        return None
