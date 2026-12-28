"""Read-only Kalshi REST client, used for market discovery.

It has no method that places, cancels or reads orders or the portfolio, on purpose.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import urlencode, urlsplit

import aiohttp

from sports_pipeline.constants import KALSHI_BASE_URL
from sports_pipeline.realtime.websocket.auth import load_private_key, signed_headers
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)


class AsyncKalshiClient:
    """GET requests only. Signed when credentials are configured."""

    def __init__(
        self,
        api_key_id: str = "",
        private_key_path: str = "",
        base_url: str = KALSHI_BASE_URL,
    ) -> None:
        self._api_key_id = api_key_id
        self._private_key_path = private_key_path
        self._base_url = base_url
        self._session: aiohttp.ClientSession | None = None
        self._private_key = None

    async def start(self) -> None:
        if self._private_key_path:
            self._private_key = load_private_key(self._private_key_path)
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))

    async def stop(self) -> None:
        if self._session:
            await self._session.close()
            self._session = None

    async def list_markets(
        self,
        series_ticker: str | None = None,
        status: str = "open",
        cursor: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        """List markets. Returns "markets" and the "cursor" for the next page."""
        params = {"limit": str(limit), "status": status}
        if series_ticker:
            params["series_ticker"] = series_ticker
        if cursor:
            params["cursor"] = cursor
        return await self._get("/markets", params)

    async def _get(self, path: str, params: dict[str, str]) -> dict[str, Any]:
        if not self._session:
            raise RuntimeError("Client not started")
        url = f"{self._base_url}{path}"
        headers = {}
        if self._private_key and self._api_key_id:
            # The signature covers the path without the query string.
            headers = signed_headers(self._private_key, self._api_key_id, "GET", urlsplit(url).path)
        async with self._session.get(f"{url}?{urlencode(params)}", headers=headers) as resp:
            resp.raise_for_status()
            return await resp.json()
