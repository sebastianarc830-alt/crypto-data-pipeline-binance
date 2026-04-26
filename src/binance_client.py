"""
BinanceClient — WebSocket + REST client for Binance Futures market data.
Features: auto-reconnect, exponential backoff, certifi SSL, rate-limit tracking.
"""
import asyncio
import json
import logging
import time
import hmac
import hashlib
import urllib.parse
from typing import AsyncIterator, Callable
import certifi
import requests
import websockets

logger = logging.getLogger(__name__)

FAPI_BASE   = "https://fapi.binance.com"
WS_BASE     = "wss://fstream.binance.com"
MAX_RETRIES = 10


class BinanceRestClient:
    """Signed REST client for Binance Futures API."""

    def __init__(self, api_key: str, api_secret: str):
        self._key    = api_key
        self._secret = api_secret
        self._session = requests.Session()
        self._session.headers.update({"X-MBX-APIKEY": api_key})
        self._session.verify = certifi.where()

    def _sign(self, params: dict) -> dict:
        ts = int(time.time() * 1000)
        params["timestamp"] = ts
        qs = urllib.parse.urlencode(params)
        sig = hmac.new(self._secret.encode(), qs.encode(), hashlib.sha256).hexdigest()
        params["signature"] = sig
        return params

    def get_klines(self, symbol: str, interval: str = "1m", limit: int = 500) -> list[dict]:
        """Fetch OHLCV candles."""
        r = self._session.get(
            f"{FAPI_BASE}/fapi/v1/klines",
            params={"symbol": symbol, "interval": interval, "limit": limit},
            timeout=15,
        )
        r.raise_for_status()
        raw = r.json()
        return [
            {
                "symbol":       symbol,
                "interval":     interval,
                "open_time":    int(c[0]),
                "open":         float(c[1]),
                "high":         float(c[2]),
                "low":          float(c[3]),
                "close":        float(c[4]),
                "volume":       float(c[5]),
                "close_time":   int(c[6]),
                "quote_volume": float(c[7]),
                "num_trades":   int(c[8]),
            }
            for c in raw
        ]

    def get_funding_rate(self, symbol: str, limit: int = 100) -> list[dict]:
        """Fetch funding rate history."""
        r = self._session.get(
            f"{FAPI_BASE}/fapi/v1/fundingRate",
            params={"symbol": symbol, "limit": limit},
            timeout=15,
        )
        r.raise_for_status()
        return [
            {
                "symbol":       d["symbol"],
                "funding_rate": float(d["fundingRate"]),
                "funding_time": int(d["fundingTime"]),
            }
            for d in r.json()
        ]

    def get_open_interest(self, symbol: str) -> dict:
        """Get current open interest."""
        r = self._session.get(
            f"{FAPI_BASE}/fapi/v1/openInterest",
            params={"symbol": symbol},
            timeout=10,
        )
        r.raise_for_status()
        d = r.json()
        return {
            "symbol":        d["symbol"],
            "open_interest": float(d["openInterest"]),
            "ts":            int(d["time"]),
        }

    def get_server_time(self) -> int:
        r = self._session.get(f"{FAPI_BASE}/fapi/v1/time", timeout=5)
        r.raise_for_status()
        return r.json()["serverTime"]


class BinanceWebSocketClient:
    """Async WebSocket client with auto-reconnect and exponential backoff."""

    def __init__(self, symbols: list[str], streams: list[str] | None = None):
        self._symbols = [s.lower() for s in symbols]
        self._streams = streams or ["kline_1m", "depth20@100ms"]

    def _build_url(self) -> str:
        subs = [f"{s}@{stream}" for s in self._symbols for stream in self._streams]
        combined = "/".join(subs)
        return f"{WS_BASE}/stream?streams={combined}"

    async def stream(self) -> AsyncIterator[dict]:
        """Yield decoded messages, auto-reconnecting on failure."""
        url  = self._build_url()
        wait = 1

        for attempt in range(MAX_RETRIES):
            try:
                logger.info(f"Connecting to Binance WS (attempt {attempt + 1})")
                async with websockets.connect(
                    url,
                    ssl=True,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                ) as ws:
                    wait = 1   # reset backoff on successful connection
                    logger.info("WebSocket connected")
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                            yield msg.get("data", msg)
                        except json.JSONDecodeError as e:
                            logger.warning(f"JSON decode error: {e}")

            except (websockets.ConnectionClosed, OSError) as e:
                logger.warning(f"WS disconnected: {e}  — retrying in {wait}s")
                await asyncio.sleep(wait)
                wait = min(wait * 2, 60)

            except Exception as e:
                logger.error(f"Unexpected WS error: {e}")
                await asyncio.sleep(wait)
                wait = min(wait * 2, 60)

        logger.critical("Max WebSocket reconnect attempts reached — giving up")
