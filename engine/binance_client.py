"""Binance API client for fetching real market data."""

import httpx
import logging
import json
from typing import List, Dict, Optional, Callable
from datetime import datetime
import time
import asyncio
import websockets
from config import settings

logger = logging.getLogger("alarttrade.binance")


class BinanceClient:
    """Client for Binance public API endpoints (no API key needed for market data)."""

    def __init__(self):
        self.base_url = settings.binance_base_url
        self.ws_url = settings.binance_ws_url
        self._client = httpx.AsyncClient(timeout=30.0)
        self._ws_connections = {}  # Store active WebSocket connections
        self._ws_listeners = {}    # Store message listeners for each subscription
        self._ws_listener_tasks = {}  # Store listener tasks for cleanup
        self._cache = {} # TTL cache for API limits

    async def close(self):
        """Close HTTP client and all WebSocket connections."""
        await self._client.aclose()
        # Close all WebSocket connections
        for ws in self._ws_connections.values():
            try:
                await ws.close()
            except Exception:
                pass
        self._ws_connections.clear()
        self._ws_listeners.clear()

        # Cancel all listener tasks
        for task in self._ws_listener_tasks.values():
            if not task.done():
                task.cancel()
        self._ws_listener_tasks.clear()
        self._cache.clear()

    async def _get_with_cache(self, key: str, fetch_func: Callable, ttl: int = 60):
        now = time.time()
        if key in self._cache:
            val, expiry = self._cache[key]
            if now < expiry:
                return val
        val = await fetch_func()
        self._cache[key] = (val, now + ttl)
        return val

    async def get_klines(
        self, symbol: str, interval: str = "4h", limit: int = 200, exchange: str = "Binance Spot"
    ) -> List[Dict]:
        """Fetch candlestick/kline data from Binance.

        Returns list of dicts with: open_time, open, high, low, close, volume, close_time
        """
        url = f"{self.base_url}/api/v3/klines"
        if exchange == "Binance Alpha":
            url = "https://fapi.binance.com/fapi/v1/klines"
            
        sym = symbol.upper()
        if not sym.endswith("USDT"):
            sym += "USDT"
            
        params = {
            "symbol": sym,
            "interval": interval,
            "limit": limit,
        }

        try:
            response = await self._client.get(url, params=params)
            response.raise_for_status()
            raw = response.json()

            candles = []
            for c in raw:
                candles.append({
                    "open_time": datetime.fromtimestamp(c[0] / 1000),
                    "open": float(c[1]),
                    "high": float(c[2]),
                    "low": float(c[3]),
                    "close": float(c[4]),
                    "volume": float(c[5]),
                    "close_time": datetime.fromtimestamp(c[6] / 1000),
                    "quote_volume": float(c[7]),
                    "trades": int(c[8])
                })
            return candles
        except httpx.HTTPStatusError as e:
            logger.error(f"Binance API error for {symbol} ({exchange}): {e.response.status_code}")
            return []
        except Exception as e:
            logger.error(f"Failed to fetch klines for {symbol} ({exchange}): {e}")
            return []

    async def get_ticker_24h(self, symbol: str, exchange: str = "Binance Spot") -> Optional[Dict]:
        """Get 24h price change statistics."""
        async def _fetch():
            url = f"{self.base_url}/api/v3/ticker/24hr"
            if exchange == "Binance Alpha":
                url = "https://fapi.binance.com/fapi/v1/ticker/24hr"
                
            params = {"symbol": f"{symbol.upper()}USDT"}
            try:
                response = await self._client.get(url, params=params)
                response.raise_for_status()
                data = response.json()
                return {
                    "symbol": symbol.upper(),
                    "price": float(data["lastPrice"]),
                    "price_change_pct": float(data["priceChangePercent"]),
                    "high_24h": float(data["highPrice"]),
                    "low_24h": float(data["lowPrice"]),
                    "volume_24h": float(data["volume"]),
                    "quote_volume_24h": float(data["quoteVolume"]),
                    "trades_24h": int(data.get("count", 0)),
                }
            except Exception as e:
                logger.error(f"Failed to fetch ticker for {symbol} ({exchange}): {e}")
                return None
        return await self._get_with_cache(f"ticker_{symbol}_{exchange}", _fetch, ttl=60)

    async def get_order_book(self, symbol: str, limit: int = 100, exchange: str = "Binance Spot") -> Optional[Dict]:
        """Get order book depth for liquidity analysis."""
        async def _fetch():
            url = f"{self.base_url}/api/v3/depth"
            if exchange == "Binance Alpha":
                url = "https://fapi.binance.com/fapi/v1/depth"
            params = {"symbol": f"{symbol.upper()}USDT", "limit": limit}
            try:
                response = await self._client.get(url, params=params)
                response.raise_for_status()
                data = response.json()
                return {
                    "bids": [(float(p), float(q)) for p, q in data["bids"]],
                    "asks": [(float(p), float(q)) for p, q in data["asks"]],
                }
            except Exception as e:
                logger.error(f"Failed to fetch order book for {symbol} ({exchange}): {e}")
                return None
        return await self._get_with_cache(f"depth_{symbol}_{exchange}", _fetch, ttl=30)

    async def get_funding_rate(self, symbol: str) -> Optional[float]:
        """Get the latest funding rate for perpetual futures."""
        url = f"https://fapi.binance.com/fapi/v1/fundingRate"
        params = {"symbol": f"{symbol.upper()}USDT", "limit": 1}

        try:
            response = await self._client.get(url, params=params)
            response.raise_for_status()
            data = response.json()
            if data:
                return float(data[0]["fundingRate"])
            return None
        except Exception as e:
            logger.warning(f"Failed to fetch funding rate for {symbol}: {e}")
            return None

    async def get_open_interest(self, symbol: str) -> Optional[Dict]:
        """Get open interest data from futures API."""
        url = f"https://fapi.binance.com/fapi/v1/openInterest"
        params = {"symbol": f"{symbol.upper()}USDT"}

        try:
            response = await self._client.get(url, params=params)
            response.raise_for_status()
            data = response.json()
            return {
                "open_interest": float(data["openInterest"]),
                "symbol": symbol.upper(),
            }
        except Exception as e:
            logger.warning(f"Failed to fetch open interest for {symbol}: {e}")
            return None

    async def get_recent_trades(self, symbol: str, limit: int = 500, exchange: str = "Binance Spot") -> List[Dict]:
        """
        Get recent trades for a symbol.

        Args:
            symbol: Trading pair symbol (e.g., 'BTCUSDT')
            limit: Number of trades to get (max 1000)
            exchange: Exchange to query

        Returns:
            List of recent trades
        """
        try:
            url = f"{self.base_url}/api/v3/trades"
            if exchange == "Binance Alpha":
                url = "https://fapi.binance.com/fapi/v1/trades"
            params = {'symbol': f"{symbol.upper()}USDT", 'limit': limit}
            res = await self._client.get(url, params=params)
            res.raise_for_status()
            return res.json()
        except Exception as e:
            logger.error(f"Failed to get recent trades for {symbol} ({exchange}): {e}")
            return []

    async def get_coin_market_data(self, symbol: str, exchange: str = "Binance Spot") -> Optional[Dict]:
        """Fetch market cap, FDV, and on-chain-like data for the coin details header.
        
        Uses CoinGecko free API for market_cap and FDV.
        Uses Binance order book for liquidity depth.
        Uses Binance ticker for trade count.
        """
        result = {
            "market_cap": None,
            "fdv": None,
            "chain_liquidity": None,
            "chain_holders": None,
            "volume_24h": None,
            "trades_24h": None,
        }

        # 1. Get ticker data (volume + trades)
        try:
            ticker = await self.get_ticker_24h(symbol, exchange=exchange)
            if ticker:
                result["volume_24h"] = ticker.get("quote_volume_24h")
                result["trades_24h"] = ticker.get("trades_24h")
        except Exception as e:
            logger.warning(f"Ticker fetch failed for {symbol}: {e}")

        # 2. Get liquidity from order book depth (within 2% of mid)
        try:
            book = await self.get_order_book(symbol, limit=100, exchange=exchange)
            if book and book["bids"] and book["asks"]:
                mid_price = (book["bids"][0][0] + book["asks"][0][0]) / 2
                threshold = mid_price * 0.02
                bid_liq = sum(p * q for p, q in book["bids"] if p >= mid_price - threshold)
                ask_liq = sum(p * q for p, q in book["asks"] if p <= mid_price + threshold)
                result["chain_liquidity"] = round(bid_liq + ask_liq, 2)
        except Exception as e:
            logger.warning(f"Order book liquidity failed for {symbol}: {e}")

        # 3. Get market cap + FDV from CoinGecko (free, no key needed)
        try:
            # CoinGecko uses lowercase IDs; try symbol lowercase as the id
            cg_url = "https://api.coingecko.com/api/v3/simple/price"
            cg_params = {
                "ids": symbol.lower(),
                "vs_currencies": "usd",
                "include_market_cap": "true",
                "include_24hr_vol": "true",
            }
            resp = await self._client.get(cg_url, params=cg_params)
            if resp.status_code == 200:
                data = resp.json()
                coin_data = data.get(symbol.lower(), {})
                if coin_data:
                    result["market_cap"] = coin_data.get("usd_market_cap")
                    # CoinGecko simple/price doesn't return FDV directly,
                    # so try the coins/markets endpoint
            
            # If simple/price didn't work, try search by symbol
            if not result["market_cap"]:
                cg_search_url = "https://api.coingecko.com/api/v3/coins/markets"
                cg_search_params = {
                    "vs_currency": "usd",
                    "symbols": symbol.lower(),
                    "order": "market_cap_desc",
                    "per_page": 1,
                    "page": 1,
                }
                resp2 = await self._client.get(cg_search_url, params=cg_search_params)
                if resp2.status_code == 200:
                    markets = resp2.json()
                    if markets and len(markets) > 0:
                        coin = markets[0]
                        result["market_cap"] = coin.get("market_cap")
                        result["fdv"] = coin.get("fully_diluted_valuation")
        except Exception as e:
            logger.warning(f"CoinGecko fetch failed for {symbol}: {e}")

        return result


    async def search_symbols(self, query: str, exchange: str = None) -> List[Dict]:
        """Search for trading pairs matching query."""
        url = f"{self.base_url}/api/v3/exchangeInfo"
        if exchange == "Binance Alpha":
            url = "https://fapi.binance.com/fapi/v1/exchangeInfo"

        try:
            response = await self._client.get(url)
            response.raise_for_status()
            data = response.json()

            results = []
            query_upper = query.upper()
            for s in data.get("symbols", []):
                # futures returns "status" as "contractType" sometimes, but "status" is also present
                # let's be safe for both
                status = s.get("status", s.get("contractStatus", ""))
                
                if (
                    s["quoteAsset"] == "USDT"
                    and status == "TRADING"
                    and query_upper in s["baseAsset"]
                ):
                    results.append({
                        "symbol": s["baseAsset"],
                        "pair": s["symbol"],
                        "base_asset": s["baseAsset"],
                        "quote_asset": s["quoteAsset"],
                    })
            return results[:100]  # Increased limit from 20 to 100 results
        except Exception as e:
            logger.error(f"Failed to search symbols: {e}")
            return []

    async def subscribe_to_kline_stream(self, symbol: str, interval: str, callback: Callable[[Dict], None], exchange: str = "Binance Spot"):
        """
        Subscribe to real-time kline/candlestick updates via WebSocket.

        Args:
            symbol: Trading pair symbol (e.g., 'BTCUSDT')
            interval: Kline interval (e.g., '1m', '5m', '1h', '4h', '1d')
            callback: Function to call when new kline data is received

        Returns:
            The stream name that was subscribed to
        """
        try:
            # Construct WebSocket stream name
            sym = symbol.lower()
            if not sym.endswith("usdt"):
                sym += "usdt"
            stream_name = f"{sym}@kline_{interval}"
            uri = f"{self.ws_url}/stream?streams={stream_name}"
            if exchange == "Binance Alpha":
                uri = f"wss://fstream.binance.com/ws/{stream_name}"

            # Create connection if it doesn't exist
            if stream_name not in self._ws_connections:
                ws = await websockets.connect(uri)
                self._ws_connections[stream_name] = ws
                self._ws_listeners[stream_name] = []

                # Start listening task and store reference to it
                task = asyncio.create_task(self._listen_to_stream(stream_name))
                self._ws_listener_tasks[stream_name] = task

            # Add callback to listeners
            if callback not in self._ws_listeners[stream_name]:
                self._ws_listeners[stream_name].append(callback)

            logger.info(f"Subscribed to {stream_name} WebSocket stream")
            return stream_name

        except ImportError:
            logger.error("websockets library not installed. Install with: pip install websockets")
            raise
        except Exception as e:
            logger.error(f"Failed to subscribe to {symbol}@{interval} kline stream: {e}")
            raise

    async def _listen_to_stream(self, stream_name: str):
        """Listen to WebSocket stream and distribute messages to listeners."""
        ws = self._ws_connections.get(stream_name)
        if not ws:
            return

        try:
            async for message in ws:
                try:
                    data = json.loads(message)

                    # Binance Spot uses: {"stream": "...", "data": {"e": "kline", "k": {...}}}
                    # Binance Futures uses: {"e": "kline", "k": {...}} (no 'data' wrapper)
                    if 'data' in data:
                        kline_data = data['data']
                    elif 'k' in data:
                        kline_data = data
                    else:
                        # Unknown format, skip
                        continue

                    # Process kline data
                    if 'k' in kline_data:
                        kline = kline_data['k']
                        # Format similar to REST API response for consistency
                        formatted_kline = {
                            'e': 'kline',   # Event type
                            'E': kline_data.get('E', 0),  # Event time
                            's': kline['s'],   # Symbol
                            'k': {
                                't': kline['t'],  # Kline start time
                                'T': kline['T'],  # Kline close time
                                's': kline['s'],  # Symbol
                                'i': kline['i'],  # Interval
                                'f': kline.get('f', 0),  # First trade ID
                                'L': kline.get('L', 0),  # Last trade ID
                                'o': kline['o'],  # Open price
                                'c': kline['c'],  # Close price
                                'h': kline['h'],  # High price
                                'l': kline['l'],  # Low price
                                'v': kline['v'],  # Base asset volume
                                'n': kline.get('n', 0),  # Number of trades
                                'x': kline['x'],  # Is this kline closed?
                                'q': kline['q'],  # Quote asset volume
                                'V': kline.get('V', '0'),  # Taker buy base asset volume
                                'Q': kline.get('Q', '0'),  # Taker buy quote asset volume
                                'B': kline.get('B', '0')   # Ignore
                            }
                        }

                        # Notify all listeners
                        for callback in self._ws_listeners.get(stream_name, []):
                            try:
                                callback(formatted_kline)
                            except Exception as e:
                                logger.error(f"Error in WebSocket callback: {e}")

                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse WebSocket message: {e}")
                except KeyError as e:
                    logger.error(f"Missing key in WebSocket kline data for {stream_name}: {e}")
                except Exception as e:
                    logger.error(f"Error processing WebSocket message: {e}")

        except websockets.exceptions.ConnectionClosed:
            logger.warning(f"WebSocket connection closed for {stream_name}")
        except Exception as e:
            logger.error(f"WebSocket listener error for {stream_name}: {e}")
        finally:
            # Clean up connection
            if stream_name in self._ws_connections:
                ws = self._ws_connections.pop(stream_name)
                try:
                    await ws.close()
                except Exception:
                    pass
                self._ws_listeners.pop(stream_name, None)
                # Remove the task reference
                self._ws_listener_tasks.pop(stream_name, None)


# Singleton instance
binance_client = BinanceClient()