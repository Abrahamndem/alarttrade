"""Trading Scanner Engine — background 4H candle loop with real Binance data via WebSocket."""

import logging
import asyncio
from datetime import datetime
from typing import Dict, List
from sqlalchemy.orm import Session

from engine.state_machine import ScannerState
from schemas.schemas import CoinSignalState
from engine.binance_client import binance_client
from engine.indicators import analyze_candle_data
from engine.quality_engine import run_quality_analysis
from engine.notification_engine import notification_engine
from api.ws_hub import ws_hub
from config import settings
from database import SessionLocal
import models

logger = logging.getLogger("alarttrade.engine.scanner")


class TradingScannerEngine:
    """Background scanner that monitors watchlist coins on the 4H timeframe using WebSocket."""

    def __init__(self):
        self.states: Dict[str, ScannerState] = {}
        self._running = False
        # WebSocket tracking
        self._ws_subscriptions: Dict[str, str] = {}   # symbol -> stream_name
        # Candle history for technical indicators
        self._candle_history: Dict[str, List[Dict]] = {}  # symbol -> list of candles
        self._history_limit = 100  # Keep enough history for indicators (100 candles should be plenty)

    def add_symbol(self, symbol: str, initial_state: str = "IDLE", previous_high: float = 0.0, criteria_ids: List[str] = None, invalidation_ids: List[str] = None, exchange: str = "Binance Spot"):
        """Add a symbol to monitoring."""
        if symbol not in self.states:
            state_machine = ScannerState(symbol, criteria_ids=criteria_ids, invalidation_ids=invalidation_ids)
            state_machine.exchange = exchange
            try:
                state_machine.state = CoinSignalState(initial_state)
            except Exception:
                state_machine.state = CoinSignalState.IDLE
            state_machine.previous_high = previous_high
            self.states[symbol] = state_machine
            logger.info(f"Started monitoring {symbol} on {exchange} (State: {state_machine.state.value}, PH: {previous_high})")

    def remove_symbol(self, symbol: str):
        """Remove a symbol from monitoring."""
        if symbol in self.states:
            del self.states[symbol]
            logger.info(f"Stopped monitoring {symbol}")
        # Clean up WebSocket connection if exists
        self._remove_ws_subscription(symbol)
        # Clean up candle history
        if symbol in self._candle_history:
            del self._candle_history[symbol]

    async def start(self):
        """Start the WebSocket-based scanning."""
        if self._running:
            return
        self._running = True
        # Start with initial subscription setup
        await self._setup_initial_subscriptions()
        logger.info("Scanner engine WebSocket subscription manager started")

    async def stop(self):
        """Stop the WebSocket-based scanning."""
        self._running = False
        # Close all WebSocket connections
        await self._close_all_ws_connections()
        logger.info("Scanner engine stopped")

    async def _setup_initial_subscriptions(self):
        """Set up initial WebSocket subscriptions based on current watchlist."""
        db = SessionLocal()
        try:
            # Group by symbol to get latest state
            symbol_data = {}
            watchlist_coins = db.query(models.WatchlistCoin).all()
            for coin in watchlist_coins:
                symbol_data[coin.symbol] = (coin.state, coin.previous_high, coin.criteria_ids, coin.invalidation_ids, coin.exchange)

            # Update our in-memory tracking based on DB
            current_tracked = list(self.states.keys())
            for symbol, (state, ph, crit, inv, exc) in symbol_data.items():
                if symbol not in current_tracked:
                    self.add_symbol(symbol, state, ph, criteria_ids=crit, invalidation_ids=inv, exchange=exc)

            # Don't track things no one is watching
            symbols = set(symbol_data.keys())
            for symbol in current_tracked:
                if symbol not in symbols:
                    self.remove_symbol(symbol)

        finally:
            db.close()

        if not self.states:
            return

        # Fetch initial historical data and subscribe to WebSocket streams for all tracked symbols
        for symbol in list(self.states.keys()):
            # Fetch initial historical candles
            await self._initialize_candle_history(symbol)
            # Subscribe to WebSocket stream for real-time updates
            await self._subscribe_to_symbol_klines(symbol)

    async def _subscription_manager(self):
        """Manage WebSocket subscriptions - periodically sync with database."""
        while self._running:
            try:
                await self._sync_subscriptions_with_db()
                # Check for sync every 30 seconds
                await asyncio.sleep(30)
            except Exception as e:
                logger.error(f"Subscription manager error: {e}")
                await asyncio.sleep(5)  # Shorter delay on error

    async def _sync_subscriptions_with_db(self):
        """Synchronize WebSocket subscriptions with database watchlist."""
        db = SessionLocal()
        try:
            symbol_data = {}
            watchlist_coins = db.query(models.WatchlistCoin).all()
            for coin in watchlist_coins:
                symbol_data[coin.symbol] = (coin.state, coin.previous_high, coin.criteria_ids, coin.invalidation_ids, coin.exchange)
            db_symbols = set(symbol_data.keys())

            # Tracked symbols in memory
            tracked_symbols = set(self.states.keys())

            # Add new symbols
            for symbol in db_symbols - tracked_symbols:
                state, ph, crit, inv, exc = symbol_data[symbol]
                self.add_symbol(symbol, state, ph, criteria_ids=crit, invalidation_ids=inv, exchange=exc)
                # Fetch initial historical candles for new symbol
                await self._initialize_candle_history(symbol)
                await self._subscribe_to_symbol_klines(symbol)

            # Remove symbols no longer in watchlist
            for symbol in tracked_symbols - db_symbols:
                self.remove_symbol(symbol)

        finally:
            db.close()

    async def _subscribe_to_symbol_klines(self, symbol: str):
        """Subscribe to kline stream for a symbol."""
        if symbol in self._ws_subscriptions:
            return  # Already subscribed

        try:
            sym = symbol.lower()
            if not sym.endswith("usdt"):
                sym += "usdt"
            stream_name = f"{sym}@kline_{settings.scan_timeframe}"

            # Define callback to process incoming kline data
            def kline_callback(kline_data):
                # Create a task to handle the async processing
                asyncio.create_task(self._process_kline_update(symbol, kline_data))

            # Subscribe via Binance client
            await binance_client.subscribe_to_kline_stream(
                symbol,
                settings.scan_timeframe,
                kline_callback
            )

            self._ws_subscriptions[symbol] = stream_name
            logger.info(f"Subscribed to {stream_name} WebSocket stream")

        except Exception as e:
            logger.error(f"Failed to subscribe to {symbol} kline stream: {e}")

    async def _initialize_candle_history(self, symbol: str):
        """Fetch initial historical candle data for technical indicators."""
        try:
            # Fetch historical candles (we need enough for our indicators)
            # For 4H timeframe, we'll fetch 100 candles to ensure we have enough history
            exchange = self.states[symbol].exchange if symbol in self.states else "Binance Spot"
            candles = await binance_client.get_klines(symbol, settings.scan_timeframe, limit=100, exchange=exchange)

            # Store in our history dictionary
            self._candle_history[symbol] = candles

            logger.info(f"Initialized candle history for {symbol} with {len(candles)} candles")
            
            # Immediately evaluate the last closed candle if we are starting fresh (IDLE)
            # This ensures that if a setup just formed, we detect it immediately upon adding the coin.
            if len(candles) >= 2 and symbol in self.states and self.states[symbol].state.value == "IDLE":
                # The last candle from REST API is usually the currently forming one.
                # The second to last is the last closed candle.
                last_closed = candles[-2]
                forming = candles[-1]
                
                fake_kline_data = {
                    'k': {
                        'x': True,
                        's': symbol + 'USDT' if not symbol.endswith('USDT') else symbol,
                        't': int(last_closed['open_time'].timestamp() * 1000),
                        'T': int(last_closed['close_time'].timestamp() * 1000),
                        'o': str(last_closed['open']),
                        'h': str(last_closed['high']),
                        'l': str(last_closed['low']),
                        'c': str(last_closed['close']),
                        'v': str(last_closed['volume']),
                        'q': str(last_closed['quote_volume']),
                        'n': str(last_closed['trades']),
                    }
                }
                
                # Temporarily remove the forming candle and the last closed candle 
                # so _process_kline_update can process and append the closed candle naturally.
                self._candle_history[symbol] = candles[:-2]
                await self._process_kline_update(symbol, fake_kline_data)
                
                # Now instantly evaluate the current forming candle so we don't have to wait for it to close
                forming_fake = {
                    'k': {
                        'x': True, # Fake it as closed to bypass the ignore filter
                        's': symbol + 'USDT' if not symbol.endswith('USDT') else symbol,
                        't': int(forming['open_time'].timestamp() * 1000),
                        'T': int(forming['close_time'].timestamp() * 1000),
                        'o': str(forming['open']),
                        'h': str(forming['high']),
                        'l': str(forming['low']),
                        'c': str(forming['close']),
                        'v': str(forming['volume']),
                        'q': str(forming['quote_volume']),
                        'n': str(forming['trades']),
                    }
                }
                await self._process_kline_update(symbol, forming_fake)
                
                # Pop the forming candle we just appended via _process_kline_update
                # and restore the actual forming candle so it can be updated by the websocket.
                self._candle_history[symbol].pop()
                self._candle_history[symbol].append(forming)
                
        except Exception as e:
            logger.error(f"Failed to initialize candle history for {symbol}: {e}")
            # Initialize with empty list to avoid None errors
            self._candle_history[symbol] = []

    def _remove_ws_subscription(self, symbol: str):
        """Remove WebSocket subscription for a symbol."""
        if symbol in self._ws_subscriptions:
            stream_name = self._ws_subscriptions.pop(symbol)
            # Note: Actual connection cleanup happens in _close_all_ws_connections
            # or when the WebSocket connection naturally closes
            logger.debug(f"Removed WebSocket subscription for {symbol}")

    async def _close_all_ws_connections(self):
        """Close all WebSocket connections and cleanup tasks."""
        # Clear subscriptions
        self._ws_subscriptions.clear()

        # Close all WebSocket connections in the Binance client
        await binance_client.close()

    async def _process_kline_update(self, symbol: str, kline_data: dict):
        """Process incoming kline data from WebSocket."""
        if not self._running:
            return

        try:
            # Only process closed klines (finalized candles)
            if not kline_data.get('k', {}).get('x', False):
                return

            # Extract kline data
            kline = kline_data['k']
            symbol_from_kline = kline['s'].replace('USDT', '')  # Remove USDT suffix

            # Verify symbol matches
            if symbol_from_kline != symbol:
                logger.warning(f"Symbol mismatch: expected {symbol}, got {symbol_from_kline}")
                return

            # Convert WebSocket kline format to match our expected format
            # Convert timestamps from milliseconds to datetime objects (matching REST API format)
            candle = {
                'open_time': datetime.fromtimestamp(int(kline['t']) / 1000),
                'open': float(kline['o']),
                'high': float(kline['h']),
                'low': float(kline['l']),
                'close': float(kline['c']),
                'volume': float(kline['v']),
                'close_time': datetime.fromtimestamp(int(kline['T']) / 1000),
                'quote_volume': float(kline['q']),
                'trades': int(kline['n'])
            }

            # Update candle history for this symbol
            if symbol not in self._candle_history:
                self._candle_history[symbol] = []

            # Add the new candle to history
            self._candle_history[symbol].append(candle)

            # Keep only the most recent candles (remove oldest if we exceed limit)
            if len(self._candle_history[symbol]) > self._history_limit:
                self._candle_history[symbol] = self._candle_history[symbol][-self._history_limit:]

            # Get or create state for this symbol
            if symbol not in self.states:
                self.states[symbol] = ScannerState(symbol)

            state_machine = self.states[symbol]
            old_state = state_machine.state.value
            old_high = state_machine.previous_high

            # Analyze the candle data using our historical candles for technical indicators
            # We need to pass enough historical data for indicators like 20-period EMA, etc.
            analysis = analyze_candle_data(self._candle_history[symbol])

            if "error" in analysis:
                logger.warning(f"{symbol}: Analysis error: {analysis['error']}")
                return

            # Process the new candle through state machine
            state_machine.process_new_candle(analysis)

            new_state = state_machine.state.value
            new_high = state_machine.previous_high

            # Always update the DB if state changed or high changed
            if old_state != new_state or old_high != new_high:
                if old_state != new_state:
                    logger.info(f"{symbol}: {old_state} → {new_state}")

                db = SessionLocal()
                try:
                    # Update all watchlist rows for this symbol
                    coins = db.query(models.WatchlistCoin).filter(models.WatchlistCoin.symbol == symbol).all()
                    for coin in coins:
                        coin.state = new_state
                        coin.previous_high = new_high
                        if new_state == "SIGNAL_ACTIVE" and old_state != new_state:
                            coin.signal_time = state_machine.signal_time
                    db.commit()
                finally:
                    db.close()

                # Broadcast state change to connected WebSocket clients
                await ws_hub.broadcast_state_change(
                    symbol=symbol,
                    old_state=old_state,
                    new_state=new_state,
                    signal_time=state_machine.signal_time,
                )

                # If signal just became active, trigger quality analysis + notification
                if new_state == "SIGNAL_ACTIVE" and old_state != new_state:
                    logger.info(f"*** SIGNAL TRIGGERED for {symbol}! ***")

                    # 1. Run Quality Analysis
                    qa = await run_quality_analysis(symbol)

                    db = SessionLocal()
                    try:
                        # Find users to notify and create Signal/QualityReport records
                        fcm_tokens = []
                        for coin in coins:
                            # 1. Update watchlist coin score
                            coin.quality_score = qa["overall_score"]

                            # 2. Create Signal record
                            new_signal = models.Signal(
                                watchlist_coin_id=coin.id,
                                symbol=symbol,
                                status=models.SignalStatusEnum.ACTIVE.value,
                            )
                            db.add(new_signal)
                            db.flush()  # flush to get new_signal.id

                            # 3. Create Quality Report record
                            new_qr = models.QualityReport(
                                signal_id=new_signal.id,
                                coin_symbol=symbol,
                                overall_score=qa["overall_score"],
                                passed_checks=qa.get("passed_checks", 0),
                                failed_checks=qa.get("failed_checks", 0),
                                checks_data=qa.get("checks", []),
                            )
                            db.add(new_qr)

                            # 4. Gather FCM tokens
                            wl = db.query(models.Watchlist).filter(models.Watchlist.id == coin.watchlist_id).first()
                            if wl:
                                user = db.query(models.User).filter(models.User.id == wl.user_id).first()
                                if user and user.fcm_token and user.push_enabled and user.signals_enabled:
                                    fcm_tokens.append(user.fcm_token)

                        db.commit()

                        # Send Notifications
                        if fcm_tokens:
                            from engine.criteria_registry import CRITERIA_REGISTRY
                            c_names = []
                            for cid in state_machine.criteria_ids:
                                criteria = CRITERIA_REGISTRY.get(cid)
                                if criteria:
                                    c_names.append(criteria.name)
                            criteria_str = ", ".join(c_names) if c_names else "Configured Setup"
                            
                            notification_engine.send_signal_notification(symbol, fcm_tokens, criteria_name=criteria_str)
                        else:
                            logger.info(f"No active FCM tokens to notify for {symbol}.")

                    except Exception as e:
                        logger.error(f"Error handling signal for {symbol}: {e}")
                    finally:
                        db.close()

        except Exception as e:
            logger.error(f"Error processing kline update for {symbol}: {e}")


# Singleton instance
scanner_engine = TradingScannerEngine()