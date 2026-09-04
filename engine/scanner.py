"""Trading Scanner Engine — background 4H candle loop with real Binance data via WebSocket."""

import logging
import asyncio
from datetime import datetime
from typing import Dict, List, Set
from collections import deque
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

def _on_task_done(task: asyncio.Task, bg_set: set):
    bg_set.discard(task)
    if not task.cancelled() and task.exception():
        logger.error(f"Background task failed with exception: {task.exception()}", exc_info=task.exception())

class TradingScannerEngine:
    """Background scanner that monitors watchlist coins on the 4H timeframe using WebSocket."""

    def __init__(self):
        self.states: Dict[str, ScannerState] = {}
        self._running = False
        # WebSocket tracking
        self._ws_subscriptions: Dict[str, str] = {}   # symbol -> stream_name
        # Candle history for technical indicators
        self._candle_history: Dict[str, deque] = {}  # symbol -> deque of candles
        self._history_limit = 500  # 500 candles to allow 144-period GCDW to converge
        self._background_tasks: Set[asyncio.Task] = set() # Keep references to async tasks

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
        # Launch subscription manager as a background task to pick up newly added coins
        task = asyncio.create_task(self._subscription_manager())
        self._background_tasks.add(task)
        task.add_done_callback(lambda t: _on_task_done(t, self._background_tasks))
        logger.info("Scanner engine WebSocket subscription manager started")

    async def stop(self):
        """Stop the WebSocket-based scanning."""
        self._running = False
        # Close all WebSocket connections
        await self._close_all_ws_connections()
        logger.info("Scanner engine stopped")

    def _fetch_db_symbol_data(self):
        """Synchronously fetch watchlist symbols from DB."""
        db = SessionLocal()
        try:
            symbol_data = {}
            watchlist_coins = db.query(models.WatchlistCoin).all()
            for coin in watchlist_coins:
                symbol_data[coin.symbol] = (coin.state, coin.previous_high, coin.criteria_ids, coin.invalidation_ids, coin.exchange)
            return symbol_data
        finally:
            db.close()

    async def _setup_initial_subscriptions(self):
        """Set up initial WebSocket subscriptions based on current watchlist."""
        # Fetch DB data in a separate thread to prevent blocking the event loop
        symbol_data = await asyncio.to_thread(self._fetch_db_symbol_data)

        try:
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

        except Exception as e:
            logger.error(f"Error setting up initial subscriptions: {e}")

        if not self.states:
            return

        # Fetch initial historical data and subscribe to WebSocket streams for all tracked symbols
        symbols_to_init = list(self.states.keys())
        
        # Concurrent fetching of historical data
        fetch_tasks = [self._initialize_candle_history(symbol) for symbol in symbols_to_init]
        await asyncio.gather(*fetch_tasks, return_exceptions=True)

        # Concurrent subscription to streams
        sub_tasks = [self._subscribe_to_symbol_klines(symbol) for symbol in symbols_to_init]
        await asyncio.gather(*sub_tasks, return_exceptions=True)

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
        try:
            # Fetch DB data in a separate thread to prevent blocking the event loop
            symbol_data = await asyncio.to_thread(self._fetch_db_symbol_data)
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

            # Re-subscribe any symbols whose WebSocket connection died
            # (Binance drops connections periodically — the cleanup removes the stream
            #  from binance_client._ws_connections but the symbol stays in self.states)
            for symbol in db_symbols & tracked_symbols:
                if symbol not in self._ws_subscriptions:
                    logger.warning(f"{symbol}: WebSocket subscription lost — re-subscribing")
                    await self._subscribe_to_symbol_klines(symbol)
                else:
                    # Check if the actual WebSocket connection is still alive
                    stream_name = self._ws_subscriptions[symbol]
                    if stream_name not in binance_client._ws_connections:
                        logger.warning(f"{symbol}: WebSocket connection dropped — re-subscribing")
                        del self._ws_subscriptions[symbol]
                        await self._subscribe_to_symbol_klines(symbol)

        except Exception as e:
            logger.error(f"Error syncing subscriptions: {e}")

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
                # Create a task to handle the async processing and track it
                task = asyncio.create_task(self._process_kline_update(symbol, kline_data))
                self._background_tasks.add(task)
                task.add_done_callback(lambda t: _on_task_done(t, self._background_tasks))

            # Get the exchange from the state machine
            exchange = self.states[symbol].exchange if symbol in self.states else "Binance Spot"

            # Subscribe via Binance client
            await binance_client.subscribe_to_kline_stream(
                symbol,
                settings.scan_timeframe,
                kline_callback,
                exchange=exchange
            )

            self._ws_subscriptions[symbol] = stream_name
            logger.info(f"Subscribed to {stream_name} WebSocket stream ({exchange})")

        except Exception as e:
            logger.error(f"Failed to subscribe to {symbol} kline stream: {e}")

    async def _initialize_candle_history(self, symbol: str):
        """Fetch initial historical candle data for technical indicators."""
        try:
            # Fetch historical candles (we need enough for our indicators)
            # For 4H timeframe, we'll fetch 500 candles to allow the 144-period GCDW to converge
            exchange = self.states[symbol].exchange if symbol in self.states else "Binance Spot"
            candles = await binance_client.get_klines(symbol, settings.scan_timeframe, limit=500, exchange=exchange)

            # Store in our history dictionary as a deque for O(1) performance
            self._candle_history[symbol] = deque(candles, maxlen=self._history_limit)

            logger.info(f"Initialized candle history for {symbol} with {len(candles)} candles")
            
            # Evaluate the last closed candle on startup for ALL states.
            # Previously this only ran for IDLE coins, which meant coins in SETUP_PHASE
            # after a server restart would miss the trigger candle if it closed
            # between server shutdown and restart.
            if len(candles) >= 2 and symbol in self.states:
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
                
                # Process the last closed candle
                self._candle_history[symbol] = deque(candles[:-1], maxlen=self._history_limit)  # Exclude the forming candle for this evaluation
                await self._process_kline_update(symbol, fake_kline_data)
                
                # Restore the forming candle so it can be updated by the websocket.
                self._candle_history[symbol].append(forming)
                
                # ── GC ENGULFING immediate confirmation ──
                # GC ENGULFING requires two candles:
                #   Candle N closes above GCDW → SETUP_PHASE
                #   Candle N+1 opens above GCDW → SIGNAL_ACTIVE
                # Since candle N+1's OPEN is already known (the forming candle),
                # we can confirm immediately without waiting up to 4 hours for it to close.
                state_machine = self.states.get(symbol)
                if (state_machine
                    and state_machine.state.value == "SETUP_PHASE"
                    and 'gcdw_middle_line_break' in (state_machine.criteria_ids or [])):
                    
                    full_analysis = analyze_candle_data(list(self._candle_history[symbol]))
                    if 'error' not in full_analysis:
                        gcdw_val = full_analysis.get('gcdw_value')
                        if gcdw_val is not None and forming['open'] > gcdw_val:
                            logger.info(f"{symbol}: GC ENGULFING — forming candle opened above GCDW ({forming['open']:.4f} > {gcdw_val:.4f}). Confirming signal immediately.")
                            # Pop forming candle so _process_kline_update can re-add it
                            self._candle_history[symbol].pop()
                            forming_kline = {
                                'k': {
                                    'x': True,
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
                            await self._process_kline_update(symbol, forming_kline)
                        elif gcdw_val is not None:
                            logger.info(f"{symbol}: GC ENGULFING — forming candle opened below GCDW ({forming['open']:.4f} <= {gcdw_val:.4f}). Resetting to IDLE.")
                            state_machine.state = CoinSignalState.IDLE
                            await asyncio.to_thread(
                                self._update_symbol_state_db,
                                symbol, "IDLE", 0.0, None, "SETUP_PHASE"
                            )
                
        except Exception as e:
            logger.error(f"Failed to initialize candle history for {symbol}: {e}")
            # Initialize with empty deque to avoid None errors
            self._candle_history[symbol] = deque(maxlen=self._history_limit)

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
                'quote_volume': float(kline.get('q', 0)),
                'trades': int(kline.get('n', 0))
            }

            # Update candle history for this symbol
            if symbol not in self._candle_history:
                self._candle_history[symbol] = deque(maxlen=self._history_limit)

            # Add the new candle to history (deque automatically drops oldest)
            self._candle_history[symbol].append(candle)

            # Get or create state for this symbol
            if symbol not in self.states:
                self.states[symbol] = ScannerState(symbol)

            state_machine = self.states[symbol]
            old_state = state_machine.state.value
            old_high = state_machine.previous_high

            # Analyze the candle data using our historical candles for technical indicators
            # Convert deque back to list for technical indicator functions
            analysis = analyze_candle_data(list(self._candle_history[symbol]))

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

                # Run DB updates in a separate thread
                await asyncio.to_thread(
                    self._update_symbol_state_db, 
                    symbol, new_state, new_high, state_machine.signal_time, old_state
                )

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
                    exchange = state_machine.exchange if state_machine else "Binance Spot"
                    qa = await run_quality_analysis(symbol, exchange=exchange)

                    try:
                        # Find users to notify and create Signal/QualityReport records via background thread
                        fcm_tokens = await asyncio.to_thread(
                            self._handle_signal_db_updates,
                            symbol,
                            qa["overall_score"],
                            qa.get("passed_checks", 0),
                            qa.get("failed_checks", 0),
                            qa.get("checks", [])
                        )

                        # Send Notifications
                        if fcm_tokens:
                            from engine.criteria_registry import CRITERIA_REGISTRY
                            c_names = []
                            for cid in state_machine.criteria_ids:
                                criteria = CRITERIA_REGISTRY.get(cid)
                                if criteria:
                                    c_names.append(criteria.name)
                            criteria_str = ", ".join(c_names) if c_names else "Configured Setup"
                            
                            await notification_engine.send_signal_notification(symbol, fcm_tokens, criteria_name=criteria_str)
                        else:
                            logger.info(f"No active FCM tokens to notify for {symbol}.")

                    except Exception as e:
                        logger.error(f"Error handling signal for {symbol}: {e}")

        except Exception as e:
            logger.error(f"Error processing kline update for {symbol}: {e}")

    def _update_symbol_state_db(self, symbol, new_state, new_high, signal_time, old_state):
        db = SessionLocal()
        try:
            # Update all watchlist rows for this symbol
            coins = db.query(models.WatchlistCoin).filter(models.WatchlistCoin.symbol == symbol).all()
            for coin in coins:
                coin.state = new_state
                coin.previous_high = new_high
                if new_state == "SIGNAL_ACTIVE" and old_state != new_state:
                    coin.signal_time = signal_time
            db.commit()
        finally:
            db.close()

    def _handle_signal_db_updates(self, symbol, qa_overall_score, qa_passed, qa_failed, qa_checks):
        fcm_tokens = []
        db = SessionLocal()
        try:
            coins = db.query(models.WatchlistCoin).filter(models.WatchlistCoin.symbol == symbol).all()
            for coin in coins:
                # 1. Update watchlist coin score
                coin.quality_score = qa_overall_score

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
                    overall_score=qa_overall_score,
                    passed_checks=qa_passed,
                    failed_checks=qa_failed,
                    checks_data=qa_checks,
                )
                db.add(new_qr)

                # 4. Gather FCM tokens
                wl = db.query(models.Watchlist).filter(models.Watchlist.id == coin.watchlist_id).first()
                if wl:
                    user = db.query(models.User).filter(models.User.id == wl.user_id).first()
                    if user and user.fcm_token and user.push_enabled and user.signals_enabled:
                        fcm_tokens.append(user.fcm_token)

            db.commit()
            return fcm_tokens
        except Exception as e:
            db.rollback()
            raise e
        finally:
            db.close()


# Singleton instance
scanner_engine = TradingScannerEngine()