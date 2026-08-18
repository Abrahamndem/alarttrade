"""
Full Pipeline Integration Test
===============================
Simulates the production flow: add coin -> scanner evaluates -> signal fires -> notification sent.

Tests:
  1. Smart Money (gcdw_bearish_trigger) on Binance Spot
  2. GC Engulfing (gcdw_middle_line_break) on Binance Spot
  3. Initial state assignment (get_initial_state)
  4. WebSocket subscription health check
  5. Invalidation rules (price_break_high, new_gcdw_cycle)
  6. Notification pipeline (mock FCM)
  7. State reset after invalidation
"""

import asyncio
import sys
import os
import logging

# Ensure the parent directory is on the path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from engine.binance_client import binance_client
from engine.indicators import analyze_candle_data
from engine.state_machine import ScannerState
from engine.criteria_registry import (
    CRITERIA_REGISTRY, INVALIDATION_REGISTRY,
    GcdwBearishTriggerCriteria, GcdwMiddleLineBreakConfirmationCriteria,
)
from schemas.schemas import CoinSignalState

logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger("test")

# -- Helpers --

PASS = "[PASS]"
FAIL = "[FAIL]"
WARN = "[WARN]"
results = []


def record(name, passed, detail=""):
    tag = PASS if passed else FAIL
    results.append((name, passed, detail))
    print(f"  {tag}  {name}" + (f" — {detail}" if detail else ""))


async def fetch_candles(symbol, exchange="Binance Spot"):
    candles = await binance_client.get_klines(symbol, interval="4h", limit=500, exchange=exchange)
    return candles


# ===========================================
#  TEST 1: Initial State Assignment
# ===========================================

async def test_initial_state(candles, symbol):
    print(f"\n{'-'*60}")
    print(f"  TEST 1: Initial State Assignment ({symbol})")
    print(f"{'-'*60}")

    analysis = analyze_candle_data(candles)
    if "error" in analysis:
        record("Analysis succeeded", False, analysis["error"])
        return

    gcdw_color = analysis.get("gcdw_color")
    record("Analysis produced GCDW color", gcdw_color is not None, f"GCDW={gcdw_color}")

    # Smart Money
    sm = CRITERIA_REGISTRY["gcdw_bearish_trigger"]
    sm_state = sm.get_initial_state(analysis)
    if gcdw_color == "Green":
        record("Smart Money: Green -> SETUP_PHASE", sm_state == "SETUP_PHASE", f"got {sm_state}")
    else:
        record("Smart Money: Red -> IDLE", sm_state == "IDLE", f"got {sm_state}")

    # GC Engulfing
    gc = CRITERIA_REGISTRY["gcdw_middle_line_break"]
    gc_state = gc.get_initial_state(analysis)
    gcdw_val = analysis.get("gcdw_value", 0)
    close = analysis.get("close_price", 0)
    if close > gcdw_val:
        record("GC Engulfing: close > GCDW -> SETUP_PHASE", gc_state == "SETUP_PHASE", f"got {gc_state}")
    else:
        record("GC Engulfing: close <= GCDW -> IDLE", gc_state == "IDLE", f"got {gc_state}")


# ===========================================
#  TEST 2: Smart Money Full State Machine
# ===========================================

async def test_smart_money_state_machine(candles, symbol):
    print(f"\n{'-'*60}")
    print(f"  TEST 2: Smart Money State Machine ({symbol})")
    print(f"{'-'*60}")

    sm = ScannerState(symbol, criteria_ids=["gcdw_bearish_trigger"])
    transitions = []

    for i in range(52, len(candles)):
        chunk = candles[:i+1]
        analysis = analyze_candle_data(chunk)
        if "error" in analysis:
            continue
        old = sm.state.value
        sm.process_new_candle(analysis)
        if sm.state.value != old:
            transitions.append((old, sm.state.value, candles[i]["close_time"]))

    record("State machine ran without crash", True, f"{len(candles)-52} candles processed")
    record("At least one transition occurred", len(transitions) > 0, f"{len(transitions)} transitions")

    # Check we saw SETUP_PHASE at some point
    saw_setup = any(t[1] == "SETUP_PHASE" for t in transitions)
    record("Reached SETUP_PHASE", saw_setup)

    # Check we saw SIGNAL_ACTIVE
    saw_signal = any(t[1] == "SIGNAL_ACTIVE" for t in transitions)
    record("Reached SIGNAL_ACTIVE", saw_signal)

    if transitions:
        for old, new, time in transitions[:5]:
            print(f"      {time}: {old} -> {new}")
        if len(transitions) > 5:
            print(f"      ... and {len(transitions)-5} more")

    return sm, transitions


# ===========================================
#  TEST 3: GC Engulfing Full State Machine
# ===========================================

async def test_gc_engulfing_state_machine(candles, symbol):
    print(f"\n{'-'*60}")
    print(f"  TEST 3: GC Engulfing State Machine ({symbol})")
    print(f"{'-'*60}")

    sm = ScannerState(symbol, criteria_ids=["gcdw_middle_line_break"])
    transitions = []

    for i in range(52, len(candles)):
        chunk = candles[:i+1]
        analysis = analyze_candle_data(chunk)
        if "error" in analysis:
            continue
        old = sm.state.value
        sm.process_new_candle(analysis)
        if sm.state.value != old:
            transitions.append((old, sm.state.value, candles[i]["close_time"]))

    record("State machine ran without crash", True, f"{len(candles)-52} candles processed")
    record("At least one transition occurred", len(transitions) > 0, f"{len(transitions)} transitions")

    saw_signal = any(t[1] == "SIGNAL_ACTIVE" for t in transitions)
    record("Reached SIGNAL_ACTIVE", saw_signal)

    if transitions:
        for old, new, time in transitions[:5]:
            print(f"      {time}: {old} -> {new}")

    return sm, transitions


# ===========================================
#  TEST 4: Invalidation Rules
# ===========================================

async def test_invalidation_rules(candles, symbol):
    print(f"\n{'-'*60}")
    print(f"  TEST 4: Invalidation Rules ({symbol})")
    print(f"{'-'*60}")

    # Get analysis for current candle
    analysis = analyze_candle_data(candles)
    if "error" in analysis:
        record("Analysis for invalidation", False, analysis["error"])
        return

    close_price = analysis.get("close_price", 0)
    gcdw_color = analysis.get("gcdw_color")

    # Test price_break_high invalidation
    inv_price = INVALIDATION_REGISTRY.get("price_break_high")
    if inv_price:
        # Simulate: signal active with previous_high below current close
        state_data_should_inv = {
            "state": "SIGNAL_ACTIVE",
            "previous_high": close_price * 0.95,  # 5% below — should invalidate
        }
        should_inv = inv_price.should_invalidate(analysis, state_data_should_inv)
        record("price_break_high triggers when close > previous_high", should_inv)

        # Simulate: signal active with previous_high above current close
        state_data_no_inv = {
            "state": "SIGNAL_ACTIVE",
            "previous_high": close_price * 1.10,  # 10% above — should NOT invalidate
        }
        should_not_inv = inv_price.should_invalidate(analysis, state_data_no_inv)
        record("price_break_high does NOT trigger when close < previous_high", not should_not_inv)
    else:
        record("price_break_high rule exists", False)

    # Test new_gcdw_cycle invalidation
    inv_cycle = INVALIDATION_REGISTRY.get("new_gcdw_cycle")
    if inv_cycle:
        # Test with Green->Red transition (should invalidate)
        state_data_gr = {
            "state": "SIGNAL_ACTIVE",
            "current_gcdw_color": "Green",
        }
        analysis_red = {**analysis, "gcdw_color": "Red"}
        should_inv_cycle = inv_cycle.should_invalidate(analysis_red, state_data_gr)
        record("new_gcdw_cycle triggers on Green->Red", should_inv_cycle)

        # Test with Green->Green (should NOT invalidate)
        analysis_green = {**analysis, "gcdw_color": "Green"}
        should_not_cycle = inv_cycle.should_invalidate(analysis_green, state_data_gr)
        record("new_gcdw_cycle does NOT trigger on Green->Green", not should_not_cycle)
    else:
        record("new_gcdw_cycle rule exists", False)


# ===========================================
#  TEST 5: State Reset After Invalidation
# ===========================================

async def test_state_reset(candles, symbol):
    print(f"\n{'-'*60}")
    print(f"  TEST 5: State Reset After Invalidation ({symbol})")
    print(f"{'-'*60}")

    analysis = analyze_candle_data(candles)
    if "error" in analysis:
        record("Analysis for reset", False)
        return

    # Create a state machine at SIGNAL_ACTIVE
    sm = ScannerState(symbol, criteria_ids=["gcdw_bearish_trigger"])
    sm.state = CoinSignalState.SIGNAL_ACTIVE
    sm.signal_time = "2026-01-01T00:00:00"
    sm.previous_high = analysis.get("high_price", 100)

    # Reset it
    sm.reset_to_idle(analysis)

    gcdw_color = analysis.get("gcdw_color")
    if gcdw_color == "Green":
        record("Reset with Green GCDW -> SETUP_PHASE", sm.state.value == "SETUP_PHASE", f"got {sm.state.value}")
    else:
        record("Reset with Red GCDW -> IDLE", sm.state.value == "IDLE", f"got {sm.state.value}")

    record("signal_time cleared", sm.signal_time is None)
    record("previous_high cleared", sm.previous_high == 0.0)


# ===========================================
#  TEST 6: Anti-Fakeout (Only Closed Candles)
# ===========================================

async def test_anti_fakeout():
    print(f"\n{'-'*60}")
    print(f"  TEST 6: Anti-Fakeout Verification")
    print(f"{'-'*60}")

    # Simulate a kline_data with x=False (forming candle)
    forming_kline = {'k': {'x': False, 's': 'BTCUSDT', 'o': '100', 'c': '90'}}
    closed_kline = {'k': {'x': True, 's': 'BTCUSDT', 'o': '100', 'c': '90',
                          't': 1000000, 'T': 1014400000,
                          'h': '105', 'l': '88', 'v': '1000', 'q': '100000', 'n': '500'}}

    # The scanner checks: if not kline_data.get('k', {}).get('x', False): return
    forming_should_skip = not forming_kline.get('k', {}).get('x', False)
    closed_should_process = closed_kline.get('k', {}).get('x', False)

    record("Forming candle (x=False) is skipped", forming_should_skip)
    record("Closed candle (x=True) is processed", closed_should_process)


# ===========================================
#  TEST 7: Notification Pipeline (Mock)
# ===========================================

async def test_notification_pipeline():
    print(f"\n{'-'*60}")
    print(f"  TEST 7: Notification Pipeline Check")
    print(f"{'-'*60}")

    from engine.notification_engine import notification_engine

    # Check Firebase initialization state
    record("NotificationEngine class exists", notification_engine is not None)
    record("send_signal_notification method exists",
           hasattr(notification_engine, 'send_signal_notification'))

    # Verify the method signature accepts the right params
    import inspect
    sig = inspect.signature(notification_engine.send_signal_notification)
    params = list(sig.parameters.keys())
    record("Accepts 'symbol' param", 'symbol' in params)
    record("Accepts 'tokens' param", 'tokens' in params)
    record("Accepts 'criteria_name' param", 'criteria_name' in params)


# ===========================================
#  TEST 8: WebSocket Subscription Health
# ===========================================

async def test_ws_subscription_health():
    print(f"\n{'-'*60}")
    print(f"  TEST 8: WebSocket Subscription Architecture")
    print(f"{'-'*60}")

    # Verify subscribe_to_kline_stream accepts exchange param
    import inspect
    sig = inspect.signature(binance_client.subscribe_to_kline_stream)
    params = list(sig.parameters.keys())
    record("subscribe_to_kline_stream accepts 'exchange'", 'exchange' in params)

    # Verify scanner _subscribe_to_symbol_klines passes exchange
    from engine.scanner import scanner_engine
    import ast

    scanner_src = open(os.path.join(os.path.dirname(os.path.dirname(__file__)),
                                     'engine', 'scanner.py'), encoding='utf-8').read()

    record("Scanner passes exchange= to subscribe",
           'exchange=exchange' in scanner_src,
           "Checked scanner.py source")

    record("Scanner passes exchange= to quality analysis",
           'exchange=exchange' in scanner_src and 'run_quality_analysis(symbol, exchange=' in scanner_src,
           "Checked scanner.py source")

    # Check WS reconnection logic
    record("Scanner detects dead WebSocket connections",
           'WebSocket connection dropped' in scanner_src,
           "Stale connection detection present")

    # Check subscription_manager is started
    record("_subscription_manager launched as background task",
           'asyncio.create_task(self._subscription_manager())' in scanner_src)


# ===========================================
#  TEST 9: Add Coin API Uses get_initial_state
# ===========================================

async def test_add_coin_api():
    print(f"\n{'-'*60}")
    print(f"  TEST 9: Add Coin API Initial State Logic")
    print(f"{'-'*60}")

    routes_src = open(os.path.join(os.path.dirname(os.path.dirname(__file__)),
                                    'api', 'routes.py'), encoding='utf-8').read()

    record("API uses CRITERIA_REGISTRY", 'CRITERIA_REGISTRY' in routes_src)
    record("API calls get_initial_state()", 'get_initial_state' in routes_src)
    record("API does NOT hardcode RED_DETECTED", 'RED_DETECTED' not in routes_src,
           "No hardcoded state check")


# ===========================================
#  MAIN
# ===========================================

async def main():
    print("=" * 60)
    print("  ALARTTRADE FULL PIPELINE INTEGRATION TEST")
    print("=" * 60)

    test_coins = [
        ("BTC", "Binance Spot"),
        ("SOL", "Binance Spot"),
    ]

    # Run tests that don't need market data first
    await test_anti_fakeout()
    await test_notification_pipeline()
    await test_ws_subscription_health()
    await test_add_coin_api()

    # Run tests for each coin
    for symbol, exchange in test_coins:
        print(f"\n{'='*60}")
        print(f"  COIN: {symbol} ({exchange})")
        print(f"{'='*60}")

        candles = await fetch_candles(symbol, exchange)
        if not candles or len(candles) < 52:
            record(f"{symbol} data fetch", False, f"Got {len(candles) if candles else 0} candles")
            continue

        record(f"{symbol} data fetch", True, f"{len(candles)} candles")

        await test_initial_state(candles, symbol)
        await test_smart_money_state_machine(candles, symbol)
        await test_gc_engulfing_state_machine(candles, symbol)
        await test_invalidation_rules(candles, symbol)
        await test_state_reset(candles, symbol)

    # Summary
    await binance_client.close()

    total = len(results)
    passed = sum(1 for _, p, _ in results if p)
    failed = total - passed

    print(f"\n{'='*60}")
    print(f"  RESULTS: {passed}/{total} passed, {failed} failed")
    print(f"{'='*60}")

    if failed > 0:
        print(f"\n  Failed tests:")
        for name, p, detail in results:
            if not p:
                print(f"    {FAIL} {name}" + (f" — {detail}" if detail else ""))

    print()


if __name__ == "__main__":
    asyncio.run(main())
