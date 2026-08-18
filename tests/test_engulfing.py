"""
Test script to verify ONLY the 4H GC ENGULFING criteria against live Binance data
for specific meme/alt coins.

Run with: python -m tests.test_engulfing
"""

import asyncio
import logging
import sys
import os

# Force UTF-8 output on Windows
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# Add parent dir to path so we can import engine modules
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from engine.binance_client import binance_client
from engine.indicators import analyze_candle_data
from engine.criteria_registry import CRITERIA_REGISTRY
from engine.state_machine import ScannerState
from schemas.schemas import CoinSignalState

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("test_engulfing")


async def test_engulfing_for_symbol(symbol: str, exchange: str = "Binance Spot"):
    """Fetch real data and test GC ENGULFING for a symbol."""
    print(f"\n{'='*70}")
    print(f"  Testing: {symbol} (4H) on {exchange}")
    print(f"{'='*70}")

    candles = await binance_client.get_klines(symbol, "4h", limit=500, exchange=exchange)
    if not candles:
        print(f"  [FAIL] No candle data returned for {symbol}")
        return

    print(f"  [DATA] Fetched {len(candles)} candles")
    print(f"  [DATE] Range: {candles[0]['open_time']} -> {candles[-1]['close_time']}")

    # Last closed candle and forming candle
    last_closed = candles[-2]
    forming = candles[-1]

    print(f"\n  -- Last Closed Candle --")
    print(f"  Open:  {last_closed['open']}")
    print(f"  High:  {last_closed['high']}")
    print(f"  Low:   {last_closed['low']}")
    print(f"  Close: {last_closed['close']}")

    print(f"\n  -- Currently Forming Candle --")
    print(f"  Open:  {forming['open']}")
    print(f"  High:  {forming['high']}")
    print(f"  Low:   {forming['low']}")
    print(f"  Close: {forming['close']} (still changing)")

    # Run analysis on closed candles (excluding forming)
    closed_candles = candles[:-1]
    analysis = analyze_candle_data(closed_candles)

    if "error" in analysis:
        print(f"  [FAIL] Analysis error: {analysis['error']}")
        return

    print(f"\n  -- Indicator Values (from last closed candle) --")
    print(f"  GCDW Color:       {analysis['gcdw_color']}")
    if analysis['gcdw_value']:
        print(f"  GCDW Value:       {analysis['gcdw_value']:.6f}")
    else:
        print(f"  GCDW Value:       None")
    print(f"  Close Price:      {analysis['close_price']:.6f}")
    print(f"  Open Price:       {analysis['open_price']:.6f}")

    # -- Test Criteria 3: 4H GC ENGULFING --
    print(f"\n  -- Criteria 3: 4H GC ENGULFING (gcdw_middle_line_break) --")
    criteria3 = CRITERIA_REGISTRY.get("gcdw_middle_line_break")
    gcdw_val = analysis.get("gcdw_value")
    if criteria3 and gcdw_val is not None:
        close_above = analysis['close_price'] > gcdw_val
        print(f"  Candle N close ({analysis['close_price']:.6f}) vs GCDW ({gcdw_val:.6f}): {'ABOVE [OK]' if close_above else 'BELOW [X]'}")

        if close_above:
            print(f"  -> Candle N closed above GCDW -> SETUP_PHASE")
            # Now check forming candle's open
            forming_above = forming['open'] > gcdw_val
            print(f"  Candle N+1 open ({forming['open']:.6f}) vs GCDW ({gcdw_val:.6f}): {'ABOVE [OK]' if forming_above else 'BELOW [X]'}")
            if forming_above:
                print(f"  >>> SIGNAL! GC ENGULFING CONFIRMED -> WOULD TRIGGER IMMEDIATELY!")
            else:
                print(f"  [X] Candle N+1 opened below GCDW -> breakout failed, reset to IDLE")
        else:
            print(f"  [WAIT] Candle N did NOT close above GCDW. Waiting...")

    # -- Full state machine simulation --
    print(f"\n  -- Full State Machine Simulation --")
    await _simulate_state_machine(symbol, candles, "gcdw_middle_line_break", "4H GC ENGULFING")


async def _simulate_state_machine(symbol: str, candles: list, criteria_id: str, criteria_name: str):
    """Simulate the state machine through the last candles to find recent signals."""
    print(f"\n  -- Simulating {criteria_name} over history --")

    if len(candles) < 200:
        print(f"  [FAIL] Not enough candles for simulation")
        return

    state = ScannerState(symbol, criteria_ids=[criteria_id])
    transitions = []

    # Process candles one by one, starting from enough history for indicators
    for i in range(200, len(candles) - 1):  # -1 to exclude forming candle
        history = candles[:i + 1]
        analysis = analyze_candle_data(history)
        if "error" in analysis:
            continue

        old_state = state.state.value
        state.process_new_candle(analysis)
        new_state = state.state.value

        if old_state != new_state:
            candle_time = candles[i]['close_time']
            transitions.append((candle_time, old_state, new_state))

    # Now manually test the forming candle immediate confirmation logic
    forming = candles[-1]
    history = candles[:-1]
    analysis = analyze_candle_data(history)
    gcdw_val = analysis.get('gcdw_value')
    
    if state.state.value == "SETUP_PHASE" and gcdw_val is not None:
        if forming['open'] > gcdw_val:
            transitions.append((forming['open_time'], "SETUP_PHASE", "SIGNAL_ACTIVE (Immediate from forming candle)"))
            state.state = CoinSignalState.SIGNAL_ACTIVE
        else:
            transitions.append((forming['open_time'], "SETUP_PHASE", "IDLE (Failed forming candle check)"))
            state.state = CoinSignalState.IDLE

    if transitions:
        # Show last 10 transitions
        recent = transitions[-10:]
        for t_time, old, new in recent:
            marker = ">>>" if "SIGNAL_ACTIVE" in new else "   "
            print(f"    {marker} {t_time}: {old} -> {new}")
        print(f"  Total transitions: {len(transitions)}")
    else:
        print(f"  No state transitions detected in last {len(candles) - 200} candles")

    print(f"  Current state: {state.state.value}")


async def main():
    test_symbols = ["FHEUSDT", "PRLUSDT", "UAIUSDT", "PIEVARSUSDT"]

    print("\n" + "=" * 70)
    print("  ALARTTRADE CRITERIA TEST SUITE (4H GC ENGULFING ONLY)")
    print("  Testing GC Engulfing against live Binance 4H data")
    print("=" * 70)

    for symbol in test_symbols:
        try:
            # You can change to Binance Alpha if needed
            await test_engulfing_for_symbol(symbol, exchange="Binance Alpha")
        except Exception as e:
            print(f"\n  [ERROR] Error testing {symbol}: {e}")
            import traceback
            traceback.print_exc()

    await binance_client.close()

    print("\n" + "=" * 70)
    print("  TEST COMPLETE")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
