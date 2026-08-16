"""Technical indicator calculations: GCDW, Parabolic SAR, Ichimoku Cloud."""

import logging
from typing import List, Dict, Optional, Tuple
import math

logger = logging.getLogger("alarttrade.engine.indicators")


# ─────────────────────────────────────────────────────
#  GCDW (Green-Candle-Down-Wick) Indicator
# ─────────────────────────────────────────────────────

def compute_gcdw(candles: List[Dict], length: int = 144, poles: int = 4) -> Optional[str]:
    """Compute GCDW (Gaussian Channel Middle Line) state.

    Uses a 4-pole Gaussian filter on 4H candle data.
    Returns 'Red' or 'Green' based on the filter slope.
    - Green: filt > filt[1]
    - Red: filt < filt[1]
    """
    if len(candles) < 2:
        return None

    beta = (1 - math.cos(4 * math.asin(1.0) / length)) / (math.pow(1.414, 2 / poles) - 1)
    alpha = -beta + math.sqrt(beta * beta + 2 * beta)

    def f_filt(a, s, prev):
        return a * s + (1 - a) * prev

    f1 = f2 = f3 = f4 = None
    prev_f4 = None

    for i in range(len(candles)):
        src = candles[i]["close"]
        if i == 0:
            f1 = f2 = f3 = f4 = prev_f4 = src
            continue

        prev_f4 = f4
        f1 = f_filt(alpha, src, f1)
        f2 = f_filt(alpha, f1, f2)
        f3 = f_filt(alpha, f2, f3)
        f4 = f_filt(alpha, f3, f4)

    if f4 is None or prev_f4 is None:
        return None

    if f4 > prev_f4:
        return "Green"
    elif f4 < prev_f4:
        return "Red"
    else:
        return "Unknown"


def compute_gcdw_history(candles: List[Dict], length: int = 144, poles: int = 4) -> List[Dict]:
    """Compute GCDW color and value for each candle in the series."""
    results = []
    
    if not candles:
        return results

    beta = (1 - math.cos(4 * math.asin(1.0) / length)) / (math.pow(1.414, 2 / poles) - 1)
    alpha = -beta + math.sqrt(beta * beta + 2 * beta)

    def f_filt(a, s, prev):
        return a * s + (1 - a) * prev

    f1 = f2 = f3 = f4 = None
    prev_f4 = None

    for i in range(len(candles)):
        src = candles[i]["close"]
        if i == 0:
            f1 = f2 = f3 = f4 = prev_f4 = src
            results.append({"gcdw": f4, "color": "Unknown"})
            continue

        prev_f4 = f4
        f1 = f_filt(alpha, src, f1)
        f2 = f_filt(alpha, f1, f2)
        f3 = f_filt(alpha, f2, f3)
        f4 = f_filt(alpha, f3, f4)

        if f4 > prev_f4:
            color = "Green"
        elif f4 < prev_f4:
            color = "Red"
        else:
            color = "Unknown"
            
        results.append({"gcdw": f4, "color": color})

    return results


# ─────────────────────────────────────────────────────
#  Parabolic SAR (Stop and Reverse)
# ─────────────────────────────────────────────────────

def compute_parabolic_sar(
    candles: List[Dict],
    initial_af: float = 0.02,
    max_af: float = 0.2,
    af_increment: float = 0.02,
) -> List[Dict]:
    """Compute Parabolic SAR values matching TradingView's ta.sar().

    Returns list of dicts with 'sar', 'is_bearish' (bearish = dots above price).
    
    Key difference from previous implementation:
    On reversal, the new SAR is set to the extreme point (EP) of the 
    *previous trend period*, NOT the all-time max/min across all history.
    This matches Pine Script's ta.sar(0.02, 0.02, 0.2) behavior exactly.
    """
    if len(candles) < 2:
        return []

    results = []
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]
    closes = [c["close"] for c in candles]

    # Initialize: start with bullish assumption
    is_bullish = closes[1] > closes[0]
    af = initial_af
    # EP tracks the extreme point of the CURRENT trend only
    ep = highs[0] if is_bullish else lows[0]
    sar = lows[0] if is_bullish else highs[0]

    results.append({"sar": sar, "is_bearish": not is_bullish})

    for i in range(1, len(candles)):
        prev_sar = sar
        prev_ep = ep
        prev_af = af

        if is_bullish:
            sar = prev_sar + prev_af * (prev_ep - prev_sar)
            # SAR cannot be above the prior two lows
            sar = min(sar, lows[i - 1])
            if i >= 2:
                sar = min(sar, lows[i - 2])
        else:
            sar = prev_sar + prev_af * (prev_ep - prev_sar)
            # SAR cannot be below the prior two highs
            sar = max(sar, highs[i - 1])
            if i >= 2:
                sar = max(sar, highs[i - 2])

        # Check reversal
        reverse = False
        if is_bullish:
            if lows[i] < sar:
                # Bullish -> Bearish reversal
                is_bullish = False
                reverse = True
                # New SAR = EP of the previous (bullish) trend, NOT all-time max
                sar = prev_ep
                ep = lows[i]
                af = initial_af
        else:
            if highs[i] > sar:
                # Bearish -> Bullish reversal
                is_bullish = True
                reverse = True
                # New SAR = EP of the previous (bearish) trend, NOT all-time min
                sar = prev_ep
                ep = highs[i]
                af = initial_af

        if not reverse:
            if is_bullish:
                if highs[i] > ep:
                    ep = highs[i]
                    af = min(af + af_increment, max_af)
            else:
                if lows[i] < ep:
                    ep = lows[i]
                    af = min(af + af_increment, max_af)

        results.append({"sar": sar, "is_bearish": not is_bullish})

    return results


# ─────────────────────────────────────────────────────
#  Ichimoku Cloud (Kumo)
# ─────────────────────────────────────────────────────

def compute_ichimoku(
    candles: List[Dict],
    tenkan_period: int = 9,
    kijun_period: int = 26,
    senkou_b_period: int = 52,
    displacement: int = 26,
) -> List[Dict]:
    """Compute Ichimoku Cloud (Senkou Span A & B).

    Returns list of dicts with 'senkou_a', 'senkou_b', 'cloud_top', 'cloud_bottom'.
    """
    results = []
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]

    for i in range(len(candles)):
        entry = {"senkou_a": None, "senkou_b": None, "cloud_top": None, "cloud_bottom": None}

        # Tenkan-sen (Conversion Line)
        if i >= tenkan_period - 1:
            tenkan = (max(highs[i - tenkan_period + 1: i + 1]) + min(lows[i - tenkan_period + 1: i + 1])) / 2
        else:
            tenkan = None

        # Kijun-sen (Base Line)
        if i >= kijun_period - 1:
            kijun = (max(highs[i - kijun_period + 1: i + 1]) + min(lows[i - kijun_period + 1: i + 1])) / 2
        else:
            kijun = None

        # Senkou Span A (Leading Span A) — plotted `displacement` periods ahead
        if tenkan is not None and kijun is not None:
            entry["senkou_a"] = (tenkan + kijun) / 2

        # Senkou Span B (Leading Span B) — plotted `displacement` periods ahead
        if i >= senkou_b_period - 1:
            entry["senkou_b"] = (max(highs[i - senkou_b_period + 1: i + 1]) + min(lows[i - senkou_b_period + 1: i + 1])) / 2

        # Cloud boundaries
        if entry["senkou_a"] is not None and entry["senkou_b"] is not None:
            entry["cloud_top"] = max(entry["senkou_a"], entry["senkou_b"])
            entry["cloud_bottom"] = min(entry["senkou_a"], entry["senkou_b"])

        results.append(entry)

    return results


# ─────────────────────────────────────────────────────
#  Simple Moving Average
# ─────────────────────────────────────────────────────

def compute_sma(candles: List[Dict], period: int = 25) -> Optional[float]:
    """Compute Simple Moving Average."""
    if len(candles) < period:
        return None
    closes = [c["close"] for c in candles[-period:]]
    return sum(closes) / period


# ─────────────────────────────────────────────────────
#  Combined Analysis
# ─────────────────────────────────────────────────────

def analyze_candle_data(candles: List[Dict]) -> Dict:
    """Run all indicators on candle data and return the latest combined analysis.

    Returns dict with:
    - gcdw_color: 'Red' | 'Green' | None
    - sar_value: float
    - sar_is_bearish: bool
    - sma_25: float
    - ichimoku_cloud_top: float
    - ichimoku_cloud_bottom: float
    - sar_cloud_overlap: bool
    - close_price: float
    - high_price: float
    """
    if len(candles) < 52:
        return {"error": "Not enough data (need at least 52 candles)"}

    gcdw_history = compute_gcdw_history(candles)
    gcdw_color = gcdw_history[-1]["color"] if gcdw_history else None
    latest_gcdw_val = gcdw_history[-1]["gcdw"] if gcdw_history else None
    sar_data = compute_parabolic_sar(candles)
    ichimoku_data = compute_ichimoku(candles)
    sma_25 = compute_sma(candles, 25)

    latest_sar = sar_data[-1] if sar_data else {"sar": 0, "is_bearish": False}
    latest_ichimoku = ichimoku_data[-1] if ichimoku_data else {}
    latest_candle = candles[-1]

    cloud_top = latest_ichimoku.get("cloud_top", 0) or 0
    cloud_bottom = latest_ichimoku.get("cloud_bottom", 0) or 0
    sar_value = latest_sar["sar"]
    is_bearish_sar = latest_sar["is_bearish"]

    # Overlap: Bearish SAR dot is within the Ichimoku Cloud
    sar_cloud_overlap = False
    if is_bearish_sar and cloud_top > 0 and cloud_bottom > 0:
        sar_cloud_overlap = cloud_bottom <= sar_value <= cloud_top

    return {
        "gcdw_color": gcdw_color,
        "gcdw_value": latest_gcdw_val,
        "sar_value": sar_value,
        "sar_is_bearish": is_bearish_sar,
        "sma_25": sma_25 or 0.0,
        "ichimoku_cloud_top": cloud_top,
        "ichimoku_cloud_bottom": cloud_bottom,
        "sar_cloud_overlap": sar_cloud_overlap,
        "open_price": latest_candle["open"],
        "high_price": latest_candle["high"],
        "low_price": latest_candle["low"],
        "close_price": latest_candle["close"],
    }
