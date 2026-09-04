"""Quality analysis engine — runs AFTER a signal is triggered.
Completely independent of signal generation logic."""

import logging
from typing import Dict, List, Optional
from engine.binance_client import binance_client

logger = logging.getLogger("alarttrade.engine.quality")


def format_large_number(num: float) -> str:
    """Format large numbers with commas or K/M/B suffixes."""
    if num >= 1_000_000_000:
        return f"{num / 1_000_000_000:.2f}B"
    elif num >= 1_000_000:
        return f"{num / 1_000_000:.2f}M"
    elif num >= 1_000:
        return f"{num / 1_000:.2f}K"
    else:
        return f"{num:,.2f}"

async def run_quality_analysis(symbol: str, exchange: str = "Binance Spot") -> Dict:
    """Execute all quality checks for a given coin.

    Returns:
        dict with overall_score, checks list, and metadata.
    """
    checks = []

    # ─── 1. Volume Analysis ───
    volume_check = await _check_volume(symbol, exchange)
    checks.append(volume_check)

    # ─── 2. Liquidity Depth ───
    liquidity_check = await _check_liquidity(symbol, exchange)
    checks.append(liquidity_check)

    # ─── 3. Funding Rate ───
    funding_check = await _check_funding_rate(symbol)
    checks.append(funding_check)

    # ─── 4. Open Interest ───
    oi_check = await _check_open_interest(symbol)
    checks.append(oi_check)

    # ─── 5. Price Momentum ───
    momentum_check = await _check_price_momentum(symbol, exchange)
    checks.append(momentum_check)

    # ─── 6. Volatility ───
    volatility_check = await _check_volatility(symbol, exchange)
    checks.append(volatility_check)

    # ─── 7. Whale Accumulation ───
    whale_check = await _check_whale_accumulation(symbol, exchange)
    checks.append(whale_check)

    # ─── 8. Holder Distribution ───
    distribution_check = await _check_holder_distribution(symbol, exchange)
    checks.append(distribution_check)

    # Calculate overall score
    passed = sum(1 for c in checks if c["passed"])
    total = len(checks)
    overall_score = round((passed / total) * 100, 1) if total > 0 else 0

    return {
        "coin_symbol": symbol,
        "overall_score": overall_score,
        "passed_checks": passed,
        "failed_checks": total - passed,
        "checks": checks,
    }


async def _check_volume(symbol: str, exchange: str = "Binance Spot") -> Dict:
    """Check if 24h volume is above average (uses quote volume)."""
    try:
        ticker = await binance_client.get_ticker_24h(symbol, exchange=exchange)
        if ticker:
            vol = ticker["quote_volume_24h"]
            # Consider high volume if > $10M in 24h
            passed = vol > 10_000_000
            detail = f"${format_large_number(vol)} USDT (24h)"
            return {
                "name": "Trading Volume",
                "description": "24h trading volume vs $10M threshold",
                "passed": passed,
                "detail": detail,
                "value": round(vol, 2),
                "max_value": 100_000_000,
                "unit": "USDT",
            }
    except Exception as e:
        logger.error(f"Volume check failed for {symbol}: {e}")

    return {
        "name": "Trading Volume",
        "description": "24h trading volume vs $10M threshold",
        "passed": False,
        "detail": "Unable to fetch volume data",
        "value": 0,
        "max_value": 100_000_000,
        "unit": "USDT",
    }


async def _check_liquidity(symbol: str, exchange: str = "Binance Spot") -> Dict:
    """Check order book liquidity depth within 2% of mid price."""
    try:
        book = await binance_client.get_order_book(symbol, limit=100, exchange=exchange)
        if book and book["bids"] and book["asks"]:
            mid_price = (book["bids"][0][0] + book["asks"][0][0]) / 2
            threshold = mid_price * 0.02  # 2%

            bid_liquidity = sum(
                p * q for p, q in book["bids"] if p >= mid_price - threshold
            )
            ask_liquidity = sum(
                p * q for p, q in book["asks"] if p <= mid_price + threshold
            )
            total_liq = bid_liquidity + ask_liquidity

            passed = total_liq > 500_000  # > $500k within 2%
            detail = f"${format_large_number(total_liq)} within 2% of mid"
            return {
                "name": "Liquidity Depth",
                "description": "Order book depth within 2% of mid price",
                "passed": passed,
                "detail": detail,
                "value": round(total_liq, 2),
                "max_value": 5_000_000,
                "unit": "USDT",
            }
    except Exception as e:
        logger.error(f"Liquidity check failed for {symbol}: {e}")

    return {
        "name": "Liquidity Depth",
        "description": "Order book depth within 2% of mid price",
        "passed": False,
        "detail": "Unable to fetch order book",
        "value": 0,
        "max_value": 5_000_000,
        "unit": "USDT",
    }


async def _check_funding_rate(symbol: str) -> Dict:
    """Check funding rate — neutral or slightly positive is good."""
    try:
        rate = await binance_client.get_funding_rate(symbol)
        if rate is not None:
            pct = rate * 100
            # Good if funding is between -0.01% and +0.03%
            passed = -0.01 <= pct <= 0.03
            direction = "bullish" if pct > 0 else "bearish" if pct < 0 else "neutral"
            detail = f"{pct:+.4f}% ({direction})"
            return {
                "name": "Funding Rate",
                "description": "Perpetual futures funding rate (-0.01% to +0.03% is healthy)",
                "passed": passed,
                "detail": detail,
                "value": round(pct, 4),
                "max_value": 0.1,
                "unit": "%",
            }
    except Exception as e:
        logger.warning(f"Funding rate check failed for {symbol}: {e}")

    return {
        "name": "Funding Rate",
        "description": "Perpetual futures funding rate",
        "passed": True,
        "detail": "Not available (spot only)",
        "value": 0,
        "max_value": 0.1,
        "unit": "%",
    }


async def _check_open_interest(symbol: str) -> Dict:
    """Check open interest trend."""
    try:
        oi = await binance_client.get_open_interest(symbol)
        if oi:
            oi_value = oi["open_interest"]
            passed = oi_value > 0  # Basic check — OI exists
            detail = f"{format_large_number(oi_value)} contracts"
            return {
                "name": "Open Interest",
                "description": "Derivatives open interest (higher = more conviction)",
                "passed": passed,
                "detail": detail,
                "value": round(oi_value, 2),
                "max_value": oi_value * 2 if oi_value > 0 else 1,
                "unit": "contracts",
            }
    except Exception as e:
        logger.warning(f"OI check failed for {symbol}: {e}")

    return {
        "name": "Open Interest",
        "description": "Derivatives open interest",
        "passed": True,
        "detail": "Not available (spot only)",
        "value": 0,
        "max_value": 1,
        "unit": "contracts",
    }


async def _check_price_momentum(symbol: str, exchange: str = "Binance Spot") -> Dict:
    """Check if price momentum is favorable (positive 24h change)."""
    try:
        ticker = await binance_client.get_ticker_24h(symbol, exchange=exchange)
        if ticker:
            change = ticker["price_change_pct"]
            # Not too extreme in either direction
            passed = -10 < change < 30
            detail = f"{change:+.2f}% (24h)"
            return {
                "name": "Price Momentum",
                "description": "24h price change (-10% to +30% is acceptable)",
                "passed": passed,
                "detail": detail,
                "value": round(change, 2),
                "max_value": 30,
                "unit": "%",
            }
    except Exception as e:
        logger.error(f"Momentum check failed for {symbol}: {e}")

    return {
        "name": "Price Momentum",
        "description": "24h price change within acceptable range",
        "passed": False,
        "detail": "Unable to fetch price data",
        "value": 0,
        "max_value": 30,
        "unit": "%",
    }


async def _check_volatility(symbol: str, exchange: str = "Binance Spot") -> Dict:
    """Check if volatility is within acceptable range using 24h high-low spread."""
    try:
        ticker = await binance_client.get_ticker_24h(symbol, exchange=exchange)
        if ticker:
            high = ticker["high_24h"]
            low = ticker["low_24h"]
            if low > 0:
                volatility_pct = ((high - low) / low) * 100
                passed = volatility_pct < 15  # Less than 15% spread
                detail = f"{volatility_pct:.2f}% (24h range)"
                return {
                    "name": "Volatility",
                    "description": "24h price range (< 15% is healthy)",
                    "passed": passed,
                    "detail": detail,
                    "value": round(volatility_pct, 2),
                    "max_value": 25,
                    "unit": "%",
                }
    except Exception as e:
        logger.error(f"Volatility check failed for {symbol}: {e}")

    return {
        "name": "Volatility",
        "description": "24h price range volatility",
        "passed": False,
        "detail": "Unable to calculate",
        "value": 0,
        "max_value": 25,
        "unit": "%",
    }


async def _check_whale_accumulation(symbol: str, exchange: str = "Binance Spot") -> Dict:
    """Check for whale accumulation by analyzing recent trade aggressor side and size."""
    try:
        # Get 24h ticker for volume (needed to set threshold)
        ticker = await binance_client.get_ticker_24h(symbol, exchange=exchange)
        if not ticker:
            raise Exception("Failed to get 24h ticker")

        # Get recent trades (limit 500)
        trades = await binance_client.get_recent_trades(symbol, limit=500, exchange=exchange)
        if not trades:
            # Fallback to old volume-based method if we can't get trades
            logger.warning(f"Falling back to volume-based whale accumulation for {symbol}")
            volume = ticker["quote_volume_24h"]
            if volume > 50_000_000:
                passed = True
                detail = f"High volume (${volume:,.0f}) suggests potential institutional interest"
            elif volume > 10_000_000:
                passed = True
                detail = f"Moderate volume (${volume:,.0f})"
            else:
                passed = False
                detail = f"Low volume (${volume:,.0f}) - limited institutional interest"
            return {
                "name": "Whale Activity",
                "description": "Large transaction analysis (proxy via volume)",
                "passed": passed,
                "detail": detail,
            }

        # Calculate threshold for large trade: 0.5% of 24h volume in base asset
        # Note: ticker["volume_24h"] is base asset volume, ticker["quote_volume_24h"] is quote asset volume
        base_volume_24h = ticker["volume_24h"]  # This is in base asset (e.g., BTC for BTCUSDT)
        large_trade_threshold = base_volume_24h * 0.005  # 0.5% of 24h base volume

        aggressive_buy_count = 0
        aggressive_sell_count = 0
        large_trade_count = 0

        for trade in trades:
            # Quantity is in base asset
            quantity = float(trade['qty'])
            if quantity > large_trade_threshold:
                large_trade_count += 1
                # isBuyerMaker: True means buyer is maker (so seller is taker -> aggressive sell)
                # isBuyerMaker: False means buyer is taker (so buyer is agresive buy)
                if not trade['isBuyerMaker']:  # Buyer is taker -> aggressive buy
                    aggressive_buy_count += 1
                else:  # Buyer is maker -> aggressive sell (seller is taker)
                    aggressive_sell_count += 1

        # Require at least 5 large trades to avoid noise
        if large_trade_count < 5:
            # Not enough large trades, fall back to volume-based method
            logger.warning(f"Not enough large trades for {symbol}, falling back to volume-based")
            volume = ticker["quote_volume_24h"]
            if volume > 50_000_000:
                passed = True
                detail = f"High volume (${volume:,.0f}) suggests potential institutional interest"
            elif volume > 10_000_000:
                passed = True
                detail = f"Moderate volume (${volume:,.0f})"
            else:
                passed = False
                detail = f"Low volume (${volume:,.0f}) - limited institutional interest"
            return {
                "name": "Whale Activity",
                "description": "Large transaction analysis (proxy via volume)",
                "passed": passed,
                "detail": detail,
            }

        buy_ratio = 0.0
        # Determine if accumulation: aggressive buys significantly outweigh aggressive sells
        # Ratio of buys to total large trades > 0.7
        if large_trade_count > 0:
            buy_ratio = aggressive_buy_count / large_trade_count
            passed = buy_ratio > 0.7
            detail = f"Aggressive buy ratio: {buy_ratio:.2f} ({aggressive_buy_count} buys vs {aggressive_sell_count} sells)"
        else:
            passed = False
            detail = "No large trades found"

        return {
            "name": "Whale Activity",
            "description": "Aggressive large trade analysis (buys vs sells)",
            "passed": passed,
            "detail": detail,
            "value": round(buy_ratio * 100, 1) if large_trade_count > 0 else 0,
            "max_value": 100,
            "unit": "% Buys",
        }
    except Exception as e:
        logger.error(f"Whale accumulation check failed for {symbol}: {e}")
        # Fallback to old volume-based method
        try:
            ticker = await binance_client.get_ticker_24h(symbol, exchange=exchange)
            if ticker:
                volume = ticker["quote_volume_24h"]
                if volume > 50_000_000:
                    passed = True
                    detail = f"High volume (${format_large_number(volume)}) suggests potential institutional interest"
                elif volume > 10_000_000:
                    passed = True
                    detail = f"Moderate volume (${format_large_number(volume)})"
                else:
                    passed = False
                    detail = f"Low volume (${format_large_number(volume)}) - limited institutional interest"
                return {
                    "name": "Whale Activity",
                    "description": "Large transaction analysis (proxy via volume)",
                    "passed": passed,
                    "detail": detail,
                    "value": round(volume, 2),
                    "max_value": 100_000_000,
                    "unit": "USDT",
                }
        except Exception as e2:
            logger.error(f"Fallback also failed for {symbol}: {e2}")

        return {
            "name": "Whale Activity",
            "description": "Large transaction analysis (proxy via volume)",
            "passed": False,
            "detail": "Unable to analyze whale activity",
            "value": 0,
            "max_value": 100_000_000,
            "unit": "USDT",
        }


async def _check_holder_distribution(symbol: str, exchange: str = "Binance Spot") -> Dict:
    """Analyze holder distribution proxy using recent trade size distribution."""
    try:
        # Get recent trades (limit 500)
        trades = await binance_client.get_recent_trades(symbol, limit=500, exchange=exchange)
        if not trades:
            # Fallback to old volume and volatility method if we can't get trades
            logger.warning(f"Falling back to volume/volatility-based holder distribution for {symbol}")
            ticker = await binance_client.get_ticker_24h(symbol, exchange=exchange)
            if ticker:
                volume = ticker["quote_volume_24h"]
                price_change = abs(ticker["price_change_pct"])
                if volume > 5_000_000 and price_change < 50:
                    passed = True
                    detail = f"Healthy trading patterns suggest good distribution"
                elif volume > 1_000_000:
                    passed = True
                    detail = f"Adequate liquidity for distribution analysis"
                else:
                    passed = False
                    detail = f"Low liquidity makes distribution assessment difficult"
                return {
                    "name": "Holder Distribution",
                    "description": "Token distribution health (proxy via trading patterns)",
                    "passed": passed,
                    "detail": detail,
                }
            else:
                # If we can't get ticker either, return failed
                return {
                    "name": "Holder Distribution",
                    "description": "Token distribution health (proxy via trading patterns)",
                    "passed": False,
                    "detail": "Unable to fetch ticker data",
                }

        # We have trades, analyze distribution
        n = len(trades)
        if n < 10:
            # Not enough data, fallback to old method
            logger.warning(f"Not enough trades for {symbol}, falling back to volume/volatility-based")
            ticker = await binance_client.get_ticker_24h(symbol, exchange=exchange)
            if ticker:
                volume = ticker["quote_volume_24h"]
                price_change = abs(ticker["price_change_pct"])
                if volume > 5_000_000 and price_change < 50:
                    passed = True
                    detail = f"Healthy trading patterns suggest good distribution"
                elif volume > 1_000_000:
                    passed = True
                    detail = f"Adequate liquidity for distribution analysis"
                else:
                    passed = False
                    detail = f"Low liquidity makes distribution assessment difficult"
                return {
                    "name": "Holder Distribution",
                    "description": "Token distribution health (proxy via trading patterns)",
                    "passed": passed,
                    "detail": detail,
                }
            else:
                return {
                    "name": "Holder Distribution",
                    "description": "Token distribution health (proxy via trading patterns)",
                    "passed": False,
                    "detail": "Unable to fetch ticker data",
                }

        # Sort trades by quantity (base asset) in descending order
        trades_sorted = sorted(trades, key=lambda x: float(x['qty']), reverse=True)
        # Calculate total volume in base asset from these trades
        total_volume = sum(float(trade['qty']) for trade in trades)
        # Calculate volume of top 5% of trades
        top_count = max(1, int(n * 0.05))  # At least 1 trade
        top_volume = sum(float(trade['qty']) for trade in trades_sorted[:top_count])
        # Concentration ratio
        concentration_ratio = top_volume / total_volume if total_volume > 0 else 0

        # We consider distribution healthy if:
        # - We have a reasonable number of trades (at least 50 trades out of 500, i.e., 10% of recent trades)
        # - The top 5% of trades by size account for less than 50% of the volume
        passed = n >= 50 and concentration_ratio < 0.5
        detail = f"Trade count: {n}, top 5% volume concentration: {concentration_ratio:.2%}"

        return {
            "name": "Holder Distribution",
            "description": "Trade size distribution analysis (proxy via recent trades)",
            "passed": passed,
            "detail": detail,
            "value": round(concentration_ratio * 100, 1),
            "max_value": 100,
            "unit": "% Top 5%",
        }
    except Exception as e:
        logger.error(f"Holder distribution check failed for {symbol}: {e}")
        # Fallback to old volume and volatility method
        try:
            ticker = await binance_client.get_ticker_24h(symbol, exchange=exchange)
            if ticker:
                volume = ticker["quote_volume_24h"]
                price_change = abs(ticker["price_change_pct"])
                if volume > 5_000_000 and price_change < 50:
                    passed = True
                    detail = f"Healthy trading patterns suggest good distribution"
                elif volume > 1_000_000:
                    passed = True
                    detail = f"Adequate liquidity for distribution analysis"
                else:
                    passed = False
                    detail = f"Low liquidity makes distribution assessment difficult"
                return {
                    "name": "Holder Distribution",
                    "description": "Token distribution health (proxy via trading patterns)",
                    "passed": passed,
                    "detail": detail,
                }
        except Exception as e2:
            logger.error(f"Fallback also failed for {symbol}: {e2}")

        return {
            "name": "Holder Distribution",
            "description": "Token distribution health (proxy via trading patterns)",
            "passed": False,
            "detail": "Unable to analyze holder distribution",
        }
