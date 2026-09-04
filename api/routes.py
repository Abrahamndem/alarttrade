"""API routes — Auth, DB-backed Watchlist, and real Binance data integration."""

from fastapi import APIRouter, HTTPException, Depends, status
from pydantic import BaseModel
from typing import List, Dict, Any
from datetime import datetime
import logging
from sqlalchemy.orm import Session
from sqlalchemy.exc import IntegrityError

from database import get_db
import models
from schemas.schemas import (
    UserRegister,
    UserLogin,
    TokenResponse,
    FcmTokenUpdate,
    WatchlistCoinCreate,
    WatchlistCoinResponse,
    QualityReportResponse,
    CoinDetailsResponse,
    CoinSearchResult,
    IndicatorAnalysis,
    QualityCheckModel,
    AlertResponse,
    ScannerStatusResponse,
    NotificationPreferencesUpdate,
    RulesCatalogResponse,
)
import auth
from engine.binance_client import binance_client
from engine.indicators import analyze_candle_data, compute_gcdw_history, compute_parabolic_sar, compute_ichimoku
from engine.quality_engine import run_quality_analysis
from engine.criteria_registry import get_catalog, CRITERIA_REGISTRY, INVALIDATION_REGISTRY

# New imports for OHLC endpoint
import pandas as pd
import ta  # technical analysis library

logger = logging.getLogger("alarttrade.api")
router = APIRouter()


# ─── Scanner & Alerts ───

@router.get("/scanner/status", response_model=ScannerStatusResponse)
async def get_scanner_status():
    """Get the current status of the background scanner engine."""
    from engine.scanner import scanner_engine
    from config import settings
    
    return ScannerStatusResponse(
        is_running=scanner_engine._running,
        tracked_symbols=list(scanner_engine.states.keys()),
        interval_minutes=settings.scan_interval_minutes,
    )


@router.get("/rules/catalog", response_model=RulesCatalogResponse)
async def get_rules_catalog():
    """Return the full catalog of available criteria and invalidation rules."""
    return get_catalog()


@router.get("/alerts", response_model=List[AlertResponse])
async def get_alerts(current_user: models.User = Depends(auth.get_current_user), db: Session = Depends(get_db)):
    """Get the historical alerts/signals for the authenticated user."""
    user_watchlists = db.query(models.Watchlist).filter(models.Watchlist.user_id == current_user.id).all()
    wl_ids = [w.id for w in user_watchlists]
    user_coins = db.query(models.WatchlistCoin).filter(models.WatchlistCoin.watchlist_id.in_(wl_ids)).all()
    user_coin_ids = [c.id for c in user_coins]
    
    if not user_coin_ids:
        return []
        
    # Get all signals for those coins, ordered by triggered_at desc
    signals = db.query(models.Signal).filter(
        models.Signal.watchlist_coin_id.in_(user_coin_ids)
    ).order_by(models.Signal.triggered_at.desc()).all()
    
    results = []
    for sig in signals:
        # get quality score
        qr = db.query(models.QualityReport).filter(models.QualityReport.signal_id == sig.id).first()
        results.append(
            AlertResponse(
                id=sig.id,
                symbol=sig.symbol,
                status=sig.status,
                triggered_at=sig.triggered_at,
                quality_score=qr.overall_score if qr else None
            )
        )
        
    return results

# ─── Auth Routes ───

@router.post("/auth/register", response_model=TokenResponse)
async def register(user_data: UserRegister, db: Session = Depends(get_db)):
    """Register a new user."""
    try:
        new_user = models.User(
            name=user_data.name,
            email=user_data.email,
            password_hash=auth.hash_password(user_data.password)
        )
        db.add(new_user)
        db.commit()
        db.refresh(new_user)
        
        default_wl = models.Watchlist(name="My Watchlist", user_id=new_user.id)
        db.add(default_wl)
        db.commit()

        token = auth.create_access_token(new_user.id, new_user.email)
        return TokenResponse(access_token=token, user_id=new_user.id, name=new_user.name, email=new_user.email)
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=400, detail="Email already registered")


@router.post("/auth/login", response_model=TokenResponse)
async def login(user_data: UserLogin, db: Session = Depends(get_db)):
    """Login and get JWT token."""
    user = db.query(models.User).filter(models.User.email == user_data.email).first()
    if not user or not auth.verify_password(user_data.password, user.password_hash):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Incorrect email or password")

    token = auth.create_access_token(user.id, user.email)
    return TokenResponse(access_token=token, user_id=user.id, name=user.name, email=user.email)


@router.post("/auth/fcm-token")
async def update_fcm_token(token_data: FcmTokenUpdate, current_user: models.User = Depends(auth.get_current_user), db: Session = Depends(get_db)):
    """Update Firebase Cloud Messaging token for push notifications."""
    current_user.fcm_token = token_data.fcm_token
    db.commit()
    return {"detail": "FCM token updated successfully"}


@router.get("/users/me/notifications")
async def get_notification_prefs(current_user: models.User = Depends(auth.get_current_user)):
    """Get current user's notification preferences."""
    return {
        "push_enabled": current_user.push_enabled,
        "signals_enabled": current_user.signals_enabled,
        "price_alerts_enabled": current_user.price_alerts_enabled,
    }


@router.put("/users/me/notifications")
async def update_notification_prefs(
    prefs: NotificationPreferencesUpdate, 
    current_user: models.User = Depends(auth.get_current_user), 
    db: Session = Depends(get_db)
):
    """Update user's notification preferences."""
    if prefs.push_enabled is not None:
        current_user.push_enabled = prefs.push_enabled
    if prefs.signals_enabled is not None:
        current_user.signals_enabled = prefs.signals_enabled
    if prefs.price_alerts_enabled is not None:
        current_user.price_alerts_enabled = prefs.price_alerts_enabled
        
    db.commit()
    return {
        "push_enabled": current_user.push_enabled,
        "signals_enabled": current_user.signals_enabled,
        "price_alerts_enabled": current_user.price_alerts_enabled,
    }

# ─── Watchlist Routes (DB Backed) ───

@router.post("/watchlist/coins", response_model=WatchlistCoinResponse)
async def add_coin(coin: WatchlistCoinCreate, current_user: models.User = Depends(auth.get_current_user), db: Session = Depends(get_db)):
    """Add a coin to the user's watchlist."""
    symbol = coin.symbol.upper()

    wl = db.query(models.Watchlist).filter(models.Watchlist.user_id == current_user.id).first()
    if not wl:
        wl = models.Watchlist(name="My Watchlist", user_id=current_user.id)
        db.add(wl)
        db.commit()
        db.refresh(wl)

    existing = db.query(models.WatchlistCoin).filter(
        models.WatchlistCoin.watchlist_id == wl.id,
        models.WatchlistCoin.symbol == symbol
    ).first()

    if existing:
        raise HTTPException(status_code=400, detail="Coin already in watchlist")

    # Verify symbol exists
    ticker = await binance_client.get_ticker_24h(symbol, exchange=coin.exchange)
    if not ticker:
        raise HTTPException(status_code=404, detail=f"Symbol {symbol} not found on Binance")

    initial_state = "IDLE"
    candles = await binance_client.get_klines(symbol, interval="4h", limit=200, exchange=coin.exchange)
    if candles and len(candles) >= 52:
        analysis = analyze_candle_data(candles)
        if analysis and "error" not in analysis:
            # Use the criteria's own get_initial_state() for the correct starting state
            if coin.criteria_ids:
                primary_criteria = CRITERIA_REGISTRY.get(coin.criteria_ids[0])
                if primary_criteria:
                    initial_state = primary_criteria.get_initial_state(analysis)
                    logger.info(f"Add coin {symbol}: criteria '{coin.criteria_ids[0]}' -> initial state '{initial_state}'")

    new_coin = models.WatchlistCoin(
        watchlist_id=wl.id,
        symbol=symbol,
        exchange=coin.exchange,
        state=initial_state,
        criteria_ids=coin.criteria_ids,
        invalidation_ids=coin.invalidation_ids,
    )
    db.add(new_coin)
    db.commit()
    db.refresh(new_coin)

    # Immediately notify the scanner engine to pick it up instead of waiting 30 seconds
    try:
        from engine.scanner import scanner_engine, _on_task_done
        import asyncio
        if scanner_engine._running:
            scanner_engine.add_symbol(
                symbol, 
                initial_state, 
                0.0, 
                criteria_ids=coin.criteria_ids, 
                invalidation_ids=coin.invalidation_ids, 
                exchange=coin.exchange
            )
            # Run the initialization and subscription in the background
            async def _init_and_sub():
                await scanner_engine._initialize_candle_history(symbol)
                await scanner_engine._subscribe_to_symbol_klines(symbol)
            
            task = asyncio.create_task(_init_and_sub())
            scanner_engine._background_tasks.add(task)
            task.add_done_callback(lambda t: _on_task_done(t, scanner_engine._background_tasks))
    except Exception as e:
        logger.error(f"Failed to instantly notify scanner for {symbol}: {e}")

    # Hydrate with live price for response
    response_dict = {
        "symbol": new_coin.symbol,
        "exchange": new_coin.exchange,
        "state": new_coin.state,
        "signal_time": new_coin.signal_time,
        "quality_score": new_coin.quality_score,
        "criteria_ids": new_coin.criteria_ids,
        "invalidation_ids": new_coin.invalidation_ids,
        "price": ticker["price"],
        "price_change_pct": ticker["price_change_pct"],
        "volume_24h": ticker["volume_24h"],
        "high_24h": ticker["high_24h"],
        "low_24h": ticker["low_24h"]
    }
    return response_dict


@router.delete("/watchlist/coins/{symbol}")
async def remove_coin(symbol: str, current_user: models.User = Depends(auth.get_current_user), db: Session = Depends(get_db)):
    """Remove a coin from the user's watchlist."""
    symbol = symbol.upper()
    wl = db.query(models.Watchlist).filter(models.Watchlist.user_id == current_user.id).first()
    if not wl:
        raise HTTPException(status_code=404, detail="Watchlist not found")
        
    coin = db.query(models.WatchlistCoin).filter(
        models.WatchlistCoin.watchlist_id == wl.id,
        models.WatchlistCoin.symbol == symbol
    ).first()

    if not coin:
        raise HTTPException(status_code=404, detail="Coin not found in watchlist")

    db.delete(coin)
    db.commit()
    return {"detail": "Coin removed"}


@router.delete("/watchlist/coins")
async def clear_watchlist(current_user: models.User = Depends(auth.get_current_user), db: Session = Depends(get_db)):
    """Remove all coins from the user's watchlist."""
    wl = db.query(models.Watchlist).filter(models.Watchlist.user_id == current_user.id).first()
    if not wl:
        return {"detail": "Watchlist already empty"}
        
    db.query(models.WatchlistCoin).filter(models.WatchlistCoin.watchlist_id == wl.id).delete()
    db.commit()
    return {"detail": "All coins removed"}


@router.get("/watchlist", response_model=List[WatchlistCoinResponse])
async def get_watchlist(current_user: models.User = Depends(auth.get_current_user), db: Session = Depends(get_db)):
    """Get all coins in the user's watchlist with live price data."""
    wl = db.query(models.Watchlist).filter(models.Watchlist.user_id == current_user.id).first()
    coins = wl.coins if wl else []

    results = []
    for coin in coins:
        ticker = await binance_client.get_ticker_24h(coin.symbol, exchange=coin.exchange)
        results.append({
            "symbol": coin.symbol,
            "exchange": coin.exchange,
            "state": coin.state,
            "signal_time": coin.signal_time,
            "quality_score": coin.quality_score,
            "criteria_ids": coin.criteria_ids or ["gcdw_middle_line_break"],
            "invalidation_ids": coin.invalidation_ids or ["price_break_high", "new_gcdw_cycle"],
            "price": ticker["price"] if ticker else None,
            "price_change_pct": ticker["price_change_pct"] if ticker else None,
            "volume_24h": ticker["volume_24h"] if ticker else None,
            "quote_volume_24h": ticker["quote_volume_24h"] if ticker else None,
            "high_24h": ticker["high_24h"] if ticker else None,
            "low_24h": ticker["low_24h"] if ticker else None,
            "trades_24h": ticker["trades_24h"] if ticker else None,
        })
    return results


@router.get("/coins/{symbol}/details", response_model=CoinDetailsResponse)
async def get_coin_details(symbol: str, current_user: models.User = Depends(auth.get_current_user), db: Session = Depends(get_db)):
    """Get full coin details including signal state and quality report."""
    symbol = symbol.upper()

    wl = db.query(models.Watchlist).filter(models.Watchlist.user_id == current_user.id).first()
    coin = None
    if wl:
        coin = db.query(models.WatchlistCoin).filter(
            models.WatchlistCoin.watchlist_id == wl.id,
            models.WatchlistCoin.symbol == symbol
        ).first()

    ticker = await binance_client.get_ticker_24h(symbol, exchange=coin.exchange if coin else "Binance Spot")
    if not ticker:
        raise HTTPException(status_code=404, detail=f"Symbol {symbol} not found")

    state = coin.state if coin else "IDLE"
    signal_time = coin.signal_time if coin else None
    quality_score = coin.quality_score if coin else None
    quality_report = None

    if state == "SIGNAL_ACTIVE":
        coin_exchange = coin.exchange if coin else "Binance Spot"
        qa = await run_quality_analysis(symbol, exchange=coin_exchange)
        quality_score = qa["overall_score"]
        quality_report = QualityReportResponse(
            coin_symbol=symbol,
            overall_score=qa["overall_score"],
            passed_checks=qa["passed_checks"],
            failed_checks=qa["failed_checks"],
            evaluated_at=datetime.utcnow(),
            checks=[QualityCheckModel(**c) for c in qa["checks"]],
        )

    return CoinDetailsResponse(
        symbol=symbol,
        exchange=coin.exchange if coin else "Binance Spot",
        state=state,
        signal_time=signal_time,
        quality_score=quality_score,
        price=ticker["price"],
        price_change_pct=ticker["price_change_pct"],
        volume_24h=ticker["volume_24h"],
        quote_volume_24h=ticker["quote_volume_24h"],
        high_24h=ticker["high_24h"],
        low_24h=ticker["low_24h"],
        trades_24h=ticker["trades_24h"],
        quality_report=quality_report,
    )


@router.get("/coins/{symbol}/market-data")
async def get_coin_market_data(symbol: str, exchange: str = "Binance Spot", db: Session = Depends(get_db)):
    """Get market cap, FDV, liquidity, volume, and trade count for a coin.
    
    Aggregates data from CoinGecko (market cap, FDV) and Binance (liquidity, volume, trades).
    """
    symbol = symbol.upper()
    
    # Resolve exchange from DB if needed
    if exchange == "Binance Spot":
        coin = db.query(models.WatchlistCoin).filter(models.WatchlistCoin.symbol == symbol).first()
        if coin:
            exchange = coin.exchange

    data = await binance_client.get_coin_market_data(symbol, exchange=exchange)
    if not data:
        raise HTTPException(status_code=404, detail=f"No market data for {symbol}")
    
    return data


# ─── Charts & Search ───

@router.get("/coins/{symbol}/candles")
async def get_coin_candles(symbol: str, exchange: str = "Binance Spot", db: Session = Depends(get_db)):
    """Get historical candles with indicator overlays for chart rendering."""
    symbol = symbol.upper()
    
    if exchange == "Binance Spot":
        coin = db.query(models.WatchlistCoin).filter(models.WatchlistCoin.symbol == symbol).first()
        if coin:
            exchange = coin.exchange
            
    candles = await binance_client.get_klines(symbol, interval="4h", limit=200, exchange=exchange)
    if not candles or len(candles) < 52:
        raise HTTPException(status_code=400, detail="Not enough data")

    gcdw = compute_gcdw_history(candles)
    sar = compute_parabolic_sar(candles)
    ichimoku = compute_ichimoku(candles)

    return {
        "candles": candles,
        "gcdw": gcdw,
        "sar": sar,
        "ichimoku": ichimoku
    }


@router.get("/coins/{symbol}/quality")
async def get_coin_quality(symbol: str, exchange: str = "Binance Spot", current_user: models.User = Depends(auth.get_current_user), db: Session = Depends(get_db)):
    """Get quality analysis report for a specific coin — always computed live from Binance data."""
    symbol = symbol.upper()
    
    # Try to get the coin's exchange from DB
    wl = db.query(models.Watchlist).filter(models.Watchlist.user_id == current_user.id).first()
    if wl:
        coin = db.query(models.WatchlistCoin).filter(
            models.WatchlistCoin.watchlist_id == wl.id,
            models.WatchlistCoin.symbol == symbol
        ).first()
        if coin:
            exchange = coin.exchange
    
    try:
        quality_data = await run_quality_analysis(symbol, exchange=exchange)
        # Add fields the mobile client expects
        quality_data["coin_symbol"] = symbol
        quality_data["evaluated_at"] = datetime.utcnow().isoformat()
        return quality_data
    except Exception as e:
        logger.error(f"Quality analysis failed for {symbol}: {e}")
        raise HTTPException(status_code=500, detail="Failed to perform quality analysis")


# NEW: OHLC endpoint with many indicators
class OhlcResponse(BaseModel):
    time: int
    open: float
    high: float
    low: float
    close: float
    # Indicators – all optional so the mobile can ignore what it doesn’t need
    ema_t: float | None = None
    ema_s: float | None = None
    ema_m: float | None = None
    ema_l: float | None = None
    sma_20: float | None = None
    bb_bbm: float | None = None
    bb_bbh: float | None = None
    bb_bbl: float | None = None
    psar: float | None = None
    psar_up: float | None = None
    psar_down: float | None = None
    ichi_conversion_line: float | None = None
    ichi_base_line: float | None = None
    ichi_leading_span_a: float | None = None
    ichi_leading_span_b: float | None = None
    ichi_lagging_span: float | None = None
    gcdw: float | None = None
    sma_25: float | None = None


@router.get("/ohlc/{symbol}", response_model=List[OhlcResponse])
async def get_ohlc(symbol: str, interval: str = "4h", limit: int = 200, exchange: str = "Binance Spot", db: Session = Depends(get_db)):
    """
    Returns OHLC data plus a suite of pre‑calculated indicators.
    The mobile app can request only the fields it needs.
    """
    symbol = symbol.upper()
    
    # Robust fallback: If client doesn't pass exchange or defaults to Spot, check DB
    if exchange == "Binance Spot":
        coin = db.query(models.WatchlistCoin).filter(models.WatchlistCoin.symbol == symbol).first()
        if coin:
            exchange = coin.exchange

    klines = await binance_client.get_klines(symbol, interval=interval, limit=limit, exchange=exchange)
    if not klines:
        raise HTTPException(status_code=404, detail="No data")

    df = pd.DataFrame(klines)
    # Binance returns: [open_time, open, high, low, close, volume, close_time, quote_volume, trades, ...]
    # We'll rename columns for clarity
    df.rename(columns={
        "open": "open",
        "high": "high",
        "low": "low",
        "close": "close",
        "open_time": "open_time"
    }, inplace=True)

    # ----- Compute a bunch of common indicators (feel free to trim) -----
    # EMA family
    df["ema_t"]   = ta.trend.ema_indicator(df["close"], window=9)   # T‑Line (example 9)
    df["ema_s"]   = ta.trend.ema_indicator(df["close"], window=12)  # short
    df["ema_m"]   = ta.trend.ema_indicator(df["close"], window=26)  # medium
    df["ema_l"]   = ta.trend.ema_indicator(df["close"], window=50)  # long

    # SMA (optional)
    df["sma_20"]  = ta.trend.sma_indicator(df["close"], window=20)

    # Bollinger Bands (20, 2)
    bb_indicator = ta.volatility.BollingerBands(close=df["close"], window=20, window_dev=2)
    df["bb_bbm"]  = bb_indicator.bollinger_mavg()
    df["bb_bbh"]  = bb_indicator.bollinger_hband()
    df["bb_bbl"]  = bb_indicator.bollinger_lband()

    # Parabolic SAR (bearish = dots above price)
    psar = ta.trend.PSARIndicator(high=df["high"], low=df["low"], close=df["close"],
                                 step=0.02, max_step=0.2)
    df["psar"]    = psar.psar()
    df["psar_up"] = psar.psar_up()   # bullish (dots below)
    df["psar_down"]= psar.psar_down()# bearish (dots above)

    # 25 SMA (Criteria 2)
    df["sma_25"]  = ta.trend.sma_indicator(df["close"], window=25)

    # GCDW Gaussian Channel (Criteria 2)
    from engine.indicators import compute_gcdw_history
    gcdw_data = compute_gcdw_history(klines)
    # gcdw_data is a list of dicts: {"time": ..., "gcdw": ...}
    # map it back to df
    df["gcdw"] = [d["gcdw"] for d in gcdw_data]

    # Ichimoku Cloud (default 9,26,52,26)
    ichimoku = ta.trend.IchimokuIndicator(high=df["high"], low=df["low"], window1=9, window2=26, window3=52, visual=False)
    df["ichi_conversion_line"]   = ichimoku.ichimoku_conversion_line()
    df["ichi_base_line"]         = ichimoku.ichimoku_base_line()
    df["ichi_leading_span_a"]    = ichimoku.ichimoku_a()
    df["ichi_leading_span_b"]    = ichimoku.ichimoku_b()
    df["ichi_lagging_span"]      = ichimoku.ichimoku_a().shift(-26)  # simplified

    # Build response objects
    out = []
    for i in range(len(df)):
        row = df.iloc[i]
        out.append(OhlcResponse(
            time=int(row["open_time"].timestamp()*1000),   # ms since epoch
            open=float(row["open"]),
            high=float(row["high"]),
            low=float(row["low"]),
            close=float(row["close"]),
            # --- indicators (nullable) ---
            ema_t=float(row["ema_t"]) if not pd.isna(row["ema_t"]) else None,
            ema_s=float(row["ema_s"]) if not pd.isna(row["ema_s"]) else None,
            ema_m=float(row["ema_m"]) if not pd.isna(row["ema_m"]) else None,
            ema_l=float(row["ema_l"]) if not pd.isna(row["ema_l"]) else None,
            sma_20=float(row["sma_20"]) if not pd.isna(row["sma_20"]) else None,
            bb_bbm=float(row["bb_bbm"]) if not pd.isna(row["bb_bbm"]) else None,
            bb_bbh=float(row["bb_bbh"]) if not pd.isna(row["bb_bbh"]) else None,
            bb_bbl=float(row["bb_bbl"]) if not pd.isna(row["bb_bbl"]) else None,
            psar=float(row["psar"]) if not pd.isna(row["psar"]) else None,
            psar_up=float(row["psar_up"]) if not pd.isna(row["psar_up"]) else None,
            psar_down=float(row["psar_down"]) if not pd.isna(row["psar_down"]) else None,
            ichi_conversion_line=float(row["ichi_conversion_line"]) if not pd.isna(row["ichi_conversion_line"]) else None,
            ichi_base_line=float(row["ichi_base_line"]) if not pd.isna(row["ichi_base_line"]) else None,
            ichi_leading_span_a=float(row["ichi_leading_span_a"]) if not pd.isna(row["ichi_leading_span_a"]) else None,
            ichi_leading_span_b=float(row["ichi_leading_span_b"]) if not pd.isna(row["ichi_leading_span_b"]) else None,
            ichi_lagging_span=float(row["ichi_lagging_span"]) if not pd.isna(row["ichi_lagging_span"]) else None,
            gcdw=float(row["gcdw"]) if not pd.isna(row["gcdw"]) else None,
            sma_25=float(row["sma_25"]) if not pd.isna(row["sma_25"]) else None,
        ))
    return out


@router.get("/coins/search/{query}", response_model=List[CoinSearchResult])
async def search_coins(query: str, exchange: str = None):
    """Search for coins on Binance or other exchanges."""
    results = await binance_client.search_symbols(query, exchange)
    return [CoinSearchResult(**r) for r in results]