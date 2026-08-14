"""Updated Pydantic schemas for API request/response models."""

from enum import Enum
from pydantic import BaseModel, EmailStr
from typing import List, Optional
from datetime import datetime


class CoinSignalState(str, Enum):
    IDLE = "IDLE"
    WAITING_RED = "WAITING_RED"
    RED_DETECTED = "RED_DETECTED"
    SETUP_PHASE = "SETUP_PHASE"
    SIGNAL_ACTIVE = "SIGNAL_ACTIVE"


# ─── Auth ───

class UserRegister(BaseModel):
    name: str
    email: EmailStr
    password: str


class UserLogin(BaseModel):
    email: EmailStr
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user_id: int
    name: str
    email: str


class FcmTokenUpdate(BaseModel):
    fcm_token: str


class NotificationPreferencesUpdate(BaseModel):
    push_enabled: Optional[bool] = None
    signals_enabled: Optional[bool] = None
    price_alerts_enabled: Optional[bool] = None


# ─── Watchlist ───

class WatchlistCoinBase(BaseModel):
    symbol: str
    exchange: str = "Binance Spot"


class WatchlistCoinCreate(WatchlistCoinBase):
    criteria_ids: List[str] = ["gcdw_middle_line_break"]
    invalidation_ids: List[str] = ["price_break_high", "new_gcdw_cycle"]


class WatchlistCoinResponse(WatchlistCoinBase):
    state: CoinSignalState = CoinSignalState.IDLE
    signal_time: Optional[datetime] = None
    quality_score: Optional[float] = None
    criteria_ids: List[str] = ["gcdw_middle_line_break"]
    invalidation_ids: List[str] = ["price_break_high", "new_gcdw_cycle"]
    price: Optional[float] = None
    price_change_pct: Optional[float] = None
    volume_24h: Optional[float] = None
    quote_volume_24h: Optional[float] = None
    high_24h: Optional[float] = None
    low_24h: Optional[float] = None
    trades_24h: Optional[int] = None

    class Config:
        from_attributes = True


# ─── Quality ───

class QualityCheckModel(BaseModel):
    name: str
    description: str
    passed: bool
    detail: Optional[str] = None


class QualityReportResponse(BaseModel):
    coin_symbol: str
    overall_score: float
    passed_checks: int = 0
    failed_checks: int = 0
    evaluated_at: datetime
    checks: List[QualityCheckModel]

    class Config:
        from_attributes = True


# ─── Coin Details ───

class CoinDetailsResponse(BaseModel):
    symbol: str
    exchange: str
    state: CoinSignalState
    signal_time: Optional[datetime] = None
    quality_score: Optional[float] = None
    price: Optional[float] = None
    price_change_pct: Optional[float] = None
    volume_24h: Optional[float] = None
    quote_volume_24h: Optional[float] = None
    high_24h: Optional[float] = None
    low_24h: Optional[float] = None
    trades_24h: Optional[int] = None
    quality_report: Optional[QualityReportResponse] = None

    class Config:
        from_attributes = True


# ─── Search ───

class CoinSearchResult(BaseModel):
    symbol: str
    pair: str
    base_asset: str
    quote_asset: str


# ─── Scanner Status & Alerts ───

class AlertResponse(BaseModel):
    id: int
    symbol: str
    status: str
    triggered_at: datetime
    quality_score: Optional[float] = None
    
    class Config:
        from_attributes = True

class ScannerStatusResponse(BaseModel):
    is_running: bool
    tracked_symbols: List[str]
    interval_minutes: int

class IndicatorAnalysis(BaseModel):
    gcdw_color: Optional[str] = None
    sar_value: Optional[float] = None
    sar_is_bearish: Optional[bool] = None
    ichimoku_cloud_top: Optional[float] = None
    ichimoku_cloud_bottom: Optional[float] = None
    sar_cloud_overlap: Optional[bool] = None
    close_price: Optional[float] = None
    high_price: Optional[float] = None


# ─── Rules Catalog ───

class RuleItem(BaseModel):
    id: str
    name: str
    description: str

class RulesCatalogResponse(BaseModel):
    criteria: List[RuleItem]
    invalidations: List[RuleItem]
