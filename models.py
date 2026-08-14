"""SQLAlchemy ORM models for Alarttrade."""

from sqlalchemy import Column, Integer, String, Float, DateTime, Boolean, ForeignKey, Enum, Text, JSON
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func
from database import Base
import enum


class CoinStateEnum(str, enum.Enum):
    IDLE = "IDLE"
    WAITING_RED = "WAITING_RED"
    RED_DETECTED = "RED_DETECTED"
    SETUP_PHASE = "SETUP_PHASE"
    SIGNAL_ACTIVE = "SIGNAL_ACTIVE"


class SignalStatusEnum(str, enum.Enum):
    ACTIVE = "ACTIVE"
    INVALIDATED_PRICE = "INVALIDATED_PRICE"
    INVALIDATED_CYCLE = "INVALIDATED_CYCLE"
    EXPIRED = "EXPIRED"


class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(100), nullable=False)
    email = Column(String(255), unique=True, nullable=False, index=True)
    password_hash = Column(String(255), nullable=False)
    fcm_token = Column(String(512), nullable=True)  # Firebase push token
    is_active = Column(Boolean, default=True)
    push_enabled = Column(Boolean, default=True)
    signals_enabled = Column(Boolean, default=True)
    price_alerts_enabled = Column(Boolean, default=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    watchlists = relationship("Watchlist", back_populates="owner", cascade="all, delete-orphan")


class Watchlist(Base):
    __tablename__ = "watchlists"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(100), default="My Watchlist")
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    is_public = Column(Boolean, default=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    owner = relationship("User", back_populates="watchlists")
    coins = relationship("WatchlistCoin", back_populates="watchlist", cascade="all, delete-orphan")


class WatchlistCoin(Base):
    __tablename__ = "watchlist_coins"

    id = Column(Integer, primary_key=True, autoincrement=True)
    watchlist_id = Column(Integer, ForeignKey("watchlists.id"), nullable=False, index=True)
    symbol = Column(String(20), nullable=False)
    exchange = Column(String(50), default="Binance Spot")
    state = Column(String(20), default=CoinStateEnum.IDLE.value)
    previous_high = Column(Float, default=0.0)
    last_gcdw_color = Column(String(10), nullable=True)
    signal_time = Column(DateTime(timezone=True), nullable=True)
    quality_score = Column(Float, nullable=True)
    # User-selected criteria and invalidation rules (JSON arrays of rule IDs)
    criteria_ids = Column(JSON, default=lambda: ["gcdw_middle_line_break"])
    invalidation_ids = Column(JSON, default=lambda: ["price_break_high", "new_gcdw_cycle"])
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())

    watchlist = relationship("Watchlist", back_populates="coins")
    signals = relationship("Signal", back_populates="watchlist_coin", cascade="all, delete-orphan")


class Signal(Base):
    __tablename__ = "signals"

    id = Column(Integer, primary_key=True, autoincrement=True)
    watchlist_coin_id = Column(Integer, ForeignKey("watchlist_coins.id"), nullable=False)
    symbol = Column(String(20), nullable=False)
    status = Column(String(30), default=SignalStatusEnum.ACTIVE.value)
    triggered_at = Column(DateTime(timezone=True), server_default=func.now())
    expired_at = Column(DateTime(timezone=True), nullable=True)
    previous_high_at_setup = Column(Float, default=0.0)
    gcdw_red_time = Column(DateTime(timezone=True), nullable=True)
    gcdw_green_time = Column(DateTime(timezone=True), nullable=True)
    sar_cloud_overlap_time = Column(DateTime(timezone=True), nullable=True)

    watchlist_coin = relationship("WatchlistCoin", back_populates="signals")
    quality_report = relationship("QualityReport", back_populates="signal", uselist=False, cascade="all, delete-orphan")


class QualityReport(Base):
    __tablename__ = "quality_reports"

    id = Column(Integer, primary_key=True, autoincrement=True)
    signal_id = Column(Integer, ForeignKey("signals.id"), unique=True, nullable=False)
    coin_symbol = Column(String(20), nullable=False)
    overall_score = Column(Float, default=0.0)
    passed_checks = Column(Integer, default=0)
    failed_checks = Column(Integer, default=0)
    checks_data = Column(JSON, default=list)  # JSON array of check results
    evaluated_at = Column(DateTime(timezone=True), server_default=func.now())

    signal = relationship("Signal", back_populates="quality_report")
