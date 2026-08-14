"""
Modular Criteria & Invalidation Registry.

To add a new criteria or invalidation rule:
  1. Create a class inheriting from BaseCriteria or BaseInvalidation.
  2. Register it by adding it to CRITERIA_REGISTRY or INVALIDATION_REGISTRY at the bottom.

That's it — the API catalog endpoint and mobile UI will pick it up automatically.
"""

from abc import ABC, abstractmethod
from typing import Dict, Optional
import logging

logger = logging.getLogger("alarttrade.engine.criteria")


# ────────────────────────────────────────────
#  Abstract Base Classes
# ────────────────────────────────────────────

class BaseCriteria(ABC):
    """Base class for a setup criteria (determines when SIGNAL_ACTIVE fires)."""

    @property
    @abstractmethod
    def id(self) -> str:
        """Unique identifier, e.g. 'gcdw_sar_cloud'."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Human-readable name shown in the UI."""

    @property
    @abstractmethod
    def description(self) -> str:
        """Short explanation of what this criteria does."""

    @abstractmethod
    def evaluate_setup(self, analysis: Dict, state_data: Dict) -> Optional[str]:
        """
        Evaluate whether the criteria transitions the coin through states.

        Args:
            analysis: output from analyze_candle_data()
            state_data: dict with keys:
              - 'state': current CoinSignalState value string
              - 'previous_high': float
              - 'current_gcdw_color': str or None (previous candle's color)

        Returns:
            New state string if transition should occur, or None if no change.
            Valid returns: 'RED_DETECTED', 'SETUP_PHASE', 'SIGNAL_ACTIVE', 'WAITING_RED', None
        """

    def get_initial_state(self, analysis: Dict) -> str:
        """Given full analysis of historical candles, return the best starting state."""
        return "IDLE"


class BaseInvalidation(ABC):
    """Base class for an invalidation rule (determines when a signal/setup is reset)."""

    @property
    @abstractmethod
    def id(self) -> str:
        """Unique identifier, e.g. 'price_break_high'."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Human-readable name shown in the UI."""

    @property
    @abstractmethod
    def description(self) -> str:
        """Short explanation of what this invalidation does."""

    @abstractmethod
    def should_invalidate(self, analysis: Dict, state_data: Dict) -> bool:
        """
        Check if the current signal/setup should be invalidated.

        Args:
            analysis: output from analyze_candle_data()
            state_data: dict with keys:
              - 'state': current CoinSignalState value string
              - 'previous_high': float
              - 'current_gcdw_color': str or None (previous candle's color)

        Returns:
            True if the signal/setup should be invalidated (reset to IDLE).
        """


# ────────────────────────────────────────────
#  Criteria Implementations
# ────────────────────────────────────────────

class GcdwSarCloudCriteria(BaseCriteria):
    """
    Original criteria: GCDW Red→Green transition followed by
    Bearish Parabolic SAR dots overlapping with the Ichimoku Cloud.
    """

    @property
    def id(self) -> str:
        return "gcdw_sar_cloud"

    @property
    def name(self) -> str:
        return "GCDW + SAR/Cloud Overlap"

    @property
    def description(self) -> str:
        return (
            "Red GCDW → Green GCDW transition, then Bearish Parabolic SAR dots "
            "must overlap with the Ichimoku Cloud to trigger signal."
        )

    def evaluate_setup(self, analysis: Dict, state_data: Dict) -> Optional[str]:
        current_state = state_data["state"]
        gcdw_color = analysis.get("gcdw_color")
        close_price = analysis.get("close_price", 0)
        high_price = analysis.get("high_price", 0)
        sar_value = analysis.get("sar_value", 0)
        cloud_top = analysis.get("ichimoku_cloud_top", 0)
        cloud_bottom = analysis.get("ichimoku_cloud_bottom", 0)

        # IDLE / WAITING_RED → RED_DETECTED
        if current_state in ["IDLE", "WAITING_RED"]:
            if gcdw_color == "Red":
                state_data["previous_high"] = high_price
                return "RED_DETECTED"
            return "WAITING_RED"

        # RED_DETECTED → SETUP_PHASE (and possibly immediate SIGNAL_ACTIVE)
        if current_state == "RED_DETECTED":
            state_data["previous_high"] = max(state_data.get("previous_high", 0), high_price)
            if gcdw_color == "Green":
                # Transition to SETUP — but check overlap immediately (cascading)
                if self._check_overlap(close_price, sar_value, cloud_top, cloud_bottom):
                    return "SIGNAL_ACTIVE"
                return "SETUP_PHASE"

        # SETUP_PHASE → check for overlap
        if current_state == "SETUP_PHASE":
            if self._check_overlap(close_price, sar_value, cloud_top, cloud_bottom):
                return "SIGNAL_ACTIVE"

        return None

    def _check_overlap(self, close_price, sar_value, cloud_top, cloud_bottom) -> bool:
        """Bearish SAR (dots above price) overlapping with Ichimoku Cloud."""
        if sar_value > close_price and cloud_top > 0 and cloud_bottom > 0:
            return min(cloud_bottom, cloud_top) <= sar_value <= max(cloud_bottom, cloud_top)
        return False

    def get_initial_state(self, analysis: Dict) -> str:
        gcdw_color = analysis.get("gcdw_color")
        if gcdw_color == "Red":
            return "RED_DETECTED"
        return "IDLE"


class GcdwMiddleLineBreakConfirmationCriteria(BaseCriteria):
    """
    GCDW Middle-Line Break Confirmation
    
    1. A 4H candle must break above the GCDW Middle Line.
    2. That breakout candle must close above the GCDW Middle Line.
    3. The following 4H candle must open above the GCDW Middle Line.
    4. Only after the following candle opens above the line is the breakout confirmed.
    """

    @property
    def id(self) -> str:
        return "gcdw_middle_line_break"

    @property
    def name(self) -> str:
        return "GCDW Middle-Line Break Confirmation"

    @property
    def description(self) -> str:
        return (
            "4H candle breaks and closes above GCDW Middle Line, "
            "then the next 4H candle opens above it to confirm."
        )

    def evaluate_setup(self, analysis: Dict, state_data: Dict) -> Optional[str]:
        current_state = state_data["state"]
        gcdw_value = analysis.get("gcdw_value")
        
        if gcdw_value is None:
            return None
            
        close_price = analysis.get("close_price", 0)
        open_price = analysis.get("open_price", 0)

        # IDLE -> SETUP_PHASE (Candle N closes above GCDW)
        if current_state in ["IDLE", "WAITING_RED", "RED_DETECTED"]:
            if close_price > gcdw_value:
                logger.info("GCDWMiddleLine: Candle N closed above GCDW. Entering SETUP_PHASE.")
                return "SETUP_PHASE"
            return None

        # SETUP_PHASE -> SIGNAL_ACTIVE (Candle N+1 opens above GCDW)
        if current_state == "SETUP_PHASE":
            if open_price > gcdw_value:
                logger.info("GCDWMiddleLine: Candle N+1 opened above GCDW. SIGNAL ACTIVE.")
                return "SIGNAL_ACTIVE"
            else:
                logger.info("GCDWMiddleLine: Candle N+1 opened below GCDW. Resetting to IDLE.")
                return "IDLE"

        return None

    def get_initial_state(self, analysis: Dict) -> str:
        gcdw_value = analysis.get("gcdw_value")
        close_price = analysis.get("close_price", 0)
        if gcdw_value is not None and close_price > gcdw_value:
            return "SETUP_PHASE"
        return "IDLE"


# ────────────────────────────────────────────
#  Invalidation Implementations
# ────────────────────────────────────────────

class PriceBreakHighInvalidation(BaseInvalidation):
    """Invalidate when price breaks above the previous higher high."""

    @property
    def id(self) -> str:
        return "price_break_high"

    @property
    def name(self) -> str:
        return "Price Breaks Previous High"

    @property
    def description(self) -> str:
        return (
            "Signal is invalidated when the close price exceeds the previous "
            "higher high recorded before the setup, indicating the trade was missed."
        )

    def should_invalidate(self, analysis: Dict, state_data: Dict) -> bool:
        current_state = state_data["state"]
        if current_state not in ["SETUP_PHASE", "SIGNAL_ACTIVE"]:
            return False
        high_price = analysis.get("high_price", 0)
        previous_high = state_data.get("previous_high", 0)
        if previous_high > 0 and high_price > previous_high:
            logger.info(f"PriceBreakHigh: high_price={high_price} > previous_high={previous_high}")
            return True
        return False


class NewGcdwCycleInvalidation(BaseInvalidation):
    """Invalidate when a completely new GCDW cycle forms (Green → Red)."""

    @property
    def id(self) -> str:
        return "new_gcdw_cycle"

    @property
    def name(self) -> str:
        return "New GCDW Cycle"

    @property
    def description(self) -> str:
        return (
            "Signal is invalidated when GCDW transitions from Green back to Red, "
            "indicating a new cycle has started and the previous setup has expired."
        )

    def should_invalidate(self, analysis: Dict, state_data: Dict) -> bool:
        current_state = state_data["state"]
        if current_state not in ["SETUP_PHASE", "SIGNAL_ACTIVE"]:
            return False
            
        criteria_ids = state_data.get("criteria_ids", [])
        previous_gcdw = state_data.get("current_gcdw_color")
        current_gcdw = analysis.get("gcdw_color")
        
        if previous_gcdw == "Green" and current_gcdw == "Red":
            # For Criteria 2, if we are in SETUP_PHASE and the breakdown candle
            # turns GCDW Red simultaneously, we shouldn't invalidate before it triggers.
            if "gcdw_bearish_trigger" in criteria_ids and len(criteria_ids) == 1:
                if current_state == "SETUP_PHASE":
                    sar_is_bearish = analysis.get("sar_is_bearish", False)
                    close_price = analysis.get("close_price", 0)
                    sma_25 = analysis.get("sma_25", 0)
                    if sar_is_bearish and sma_25 > 0 and close_price < sma_25:
                        logger.info("NewGcdwCycle: Green → Red detected but bypassed because Criteria 2 trigger is met on this candle.")
                        return False
                        
            logger.info(f"NewGcdwCycle: Green → Red detected")
            return True
        return False


class TimeExpireInvalidation(BaseInvalidation):
    """Invalidate after 4 hours if only Criteria 2 is active, then pick up again."""

    @property
    def id(self) -> str:
        return "time_expire_4h"

    @property
    def name(self) -> str:
        return "4 Hour Expiration"

    @property
    def description(self) -> str:
        return "Signal expires 4 hours after triggering (Criteria 2 isolated mode). After invalidation the scanner picks up again."

    def should_invalidate(self, analysis: Dict, state_data: Dict) -> bool:
        current_state = state_data.get("state")
        signal_time = state_data.get("signal_time")
        criteria_ids = state_data.get("criteria_ids", [])
        
        # Only apply if ONLY gcdw_bearish_trigger is selected
        if "gcdw_bearish_trigger" in criteria_ids and len(criteria_ids) == 1:
            if current_state == "SIGNAL_ACTIVE" and signal_time:
                from datetime import datetime, timezone
                # handle timezone awareness
                now = datetime.utcnow()
                sig_time = signal_time
                if sig_time.tzinfo is not None:
                    now = now.replace(tzinfo=timezone.utc)
                if (now - sig_time).total_seconds() >= 4 * 60 * 60:
                    logger.info("TimeExpireInvalidation: 4 hours passed since signal triggered — invalidating and re-entering scan")
                    return True
        return False


class GcdwBearishTriggerCriteria(BaseCriteria):
    """
    4H GCDW Bearish Trigger Strategy (Gaussian Channel + PSAR + 25 SMA)
    
    1. GCDW forms and turns green.
    2. After GCDW becomes green, wait for the first 4-hour candle that breaks and closes with both:
        * Bearish Parabolic SAR
        * Close below 25 SMA
    3. Triggers signal active on that candle close.
    """

    @property
    def id(self) -> str:
        return "gcdw_bearish_trigger"

    @property
    def name(self) -> str:
        return "4H Bearish Trigger (GCDW + SAR + 25 SMA)"

    @property
    def description(self) -> str:
        return (
            "Triggers when GCDW turns Green, followed by a 4H candle breaking and "
            "closing below the 25 SMA with Bearish Parabolic SAR."
        )

    def evaluate_setup(self, analysis: Dict, state_data: Dict) -> Optional[str]:
        current_state = state_data["state"]
        gcdw_color = analysis.get("gcdw_color")
        sar_is_bearish = analysis.get("sar_is_bearish", False)
        close_price = analysis.get("close_price", 0)
        high_price = analysis.get("high_price", 0)
        sma_25 = analysis.get("sma_25", 0)

        # WAITING_RED → Wait for it to turn Red before we can start waiting for Green
        if current_state == "WAITING_RED":
            if gcdw_color == "Red":
                return "IDLE"
            return None

        # IDLE / RED_DETECTED → SETUP_PHASE (Wait for GCDW to form and turn green)
        if current_state in ["IDLE", "RED_DETECTED"]:
            if gcdw_color == "Green":
                logger.info("Criteria2: GCDW turned Green. Entering SETUP_PHASE.")
                state_data["previous_high"] = high_price
                return "SETUP_PHASE"
            return None

        # SETUP_PHASE → check GCDW still green, then wait for Bearish SAR + close < 25 SMA
        if current_state == "SETUP_PHASE":
            # Track highest high during setup for invalidation
            state_data["previous_high"] = max(state_data.get("previous_high", 0), high_price)
            if sar_is_bearish and sma_25 > 0:
                if close_price < sma_25:
                    logger.info(f"Criteria2: Bearish SAR and Close ({close_price}) < 25 SMA ({sma_25}). SIGNAL ACTIVE.")
                    return "SIGNAL_ACTIVE"

            # If GCDW flips Red without a trigger, go back to IDLE
            if gcdw_color == "Red":
                logger.info("Criteria2: GCDW turned Red during SETUP. Resetting.")
                return "IDLE"
            return None

        return None

    def get_initial_state(self, analysis: Dict) -> str:
        gcdw_color = analysis.get("gcdw_color")
        if gcdw_color == "Green":
            return "SETUP_PHASE"
        return "IDLE"

# ────────────────────────────────────────────
#  Registries (add new rules here)
# ────────────────────────────────────────────

# Instantiate all available rules
# _gcdw_sar_cloud = GcdwSarCloudCriteria()
_gcdw_middle_line_break = GcdwMiddleLineBreakConfirmationCriteria()
_gcdw_bearish_trigger = GcdwBearishTriggerCriteria()
_price_break_high = PriceBreakHighInvalidation()
_new_gcdw_cycle = NewGcdwCycleInvalidation()
_time_expire = TimeExpireInvalidation()

CRITERIA_REGISTRY: Dict[str, BaseCriteria] = {
    # _gcdw_sar_cloud.id: _gcdw_sar_cloud,
    _gcdw_middle_line_break.id: _gcdw_middle_line_break,
    _gcdw_bearish_trigger.id: _gcdw_bearish_trigger,
}

INVALIDATION_REGISTRY: Dict[str, BaseInvalidation] = {
    _price_break_high.id: _price_break_high,
    _new_gcdw_cycle.id: _new_gcdw_cycle,
    _time_expire.id: _time_expire,
}


def get_catalog() -> Dict:
    """Return full catalog of available criteria and invalidation rules for the API."""
    return {
        "criteria": [
            {"id": c.id, "name": c.name, "description": c.description}
            for c in CRITERIA_REGISTRY.values()
        ],
        "invalidations": [
            {"id": i.id, "name": i.name, "description": i.description}
            for i in INVALIDATION_REGISTRY.values()
        ],
    }
