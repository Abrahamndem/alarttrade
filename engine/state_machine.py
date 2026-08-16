"""
State Machine — now driven by the criteria/invalidation registry.

Each WatchlistCoin stores which criteria_ids and invalidation_ids it uses.
The scanner passes those lists into the ScannerState so the engine evaluates
only the rules the user selected.
"""

from typing import Dict, List, Optional
import logging
from datetime import datetime
from schemas.schemas import CoinSignalState
from engine.criteria_registry import CRITERIA_REGISTRY, INVALIDATION_REGISTRY

logger = logging.getLogger("alarttrade.engine")


class ScannerState:
    def __init__(
        self,
        symbol: str,
        criteria_ids: Optional[List[str]] = None,
        invalidation_ids: Optional[List[str]] = None,
    ):
        self.symbol = symbol
        self.exchange = "Binance Spot"
        self.state = CoinSignalState.IDLE
        self.last_price = 0.0
        self.previous_high = 0.0
        self.signal_time: Optional[datetime] = None
        self.current_gcdw_color = None

        # Which rules this coin uses (defaults to original rules)
        self.criteria_ids = criteria_ids or ["gcdw_middle_line_break"]
        self.invalidation_ids = invalidation_ids or []

    def _build_state_data(self) -> Dict:
        """Build the state_data dict that criteria/invalidation classes read."""
        return {
            "state": self.state.value,
            "previous_high": self.previous_high,
            "current_gcdw_color": self.current_gcdw_color,
            "signal_time": self.signal_time,
            "criteria_ids": self.criteria_ids,
        }

    def _apply_state_data(self, state_data: Dict):
        """Write back any mutations the criteria made to state_data."""
        if "previous_high" in state_data:
            self.previous_high = state_data["previous_high"]

    def process_new_candle(self, analysis: Dict):
        """
        Process a new 4H candle through the modular state machine.
        """
        self.last_price = analysis.get("close_price", 0)
        
        # Backward compatibility for current_gcdw_color
        gcdw_color = analysis.get("gcdw_color")

        # ── 1. Check invalidation rules ──
        state_data = self._build_state_data()
        invalidated = False
        for inv_id in self.invalidation_ids:
            inv_rule = INVALIDATION_REGISTRY.get(inv_id)
            if inv_rule and inv_rule.should_invalidate(analysis, state_data):
                logger.info(
                    f"[{self.symbol}] Invalidated by '{inv_rule.name}' — resetting state"
                )
                self.reset_to_idle(analysis)
                invalidated = True
                break

        # Update current GCDW color for next iteration
        self.current_gcdw_color = gcdw_color

        # ── 2. Evaluate criteria (cascading to allow same-candle transitions) ──
        # We iterate the selected criteria; loop until the state stabilizes.
        state_data = self._build_state_data()
        state_data["initial_state_this_candle"] = self.state.value
        
        while True:
            changed_this_iteration = False
            for crit_id in self.criteria_ids:
                criteria = CRITERIA_REGISTRY.get(crit_id)
                if not criteria:
                    continue

                new_state_str = criteria.evaluate_setup(analysis, state_data)
                if new_state_str:
                    try:
                        new_state = CoinSignalState(new_state_str)
                    except ValueError:
                        continue

                    if new_state != self.state:
                        logger.info(f"[{self.symbol}] {self.state.value} → {new_state.value} (criteria: {crit_id})")
                        self.state = new_state
                        state_data["state"] = new_state.value
                        
                        if new_state == CoinSignalState.SIGNAL_ACTIVE:
                            self.signal_time = datetime.utcnow()
                            logger.info(f"[{self.symbol}] *** SIGNAL TRIGGERED *** State -> SIGNAL_ACTIVE")

                        changed_this_iteration = True

                    # Apply any mutations (e.g., previous_high updated by criteria)
                    self._apply_state_data(state_data)
            
            # If no state changes happened in this loop, we are fully stabilized.
            if not changed_this_iteration:
                break

    def reset_to_idle(self, analysis: Optional[Dict] = None):
        # Reset to base state so that if the condition is still met on future 4H candles,
        # it can re-trigger and alert the user again.
        self.signal_time = None
        self.previous_high = 0.0
        
        if analysis and self.criteria_ids:
            primary = CRITERIA_REGISTRY.get(self.criteria_ids[0])
            if primary:
                try:
                    self.state = CoinSignalState(primary.get_initial_state(analysis))
                    return
                except ValueError:
                    pass

        self.state = CoinSignalState.IDLE
