"""Real-time WebSocket hub for pushing watchlist updates to connected mobile clients.

Connected clients receive JSON messages whenever a coin's signal state changes.
Message format:
  {
    "type": "state_change",
    "symbol": "PEPE",
    "old_state": "SETUP_PHASE",
    "new_state": "SIGNAL_ACTIVE",
    "signal_time": "2026-08-07T12:00:00Z",
    "quality_score": 72.5
  }
"""

import logging
import asyncio
import json
from datetime import datetime
from typing import Set

from fastapi import WebSocket, WebSocketDisconnect

logger = logging.getLogger("alarttrade.ws_hub")


class WatchlistWebSocketHub:
    """Manages WebSocket connections and broadcasts state changes to all clients."""

    def __init__(self):
        self._connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket):
        """Accept a new WebSocket connection."""
        await websocket.accept()
        self._connections.add(websocket)
        logger.info(f"WebSocket client connected. Total: {len(self._connections)}")

    def disconnect(self, websocket: WebSocket):
        """Remove a disconnected client."""
        self._connections.discard(websocket)
        logger.info(f"WebSocket client disconnected. Total: {len(self._connections)}")

    async def broadcast_state_change(
        self,
        symbol: str,
        old_state: str,
        new_state: str,
        signal_time: datetime | None = None,
        quality_score: float | None = None,
    ):
        """Broadcast a coin state change to all connected clients."""
        if not self._connections:
            return

        message = json.dumps({
            "type": "state_change",
            "symbol": symbol,
            "old_state": old_state,
            "new_state": new_state,
            "signal_time": signal_time.isoformat() if signal_time else None,
            "quality_score": quality_score,
        })

        # Send to all connections, remove broken ones
        dead: list[WebSocket] = []
        for ws in list(self._connections):
            try:
                await ws.send_text(message)
            except Exception:
                dead.append(ws)

        for ws in dead:
            self._connections.discard(ws)

    async def broadcast_watchlist_refresh(self):
        """Tell all clients to refresh their watchlist data."""
        if not self._connections:
            return

        message = json.dumps({"type": "refresh"})
        dead: list[WebSocket] = []
        for ws in list(self._connections):
            try:
                await ws.send_text(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._connections.discard(ws)

    @property
    def connection_count(self) -> int:
        return len(self._connections)


# Singleton
ws_hub = WatchlistWebSocketHub()
