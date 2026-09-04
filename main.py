"""Alarttrade Backend — FastAPI Application Entry Point."""

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
from contextlib import asynccontextmanager
import logging
import asyncio
from config import settings
from api.ws_hub import ws_hub

# Configure logging
logging.basicConfig(
    level=getattr(logging, settings.log_level),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("alarttrade")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifecycle management."""
    logger.info("Starting Alarttrade Backend...")
    logger.info(f"Binance API: {settings.binance_base_url}")
    logger.info(f"Scanner interval: every {settings.scan_interval_minutes} minutes")
    logger.info(f"Timeframe: {settings.scan_timeframe}")

    # Initialize database tables
    try:
        from database import init_db
        init_db()
        logger.info("Database tables initialized")
    except Exception as e:
        logger.warning(f"Database init skipped (run PostgreSQL to enable): {e}")

    # Initialize Firebase Cloud Messaging
    try:
        from engine.notification_engine import notification_engine
        if settings.firebase_credentials_path:
            notification_engine.initialize(settings.firebase_credentials_path)
            logger.info(f"Notification engine initialized with credentials from {settings.firebase_credentials_path}")
        else:
            notification_engine.initialize()
            logger.info("Notification engine initialized with default credentials")
    except Exception as e:
        logger.warning(f"Notification engine init failed: {e}")

    # Start background scanner
    try:
        from engine.scanner import scanner_engine
        asyncio.create_task(scanner_engine.start())
        logger.info("Scanner engine started in background")
    except Exception as e:
        logger.warning(f"Scanner engine start skipped: {e}")

    yield

    # Shutdown
    logger.info("Shutting down Alarttrade Backend...")
    try:
        from engine.binance_client import binance_client
        await binance_client.close()
    except Exception:
        pass


app = FastAPI(
    title="Alarttrade API",
    description="4H MA Scanner & Smart Watchlist Backend",
    version="1.0.0",
    lifespan=lifespan,
)

# CORS configuration
app.add_middleware(
    CORSMiddleware,
    # allow_origins=settings.allowed_origins,
    allow_origin_regex=".*",
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include API routes
from api.routes import router as api_router
app.include_router(api_router, prefix="/api/v1")


@app.get("/health")
async def health_check():
    return {
        "status": "ok",
        "service": "alarttrade",
        "version": "1.0.0",
        "ws_clients": ws_hub.connection_count,
    }


@app.websocket("/ws/watchlist")
async def watchlist_websocket(websocket: WebSocket):
    """WebSocket endpoint for real-time watchlist updates.
    
    Mobile clients connect here to receive instant signal state changes
    without needing to poll the REST API.
    """
    await ws_hub.connect(websocket)
    try:
        while True:
            # Keep connection alive; client can send pings
            data = await websocket.receive_text()
            if data == "ping":
                await websocket.send_text("pong")
    except WebSocketDisconnect:
        ws_hub.disconnect(websocket)
    except Exception:
        ws_hub.disconnect(websocket)


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host=settings.host,
        port=settings.port,
        reload=settings.debug,
    )
