import logging
import os
import json
import base64
import tempfile
import asyncio
import firebase_admin
from firebase_admin import credentials, messaging
from typing import List

logger = logging.getLogger("alarttrade.engine.notifications")

class NotificationEngine:
    def __init__(self):
        self._initialized = False

    def initialize(self, service_account_path: str = None):
        """Initialize the Firebase Admin SDK.
        
        Supports three modes:
        1. File path via service_account_path argument
        2. Base64-encoded JSON via FIREBASE_CREDENTIALS_JSON env var (for Dokploy/Docker)
        3. Default credentials (GOOGLE_APPLICATION_CREDENTIALS env var)
        """
        if self._initialized:
            return

        try:
            cred = None

            # Mode 1: Direct file path
            if service_account_path and os.path.exists(service_account_path):
                cred = credentials.Certificate(service_account_path)
                logger.info(f"Using Firebase credentials from file: {service_account_path}")

            # Mode 2: Base64-encoded JSON env var (for Dokploy)
            elif os.getenv("FIREBASE_CREDENTIALS_JSON"):
                raw = os.getenv("FIREBASE_CREDENTIALS_JSON")
                try:
                    cred_dict = json.loads(base64.b64decode(raw).decode("utf-8"))
                    cred = credentials.Certificate(cred_dict)
                    logger.info("Using Firebase credentials from FIREBASE_CREDENTIALS_JSON env var")
                except Exception as decode_err:
                    logger.error(f"Failed to decode FIREBASE_CREDENTIALS_JSON: {decode_err}")

            if cred:
                firebase_admin.initialize_app(cred)
            else:
                # Mode 3: Default credentials
                firebase_admin.initialize_app()
                logger.info("Using default Firebase credentials")

            self._initialized = True
            logger.info("Firebase Admin SDK initialized successfully.")
        except ValueError as ve:
            # App already initialized
            self._initialized = True
            logger.warning(f"Firebase Admin SDK already initialized: {ve}")
        except Exception as e:
            logger.error(f"Failed to initialize Firebase Admin SDK: {e}")

    async def send_signal_notification(self, symbol: str, tokens: List[str], criteria_name: str = "Configured Setup"):
        """
        Sends an FCM notification to multiple device tokens indicating a valid setup.
        
        Args:
            symbol (str): The coin symbol (e.g., 'BTCUSDT').
            tokens (List[str]): List of FCM registration tokens for devices to notify.
            criteria_name (str): The name of the criteria that triggered the alert.
        """
        if not self._initialized:
            logger.error("Cannot send notification: Firebase Admin SDK not initialized.")
            return

        if not tokens:
            logger.warning(f"No tokens provided to send notification for {symbol}.")
            return

        message = messaging.MulticastMessage(
            data={
                "type": "SIGNAL_ACTIVE",
                "symbol": symbol,
                "criteria": criteria_name,
            },
            notification=messaging.Notification(
                title="Trading Setup Detected",
                body=f"Coin: {symbol}\nSetup: {criteria_name}\nTimeframe: 4H\nTap to View Quality Analysis",
            ),
            # Optional Android specific configs to ensure it wakes the app / shows popups
            android=messaging.AndroidConfig(
                priority="high",
                notification=messaging.AndroidNotification(
                    sound="default",
                    channel_id="alarttrade_signals"
                )
            ),
            # Optional APNs specific configs for iOS
            apns=messaging.APNSConfig(
                payload=messaging.APNSPayload(
                    aps=messaging.Aps(
                        sound="default",
                        badge=1,
                    )
                )
            ),
            tokens=tokens,
        )

        try:
            # Run blocking Firebase SDK call in a thread to avoid freezing the event loop
            response = await asyncio.to_thread(messaging.send_each_for_multicast, message)
            logger.info(f"Successfully sent {response.success_count} messages for {symbol}; {response.failure_count} failed.")
            
            if response.failure_count > 0:
                for idx, resp in enumerate(response.responses):
                    if not resp.success:
                        logger.warning(f"Token at index {idx} failed: {resp.exception}")

        except Exception as e:
            logger.error(f"Error sending FCM message for {symbol}: {e}")

# Singleton instance
notification_engine = NotificationEngine()
