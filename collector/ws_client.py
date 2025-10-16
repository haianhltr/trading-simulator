import asyncio
import websockets
import json
import logging
from typing import Callable
from datetime import datetime

from config import MOCK_WS_URL, RECONNECT_BASE_DELAY_S, RECONNECT_MAX_DELAY_S

logger = logging.getLogger(__name__)

class WebSocketClient:
    def __init__(self, on_tick: Callable):
        self.url = MOCK_WS_URL
        self.on_tick = on_tick
        self.reconnect_delay = RECONNECT_BASE_DELAY_S
        self.connected = False
        self.last_seq_num = None
        self.reconnect_count = 0
        self.connection_start = None

    async def connect(self):
        """Connect to WebSocket with exponential backoff"""
        while True:
            try:
                logger.info(f"Connecting to {self.url}")
                async with websockets.connect(self.url) as websocket:
                    self.connected = True
                    self.connection_start = datetime.utcnow()
                    self.reconnect_delay = RECONNECT_BASE_DELAY_S
                    logger.info("WebSocket connected successfully")

                    await self._handle_messages(websocket)

            except Exception as e:
                self.connected = False
                self.reconnect_count += 1
                logger.warning(f"WebSocket disconnected: {e}")

                # Check for sequence number gap
                if self.last_seq_num is not None:
                    logger.warning(f"Potential data gap detected. Last seq_num: {self.last_seq_num}")

                # Exponential backoff
                logger.info(f"Reconnecting in {self.reconnect_delay} seconds...")
                await asyncio.sleep(self.reconnect_delay)

                self.reconnect_delay = min(
                    self.reconnect_delay * 2,
                    RECONNECT_MAX_DELAY_S
                )

    async def _handle_messages(self, websocket):
        """Handle incoming WebSocket messages"""
        async for message in websocket:
            try:
                tick = json.loads(message)

                # Check for sequence gap
                if self.last_seq_num is not None and "seq_num" in tick:
                    expected = self.last_seq_num + 1
                    actual = tick["seq_num"]

                    if actual != expected:
                        gap = actual - expected
                        logger.warning(f"Sequence gap detected: expected {expected}, got {actual} (gap: {gap})")

                self.last_seq_num = tick.get("seq_num")

                # Process tick
                await self.on_tick(tick)

            except json.JSONDecodeError as e:
                logger.error(f"Failed to parse message: {e}")
            except Exception as e:
                logger.error(f"Error processing message: {e}")

    def get_stats(self) -> dict:
        """Get connection statistics"""
        uptime = None
        if self.connected and self.connection_start:
            uptime = (datetime.utcnow() - self.connection_start).total_seconds()

        return {
            "connected": self.connected,
            "reconnect_count": self.reconnect_count,
            "last_seq_num": self.last_seq_num,
            "uptime_seconds": uptime
        }