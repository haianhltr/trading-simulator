import uuid
import random
import asyncio
from datetime import datetime
from collections import deque
from typing import Dict, List, Optional
import numpy as np

from config import GeneratorMode, RANDOM_WALK_CONFIG, TICK_RATE, BUFFER_SIZE

class PriceGenerator:
    def __init__(self):
        self.mode = GeneratorMode.RANDOM_WALK
        self.current_price = RANDOM_WALK_CONFIG["initial_price"]
        self.volatility = RANDOM_WALK_CONFIG["volatility"]
        self.drift = RANDOM_WALK_CONFIG["drift"]
        self.tick_rate = TICK_RATE
        self.tick_interval_ms = RANDOM_WALK_CONFIG["tick_interval_ms"]

        self.tick_buffer = deque(maxlen=BUFFER_SIZE)
        self.seq_num = 0
        self.paused = False
        self.volume_range = (0.001, 10.0)

        # WebSocket subscribers
        self.ws_subscribers = set()
        self.sse_subscribers = []

        # Stats
        self.ticks_generated = 0
        self.start_time = datetime.utcnow()

    def generate_tick(self) -> Dict:
        """Generate a single tick based on current mode"""
        if self.paused:
            return None

        if self.mode == GeneratorMode.RANDOM_WALK:
            return self._generate_random_walk_tick()
        elif self.mode == GeneratorMode.SCRIPTED:
            # Handled by scenario executor
            return self._generate_random_walk_tick()
        elif self.mode == GeneratorMode.REPLAY:
            # TODO: Implement replay from historical data
            return self._generate_random_walk_tick()

    def _generate_random_walk_tick(self) -> Dict:
        """Generate tick using geometric Brownian motion"""
        # Calculate price change
        dt = self.tick_interval_ms / 1000.0
        random_shock = np.random.normal(0, 1)
        price_change = self.current_price * (
            self.drift * dt + self.volatility * np.sqrt(dt) * random_shock
        )

        self.current_price += price_change
        self.current_price = max(0.01, self.current_price)  # Ensure positive price

        # Generate volume
        volume = random.uniform(*self.volume_range)

        # Create tick
        tick = {
            "event_id": str(uuid.uuid4()),
            "symbol": "BTC-USD",
            "exchange": "MOCK",
            "price": round(self.current_price, 2),
            "volume": round(volume, 6),
            "trade_time": datetime.utcnow().isoformat() + "Z",
            "seq_num": self.seq_num,
            "metadata": {
                "generator_mode": self.mode.value,
                "scenario": None
            }
        }

        self.seq_num += 1
        self.ticks_generated += 1

        # Add to buffer
        self.tick_buffer.append(tick)

        return tick

    async def start_generation(self):
        """Start continuous tick generation"""
        while True:
            if not self.paused:
                tick = self.generate_tick()
                if tick:
                    # Notify WebSocket subscribers
                    for ws in list(self.ws_subscribers):
                        try:
                            await ws.send_json(tick)
                        except Exception:
                            self.ws_subscribers.discard(ws)

                    # Notify SSE subscribers
                    for subscriber in self.sse_subscribers:
                        try:
                            await subscriber(tick)
                        except Exception:
                            pass

            await asyncio.sleep(1 / self.tick_rate)

    def get_recent_ticks(self, limit: int = 100) -> List[Dict]:
        """Get most recent ticks from buffer"""
        return list(self.tick_buffer)[-limit:]

    def get_stats(self) -> Dict:
        """Get generator statistics"""
        uptime = (datetime.utcnow() - self.start_time).total_seconds()

        return {
            "mode": self.mode.value,
            "ticks_generated": self.ticks_generated,
            "subscribers": {
                "sse": len(self.sse_subscribers),
                "ws": len(self.ws_subscribers)
            },
            "buffer_size": len(self.tick_buffer),
            "current_price": round(self.current_price, 2),
            "uptime_seconds": round(uptime, 1),
            "tick_rate": self.tick_rate,
            "paused": self.paused
        }

    def inject_tick(self, price: float, volume: float) -> Dict:
        """Inject a custom tick"""
        tick = {
            "event_id": str(uuid.uuid4()),
            "symbol": "BTC-USD",
            "exchange": "MOCK",
            "price": round(price, 2),
            "volume": round(volume, 6),
            "trade_time": datetime.utcnow().isoformat() + "Z",
            "seq_num": self.seq_num,
            "metadata": {
                "generator_mode": "injected",
                "scenario": None
            }
        }

        self.seq_num += 1
        self.ticks_generated += 1
        self.tick_buffer.append(tick)

        # Update current price for continuity
        self.current_price = price

        return tick