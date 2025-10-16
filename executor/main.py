import asyncio
import logging
from datetime import datetime, timedelta
from typing import Dict, Optional
from aiohttp import web
import asyncpg
import json

from config import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD,
    THRESHOLD_STRONG_BUY, THRESHOLD_MEDIUM_BUY, THRESHOLD_WEAK_BUY,
    THRESHOLD_STRONG_SELL, THRESHOLD_MEDIUM_SELL, THRESHOLD_WEAK_SELL,
    COOLDOWN_SECONDS, MIN_TIME_SAME_DIRECTION_S,
    POLL_INTERVAL_MS, HEALTH_PORT
)

logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "component": "executor", "message": "%(message)s"}',
    datefmt='%Y-%m-%dT%H:%M:%S'
)

logger = logging.getLogger(__name__)

class ExecutorWorker:
    def __init__(self):
        self.pool = None
        self.shutdown = False
        self.last_processed_time = None
        self.actions_generated = 0
        self.actions_suppressed = 0
        self.start_time = datetime.utcnow()

    async def connect(self):
        """Create database connection pool"""
        try:
            self.pool = await asyncpg.create_pool(
                host=DB_HOST, port=DB_PORT, database=DB_NAME,
                user=DB_USER, password=DB_PASSWORD,
                min_size=2, max_size=10
            )
            logger.info("Database connection pool created")

            async with self.pool.acquire() as conn:
                last_time = await conn.fetchval(
                    "SELECT MAX(timestamp) FROM actions WHERE symbol = 'BTC-USD'"
                )
                if last_time:
                    self.last_processed_time = last_time
                else:
                    oldest = await conn.fetchval(
                        "SELECT MIN(timestamp) FROM momentum_scores WHERE symbol = 'BTC-USD'"
                    )
                    if oldest:
                        self.last_processed_time = oldest - timedelta(seconds=1)
        except Exception as e:
            logger.error(f"Failed to create database pool: {e}")
            raise

    async def close(self):
        if self.pool:
            await self.pool.close()

    async def process_actions(self):
        """Main processing loop"""
        while not self.shutdown:
            try:
                if self.last_processed_time:
                    async with self.pool.acquire() as conn:
                        scores = await conn.fetch("""
                            SELECT score_id, timestamp, symbol, score, feature_id
                            FROM momentum_scores
                            WHERE symbol = 'BTC-USD' AND timestamp > $1
                            ORDER BY timestamp ASC LIMIT 100
                        """, self.last_processed_time)

                        for score_row in scores:
                            action = self._score_to_action(float(score_row["score"]))

                            if await self._should_generate_action(conn, "BTC-USD", action):
                                await self._insert_action(conn, score_row, action)
                                self.actions_generated += 1
                            else:
                                self.actions_suppressed += 1
                                logger.debug("Action suppressed due to cooldown")

                            self.last_processed_time = score_row["timestamp"]

                await asyncio.sleep(POLL_INTERVAL_MS / 1000.0)
            except Exception as e:
                logger.error(f"Error processing actions: {e}")
                await asyncio.sleep(1)

    def _score_to_action(self, score: float) -> Dict:
        """Convert score to action and band"""
        if score >= THRESHOLD_STRONG_BUY:
            return {"action": "buy", "band": "strong", "rule": "strong_buy_threshold"}
        elif score >= THRESHOLD_MEDIUM_BUY:
            return {"action": "buy", "band": "medium", "rule": "medium_buy_threshold"}
        elif score >= THRESHOLD_WEAK_BUY:
            return {"action": "buy", "band": "weak", "rule": "weak_buy_threshold"}
        elif score <= THRESHOLD_STRONG_SELL:
            return {"action": "sell", "band": "strong", "rule": "strong_sell_threshold"}
        elif score <= THRESHOLD_MEDIUM_SELL:
            return {"action": "sell", "band": "medium", "rule": "medium_sell_threshold"}
        elif score <= THRESHOLD_WEAK_SELL:
            return {"action": "sell", "band": "weak", "rule": "weak_sell_threshold"}
        else:
            return {"action": "hold", "band": "neutral", "rule": "hold_range"}

    async def _should_generate_action(self, conn, symbol: str, new_action: Dict) -> bool:
        """Check cooldown logic"""
        last_action = await conn.fetchrow("""
            SELECT timestamp, action FROM actions
            WHERE symbol = $1
            ORDER BY timestamp DESC LIMIT 1
        """, symbol)

        if not last_action:
            return True

        time_since_last = (datetime.utcnow() - last_action["timestamp"]).total_seconds()

        # General cooldown
        if time_since_last < COOLDOWN_SECONDS:
            return False

        # Same direction cooldown
        if (new_action["action"] == last_action["action"] and
            time_since_last < MIN_TIME_SAME_DIRECTION_S):
            return False

        return True

    async def _insert_action(self, conn, score_row, action):
        """Insert action into database"""
        provenance = {
            "score_id": str(score_row["score_id"]),
            "feature_id": str(score_row["feature_id"])
        }

        await conn.execute("""
            INSERT INTO actions
            (score_id, timestamp, symbol, action, band, score, rule_hit, provenance)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        """, score_row["score_id"], score_row["timestamp"], score_row["symbol"],
            action["action"], action["band"], float(score_row["score"]),
            action["rule"], json.dumps(provenance))

    def get_stats(self):
        uptime = (datetime.utcnow() - self.start_time).total_seconds()
        return {
            "status": "healthy",
            "uptime_seconds": round(uptime, 1),
            "actions_generated_total": self.actions_generated,
            "actions_suppressed_total": self.actions_suppressed,
            "thresholds": {
                "strong_buy": THRESHOLD_STRONG_BUY,
                "medium_buy": THRESHOLD_MEDIUM_BUY,
                "weak_buy": THRESHOLD_WEAK_BUY,
                "strong_sell": THRESHOLD_STRONG_SELL,
                "medium_sell": THRESHOLD_MEDIUM_SELL,
                "weak_sell": THRESHOLD_WEAK_SELL
            }
        }

    async def start(self):
        logger.info("Starting executor worker...")
        await self.connect()
        await self.process_actions()

    async def stop(self):
        logger.info("Stopping executor worker...")
        self.shutdown = True
        await self.close()

worker = ExecutorWorker()

async def health_handler(request):
    return web.json_response(worker.get_stats())

async def start_health_server():
    app = web.Application()
    app.router.add_get('/health', health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '0.0.0.0', HEALTH_PORT)
    await site.start()
    return runner

async def main():
    health_runner = await start_health_server()
    try:
        await worker.start()
    except Exception as e:
        logger.error(f"Worker failed: {e}")
    finally:
        await worker.stop()
        await health_runner.cleanup()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutting down...")
