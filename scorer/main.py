import asyncio
import logging
import signal
import sys
from datetime import datetime, timedelta
from typing import Dict
from aiohttp import web
import asyncpg
import json

from config import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD,
    WEIGHT_Z_SLOPE, WEIGHT_Z_VOLUME, WEIGHT_VOLATILITY,
    POLL_INTERVAL_MS, HEALTH_PORT
)

logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "component": "scorer", "message": "%(message)s"}',
    datefmt='%Y-%m-%dT%H:%M:%S'
)

logger = logging.getLogger(__name__)

class ScorerWorker:
    def __init__(self):
        self.pool = None
        self.shutdown = False
        self.last_processed_time = None
        self.scores_calculated = 0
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
                    "SELECT MAX(timestamp) FROM momentum_scores WHERE symbol = 'BTC-USD'"
                )
                if last_time:
                    self.last_processed_time = last_time
                else:
                    oldest = await conn.fetchval(
                        "SELECT MIN(timestamp) FROM features WHERE symbol = 'BTC-USD'"
                    )
                    if oldest:
                        self.last_processed_time = oldest - timedelta(seconds=1)
        except Exception as e:
            logger.error(f"Failed to create database pool: {e}")
            raise

    async def close(self):
        if self.pool:
            await self.pool.close()

    async def process_scores(self):
        """Main processing loop"""
        while not self.shutdown:
            try:
                if self.last_processed_time:
                    async with self.pool.acquire() as conn:
                        features_list = await conn.fetch("""
                            SELECT feature_id, timestamp, symbol, z_slope, z_volume, volatility_penalty
                            FROM features
                            WHERE symbol = 'BTC-USD' AND timestamp > $1
                            ORDER BY timestamp ASC LIMIT 100
                        """, self.last_processed_time)

                        for features in features_list:
                            score = self._calculate_score(features)
                            await self._insert_score(conn, features, score)
                            self.scores_calculated += 1
                            self.last_processed_time = features["timestamp"]

                await asyncio.sleep(POLL_INTERVAL_MS / 1000.0)
            except Exception as e:
                logger.error(f"Error processing scores: {e}")
                await asyncio.sleep(1)

    def _calculate_score(self, features):
        """Calculate momentum score from features"""
        score = (
            WEIGHT_Z_SLOPE * float(features["z_slope"]) +
            WEIGHT_Z_VOLUME * float(features["z_volume"]) -
            WEIGHT_VOLATILITY * float(features["volatility_penalty"])
        )
        return score

    async def _insert_score(self, conn, features, score):
        """Insert score into database"""
        weights = {
            "z_slope": WEIGHT_Z_SLOPE,
            "z_volume": WEIGHT_Z_VOLUME,
            "volatility_penalty": WEIGHT_VOLATILITY
        }

        await conn.execute("""
            INSERT INTO momentum_scores
            (timestamp, symbol, score, weights, feature_id)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT DO NOTHING
        """, features["timestamp"], features["symbol"], score,
            json.dumps(weights), features["feature_id"])

    def get_stats(self):
        uptime = (datetime.utcnow() - self.start_time).total_seconds()
        return {
            "status": "healthy",
            "uptime_seconds": round(uptime, 1),
            "scores_calculated_total": self.scores_calculated,
            "weights": {
                "z_slope": WEIGHT_Z_SLOPE,
                "z_volume": WEIGHT_Z_VOLUME,
                "volatility_penalty": WEIGHT_VOLATILITY
            }
        }

    async def start(self):
        logger.info("Starting scorer worker...")
        await self.connect()
        await self.process_scores()

    async def stop(self):
        logger.info("Stopping scorer worker...")
        self.shutdown = True
        await self.close()

worker = ScorerWorker()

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
