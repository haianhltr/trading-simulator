import asyncio
import logging
import signal
import sys
from datetime import datetime, timedelta
from typing import Dict, List
from aiohttp import web
import asyncpg
import numpy as np
import json

from config import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD,
    PRIMARY_K_WINDOW, SLOPE_LOOKBACK, VOLUME_LOOKBACK,
    MIN_DATA_POINTS, POLL_INTERVAL_MS, HEALTH_PORT
)

logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "component": "features_worker", "message": "%(message)s"}',
    datefmt='%Y-%m-%dT%H:%M:%S'
)

logger = logging.getLogger(__name__)

class FeaturesWorker:
    def __init__(self):
        self.pool = None
        self.shutdown = False
        self.last_processed_time = None
        self.features_calculated = 0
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

            # Get last processed time
            async with self.pool.acquire() as conn:
                last_time = await conn.fetchval(
                    "SELECT MAX(timestamp) FROM features WHERE symbol = 'BTC-USD'"
                )
                if last_time:
                    self.last_processed_time = last_time
                else:
                    oldest = await conn.fetchval(
                        f"SELECT MIN(timestamp) FROM median_series_{PRIMARY_K_WINDOW}s WHERE symbol = 'BTC-USD'"
                    )
                    if oldest:
                        self.last_processed_time = oldest - timedelta(seconds=1)
        except Exception as e:
            logger.error(f"Failed to create database pool: {e}")
            raise

    async def close(self):
        if self.pool:
            await self.pool.close()

    async def process_features(self):
        """Main processing loop"""
        while not self.shutdown:
            try:
                if self.last_processed_time:
                    async with self.pool.acquire() as conn:
                        # Get new medians
                        medians = await conn.fetch(f"""
                            SELECT median_id, timestamp, median_value
                            FROM median_series_{PRIMARY_K_WINDOW}s
                            WHERE symbol = 'BTC-USD' AND timestamp > $1
                            ORDER BY timestamp ASC LIMIT 100
                        """, self.last_processed_time)

                        for median in medians:
                            features = await self._calculate_features(conn, median)
                            if features:
                                await self._insert_features(conn, features)
                                self.features_calculated += 1
                                self.last_processed_time = median["timestamp"]

                await asyncio.sleep(POLL_INTERVAL_MS / 1000.0)
            except Exception as e:
                logger.error(f"Error processing features: {e}")
                await asyncio.sleep(1)

    async def _calculate_features(self, conn, current_median):
        """Calculate features from medians"""
        timestamp = current_median["timestamp"]

        # Get recent medians for slope calculation
        recent_medians = await conn.fetch(f"""
            SELECT median_value FROM median_series_{PRIMARY_K_WINDOW}s
            WHERE symbol = 'BTC-USD' AND timestamp <= $1
            ORDER BY timestamp DESC LIMIT $2
        """, timestamp, SLOPE_LOOKBACK + 1)

        if len(recent_medians) < MIN_DATA_POINTS:
            return None

        values = [float(r["median_value"]) for r in recent_medians]

        # Calculate slope
        if len(values) >= 2:
            slope = values[0] - values[1]
        else:
            slope = 0.0

        # Calculate z-score of slope
        if len(values) >= SLOPE_LOOKBACK:
            slopes = [values[i] - values[i+1] for i in range(min(len(values)-1, SLOPE_LOOKBACK))]
            slope_mean = np.mean(slopes)
            slope_std = np.std(slopes)
            z_slope = (slope - slope_mean) / (slope_std + 1e-8)
        else:
            z_slope = 0.0

        # Get volume data
        bar = await conn.fetchrow("""
            SELECT volume FROM bars_1s
            WHERE symbol = 'BTC-USD' AND bar_time = $1
        """, timestamp)

        current_volume = float(bar["volume"]) if bar else 0.0

        # Calculate volume z-score
        recent_volumes = await conn.fetch("""
            SELECT volume FROM bars_1s
            WHERE symbol = 'BTC-USD' AND bar_time <= $1
            ORDER BY bar_time DESC LIMIT $2
        """, timestamp, VOLUME_LOOKBACK)

        if len(recent_volumes) >= MIN_DATA_POINTS:
            volumes = [float(r["volume"]) for r in recent_volumes]
            volume_mean = np.mean(volumes)
            volume_std = np.std(volumes)
            z_volume = (current_volume - volume_mean) / (volume_std + 1e-8)
        else:
            z_volume = 0.0

        # Calculate volatility penalty
        if len(values) >= 3:
            price_range = max(values[:PRIMARY_K_WINDOW]) - min(values[:PRIMARY_K_WINDOW])
            avg_price = np.mean(values[:PRIMARY_K_WINDOW])
            volatility_penalty = price_range / (avg_price + 1e-8)
        else:
            volatility_penalty = 0.0

        # Get other window medians
        median_5s = await conn.fetchval("""
            SELECT median_value FROM median_series_5s
            WHERE symbol = 'BTC-USD' AND timestamp = $1
        """, timestamp)

        median_30s = await conn.fetchval("""
            SELECT median_value FROM median_series_30s
            WHERE symbol = 'BTC-USD' AND timestamp = $1
        """, timestamp)

        return {
            "timestamp": timestamp,
            "symbol": "BTC-USD",
            "median": float(current_median["median_value"]),
            "slope": slope,
            "z_slope": z_slope,
            "volume": current_volume,
            "z_volume": z_volume,
            "volatility_penalty": volatility_penalty,
            "median_5s": float(median_5s) if median_5s else None,
            "median_30s": float(median_30s) if median_30s else None,
            "median_id": current_median["median_id"]
        }

    async def _insert_features(self, conn, features):
        """Insert features into database"""
        await conn.execute("""
            INSERT INTO features
            (timestamp, symbol, median, slope, z_slope, volume, z_volume,
             volatility_penalty, median_5s, median_30s, median_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            ON CONFLICT DO NOTHING
        """, features["timestamp"], features["symbol"], features["median"],
            features["slope"], features["z_slope"], features["volume"],
            features["z_volume"], features["volatility_penalty"],
            features["median_5s"], features["median_30s"], features["median_id"])

    def get_stats(self):
        uptime = (datetime.utcnow() - self.start_time).total_seconds()
        return {
            "status": "healthy",
            "uptime_seconds": round(uptime, 1),
            "features_calculated_total": self.features_calculated,
            "last_processed": self.last_processed_time.isoformat() if self.last_processed_time else None
        }

    async def start(self):
        logger.info("Starting features worker...")
        await self.connect()
        await self.process_features()

    async def stop(self):
        logger.info("Stopping features worker...")
        self.shutdown = True
        await self.close()

worker = FeaturesWorker()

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
