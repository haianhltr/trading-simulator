#!/usr/bin/env python3
"""Generate main.py implementations for remaining workers"""

import os

# Features Worker implementation
FEATURES_WORKER_MAIN = '''import asyncio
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
'''

# Scorer Worker implementation
SCORER_WORKER_MAIN = '''import asyncio
import logging
import signal
import sys
from datetime import datetime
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
'''

# Executor Worker implementation
EXECUTOR_WORKER_MAIN = '''import asyncio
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
'''

def write_worker_files():
    # Write Features Worker
    with open("features_worker/main.py", "w") as f:
        f.write(FEATURES_WORKER_MAIN)
    print("Created features_worker/main.py")

    # Write Scorer Worker
    with open("scorer/main.py", "w") as f:
        f.write(SCORER_WORKER_MAIN)
    print("Created scorer/main.py")

    # Write Executor Worker
    with open("executor/main.py", "w") as f:
        f.write(EXECUTOR_WORKER_MAIN)
    print("Created executor/main.py")

if __name__ == "__main__":
    print("Implementing remaining workers...")
    write_worker_files()
    print("\nAll worker implementations created!")
    print("\nNext: Implement API/UI server for Phase 4")