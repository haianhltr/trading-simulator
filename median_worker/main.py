import asyncio
import logging
import signal
import sys
from datetime import datetime, timedelta
from typing import Dict, List
from aiohttp import web
import asyncpg
from heapq import heappush, heappop
from collections import deque
import json

from config import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD,
    K_WINDOWS, POLL_INTERVAL_MS, HEALTH_PORT
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "component": "median_worker", "message": "%(message)s"}',
    datefmt='%Y-%m-%dT%H:%M:%S'
)

logger = logging.getLogger(__name__)

class RollingMedian:
    """Two-heap algorithm for efficient rolling median calculation"""

    def __init__(self, window_size: int):
        self.window_size = window_size
        self.window = deque(maxlen=window_size)
        self.max_heap = []  # Lower half (negated for max behavior)
        self.min_heap = []  # Upper half
        self.deleted = {}   # Track deleted values for lazy deletion

    def add(self, value: float):
        """Add a new value and return the median"""
        # Add to window
        if len(self.window) == self.window_size:
            # Remove oldest value
            old_value = self.window[0]
            self._mark_deleted(old_value)

        self.window.append(value)

        # Add to appropriate heap
        if not self.max_heap or value <= -self.max_heap[0]:
            heappush(self.max_heap, -value)
        else:
            heappush(self.min_heap, value)

        # Clean and rebalance heaps
        self._clean_heaps()
        self._rebalance()

    def get_median(self) -> float:
        """Get current median value"""
        if not self.window:
            return 0.0

        self._clean_heaps()

        if len(self.max_heap) > len(self.min_heap):
            return -self.max_heap[0]
        elif len(self.min_heap) > len(self.max_heap):
            return self.min_heap[0]
        else:
            return (-self.max_heap[0] + self.min_heap[0]) / 2.0

    def _mark_deleted(self, value: float):
        """Mark value for lazy deletion"""
        self.deleted[value] = self.deleted.get(value, 0) + 1

    def _clean_heaps(self):
        """Remove deleted values from heap tops"""
        # Clean max heap
        while self.max_heap and -self.max_heap[0] in self.deleted:
            val = -heappop(self.max_heap)
            self.deleted[val] -= 1
            if self.deleted[val] == 0:
                del self.deleted[val]

        # Clean min heap
        while self.min_heap and self.min_heap[0] in self.deleted:
            val = heappop(self.min_heap)
            self.deleted[val] -= 1
            if self.deleted[val] == 0:
                del self.deleted[val]

    def _rebalance(self):
        """Rebalance heaps to maintain size property"""
        self._clean_heaps()

        # Max heap should have equal or 1 more element than min heap
        if len(self.max_heap) > len(self.min_heap) + 1:
            heappush(self.min_heap, -heappop(self.max_heap))
        elif len(self.min_heap) > len(self.max_heap):
            heappush(self.max_heap, -heappop(self.min_heap))

class MedianWorker:
    def __init__(self):
        self.pool = None
        self.shutdown = False
        self.medians = {k: RollingMedian(k) for k in K_WINDOWS}
        self.last_processed_time = {}

        # Statistics
        self.medians_calculated = 0
        self.start_time = datetime.utcnow()

    async def connect(self):
        """Create database connection pool"""
        try:
            self.pool = await asyncpg.create_pool(
                host=DB_HOST,
                port=DB_PORT,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD,
                min_size=2,
                max_size=10
            )
            logger.info("Database connection pool created")

            # Initialize from existing data
            await self._initialize_medians()

        except Exception as e:
            logger.error(f"Failed to create database pool: {e}")
            raise

    async def close(self):
        """Close database connection"""
        if self.pool:
            await self.pool.close()
            logger.info("Database connection pool closed")

    async def _initialize_medians(self):
        """Load recent bars to rebuild median state"""
        async with self.pool.acquire() as conn:
            # Get last median timestamps for each window
            for k in K_WINDOWS:
                table_name = f"median_series_{k}s"
                last_time = await conn.fetchval(
                    f"""
                    SELECT MAX(timestamp) FROM {table_name}
                    WHERE symbol = 'BTC-USD'
                    """
                )

                if last_time:
                    self.last_processed_time[k] = last_time
                    # Load recent bars to rebuild state
                    bars = await conn.fetch(
                        """
                        SELECT bar_id, close FROM bars_1s
                        WHERE symbol = 'BTC-USD'
                          AND bar_time > $1
                        ORDER BY bar_time ASC
                        LIMIT $2
                        """,
                        last_time - timedelta(seconds=k),
                        k
                    )

                    # Rebuild median state
                    for bar in bars:
                        self.medians[k].add(float(bar["close"]))

                    logger.info(f"Initialized {k}s median with {len(bars)} bars")
                else:
                    # Start from oldest bar
                    oldest_bar = await conn.fetchval(
                        """
                        SELECT MIN(bar_time) FROM bars_1s
                        WHERE symbol = 'BTC-USD'
                        """
                    )
                    if oldest_bar:
                        self.last_processed_time[k] = oldest_bar - timedelta(seconds=1)

    async def process_medians(self):
        """Main processing loop"""
        while not self.shutdown:
            try:
                async with self.pool.acquire() as conn:
                    # Process each k-window
                    for k in K_WINDOWS:
                        await self._process_window(conn, k)

                await asyncio.sleep(POLL_INTERVAL_MS / 1000.0)

            except Exception as e:
                logger.error(f"Error processing medians: {e}")
                await asyncio.sleep(1)

    async def _process_window(self, conn, k: int):
        """Process median for specific k-window"""
        last_time = self.last_processed_time.get(k)
        if not last_time:
            return

        # Fetch new bars since last processed
        bars = await conn.fetch(
            """
            SELECT bar_id, bar_time, close FROM bars_1s
            WHERE symbol = 'BTC-USD'
              AND bar_time > $1
            ORDER BY bar_time ASC
            LIMIT 100
            """,
            last_time
        )

        if not bars:
            return

        for bar in bars:
            # Add to rolling median
            self.medians[k].add(float(bar["close"]))

            # Get median value
            median_value = self.medians[k].get_median()

            # Get last k bar IDs for provenance
            bar_ids = await conn.fetch(
                """
                SELECT bar_id FROM bars_1s
                WHERE symbol = 'BTC-USD'
                  AND bar_time <= $1
                ORDER BY bar_time DESC
                LIMIT $2
                """,
                bar["bar_time"],
                k
            )

            bar_id_list = [row["bar_id"] for row in bar_ids]

            # Insert median
            table_name = f"median_series_{k}s"
            await conn.execute(
                f"""
                INSERT INTO {table_name}
                (symbol, timestamp, median_value, window_size, bar_ids)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT DO NOTHING
                """,
                "BTC-USD",
                bar["bar_time"],
                median_value,
                k,
                bar_id_list
            )

            self.last_processed_time[k] = bar["bar_time"]
            self.medians_calculated += 1

            logger.debug(f"Calculated {k}s median for {bar['bar_time']}: {median_value:.2f}")

    def get_stats(self) -> Dict:
        """Get worker statistics"""
        uptime = (datetime.utcnow() - self.start_time).total_seconds()

        return {
            "status": "healthy",
            "uptime_seconds": round(uptime, 1),
            "medians_calculated_total": self.medians_calculated,
            "k_windows": K_WINDOWS,
            "heap_sizes": {
                f"{k}s": len(self.medians[k].window) for k in K_WINDOWS
            },
            "pool_size": self.pool.get_size() if self.pool else 0
        }

    async def start(self):
        """Start the worker"""
        logger.info("Starting median worker...")
        await self.connect()
        await self.process_medians()

    async def stop(self):
        """Stop the worker"""
        logger.info("Stopping median worker...")
        self.shutdown = True
        await self.close()

# Global worker instance
worker = MedianWorker()

# Health check handlers
async def health_handler(request):
    """Health check endpoint"""
    stats = worker.get_stats()
    return web.json_response(stats)

async def metrics_handler(request):
    """Prometheus metrics endpoint"""
    stats = worker.get_stats()

    metrics = []
    metrics.append(f'# HELP medians_calculated_total Total number of medians calculated')
    metrics.append(f'# TYPE medians_calculated_total counter')
    metrics.append(f'medians_calculated_total {stats["medians_calculated_total"]}')

    for k in K_WINDOWS:
        metrics.append(f'# HELP heap_size_{k}s Size of {k}s median heap')
        metrics.append(f'# TYPE heap_size_{k}s gauge')
        metrics.append(f'heap_size_{k}s {stats["heap_sizes"][f"{k}s"]}')

    return web.Response(text='\n'.join(metrics), content_type='text/plain')

async def start_health_server():
    """Start health check HTTP server"""
    app = web.Application()
    app.router.add_get('/health', health_handler)
    app.router.add_get('/metrics', metrics_handler)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, '0.0.0.0', HEALTH_PORT)
    await site.start()

    logger.info(f"Health check server running on port {HEALTH_PORT}")
    return runner

async def main():
    """Main entry point"""
    health_runner = await start_health_server()

    try:
        await worker.start()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
    except Exception as e:
        logger.error(f"Worker failed: {e}")
    finally:
        await worker.stop()
        await health_runner.cleanup()

def signal_handler(sig, frame):
    """Handle shutdown signals"""
    logger.info(f"Received signal {sig}")
    sys.exit(0)

if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutting down...")