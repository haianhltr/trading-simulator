import asyncio
import logging
import signal
import sys
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional
from aiohttp import web
import asyncpg

from config import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD,
    POLL_INTERVAL_MS, BAR_INTERVAL_S, CATCHUP_MODE,
    MAX_CATCHUP_HOURS, HEALTH_PORT
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "component": "bar_aggregator", "message": "%(message)s"}',
    datefmt='%Y-%m-%dT%H:%M:%S'
)

logger = logging.getLogger(__name__)

class BarAggregator:
    def __init__(self):
        self.pool = None
        self.last_processed_time = None
        self.shutdown = False

        # Statistics
        self.bars_created = 0
        self.start_time = datetime.now(timezone.utc)
        self.last_bar_time = None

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

            # Get last processed time
            await self._get_last_processed_time()

        except Exception as e:
            logger.error(f"Failed to create database pool: {e}")
            raise

    async def close(self):
        """Close database connection"""
        if self.pool:
            await self.pool.close()
            logger.info("Database connection pool closed")

    async def _get_last_processed_time(self):
        """Get the last bar time from database"""
        async with self.pool.acquire() as conn:
            result = await conn.fetchval(
                """
                SELECT MAX(bar_time) FROM bars_1s
                WHERE symbol = 'BTC-USD'
                """
            )

            if result:
                self.last_processed_time = result
                logger.info(f"Resuming from last bar time: {self.last_processed_time}")
            else:
                # Start from oldest trade if no bars exist
                oldest_trade = await conn.fetchval(
                    """
                    SELECT MIN(trade_time) FROM trades_norm
                    WHERE symbol = 'BTC-USD'
                    """
                )

                if oldest_trade:
                    # Floor to second boundary
                    self.last_processed_time = oldest_trade.replace(microsecond=0) - timedelta(seconds=1)
                    logger.info(f"Starting from oldest trade: {self.last_processed_time}")
                else:
                    # No trades yet, start from now
                    self.last_processed_time = datetime.now(timezone.utc).replace(microsecond=0)
                    logger.info("No trades found, starting from current time")

    async def process_bars(self):
        """Main processing loop"""
        while not self.shutdown:
            try:
                # Calculate next bar window
                start_time = self.last_processed_time + timedelta(seconds=1)
                end_time = start_time + timedelta(seconds=BAR_INTERVAL_S)

                # Check if we're too far behind (catchup mode)
                now = datetime.now(timezone.utc)
                if CATCHUP_MODE and (now - end_time).total_seconds() > 60:
                    # Process multiple bars in catchup mode
                    max_catchup_time = now - timedelta(hours=MAX_CATCHUP_HOURS)
                    if start_time < max_catchup_time:
                        start_time = max_catchup_time
                        logger.info(f"Catchup mode: jumping to {start_time}")

                # Don't process future bars
                if end_time > now:
                    await asyncio.sleep(POLL_INTERVAL_MS / 1000.0)
                    continue

                # Fetch trades in window
                trades = await self._fetch_trades(start_time, end_time)

                if trades:
                    # Create bar from trades
                    bar = self._create_bar(trades, start_time)
                    await self._insert_bar(bar)

                    self.bars_created += 1
                    self.last_bar_time = start_time
                    logger.debug(f"Created bar for {start_time}: {len(trades)} trades")

                # Update last processed time
                self.last_processed_time = start_time

                # Small delay between processing
                await asyncio.sleep(POLL_INTERVAL_MS / 1000.0)

            except Exception as e:
                logger.error(f"Error processing bars: {e}")
                await asyncio.sleep(1)  # Back off on error

    async def _fetch_trades(self, start_time: datetime, end_time: datetime) -> List[Dict]:
        """Fetch trades in time window"""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT event_id, symbol, exchange, price, volume, trade_time
                FROM trades_norm
                WHERE symbol = 'BTC-USD'
                  AND trade_time >= $1
                  AND trade_time < $2
                ORDER BY trade_time ASC
                """,
                start_time,
                end_time
            )

            return [dict(row) for row in rows]

    def _create_bar(self, trades: List[Dict], bar_time: datetime) -> Dict:
        """Create OHLCV bar from trades"""
        prices = [float(t["price"]) for t in trades]
        volumes = [float(t["volume"]) for t in trades]

        return {
            "symbol": trades[0]["symbol"],
            "exchange": trades[0]["exchange"],
            "bar_time": bar_time,
            "open": prices[0],
            "high": max(prices),
            "low": min(prices),
            "close": prices[-1],
            "volume": sum(volumes),
            "trade_count": len(trades)
        }

    async def _insert_bar(self, bar: Dict):
        """Insert bar into database"""
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO bars_1s
                (symbol, exchange, bar_time, open, high, low, close, volume, trade_count)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                ON CONFLICT (symbol, bar_time) DO NOTHING
                """,
                bar["symbol"],
                bar["exchange"],
                bar["bar_time"],
                bar["open"],
                bar["high"],
                bar["low"],
                bar["close"],
                bar["volume"],
                bar["trade_count"]
            )

    def get_stats(self) -> Dict:
        """Get aggregator statistics"""
        uptime = (datetime.now(timezone.utc) - self.start_time).total_seconds()

        lag = None
        if self.last_bar_time:
            lag = (datetime.now(timezone.utc) - self.last_bar_time).total_seconds()

        return {
            "status": "healthy" if lag is None or lag < 10 else "degraded",
            "uptime_seconds": round(uptime, 1),
            "bars_created_total": self.bars_created,
            "last_processed_timestamp": self.last_processed_time.isoformat() if self.last_processed_time else None,
            "last_bar_time": self.last_bar_time.isoformat() if self.last_bar_time else None,
            "lag_seconds": round(lag, 1) if lag else None,
            "pool_size": self.pool.get_size() if self.pool else 0
        }

    async def start(self):
        """Start the aggregator"""
        logger.info("Starting bar aggregator...")
        await self.connect()
        await self.process_bars()

    async def stop(self):
        """Stop the aggregator"""
        logger.info("Stopping bar aggregator...")
        self.shutdown = True
        await self.close()

# Global aggregator instance
aggregator = BarAggregator()

# Health check handlers
async def health_handler(request):
    """Health check endpoint"""
    stats = aggregator.get_stats()
    status = 200 if stats["status"] == "healthy" else 503
    return web.json_response(stats, status=status)

async def metrics_handler(request):
    """Prometheus metrics endpoint"""
    stats = aggregator.get_stats()

    metrics = []
    metrics.append(f'# HELP bars_created_total Total number of bars created')
    metrics.append(f'# TYPE bars_created_total counter')
    metrics.append(f'bars_created_total {stats["bars_created_total"]}')

    if stats["lag_seconds"] is not None:
        metrics.append(f'# HELP bar_aggregation_lag_seconds Current lag in bar aggregation')
        metrics.append(f'# TYPE bar_aggregation_lag_seconds gauge')
        metrics.append(f'bar_aggregation_lag_seconds {stats["lag_seconds"]}')

    if stats["last_processed_timestamp"]:
        metrics.append(f'# HELP last_processed_timestamp Unix timestamp of last processed bar')
        metrics.append(f'# TYPE last_processed_timestamp gauge')
        last_ts = datetime.fromisoformat(stats["last_processed_timestamp"]).timestamp()
        metrics.append(f'last_processed_timestamp {last_ts}')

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
    # Start health check server
    health_runner = await start_health_server()

    # Start aggregator
    try:
        await aggregator.start()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
    except Exception as e:
        logger.error(f"Aggregator failed: {e}")
    finally:
        await aggregator.stop()
        await health_runner.cleanup()

def signal_handler(sig, frame):
    """Handle shutdown signals"""
    logger.info(f"Received signal {sig}")
    sys.exit(0)

if __name__ == "__main__":
    # Register signal handlers
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    # Run main loop
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutting down...")