import asyncio
import logging
import signal
import sys
from collections import deque
from datetime import datetime
from typing import Dict
from aiohttp import web

from ws_client import WebSocketClient
from db_writer import DatabaseWriter
from validator import validate_tick
from config import (
    BATCH_SIZE, BATCH_TIMEOUT_MS, BUFFER_SIZE,
    BACKPRESSURE_STRATEGY, HEALTH_PORT
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "component": "collector", "module": "%(name)s", "message": "%(message)s"}',
    datefmt='%Y-%m-%dT%H:%M:%S',
    force=True
)

logger = logging.getLogger(__name__)

class CollectorWorker:
    def __init__(self):
        self.buffer = deque(maxlen=BUFFER_SIZE)
        self.db_writer = DatabaseWriter()
        self.ws_client = WebSocketClient(self.on_tick_received)

        # Statistics
        self.ticks_received = 0
        self.ticks_valid = 0
        self.ticks_invalid = 0
        self.start_time = datetime.utcnow()

        # Batch processing
        self.batch = []
        self.last_flush_time = datetime.utcnow()

        # Shutdown flag
        self.shutdown = False

    async def on_tick_received(self, tick: Dict):
        """Handle incoming tick from WebSocket"""
        self.ticks_received += 1

        # Validate tick
        if not validate_tick(tick):
            self.ticks_invalid += 1
            logger.warning(f"Invalid tick received: {tick}")
            return

        self.ticks_valid += 1

        # Handle backpressure
        if len(self.buffer) >= BUFFER_SIZE:
            if BACKPRESSURE_STRATEGY == "drop_oldest":
                self.buffer.popleft()
                logger.warning("Buffer full, dropping oldest tick")
            else:
                logger.error("Buffer full, dropping new tick")
                return

        # Add to buffer
        self.buffer.append(tick)
        self.batch.append(tick)

        # Check if batch should be flushed
        if len(self.batch) >= BATCH_SIZE:
            await self.flush_batch()

    async def flush_batch(self):
        """Flush current batch to database"""
        if not self.batch:
            return

        try:
            written = await self.db_writer.write_batch(self.batch)
            logger.info(f"Flushed batch of {written}/{len(self.batch)} ticks")
            self.batch.clear()
            self.last_flush_time = datetime.utcnow()

        except Exception as e:
            logger.error(f"Failed to flush batch: {e}")
            # Keep batch for retry

    async def batch_timeout_handler(self):
        """Periodically flush batch based on timeout"""
        while not self.shutdown:
            await asyncio.sleep(BATCH_TIMEOUT_MS / 1000.0)

            # Check if timeout exceeded
            time_since_flush = (datetime.utcnow() - self.last_flush_time).total_seconds() * 1000
            if time_since_flush >= BATCH_TIMEOUT_MS and self.batch:
                await self.flush_batch()

    async def start(self):
        """Start the collector worker"""
        logger.info("Starting collector worker...")

        # Connect to database
        await self.db_writer.connect()

        # Start batch timeout handler
        asyncio.create_task(self.batch_timeout_handler())

        # Start WebSocket connection
        await self.ws_client.connect()

    async def stop(self):
        """Stop the collector worker"""
        logger.info("Stopping collector worker...")
        self.shutdown = True

        # Flush remaining batch
        if self.batch:
            await self.flush_batch()

        # Close database connection
        await self.db_writer.close()

    def get_stats(self) -> Dict:
        """Get collector statistics"""
        uptime = (datetime.utcnow() - self.start_time).total_seconds()

        return {
            "status": "healthy" if self.ws_client.connected else "degraded",
            "uptime_seconds": round(uptime, 1),
            "ticks_received_total": self.ticks_received,
            "ticks_valid_total": self.ticks_valid,
            "ticks_invalid_total": self.ticks_invalid,
            "duplicate_events_total": self.db_writer.duplicate_count,
            "buffer_depth": len(self.buffer),
            "batch_size": len(self.batch),
            "ws_connected": self.ws_client.connected,
            "ws_reconnects_total": self.ws_client.reconnect_count,
            **self.db_writer.get_stats()
        }

# Global worker instance
worker = CollectorWorker()

# Health check endpoint
async def health_handler(request):
    """Health check endpoint"""
    stats = worker.get_stats()
    status = 200 if stats["status"] == "healthy" else 503
    return web.json_response(stats, status=status)

async def metrics_handler(request):
    """Prometheus metrics endpoint"""
    stats = worker.get_stats()

    metrics = []
    metrics.append(f'# HELP ticks_received_total Total number of ticks received')
    metrics.append(f'# TYPE ticks_received_total counter')
    metrics.append(f'ticks_received_total {stats["ticks_received_total"]}')

    metrics.append(f'# HELP ticks_valid_total Total number of valid ticks')
    metrics.append(f'# TYPE ticks_valid_total counter')
    metrics.append(f'ticks_valid_total {stats["ticks_valid_total"]}')

    metrics.append(f'# HELP ticks_invalid_total Total number of invalid ticks')
    metrics.append(f'# TYPE ticks_invalid_total counter')
    metrics.append(f'ticks_invalid_total {stats["ticks_invalid_total"]}')

    metrics.append(f'# HELP duplicate_events_total Total number of duplicate events')
    metrics.append(f'# TYPE duplicate_events_total counter')
    metrics.append(f'duplicate_events_total {stats["duplicate_events_total"]}')

    metrics.append(f'# HELP ws_reconnects_total Total number of WebSocket reconnections')
    metrics.append(f'# TYPE ws_reconnects_total counter')
    metrics.append(f'ws_reconnects_total {stats["ws_reconnects_total"]}')

    metrics.append(f'# HELP ws_connected WebSocket connection status')
    metrics.append(f'# TYPE ws_connected gauge')
    metrics.append(f'ws_connected {1 if stats["ws_connected"] else 0}')

    metrics.append(f'# HELP buffer_depth Current buffer depth')
    metrics.append(f'# TYPE buffer_depth gauge')
    metrics.append(f'buffer_depth {stats["buffer_depth"]}')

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

    # Start collector worker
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
    # Register signal handlers
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    # Run main loop
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutting down...")