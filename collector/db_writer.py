import asyncpg
import json
import logging
from typing import List, Dict
from datetime import datetime
from dateutil.parser import parse as parse_datetime

from config import DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD

logger = logging.getLogger(__name__)

class DatabaseWriter:
    def __init__(self):
        self.pool = None
        self.duplicate_count = 0
        self.write_count = 0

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
        except Exception as e:
            logger.error(f"Failed to create database pool: {e}")
            raise

    async def close(self):
        """Close database connection pool"""
        if self.pool:
            await self.pool.close()
            logger.info("Database connection pool closed")

    async def write_batch(self, ticks: List[Dict]) -> int:
        """Write batch of ticks to database"""
        if not ticks:
            return 0

        written_count = 0

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                for tick in ticks:
                    success = await self._write_single_tick(conn, tick)
                    if success:
                        written_count += 1

        self.write_count += written_count
        return written_count

    async def _write_single_tick(self, conn, tick: Dict) -> bool:
        """Write single tick to both raw and normalized tables"""
        try:
            event_id = tick["event_id"]

            # Check for duplicate
            exists = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM trades_raw WHERE event_id = $1)",
                event_id
            )

            if exists:
                self.duplicate_count += 1
                logger.debug(f"Duplicate event_id: {event_id}")
                return False

            # Insert into trades_raw
            await conn.execute(
                """
                INSERT INTO trades_raw (event_id, payload)
                VALUES ($1, $2)
                """,
                event_id,
                json.dumps(tick)
            )

            # Insert into trades_norm
            trade_time = parse_datetime(tick["trade_time"])

            await conn.execute(
                """
                INSERT INTO trades_norm
                (event_id, symbol, exchange, price, volume, trade_time, seq_num)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                """,
                event_id,
                tick["symbol"],
                tick["exchange"],
                float(tick["price"]),
                float(tick["volume"]),
                trade_time,
                tick.get("seq_num")
            )

            return True

        except Exception as e:
            logger.error(f"Error writing tick: {e}, tick: {tick}")
            return False

    def get_stats(self) -> Dict:
        """Get writer statistics"""
        return {
            "writes_total": self.write_count,
            "duplicates_total": self.duplicate_count,
            "pool_size": self.pool.get_size() if self.pool else 0,
            "pool_free": self.pool.get_idle_size() if self.pool else 0
        }