from datetime import datetime, timedelta
from typing import Dict
from dateutil.parser import parse as parse_datetime
import logging

logger = logging.getLogger(__name__)

def validate_tick(tick: Dict) -> bool:
    """Validate incoming tick data"""
    required_fields = ["event_id", "symbol", "exchange",
                      "price", "volume", "trade_time"]
    
    # Check required fields
    if not all(field in tick for field in required_fields):
        missing = [f for f in required_fields if f not in tick]
        logger.warning(f"Missing required fields: {missing}")
        return False

    try:
        # Validate price
        price = tick["price"]
        if not isinstance(price, (int, float)):
            logger.warning(f"Price wrong type: {type(price)}, value={price}")
            return False
        if price <= 0 or price > 1_000_000:
            logger.warning(f"Price out of range: {price}")
            return False

        # Validate volume
        volume = tick["volume"]
        if not isinstance(volume, (int, float)):
            logger.warning(f"Volume wrong type: {type(volume)}, value={volume}")
            return False
        if volume <= 0 or volume > 100:
            logger.warning(f"Volume out of range: {volume} (must be > 0 and <= 100)")
            return False

        # Basic trade time validation - just check it can be parsed
        # Don't be too strict about timing since this is a mock system
        trade_time = parse_datetime(tick["trade_time"])

        return True

    except (ValueError, TypeError, KeyError) as e:
        logger.warning(f"Exception in validator: {e}")
        return False