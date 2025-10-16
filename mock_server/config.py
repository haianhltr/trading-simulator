import os
from enum import Enum

class GeneratorMode(Enum):
    RANDOM_WALK = "random_walk"
    SCRIPTED = "scripted"
    REPLAY = "replay"

# Configuration from environment variables
TICK_RATE = int(os.getenv("TICK_RATE", "10"))
BUFFER_SIZE = int(os.getenv("BUFFER_SIZE", "1000"))
INITIAL_PRICE = float(os.getenv("INITIAL_PRICE", "50000.0"))
VOLATILITY = float(os.getenv("VOLATILITY", "0.02"))
DRIFT = float(os.getenv("DRIFT", "0.0001"))

# Random walk parameters
RANDOM_WALK_CONFIG = {
    "initial_price": INITIAL_PRICE,
    "volatility": VOLATILITY,
    "drift": DRIFT,
    "tick_interval_ms": 1000 // TICK_RATE
}