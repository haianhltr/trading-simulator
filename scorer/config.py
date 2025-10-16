import os

# Database configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "trading_signals")
DB_USER = os.getenv("DB_USER", "analytics_role")
DB_PASSWORD = os.getenv("DB_PASSWORD", "analytics_pass")

# Scoring weights
WEIGHT_Z_SLOPE = float(os.getenv("WEIGHT_Z_SLOPE", "1.0"))
WEIGHT_Z_VOLUME = float(os.getenv("WEIGHT_Z_VOLUME", "0.3"))
WEIGHT_VOLATILITY = float(os.getenv("WEIGHT_VOLATILITY", "0.5"))
POLL_INTERVAL_MS = int(os.getenv("POLL_INTERVAL_MS", "100"))

# Health check port
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8005"))