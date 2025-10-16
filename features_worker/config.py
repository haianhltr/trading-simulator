import os

# Database configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "trading_signals")
DB_USER = os.getenv("DB_USER", "analytics_role")
DB_PASSWORD = os.getenv("DB_PASSWORD", "analytics_pass")

# Processing configuration
PRIMARY_K_WINDOW = int(os.getenv("PRIMARY_K_WINDOW", "10"))
SLOPE_LOOKBACK = int(os.getenv("SLOPE_LOOKBACK", "30"))
VOLUME_LOOKBACK = int(os.getenv("VOLUME_LOOKBACK", "30"))
MIN_DATA_POINTS = int(os.getenv("MIN_DATA_POINTS", "10"))
POLL_INTERVAL_MS = int(os.getenv("POLL_INTERVAL_MS", "100"))

# Health check port
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8004"))