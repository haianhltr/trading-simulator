import os

# Database configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "trading_signals")
DB_USER = os.getenv("DB_USER", "analytics_role")
DB_PASSWORD = os.getenv("DB_PASSWORD", "analytics_pass")

# Processing configuration
K_WINDOWS = [int(x) for x in os.getenv("K_WINDOWS", "5,10,30,60").split(",")]
POLL_INTERVAL_MS = int(os.getenv("POLL_INTERVAL_MS", "100"))

# Health check port
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8003"))