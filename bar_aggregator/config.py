import os

# Database configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "trading_signals")
DB_USER = os.getenv("DB_USER", "analytics_role")
DB_PASSWORD = os.getenv("DB_PASSWORD", "analytics_pass")

# Processing configuration
POLL_INTERVAL_MS = int(os.getenv("POLL_INTERVAL_MS", "100"))
BAR_INTERVAL_S = int(os.getenv("BAR_INTERVAL_S", "1"))
CATCHUP_MODE = os.getenv("CATCHUP_MODE", "true").lower() == "true"
MAX_CATCHUP_HOURS = int(os.getenv("MAX_CATCHUP_HOURS", "24"))

# Health check port
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8002"))