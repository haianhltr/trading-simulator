import os

# Database configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "trading_signals")
DB_USER = os.getenv("DB_USER", "analytics_role")
DB_PASSWORD = os.getenv("DB_PASSWORD", "analytics_pass")

# Thresholds
THRESHOLD_STRONG_BUY = float(os.getenv("THRESHOLD_STRONG", "2.0"))
THRESHOLD_MEDIUM_BUY = float(os.getenv("THRESHOLD_MEDIUM", "1.0"))
THRESHOLD_WEAK_BUY = float(os.getenv("THRESHOLD_WEAK", "0.5"))
THRESHOLD_STRONG_SELL = float(os.getenv("THRESHOLD_STRONG_SELL", "-2.0"))
THRESHOLD_MEDIUM_SELL = float(os.getenv("THRESHOLD_MEDIUM_SELL", "-1.0"))
THRESHOLD_WEAK_SELL = float(os.getenv("THRESHOLD_WEAK_SELL", "-0.5"))

# Cooldown
COOLDOWN_SECONDS = int(os.getenv("COOLDOWN_SECONDS", "5"))
MIN_TIME_SAME_DIRECTION_S = int(os.getenv("MIN_TIME_SAME_DIRECTION_S", "2"))
POLL_INTERVAL_MS = int(os.getenv("POLL_INTERVAL_MS", "100"))

# Health check port
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8006"))