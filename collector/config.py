import os

# WebSocket configuration
MOCK_WS_URL = os.getenv("MOCK_WS_URL", "ws://localhost:8000/ws")
RECONNECT_BASE_DELAY_S = int(os.getenv("RECONNECT_BASE_DELAY_S", "1"))
RECONNECT_MAX_DELAY_S = int(os.getenv("RECONNECT_MAX_DELAY_S", "60"))

# Database configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "trading_signals")
DB_USER = os.getenv("DB_USER", "collector_role")
DB_PASSWORD = os.getenv("DB_PASSWORD", "collector_pass")

# Batching configuration
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
BATCH_TIMEOUT_MS = int(os.getenv("BATCH_TIMEOUT_MS", "100"))
BUFFER_SIZE = int(os.getenv("BUFFER_SIZE", "10000"))
BACKPRESSURE_STRATEGY = os.getenv("BACKPRESSURE_STRATEGY", "drop_oldest")

# Health check port
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8001"))