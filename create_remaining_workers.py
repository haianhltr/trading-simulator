#!/usr/bin/env python3
"""
Script to create remaining worker implementations for the trading signal system.
This generates the boilerplate for median_worker, features_worker, scorer, executor, and api_ui.
"""

import os

# Median Worker implementation
def create_median_worker():
    os.makedirs("median_worker", exist_ok=True)

    # requirements.txt
    with open("median_worker/requirements.txt", "w") as f:
        f.write("""asyncpg==0.29.0
aiohttp==3.9.1
numpy==1.26.2""")

    # Dockerfile
    with open("median_worker/Dockerfile", "w") as f:
        f.write("""FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8003

CMD ["python", "main.py"]""")

    # config.py
    with open("median_worker/config.py", "w") as f:
        f.write("""import os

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
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8003"))""")

# Features Worker
def create_features_worker():
    os.makedirs("features_worker", exist_ok=True)

    with open("features_worker/requirements.txt", "w") as f:
        f.write("""asyncpg==0.29.0
aiohttp==3.9.1
numpy==1.26.2""")

    with open("features_worker/Dockerfile", "w") as f:
        f.write("""FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8004

CMD ["python", "main.py"]""")

    with open("features_worker/config.py", "w") as f:
        f.write("""import os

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
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8004"))""")

# Scorer
def create_scorer():
    os.makedirs("scorer", exist_ok=True)

    with open("scorer/requirements.txt", "w") as f:
        f.write("""asyncpg==0.29.0
aiohttp==3.9.1""")

    with open("scorer/Dockerfile", "w") as f:
        f.write("""FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8005

CMD ["python", "main.py"]""")

    with open("scorer/config.py", "w") as f:
        f.write("""import os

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
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8005"))""")

# Executor
def create_executor():
    os.makedirs("executor", exist_ok=True)

    with open("executor/requirements.txt", "w") as f:
        f.write("""asyncpg==0.29.0
aiohttp==3.9.1""")

    with open("executor/Dockerfile", "w") as f:
        f.write("""FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8006

CMD ["python", "main.py"]""")

    with open("executor/config.py", "w") as f:
        f.write("""import os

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
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8006"))""")

# API/UI
def create_api_ui():
    os.makedirs("api_ui", exist_ok=True)

    with open("api_ui/requirements.txt", "w") as f:
        f.write("""fastapi==0.104.1
uvicorn[standard]==0.24.0
asyncpg==0.29.0
jinja2==3.1.2""")

    with open("api_ui/Dockerfile", "w") as f:
        f.write("""FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8080

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]""")

if __name__ == "__main__":
    print("Creating remaining worker directories and configs...")
    create_median_worker()
    create_features_worker()
    create_scorer()
    create_executor()
    create_api_ui()
    print("Done! Worker skeleton files created.")
    print("\nNext step: Implement the main.py files for each worker")