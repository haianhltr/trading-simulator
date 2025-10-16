# System Build Specification & Test Plan

**Project**: Real-Time Trading Signal System  
**Target**: Another agent/developer to implement  
**Tech Stack**: Python, PostgreSQL + TimescaleDB, Docker Compose

---

## 📋 Table of Contents

1. [System Architecture](#system-architecture)
2. [Component Specifications](#component-specifications)
3. [Database Schema](#database-schema)
4. [API Contracts](#api-contracts)
5. [Implementation Order](#implementation-order)
6. [Test Cases](#test-cases)
7. [Acceptance Criteria](#acceptance-criteria)

---

## System Architecture

### High-Level Diagram

```
┌─────────────────────────────────────────────────────────────┐
│                     MOCK MARKET SERVER                       │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐   │
│  │   HTTP   │  │   SSE    │  │    WS    │  │  Control │   │
│  │ /trades  │  │ /stream  │  │ /ws      │  │   API    │   │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘   │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                    MAIN TRADING SYSTEM                       │
│                                                              │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐             │
│  │Collector │───▶│  Bar Agg │───▶│  Median  │             │
│  │  Worker  │    │  Worker  │    │  Worker  │             │
│  └──────────┘    └──────────┘    └──────────┘             │
│       │                                │                    │
│       ▼                                ▼                    │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐             │
│  │   Raw    │    │ Features │───▶│  Scorer  │             │
│  │ Storage  │    │  Worker  │    │  Worker  │             │
│  └──────────┘    └──────────┘    └──────────┘             │
│                                        │                    │
│                                        ▼                    │
│                                   ┌──────────┐             │
│                                   │ Executor │             │
│                                   │  Worker  │             │
│                                   └──────────┘             │
│                                        │                    │
└────────────────────────────────────────┼────────────────────┘
                                         ▼
                                   PostgreSQL
                                  (TimescaleDB)
```

---

## Component Specifications

### 1. Mock Market Server

**Purpose**: Simulate cryptocurrency exchange feed

**Language**: Python 3.11+  
**Framework**: FastAPI  
**Port**: 8000

#### Features Required

##### 1.1 Price Generation Modes

```python
class GeneratorMode(Enum):
    RANDOM_WALK = "random_walk"      # Geometric Brownian Motion
    SCRIPTED = "scripted"            # Pre-defined scenarios
    REPLAY = "replay"                # Historical data replay
```

**Random Walk Parameters**:
```python
{
    "initial_price": 50000.0,
    "volatility": 0.02,           # 2% std dev per tick
    "drift": 0.0001,              # Slight upward bias
    "tick_interval_ms": 100       # 10 ticks/second
}
```

##### 1.2 Tick Format

```json
{
    "event_id": "550e8400-e29b-41d4-a716-446655440000",
    "symbol": "BTC-USD",
    "exchange": "MOCK",
    "price": 50125.50,
    "volume": 0.023,
    "trade_time": "2025-10-15T14:23:47.123456Z",
    "seq_num": 12345
}
```

**Constraints**:
- `event_id`: UUIDv4, unique per tick
- `price`: Positive float, 2 decimals
- `volume`: Positive float, 0.001-10.0 range
- `trade_time`: ISO 8601 UTC timestamp
- `seq_num`: Monotonic integer (for ordering detection)

##### 1.3 HTTP Endpoints

```
GET /health
Response: {"status": "healthy", "uptime_seconds": 123}

GET /trades?limit=100
Response: [<tick>, <tick>, ...]  # Most recent N ticks

GET /stream (SSE)
Content-Type: text/event-stream
Sends: data: {<tick>}\n\n every tick

WS /ws
Sends: {<tick>} as JSON messages
```

##### 1.4 Control API

```
POST /control/mode
Body: {"mode": "random_walk", "params": {...}}
Response: {"success": true}

POST /control/inject
Body: {"price": 48000, "volume": 5.0}  # Inject single bad tick
Response: {"event_id": "..."}

POST /control/pause
POST /control/resume

GET /control/stats
Response: {
    "mode": "random_walk",
    "ticks_generated": 45123,
    "subscribers": {"sse": 2, "ws": 3},
    "buffer_size": 1000,
    "current_price": 50234.12
}
```

##### 1.5 Scripted Scenarios

Implement these test scenarios:

```python
SCENARIOS = {
    "flash_crash": {
        # Price drops 10% in 2 seconds, then recovers
        "duration_s": 5,
        "pattern": [
            {"t": 0.0, "price_pct": 0.0},
            {"t": 2.0, "price_pct": -10.0},
            {"t": 5.0, "price_pct": -2.0}
        ]
    },
    "volume_spike": {
        # 10x volume for 3 seconds
        "duration_s": 3,
        "volume_multiplier": 10
    },
    "slow_drift": {
        # +5% over 60 seconds
        "duration_s": 60,
        "drift_pct": 5.0
    },
    "high_frequency_burst": {
        # 100 ticks/second for 5 seconds
        "duration_s": 5,
        "tick_rate": 100
    },
    "missing_data": {
        # No ticks for 10 seconds
        "duration_s": 10,
        "action": "pause"
    },
    "duplicate_events": {
        # Send same event_id 3 times
        "count": 3,
        "event_to_duplicate": "last"
    }
}
```

#### Implementation Files

```
mock_server/
├── main.py                 # FastAPI app
├── generator.py            # Price generation logic
├── scenarios.py            # Scripted test scenarios
├── config.py               # Settings
└── requirements.txt
```

---

### 2. Collector Worker

**Purpose**: Ingest ticks and write to database

**Language**: Python 3.11+  
**Port**: 8001 (health endpoint)

#### Responsibilities

1. Connect to Mock Server WebSocket
2. Parse and validate incoming ticks
3. Write to both `trades_raw` and `trades_norm` tables
4. Handle reconnection with exponential backoff
5. Implement idempotency via `event_id`

#### Validation Rules

```python
def validate_tick(tick: dict) -> bool:
    required_fields = ["event_id", "symbol", "exchange", 
                       "price", "volume", "trade_time"]
    
    if not all(field in tick for field in required_fields):
        return False
    
    if tick["price"] <= 0 or tick["price"] > 1_000_000:
        return False
    
    if tick["volume"] <= 0 or tick["volume"] > 100:
        return False
    
    # Trade time not more than 1 minute in future
    trade_time = parse_iso8601(tick["trade_time"])
    if trade_time > now() + timedelta(minutes=1):
        return False
    
    return True
```

#### Configuration

```python
COLLECTOR_CONFIG = {
    "ws_url": "ws://mock-server:8000/ws",
    "reconnect_max_delay_s": 60,
    "reconnect_base_delay_s": 1,
    "batch_size": 50,              # Batch DB writes
    "batch_timeout_ms": 100,        # Max wait before flush
    "buffer_size": 10000,           # In-memory queue
    "backpressure_strategy": "drop_oldest"
}
```

#### Error Handling

- **Invalid tick**: Log warning, increment `invalid_ticks_total` metric, skip
- **DB connection lost**: Buffer in memory (up to `buffer_size`), retry with backoff
- **Duplicate event_id**: Skip write, increment `duplicate_events_total` metric
- **WS disconnect**: Reconnect with exponential backoff, log gap in `seq_num`

#### Implementation Files

```
collector/
├── main.py                 # Worker entrypoint
├── ws_client.py            # WebSocket connection handler
├── validator.py            # Tick validation
├── db_writer.py            # Database operations
├── config.py
└── requirements.txt
```

---

### 3. Bar Aggregator Worker

**Purpose**: Create 1-second OHLCV bars from trades

**Port**: 8002 (health endpoint)

#### Logic

```python
def aggregate_bars():
    while True:
        # Query trades_norm for last processed timestamp
        last_bar_time = get_last_bar_time()
        
        # Fetch all trades in next 1-second window
        trades = fetch_trades_in_window(
            start=last_bar_time + 1s,
            end=last_bar_time + 2s
        )
        
        if not trades:
            sleep(0.1)
            continue
        
        # Calculate OHLCV
        bar = {
            "symbol": trades[0]["symbol"],
            "exchange": trades[0]["exchange"],
            "bar_time": floor_to_second(trades[0]["trade_time"]),
            "open": trades[0]["price"],
            "high": max(t["price"] for t in trades),
            "low": min(t["price"] for t in trades),
            "close": trades[-1]["price"],
            "volume": sum(t["volume"] for t in trades),
            "trade_count": len(trades)
        }
        
        # Write to bars_1s
        insert_bar(bar)
```

#### Time Alignment

- All bars aligned to UTC second boundaries
- `bar_time` = floor(trade_time) to nearest second
- Example: trades at 14:23:47.123, 14:23:47.456, 14:23:47.789 → bar_time = 14:23:47.000

#### Configuration

```python
BAR_AGG_CONFIG = {
    "poll_interval_ms": 100,
    "bar_interval_s": 1,
    "catchup_mode": True,          # Process historical gaps on startup
    "max_catchup_hours": 24
}
```

---

### 4. Median Worker

**Purpose**: Calculate rolling median using two-heap algorithm

**Port**: 8003 (health endpoint)

#### Two-Heap Algorithm

```python
from heapq import heappush, heappop

class RollingMedian:
    def __init__(self, window_size: int):
        self.window_size = window_size
        self.window = deque(maxlen=window_size)
        self.max_heap = []  # Lower half (negated for max behavior)
        self.min_heap = []  # Upper half
    
    def add(self, value: float):
        self.window.append(value)
        
        # Add to appropriate heap
        if not self.max_heap or value <= -self.max_heap[0]:
            heappush(self.max_heap, -value)
        else:
            heappush(self.min_heap, value)
        
        # Rebalance if needed
        self._rebalance()
        
        # Remove old value if window full
        if len(self.window) == self.window_size + 1:
            old_value = self.window.popleft()
            self._remove(old_value)
    
    def get_median(self) -> float:
        if len(self.max_heap) > len(self.min_heap):
            return -self.max_heap[0]
        else:
            return (-self.max_heap[0] + self.min_heap[0]) / 2.0
    
    def _rebalance(self):
        if len(self.max_heap) > len(self.min_heap) + 1:
            heappush(self.min_heap, -heappop(self.max_heap))
        elif len(self.min_heap) > len(self.max_heap):
            heappush(self.max_heap, -heappop(self.min_heap))
    
    def _remove(self, value: float):
        # Lazy deletion: mark for removal, clean on rebalance
        # (Full implementation needed)
        pass
```

#### Window Configurations

Support multiple k-windows simultaneously:

```python
K_WINDOWS = {
    "5s": 5,    # 5 bars = 5 seconds
    "10s": 10,
    "30s": 30,
    "60s": 60
}
```

Create separate median series for each:
- `median_series_5s`
- `median_series_10s`
- `median_series_30s`
- `median_series_60s`

#### State Persistence

On startup:
1. Load last 60 bars from `bars_1s` (max window)
2. Rebuild heaps for each k-window
3. Resume processing

Store heap state checkpoint every 100 bars (optional optimization).

---

### 5. Features Worker

**Purpose**: Engineer features from medians

**Port**: 8004 (health endpoint)

#### Feature Calculations

```python
def calculate_features(symbol: str, timestamp: datetime):
    # Fetch medians for this timestamp across all k-windows
    medians = fetch_medians(symbol, timestamp, k_windows=["5s", "10s", "30s"])
    
    # Use 10s window as primary (configurable)
    primary_k = "10s"
    current_median = medians[primary_k][0]
    previous_median = medians[primary_k][1]
    
    # 1. Slope (momentum direction)
    slope = current_median - previous_median
    
    # 2. Z-score of slope (standardized momentum)
    recent_slopes = fetch_recent_slopes(symbol, lookback=30)
    slope_mean = mean(recent_slopes)
    slope_std = std(recent_slopes)
    z_slope = (slope - slope_mean) / (slope_std + 1e-8)
    
    # 3. Volume features
    current_volume = fetch_bar_volume(symbol, timestamp)
    recent_volumes = fetch_recent_volumes(symbol, lookback=30)
    volume_mean = mean(recent_volumes)
    volume_std = std(recent_volumes)
    z_volume = (current_volume - volume_mean) / (volume_std + 1e-8)
    
    # 4. Volatility penalty
    price_range = max(medians[primary_k]) - min(medians[primary_k])
    avg_price = mean(medians[primary_k])
    volatility_penalty = price_range / avg_price
    
    return {
        "timestamp": timestamp,
        "symbol": symbol,
        "median": current_median,
        "slope": slope,
        "z_slope": z_slope,
        "volume": current_volume,
        "z_volume": z_volume,
        "volatility_penalty": volatility_penalty,
        "median_5s": medians["5s"][0],
        "median_30s": medians["30s"][0],
    }
```

#### Configuration

```python
FEATURES_CONFIG = {
    "primary_k_window": "10s",
    "slope_lookback": 30,        # bars
    "volume_lookback": 30,       # bars
    "min_data_points": 10,       # Skip if insufficient history
}
```

---

### 6. Scorer Worker

**Purpose**: Combine features into momentum score

**Port**: 8005 (health endpoint)

#### Scoring Formula

```python
def calculate_score(features: dict, weights: dict) -> float:
    """
    Score = w1 * z_slope + w2 * z_volume - w3 * volatility_penalty
    
    Positive score = bullish momentum
    Negative score = bearish momentum
    """
    score = (
        weights["z_slope"] * features["z_slope"] +
        weights["z_volume"] * features["z_volume"] -
        weights["volatility_penalty"] * features["volatility_penalty"]
    )
    
    return score
```

#### Default Weights

```python
DEFAULT_WEIGHTS = {
    "z_slope": 1.0,
    "z_volume": 0.3,
    "volatility_penalty": 0.5
}
```

Weights should be configurable via environment variables or config file.

#### Output

Write to `momentum_scores` table with FK to `features` table.

---

### 7. Executor Worker

**Purpose**: Generate actions from scores

**Port**: 8006 (health endpoint)

#### Band Thresholds

```python
THRESHOLDS = {
    "strong_buy": 2.0,
    "medium_buy": 1.0,
    "weak_buy": 0.5,
    "hold": (-0.5, 0.5),
    "weak_sell": -0.5,
    "medium_sell": -1.0,
    "strong_sell": -2.0
}

def score_to_action(score: float) -> dict:
    if score >= THRESHOLDS["strong_buy"]:
        return {"action": "buy", "band": "strong"}
    elif score >= THRESHOLDS["medium_buy"]:
        return {"action": "buy", "band": "medium"}
    elif score >= THRESHOLDS["weak_buy"]:
        return {"action": "buy", "band": "weak"}
    elif score <= THRESHOLDS["strong_sell"]:
        return {"action": "sell", "band": "strong"}
    elif score <= THRESHOLDS["medium_sell"]:
        return {"action": "sell", "band": "medium"}
    elif score <= THRESHOLDS["weak_sell"]:
        return {"action": "sell", "band": "weak"}
    else:
        return {"action": "hold", "band": "neutral"}
```

#### Cooldown Logic

Prevent flip-flopping:

```python
COOLDOWN_CONFIG = {
    "min_time_between_actions_s": 5,
    "min_time_same_direction_s": 2
}

def should_generate_action(symbol: str, new_action: dict) -> bool:
    last_action = get_last_action(symbol)
    
    if not last_action:
        return True
    
    time_since_last = now() - last_action["timestamp"]
    
    # General cooldown
    if time_since_last < COOLDOWN_CONFIG["min_time_between_actions_s"]:
        return False
    
    # Same direction cooldown
    if (new_action["action"] == last_action["action"] and
        time_since_last < COOLDOWN_CONFIG["min_time_same_direction_s"]):
        return False
    
    return True
```

#### Action Record

```python
{
    "action_id": "uuid",
    "score_id": "uuid",           # FK to momentum_scores
    "timestamp": "2025-10-15T14:23:48.000Z",
    "symbol": "BTC-USD",
    "action": "buy",
    "band": "strong",
    "score": 2.3,
    "rule_hit": "strong_buy_threshold",
    "exec_status": "pending",     # pending/filled/rejected/cancelled
    "provenance": {
        "feature_id": "uuid",
        "median_ids": ["uuid", "uuid"],
        "source_event_ids": ["uuid", "uuid", ...]
    }
}
```

---

### 8. API & UI Server

**Purpose**: REST API and web dashboard

**Framework**: FastAPI + React (or simple HTML/JS)  
**Port**: 8080

#### API Endpoints

```
GET /api/health
GET /api/symbols
GET /api/latest?symbol=BTC-USD
    Returns: {
        "price": 50234.12,
        "median_10s": 50230.00,
        "score": 1.8,
        "action": "buy",
        "band": "medium",
        "features": {...},
        "freshness_ms": 120
    }

GET /api/actions?symbol=BTC-USD&limit=100&since=<iso8601>
    Returns: [<action>, <action>, ...]

GET /api/provenance/{action_id}
    Returns: Full trace from action → score → features → medians → raw ticks

GET /api/chart/price?symbol=BTC-USD&window=5m
    Returns: OHLCV bars for charting

GET /api/chart/score?symbol=BTC-USD&window=5m
    Returns: Score time series

GET /api/metrics
    Returns: Prometheus-format metrics
```

#### Dashboard UI Components

**Required views**:

1. **Price Chart**
   - Candlestick chart (1-second bars)
   - Overlay: Rolling median line (10s window)
   - Color bands for buy/sell zones

2. **Score Gauge**
   - Large circular gauge (-3 to +3)
   - Color zones: red (sell) → yellow (hold) → green (buy)
   - Current value displayed prominently

3. **Action Feed**
   - Table: Timestamp | Symbol | Action | Band | Score | Link
   - Click "Link" → Opens provenance modal
   - Auto-refresh every 1 second

4. **Feature Panel**
   - Current values: slope, z_slope, z_volume, volatility
   - Sparklines for each (last 60 seconds)

5. **Freshness Indicators**
   - Badge: "⚠️ Stale data (5s delay)" if features lag
   - Badge: "✅ Live" if < 2s delay

6. **Mock Control Panel** (separate page)
   - Dropdown: Select scenario
   - Button: "Run Scenario"
   - Display: Current mode, tick rate, buffer stats

---

## Database Schema

### PostgreSQL + TimescaleDB Setup

```sql
-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- 1. Raw Trades (immutable audit log)
CREATE TABLE trades_raw (
    event_id UUID PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload JSONB NOT NULL
);

CREATE INDEX idx_trades_raw_received ON trades_raw(received_at DESC);

-- 2. Normalized Trades
CREATE TABLE trades_norm (
    event_id UUID PRIMARY KEY,
    symbol VARCHAR(20) NOT NULL,
    exchange VARCHAR(20) NOT NULL,
    price NUMERIC(12, 2) NOT NULL CHECK (price > 0),
    volume NUMERIC(10, 6) NOT NULL CHECK (volume > 0),
    trade_time TIMESTAMPTZ NOT NULL,
    seq_num BIGINT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Convert to hypertable for time-series optimization
SELECT create_hypertable('trades_norm', 'trade_time', 
    chunk_time_interval => INTERVAL '1 day');

CREATE INDEX idx_trades_norm_symbol_time ON trades_norm(symbol, trade_time DESC);

-- 3. OHLCV Bars (1-second)
CREATE TABLE bars_1s (
    bar_id BIGSERIAL,
    symbol VARCHAR(20) NOT NULL,
    exchange VARCHAR(20) NOT NULL,
    bar_time TIMESTAMPTZ NOT NULL,
    open NUMERIC(12, 2) NOT NULL,
    high NUMERIC(12, 2) NOT NULL,
    low NUMERIC(12, 2) NOT NULL,
    close NUMERIC(12, 2) NOT NULL,
    volume NUMERIC(10, 6) NOT NULL,
    trade_count INTEGER NOT NULL,
    PRIMARY KEY (symbol, bar_time)
);

SELECT create_hypertable('bars_1s', 'bar_time',
    chunk_time_interval => INTERVAL '1 day');

CREATE INDEX idx_bars_symbol_time ON bars_1s(symbol, bar_time DESC);

-- 4. Median Series (per k-window)
CREATE TABLE median_series_5s (
    median_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    symbol VARCHAR(20) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    median_value NUMERIC(12, 2) NOT NULL,
    window_size INTEGER NOT NULL DEFAULT 5,
    bar_ids BIGINT[] -- FKs to bars_1s for provenance
);

SELECT create_hypertable('median_series_5s', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

-- Repeat for 10s, 30s, 60s windows
-- (omitted for brevity)

-- 5. Features
CREATE TABLE features (
    feature_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    timestamp TIMESTAMPTZ NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    median NUMERIC(12, 2) NOT NULL,
    slope NUMERIC(12, 6) NOT NULL,
    z_slope NUMERIC(8, 4) NOT NULL,
    volume NUMERIC(10, 6) NOT NULL,
    z_volume NUMERIC(8, 4) NOT NULL,
    volatility_penalty NUMERIC(6, 4) NOT NULL,
    median_5s NUMERIC(12, 2),
    median_30s NUMERIC(12, 2),
    median_id UUID REFERENCES median_series_10s(median_id)
);

SELECT create_hypertable('features', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

CREATE INDEX idx_features_symbol_time ON features(symbol, timestamp DESC);

-- 6. Momentum Scores
CREATE TABLE momentum_scores (
    score_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    timestamp TIMESTAMPTZ NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    score NUMERIC(8, 4) NOT NULL,
    weights JSONB NOT NULL, -- Store weights used
    feature_id UUID REFERENCES features(feature_id)
);

SELECT create_hypertable('momentum_scores', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

CREATE INDEX idx_scores_symbol_time ON momentum_scores(symbol, timestamp DESC);

-- 7. Actions
CREATE TABLE actions (
    action_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    score_id UUID REFERENCES momentum_scores(score_id),
    timestamp TIMESTAMPTZ NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    action VARCHAR(10) NOT NULL CHECK (action IN ('buy', 'sell', 'hold')),
    band VARCHAR(10) NOT NULL CHECK (band IN ('strong', 'medium', 'weak', 'neutral')),
    score NUMERIC(8, 4) NOT NULL,
    rule_hit VARCHAR(50) NOT NULL,
    exec_status VARCHAR(20) NOT NULL DEFAULT 'pending',
    provenance JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

SELECT create_hypertable('actions', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

CREATE INDEX idx_actions_symbol_time ON actions(symbol, timestamp DESC);
CREATE INDEX idx_actions_exec_status ON actions(exec_status);

-- 8. System Metrics (optional)
CREATE TABLE system_metrics (
    metric_time TIMESTAMPTZ NOT NULL,
    component VARCHAR(50) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    value NUMERIC NOT NULL,
    labels JSONB
);

SELECT create_hypertable('system_metrics', 'metric_time',
    chunk_time_interval => INTERVAL '1 hour');
```

### Database Users & Permissions

```sql
-- Collector: Write access to trades_raw and trades_norm
CREATE ROLE collector_role WITH LOGIN PASSWORD 'collector_pass';
GRANT INSERT ON trades_raw, trades_norm TO collector_role;

-- Analytics workers: Read from earlier stages, write to their tables
CREATE ROLE analytics_role WITH LOGIN PASSWORD 'analytics_pass';
GRANT SELECT ON trades_raw, trades_norm, bars_1s TO analytics_role;
GRANT INSERT ON bars_1s, median_series_5s, features, momentum_scores, actions TO analytics_role;

-- API: Read-only
CREATE ROLE api_role WITH LOGIN PASSWORD 'api_pass';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO api_role;

-- Admin: Full access
CREATE ROLE admin_role WITH LOGIN PASSWORD 'admin_pass' SUPERUSER;
```

---

## API Contracts

### WebSocket Message Format (Mock → Collector)

```json
{
    "event_id": "550e8400-e29b-41d4-a716-446655440000",
    "symbol": "BTC-USD",
    "exchange": "MOCK",
    "price": 50125.50,
    "volume": 0.023,
    "trade_time": "2025-10-15T14:23:47.123456Z",
    "seq_num": 12345,
    "metadata": {
        "generator_mode": "random_walk",
        "scenario": null
    }
}
```

### Inter-Service Communication

**Option 1: Database polling** (recommended for MVP)
- Each worker polls its input table(s) on interval (100ms - 1s)
- Simple, no message queue needed
- Natural backpressure via DB

**Option 2: Message queue** (RabbitMQ/Redis Streams)
- Pub/Sub topics per stage
- Lower latency, better decoupling
- Adds operational complexity

**Recommendation**: Start with DB polling, migrate to MQ if latency becomes issue.

---

## Implementation Order

### Phase 1: Foundation (Day 1-2)

1. **Database setup**
   - Docker Compose with PostgreSQL + TimescaleDB
   - Run schema creation script
   - Verify hypertables created

2. **Mock Server - Basic**
   - Random walk generator
   - HTTP `/trades` endpoint
   - WebSocket `/ws` endpoint
   - Control API: `/control/mode`, `/control/stats`

3. **Collector Worker**
   - WebSocket client
   - Validation logic
   - Write to `trades_raw` and `trades_norm`
   - Idempotency check

**Acceptance**: Can run Mock + Collector, see trades in database.

---

### Phase 2: Analytics Pipeline (Day 3-4)

4. **Bar Aggregator**
   - Poll `trades_norm` table
   - Aggregate to 1-second bars
   - Write to `bars_1s`

5. **Median Worker**
   - Implement two-heap algorithm
   - Support 5s, 10s, 30s windows
   - Write to `median_series_*` tables

6. **Features Worker**
   - Read medians and bars
   - Calculate slope, z-scores, volatility
   - Write to `features` table

**Acceptance**: End-to-end pipeline from tick → features visible in database.

---

### Phase 3: Scoring & Actions (Day 5)

7. **Scorer Worker**
   - Read features
   - Apply weighted formula
   - Write to `momentum_scores`

8. **Executor Worker**
   - Read scores
   - Apply band thresholds
   - Generate actions with cooldown logic
   - Write to `actions` table

**Acceptance**: Actions appearing in database based on score bands.

---

### Phase 4: UI & Observability (Day 6-7)

9. **API Server**
   - REST endpoints for latest data
   - Provenance trace endpoint
   - Chart data endpoints

10. **Dashboard UI**
    - Price + median chart
    - Score gauge
    - Action feed with provenance links
    - Mock control panel

11. **Health Checks**
    - Add `/health` to all workers
    - Include: status, uptime, last_processed_time, queue_depth

**Acceptance**: Full system visible in browser dashboard.

---

### Phase 5: Test Scenarios (Day 8)

12. **Mock Server - Scenarios**
    - Implement all 6 scripted scenarios
    - Replay mode with historical data
    - Control panel integration

13. **End-to-End Testing**
    - Run all test cases (see below)
    - Verify actions generated correctly
    - Check provenance traces

**Acceptance**: All test cases passing.

---

## Test Cases

### Test Case 1: Happy Path - Steady Uptrend

**Setup**:
```python
POST /control/mode
{
    "mode": "scripted",
    "scenario": "slow_drift",
    "params": {"duration_s": 60, "drift_pct": 5.0}
}
```

**Expected**:
- Slope gradually increases
- Z-slope turns positive
- Score rises above +1.0 within 20 seconds
- `medium_buy` or `strong_buy` action generated
- Action feed shows:
  - action = "buy"
  - band = "medium" or "strong"
  - score > 1.0

**Verification**:
```sql
SELECT * FROM actions 
WHERE symbol = 'BTC-USD' 
  AND action = 'buy' 
  AND timestamp > NOW() - INTERVAL '60 seconds'
ORDER BY timestamp;
```

---

### Test Case 2: Flash Crash Detection

**Setup**:
```python
POST /control/mode
{
    "mode": "scripted",
    "scenario": "flash_crash"
}
```

**Expected**:
- Price drops 10% in 2 seconds
- Volatility penalty increases dramatically
- Score may spike down but **volatility penalty should dampen action**
- If action generated, should be cautious (not `strong_sell`)

**Verification**:
- Check `features` table: `volatility_penalty` > 0.05
- Check `actions`: No `strong_sell` during crash (penalty prevented it)
- Check `actions`: Possible `weak_sell` or `hold`

---

### Test Case 3: Volume Spike Detection

**Setup**:
```python
POST /control/mode
{
    "mode": "scripted",
    "scenario": "volume_spike"
}
```

**Expected**:
- `z_volume` exceeds +2.0
- Score boosted by volume component
- Action generated if slope also positive

**Verification**:
```sql
SELECT timestamp, z_volume, z_slope, score
FROM features f
JOIN momentum_scores s ON f.feature_id = s.feature_id
WHERE f.timestamp > NOW() - INTERVAL '10 seconds'
  AND z_volume > 2.0;
```

---

### Test Case 4: Idempotency - Duplicate Events

**Setup**:
```python
POST /control/mode
{
    "mode": "scripted",
    "scenario": "duplicate_events"
}
```

**Expected**:
- Same `event_id` sent 3 times
- Only **1 row** in `trades_raw` and `trades_norm`
- Metric `duplicate_events_total` incremented by 2

**Verification**:
```sql
SELECT event_id, COUNT(*) 
FROM trades_norm 
GROUP BY event_id 
HAVING COUNT(*) > 1;
-- Should return 0 rows
```

---

### Test Case 5: Late Data Handling

**Setup**:
1. Start system
2. Pause mock server for 10 seconds
3. Resume

**Expected**:
- Collector reconnects automatically
- Gap in `seq_num` detected and logged
- Bar aggregator catches up (if `catchup_mode = true`)
- Features marked as stale during gap
- System resumes normal operation within 5 seconds of resume

**Verification**:
- Check logs for "WebSocket reconnected after X seconds"
- Check `bars_1s` for continuous time coverage
- UI freshness badge should show "Stale" during gap

---

### Test Case 6: High-Frequency Burst

**Setup**:
```python
POST /control/mode
{
    "mode": "scripted",
    "scenario": "high_frequency_burst"
}
```

**Expected**:
- 100 ticks/second for 5 seconds = 500 ticks
- Collector buffers and batches writes
- No data loss (all 500 ticks in database)
- Median/features keep up (may lag slightly)
- Backpressure metrics remain healthy

**Verification**:
```sql
SELECT COUNT(*) 
FROM trades_norm 
WHERE trade_time BETWEEN <burst_start> AND <burst_end>;
-- Should be ~500
```

---

### Test Case 7: Provenance Trace

**Setup**:
1. Wait for any action to be generated
2. Call `GET /api/provenance/{action_id}`

**Expected Response**:
```json
{
    "action": {
        "action_id": "uuid",
        "timestamp": "2025-10-15T14:23:48.000Z",
        "action": "buy",
        "band": "medium",
        "score": 1.5
    },
    "score": {
        "score_id": "uuid",
        "score": 1.5,
        "weights": {"z_slope": 1.0, "z_volume": 0.3, "volatility_penalty": 0.5},
        "timestamp": "2025-10-15T14:23:48.000Z"
    },
    "features": {
        "feature_id": "uuid",
        "median": 50230.00,
        "slope": 5.2,
        "z_slope": 1.8,
        "z_volume": 0.4,
        "volatility_penalty": 0.02
    },
    "medians": [
        {"timestamp": "2025-10-15T14:23:48Z", "value": 50230.00},
        {"timestamp": "2025-10-15T14:23:47Z", "value": 50224.80}
    ],
    "source_trades": [
        {"event_id": "uuid1", "price": 50225.00, "trade_time": "..."},
        {"event_id": "uuid2", "price": 50230.00, "trade_time": "..."}
    ]
}
```

**Verification**:
- All IDs resolve to actual records
- Timestamps align (within 1-2 seconds)
- Math checks out: slope = median[t] - median[t-1]

---

### Test Case 8: Action Cooldown

**Setup**:
1. Generate `strong_buy` action
2. Immediately inject another high score

**Expected**:
- Second action **not generated** due to 5-second cooldown
- Metric `suppressed_actions_total` incremented
- Log entry: "Action suppressed due to cooldown"

**Verification**:
```sql
SELECT timestamp 
FROM actions 
WHERE symbol = 'BTC-USD' 
ORDER BY timestamp DESC 
LIMIT 2;

-- Time difference should be >= 5 seconds
```

---

### Test Case 9: Invalid Tick Handling

**Setup**:
```python
POST /control/inject
{
    "price": -100,  # Invalid: negative price
    "volume": 1.0
}
```

**Expected**:
- Collector logs warning: "Invalid tick: price must be positive"
- Tick **not written** to database
- Metric `invalid_ticks_total` incremented
- System continues processing valid ticks

---

### Test Case 10: Multi-Symbol Support (Stretch)

**Setup**:
1. Configure mock to generate `BTC-USD` and `ETH-USD` simultaneously
2. Run for 1 minute

**Expected**:
- Separate median/feature/score/action streams per symbol
- No cross-contamination (BTC slope doesn't affect ETH score)
- UI can switch between symbols

**Verification**:
```sql
SELECT symbol, COUNT(*) 
FROM actions 
WHERE timestamp > NOW() - INTERVAL '1 minute'
GROUP BY symbol;

-- Should have entries for both BTC-USD and ETH-USD
```

---

## Acceptance Criteria

### Functional

- [ ] Mock server generates ticks at configurable rate (1-100/sec)
- [ ] All 6 scripted scenarios execute correctly
- [ ] Collector achieves 99%+ tick capture rate (no loss except during backpressure)
- [ ] Idempotency: Duplicate `event_id` never creates duplicate rows
- [ ] Bar aggregator produces continuous 1-second bars (no gaps except during pause)
- [ ] Median calculation matches expected values (test with known sequences)
- [ ] Features calculated correctly (verify math on paper)
- [ ] Scores trigger actions at correct thresholds
- [ ] Cooldown prevents action spam
- [ ] Provenance API returns complete chain from action → raw ticks

### Performance

- [ ] End-to-end latency (tick → action) < 2 seconds at 10 ticks/sec
- [ ] Collector handles 100 ticks/sec burst without data loss
- [ ] Database write latency p99 < 100ms
- [ ] Median calculation < 10ms per update
- [ ] UI loads in < 2 seconds
- [ ] API response time p99 < 500ms

### Reliability

- [ ] WebSocket auto-reconnects within 5 seconds of disconnect
- [ ] All workers restart cleanly (no data loss)
- [ ] Database connection pool handles temporary outages
- [ ] Backpressure strategy prevents OOM (Out of Memory)

### Observability

- [ ] Every worker exposes `/health` endpoint
- [ ] Key metrics exported (ticks/sec, latency, errors)
- [ ] Logs include: timestamp, component, level, message, context
- [ ] UI shows freshness indicators

### Usability

- [ ] Dashboard loads without errors
- [ ] Charts render smoothly (60fps)
- [ ] Action feed updates in real-time (WebSocket or polling)
- [ ] Provenance modal is readable and complete
- [ ] Mock control panel is intuitive

---

## Docker Compose Configuration

```yaml
version: '3.8'

services:
  postgres:
    image: timescale/timescaledb:latest-pg15
    environment:
      POSTGRES_DB: trading_signals
      POSTGRES_USER: admin
      POSTGRES_PASSWORD: admin_pass
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./schema.sql:/docker-entrypoint-initdb.d/schema.sql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U admin"]
      interval: 5s
      timeout: 5s
      retries: 5

  mock-server:
    build: ./mock_server
    ports:
      - "8000:8000"
    environment:
      - TICK_RATE=10
      - BUFFER_SIZE=1000
    depends_on:
      postgres:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8000/health"]
      interval: 10s
      timeout: 5s
      retries: 3

  collector:
    build: ./collector
    environment:
      - MOCK_WS_URL=ws://mock-server:8000/ws
      - DB_HOST=postgres
      - DB_NAME=trading_signals
      - DB_USER=collector_role
      - DB_PASSWORD=collector_pass
    depends_on:
      - postgres
      - mock-server
    restart: unless-stopped

  bar-agg:
    build: ./bar_aggregator
    environment:
      - DB_HOST=postgres
      - DB_NAME=trading_signals
      - DB_USER=analytics_role
      - DB_PASSWORD=analytics_pass
      - POLL_INTERVAL_MS=100
    depends_on:
      - postgres
      - collector
    restart: unless-stopped

  median-worker:
    build: ./median_worker
    environment:
      - DB_HOST=postgres
      - DB_NAME=trading_signals
      - DB_USER=analytics_role
      - DB_PASSWORD=analytics_pass
      - K_WINDOWS=5,10,30,60
    depends_on:
      - postgres
      - bar-agg
    restart: unless-stopped

  features-worker:
    build: ./features_worker
    environment:
      - DB_HOST=postgres
      - DB_NAME=trading_signals
      - DB_USER=analytics_role
      - DB_PASSWORD=analytics_pass
      - PRIMARY_K_WINDOW=10
    depends_on:
      - postgres
      - median-worker
    restart: unless-stopped

  scorer:
    build: ./scorer
    environment:
      - DB_HOST=postgres
      - DB_NAME=trading_signals
      - DB_USER=analytics_role
      - DB_PASSWORD=analytics_pass
      - WEIGHT_Z_SLOPE=1.0
      - WEIGHT_Z_VOLUME=0.3
      - WEIGHT_VOLATILITY=0.5
    depends_on:
      - postgres
      - features-worker
    restart: unless-stopped

  executor:
    build: ./executor
    environment:
      - DB_HOST=postgres
      - DB_NAME=trading_signals
      - DB_USER=analytics_role
      - DB_PASSWORD=analytics_pass
      - THRESHOLD_STRONG=2.0
      - THRESHOLD_MEDIUM=1.0
      - THRESHOLD_WEAK=0.5
      - COOLDOWN_SECONDS=5
    depends_on:
      - postgres
      - scorer
    restart: unless-stopped

  api-ui:
    build: ./api_ui
    ports:
      - "8080:8080"
    environment:
      - DB_HOST=postgres
      - DB_NAME=trading_signals
      - DB_USER=api_role
      - DB_PASSWORD=api_pass
    depends_on:
      - postgres
    restart: unless-stopped

volumes:
  postgres_data:
```

---

## Environment Variables Reference

### Mock Server
```env
TICK_RATE=10                    # Ticks per second
BUFFER_SIZE=1000                # Ring buffer size
INITIAL_PRICE=50000.0
VOLATILITY=0.02
DRIFT=0.0001
```

### Collector
```env
MOCK_WS_URL=ws://mock-server:8000/ws
DB_HOST=postgres
DB_PORT=5432
DB_NAME=trading_signals
DB_USER=collector_role
DB_PASSWORD=collector_pass
BATCH_SIZE=50
BATCH_TIMEOUT_MS=100
BUFFER_SIZE=10000
BACKPRESSURE_STRATEGY=drop_oldest
RECONNECT_BASE_DELAY_S=1
RECONNECT_MAX_DELAY_S=60
```

### Bar Aggregator
```env
DB_HOST=postgres
DB_PORT=5432
DB_NAME=trading_signals
DB_USER=analytics_role
DB_PASSWORD=analytics_pass
POLL_INTERVAL_MS=100
BAR_INTERVAL_S=1
CATCHUP_MODE=true
MAX_CATCHUP_HOURS=24
```

### Median Worker
```env
DB_HOST=postgres
DB_PORT=5432
DB_NAME=trading_signals
DB_USER=analytics_role
DB_PASSWORD=analytics_pass
K_WINDOWS=5,10,30,60            # Comma-separated window sizes
POLL_INTERVAL_MS=100
```

### Features Worker
```env
DB_HOST=postgres
DB_PORT=5432
DB_NAME=trading_signals
DB_USER=analytics_role
DB_PASSWORD=analytics_pass
PRIMARY_K_WINDOW=10
SLOPE_LOOKBACK=30
VOLUME_LOOKBACK=30
MIN_DATA_POINTS=10
POLL_INTERVAL_MS=100
```

### Scorer
```env
DB_HOST=postgres
DB_PORT=5432
DB_NAME=trading_signals
DB_USER=analytics_role
DB_PASSWORD=analytics_pass
WEIGHT_Z_SLOPE=1.0
WEIGHT_Z_VOLUME=0.3
WEIGHT_VOLATILITY=0.5
POLL_INTERVAL_MS=100
```

### Executor
```env
DB_HOST=postgres
DB_PORT=5432
DB_NAME=trading_signals
DB_USER=analytics_role
DB_PASSWORD=analytics_pass
THRESHOLD_STRONG_BUY=2.0
THRESHOLD_MEDIUM_BUY=1.0
THRESHOLD_WEAK_BUY=0.5
THRESHOLD_STRONG_SELL=-2.0
THRESHOLD_MEDIUM_SELL=-1.0
THRESHOLD_WEAK_SELL=-0.5
COOLDOWN_SECONDS=5
MIN_TIME_SAME_DIRECTION_S=2
POLL_INTERVAL_MS=100
```

### API/UI
```env
DB_HOST=postgres
DB_PORT=5432
DB_NAME=trading_signals
DB_USER=api_role
DB_PASSWORD=api_pass
API_PORT=8080
CORS_ORIGINS=*
REFRESH_INTERVAL_MS=1000
```

---

## Metrics to Expose

Each worker should expose Prometheus-compatible metrics at `/metrics`:

### Collector
```
ticks_received_total
ticks_valid_total
ticks_invalid_total
duplicate_events_total
ws_reconnects_total
ws_connected (gauge: 0 or 1)
batch_write_latency_seconds (histogram)
buffer_depth (gauge)
```

### Bar Aggregator
```
bars_created_total
bar_aggregation_latency_seconds (histogram)
last_processed_timestamp (gauge)
```

### Median Worker
```
medians_calculated_total
median_calculation_latency_seconds (histogram)
heap_size (gauge, per k-window)
heap_rebuild_time_seconds (histogram)
```

### Features Worker
```
features_calculated_total
feature_calculation_latency_seconds (histogram)
insufficient_data_skips_total
```

### Scorer
```
scores_calculated_total
score_calculation_latency_seconds (histogram)
score_value (gauge, current score)
```

### Executor
```
actions_generated_total (by action type and band)
actions_suppressed_total (cooldown)
action_generation_latency_seconds (histogram)
```

### API
```
http_requests_total (by endpoint and status)
http_request_duration_seconds (histogram)
api_latency_seconds (histogram)
```

---

## Logging Standards

All components should log to stdout in JSON format:

```json
{
    "timestamp": "2025-10-15T14:23:47.123456Z",
    "level": "INFO",
    "component": "collector",
    "message": "Tick received",
    "context": {
        "event_id": "uuid",
        "symbol": "BTC-USD",
        "price": 50125.50,
        "seq_num": 12345
    }
}
```

**Log Levels**:
- `DEBUG`: Detailed state information (disable in production)
- `INFO`: Normal operations (tick received, bar created, action generated)
- `WARNING`: Recoverable issues (invalid tick, duplicate event, reconnecting)
- `ERROR`: Serious problems (DB connection failed, critical calculation error)
- `CRITICAL`: System-wide failures (out of memory, unrecoverable state)

---

## Quick Start Commands

```bash
# Clone repo (assumed structure)
git clone <repo-url>
cd trading-signal-system

# Start entire stack
docker-compose up -d

# Verify all services healthy
docker-compose ps

# Watch logs
docker-compose logs -f collector

# Open dashboard
open http://localhost:8080

# Trigger test scenario
curl -X POST http://localhost:8000/control/mode \
  -H "Content-Type: application/json" \
  -d '{"mode": "scripted", "scenario": "flash_crash"}'

# Check database
docker-compose exec postgres psql -U admin -d trading_signals \
  -c "SELECT COUNT(*) FROM actions;"

# Tear down
docker-compose down -v
```

---

## Success Criteria Checklist

Before handing off to production:

- [ ] All 10 test cases pass
- [ ] End-to-end latency < 2s at 10 tps
- [ ] Zero data loss during 100 tps burst
- [ ] Provenance API returns complete traces
- [ ] Dashboard loads and updates in real-time
- [ ] All health checks return 200
- [ ] Metrics exported by all workers
- [ ] Logs parseable and informative
- [ ] Docker Compose starts with `docker-compose up`
- [ ] README.md documents setup and usage

---

## Next Steps After MVP

1. **Backtesting Framework**: Replay historical data through system in fast-forward
2. **Paper Trading Integration**: Connect to mock broker for exec_status updates
3. **Multi-Symbol**: Extend to ETH-USD, other pairs
4. **Advanced Features**: RSI, MACD, Bollinger Bands
5. **Machine Learning**: Replace rule-based scorer with ML model
6. **Kubernetes Deployment**: Helm charts, auto-scaling, monitoring
7. **Performance Tuning**: Redis caching, connection pooling, batch optimizations

---

## Questions to Resolve Before Building

1. **K-window preference**: Time-based (10s) or tick-based (last 50 trades)?  
   **Recommendation**: Time-based for predictable cadence

2. **Replay mode behavior**: Generate actions or shadow-only?  
   **Recommendation**: Shadow-only, add flag to enable

3. **Late data policy**: Accept ticks up to how many seconds old?  
   **Recommendation**: 60 seconds, log warning if older

4. **Multi-symbol priority**: MVP single symbol or multi from start?  
   **Recommendation**: Single symbol (BTC-USD) for MVP

5. **Feature freshness threshold**: Mark stale after how many seconds?  
   **Recommendation**: 5 seconds

---

**This specification is ready for implementation. Each section has enough detail for an experienced developer to build without ambiguity. The test cases provide clear acceptance criteria. Begin with Phase 1 and validate each phase before proceeding.**