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
    event_id UUID NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    exchange VARCHAR(20) NOT NULL,
    price NUMERIC(12, 2) NOT NULL CHECK (price > 0),
    volume NUMERIC(10, 6) NOT NULL CHECK (volume > 0),
    trade_time TIMESTAMPTZ NOT NULL,
    seq_num BIGINT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, trade_time)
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
    median_id UUID DEFAULT gen_random_uuid(),
    symbol VARCHAR(20) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    median_value NUMERIC(12, 2) NOT NULL,
    window_size INTEGER NOT NULL DEFAULT 5,
    bar_ids BIGINT[], -- FKs to bars_1s for provenance
    PRIMARY KEY (median_id, timestamp)
);

SELECT create_hypertable('median_series_5s', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

CREATE TABLE median_series_10s (
    median_id UUID DEFAULT gen_random_uuid(),
    symbol VARCHAR(20) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    median_value NUMERIC(12, 2) NOT NULL,
    window_size INTEGER NOT NULL DEFAULT 10,
    bar_ids BIGINT[],
    PRIMARY KEY (median_id, timestamp)
);

SELECT create_hypertable('median_series_10s', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

CREATE TABLE median_series_30s (
    median_id UUID DEFAULT gen_random_uuid(),
    symbol VARCHAR(20) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    median_value NUMERIC(12, 2) NOT NULL,
    window_size INTEGER NOT NULL DEFAULT 30,
    bar_ids BIGINT[],
    PRIMARY KEY (median_id, timestamp)
);

SELECT create_hypertable('median_series_30s', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

CREATE TABLE median_series_60s (
    median_id UUID DEFAULT gen_random_uuid(),
    symbol VARCHAR(20) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    median_value NUMERIC(12, 2) NOT NULL,
    window_size INTEGER NOT NULL DEFAULT 60,
    bar_ids BIGINT[],
    PRIMARY KEY (median_id, timestamp)
);

SELECT create_hypertable('median_series_60s', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

-- 5. Features
CREATE TABLE features (
    feature_id UUID DEFAULT gen_random_uuid(),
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
    median_id UUID,
    PRIMARY KEY (feature_id, timestamp)
);

SELECT create_hypertable('features', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

CREATE INDEX idx_features_symbol_time ON features(symbol, timestamp DESC);

-- 6. Momentum Scores
CREATE TABLE momentum_scores (
    score_id UUID DEFAULT gen_random_uuid(),
    timestamp TIMESTAMPTZ NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    score NUMERIC(8, 4) NOT NULL,
    weights JSONB NOT NULL, -- Store weights used
    feature_id UUID,
    PRIMARY KEY (score_id, timestamp)
);

SELECT create_hypertable('momentum_scores', 'timestamp',
    chunk_time_interval => INTERVAL '1 day');

CREATE INDEX idx_scores_symbol_time ON momentum_scores(symbol, timestamp DESC);

-- 7. Actions
CREATE TABLE actions (
    action_id UUID DEFAULT gen_random_uuid(),
    score_id UUID,
    timestamp TIMESTAMPTZ NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    action VARCHAR(10) NOT NULL CHECK (action IN ('buy', 'sell', 'hold')),
    band VARCHAR(10) NOT NULL CHECK (band IN ('strong', 'medium', 'weak', 'neutral')),
    score NUMERIC(8, 4) NOT NULL,
    rule_hit VARCHAR(50) NOT NULL,
    exec_status VARCHAR(20) NOT NULL DEFAULT 'pending',
    provenance JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (action_id, timestamp)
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

-- Create users and permissions
-- Collector: Write access to trades_raw and trades_norm
CREATE ROLE collector_role WITH LOGIN PASSWORD 'collector_pass';
GRANT INSERT ON trades_raw, trades_norm TO collector_role;

-- Analytics workers: Read from earlier stages, write to their tables
CREATE ROLE analytics_role WITH LOGIN PASSWORD 'analytics_pass';
GRANT SELECT ON trades_raw, trades_norm, bars_1s TO analytics_role;
GRANT INSERT, UPDATE ON bars_1s, median_series_5s, median_series_10s, median_series_30s,
    median_series_60s, features, momentum_scores, actions TO analytics_role;
GRANT SELECT ON median_series_5s, median_series_10s, median_series_30s, median_series_60s,
    features, momentum_scores, actions TO analytics_role;

-- API: Read-only
CREATE ROLE api_role WITH LOGIN PASSWORD 'api_pass';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO api_role;

-- Grant sequence permissions for ID generation
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO analytics_role;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO collector_role;