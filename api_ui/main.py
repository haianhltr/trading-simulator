from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from typing import Optional, List, Dict
import asyncpg
import json
from datetime import datetime, timedelta
import os

app = FastAPI(title="Trading Signal System API")

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Database configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "trading_signals")
DB_USER = os.getenv("DB_USER", "api_role")
DB_PASSWORD = os.getenv("DB_PASSWORD", "api_pass")

# Connection pool
pool = None

@app.on_event("startup")
async def startup():
    global pool
    pool = await asyncpg.create_pool(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        min_size=2,
        max_size=10
    )

@app.on_event("shutdown")
async def shutdown():
    global pool
    if pool:
        await pool.close()

@app.get("/api/health")
async def health():
    """Health check endpoint"""
    return {"status": "healthy", "service": "api_ui"}

@app.get("/api/symbols")
async def get_symbols():
    """Get available symbols"""
    async with pool.acquire() as conn:
        symbols = await conn.fetch(
            "SELECT DISTINCT symbol FROM trades_norm"
        )
        return [row["symbol"] for row in symbols]

@app.get("/api/latest")
async def get_latest(symbol: str = "BTC-USD"):
    """Get latest data for a symbol"""
    async with pool.acquire() as conn:
        # Get latest price
        price = await conn.fetchrow(
            """
            SELECT price, trade_time FROM trades_norm
            WHERE symbol = $1
            ORDER BY trade_time DESC LIMIT 1
            """, symbol
        )

        # Get latest median (10s)
        median = await conn.fetchrow(
            """
            SELECT median_value, timestamp FROM median_series_10s
            WHERE symbol = $1
            ORDER BY timestamp DESC LIMIT 1
            """, symbol
        )

        # Get latest score
        score = await conn.fetchrow(
            """
            SELECT score, timestamp FROM momentum_scores
            WHERE symbol = $1
            ORDER BY timestamp DESC LIMIT 1
            """, symbol
        )

        # Get latest action
        action = await conn.fetchrow(
            """
            SELECT action, band, timestamp FROM actions
            WHERE symbol = $1
            ORDER BY timestamp DESC LIMIT 1
            """, symbol
        )

        # Get latest features
        features = await conn.fetchrow(
            """
            SELECT * FROM features
            WHERE symbol = $1
            ORDER BY timestamp DESC LIMIT 1
            """, symbol
        )

        result = {
            "symbol": symbol,
            "price": float(price["price"]) if price else None,
            "price_time": price["trade_time"].isoformat() if price else None,
            "median_10s": float(median["median_value"]) if median else None,
            "score": float(score["score"]) if score else None,
            "action": action["action"] if action else None,
            "band": action["band"] if action else None,
            "features": dict(features) if features else None
        }

        # Calculate freshness
        if price:
            # Make datetime timezone-aware for comparison
            from datetime import timezone
            now = datetime.now(timezone.utc)
            freshness_ms = (now - price["trade_time"]).total_seconds() * 1000
            result["freshness_ms"] = freshness_ms

        return result

@app.get("/api/actions")
async def get_actions(symbol: str = "BTC-USD", limit: int = 100, since: Optional[str] = None):
    """Get recent actions for a symbol"""
    async with pool.acquire() as conn:
        query = """
            SELECT action_id, timestamp, action, band, score, rule_hit
            FROM actions
            WHERE symbol = $1
        """
        params = [symbol]

        if since:
            query += " AND timestamp > $2"
            params.append(datetime.fromisoformat(since))

        query += " ORDER BY timestamp DESC LIMIT $" + str(len(params) + 1)
        params.append(limit)

        rows = await conn.fetch(query, *params)

        return [
            {
                "action_id": str(row["action_id"]),
                "timestamp": row["timestamp"].isoformat(),
                "action": row["action"],
                "band": row["band"],
                "score": float(row["score"]),
                "rule_hit": row["rule_hit"]
            }
            for row in rows
        ]

@app.get("/api/provenance/{action_id}")
async def get_provenance(action_id: str):
    """Get full provenance trace for an action"""
    async with pool.acquire() as conn:
        # Get action
        action = await conn.fetchrow(
            "SELECT * FROM actions WHERE action_id = $1",
            action_id
        )

        if not action:
            raise HTTPException(status_code=404, detail="Action not found")

        # Get score
        score = await conn.fetchrow(
            "SELECT * FROM momentum_scores WHERE score_id = $1",
            action["score_id"]
        )

        # Get features
        features = await conn.fetchrow(
            "SELECT * FROM features WHERE feature_id = $1",
            score["feature_id"] if score else None
        )

        # Get median
        median = None
        if features and features["median_id"]:
            median = await conn.fetchrow(
                "SELECT * FROM median_series_10s WHERE median_id = $1",
                features["median_id"]
            )

        # Get source trades (last 10)
        trades = []
        if features:
            trades_rows = await conn.fetch(
                """
                SELECT event_id, price, volume, trade_time
                FROM trades_norm
                WHERE symbol = $1 AND trade_time <= $2
                ORDER BY trade_time DESC LIMIT 10
                """,
                action["symbol"],
                features["timestamp"]
            )
            trades = [dict(row) for row in trades_rows]

        return {
            "action": dict(action),
            "score": dict(score) if score else None,
            "features": dict(features) if features else None,
            "medians": [dict(median)] if median else [],
            "source_trades": trades
        }

@app.get("/api/chart/price")
async def get_price_chart(symbol: str = "BTC-USD", window: str = "5m"):
    """Get OHLCV data for charting"""
    # Parse window (e.g., "5m", "1h", "1d")
    from datetime import timezone
    if window.endswith("m"):
        minutes = int(window[:-1])
        time_ago = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    elif window.endswith("h"):
        hours = int(window[:-1])
        time_ago = datetime.now(timezone.utc) - timedelta(hours=hours)
    else:
        time_ago = datetime.now(timezone.utc) - timedelta(hours=1)

    async with pool.acquire() as conn:
        bars = await conn.fetch(
            """
            SELECT bar_time, open, high, low, close, volume
            FROM bars_1s
            WHERE symbol = $1 AND bar_time > $2
            ORDER BY bar_time ASC
            """,
            symbol, time_ago
        )

        return [
            {
                "time": bar["bar_time"].isoformat(),
                "open": float(bar["open"]),
                "high": float(bar["high"]),
                "low": float(bar["low"]),
                "close": float(bar["close"]),
                "volume": float(bar["volume"])
            }
            for bar in bars
        ]

@app.get("/api/chart/score")
async def get_score_chart(symbol: str = "BTC-USD", window: str = "5m"):
    """Get score time series"""
    from datetime import timezone
    if window.endswith("m"):
        minutes = int(window[:-1])
        time_ago = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    elif window.endswith("h"):
        hours = int(window[:-1])
        time_ago = datetime.now(timezone.utc) - timedelta(hours=hours)
    else:
        time_ago = datetime.now(timezone.utc) - timedelta(hours=1)

    async with pool.acquire() as conn:
        scores = await conn.fetch(
            """
            SELECT timestamp, score
            FROM momentum_scores
            WHERE symbol = $1 AND timestamp > $2
            ORDER BY timestamp ASC
            """,
            symbol, time_ago
        )

        return [
            {
                "time": score["timestamp"].isoformat(),
                "score": float(score["score"])
            }
            for score in scores
        ]

@app.get("/api/metrics")
async def get_metrics():
    """Prometheus-compatible metrics endpoint"""
    async with pool.acquire() as conn:
        # Count metrics
        trades_count = await conn.fetchval("SELECT COUNT(*) FROM trades_norm")
        bars_count = await conn.fetchval("SELECT COUNT(*) FROM bars_1s")
        actions_count = await conn.fetchval("SELECT COUNT(*) FROM actions")

        metrics = []
        metrics.append(f'# HELP trades_total Total number of trades')
        metrics.append(f'# TYPE trades_total counter')
        metrics.append(f'trades_total {trades_count}')

        metrics.append(f'# HELP bars_total Total number of bars')
        metrics.append(f'# TYPE bars_total counter')
        metrics.append(f'bars_total {bars_count}')

        metrics.append(f'# HELP actions_total Total number of actions')
        metrics.append(f'# TYPE actions_total counter')
        metrics.append(f'actions_total {actions_count}')

        return "\n".join(metrics)

@app.get("/", response_class=HTMLResponse)
async def root():
    """Serve the dashboard HTML"""
    return dashboard_html

# Dashboard HTML
dashboard_html = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Trading Signal Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <script src="https://cdn.jsdelivr.net/npm/chartjs-adapter-date-fns"></script>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: #0a0a0a;
            color: #e0e0e0;
        }
        .container { max-width: 1400px; margin: 0 auto; padding: 20px; }
        h1 { margin-bottom: 20px; color: #4fc3f7; }
        .grid { display: grid; grid-template-columns: 2fr 1fr; gap: 20px; margin-bottom: 20px; }
        .card {
            background: #1a1a1a;
            border-radius: 8px;
            padding: 20px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.5);
        }
        .card h2 { margin-bottom: 15px; font-size: 18px; color: #4fc3f7; }
        .chart-container { position: relative; height: 300px; }
        .stats { display: grid; grid-template-columns: repeat(2, 1fr); gap: 15px; }
        .stat {
            background: #2a2a2a;
            padding: 15px;
            border-radius: 6px;
        }
        .stat-label { font-size: 12px; color: #888; margin-bottom: 5px; }
        .stat-value { font-size: 24px; font-weight: bold; }
        .price { color: #4fc3f7; }
        .buy { color: #4caf50; }
        .sell { color: #f44336; }
        .hold { color: #ff9800; }
        table {
            width: 100%;
            border-collapse: collapse;
        }
        th, td {
            padding: 10px;
            text-align: left;
            border-bottom: 1px solid #333;
        }
        th { background: #2a2a2a; }
        .score-gauge {
            width: 200px;
            height: 200px;
            margin: 0 auto;
        }
        .freshness {
            display: inline-block;
            padding: 4px 8px;
            border-radius: 4px;
            font-size: 12px;
            margin-top: 10px;
        }
        .fresh { background: #4caf50; }
        .stale { background: #ff9800; }
        .dead { background: #f44336; }
    </style>
</head>
<body>
    <div class="container">
        <h1>Real-Time Trading Signal System</h1>

        <div class="grid">
            <div class="card">
                <h2>Price Chart (1-second bars)</h2>
                <div class="chart-container">
                    <canvas id="priceChart"></canvas>
                </div>
            </div>

            <div class="card">
                <h2>Current Status</h2>
                <div class="stats">
                    <div class="stat">
                        <div class="stat-label">Price</div>
                        <div class="stat-value price" id="currentPrice">-</div>
                    </div>
                    <div class="stat">
                        <div class="stat-label">Median (10s)</div>
                        <div class="stat-value" id="currentMedian">-</div>
                    </div>
                    <div class="stat">
                        <div class="stat-label">Score</div>
                        <div class="stat-value" id="currentScore">-</div>
                    </div>
                    <div class="stat">
                        <div class="stat-label">Signal</div>
                        <div class="stat-value" id="currentAction">-</div>
                    </div>
                </div>
                <div class="freshness" id="freshnessIndicator">Connecting...</div>
            </div>
        </div>

        <div class="grid">
            <div class="card">
                <h2>Score Timeline</h2>
                <div class="chart-container">
                    <canvas id="scoreChart"></canvas>
                </div>
            </div>

            <div class="card">
                <h2>Recent Actions</h2>
                <table id="actionsTable">
                    <thead>
                        <tr>
                            <th>Time</th>
                            <th>Action</th>
                            <th>Band</th>
                            <th>Score</th>
                        </tr>
                    </thead>
                    <tbody></tbody>
                </table>
            </div>
        </div>
    </div>

    <script>
        // Initialize charts
        const priceCtx = document.getElementById('priceChart').getContext('2d');
        const priceChart = new Chart(priceCtx, {
            type: 'line',
            data: { datasets: [] },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    legend: { display: true }
                },
                scales: {
                    x: { 
                        type: 'time',
                        time: {
                            unit: 'second',
                            displayFormats: {
                                second: 'HH:mm:ss'
                            }
                        },
                        display: true 
                    },
                    y: { display: true }
                }
            }
        });

        const scoreCtx = document.getElementById('scoreChart').getContext('2d');
        const scoreChart = new Chart(scoreCtx, {
            type: 'line',
            data: {
                datasets: [{
                    label: 'Momentum Score',
                    data: [],
                    borderColor: '#4fc3f7',
                    backgroundColor: 'rgba(79, 195, 247, 0.1)',
                    tension: 0.1
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                scales: {
                    x: { type: 'time', display: true },
                    y: {
                        display: true,
                        suggestedMin: -3,
                        suggestedMax: 3
                    }
                }
            }
        });

        // Update functions
        async function updateLatest() {
            try {
                const response = await fetch('/api/latest?symbol=BTC-USD');
                const data = await response.json();

                document.getElementById('currentPrice').textContent =
                    data.price ? `$${data.price.toFixed(2)}` : '-';
                document.getElementById('currentMedian').textContent =
                    data.median_10s ? `$${data.median_10s.toFixed(2)}` : '-';
                document.getElementById('currentScore').textContent =
                    data.score ? data.score.toFixed(2) : '-';

                const actionEl = document.getElementById('currentAction');
                if (data.action) {
                    actionEl.textContent = `${data.action.toUpperCase()} (${data.band})`;
                    actionEl.className = `stat-value ${data.action}`;
                }

                // Update freshness indicator
                const freshnessEl = document.getElementById('freshnessIndicator');
                if (data.freshness_ms < 2000) {
                    freshnessEl.textContent = 'Live';
                    freshnessEl.className = 'freshness fresh';
                } else if (data.freshness_ms < 5000) {
                    freshnessEl.textContent = `Stale (${(data.freshness_ms/1000).toFixed(1)}s)`;
                    freshnessEl.className = 'freshness stale';
                } else {
                    freshnessEl.textContent = `Dead (${(data.freshness_ms/1000).toFixed(1)}s)`;
                    freshnessEl.className = 'freshness dead';
                }
            } catch (error) {
                console.error('Error fetching latest data:', error);
            }
        }

        async function updateCharts() {
            try {
                // Update price chart
                const priceResponse = await fetch('/api/chart/price?symbol=BTC-USD&window=5m');
                const priceData = await priceResponse.json();

                // Note: Chart.js doesn't have built-in candlestick, using line chart instead
                priceChart.data.datasets = [{
                    label: 'Price',
                    data: priceData.map(d => ({ x: d.time, y: d.close })),
                    borderColor: '#4fc3f7',
                    backgroundColor: 'rgba(79, 195, 247, 0.1)',
                    tension: 0.1
                }];
                priceChart.update();

                // Update score chart
                const scoreResponse = await fetch('/api/chart/score?symbol=BTC-USD&window=5m');
                const scoreData = await scoreResponse.json();

                scoreChart.data.datasets[0].data = scoreData.map(d => ({ x: d.time, y: d.score }));
                scoreChart.update();
            } catch (error) {
                console.error('Error updating charts:', error);
            }
        }

        async function updateActions() {
            try {
                const response = await fetch('/api/actions?symbol=BTC-USD&limit=10');
                const actions = await response.json();

                const tbody = document.querySelector('#actionsTable tbody');
                tbody.innerHTML = '';

                actions.forEach(action => {
                    const row = tbody.insertRow();
                    const time = new Date(action.timestamp);
                    row.innerHTML = `
                        <td>${time.toLocaleTimeString()}</td>
                        <td class="${action.action}">${action.action.toUpperCase()}</td>
                        <td>${action.band}</td>
                        <td>${action.score.toFixed(2)}</td>
                    `;
                });
            } catch (error) {
                console.error('Error fetching actions:', error);
            }
        }

        // Auto-refresh
        updateLatest();
        updateCharts();
        updateActions();

        setInterval(updateLatest, 1000);
        setInterval(updateCharts, 5000);
        setInterval(updateActions, 2000);
    </script>
</body>
</html>
"""

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)