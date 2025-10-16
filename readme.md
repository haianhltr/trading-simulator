# Real-Time Trading Signal System

A comprehensive real-time trading signal system that processes cryptocurrency market data through a multi-stage pipeline to generate trading signals based on momentum analysis using a sliding window median approach.

## System Overview

The system implements a complete data pipeline:
1. **Mock Market Server** - Simulates cryptocurrency exchange data feed
2. **Collector Worker** - Ingests and validates market ticks
3. **Bar Aggregator** - Creates 1-second OHLCV bars from trades
4. **Median Worker** - Calculates rolling medians using two-heap algorithm
5. **Features Worker** - Engineers features from medians
6. **Scorer Worker** - Combines features into momentum scores
7. **Executor Worker** - Generates trading actions from scores
8. **API & UI Server** - REST API and web dashboard

## Quick Start

### Prerequisites

- Docker and Docker Compose installed
- Python 3.11+ (for local development)
- At least 4GB RAM available

### Setup and Run

1. **Clone the repository**:
```bash
git clone <repository-url>
cd sliding-window-median
```

2. **Start the entire system**:
```bash
docker-compose up -d
```

This will start:
- PostgreSQL with TimescaleDB on port 5432
- Mock Market Server on port 8000
- API/Dashboard on port 8080
- All worker services

3. **Access the dashboard**:
```
http://localhost:8080
```

4. **Check system health**:
```bash
# Check all services are running
docker-compose ps

# View logs
docker-compose logs -f collector

# Check database
docker-compose exec postgres psql -U admin -d trading_signals -c "SELECT COUNT(*) FROM trades_norm;"
```

## Testing

### Run Test Scenarios

The mock server includes several test scenarios:

```bash
# Flash crash scenario (10% drop in 2 seconds)
curl -X POST http://localhost:8000/control/mode \
  -H "Content-Type: application/json" \
  -d '{"mode": "scripted", "params": {"scenario": "flash_crash"}}'

# Volume spike (10x volume)
curl -X POST http://localhost:8000/control/mode \
  -H "Content-Type: application/json" \
  -d '{"mode": "scripted", "params": {"scenario": "volume_spike"}}'
```

## Local Development

### Using Virtual Environment

```bash
# Create virtual environment
python -m venv venv

# Activate (Windows)
venv\Scripts\activate.bat

# Activate (Linux/Mac)
source venv/bin/activate
```

## API Endpoints

### Mock Market Server (Port 8000)
- `GET /health` - Health check
- `GET /trades?limit=N` - Get recent trades
- `WS /ws` - WebSocket stream
- `POST /control/mode` - Change generator mode

### API Server (Port 8080)
- `GET /` - Dashboard UI
- `GET /api/latest?symbol=BTC-USD` - Latest data
- `GET /api/actions?symbol=BTC-USD&limit=100` - Recent actions
- `GET /api/provenance/{action_id}` - Full trace

## Documentation

- See `docs/initial.md` for complete system specification
- Each worker has its own README in its directory

## License

MIT License