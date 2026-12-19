# NSE & MCX Options Data Collector (Upstox API v3)

Production market data collection pipeline for **NSE** and **MCX** built on **Upstox API v3**. Streams live tick data over the v3 protobuf WebSocket into 1-minute bars, reconciles missing bars post-market via Candle v3 REST APIs, enriches rows with underlying spot, India VIX, sequential OI change, and fallback IV/Greeks, and stores everything in standardized monthly ZSTD-compressed **Parquet** files with verified end-of-month `.zip` archiving.

Supports both long-lived **Upstox Analytics Tokens** (no daily refresh) and standard daily **OAuth2 access tokens**.

## Pipeline Architecture

1. **Pre-Market Auth Check** (`auth/upstox_auth.py`) — validates `UPSTOX_ACCESS_TOKEN` against `/v3/market-quote/ltp` (works with read-only Analytics Tokens without a static IP) and optionally sends alerts via webhook or Telegram.
2. **Live WebSocket v3 Streaming** (`ingestion/ws_feed_v3.py`, `ingestion/candle_aggregator.py`) — authorizes via `/v3/feed/market-data-feed/authorize`, subscribes in chunks of up to 100 keys, decodes `MarketDataFeedV3` protobuf frames, and flushes 1-minute bars to `data/staging/<EXCHANGE>/YYYY-MM-DD.parquet`.
3. **Post-Market Reconciliation & ETL** (`ingestion/reconcile_v3.py`) — checks month-end rollover first, backfills missing 1-minute bars via Candle v3 REST API with multi-window rate limiting and `429` exponential backoff, aligns `underlying_spot` / `india_vix` / `oi_change`, computes Black-Scholes (NSE) or Black-76 (MCX) fallback IV & Greeks (`utils/greeks.py`), and atomically updates monthly Parquet files.
4. **Storage & Health Check** (`storage/parquet_manager.py`, `storage/health_check.py`) — uses DuckDB to union, deduplicate on `(timestamp, instrument_key)`, sort, atomically swap via `.tmp.parquet`, archive completed months to CRC-verified `.zip` files, and report EOD completeness and data quality.

## Tracked Universe

Resolved dynamically from Upstox's daily instrument master (`complete.json.gz`, cached under `data/master/`):

| Segment | Instruments | Strike Window (around ATM) |
|---------|-------------|----------------------------|
| **Indices (`spot`)** | `NIFTY`, `INDIAVIX` | — |
| **NSE Equities (`stocks`)** | Nifty 50 constituents (fetched dynamically from `niftyindices.com`, with 50-symbol fallback in `config.py`) | — |
| **NSE Futures (`futures`)** | NIFTY (near/next) & Nifty 50 near futures | — |
| **NSE Options (`options`)** | NIFTY (weekly & monthly) & Nifty 50 liquid options | NIFTY: `±15` strikes; Equities: `±5` strikes |
| **MCX Commodities (`mcx`)** | `CRUDEOIL`, `GOLD`, `NATURALGAS` (near/next futures & active options) | `±10` strikes |

Default strike steps in `config.py`: `NIFTY=50`, `BANKNIFTY=100`, `FINNIFTY=50`, `CRUDEOIL=100`, `GOLD=500`, `NATURALGAS=5`.

## Setup

```bash
git clone https://github.com/trinetraalpha/nse-options-data-collector.git
cd nse-options-data-collector

# Create virtualenv & install dependencies (Python >= 3.11)
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# Configure secrets (never commit .env)
cp .env.example .env
chmod 600 .env
# Edit .env and set UPSTOX_ACCESS_TOKEN
```

### Environment Variables (`.env`)

| Variable | Purpose |
|----------|---------|
| `UPSTOX_ACCESS_TOKEN` | Required. Upstox Analytics Token or daily OAuth access token |
| `UPSTOX_API_KEY`, `UPSTOX_API_SECRET`, `UPSTOX_REDIRECT_URI` | Required only if using the OAuth2 helper (`--login-url` / `--exchange-code`) |
| `ALERT_WEBHOOK_URL` | Optional webhook URL for auth expiry / operational alerts |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | Optional Telegram bot alerts |

### Verify Authentication

```bash
.venv/bin/python pipeline_runner.py --check-auth
```

For daily OAuth token generation (if not using an Analytics Token):

```bash
.venv/bin/python -m auth.upstox_auth --login-url
.venv/bin/python -m auth.upstox_auth --exchange-code <AUTH_CODE>
```

## Automated Scheduling (systemd Timers)

Systemd service and timer units live in `deploy/systemd/`. Install and enable them with:

```bash
bash deploy/install_systemd.sh
```

| Timer | Schedule (IST) | Pipeline Command | Persistent |
|-------|----------------|------------------|------------|
| `upstox-auth-check.timer` | Mon–Fri `08:30` | `--check-auth` | `true` |
| `upstox-mcx-live.timer` | Mon–Fri `08:58` | `--mcx-live` | `false` |
| `upstox-nse-live.timer` | Mon–Fri `09:13` | `--nse-live` | `false` |
| `upstox-nse-reconcile.timer` | Mon–Fri `15:45` | `--nse-reconcile` | `true` |
| `upstox-mcx-reconcile.timer` | Tue–Sat `00:05` | `--mcx-reconcile` | `true` |

Notes:
- Live jobs are `Type=simple` with `Restart=on-failure`, `RestartSec=15`, and `flock` locking (`utils/lock.py`) to prevent overlapping runs.
- Post-midnight `upstox-mcx-reconcile` (`00:05 IST`) automatically resolves to the previous day's trading date.
- Holiday and session-hour checks (`utils/market_hours.py`) exit cleanly on weekends/exchange holidays using Upstox `/v2/market/timings/{date}` and holiday endpoints.

### Operations & Logs

```bash
# Check timer status & next runs
systemctl list-timers 'upstox-*' --no-pager

# Follow live logs via journald
journalctl -u upstox-nse-live.service -u upstox-mcx-live.service -f

# Trigger an auth check immediately
sudo systemctl start upstox-auth-check.service
journalctl -u upstox-auth-check.service -n 20 --no-pager
```

Daily rotating IST logs are also written to `logs/collector_YYYY-MM-DD.log` (30-day retention).

## CLI Usage (`pipeline_runner.py`)

```bash
.venv/bin/python pipeline_runner.py --check-auth
.venv/bin/python pipeline_runner.py --nse-live
.venv/bin/python pipeline_runner.py --nse-reconcile [--date YYYY-MM-DD] [--no-backfill]
.venv/bin/python pipeline_runner.py --mcx-live
.venv/bin/python pipeline_runner.py --mcx-reconcile [--date YYYY-MM-DD] [--no-backfill]
.venv/bin/python pipeline_runner.py --rollover [--date YYYY-MM-DD]
.venv/bin/python pipeline_runner.py --health-check [--date YYYY-MM-DD]
```

## Storage Layout & Schema

```text
data/
├── active/
│   ├── spot/spot_YYYY-MM.parquet
│   ├── futures/futures_YYYY-MM.parquet
│   ├── options/options_YYYY-MM.parquet
│   ├── stocks/stocks_YYYY-MM.parquet
│   └── mcx/mcx_YYYY-MM.parquet
├── archive/
│   └── market_data_YYYY-MM.zip        # CRC-verified monthly archive
├── master/
│   └── complete_YYYY-MM-DD.json.gz    # Daily Upstox instrument master
├── staging/
│   ├── NSE/YYYY-MM-DD.parquet         # Live WS 1m bar staging
│   └── MCX/YYYY-MM-DD.parquet
└── .locks/                            # flock lock files
```

### Standardized 29-Column Parquet Schema (`BACKTEST_SCHEMA`)

| Group | Columns |
|-------|---------|
| **Identity** | `timestamp` (`Asia/Kolkata`), `exchange`, `symbol`, `trading_symbol`, `instrument_key`, `instrument_type` (`IDX`/`EQ`/`FUT`/`OPT`) |
| **Contract** | `expiry`, `strike`, `option_type` (`CE`/`PE`/`NULL`), `dte` |
| **OHLCV & OI** | `open`, `high`, `low`, `close`, `volume`, `vwap`, `oi`, `oi_change` |
| **Top of Book** | `bid_price`, `ask_price`, `bid_qty`, `ask_qty` |
| **Analytics** | `underlying_spot`, `iv`, `delta`, `gamma`, `theta`, `vega`, `india_vix` |

## Testing

```bash
.venv/bin/pytest -v
```

- `tests/test_pipeline.py` covers monthly Parquet append/dedup/zip rollover, protobuf decoding & 1-minute aggregation, Black-Scholes/Black-76 Greeks, DuckDB health check, `flock` locking, and auth validation.
- `tests/test_option_collector.py` covers the legacy snapshot collectors (`collectors/`, `start_collectors.py`).

## Repository Structure

```text
.
├── pipeline_runner.py         # Unified v3 CLI & systemd entrypoint
├── config.py                  # Universe, schema, directories & rate limits
├── pyproject.toml             # Packaging & pytest configuration
├── auth/upstox_auth.py        # Token validation, OAuth helper & alerting
├── universe/instrument_master.py  # Dynamic Upstox master & universe resolver
├── ingestion/
│   ├── ws_feed_v3.py          # Async WebSocket v3 streamer
│   ├── candle_aggregator.py   # Sub-minute tick → 1m bar staging aggregator
│   ├── reconcile_v3.py        # Post-market Candle v3 backfill & ETL
│   └── proto/                 # MarketDataFeedV3 protobuf definitions
├── storage/
│   ├── parquet_manager.py     # Monthly Parquet writers & verified zip rollover
│   └── health_check.py        # DuckDB EOD data quality validator
├── utils/
│   ├── greeks.py              # Black-Scholes & Black-76 fallback IV/Greeks
│   ├── lock.py                # flock-based mutual exclusion
│   ├── logger.py              # Daily IST rotating logger
│   └── market_hours.py        # Exchange timings & holiday resolution
├── deploy/
│   ├── install_systemd.sh     # Installs & enables all 5 systemd timers
│   └── systemd/               # upstox-*.service and upstox-*.timer units
├── collectors/                # Legacy 15-min/EOD/pre-market collectors
├── start_collectors.py        # Legacy collector launcher
├── examples/                  # Sample CSVs & exploration scripts
└── tests/                     # Pipeline & legacy collector tests
```

## Rate Limits & Market Hours

- **WebSocket v3 (`config.py`):** up to `2000` keys in `full` mode (`3000` in greeks mode), subscribed in chunks of `100`.
- **REST Candle v3:** capped at `8 req/sec`, `300 req/min`, and `1,500 req/30 min` with `429` exponential backoff.
- **Session windows (fallback when `/v2/market/timings/{date}` is unavailable):**
  - **NSE / NFO:** `09:15–15:30 IST`
  - **MCX:** `09:00–23:55 IST` (Nov–Feb) / `09:00–23:30 IST` (Mar–Oct)

## License

MIT
