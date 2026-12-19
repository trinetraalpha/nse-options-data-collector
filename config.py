"""
Configuration — Upstox API v3 pipeline universe, storage segments, schema, and limits.
"""

import os
from pathlib import Path

import pyarrow as pa

ROOT_DIR = Path(__file__).resolve().parent
DATA_DIR = ROOT_DIR / "data"
ACTIVE_DIR = DATA_DIR / "active"
ARCHIVE_DIR = DATA_DIR / "archive"
STAGING_DIR = DATA_DIR / "staging"
MASTER_DIR = DATA_DIR / "master"
LOCK_DIR = DATA_DIR / ".locks"
LOG_DIR = ROOT_DIR / "logs"

SEGMENTS = ("spot", "futures", "options", "stocks", "mcx")

# Upstox API Base URLs & Public Instrument Master
UPSTOX_V2_BASE = "https://api.upstox.com/v2"
UPSTOX_V3_BASE = "https://api.upstox.com/v3"
INSTRUMENT_MASTER_URL = "https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz"
NIFTY50_CONSTITUENTS_URL = "https://www.niftyindices.com/IndexConstituent/ind_nifty50list.csv"

# Upstox API Rate & WebSocket Limits (Standard Plan)
WS_MAX_KEYS_FULL = 2000
WS_MAX_KEYS_GREEKS = 3000
WS_SUBSCRIBE_CHUNK = 100
REST_MAX_REQ_PER_SEC = 8.0      # Safe headroom below 50 req/sec
REST_MAX_REQ_PER_MIN = 300      # Safe headroom below 500 req/min
REST_MAX_REQ_PER_30M = 1500     # Safe headroom below 2,000 req/30 min

# Target Universe
INDICES = {
    "NIFTY": "NSE_INDEX|Nifty 50",
    "INDIAVIX": "NSE_INDEX|India VIX",
}

MCX_COMMODITIES = ["CRUDEOIL", "GOLD", "NATURALGAS"]

# Option Strike Windows Around ATM
NIFTY_OPTION_STRIKES_EACH_SIDE = 15
EQUITY_OPTION_STRIKES_EACH_SIDE = 5
MCX_OPTION_STRIKES_EACH_SIDE = 10

# Verified NIFTY 50 Constituent Symbols (Fallback if dynamic fetch is offline)
NIFTY_50_STOCKS = [
    "ADANIENT", "ADANIPORTS", "APOLLOHOSP", "ASIANPAINT", "AXISBANK",
    "BAJAJ-AUTO", "BAJFINANCE", "BAJAJFINSV", "BEL", "BHARTIARTL",
    "BSE", "CIPLA", "COALINDIA", "DRREDDY", "EICHERMOT",
    "ETERNAL", "GRASIM", "HCLTECH", "HDFCBANK", "HDFCLIFE",
    "HINDALCO", "HINDUNILVR", "ICICIBANK", "INDIGO", "INFY",
    "ITC", "JIOFIN", "JSWSTEEL", "KOTAKBANK", "LT",
    "M&M", "MARUTI", "NESTLEIND", "NTPC", "ONGC",
    "POWERGRID", "RELIANCE", "SBILIFE", "SHRIRAMFIN", "SBIN",
    "SUNPHARMA", "TCS", "TATACONSUM", "TATAMOTORS", "TATASTEEL",
    "TECHM", "TITAN", "TRENT", "ULTRACEMCO", "WIPRO",
]

# Legacy compatibility aliases
STOCKS = NIFTY_50_STOCKS
COMMODITIES = MCX_COMMODITIES
ALL_SYMBOLS = list(INDICES.keys()) + STOCKS + COMMODITIES

STRIKE_STEP = {
    "NIFTY": 50,
    "BANKNIFTY": 100,
    "FINNIFTY": 50,
    "CRUDEOIL": 100,
    "GOLD": 500,
    "NATURALGAS": 5,
}

INSTRUMENT_KEYS = {
    "NIFTY": "NSE_INDEX|Nifty 50",
    "INDIAVIX": "NSE_INDEX|India VIX",
    "VIX": "NSE_INDEX|India VIX",
    "CRUDEOIL": "MCX_FO|CRUDEOIL",
    "GOLD": "MCX_FO|GOLD",
    "NATURALGAS": "MCX_FO|NATURALGAS",
}

DEFAULT_LOT_SIZES = {
    "NIFTY": 65,
    "CRUDEOIL": 100,
    "GOLD": 100,
    "NATURALGAS": 1250,
}

# Standardized Backtesting-Grade 29-Column Parquet Schema
BACKTEST_SCHEMA = pa.schema([
    pa.field("timestamp", pa.timestamp("us", tz="Asia/Kolkata"), nullable=False),
    pa.field("exchange", pa.string(), nullable=False),
    pa.field("symbol", pa.string(), nullable=False),
    pa.field("trading_symbol", pa.string(), nullable=False),
    pa.field("instrument_key", pa.string(), nullable=False),
    pa.field("instrument_type", pa.string(), nullable=False),  # IDX, EQ, FUT, OPT
    pa.field("expiry", pa.string(), nullable=True),
    pa.field("strike", pa.float64(), nullable=True),
    pa.field("option_type", pa.string(), nullable=True),       # CE, PE, or NULL
    pa.field("open", pa.float64(), nullable=True),
    pa.field("high", pa.float64(), nullable=True),
    pa.field("low", pa.float64(), nullable=True),
    pa.field("close", pa.float64(), nullable=True),
    pa.field("volume", pa.int64(), nullable=True),
    pa.field("vwap", pa.float64(), nullable=True),
    pa.field("oi", pa.int64(), nullable=True),
    pa.field("oi_change", pa.int64(), nullable=True),
    pa.field("bid_price", pa.float64(), nullable=True),
    pa.field("ask_price", pa.float64(), nullable=True),
    pa.field("bid_qty", pa.int64(), nullable=True),
    pa.field("ask_qty", pa.int64(), nullable=True),
    pa.field("underlying_spot", pa.float64(), nullable=True),
    pa.field("dte", pa.int32(), nullable=True),
    pa.field("iv", pa.float64(), nullable=True),
    pa.field("delta", pa.float64(), nullable=True),
    pa.field("gamma", pa.float64(), nullable=True),
    pa.field("theta", pa.float64(), nullable=True),
    pa.field("vega", pa.float64(), nullable=True),
    pa.field("india_vix", pa.float64(), nullable=True),
])

BACKTEST_COLUMNS = [f.name for f in BACKTEST_SCHEMA]


def ensure_directories() -> None:
    """Create all active, archive, staging, master, lock, and log directories."""
    for base in (DATA_DIR, ACTIVE_DIR, ARCHIVE_DIR, STAGING_DIR, MASTER_DIR, LOCK_DIR, LOG_DIR):
        base.mkdir(parents=True, exist_ok=True)
    for seg in SEGMENTS:
        (ACTIVE_DIR / seg).mkdir(parents=True, exist_ok=True)
    for exch in ("NSE", "MCX"):
        (STAGING_DIR / exch).mkdir(parents=True, exist_ok=True)


def load_env(path: Path | None = None) -> int:
    """Load .env file into os.environ without overwriting existing environment variables."""
    env_path = path or (ROOT_DIR / ".env")
    if not env_path.is_file():
        return 0
    loaded = 0
    with open(env_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, val = line.partition("=")
            key = key.strip()
            val = val.strip().strip("'\"")
            if key and key not in os.environ:
                os.environ[key] = val
                loaded += 1
    return loaded
