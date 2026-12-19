"""
End-to-End Unit & Dry-Run Rollover Test Suite for Upstox v3 Collector Pipeline.
"""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import zipfile

import duckdb
import pandas as pd
import pytest

from auth.upstox_auth import update_env_token, verify_access_token
from config import BACKTEST_COLUMNS, SEGMENTS
from ingestion.candle_aggregator import MinuteBarAggregator, decode_feed_item
from ingestion.proto import MarketDataFeedV3_pb2 as pb
from ingestion.reconcile_v3 import enrich_market_context
from storage.health_check import run_eod_health_check
from storage.parquet_manager import (
    active_parquet_path,
    append_daily_batch,
    archive_zip_path,
    rollover_if_needed,
)
from universe.instrument_master import InstrumentMeta
from utils.greeks import compute_iv_and_greeks
from utils.lock import LockBusyError, job_lock

IST = timezone(timedelta(hours=5, minutes=30))


def _sample_row(
    ts: datetime,
    segment: str,
    exchange: str,
    symbol: str,
    ikey: str,
    itype: str,
    close: float,
    expiry: str | None = None,
    strike: float | None = None,
    opt_type: str | None = None,
    bid: float | None = None,
    ask: float | None = None,
    oi: int | None = None,
    delta: float | None = None,
) -> dict:
    return {
        "timestamp": ts,
        "exchange": exchange,
        "symbol": symbol,
        "trading_symbol": f"{symbol}_{itype}",
        "instrument_key": ikey,
        "instrument_type": itype,
        "expiry": expiry,
        "strike": strike,
        "option_type": opt_type,
        "open": close - 1.0,
        "high": close + 2.0,
        "low": close - 2.0,
        "close": close,
        "volume": 1000,
        "vwap": close + 0.1,
        "oi": oi,
        "oi_change": 50 if oi is not None else None,
        "bid_price": bid,
        "ask_price": ask,
        "bid_qty": 65 if bid is not None else None,
        "ask_qty": 65 if ask is not None else None,
        "underlying_spot": 25800.0 if itype == "OPT" else None,
        "dte": 4 if expiry else None,
        "iv": 14.2 if delta is not None else None,
        "delta": delta,
        "gamma": 0.001 if delta is not None else None,
        "theta": -8.5 if delta is not None else None,
        "vega": 12.1 if delta is not None else None,
        "india_vix": 13.8,
    }


def test_monthly_append_dedup_and_month_end_zip_rollover(tmp_path: Path):
    """Simulate daily appends in 2026-11 across all 5 segments + rollover on 2026-12-01."""
    active_dir = tmp_path / "active"
    archive_dir = tmp_path / "archive"

    t1 = datetime(2026, 11, 29, 9, 15, tzinfo=IST)
    t2 = datetime(2026, 11, 30, 9, 15, tzinfo=IST)
    t_dec = datetime(2026, 12, 1, 9, 15, tzinfo=IST)

    # 1. Append Day 1 (bare REST bar without bid/ask/delta) & Day 1 WS bar (with bid/ask/delta) -> dedup must keep WS row!
    df_rest = pd.DataFrame([
        _sample_row(t1, "options", "NSE", "NIFTY", "NSE_FO|59306", "OPT", 120.0, "2026-12-01", 25800.0, "CE", oi=50000),
    ])
    df_ws = pd.DataFrame([
        _sample_row(t1, "options", "NSE", "NIFTY", "NSE_FO|59306", "OPT", 121.0, "2026-12-01", 25800.0, "CE", bid=120.8, ask=121.2, oi=50500, delta=0.31),
        _sample_row(t2, "options", "NSE", "NIFTY", "NSE_FO|59306", "OPT", 118.0, "2026-12-01", 25800.0, "CE", bid=117.7, ask=118.1, oi=51000, delta=0.29),
    ])
    append_daily_batch(df_rest, segment="options", year_month="2026-11", active_dir=active_dir)
    append_daily_batch(df_ws, segment="options", year_month="2026-11", active_dir=active_dir)

    opt_nov = pd.read_parquet(active_parquet_path("options", "2026-11", active_dir=active_dir))
    assert list(opt_nov.columns) == BACKTEST_COLUMNS
    assert len(opt_nov) == 2  # t1 deduplicated, keeping WS row
    row_t1 = opt_nov.iloc[0]
    assert row_t1["bid_price"] == 120.8
    assert row_t1["delta"] == 0.31

    # 2. Populate remaining 4 segments (spot, futures, stocks, mcx) for 2026-11 + active 2026-12 spot
    append_daily_batch(pd.DataFrame([_sample_row(t1, "spot", "NSE", "NIFTY", "NSE_INDEX|Nifty 50", "IDX", 25800.0)]), "spot", "2026-11", active_dir=active_dir)
    append_daily_batch(pd.DataFrame([_sample_row(t1, "futures", "NSE", "NIFTY", "NSE_FO|58875", "FUT", 25910.0, "2026-12-29", oi=120000)]), "futures", "2026-11", active_dir=active_dir)
    append_daily_batch(pd.DataFrame([_sample_row(t1, "stocks", "NSE", "RELIANCE", "NSE_EQ|INE002A01018", "EQ", 1310.0)]), "stocks", "2026-11", active_dir=active_dir)
    append_daily_batch(pd.DataFrame([_sample_row(t1, "mcx", "MCX", "CRUDEOIL", "MCX_FO|580377", "FUT", 6120.0, "2026-12-18", oi=45000)]), "mcx", "2026-11", active_dir=active_dir)
    append_daily_batch(pd.DataFrame([_sample_row(t_dec, "spot", "NSE", "NIFTY", "NSE_INDEX|Nifty 50", "IDX", 25850.0)]), "spot", "2026-12", active_dir=active_dir)

    # 3. Trigger month-end rollover on 2026-12-01
    archives = rollover_if_needed(current_date=date(2026, 12, 1), active_dir=active_dir, archive_dir=archive_dir)
    expected_zip = archive_zip_path("2026-11", archive_dir=archive_dir)
    assert archives == [expected_zip]
    assert expected_zip.is_file()

    # Verify zip CRC & all 5 folder/parquet entries intact
    with zipfile.ZipFile(expected_zip, "r") as zf:
        assert zf.testzip() is None
        names = set(zf.namelist())
        for seg in SEGMENTS:
            assert f"{seg}/{seg}_2026-11.parquet" in names

    # Verify completed 2026-11 uncompressed files were removed, while 2026-12 remains active
    for seg in SEGMENTS:
        assert not active_parquet_path(seg, "2026-11", active_dir=active_dir).exists()
    assert active_parquet_path("spot", "2026-12", active_dir=active_dir).is_file()


def test_ws_protobuf_decode_and_1m_aggregation(tmp_path: Path):
    """Verify protobuf FeedResponse -> TickSnapshot -> 1m bar aggregation without faking spreads."""
    t0_ms = int(datetime(2026, 12, 18, 9, 20, 5, tzinfo=IST).timestamp() * 1000)
    t1_ms = int(datetime(2026, 12, 18, 9, 20, 45, tzinfo=IST).timestamp() * 1000)

    meta = InstrumentMeta(
        instrument_key="NSE_FO|59306",
        exchange="NSE",
        symbol="NIFTY",
        trading_symbol="NIFTY 25800 CE 22 DEC 26",
        instrument_type="OPT",
        storage_segment="options",
        expiry="2026-12-22",
        strike=25800.0,
        option_type="CE",
        underlying_key="NSE_INDEX|Nifty 50",
        lot_size=65,
        weekly=True,
    )
    agg = MinuteBarAggregator({meta.instrument_key: meta}, exchange="NSE", staging_dir=tmp_path)

    for ts_ms, px, vtt, oi in ((t0_ms, 100.0, 5000, 100000), (t1_ms, 104.0, 5260, 100500)):
        resp = pb.FeedResponse()
        resp.type = pb.live_feed
        resp.currentTs = ts_ms
        f = resp.feeds[meta.instrument_key]
        mf = f.fullFeed.marketFF
        mf.ltpc.ltp = px
        mf.ltpc.ltt = ts_ms
        mf.ltpc.ltq = 65
        mf.vtt = vtt
        mf.oi = oi
        mf.iv = 0.145
        q = mf.marketLevel.bidAskQuote.add()
        q.bidP, q.bidQ, q.askP, q.askQ = px - 0.5, 130, px + 0.5, 195
        mf.optionGreeks.delta = 0.305
        mf.optionGreeks.gamma = 0.0009
        mf.optionGreeks.theta = -11.2
        mf.optionGreeks.vega = 9.4

        raw = resp.SerializeToString()
        parsed = pb.FeedResponse()
        parsed.ParseFromString(raw)
        snap = decode_feed_item(meta.instrument_key, parsed.feeds[meta.instrument_key], parsed.currentTs)
        assert snap is not None
        agg.ingest_tick(snap)

    written = agg.flush_to_staging(trade_date_str="2026-12-18", flush_all=True)
    assert written == 1
    st_df = pd.read_parquet(tmp_path / "NSE" / "2026-12-18.parquet")
    assert len(st_df) == 1
    r = st_df.iloc[0]
    assert r["open"] == 100.0 and r["high"] == 104.0 and r["close"] == 104.0
    assert r["volume"] == 260
    assert r["bid_price"] == 103.5 and r["ask_price"] == 104.5
    assert r["bid_qty"] == 130 and r["ask_qty"] == 195
    assert abs(r["iv"] - 14.5) < 1e-3
    assert abs(r["delta"] - 0.305) < 1e-4


def test_greeks_bs_and_black76_and_enrichment():
    """Verify Black-Scholes (NSE) & Black-76 (MCX) fallback computation + context alignment."""
    bs = compute_iv_and_greeks(105.0, 25800.0, 25800.0, 7.0 / 365.0, "CE", black76=False)
    assert bs["iv"] is not None and 5.0 < bs["iv"] < 40.0
    assert 0.45 < bs["delta"] < 0.65

    b76 = compute_iv_and_greeks(180.0, 6000.0, 6000.0, 14.0 / 365.0, "PE", black76=True)
    assert b76["iv"] is not None and 10.0 < b76["iv"] < 80.0
    assert -0.60 < b76["delta"] < -0.40

    ts = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    m_spot = InstrumentMeta("NSE_INDEX|Nifty 50", "NSE", "NIFTY", "NIFTY", "IDX", "spot", None, None, None, None, 1)
    m_vix = InstrumentMeta("NSE_INDEX|India VIX", "NSE", "INDIAVIX", "INDIA VIX", "IDX", "spot", None, None, None, None, 1)
    m_opt = InstrumentMeta("NSE_FO|59306", "NSE", "NIFTY", "NIFTY 25800 CE 22 DEC 26", "OPT", "options", "2026-12-22", 25800.0, "CE", "NSE_INDEX|Nifty 50", 65)

    df_raw = pd.DataFrame([
        {**_sample_row(ts, "spot", "NSE", "NIFTY", "NSE_INDEX|Nifty 50", "IDX", 25800.0), "india_vix": None},
        {**_sample_row(ts, "spot", "NSE", "INDIAVIX", "NSE_INDEX|India VIX", "IDX", 14.25), "india_vix": None},
        {**_sample_row(ts, "options", "NSE", "NIFTY", "NSE_FO|59306", "OPT", 105.0, "2026-12-22", 25800.0, "CE", oi=90000), "underlying_spot": None, "india_vix": None, "iv": None, "delta": None},
    ])
    enriched = enrich_market_context(df_raw, {m.instrument_key: m for m in (m_spot, m_vix, m_opt)}, date(2026, 12, 18))
    opt_row = enriched[enriched["instrument_type"] == "OPT"].iloc[0]
    assert opt_row["underlying_spot"] == 25800.0
    assert opt_row["india_vix"] == 14.25
    assert opt_row["delta"] is not None and opt_row["iv"] is not None


def test_eod_health_check_and_flock_and_auth(tmp_path: Path):
    """Verify DuckDB EOD health check, flock concurrency exclusion, and env token check/update."""
    active_dir = tmp_path / "active"
    t1 = datetime(2026, 12, 18, 9, 15, tzinfo=IST)
    append_daily_batch(
        pd.DataFrame([_sample_row(t1, "spot", "NSE", "NIFTY", "NSE_INDEX|Nifty 50", "IDX", 25800.0)]),
        segment="spot", year_month="2026-12", active_dir=active_dir,
    )
    summary = run_eod_health_check(trade_date=date(2026, 12, 18), exchange="NSE", active_dir=active_dir)
    assert summary["segments"]["spot"]["day_rows"] == 1
    assert summary["segments"]["spot"]["null_or_zero_close"] == 0

    with job_lock("test_unit_lock"):
        with pytest.raises(LockBusyError):
            with job_lock("test_unit_lock"):
                pass

    env_file = tmp_path / ".env"
    env_file.write_text("UPSTOX_API_KEY=abc\nUPSTOX_ACCESS_TOKEN=old_tok\n", encoding="utf-8")
    update_env_token("fresh_tok_123", env_path=env_file)
    assert "UPSTOX_ACCESS_TOKEN=fresh_tok_123" in env_file.read_text(encoding="utf-8")

    ok, msg = verify_access_token(token="your_upstox_access_token", alert_on_failure=False)
    assert not ok and "missing or placeholder" in msg
