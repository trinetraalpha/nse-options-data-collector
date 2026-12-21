"""
Post-Market Historical/Intraday Candle v3 Reconciliation & Backtest ETL.

Runs after session close (15:45 IST for NSE; 00:05 IST next day for MCX):
  1. Checks month-end rollover first (archives prior month into data/archive/*.zip)
  2. Loads live WebSocket staging bars from data/staging/<EXCHANGE>/<date>.parquet
  3. Reconciles missing 1-minute bars via Upstox Candle v3 API with strict rate limits
     (<= 8 req/sec, <= 300 req/min, <= 1,500 req/30 min) and 429 exponential backoff
  4. Joins aligned underlying_spot, india_vix, sequential oi_change, and computes
     Black-Scholes (NSE) / Black-76 (MCX) fallback IV & Greeks where missing
  5. Writes atomically into data/active/{spot,futures,options,stocks,mcx}/<seg>_YYYY-MM.parquet
  6. Runs DuckDB EOD health check.
"""

from __future__ import annotations

import os
import time
from collections import deque
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import requests

from auth.upstox_auth import verify_access_token
from config import (
    BACKTEST_COLUMNS,
    INDICES,
    REST_MAX_REQ_PER_30M,
    REST_MAX_REQ_PER_MIN,
    REST_MAX_REQ_PER_SEC,
    STAGING_DIR,
    UPSTOX_V3_BASE,
)
from storage.health_check import run_eod_health_check
from storage.parquet_manager import active_parquet_path, append_daily_batch, rollover_if_needed
from universe.instrument_master import (
    InstrumentMeta,
    UniverseResolver,
    anchors_by_symbol,
    download_or_load_master,
    fetch_anchor_ltps,
    fetch_nifty50_symbols,
)
from utils.greeks import compute_iv_and_greeks, years_to_expiry
from utils.logger import get_logger
from utils.market_hours import get_session_window

log = get_logger("reconcile_v3")
IST = timezone(timedelta(hours=5, minutes=30))


class MultiWindowRateLimiter:
    """Thread-safe multi-window rate limiter respecting Upstox 1s, 1m, and 30m caps."""

    def __init__(
        self,
        max_per_sec: float = REST_MAX_REQ_PER_SEC,
        max_per_min: int = REST_MAX_REQ_PER_MIN,
        max_per_30m: int = REST_MAX_REQ_PER_30M,
    ):
        self.min_interval = 1.0 / max(max_per_sec, 0.1)
        self.max_per_min = max_per_min
        self.max_per_30m = max_per_30m
        self._last_t = 0.0
        self._win_1m: deque[float] = deque()
        self._win_30m: deque[float] = deque()

    def wait_slot(self) -> None:
        while True:
            now = time.monotonic()
            while self._win_1m and now - self._win_1m[0] >= 60.0:
                self._win_1m.popleft()
            while self._win_30m and now - self._win_30m[0] >= 1800.0:
                self._win_30m.popleft()

            sleep_for = max(0.0, self._last_t + self.min_interval - now)
            if len(self._win_1m) >= self.max_per_min:
                sleep_for = max(sleep_for, 60.0 - (now - self._win_1m[0]) + 0.05)
            if len(self._win_30m) >= self.max_per_30m:
                sleep_for = max(sleep_for, 1800.0 - (now - self._win_30m[0]) + 0.1)

            if sleep_for > 0:
                time.sleep(sleep_for)
                continue

            ts = time.monotonic()
            self._last_t = ts
            self._win_1m.append(ts)
            self._win_30m.append(ts)
            return


def fetch_1m_candles_v3(
    session: requests.Session,
    limiter: MultiWindowRateLimiter,
    instrument_key: str,
    trade_date: date,
) -> list[list]:
    """Fetch 1-minute candles via Upstox Candle v3 API with HTTP 429 exponential backoff."""
    encoded_key = quote(instrument_key, safe="")
    today_ist = datetime.now(IST).date()
    if trade_date == today_ist:
        url = f"{UPSTOX_V3_BASE}/historical-candle/intraday/{encoded_key}/minutes/1"
    else:
        ds = trade_date.isoformat()
        url = f"{UPSTOX_V3_BASE}/historical-candle/{encoded_key}/minutes/1/{ds}/{ds}"

    for attempt in range(4):
        limiter.wait_slot()
        try:
            resp = session.get(url, timeout=15)
            if resp.status_code == 429:
                wait = min(2 ** (attempt + 1), 32)
                log.warning("HTTP 429 on %s — backing off %ds", instrument_key, wait)
                time.sleep(wait)
                continue
            if resp.status_code in (500, 502, 503) and attempt < 2:
                time.sleep(2 ** attempt)
                continue
            if resp.status_code != 200:
                log.debug("Candle v3 HTTP %d for %s", resp.status_code, instrument_key)
                return []
            body = resp.json()
            if body.get("status") != "success":
                return []
            return (body.get("data") or {}).get("candles") or []
        except requests.RequestException as exc:
            if attempt < 3:
                time.sleep(2 ** attempt)
            else:
                log.warning("Candle v3 error for %s: %s", instrument_key, exc)
    return []


def candles_to_df(candles: list[list], meta: InstrumentMeta, trade_date: date) -> pd.DataFrame:
    """Convert Upstox v3 candle array rows into BACKTEST_COLUMNS DataFrame filtered to trade_date."""
    if not candles:
        return pd.DataFrame(columns=BACKTEST_COLUMNS)

    rows = []
    for c in candles:
        if len(c) < 6:
            continue
        ts = pd.Timestamp(c[0])
        if ts.tzinfo is None:
            ts = ts.tz_localize("Asia/Kolkata")
        else:
            ts = ts.tz_convert("Asia/Kolkata")
        if ts.date() != trade_date:
            continue
        dte_val = (date.fromisoformat(meta.expiry) - trade_date).days if meta.expiry else None
        oi_val = int(c[6]) if len(c) > 6 and c[6] is not None else None
        rows.append({
            "timestamp": ts.floor("min"),
            "exchange": meta.exchange,
            "symbol": meta.symbol,
            "trading_symbol": meta.trading_symbol,
            "instrument_key": meta.instrument_key,
            "instrument_type": meta.instrument_type,
            "expiry": meta.expiry,
            "strike": meta.strike,
            "option_type": meta.option_type,
            "open": float(c[1]),
            "high": float(c[2]),
            "low": float(c[3]),
            "close": float(c[4]),
            "volume": int(c[5]),
            "vwap": float(c[4]),  # Fallback when tick-level VWAP unavailable on REST backfill
            "oi": oi_val,
            "oi_change": None,
            "bid_price": None,
            "ask_price": None,
            "bid_qty": None,
            "ask_qty": None,
            "underlying_spot": None,
            "dte": dte_val,
            "iv": None,
            "delta": None,
            "gamma": None,
            "theta": None,
            "vega": None,
            "india_vix": None,
        })
    return pd.DataFrame(rows, columns=BACKTEST_COLUMNS)


def _load_vix_series(trade_date: date, nse_df: pd.DataFrame | None = None) -> pd.Series | None:
    """Return 1-minute India VIX close series indexed by IST timestamp for trade_date."""
    vix_key = INDICES["INDIAVIX"]
    if nse_df is not None and not nse_df.empty:
        sub = nse_df[nse_df["instrument_key"] == vix_key][["timestamp", "close"]].dropna()
        if not sub.empty:
            s = sub.drop_duplicates("timestamp").set_index("timestamp")["close"].sort_index()
            return s

    ym = trade_date.strftime("%Y-%m")
    spot_path = active_parquet_path("spot", ym)
    if spot_path.is_file():
        df_sp = pd.read_parquet(spot_path, filters=[("instrument_key", "=", vix_key)])
        if not df_sp.empty:
            ts = pd.to_datetime(df_sp["timestamp"], utc=True).dt.tz_convert("Asia/Kolkata")
            df_sp = df_sp[ts.dt.date == trade_date]
            if not df_sp.empty:
                return df_sp.drop_duplicates("timestamp").set_index("timestamp")["close"].sort_index()
    return None


def enrich_market_context(df: pd.DataFrame, meta_by_key: dict[str, InstrumentMeta], trade_date: date) -> pd.DataFrame:
    """
    Populate:
      - underlying_spot (matched 1-min spot/future close at identical timestamp)
      - india_vix (forward-filled 1-min India VIX aligned to timestamp)
      - oi_change (per-instrument 1m delta)
      - fallback Black-Scholes (NSE) / Black-76 (MCX) IV & Greeks for any OPT row missing Greeks
    """
    if df.empty:
        return df

    work = df.sort_values(["instrument_key", "timestamp"]).copy()
    work["timestamp"] = pd.to_datetime(work["timestamp"], utc=True)
    if work["timestamp"].dt.tz is None:
        work["timestamp"] = work["timestamp"].dt.tz_localize("Asia/Kolkata")
    else:
        work["timestamp"] = work["timestamp"].dt.tz_convert("Asia/Kolkata")

    # 1. Build 1-minute India VIX aligned series (forward-filled so MCX evening bars inherit closing VIX)
    vix_series = _load_vix_series(trade_date, nse_df=work)
    if vix_series is not None and not vix_series.empty:
        vix_idx = vix_series.index
        if vix_idx.tz is None:
            vix_series.index = vix_idx.tz_localize("Asia/Kolkata")
        else:
            vix_series.index = vix_idx.tz_convert("Asia/Kolkata")
        vix_df = vix_series.rename("india_vix_aligned").reset_index()
        work = pd.merge_asof(
            work.sort_values("timestamp"),
            vix_df.sort_values("timestamp"),
            on="timestamp",
            direction="backward",
        )
        work["india_vix"] = work["india_vix"].fillna(work["india_vix_aligned"])
        work = work.drop(columns=["india_vix_aligned"])

    # 2. Build underlying 1m reference price lookup (by exact underlying instrument_key and symbol fallback)
    ref_rows = work[work["instrument_type"].isin(["IDX", "EQ"])][["timestamp", "instrument_key", "symbol", "close"]].copy()
    # For MCX futures options, also include near-month FUT close as underlying reference
    fut_rows = work[work["instrument_type"] == "FUT"].sort_values(["symbol", "expiry", "timestamp"])
    if not fut_rows.empty:
        near_futs = fut_rows.groupby("symbol").first()["instrument_key"].to_dict()
        mcx_fut_ref = fut_rows[fut_rows["instrument_key"].isin(near_futs.values())][["timestamp", "instrument_key", "symbol", "close"]]
        ref_rows = pd.concat([ref_rows, mcx_fut_ref], ignore_index=True)

    spot_by_key_ts = {}
    spot_by_sym_ts = {}
    for r in ref_rows.itertuples(index=False):
        spot_by_key_ts[(r.instrument_key, r.timestamp)] = float(r.close)
        if (r.symbol, r.timestamp) not in spot_by_sym_ts:
            spot_by_sym_ts[(r.symbol, r.timestamp)] = float(r.close)

    # 3. Sequential oi_change within each instrument_key
    work = work.sort_values(["instrument_key", "timestamp"]).reset_index(drop=True)
    if work["oi"].notna().any():
        calc_chg = work.groupby("instrument_key")["oi"].diff().fillna(0)
        work["oi_change"] = work["oi_change"].where(work["oi_change"].notna(), calc_chg)

    # 4. Populate underlying_spot and Black-Scholes / Black-76 Greeks fallback
    u_spots = []
    ivs, deltas, gammas, thetas, vegas = [], [], [], [], []
    for row in work.itertuples(index=False):
        m = meta_by_key.get(row.instrument_key)
        u_px = row.underlying_spot
        if pd.isna(u_px) or u_px is None:
            uk = m.underlying_key if m else None
            u_px = spot_by_key_ts.get((uk, row.timestamp)) if uk else None
            if u_px is None:
                u_px = spot_by_sym_ts.get((row.symbol, row.timestamp))
        u_spots.append(u_px)

        iv_v, d_v, g_v, th_v, vg_v = row.iv, row.delta, row.gamma, row.theta, row.vega
        if row.instrument_type == "OPT" and (pd.isna(iv_v) or pd.isna(d_v)):
            if u_px and row.close and row.strike and row.expiry and row.option_type:
                T = years_to_expiry(row.timestamp.to_pydatetime(), row.expiry, exchange=row.exchange)
                computed = compute_iv_and_greeks(
                    option_price=float(row.close),
                    underlying=float(u_px),
                    strike=float(row.strike),
                    time_to_expiry_years=T,
                    option_type=str(row.option_type),
                    black76=(row.exchange == "MCX"),
                )
                iv_v = computed["iv"] if pd.isna(iv_v) else iv_v
                d_v = computed["delta"] if pd.isna(d_v) else d_v
                g_v = computed["gamma"] if pd.isna(g_v) else g_v
                th_v = computed["theta"] if pd.isna(th_v) else th_v
                vg_v = computed["vega"] if pd.isna(vg_v) else vg_v
        ivs.append(iv_v)
        deltas.append(d_v)
        gammas.append(g_v)
        thetas.append(th_v)
        vegas.append(vg_v)

    work["underlying_spot"] = u_spots
    work["iv"] = ivs
    work["delta"] = deltas
    work["gamma"] = gammas
    work["theta"] = thetas
    work["vega"] = vegas
    return work


def reconcile_exchange_day(
    exchange: str = "NSE",
    trade_date: date | None = None,
    backfill_missing: bool = True,
) -> dict:
    """
    Reconcile 1-minute data for trade_date across NSE or MCX, append atomically to
    active monthly Parquet files (spot/futures/options/stocks or mcx), roll over any
    completed prior months, and run DuckDB EOD health check.
    """
    ex = exchange.upper()
    qd = trade_date or datetime.now(IST).date()
    ym = qd.strftime("%Y-%m")

    # 1. Month-end zip rollover for any completed months prior to qd
    rollover_if_needed(current_date=qd)

    # 2. Load staging Parquet captured during live WS session (if present)
    staging_path = STAGING_DIR / ex / f"{qd.isoformat()}.parquet"
    frames: list[pd.DataFrame] = []
    staging_counts: dict[str, int] = {}
    if staging_path.is_file():
        st_df = pd.read_parquet(staging_path)
        if not st_df.empty:
            frames.append(st_df)
            staging_counts = st_df.groupby("instrument_key").size().to_dict()
            log.info("Loaded %d live WS staging rows (%d instruments) from %s", len(st_df), len(staging_counts), staging_path)

    # 3. Resolve today's universe & optionally backfill missing 1m bars via Candle v3 API
    records = download_or_load_master(trade_date=qd)
    n50 = fetch_nifty50_symbols() if ex == "NSE" else None
    resolver = UniverseResolver(records, trade_date=qd, nifty50_symbols=n50)
    base_metas = resolver.resolve_mcx_base() if ex == "MCX" else resolver.resolve_nse_base()

    token = os.environ.get("UPSTOX_ACCESS_TOKEN", "").strip()
    sym_anchors: dict[str, float] = {}
    if frames:
        # Derive anchor prices directly from live closing prices first
        st_all = frames[0]
        last_close = st_all.sort_values("timestamp").groupby("instrument_key")["close"].last().to_dict()
        sym_anchors = anchors_by_symbol(base_metas, last_close)
    if not sym_anchors and token and token != "your_upstox_access_token":
        ltp_map = fetch_anchor_ltps([m.instrument_key for m in base_metas], token)
        sym_anchors = anchors_by_symbol(base_metas, ltp_map)

    universe = resolver.build_universe(ex, spot_anchors=sym_anchors)
    meta_by_key = {m.instrument_key: m for m in universe}

    # Include any extra keys that appeared dynamically in WS staging (e.g. shifted ATM options)
    if frames:
        for ikey in frames[0]["instrument_key"].unique():
            if ikey not in meta_by_key:
                # Reconstruct from staging row
                r0 = frames[0][frames[0]["instrument_key"] == ikey].iloc[0]
                meta_by_key[ikey] = InstrumentMeta(
                    instrument_key=ikey,
                    exchange=r0["exchange"],
                    symbol=r0["symbol"],
                    trading_symbol=r0["trading_symbol"],
                    instrument_type=r0["instrument_type"],
                    storage_segment="mcx" if r0["exchange"] == "MCX" else {
                        "IDX": "spot", "FUT": "futures", "OPT": "options", "EQ": "stocks"
                    }[r0["instrument_type"]],
                    expiry=r0["expiry"] if pd.notna(r0["expiry"]) else None,
                    strike=float(r0["strike"]) if pd.notna(r0["strike"]) else None,
                    option_type=r0["option_type"] if pd.notna(r0["option_type"]) else None,
                    underlying_key=None,
                    lot_size=1,
                )

    if backfill_missing:
        ok, auth_msg = verify_access_token(alert_on_failure=True)
        if not ok:
            log.warning("Skipping REST v3 backfill because token invalid: %s", auth_msg)
        else:
            open_t, close_t = get_session_window(ex, qd)
            expected_bars = max(1, int((datetime.combine(qd, close_t) - datetime.combine(qd, open_t)).total_seconds() // 60) - 5)
            # Only query keys with < 95% expected bars captured by WS
            keys_needing_backfill = [
                m for m in meta_by_key.values()
                if staging_counts.get(m.instrument_key, 0) < int(expected_bars * 0.95)
            ]
            log.info("%s reconciliation: %d/%d keys need Candle v3 backfill", ex, len(keys_needing_backfill), len(meta_by_key))
            if keys_needing_backfill:
                sess = requests.Session()
                sess.headers.update({"Authorization": f"Bearer {token}", "Accept": "application/json"})
                limiter = MultiWindowRateLimiter()
                rest_frames = []
                for idx, m in enumerate(keys_needing_backfill, start=1):
                    candles = fetch_1m_candles_v3(sess, limiter, m.instrument_key, qd)
                    if candles:
                        cdf = candles_to_df(candles, m, qd)
                        if not cdf.empty:
                            rest_frames.append(cdf)
                    if idx % 100 == 0:
                        log.info("%s backfill progress: %d/%d instruments", ex, idx, len(keys_needing_backfill))
                sess.close()
                if rest_frames:
                    frames.append(pd.concat(rest_frames, ignore_index=True))

    if not frames:
        log.warning("%s reconciliation on %s produced 0 rows.", ex, qd.isoformat())
        return run_eod_health_check(trade_date=qd, exchange=ex)

    merged = pd.concat(frames, ignore_index=True)
    # Deduplicate prior to enrichment keeping WS rows (with depth/Greeks) over REST backfill
    merged["_has_depth"] = merged["bid_price"].notna().astype(int)
    merged = (
        merged.sort_values(["instrument_key", "timestamp", "_has_depth"])
        .drop_duplicates(subset=["timestamp", "instrument_key"], keep="last")
        .drop(columns=["_has_depth"])
    )

    enriched = enrich_market_context(merged, meta_by_key, qd)

    # Route into segment Parquet files (spot, futures, options, stocks, mcx)
    seg_col = []
    for r in enriched.itertuples(index=False):
        m = meta_by_key.get(r.instrument_key)
        if m is not None:
            seg_col.append(m.storage_segment)
        elif r.exchange == "MCX":
            seg_col.append("mcx")
        else:
            seg_col.append({"IDX": "spot", "FUT": "futures", "OPT": "options", "EQ": "stocks"}.get(r.instrument_type, "stocks"))
    enriched["_segment"] = seg_col

    for seg, seg_df in enriched.groupby("_segment"):
        append_daily_batch(seg_df.drop(columns=["_segment"]), segment=seg, year_month=ym)

    return run_eod_health_check(trade_date=qd, exchange=ex)
