"""
Sub-Minute Tick-to-1-Minute Bar Aggregator for Upstox Market Data Feed v3.

Maintains minute buckets keyed by (minute_ist, instrument_key) and periodically flushes
completed 1-minute bars to Parquet staging under data/staging/<EXCHANGE>/YYYY-MM-DD.parquet.
Never fabricates bid/ask spreads when depth is absent.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from config import BACKTEST_COLUMNS, BACKTEST_SCHEMA, STAGING_DIR
from universe.instrument_master import InstrumentMeta
from utils.logger import get_logger

log = get_logger("candle_aggregator")
IST = timezone(timedelta(hours=5, minutes=30))


@dataclass
class TickSnapshot:
    """Normalized fields extracted from a single Upstox v3 protobuf Feed item."""

    instrument_key: str
    ts_ms: int
    ltp: float
    ltq: int = 0
    vtt: int | None = None
    atp: float | None = None
    oi: int | None = None
    bid_price: float | None = None
    ask_price: float | None = None
    bid_qty: int | None = None
    ask_qty: int | None = None
    iv: float | None = None
    delta: float | None = None
    gamma: float | None = None
    theta: float | None = None
    vega: float | None = None
    i1_open: float | None = None
    i1_high: float | None = None
    i1_low: float | None = None
    i1_close: float | None = None
    i1_vol: int | None = None


@dataclass
class _BarAccum:
    meta: InstrumentMeta
    minute_ts: datetime
    open: float
    high: float
    low: float
    close: float
    start_vtt: int | None
    last_vtt: int | None
    i1_vol: int | None
    tick_pv_sum: float
    tick_q_sum: int
    atp: float | None
    oi: int | None
    bid_price: float | None
    ask_price: float | None
    bid_qty: int | None
    ask_qty: int | None
    iv: float | None
    delta: float | None
    gamma: float | None
    theta: float | None
    vega: float | None


def normalize_iv_pct(raw_iv: float | None) -> float | None:
    """Normalize IV to percentage points (e.g. 14.50) regardless of decimal vs pct input."""
    if raw_iv is None or raw_iv <= 0:
        return None
    return round(raw_iv * 100.0, 4) if raw_iv < 3.0 else round(raw_iv, 4)


def decode_feed_item(instrument_key: str, feed_msg, feed_ts_ms: int) -> TickSnapshot | None:
    """Decode one MarketDataFeedV3_pb2.Feed protobuf object into TickSnapshot."""
    which = feed_msg.WhichOneof("FeedUnion")
    if not which:
        return None

    ltpc = None
    bid_p = ask_p = None
    bid_q = ask_q = None
    vtt = oi = None
    atp = iv = None
    delta = gamma = theta = vega = None
    i1_o = i1_h = i1_l = i1_c = i1_v = None

    if which == "ltpc":
        ltpc = feed_msg.ltpc
    elif which == "firstLevelWithGreeks":
        fg = feed_msg.firstLevelWithGreeks
        ltpc = fg.ltpc
        if fg.HasField("firstDepth"):
            q = fg.firstDepth
            if q.bidP > 0:
                bid_p, bid_q = float(q.bidP), int(q.bidQ)
            if q.askP > 0:
                ask_p, ask_q = float(q.askP), int(q.askQ)
        if fg.HasField("optionGreeks"):
            og = fg.optionGreeks
            delta, theta, gamma, vega = float(og.delta), float(og.theta), float(og.gamma), float(og.vega)
        vtt = int(fg.vtt) if fg.vtt > 0 else None
        oi = int(fg.oi) if fg.oi > 0 else None
        iv = normalize_iv_pct(float(fg.iv) if fg.iv > 0 else None)
    elif which == "fullFeed":
        ff = feed_msg.fullFeed
        ff_which = ff.WhichOneof("FullFeedUnion")
        if ff_which == "marketFF":
            mf = ff.marketFF
            ltpc = mf.ltpc
            if mf.HasField("marketLevel") and mf.marketLevel.bidAskQuote:
                q = mf.marketLevel.bidAskQuote[0]
                if q.bidP > 0:
                    bid_p, bid_q = float(q.bidP), int(q.bidQ)
                if q.askP > 0:
                    ask_p, ask_q = float(q.askP), int(q.askQ)
            if mf.HasField("optionGreeks"):
                og = mf.optionGreeks
                if any((og.delta, og.theta, og.gamma, og.vega)):
                    delta, theta, gamma, vega = float(og.delta), float(og.theta), float(og.gamma), float(og.vega)
            if mf.HasField("marketOHLC"):
                for candle in mf.marketOHLC.ohlc:
                    if candle.interval == "I1" and candle.close > 0:
                        i1_o, i1_h, i1_l, i1_c = float(candle.open), float(candle.high), float(candle.low), float(candle.close)
                        i1_v = int(candle.vol) if candle.vol >= 0 else None
                        break
            atp = float(mf.atp) if mf.atp > 0 else None
            vtt = int(mf.vtt) if mf.vtt > 0 else None
            oi = int(mf.oi) if mf.oi > 0 else None
            iv = normalize_iv_pct(float(mf.iv) if mf.iv > 0 else None)
        elif ff_which == "indexFF":
            ix = ff.indexFF
            ltpc = ix.ltpc
            if ix.HasField("marketOHLC"):
                for candle in ix.marketOHLC.ohlc:
                    if candle.interval == "I1" and candle.close > 0:
                        i1_o, i1_h, i1_l, i1_c = float(candle.open), float(candle.high), float(candle.low), float(candle.close)
                        i1_v = int(candle.vol) if candle.vol >= 0 else None
                        break

    if ltpc is None or ltpc.ltp <= 0:
        return None

    ts_ms = int(ltpc.ltt) if ltpc.ltt > 0 else int(feed_ts_ms)
    return TickSnapshot(
        instrument_key=instrument_key,
        ts_ms=ts_ms,
        ltp=float(ltpc.ltp),
        ltq=int(ltpc.ltq) if ltpc.ltq > 0 else 0,
        vtt=vtt,
        atp=atp,
        oi=oi,
        bid_price=bid_p,
        ask_price=ask_p,
        bid_qty=bid_q,
        ask_qty=ask_q,
        iv=iv,
        delta=delta,
        gamma=gamma,
        theta=theta,
        vega=vega,
        i1_open=i1_o,
        i1_high=i1_h,
        i1_low=i1_l,
        i1_close=i1_c,
        i1_vol=i1_v,
    )


class MinuteBarAggregator:
    """Thread-safe 1-minute bar aggregator & staging Parquet writer."""

    def __init__(
        self,
        meta_by_key: dict[str, InstrumentMeta],
        exchange: str = "NSE",
        staging_dir: Path | None = None,
    ):
        self.meta_by_key = dict(meta_by_key)
        self.exchange = exchange.upper()
        self.staging_dir = (staging_dir or STAGING_DIR) / self.exchange
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._active: dict[tuple[datetime, str], _BarAccum] = {}
        self._last_vtt_by_key: dict[str, int] = {}
        self._last_oi_by_key: dict[str, int] = {}
        self._latest_ltp_by_key: dict[str, float] = {}

    def register_metas(self, metas: list[InstrumentMeta]) -> None:
        with self._lock:
            for m in metas:
                self.meta_by_key[m.instrument_key] = m

    def get_latest_ltps(self) -> dict[str, float]:
        with self._lock:
            return dict(self._latest_ltp_by_key)

    def ingest_tick(self, snap: TickSnapshot) -> None:
        meta = self.meta_by_key.get(snap.instrument_key)
        if meta is None:
            return
        dt = datetime.fromtimestamp(snap.ts_ms / 1000.0, tz=IST)
        min_ts = dt.replace(second=0, microsecond=0)
        key = (min_ts, snap.instrument_key)

        with self._lock:
            self._latest_ltp_by_key[snap.instrument_key] = snap.ltp
            acc = self._active.get(key)
            if acc is None:
                prev_vtt = self._last_vtt_by_key.get(snap.instrument_key)
                o = snap.i1_open if snap.i1_open is not None else snap.ltp
                h = max(snap.i1_high or snap.ltp, snap.ltp)
                l = min(snap.i1_low or snap.ltp, snap.ltp)
                acc = _BarAccum(
                    meta=meta,
                    minute_ts=min_ts,
                    open=o,
                    high=h,
                    low=l,
                    close=snap.ltp,
                    start_vtt=prev_vtt if prev_vtt is not None else snap.vtt,
                    last_vtt=snap.vtt,
                    i1_vol=snap.i1_vol,
                    tick_pv_sum=snap.ltp * snap.ltq if snap.ltq > 0 else 0.0,
                    tick_q_sum=snap.ltq if snap.ltq > 0 else 0,
                    atp=snap.atp,
                    oi=snap.oi,
                    bid_price=snap.bid_price,
                    ask_price=snap.ask_price,
                    bid_qty=snap.bid_qty,
                    ask_qty=snap.ask_qty,
                    iv=snap.iv,
                    delta=snap.delta,
                    gamma=snap.gamma,
                    theta=snap.theta,
                    vega=snap.vega,
                )
                self._active[key] = acc
            else:
                acc.high = max(acc.high, snap.ltp, snap.i1_high or snap.ltp)
                acc.low = min(acc.low, snap.ltp, snap.i1_low or snap.ltp)
                acc.close = snap.ltp
                if snap.vtt is not None:
                    acc.last_vtt = snap.vtt
                if snap.i1_vol is not None:
                    acc.i1_vol = snap.i1_vol
                if snap.ltq > 0:
                    acc.tick_pv_sum += snap.ltp * snap.ltq
                    acc.tick_q_sum += snap.ltq
                if snap.atp is not None:
                    acc.atp = snap.atp
                if snap.oi is not None:
                    acc.oi = snap.oi
                if snap.bid_price is not None:
                    acc.bid_price, acc.bid_qty = snap.bid_price, snap.bid_qty
                if snap.ask_price is not None:
                    acc.ask_price, acc.ask_qty = snap.ask_price, snap.ask_qty
                if snap.iv is not None:
                    acc.iv = snap.iv
                if snap.delta is not None:
                    acc.delta, acc.gamma, acc.theta, acc.vega = snap.delta, snap.gamma, snap.theta, snap.vega

            if snap.vtt is not None:
                self._last_vtt_by_key[snap.instrument_key] = snap.vtt

    def drain_completed_rows(self, flush_all: bool = False, now_ist: datetime | None = None) -> pd.DataFrame:
        """Finalize completed 1-minute buckets (strictly older than current minute unless flush_all)."""
        cur = now_ist or datetime.now(IST)
        cur_min = cur.replace(second=0, microsecond=0)
        to_emit: list[_BarAccum] = []

        with self._lock:
            keys_done = [k for k in self._active if flush_all or k[0] < cur_min]
            for k in sorted(keys_done):
                to_emit.append(self._active.pop(k))

        if not to_emit:
            return pd.DataFrame(columns=BACKTEST_COLUMNS)

        rows = []
        for acc in to_emit:
            m = acc.meta
            vol = None
            if acc.i1_vol is not None and acc.i1_vol >= 0:
                vol = acc.i1_vol
            elif acc.last_vtt is not None and acc.start_vtt is not None:
                vol = max(0, acc.last_vtt - acc.start_vtt)

            vwap = (
                round(acc.tick_pv_sum / acc.tick_q_sum, 4) if acc.tick_q_sum > 0
                else (round(acc.atp, 4) if acc.atp is not None else round(acc.close, 4))
            )

            oi_chg = None
            if acc.oi is not None:
                prev_oi = self._last_oi_by_key.get(m.instrument_key)
                oi_chg = (acc.oi - prev_oi) if prev_oi is not None else 0
                self._last_oi_by_key[m.instrument_key] = acc.oi

            dte_val = None
            if m.expiry:
                try:
                    dte_val = (datetime.fromisoformat(m.expiry).date() - acc.minute_ts.date()).days
                except ValueError:
                    dte_val = None

            rows.append({
                "timestamp": acc.minute_ts,
                "exchange": m.exchange,
                "symbol": m.symbol,
                "trading_symbol": m.trading_symbol,
                "instrument_key": m.instrument_key,
                "instrument_type": m.instrument_type,
                "expiry": m.expiry,
                "strike": m.strike,
                "option_type": m.option_type,
                "open": round(acc.open, 4),
                "high": round(acc.high, 4),
                "low": round(acc.low, 4),
                "close": round(acc.close, 4),
                "volume": vol if vol is not None else 0,
                "vwap": vwap,
                "oi": acc.oi,
                "oi_change": oi_chg,
                "bid_price": acc.bid_price,
                "ask_price": acc.ask_price,
                "bid_qty": acc.bid_qty,
                "ask_qty": acc.ask_qty,
                "underlying_spot": None,  # Joined at staging/reconcile across all instruments
                "dte": dte_val,
                "iv": acc.iv,
                "delta": acc.delta,
                "gamma": acc.gamma,
                "theta": acc.theta,
                "vega": acc.vega,
                "india_vix": None,        # Joined at reconcile across aligned 1-min timestamps
            })
        return pd.DataFrame(rows, columns=BACKTEST_COLUMNS)

    def flush_to_staging(self, trade_date_str: str | None = None, flush_all: bool = False) -> int:
        """Append completed 1-minute bars to staging Parquet atomically."""
        df = self.drain_completed_rows(flush_all=flush_all)
        if df.empty:
            return 0
        d_str = trade_date_str or datetime.now(IST).date().isoformat()
        target = self.staging_dir / f"{d_str}.parquet"
        if target.is_file():
            existing = pd.read_parquet(target)
            merged = pd.concat([existing, df], ignore_index=True)
            merged = merged.drop_duplicates(subset=["timestamp", "instrument_key"], keep="last")
        else:
            merged = df
        table = pa.Table.from_pandas(merged, schema=BACKTEST_SCHEMA, preserve_index=False)
        tmp = target.with_suffix(".tmp.parquet")
        pq.write_table(table, tmp, compression="zstd")
        tmp.replace(target)
        return len(df)
