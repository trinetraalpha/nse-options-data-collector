"""
Dynamic Upstox Instrument Master Downloader & Universe Resolver.

Downloads Upstox's daily compressed JSON master (complete.json.gz), resolves
spot/index, equity, futures, and ATM-windowed options across:
  - NSE Index: NIFTY (Spot, Near/Next FUT, Weekly & Monthly Options +-15) + India VIX
  - NSE Equities: Nifty 50 constituents (Spot, Near FUT, Liquid ATM +-5 Options)
  - MCX Commodities: CRUDEOIL, GOLD, NATURALGAS (Near/Next FUT, Active Options +-10)
"""

from __future__ import annotations

import csv
import gzip
import io
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

import requests

from config import (
    EQUITY_OPTION_STRIKES_EACH_SIDE,
    INDICES,
    INSTRUMENT_MASTER_URL,
    MASTER_DIR,
    MCX_COMMODITIES,
    MCX_OPTION_STRIKES_EACH_SIDE,
    NIFTY50_CONSTITUENTS_URL,
    NIFTY_50_STOCKS,
    NIFTY_OPTION_STRIKES_EACH_SIDE,
    UPSTOX_V3_BASE,
    WS_MAX_KEYS_FULL,
)
from utils.logger import get_logger

log = get_logger("instrument_master")
IST = timezone(timedelta(hours=5, minutes=30))


@dataclass(frozen=True)
class InstrumentMeta:
    """Canonical instrument metadata mapped to our 5 Parquet storage segments."""

    instrument_key: str
    exchange: str             # NSE | MCX
    symbol: str               # Underlying canonical name (NIFTY, RELIANCE, CRUDEOIL, INDIAVIX)
    trading_symbol: str
    instrument_type: str      # IDX | EQ | FUT | OPT
    storage_segment: str      # spot | futures | options | stocks | mcx
    expiry: str | None        # YYYY-MM-DD or None
    strike: float | None
    option_type: str | None   # CE | PE | None
    underlying_key: str | None
    lot_size: int
    weekly: bool = False


def _ms_to_ist_date_str(ms_val) -> str | None:
    if not ms_val:
        return None
    try:
        return datetime.fromtimestamp(float(ms_val) / 1000.0, tz=IST).date().isoformat()
    except (ValueError, TypeError, OSError):
        return None


def fetch_nifty50_symbols(timeout: int = 8) -> list[str]:
    """Fetch official Nifty 50 symbols CSV with verified static fallback."""
    try:
        resp = requests.get(
            NIFTY50_CONSTITUENTS_URL,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=timeout,
        )
        if resp.status_code == 200 and "Symbol" in resp.text:
            reader = csv.DictReader(io.StringIO(resp.text))
            syms = [row["Symbol"].strip() for row in reader if row.get("Symbol", "").strip()]
            if len(syms) >= 45:
                log.info("Loaded %d Nifty 50 constituents dynamically", len(syms))
                return syms
    except Exception as exc:
        log.debug("Nifty 50 dynamic CSV unavailable (%s); using verified 50-stock list", exc)
    return list(NIFTY_50_STOCKS)


def download_or_load_master(
    trade_date: date | None = None,
    master_dir: Path | None = None,
    force_download: bool = False,
) -> list[dict]:
    """Download complete.json.gz once per trading day and cache under data/master/."""
    qd = trade_date or datetime.now(IST).date()
    mdir = master_dir or MASTER_DIR
    mdir.mkdir(parents=True, exist_ok=True)
    cache_path = mdir / f"complete_{qd.isoformat()}.json.gz"

    if cache_path.is_file() and not force_download:
        log.info("Loading cached Upstox master: %s", cache_path)
        with gzip.open(cache_path, "rt", encoding="utf-8") as f:
            return json.load(f)

    log.info("Downloading Upstox daily instrument master from %s", INSTRUMENT_MASTER_URL)
    resp = requests.get(INSTRUMENT_MASTER_URL, timeout=60)
    resp.raise_for_status()
    raw_bytes = resp.content
    records = json.loads(gzip.decompress(raw_bytes).decode("utf-8"))
    tmp = cache_path.with_suffix(".tmp.gz")
    tmp.write_bytes(raw_bytes)
    tmp.replace(cache_path)
    log.info("Cached %d Upstox instrument records to %s", len(records), cache_path)
    return records


def fetch_anchor_ltps(instrument_keys: Iterable[str], token: str) -> dict[str, float]:
    """Batch-fetch LTPs via Upstox v3 /market-quote/ltp (max 500 keys/call) for ATM centering."""
    keys = [k for k in dict.fromkeys(instrument_keys) if k]
    if not keys or not token:
        return {}
    out: dict[str, float] = {}
    hdrs = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    for i in range(0, len(keys), 400):
        chunk = keys[i : i + 400]
        try:
            r = requests.get(
                f"{UPSTOX_V3_BASE}/market-quote/ltp",
                params={"instrument_key": ",".join(chunk)},
                headers=hdrs,
                timeout=10,
            )
            if r.status_code == 200 and r.json().get("status") == "success":
                data = r.json().get("data") or {}
                for raw_k, entry in data.items():
                    ltp = float(entry.get("last_price") or 0.0)
                    if ltp > 0:
                        norm_k = raw_k.replace(":", "|", 1)
                        tok = entry.get("instrument_token")
                        out[norm_k] = ltp
                        out[raw_k] = ltp
                        if tok:
                            out[tok] = ltp
        except Exception as exc:
            log.warning("Anchor LTP batch failed: %s", exc)
    return out


def _nearest_atm_strikes(strikes: list[float], spot: float | None, each_side: int) -> set[float]:
    """Pick up to (2 * each_side + 1) strikes centered around spot (or middle if spot unavailable)."""
    uniq = sorted(set(strikes))
    if not uniq:
        return set()
    if spot is None or spot <= 0:
        mid = len(uniq) // 2
        lo = max(0, mid - each_side)
        hi = min(len(uniq), mid + each_side + 1)
        return set(uniq[lo:hi])
    atm_idx = min(range(len(uniq)), key=lambda i: abs(uniq[i] - spot))
    lo = max(0, atm_idx - each_side)
    hi = min(len(uniq), atm_idx + each_side + 1)
    return set(uniq[lo:hi])


class UniverseResolver:
    """Builds exact NSE and MCX subscription/reconciliation maps from Upstox JSON master."""

    def __init__(
        self,
        records: list[dict],
        trade_date: date | None = None,
        nifty50_symbols: list[str] | None = None,
    ):
        self.records = records
        self.trade_date = trade_date or datetime.now(IST).date()
        self.today_str = self.trade_date.isoformat()
        self.nifty50_symbols = set(nifty50_symbols or NIFTY_50_STOCKS)
        self.by_key: dict[str, InstrumentMeta] = {}

    def resolve_nse_base(self) -> list[InstrumentMeta]:
        """Resolve NSE Spot indices, 50 Equity Spot tickers, NIFTY Near/Next FUT, and 50 Eq Near FUT."""
        metas: list[InstrumentMeta] = []

        # 1. Indices (Spot)
        for sym, key in INDICES.items():
            meta = InstrumentMeta(
                instrument_key=key,
                exchange="NSE",
                symbol=sym,
                trading_symbol="NIFTY" if sym == "NIFTY" else "INDIA VIX",
                instrument_type="IDX",
                storage_segment="spot",
                expiry=None,
                strike=None,
                option_type=None,
                underlying_key=None,
                lot_size=1,
            )
            metas.append(meta)

        # 2. NSE Equities (50 stocks) & NSE Futures
        eq_seen: set[str] = set()
        fut_by_sym: dict[str, list[tuple[str, dict]]] = {}
        for r in self.records:
            seg = r.get("segment")
            itype = (r.get("instrument_type") or "").upper()
            if seg == "NSE_EQ" and itype == "EQ":
                ts = r.get("trading_symbol", "")
                if ts in self.nifty50_symbols and ts not in eq_seen:
                    eq_seen.add(ts)
                    metas.append(
                        InstrumentMeta(
                            instrument_key=r["instrument_key"],
                            exchange="NSE",
                            symbol=ts,
                            trading_symbol=ts,
                            instrument_type="EQ",
                            storage_segment="stocks",
                            expiry=None,
                            strike=None,
                            option_type=None,
                            underlying_key=None,
                            lot_size=int(r.get("lot_size") or 1),
                        )
                    )
            elif seg == "NSE_FO" and itype == "FUT":
                usym = r.get("underlying_symbol", "")
                if usym == "NIFTY" or usym in self.nifty50_symbols:
                    exp_s = _ms_to_ist_date_str(r.get("expiry"))
                    if exp_s and exp_s >= self.today_str:
                        fut_by_sym.setdefault(usym, []).append((exp_s, r))

        for usym, items in fut_by_sym.items():
            items.sort(key=lambda x: x[0])
            count = 2 if usym == "NIFTY" else 1
            for exp_s, r in items[:count]:
                metas.append(
                    InstrumentMeta(
                        instrument_key=r["instrument_key"],
                        exchange="NSE",
                        symbol=usym,
                        trading_symbol=r.get("trading_symbol", usym),
                        instrument_type="FUT",
                        storage_segment="futures",
                        expiry=exp_s,
                        strike=None,
                        option_type=None,
                        underlying_key=r.get("underlying_key"),
                        lot_size=int(r.get("lot_size") or 1),
                    )
                )

        for m in metas:
            self.by_key[m.instrument_key] = m
        return metas

    def resolve_nse_options(self, spot_anchors: dict[str, float]) -> list[InstrumentMeta]:
        """
        Resolve:
          - NIFTY Weekly & Monthly options (ATM +- NIFTY_OPTION_STRIKES_EACH_SIDE)
          - Nifty 50 constituent liquid nearest-expiry options (ATM +- EQUITY_OPTION_STRIKES_EACH_SIDE)
        Respects WS_MAX_KEYS_FULL budget by prioritizing NIFTY options first, then equity ATM-closest strikes.
        """
        nifty_opts: dict[str, list[dict]] = {}
        eq_opts: dict[str, dict[str, list[dict]]] = {}

        for r in self.records:
            if r.get("segment") != "NSE_FO":
                continue
            itype = (r.get("instrument_type") or "").upper()
            if itype not in ("CE", "PE"):
                continue
            exp_s = _ms_to_ist_date_str(r.get("expiry"))
            if not exp_s or exp_s < self.today_str:
                continue
            usym = r.get("underlying_symbol", "")
            if usym == "NIFTY":
                nifty_opts.setdefault(exp_s, []).append(r)
            elif usym in self.nifty50_symbols:
                eq_opts.setdefault(usym, {}).setdefault(exp_s, []).append(r)

        selected: list[InstrumentMeta] = []

        # 1. NIFTY: nearest weekly + next weekly + nearest monthly (deduplicated)
        if nifty_opts:
            sorted_exps = sorted(nifty_opts.keys())
            weekly_exps = [e for e in sorted_exps if any(bool(x.get("weekly")) for x in nifty_opts[e])]
            monthly_exps = [e for e in sorted_exps if not any(bool(x.get("weekly")) for x in nifty_opts[e])]
            target_exps = list(dict.fromkeys((weekly_exps[:2] + monthly_exps[:1]) or sorted_exps[:2]))
            nifty_spot = spot_anchors.get("NIFTY")
            for exp_s in target_exps:
                rows = nifty_opts[exp_s]
                strikes = [float(x.get("strike_price") or 0) for x in rows if float(x.get("strike_price") or 0) > 0]
                keep_strikes = _nearest_atm_strikes(strikes, nifty_spot, NIFTY_OPTION_STRIKES_EACH_SIDE)
                for x in rows:
                    stk = float(x.get("strike_price") or 0)
                    if stk in keep_strikes:
                        selected.append(
                            InstrumentMeta(
                                instrument_key=x["instrument_key"],
                                exchange="NSE",
                                symbol="NIFTY",
                                trading_symbol=x.get("trading_symbol", ""),
                                instrument_type="OPT",
                                storage_segment="options",
                                expiry=exp_s,
                                strike=stk,
                                option_type=x["instrument_type"].upper(),
                                underlying_key=x.get("underlying_key") or INDICES["NIFTY"],
                                lot_size=int(x.get("lot_size") or 65),
                                weekly=bool(x.get("weekly")),
                            )
                        )

        # 2. Nifty 50 Stock Options: nearest expiry, ATM +- EQUITY_OPTION_STRIKES_EACH_SIDE
        for sym in sorted(eq_opts.keys()):
            exp_s = sorted(eq_opts[sym].keys())[0]
            rows = eq_opts[sym][exp_s]
            spot = spot_anchors.get(sym)
            strikes = [float(x.get("strike_price") or 0) for x in rows if float(x.get("strike_price") or 0) > 0]
            keep_strikes = _nearest_atm_strikes(strikes, spot, EQUITY_OPTION_STRIKES_EACH_SIDE)
            for x in rows:
                stk = float(x.get("strike_price") or 0)
                if stk in keep_strikes:
                    selected.append(
                        InstrumentMeta(
                            instrument_key=x["instrument_key"],
                            exchange="NSE",
                            symbol=sym,
                            trading_symbol=x.get("trading_symbol", ""),
                            instrument_type="OPT",
                            storage_segment="options",
                            expiry=exp_s,
                            strike=stk,
                            option_type=x["instrument_type"].upper(),
                            underlying_key=x.get("underlying_key"),
                            lot_size=int(x.get("lot_size") or 1),
                            weekly=False,
                        )
                    )

        for m in selected:
            self.by_key[m.instrument_key] = m
        return selected

    def resolve_mcx_base(self) -> list[InstrumentMeta]:
        """Resolve Near & Next Month Futures for CRUDEOIL, GOLD, and NATURALGAS."""
        metas: list[InstrumentMeta] = []
        fut_by_sym: dict[str, list[tuple[str, dict]]] = {}
        for r in self.records:
            if r.get("segment") == "MCX_FO" and (r.get("instrument_type") or "").upper() == "FUT":
                usym = (r.get("underlying_symbol") or "").upper()
                if usym in MCX_COMMODITIES:
                    exp_s = _ms_to_ist_date_str(r.get("expiry"))
                    if exp_s and exp_s >= self.today_str:
                        fut_by_sym.setdefault(usym, []).append((exp_s, r))

        for sym, items in fut_by_sym.items():
            items.sort(key=lambda x: x[0])
            for exp_s, r in items[:2]:
                metas.append(
                    InstrumentMeta(
                        instrument_key=r["instrument_key"],
                        exchange="MCX",
                        symbol=sym,
                        trading_symbol=r.get("trading_symbol", sym),
                        instrument_type="FUT",
                        storage_segment="mcx",
                        expiry=exp_s,
                        strike=None,
                        option_type=None,
                        underlying_key=r.get("underlying_key"),
                        lot_size=int(r.get("lot_size") or 1),
                    )
                )

        for m in metas:
            self.by_key[m.instrument_key] = m
        return metas

    def resolve_mcx_options(self, fut_anchors: dict[str, float]) -> list[InstrumentMeta]:
        """Resolve active nearest-expiry MCX options (ATM +- MCX_OPTION_STRIKES_EACH_SIDE)."""
        opt_by_sym: dict[str, dict[str, list[dict]]] = {}
        for r in self.records:
            if r.get("segment") != "MCX_FO":
                continue
            itype = (r.get("instrument_type") or "").upper()
            if itype not in ("CE", "PE"):
                continue
            usym = (r.get("underlying_symbol") or "").upper()
            if usym not in MCX_COMMODITIES:
                continue
            exp_s = _ms_to_ist_date_str(r.get("expiry"))
            if not exp_s or exp_s < self.today_str:
                continue
            opt_by_sym.setdefault(usym, {}).setdefault(exp_s, []).append(r)

        selected: list[InstrumentMeta] = []
        for sym, by_exp in opt_by_sym.items():
            exp_s = sorted(by_exp.keys())[0]
            rows = by_exp[exp_s]
            spot = fut_anchors.get(sym)
            strikes = [float(x.get("strike_price") or 0) for x in rows if float(x.get("strike_price") or 0) > 0]
            keep_strikes = _nearest_atm_strikes(strikes, spot, MCX_OPTION_STRIKES_EACH_SIDE)
            for x in rows:
                stk = float(x.get("strike_price") or 0)
                if stk in keep_strikes:
                    selected.append(
                        InstrumentMeta(
                            instrument_key=x["instrument_key"],
                            exchange="MCX",
                            symbol=sym,
                            trading_symbol=x.get("trading_symbol", ""),
                            instrument_type="OPT",
                            storage_segment="mcx",
                            expiry=exp_s,
                            strike=stk,
                            option_type=x["instrument_type"].upper(),
                            underlying_key=x.get("underlying_key"),
                            lot_size=int(x.get("lot_size") or 1),
                        )
                    )

        for m in selected:
            self.by_key[m.instrument_key] = m
        return selected

    def build_universe(
        self,
        exchange: str,
        spot_anchors: dict[str, float] | None = None,
        max_ws_keys: int = WS_MAX_KEYS_FULL,
    ) -> list[InstrumentMeta]:
        """Build deduplicated, priority-ordered universe capped cleanly for WS Full mode."""
        anchors = spot_anchors or {}
        if exchange.upper() == "MCX":
            base = self.resolve_mcx_base()
            opts = self.resolve_mcx_options(anchors)
        else:
            base = self.resolve_nse_base()
            opts = self.resolve_nse_options(anchors)

        combined: list[InstrumentMeta] = []
        seen: set[str] = set()
        for m in base + opts:
            if m.instrument_key not in seen:
                seen.add(m.instrument_key)
                combined.append(m)
            if len(combined) >= max_ws_keys:
                log.warning("Capped %s WS universe at %d keys (budget limit)", exchange, max_ws_keys)
                break
        return combined


def anchors_by_symbol(base_metas: list[InstrumentMeta], ltp_by_key: dict[str, float]) -> dict[str, float]:
    """Map resolved base InstrumentMeta LTPs back to canonical underlying symbols for ATM centering."""
    out: dict[str, float] = {}
    for m in base_metas:
        if m.instrument_key in ltp_by_key:
            # Prefer spot IDX/EQ over FUT when both exist; for MCX FUT keep nearest expiry (first seen)
            if m.symbol not in out or m.instrument_type in ("IDX", "EQ"):
                out[m.symbol] = ltp_by_key[m.instrument_key]
    return out

