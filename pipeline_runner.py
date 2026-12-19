"""
Unified Production Entrypoint for Upstox v3 NSE & MCX Market Data Collection Pipeline.

Subcommands:
  --check-auth                Pre-market Upstox token verification & alert
  --nse-live                  Run live NSE WS v3 collector until session close (flock-locked)
  --nse-reconcile             Post-market NSE Candle v3 backfill + Parquet append + health check
  --mcx-live                  Run live MCX WS v3 collector until session close (flock-locked)
  --mcx-reconcile             Post-market MCX Candle v3 backfill + Parquet append + health check
  --rollover                  Archive any completed prior-month Parquet files into verified .zip
  --health-check              Run DuckDB EOD health check
  --date YYYY-MM-DD           Target trading date override (for reconcile / health-check)
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from datetime import date, datetime, timedelta, timezone

from auth.upstox_auth import verify_access_token
from config import ensure_directories, load_env
from ingestion.reconcile_v3 import reconcile_exchange_day
from ingestion.ws_feed_v3 import stream_exchange_session
from storage.health_check import run_eod_health_check
from storage.parquet_manager import rollover_if_needed
from utils.lock import LockBusyError, job_lock
from utils.logger import get_logger
from utils.market_hours import is_market_day

log = get_logger("pipeline_runner")
IST = timezone(timedelta(hours=5, minutes=30))


def _resolve_mcx_reconcile_date(now_ist: datetime) -> date:
    """
    When mcx-reconcile fires right after midnight (00:05 IST), the completed MCX
    trading session belongs to yesterday's calendar date.
    """
    if now_ist.hour < 6:
        return now_ist.date() - timedelta(days=1)
    return now_ist.date()


def main() -> int:
    load_env()
    ensure_directories()

    parser = argparse.ArgumentParser(description="Upstox v3 NSE & MCX 1m Parquet Data Collector")
    parser.add_argument("--check-auth", action="store_true", help="Verify UPSTOX_ACCESS_TOKEN")
    parser.add_argument("--nse-live", action="store_true", help="Stream live NSE data via WS v3")
    parser.add_argument("--nse-reconcile", action="store_true", help="Run NSE post-market reconcile & append")
    parser.add_argument("--mcx-live", action="store_true", help="Stream live MCX data via WS v3")
    parser.add_argument("--mcx-reconcile", action="store_true", help="Run MCX post-market reconcile & append")
    parser.add_argument("--rollover", action="store_true", help="Archive completed prior-month Parquet files")
    parser.add_argument("--health-check", action="store_true", help="Run DuckDB EOD health check")
    parser.add_argument("--no-backfill", action="store_true", help="Skip REST Candle v3 backfill during reconcile")
    parser.add_argument("--date", type=str, default=None, help="Target trading date (YYYY-MM-DD)")
    args = parser.parse_args()

    now_ist = datetime.now(IST)
    target_date = date.fromisoformat(args.date) if args.date else None

    if args.check_auth:
        ok, msg = verify_access_token(alert_on_failure=True)
        print(msg)
        return 0 if ok else 1

    if args.rollover:
        with job_lock("rollover"):
            archived = rollover_if_needed(current_date=target_date or now_ist.date())
            log.info("Rollover complete: %d zip archives created/updated", len(archived))
        return 0

    if args.health_check:
        qd = target_date or now_ist.date()
        summary = run_eod_health_check(trade_date=qd, exchange="ALL")
        print(summary)
        return 0

    if args.nse_live:
        qd = target_date or now_ist.date()
        if not is_market_day(qd, exchange="NSE"):
            log.info("NSE holiday/weekend (%s) — exiting cleanly.", qd.isoformat())
            return 0
        try:
            with job_lock("nse_live"):
                asyncio.run(stream_exchange_session("NSE"))
        except LockBusyError as exc:
            log.warning("%s", exc)
            return 0
        return 0

    if args.nse_reconcile:
        qd = target_date or now_ist.date()
        if not is_market_day(qd, exchange="NSE"):
            log.info("NSE holiday/weekend (%s) — skipping reconcile.", qd.isoformat())
            return 0
        try:
            with job_lock("nse_reconcile"):
                reconcile_exchange_day("NSE", trade_date=qd, backfill_missing=not args.no_backfill)
        except LockBusyError as exc:
            log.warning("%s", exc)
            return 0
        return 0

    if args.mcx_live:
        qd = target_date or now_ist.date()
        if not is_market_day(qd, exchange="MCX"):
            log.info("MCX holiday/weekend (%s) — exiting cleanly.", qd.isoformat())
            return 0
        try:
            with job_lock("mcx_live"):
                asyncio.run(stream_exchange_session("MCX"))
        except LockBusyError as exc:
            log.warning("%s", exc)
            return 0
        return 0

    if args.mcx_reconcile:
        qd = target_date or _resolve_mcx_reconcile_date(now_ist)
        if not is_market_day(qd, exchange="MCX"):
            log.info("MCX holiday/weekend (%s) — skipping reconcile.", qd.isoformat())
            return 0
        try:
            with job_lock("mcx_reconcile"):
                reconcile_exchange_day("MCX", trade_date=qd, backfill_missing=not args.no_backfill)
        except LockBusyError as exc:
            log.warning("%s", exc)
            return 0
        return 0

    parser.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(main())
