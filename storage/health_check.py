"""
Automated EOD DuckDB Health Check & Data Quality Validator.

Verifies per-segment row counts, expected vs. actual 1-minute bar coverage,
null prices/OI ratios, and active monthly file sizes.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb

from config import ACTIVE_DIR, SEGMENTS
from storage.parquet_manager import active_parquet_path
from utils.logger import get_logger
from utils.market_hours import get_session_window

log = get_logger("health_check")
IST = timezone(timedelta(hours=5, minutes=30))


def run_eod_health_check(
    trade_date: date | None = None,
    exchange: str = "ALL",
    active_dir: Path | None = None,
) -> dict:
    """Inspect active monthly Parquet files for trade_date using DuckDB."""
    qd = trade_date or datetime.now(IST).date()
    ym = qd.strftime("%Y-%m")
    day_str = qd.isoformat()
    base = active_dir or ACTIVE_DIR
    ex = exchange.upper()

    if ex == "NSE":
        target_segs = ("spot", "futures", "options", "stocks")
    elif ex == "MCX":
        target_segs = ("mcx",)
    else:
        target_segs = SEGMENTS

    nse_open, nse_close = get_session_window("NSE", qd)
    mcx_open, mcx_close = get_session_window("MCX", qd)
    nse_exp_mins = int((datetime.combine(qd, nse_close) - datetime.combine(qd, nse_open)).total_seconds() // 60)
    mcx_exp_mins = int((datetime.combine(qd, mcx_close) - datetime.combine(qd, mcx_open)).total_seconds() // 60)

    con = duckdb.connect()
    summary: dict[str, dict] = {"date": day_str, "year_month": ym, "segments": {}, "warnings": []}

    try:
        for seg in target_segs:
            p = active_parquet_path(seg, ym, active_dir=base)
            if not p.is_file():
                summary["segments"][seg] = {"status": "missing_file", "path": str(p)}
                summary["warnings"].append(f"{seg}: monthly file missing ({p.name})")
                continue

            file_mb = round(p.stat().st_size / (1024 * 1024), 3)
            q = f"""
            SELECT
                COUNT(*) AS total_month_rows,
                SUM(CASE WHEN CAST(timestamp AT TIME ZONE 'Asia/Kolkata' AS DATE) = DATE '{day_str}' THEN 1 ELSE 0 END) AS day_rows,
                COUNT(DISTINCT CASE WHEN CAST(timestamp AT TIME ZONE 'Asia/Kolkata' AS DATE) = DATE '{day_str}' THEN instrument_key END) AS day_instruments,
                SUM(CASE WHEN CAST(timestamp AT TIME ZONE 'Asia/Kolkata' AS DATE) = DATE '{day_str}' AND (close IS NULL OR close <= 0) THEN 1 ELSE 0 END) AS null_or_zero_close,
                SUM(CASE WHEN CAST(timestamp AT TIME ZONE 'Asia/Kolkata' AS DATE) = DATE '{day_str}' AND instrument_type IN ('FUT', 'OPT') AND oi IS NULL THEN 1 ELSE 0 END) AS null_oi_derivs
            FROM read_parquet('{p.as_posix()}')
            """
            row = con.execute(q).fetchone()
            tot_rows, day_rows, day_inst, bad_close, bad_oi = [int(x or 0) for x in row]

            exp_mins = mcx_exp_mins if seg == "mcx" else nse_exp_mins
            avg_bars_per_inst = round(day_rows / day_inst, 1) if day_inst > 0 else 0.0
            completeness_pct = round((avg_bars_per_inst / exp_mins) * 100.0, 1) if exp_mins > 0 else 0.0

            seg_info = {
                "path": str(p),
                "size_mb": file_mb,
                "total_month_rows": tot_rows,
                "day_rows": day_rows,
                "day_instruments": day_inst,
                "avg_bars_per_instrument": avg_bars_per_inst,
                "expected_session_bars": exp_mins,
                "bar_completeness_pct": completeness_pct,
                "null_or_zero_close": bad_close,
                "null_oi_derivs": bad_oi,
            }
            summary["segments"][seg] = seg_info

            if day_rows == 0:
                summary["warnings"].append(f"{seg}: 0 rows recorded for {day_str}")
            elif bad_close > 0:
                summary["warnings"].append(f"{seg}: {bad_close} rows with NULL/<=0 close on {day_str}")

            log.info(
                "Health [%s | %s]: day_rows=%d (%d inst, avg %.1f/%d bars = %.1f%%), bad_close=%d, null_oi=%d, file=%.2f MB",
                day_str, seg, day_rows, day_inst, avg_bars_per_inst, exp_mins, completeness_pct, bad_close, bad_oi, file_mb,
            )
    finally:
        con.close()

    return summary
