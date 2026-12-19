"""
Monthly Rolling Parquet Storage & Verified End-of-Month Zip Rollover.

Storage Layout:
  data/active/
    spot/spot_YYYY-MM.parquet
    futures/futures_YYYY-MM.parquet
    options/options_YYYY-MM.parquet
    stocks/stocks_YYYY-MM.parquet
    mcx/mcx_YYYY-MM.parquet
  data/archive/
    market_data_YYYY-MM.zip  (contains <segment>/<segment>_YYYY-MM.parquet)

Safety Guarantees:
  - Uses DuckDB to union existing monthly Parquet with daily DataFrame, deduplicate
    on (timestamp, instrument_key) preferring rows with real depth/OI, and sort by
    (instrument_key, timestamp).
  - Writes to .tmp.parquet (ZSTD compression), validates metadata, and atomically
    swaps via os.replace so crashes never corrupt active monthly files.
  - On month rollover, compresses completed months into market_data_YYYY-MM.zip
    (ZIP_DEFLATED), runs CRC testzip() verification, and only then removes active files.
"""

from __future__ import annotations

import os
import re
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from config import ACTIVE_DIR, ARCHIVE_DIR, BACKTEST_COLUMNS, BACKTEST_SCHEMA, SEGMENTS
from utils.logger import get_logger

log = get_logger("parquet_manager")
IST = timezone(timedelta(hours=5, minutes=30))
_YM_RE = re.compile(r"^([a-z]+)_(\d{4}-\d{2})\.parquet$")


def active_parquet_path(segment: str, year_month: str, active_dir: Path | None = None) -> Path:
    if segment not in SEGMENTS:
        raise ValueError(f"Unknown storage segment '{segment}'; expected one of {SEGMENTS}")
    base = active_dir or ACTIVE_DIR
    return base / segment / f"{segment}_{year_month}.parquet"


def archive_zip_path(year_month: str, archive_dir: Path | None = None) -> Path:
    base = archive_dir or ARCHIVE_DIR
    return base / f"market_data_{year_month}.zip"


def normalize_dataframe_to_schema(df: pd.DataFrame) -> pa.Table:
    """Coerce DataFrame columns, timezone, and dtypes strictly to BACKTEST_SCHEMA."""
    work = df.copy()
    for col in BACKTEST_COLUMNS:
        if col not in work.columns:
            work[col] = None
    work = work[BACKTEST_COLUMNS]

    ts = pd.to_datetime(work["timestamp"])
    if ts.dt.tz is None:
        ts = ts.dt.tz_localize("Asia/Kolkata")
    else:
        ts = ts.dt.tz_convert("Asia/Kolkata")
    work["timestamp"] = ts.dt.as_unit("us")

    for str_col in ("exchange", "symbol", "trading_symbol", "instrument_key", "instrument_type", "expiry", "option_type"):
        work[str_col] = work[str_col].where(work[str_col].notna(), None)
        if work[str_col].notna().any():
            work[str_col] = work[str_col].astype("object")

    for flt_col in (
        "strike", "open", "high", "low", "close", "vwap",
        "bid_price", "ask_price", "underlying_spot",
        "iv", "delta", "gamma", "theta", "vega", "india_vix",
    ):
        work[flt_col] = pd.to_numeric(work[flt_col], errors="coerce").astype("float64")

    for int_col in ("volume", "oi", "oi_change", "bid_qty", "ask_qty"):
        work[int_col] = pd.to_numeric(work[int_col], errors="coerce").astype("Int64")

    work["dte"] = pd.to_numeric(work["dte"], errors="coerce").astype("Int32")
    return pa.Table.from_pandas(work, schema=BACKTEST_SCHEMA, preserve_index=False)


def discover_completed_months(
    current_date: date | None = None,
    active_dir: Path | None = None,
) -> list[str]:
    """Return sorted YYYY-MM strings found in active/ strictly older than current_date's YYYY-MM."""
    qd = current_date or datetime.now(IST).date()
    cur_ym = qd.strftime("%Y-%m")
    base = active_dir or ACTIVE_DIR
    months: set[str] = set()
    for seg in SEGMENTS:
        seg_dir = base / seg
        if not seg_dir.is_dir():
            continue
        for p in seg_dir.iterdir():
            m = _YM_RE.match(p.name)
            if m and m.group(2) < cur_ym:
                months.add(m.group(2))
    return sorted(months)


def archive_month(
    year_month: str,
    active_dir: Path | None = None,
    archive_dir: Path | None = None,
) -> Path | None:
    """
    Compress all segment Parquet files for year_month into data/archive/market_data_YYYY-MM.zip,
    verify CRC integrity via testzip(), and remove uncompressed active files only after verification.
    """
    act_base = active_dir or ACTIVE_DIR
    arch_base = archive_dir or ARCHIVE_DIR
    arch_base.mkdir(parents=True, exist_ok=True)

    sources: list[tuple[str, Path]] = []
    for seg in SEGMENTS:
        p = active_parquet_path(seg, year_month, active_dir=act_base)
        if p.is_file():
            sources.append((f"{seg}/{p.name}", p))

    if not sources:
        return None

    dest_zip = archive_zip_path(year_month, archive_dir=arch_base)
    tmp_zip = dest_zip.with_suffix(".tmp.zip")

    try:
        # Preserve any files already inside an existing archive for idempotency if re-run
        existing_entries: dict[str, bytes] = {}
        if dest_zip.is_file():
            with zipfile.ZipFile(dest_zip, "r") as zprev:
                source_names = {arc_name for arc_name, _ in sources}
                for name in zprev.namelist():
                    if name not in source_names:
                        existing_entries[name] = zprev.read(name)

        with zipfile.ZipFile(tmp_zip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            for arc_name, raw_bytes in existing_entries.items():
                zf.writestr(arc_name, raw_bytes)
            for arc_name, src_path in sources:
                zf.write(src_path, arcname=arc_name)

        # Verify CRC of every archive member before replacing / deleting active files
        with zipfile.ZipFile(tmp_zip, "r") as zchk:
            bad = zchk.testzip()
            if bad is not None:
                raise RuntimeError(f"Zip CRC check failed on member '{bad}' in {tmp_zip}")
            names_in_zip = set(zchk.namelist())
            for arc_name, _ in sources:
                if arc_name not in names_in_zip:
                    raise RuntimeError(f"Missing expected member '{arc_name}' in {tmp_zip}")

        os.replace(tmp_zip, dest_zip)
    except Exception:
        if tmp_zip.exists():
            tmp_zip.unlink(missing_ok=True)
        raise

    # Safe to delete uncompressed active files now that CRC-verified archive is on disk
    for _, src_path in sources:
        src_path.unlink(missing_ok=True)

    log.info("Archived %s (%d files) -> %s (%d bytes)", year_month, len(sources), dest_zip, dest_zip.stat().st_size)
    return dest_zip


def rollover_if_needed(
    current_date: date | None = None,
    active_dir: Path | None = None,
    archive_dir: Path | None = None,
) -> list[Path]:
    """Check for any completed prior months in data/active/ and archive them cleanly."""
    archived: list[Path] = []
    for ym in discover_completed_months(current_date=current_date, active_dir=active_dir):
        zpath = archive_month(ym, active_dir=active_dir, archive_dir=archive_dir)
        if zpath is not None:
            archived.append(zpath)
    return archived


def append_daily_batch(
    df: pd.DataFrame,
    segment: str,
    year_month: str | None = None,
    active_dir: Path | None = None,
) -> Path | None:
    """
    Safely merge daily batch rows into data/active/<segment>/<segment>_YYYY-MM.parquet:
      1. Read/union existing monthly Parquet + new batch via DuckDB
      2. Deduplicate on (timestamp, instrument_key), preferring rows with live bid/ask depth & OI
      3. Sort by (instrument_key, timestamp)
      4. Write .tmp.parquet (ZSTD), verify metadata, and os.replace atomically.
    """
    if df is None or df.empty:
        return None

    new_tbl = normalize_dataframe_to_schema(df)
    if year_month is None:
        first_ts = pd.to_datetime(df["timestamp"]).iloc[0]
        year_month = first_ts.strftime("%Y-%m")

    target = active_parquet_path(segment, year_month, active_dir=active_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(".tmp.parquet")

    con = duckdb.connect()
    try:
        con.register("new_batch", new_tbl)
        if target.is_file():
            con.execute(
                f"""
                CREATE OR REPLACE TEMP VIEW combined AS
                SELECT * FROM read_parquet('{target.as_posix()}')
                UNION ALL
                SELECT * FROM new_batch
                """
            )
        else:
            con.execute("CREATE OR REPLACE TEMP VIEW combined AS SELECT * FROM new_batch")

        con.execute(
            f"""
            COPY (
                SELECT * EXCLUDE (rn)
                FROM (
                    SELECT
                        *,
                        ROW_NUMBER() OVER (
                            PARTITION BY timestamp, instrument_key
                            ORDER BY
                                (CASE WHEN bid_price IS NOT NULL AND ask_price IS NOT NULL THEN 1 ELSE 0 END) DESC,
                                (CASE WHEN delta IS NOT NULL THEN 1 ELSE 0 END) DESC,
                                COALESCE(oi, -1) DESC,
                                COALESCE(volume, -1) DESC
                        ) AS rn
                    FROM combined
                ) t
                WHERE rn = 1
                ORDER BY instrument_key ASC, timestamp ASC
            ) TO '{tmp_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
    finally:
        con.close()

    # Validate written temp Parquet readability before atomic replacement
    meta = pq.read_metadata(tmp_path)
    if meta.num_rows <= 0:
        tmp_path.unlink(missing_ok=True)
        raise RuntimeError(f"Written Parquet batch is unexpectedly empty: {tmp_path}")

    os.replace(tmp_path, target)
    log.info(
        "Updated %s: %d total rows (%d bytes)",
        target, meta.num_rows, target.stat().st_size,
    )
    return target
