"""
Exchange-Aware Market Hours, Holidays, and Dynamic Session Windows (NSE & MCX).

Queries Upstox /v2/market/holidays and /v2/market/timings/{date} when token is active
so morning, evening (MCX 23:30 vs US-DST 23:55), Muhurat, and partial exchange holidays
(where NSE is closed but MCX evening session is open) are resolved accurately.
"""

import os
from datetime import date, datetime, time, timedelta, timezone

import requests

from config import UPSTOX_V2_BASE
from utils.logger import get_logger

log = get_logger("market_hours")
IST = timezone(timedelta(hours=5, minutes=30))

_holiday_cache: dict[str, object] = {"year": None, "holidays": []}
_timings_cache: dict[str, dict[str, tuple[time, time]]] = {}


def _auth_headers() -> dict[str, str] | None:
    tok = os.environ.get("UPSTOX_ACCESS_TOKEN", "").strip()
    if not tok or tok == "your_upstox_access_token":
        return None
    return {"Authorization": f"Bearer {tok}", "Accept": "application/json"}


def fetch_holidays(force: bool = False) -> list[dict]:
    """Fetch Upstox trading holidays for the current year and cache in memory."""
    year = date.today().year
    if not force and _holiday_cache["year"] == year:
        return _holiday_cache["holidays"]  # type: ignore[return-value]

    hdrs = _auth_headers()
    if not hdrs:
        return []
    try:
        r = requests.get(f"{UPSTOX_V2_BASE}/market/holidays", headers=hdrs, timeout=10)
        if r.status_code == 200 and r.json().get("status") == "success":
            data = r.json().get("data") or []
            _holiday_cache["year"] = year
            _holiday_cache["holidays"] = data
            return data
    except Exception as exc:
        log.warning("Failed fetching Upstox holidays: %s", exc)
    return []


def fetch_exchange_timings(query_date: date | None = None) -> dict[str, tuple[time, time]]:
    """
    Query /v2/market/timings/{YYYY-MM-DD} for exact NSE/NFO/MCX open & close times.
    Upstox returns start_time / end_time in epoch milliseconds.
    """
    qd = query_date or date.today()
    qd_str = qd.isoformat()
    if qd_str in _timings_cache:
        return _timings_cache[qd_str]

    hdrs = _auth_headers()
    parsed: dict[str, tuple[time, time]] = {}
    if hdrs:
        try:
            r = requests.get(f"{UPSTOX_V2_BASE}/market/timings/{qd_str}", headers=hdrs, timeout=10)
            if r.status_code == 200 and r.json().get("status") == "success":
                for row in (r.json().get("data") or []):
                    exch = str(row.get("exchange", "")).upper()
                    st_ms = row.get("start_time")
                    en_ms = row.get("end_time")
                    if exch and st_ms and en_ms:
                        st_dt = datetime.fromtimestamp(int(st_ms) / 1000.0, tz=IST).time().replace(second=0, microsecond=0)
                        en_dt = datetime.fromtimestamp(int(en_ms) / 1000.0, tz=IST).time().replace(second=0, microsecond=0)
                        parsed[exch] = (st_dt, en_dt)
        except Exception as exc:
            log.warning("Failed fetching market timings for %s: %s", qd_str, exc)

    if parsed:
        _timings_cache[qd_str] = parsed
    return parsed


def is_weekend(query_date: date | None = None) -> bool:
    d = query_date or date.today()
    return d.weekday() >= 5


def is_holiday(query_date: date | None = None, exchange: str = "NSE") -> bool:
    """
    Check if exchange ('NSE', 'NFO', or 'MCX') is completely closed on query_date.
    For partial holidays where Upstox lists closed_exchanges/open_exchanges, MCX may
    remain open for the evening session even when NSE is closed.
    """
    d = query_date or date.today()
    d_str = d.isoformat()
    target = exchange.upper()
    if target == "NFO":
        target = "NFO"

    # If timings API returns valid open/close for the exchange on d, it is a trading day!
    timings = fetch_exchange_timings(d)
    if target in timings or (target == "NSE" and "NFO" in timings):
        return False

    for h in fetch_holidays():
        if str(h.get("date", ""))[:10] != d_str:
            continue
        closed_ex = [str(x).upper() for x in (h.get("closed_exchanges") or [])]
        open_ex = [str(x).upper() for x in (h.get("open_exchanges") or [])]
        if open_ex and any(target in x or (target == "NSE" and "NFO" in x) for x in open_ex):
            return False
        if not closed_ex or any(target in x or (target == "NSE" and "NFO" in x) for x in closed_ex):
            return True
    return False


def is_market_day(query_date: date | None = None, exchange: str = "NSE") -> bool:
    d = query_date or date.today()
    return (not is_weekend(d)) and (not is_holiday(d, exchange=exchange))


def get_session_window(exchange: str = "NSE", query_date: date | None = None) -> tuple[time, time]:
    """
    Return exact (open_time, close_time) in IST for NSE/NFO or MCX.
    Falls back cleanly if Upstox timings API is unavailable (NSE 09:15-15:30;
    MCX 09:00-23:55 US winter DST Nov-early Mar else 09:00-23:30).
    """
    qd = query_date or date.today()
    ex = exchange.upper()
    timings = fetch_exchange_timings(qd)
    if ex in timings:
        return timings[ex]
    if ex == "NSE" and "NFO" in timings:
        return timings["NFO"]
    if ex == "MCX":
        # MCX seasonal close: 23:55 IST roughly Nov-Feb (US standard time), 23:30 IST Mar-Oct
        close_t = time(23, 55) if qd.month in (11, 12, 1, 2) else time(23, 30)
        return time(9, 0), close_t
    return time(9, 15), time(15, 30)
