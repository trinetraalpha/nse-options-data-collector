"""
Black-Scholes (equity/index spot) & Black-76 (MCX futures-based options) IV & Greeks fallback.
Used during post-market EOD reconciliation whenever backfilled bars lack live WebSocket Greeks.
"""

import math
from datetime import datetime


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def _bs_or_b76_price(S: float, K: float, T: float, r: float, sigma: float, is_call: bool, black76: bool) -> float:
    if T <= 0.0 or sigma <= 0.0:
        return max(0.0, S - K) if is_call else max(0.0, K - S)
    sqrt_t = math.sqrt(T)
    disc = math.exp(-r * T)
    if black76:
        d1 = (math.log(S / K) + 0.5 * sigma * sigma * T) / (sigma * sqrt_t)
        d2 = d1 - sigma * sqrt_t
        return disc * (S * _norm_cdf(d1) - K * _norm_cdf(d2)) if is_call else disc * (K * _norm_cdf(-d2) - S * _norm_cdf(-d1))
    d1 = (math.log(S / K) + (r + 0.5 * sigma * sigma) * T) / (sigma * sqrt_t)
    d2 = d1 - sigma * sqrt_t
    return (S * _norm_cdf(d1) - K * disc * _norm_cdf(d2)) if is_call else (K * disc * _norm_cdf(-d2) - S * _norm_cdf(-d1))


def compute_iv_and_greeks(
    option_price: float,
    underlying: float,
    strike: float,
    time_to_expiry_years: float,
    option_type: str,
    r: float = 0.07,
    black76: bool = False,
) -> dict[str, float | None]:
    """
    Invert option market price via bisection to recover IV and compute (iv, delta, gamma, theta, vega).
    Returns dict with keys iv (in % like 14.50 or decimal — note Upstox WS OptionGreeks uses decimal?
    Wait: standardize consistently on percentage IV e.g. 14.50 or decimal? Upstox /v3 option-greek returns
    IV around 14.5 or 0.145; store annualized IV in % e.g. sigma * 100 matching NSE conventions).
    """
    empty = {"iv": None, "delta": None, "gamma": None, "theta": None, "vega": None}
    if (
        option_price is None or underlying is None or strike is None
        or option_price <= 0.0 or underlying <= 0.0 or strike <= 0.0 or time_to_expiry_years <= 0.0
    ):
        return empty

    is_call = option_type.upper() == "CE"
    T = max(time_to_expiry_years, 1.0 / (365.0 * 1440.0))
    disc = math.exp(-r * T)
    intrinsic = (
        disc * max(0.0, underlying - strike) if (black76 and is_call)
        else disc * max(0.0, strike - underlying) if black76
        else max(0.0, underlying - strike * disc) if is_call
        else max(0.0, strike * disc - underlying)
    )
    if option_price <= intrinsic + 1e-4:
        return {
            "iv": None,
            "delta": (disc if is_call else -disc) if black76 and intrinsic > 0 else ((1.0 if is_call else -1.0) if intrinsic > 0 else 0.0),
            "gamma": 0.0,
            "theta": 0.0,
            "vega": 0.0,
        }

    lo, hi = 1e-4, 5.0
    if option_price >= _bs_or_b76_price(underlying, strike, T, r, hi, is_call, black76):
        sigma = hi
    else:
        for _ in range(36):
            mid = 0.5 * (lo + hi)
            if _bs_or_b76_price(underlying, strike, T, r, mid, is_call, black76) < option_price:
                lo = mid
            else:
                hi = mid
        sigma = 0.5 * (lo + hi)

    sqrt_t = math.sqrt(T)
    if black76:
        d1 = (math.log(underlying / strike) + 0.5 * sigma * sigma * T) / (sigma * sqrt_t)
        d2 = d1 - sigma * sqrt_t
        pdf = _norm_pdf(d1)
        delta = disc * _norm_cdf(d1) if is_call else -disc * _norm_cdf(-d1)
        gamma = (disc * pdf) / (underlying * sigma * sqrt_t)
        vega = (disc * underlying * pdf * sqrt_t) / 100.0
        term1 = -(disc * underlying * pdf * sigma) / (2.0 * sqrt_t)
        if is_call:
            theta = (term1 + r * disc * (underlying * _norm_cdf(d1) - strike * _norm_cdf(d2))) / 365.0
        else:
            theta = (term1 + r * disc * (strike * _norm_cdf(-d2) - underlying * _norm_cdf(-d1))) / 365.0
    else:
        d1 = (math.log(underlying / strike) + (r + 0.5 * sigma * sigma) * T) / (sigma * sqrt_t)
        d2 = d1 - sigma * sqrt_t
        pdf = _norm_pdf(d1)
        delta = _norm_cdf(d1) if is_call else _norm_cdf(d1) - 1.0
        gamma = pdf / (underlying * sigma * sqrt_t)
        vega = (underlying * pdf * sqrt_t) / 100.0
        term1 = -(underlying * pdf * sigma) / (2.0 * sqrt_t)
        if is_call:
            theta = (term1 - r * strike * disc * _norm_cdf(d2)) / 365.0
        else:
            theta = (term1 + r * strike * disc * _norm_cdf(-d2)) / 365.0

    return {
        "iv": round(sigma * 100.0, 4),
        "delta": round(delta, 4),
        "gamma": round(gamma, 6),
        "theta": round(theta, 4),
        "vega": round(vega, 4),
    }


def years_to_expiry(ts: datetime, expiry_date_str: str, exchange: str = "NSE") -> float:
    """Compute remaining time to expiry in years using 15:30 IST (NSE/NFO) or 23:30 IST (MCX)."""
    exp_d = datetime.fromisoformat(expiry_date_str[:10]).date()
    exp_hour, exp_min = (23, 30) if exchange == "MCX" else (15, 30)
    exp_dt = datetime(exp_d.year, exp_d.month, exp_d.day, exp_hour, exp_min, tzinfo=ts.tzinfo)
    mins = max((exp_dt - ts).total_seconds() / 60.0, 1.0)
    return mins / (365.0 * 1440.0)
