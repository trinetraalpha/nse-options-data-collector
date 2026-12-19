"""
Upstox Market Data Feed v3 Async WebSocket Streamer.

Features:
  - Authorizes via GET /v3/feed/market-data-feed/authorize
  - Subscribes in chunks of <= 100 keys using binary-encoded JSON request
  - Dynamically subscribes ATM-windowed options once initial spot/future ticks arrive
  - Decodes MarketDataFeedV3_pb2.FeedResponse binary frames into MinuteBarAggregator
  - Exponential backoff reconnect & graceful session-end flush
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import datetime, time, timedelta, timezone

import requests
import websockets

from auth.upstox_auth import verify_access_token
from config import UPSTOX_V3_BASE, WS_MAX_KEYS_FULL, WS_SUBSCRIBE_CHUNK
from ingestion.candle_aggregator import MinuteBarAggregator, decode_feed_item
from ingestion.proto import MarketDataFeedV3_pb2 as pb
from universe.instrument_master import (
    InstrumentMeta,
    UniverseResolver,
    anchors_by_symbol,
    download_or_load_master,
    fetch_anchor_ltps,
    fetch_nifty50_symbols,
)
from utils.logger import get_logger
from utils.market_hours import get_session_window

log = get_logger("ws_feed_v3")
IST = timezone(timedelta(hours=5, minutes=30))


def authorize_ws_feed_v3(token: str) -> str:
    """Request one-time authorized WebSocket v3 URI from Upstox."""
    resp = requests.get(
        f"{UPSTOX_V3_BASE}/feed/market-data-feed/authorize",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        timeout=15,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"WS v3 authorize failed HTTP {resp.status_code}: {resp.text[:300]}")
    body = resp.json()
    uri = (body.get("data") or {}).get("authorized_redirect_uri")
    if not uri:
        raise RuntimeError(f"No authorized_redirect_uri returned: {body}")
    return uri


def _build_sub_payload(keys: list[str], mode: str = "full") -> bytes:
    return json.dumps({
        "guid": str(uuid.uuid4()),
        "method": "sub",
        "data": {"mode": mode, "instrumentKeys": keys},
    }).encode("utf-8")


async def _send_subscriptions(ws, keys: list[str], mode: str = "full") -> None:
    for i in range(0, len(keys), WS_SUBSCRIBE_CHUNK):
        chunk = keys[i : i + WS_SUBSCRIBE_CHUNK]
        await ws.send(_build_sub_payload(chunk, mode=mode))
        await asyncio.sleep(0.05)


async def stream_exchange_session(
    exchange: str = "NSE",
    mode: str = "full",
    max_duration_sec: int | None = None,
) -> None:
    """
    Stream live Upstox Market Data Feed v3 for NSE or MCX until session close.
    Automatically expands subscriptions to ATM-centered options after anchor LTPs arrive.
    """
    ex = exchange.upper()
    ok, auth_msg = verify_access_token(alert_on_failure=True)
    if not ok:
        raise RuntimeError(f"Auth check failed before {ex} WS start: {auth_msg}")
    token = os.environ["UPSTOX_ACCESS_TOKEN"].strip()

    today = datetime.now(IST).date()
    _, close_t = get_session_window(ex, today)
    stop_dt = datetime.combine(today, close_t, tzinfo=IST) + timedelta(minutes=2)
    if stop_dt <= datetime.now(IST) and max_duration_sec is None:
        log.info("%s session already ended (%s IST). Skipping WS live stream.", ex, close_t)
        return

    records = download_or_load_master(trade_date=today)
    n50 = fetch_nifty50_symbols() if ex == "NSE" else None
    resolver = UniverseResolver(records, trade_date=today, nifty50_symbols=n50)

    base_metas = resolver.resolve_mcx_base() if ex == "MCX" else resolver.resolve_nse_base()
    base_keys = [m.instrument_key for m in base_metas]

    # Seed initial ATM option window using REST LTP batch (if market already open)
    anchor_ltps = fetch_anchor_ltps(base_keys, token)
    sym_anchors = anchors_by_symbol(base_metas, anchor_ltps)
    full_metas = resolver.build_universe(ex, spot_anchors=sym_anchors, max_ws_keys=WS_MAX_KEYS_FULL)

    agg = MinuteBarAggregator({m.instrument_key: m for m in full_metas}, exchange=ex)
    subscribed_keys = [m.instrument_key for m in full_metas]
    options_centered = bool(sym_anchors)

    log.info(
        "%s WS v3 starting: %d keys (mode=%s, centered=%s, close=%s IST)",
        ex, len(subscribed_keys), mode, options_centered, close_t,
    )

    started_at = datetime.now(IST)
    backoff = 2
    last_flush = datetime.now(IST)
    last_recenter = datetime.now(IST)

    while True:
        now = datetime.now(IST)
        if now >= stop_dt and max_duration_sec is None:
            break
        if max_duration_sec is not None and (now - started_at).total_seconds() >= max_duration_sec:
            break

        try:
            ws_uri = authorize_ws_feed_v3(token)
            async with websockets.connect(
                ws_uri,
                ping_interval=20,
                ping_timeout=20,
                max_size=16 * 1024 * 1024,
            ) as ws:
                log.info("%s WS v3 connected; subscribing %d keys", ex, len(subscribed_keys))
                await _send_subscriptions(ws, subscribed_keys, mode=mode)
                backoff = 2

                while True:
                    now = datetime.now(IST)
                    if now >= stop_dt and max_duration_sec is None:
                        break
                    if max_duration_sec is not None and (now - started_at).total_seconds() >= max_duration_sec:
                        break

                    try:
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    except asyncio.TimeoutError:
                        raw_msg = None

                    if isinstance(raw_msg, bytes):
                        resp = pb.FeedResponse()
                        resp.ParseFromString(raw_msg)
                        feed_ts = int(resp.currentTs) if resp.currentTs > 0 else int(now.timestamp() * 1000)
                        for ikey, feed_item in resp.feeds.items():
                            snap = decode_feed_item(ikey, feed_item, feed_ts)
                            if snap is not None:
                                agg.ingest_tick(snap)

                    # Flush completed 1-minute bars every 30s
                    if (now - last_flush).total_seconds() >= 30:
                        written = agg.flush_to_staging(trade_date_str=today.isoformat(), flush_all=False)
                        if written > 0:
                            log.debug("%s flushed %d 1m bars to staging", ex, written)
                        last_flush = now

                    # Dynamically re-center ATM options once live ticks arrive or every 30 min
                    if (not options_centered and agg.get_latest_ltps()) or (now - last_recenter).total_seconds() >= 1800:
                        live_ltps = agg.get_latest_ltps()
                        new_anchors = anchors_by_symbol(base_metas, live_ltps)
                        if new_anchors:
                            new_metas = resolver.build_universe(ex, spot_anchors=new_anchors, max_ws_keys=WS_MAX_KEYS_FULL)
                            existing_set = set(subscribed_keys)
                            added: list[InstrumentMeta] = [m for m in new_metas if m.instrument_key not in existing_set]
                            if added:
                                agg.register_metas(added)
                                room = WS_MAX_KEYS_FULL - len(subscribed_keys)
                                if room > 0:
                                    add_keys = [m.instrument_key for m in added[:room]]
                                    await _send_subscriptions(ws, add_keys, mode=mode)
                                    subscribed_keys.extend(add_keys)
                                    log.info("%s dynamically subscribed %d new ATM option keys", ex, len(add_keys))
                            options_centered = True
                            last_recenter = now

        except Exception as exc:
            log.warning("%s WS v3 disconnected (%s); reconnecting in %ds", ex, exc, backoff)
            agg.flush_to_staging(trade_date_str=today.isoformat(), flush_all=False)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    flushed = agg.flush_to_staging(trade_date_str=today.isoformat(), flush_all=True)
    log.info("%s WS v3 session ended cleanly (final flush: %d bars).", ex, flushed)
