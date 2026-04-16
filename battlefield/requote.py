"""
requote.py — WebSocket requoting latency analyzer.

Subscribes to a live Polymarket 5-min BTC market and Binance btcusdt@trade
simultaneously.  When BTC moves >= threshold from a rolling reference price,
records the timestamp and measures how quickly Polymarket price_change events
follow.

Returns structured RequoteReport — no direct terminal output.
"""
from __future__ import annotations

import asyncio
import json
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional

import requests

try:
    import websockets
except ImportError:
    websockets = None

GAMMA_API = "https://gamma-api.polymarket.com"
BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@trade"
POLYMARKET_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"


# ─── Data Structures ────────────────────────────────────────────────────────

@dataclass
class RequoteReport:
    duration_seconds: float = 0.0
    btc_move_events: int = 0
    btc_move_threshold: float = 5.0
    price_changes_total: int = 0
    price_changes_per_sec_avg: float = 0.0
    price_changes_per_sec_peak: float = 0.0
    requote_latencies_ms: list = field(default_factory=list)
    latency_p50_ms: float = 0.0
    latency_p90_ms: float = 0.0
    latency_p99_ms: float = 0.0
    book_depth_snapshots: list = field(default_factory=list)
    market_slug: str = ""
    market_token_ids: list = field(default_factory=list)
    btc_price_start: float = 0.0
    btc_price_end: float = 0.0
    btc_trades_total: int = 0
    error: str = ""


@dataclass
class _BtcMoveEvent:
    timestamp: float
    price_before: float
    price_after: float
    matched: bool = False
    latency_ms: float = 0.0


# ─── Market Discovery ───────────────────────────────────────────────────────

def _find_live_5m_market() -> Optional[dict]:
    """Find the currently active BTC 5-min market via Gamma slug probing."""
    now = int(time.time())
    current_boundary = now - (now % 300)

    # Try current, next, and previous windows
    for ts in [current_boundary, current_boundary + 300, current_boundary - 300]:
        slug = f"btc-updown-5m-{ts}"
        try:
            resp = requests.get(
                f"{GAMMA_API}/markets/slug/{slug}", timeout=10
            )
            if resp.status_code == 200:
                market = resp.json()
                if market.get("acceptingOrders", False):
                    clob_ids = market.get("clobTokenIds")
                    if isinstance(clob_ids, str):
                        try:
                            clob_ids = json.loads(clob_ids)
                        except json.JSONDecodeError:
                            clob_ids = [clob_ids]
                    if not isinstance(clob_ids, list):
                        clob_ids = []

                    condition_id = market.get("conditionId", "")
                    return {
                        "slug": slug,
                        "condition_id": condition_id,
                        "token_ids": [str(t) for t in clob_ids if t],
                        "end_date": market.get("endDate", ""),
                    }
        except Exception:
            continue
    return None


# ─── Percentile Helper ───────────────────────────────────────────────────────

def _percentile(data: list, p: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    idx = int(len(s) * p / 100)
    idx = min(idx, len(s) - 1)
    return s[idx]


# ─── Core Async Engine ───────────────────────────────────────────────────────

async def _run_capture(
    market_info: dict,
    duration_secs: float,
    btc_threshold: float,
    on_progress: Optional[Callable],
) -> RequoteReport:
    """Run dual-WebSocket capture and return the report."""

    report = RequoteReport(
        btc_move_threshold=btc_threshold,
        market_slug=market_info["slug"],
        market_token_ids=market_info["token_ids"],
    )

    # Shared state accessed from both WS tasks
    btc_price = {"current": 0.0, "reference": 0.0, "count": 0}
    move_events: list[_BtcMoveEvent] = []
    poly_timestamps: deque = deque(maxlen=100_000)
    per_second_counts: list[int] = []
    start_time = time.monotonic()
    stop_event = asyncio.Event()

    # Track price_change rate in 1-second buckets
    current_second_count = {"ts": 0, "count": 0}

    def _progress(phase, detail):
        if on_progress:
            on_progress(phase, detail)

    # ── Binance task ──────────────────────────────────────────────────────

    async def binance_listener():
        nonlocal btc_price
        try:
            async with websockets.connect(BINANCE_WS, ping_interval=20) as ws:
                _progress("binance", "Connected to Binance btcusdt@trade")
                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    except asyncio.TimeoutError:
                        continue
                    except websockets.ConnectionClosed:
                        break

                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        continue

                    price = float(msg.get("p", 0))
                    if price <= 0:
                        continue

                    trade_ts = time.monotonic()
                    btc_price["count"] += 1

                    if btc_price["current"] == 0:
                        btc_price["current"] = price
                        btc_price["reference"] = price
                        report.btc_price_start = price

                    btc_price["current"] = price
                    report.btc_price_end = price
                    report.btc_trades_total = btc_price["count"]

                    delta = abs(price - btc_price["reference"])
                    if delta >= btc_threshold:
                        ev = _BtcMoveEvent(
                            timestamp=trade_ts,
                            price_before=btc_price["reference"],
                            price_after=price,
                        )
                        move_events.append(ev)
                        btc_price["reference"] = price
                        _progress(
                            "btc_move",
                            f"BTC moved ${delta:.1f}: "
                            f"${ev.price_before:.0f} -> ${ev.price_after:.0f} "
                            f"({len(move_events)} events)"
                        )

        except Exception as exc:
            report.error = f"Binance WS error: {exc}"

    # ── Polymarket task ───────────────────────────────────────────────────

    async def polymarket_listener():
        token_ids = market_info["token_ids"]
        if not token_ids:
            report.error = "No token IDs to subscribe"
            return

        try:
            async with websockets.connect(POLYMARKET_WS, ping_interval=20) as ws:
                # Subscribe to the market's assets
                sub_msg = {
                    "type": "market",
                    "assets_ids": token_ids,
                }
                await ws.send(json.dumps(sub_msg))
                _progress("polymarket", f"Subscribed to {len(token_ids)} token IDs")

                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    except asyncio.TimeoutError:
                        continue
                    except websockets.ConnectionClosed:
                        break

                    recv_ts = time.monotonic()

                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        continue

                    # Only count price_change events
                    event_type = ""
                    if isinstance(msg, dict):
                        event_type = msg.get("event_type", "")
                    elif isinstance(msg, list):
                        for item in msg:
                            if isinstance(item, dict) and item.get("event_type") == "price_change":
                                event_type = "price_change"
                                break

                    if event_type != "price_change":
                        # Also accept initial book snapshots for depth tracking
                        if isinstance(msg, dict) and ("bids" in msg or "asks" in msg):
                            bids = msg.get("bids", [])
                            asks = msg.get("asks", [])
                            report.book_depth_snapshots.append({
                                "ts": recv_ts - start_time,
                                "bid_levels": len(bids) if isinstance(bids, list) else 0,
                                "ask_levels": len(asks) if isinstance(asks, list) else 0,
                            })
                        continue

                    poly_timestamps.append(recv_ts)
                    report.price_changes_total += 1

                    # Track per-second rate
                    sec = int(recv_ts)
                    if sec != current_second_count["ts"]:
                        if current_second_count["ts"] > 0:
                            per_second_counts.append(current_second_count["count"])
                        current_second_count["ts"] = sec
                        current_second_count["count"] = 1
                    else:
                        current_second_count["count"] += 1

                    # Match against unmatched BTC move events
                    for ev in move_events:
                        if not ev.matched and recv_ts > ev.timestamp:
                            ev.matched = True
                            ev.latency_ms = (recv_ts - ev.timestamp) * 1000
                            break

        except Exception as exc:
            if not report.error:
                report.error = f"Polymarket WS error: {exc}"

    # ── Timer task ────────────────────────────────────────────────────────

    async def timer():
        interval = 5.0
        elapsed = 0.0
        while elapsed < duration_secs:
            await asyncio.sleep(min(interval, duration_secs - elapsed))
            elapsed = time.monotonic() - start_time
            _progress(
                "capture",
                f"{elapsed:.0f}s / {duration_secs:.0f}s | "
                f"BTC: ${btc_price['current']:,.0f} | "
                f"Moves: {len(move_events)} | "
                f"PriceChanges: {report.price_changes_total}"
            )
        stop_event.set()

    # ── Run all tasks ─────────────────────────────────────────────────────

    _progress("starting", f"Capturing for {duration_secs}s on {market_info['slug']}...")

    await asyncio.gather(
        binance_listener(),
        polymarket_listener(),
        timer(),
    )

    # Flush last second bucket
    if current_second_count["count"] > 0:
        per_second_counts.append(current_second_count["count"])

    # ── Compute stats ─────────────────────────────────────────────────────

    report.duration_seconds = time.monotonic() - start_time
    report.btc_move_events = len(move_events)

    latencies = [ev.latency_ms for ev in move_events if ev.matched]
    report.requote_latencies_ms = latencies
    report.latency_p50_ms = _percentile(latencies, 50)
    report.latency_p90_ms = _percentile(latencies, 90)
    report.latency_p99_ms = _percentile(latencies, 99)

    if report.duration_seconds > 0:
        report.price_changes_per_sec_avg = report.price_changes_total / report.duration_seconds

    if per_second_counts:
        report.price_changes_per_sec_peak = max(per_second_counts)

    return report


# ─── Public Entry Point ──────────────────────────────────────────────────────

def run_requote_analysis(
    duration_secs: float = 300.0,
    btc_move_threshold: float = 5.0,
    on_progress: Optional[Callable] = None,
) -> RequoteReport:
    """
    Run the live requoting latency analysis.

    Blocks for duration_secs while capturing WebSocket data.
    """
    if websockets is None:
        report = RequoteReport(btc_move_threshold=btc_move_threshold)
        report.error = "websockets library not installed (pip install websockets)"
        return report

    if on_progress:
        on_progress("discovery", "Finding live BTC 5m market...")

    market_info = _find_live_5m_market()
    if market_info is None:
        report = RequoteReport(btc_move_threshold=btc_move_threshold)
        report.error = "No active BTC 5m market found — market may be between windows"
        if on_progress:
            on_progress("discovery", report.error)
        return report

    if on_progress:
        on_progress("discovery", f"Found market: {market_info['slug']}")

    return asyncio.run(_run_capture(market_info, duration_secs, btc_move_threshold, on_progress))
