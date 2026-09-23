#!/usr/bin/env python3
"""
signal_engine.py
-----------------
Six-stage BTC 5-min Up/Down signal engine for Polymarket.
Read-only: computes scores, blinks a signal when all six pass threshold,
pushes the event to your Cloudflare Worker (magicworldbot.uk) via HTTPS.

NO ORDER EXECUTION. This never places a trade. It only detects and reports.

Requires:
    pip install websockets requests --break-system-packages

Env vars (put in ~/.signal_engine.env or export before running):
    SIGNAL_PUSH_URL   e.g. https://magicworldbot.uk/api/signal
    SIGNAL_SECRET     shared secret, must match the Worker's SIGNAL_SECRET
    POLYMARKET_SLUG_PREFIX  e.g. "btc-updown-5m"  (adjust to the live slug pattern)

Run:
    python3 signal_engine.py
"""

import os
import time
import json
import math
import sqlite3
import logging
import threading
from collections import deque
from datetime import datetime, timezone

import requests

try:
    import websocket  # pip install websocket-client
except ImportError:
    websocket = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("signal_engine")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
PUSH_URL = os.environ.get("SIGNAL_PUSH_URL", "https://magicworldbot.uk/api/signal")
SECRET = os.environ.get("SIGNAL_SECRET", "")
SLUG_PREFIX = os.environ.get("POLYMARKET_SLUG_PREFIX", "btc-updown-5m")

BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@trade"
GAMMA_API = "https://gamma-api.polymarket.com/markets"
CLOB_PRICE_API = "https://clob.polymarket.com/prices-history"

PRICE_WINDOW_SECONDS = 60          # how far back SPOTTER looks for a BTC move
FAIR_VALUE_SENSITIVITY = 0.00006   # tune: how many cents of fair-prob shift per $1 BTC move
EDGE_MIN_CENTS = 3                 # minimum edge (in cents) after costs to count as a pass
FEE_SLIPPAGE_CENTS = 2             # assumed round-trip cost estimate, tune with real fills
LIQUIDITY_MIN_USD = 50             # minimum resting size TAKER wants to see on both sides
SCORE_THRESHOLD = 60               # 0-100 score each stage must clear to "pass"
POLL_SECONDS = 2                   # how often to re-evaluate the market

DB_PATH = os.path.expanduser("~/signal_engine_queue.db")

# ---------------------------------------------------------------------------
# Durable push queue (SQLite) — same pattern as make_webhook_sender.py,
# so a flaky Termux connection doesn't drop signals.
# ---------------------------------------------------------------------------
def init_db():
    con = sqlite3.connect(DB_PATH)
    con.execute("""
        CREATE TABLE IF NOT EXISTS queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            sent INTEGER DEFAULT 0
        )
    """)
    con.commit()
    con.close()

def enqueue(payload: dict):
    con = sqlite3.connect(DB_PATH)
    con.execute("INSERT INTO queue (payload, created_at) VALUES (?, ?)",
                (json.dumps(payload), datetime.now(timezone.utc).isoformat()))
    con.commit()
    con.close()

def flush_queue():
    con = sqlite3.connect(DB_PATH)
    rows = con.execute("SELECT id, payload FROM queue WHERE sent = 0 ORDER BY id ASC LIMIT 20").fetchall()
    for row_id, payload in rows:
        try:
            resp = requests.post(
                PUSH_URL,
                headers={"Content-Type": "application/json", "X-Signal-Secret": SECRET},
                data=payload,
                timeout=5,
            )
            if resp.status_code == 200:
                con.execute("UPDATE queue SET sent = 1 WHERE id = ?", (row_id,))
                con.commit()
            else:
                log.warning("push failed status=%s body=%s", resp.status_code, resp.text[:200])
                break  # stop this pass, retry next loop
        except requests.RequestException as e:
            log.warning("push error: %s", e)
            break
    con.close()

# ---------------------------------------------------------------------------
# BTC price feed (Binance trade stream, rolling window)
# ---------------------------------------------------------------------------
price_lock = threading.Lock()
price_history = deque()  # list of (ts, price)

def on_ws_message(ws, message):
    data = json.loads(message)
    price = float(data["p"])
    ts = time.time()
    with price_lock:
        price_history.append((ts, price))
        cutoff = ts - PRICE_WINDOW_SECONDS
        while price_history and price_history[0][0] < cutoff:
            price_history.popleft()

def on_ws_error(ws, error):
    log.warning("binance ws error: %s", error)

def on_ws_close(ws, *args):
    log.warning("binance ws closed, reconnecting in 3s")
    time.sleep(3)
    start_binance_ws()

def start_binance_ws():
    if websocket is None:
        log.error("websocket-client not installed: pip install websocket-client --break-system-packages")
        return
    def run():
        ws = websocket.WebSocketApp(
            BINANCE_WS,
            on_message=on_ws_message,
            on_error=on_ws_error,
            on_close=on_ws_close,
        )
        ws.run_forever()
    t = threading.Thread(target=run, daemon=True)
    t.start()

def get_price_snapshot():
    with price_lock:
        if not price_history:
            return None, None
        latest = price_history[-1][1]
        oldest = price_history[0][1]
        return latest, oldest

# ---------------------------------------------------------------------------
# Polymarket: fetch current 5-min BTC market prices
# NOTE: confirm the live slug/endpoint shape before relying on this —
# Polymarket's API surface changes; this hits the Gamma API for market
# metadata and CLOB REST for the current bid/ask. Adjust slug matching
# to whatever the live market naming convention is when you test.
# ---------------------------------------------------------------------------
def get_active_market():
    try:
        resp = requests.get(GAMMA_API, params={"active": "true", "closed": "false"}, timeout=5)
        resp.raise_for_status()
        markets = resp.json()
        for m in markets:
            slug = m.get("slug", "")
            if SLUG_PREFIX in slug:
                return m
    except requests.RequestException as e:
        log.warning("gamma api error: %s", e)
    return None

def get_market_prices(market: dict):
    """
    Returns (up_price_cents, down_price_cents, up_liquidity_usd, down_liquidity_usd)
    Adjust field names to match the actual market object shape.
    """
    try:
        outcome_prices = market.get("outcomePrices")  # often a JSON string list ["0.41","0.59"]
        if isinstance(outcome_prices, str):
            outcome_prices = json.loads(outcome_prices)
        up = float(outcome_prices[0]) * 100
        down = float(outcome_prices[1]) * 100
        liquidity = float(market.get("liquidity", 0))
        return up, down, liquidity, liquidity
    except (KeyError, IndexError, ValueError, TypeError) as e:
        log.warning("price parse error: %s", e)
        return None, None, None, None

# ---------------------------------------------------------------------------
# Six-stage scoring
# ---------------------------------------------------------------------------
def score_spotter(latest, oldest):
    """Has BTC moved meaningfully within the window? 0-100."""
    if latest is None or oldest is None or oldest == 0:
        return 0, 0.0
    delta = latest - oldest
    pct_move = abs(delta) / oldest * 100
    score = min(100, pct_move * 4000)  # tune: 0.025% move ~= 100 score
    return score, delta

def score_prior(delta_btc):
    """Fair-value shift implied by the BTC move. Returns (score, fair_shift_cents)."""
    fair_shift_cents = delta_btc * FAIR_VALUE_SENSITIVITY * 100
    score = min(100, abs(fair_shift_cents) * 15)
    return score, fair_shift_cents

def score_edge(market_up_cents, fair_shift_cents):
    """Does the gap between fair value and market price survive costs?"""
    if market_up_cents is None:
        return 0, 0.0
    fair_up = market_up_cents + fair_shift_cents
    raw_edge = fair_up - market_up_cents  # equals fair_shift_cents, kept explicit for clarity
    net_edge = abs(raw_edge) - FEE_SLIPPAGE_CENTS
    score = 0 if net_edge < EDGE_MIN_CENTS else min(100, net_edge * 20)
    direction = "UP" if raw_edge > 0 else "DOWN"
    return score, direction

def score_kelly(net_edge_cents, market_price_cents):
    """Kelly fraction as a confidence score, not a live position size (no auto-entry)."""
    if market_price_cents is None or market_price_cents <= 0:
        return 0, 0.0
    p = min(0.99, max(0.01, (market_price_cents + net_edge_cents) / 100))
    b = (100 - market_price_cents) / market_price_cents if market_price_cents > 0 else 0
    q = 1 - p
    f_star = (b * p - q) / b if b > 0 else 0
    f_star = max(0.0, min(1.0, f_star))
    score = min(100, f_star * 300)
    return score, f_star

def score_taker(up_liq, down_liq):
    """Is there enough resting liquidity on both sides to actually fill?"""
    if up_liq is None or down_liq is None:
        return 0
    min_liq = min(up_liq, down_liq)
    score = min(100, (min_liq / LIQUIDITY_MIN_USD) * 100)
    return score

def score_closer(up_cents, down_cents):
    """Does a complete set (Up+Down) leave a sane, boundable residual?"""
    if up_cents is None or down_cents is None:
        return 0
    combined = up_cents + down_cents
    # combined should sit close to 100c; big deviation = stale/bad data
    deviation = abs(100 - combined)
    score = max(0, 100 - deviation * 10)
    return score

# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
def evaluate_once():
    latest, oldest = get_price_snapshot()
    market = get_active_market()
    if market is None:
        log.info("no active market found for slug prefix '%s'", SLUG_PREFIX)
        return

    up_c, down_c, up_liq, down_liq = get_market_prices(market)

    spotter, delta_btc = score_spotter(latest, oldest)
    prior, fair_shift = score_prior(delta_btc)
    edge, direction = score_edge(up_c, fair_shift)
    net_edge_cents = abs(fair_shift) - FEE_SLIPPAGE_CENTS
    kelly, f_star = score_kelly(net_edge_cents, up_c if direction == "UP" else down_c)
    taker = score_taker(up_liq, down_liq)
    closer = score_closer(up_c, down_c)

    scores = {
        "spotter": round(spotter, 1),
        "prior": round(prior, 1),
        "edge": round(edge, 1),
        "kelly": round(kelly, 1),
        "taker": round(taker, 1),
        "closer": round(closer, 1),
    }
    all_match = all(v >= SCORE_THRESHOLD for v in scores.values())

    payload = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "market_slug": market.get("slug"),
        "btc_price": latest,
        "up_cents": up_c,
        "down_cents": down_c,
        "direction": direction,
        "f_star": round(f_star, 3),
        "scores": scores,
        "all_match": all_match,
    }

    log.info("scores=%s all_match=%s", scores, all_match)

    if all_match:
        log.info("🔔 SIGNAL: all six stages aligned (%s)", direction)

    enqueue(payload)
    flush_queue()

def main():
    init_db()
    start_binance_ws()
    log.info("waiting for BTC price stream to warm up...")
    time.sleep(5)
    log.info("signal engine running (read-only, no auto-entry). Ctrl+C to stop.")
    while True:
        try:
            evaluate_once()
        except Exception as e:
            log.exception("evaluate_once failed: %s", e)
        time.sleep(POLL_SECONDS)

if __name__ == "__main__":
    main()
