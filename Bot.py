import os
import html
import time
import threading
import traceback
import requests
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn
from collections import deque
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor

# ==========================================
# 1. SETTINGS
# ==========================================
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "9056563999:AAF6eL8F6ktfN8dUg0pwPRzgEz_xC43Diqw").strip()
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "5113037629").strip()

MAX_TRADES_MEMORY = 1_000_000
INITIAL_BACKFILL_PAGES = 15
API_PAGE_LIMIT = 1000
HTTP_TIMEOUT = 10
ERROR_COOLDOWN_SEC = 900

DUPLICATE_LOCK_SECONDS = 300
ACTIVE_START_HOUR_IST = 4
ACTIVE_END_HOUR_IST = 23

SYMBOLS = {
    "BTCUSDT": {
        "name": "BITCOIN (BTC)",
        "cb_pair": "BTC-USD",
        "fut_whale_usd": 4_500_000,
        "spot_whale_usd": 1_800_000,
        "cb_inst_usd": 1_000_000,
        "mega_whale_usd": 8_000_000,
        "min_range_1h": 800.0,
        "sweep_buffer": 45.0,
    },
    "PAXGUSDT": {
        "name": "GOLD (XAU/PAXG)",
        "cb_pair": None,
        "fut_whale_usd": 1_000_000,
        "spot_whale_usd": 400_000,
        "cb_inst_usd": 0,
        "mega_whale_usd": 2_000_000,
        "min_range_1h": 18.0,
        "sweep_buffer": 1.8,
    },
}

SPOT_URL = "https://data-api.binance.vision/api/v3/aggTrades"
FUT_URL = "https://fapi.binance.com/fapi/v1/aggTrades"
CB_URL = "https://api.exchange.coinbase.com/products/{pair}/trades?limit=1000"
BYBIT_URL = "https://api.bybit.com/v5/market/recent-trade?category=linear&symbol={sym}&limit=1000"

MARKET_MOVING_NEWS = ["CPI", "Non-Farm", "FOMC", "Federal Funds Rate", "Powell", "GDP"]
NEWS_BUFFER_MINUTES = 30
IST = timezone(timedelta(hours=5, minutes=30))

state_lock = threading.Lock()

last_error_alert = {}
last_recorded_error = "Koi error nahi — Sab theek chal raha hai ✅"
connection_lost = False
manual_pause = False
news_pause_notified = False
cached_mega_news = []
last_news_fetch = 0
bot_start_time = time.time()

last_alert_time = {sym: 0 for sym in SYMBOLS}
slow_data_cache = {sym: {"last_update": 0, "data": None} for sym in SYMBOLS}
sweep_history = {sym: {"last_low_sweep_time": 0, "last_high_sweep_time": 0} for sym in SYMBOLS}


def create_empty_memory():
    return {
        sym: {
            "spot": deque(maxlen=MAX_TRADES_MEMORY),
            "fut": deque(maxlen=MAX_TRADES_MEMORY),
            "cb_spot": deque(maxlen=MAX_TRADES_MEMORY if sym == "BTCUSDT" else 10),
            "bybit_fut": deque(maxlen=MAX_TRADES_MEMORY),
            "last_spot_id": None,
            "last_fut_id": None,
            "last_cb_id": None,
            "seen_bybit_ids": deque(maxlen=5000),
            "seen_bybit_set": set(),
            "initialized": False,
        }
        for sym in SYMBOLS
    }


trade_memory = create_empty_memory()


def get_ist_now():
    return datetime.now(IST)


# ==========================================
# 2. TELEGRAM
# ==========================================
def send_telegram(text):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("Telegram config missing")
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": text, "parse_mode": "HTML"}
    for attempt in range(2):
        try:
            r = requests.post(url, data=payload, timeout=HTTP_TIMEOUT)
            if r.status_code == 200:
                return
            print(f"Telegram HTTP {r.status_code}: {r.text[:200]}")
        except Exception as e:
            print(f"Telegram Error: {e}")
        time.sleep(1 + attempt)


def report_error_with_solution(error_key, problem_title, exact_error, solution_text):
    global last_recorded_error
    with state_lock:
        last_recorded_error = f"{problem_title}: {exact_error}"
        now = time.time()
        if now - last_error_alert.get(error_key, 0) < ERROR_COOLDOWN_SEC:
            return
        last_error_alert[error_key] = now

    msg = (
        f"🆘 <b>APEX RADAR ERROR — {html.escape(problem_title)}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"❌ <b>Gadbad Kya Hai:</b> <code>{html.escape(exact_error)}</code>\n\n"
        f"🛠️ <b>Iska Hal (Solution):</b>\n{html.escape(solution_text)}\n"
        f"💡 <i>Remote Fix ke liye <b>/fix</b> ya check karne ke liye <b>/status</b> bhejein.</i>\n"
        f"🕒 <b>Time:</b> {get_ist_now().strftime('%I:%M %p IST')}"
    )
    print(f"[ERROR] {problem_title} -> {exact_error}")
    send_telegram(msg)


# ==========================================
# 3. HTTP HELPERS
# ==========================================
def safe_get_json(url, silent=False):
    global last_recorded_error
    try:
        res = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=HTTP_TIMEOUT)
        if res.status_code == 200:
            return res.json()
        if not silent:
            host = url.split("/")[2]
            with state_lock:
                last_recorded_error = f"HTTP {res.status_code} on {host}"
            if res.status_code in (418, 429):
                report_error_with_solution(
                    "rate_limit", "Rate Limit Warning",
                    f"Zyada requests (Code {res.status_code})",
                    "1. Bot speed adjust kar raha hai. Thodi der baad /fix bhejein."
                )
    except Exception as e:
        if not silent:
            with state_lock:
                last_recorded_error = f"Fetch Error: {str(e)[:80]}"
    return None


def trade_value(t, side_key="m"):
    price = float(t["p"])
    qty = float(t["q"])
    sign = -1 if t[side_key] else 1
    return price * qty * sign, price


# ==========================================
# 4. TRADE FETCHING
# ==========================================
def fetch_historical_batch(base_url, symbol, pages):
    all_trades = []
    end_id = None
    for _ in range(pages):
        url = f"{base_url}?symbol={symbol}&limit={API_PAGE_LIMIT}"
        if end_id is not None:
            url += f"&fromId={max(0, end_id - API_PAGE_LIMIT)}"
        batch = safe_get_json(url, silent=True)
        if not isinstance(batch, list) or not batch:
            break
        if end_id is not None:
            batch = [t for t in batch if t["a"] < end_id]
            if not batch:
                break
        all_trades = batch + all_trades
        end_id = batch[0]["a"]
        time.sleep(0.15)
    return all_trades


def fetch_new_trades(base_url, symbol, last_id, max_pages=30):
    out = []
    from_id = last_id + 1
    for _ in range(max_pages):
        batch = safe_get_json(f"{base_url}?symbol={symbol}&fromId={from_id}&limit={API_PAGE_LIMIT}", silent=True)
        if not isinstance(batch, list) or not batch:
            break
        out.extend(batch)
        from_id = batch[-1]["a"] + 1
        if len(batch) < API_PAGE_LIMIT:
            break
        time.sleep(0.15)
    return out


def _append_binance(mem_deque, trades):
    for t in trades:
        mem_deque.append(trade_value(t))


def update_memory(symbol):
    mem = trade_memory[symbol]
    cfg = SYMBOLS[symbol]

    if not mem["initialized"]:
        s_init = fetch_historical_batch(SPOT_URL, symbol, INITIAL_BACKFILL_PAGES)
        f_init = fetch_historical_batch(FUT_URL, symbol, INITIAL_BACKFILL_PAGES)

        if isinstance(s_init, list) and s_init:
            _append_binance(mem["spot"], s_init)
            mem["last_spot_id"] = s_init[-1]["a"]

        if isinstance(f_init, list) and f_init:
            _append_binance(mem["fut"], f_init)
            mem["last_fut_id"] = f_init[-1]["a"]

        mem["initialized"] = True
        print(f"✅ {symbol}: Initialized ({len(mem['spot'])} spot / {len(mem['fut'])} fut)")

    if mem["last_spot_id"] is not None:
        s_new = fetch_new_trades(SPOT_URL, symbol, mem["last_spot_id"])
        _append_binance(mem["spot"], s_new)
        if s_new:
            mem["last_spot_id"] = s_new[-1]["a"]
    else:
        s_retry = fetch_historical_batch(SPOT_URL, symbol, 3)
        if isinstance(s_retry, list) and s_retry:
            _append_binance(mem["spot"], s_retry)
            mem["last_spot_id"] = s_retry[-1]["a"]

    if mem["last_fut_id"] is not None:
        f_new = fetch_new_trades(FUT_URL, symbol, mem["last_fut_id"])
        _append_binance(mem["fut"], f_new)
        if f_new:
            mem["last_fut_id"] = f_new[-1]["a"]
    else:
        f_retry = fetch_historical_batch(FUT_URL, symbol, 3)
        if isinstance(f_retry, list) and f_retry:
            _append_binance(mem["fut"], f_retry)
            mem["last_fut_id"] = f_retry[-1]["a"]

    if cfg["cb_pair"]:
        cb = safe_get_json(CB_URL.format(pair=cfg["cb_pair"]), silent=True)
        if isinstance(cb, list):
            for t in sorted(cb, key=lambda x: int(x["trade_id"])):
                tid = int(t["trade_id"])
                if mem["last_cb_id"] is None or tid > mem["last_cb_id"]:
                    sign = 1 if t["side"] == "buy" else -1
                    mem["cb_spot"].append(float(t["price"]) * float(t["size"]) * sign)
                    mem["last_cb_id"] = tid

    bybit = safe_get_json(BYBIT_URL.format(sym=symbol), silent=True)
    if isinstance(bybit, dict) and bybit.get("retCode") == 0:
        for t in reversed(bybit.get("result", {}).get("list", [])):
            eid = t.get("execId")
            if not eid or eid in mem["seen_bybit_set"]:
                continue
            if len(mem["seen_bybit_ids"]) == mem["seen_bybit_ids"].maxlen:
                mem["seen_bybit_set"].discard(mem["seen_bybit_ids"][0])
            mem["seen_bybit_ids"].append(eid)
            mem["seen_bybit_set"].add(eid)
            sign = 1 if t["side"] == "Buy" else -1
            mem["bybit_fut"].append(float(t["price"]) * float(t["size"]) * sign)

    total_loaded = len(mem["spot"]) + len(mem["fut"]) + len(mem["bybit_fut"]) + len(mem["cb_spot"])
    return total_loaded >= 50


# ==========================================
# 5. MEGA NEWS SHIELD
# ==========================================
def fetch_market_moving_news():
    global cached_mega_news, last_news_fetch
    now = time.time()
    if now - last_news_fetch < 3600 and cached_mega_news:
        return cached_mega_news

    res = safe_get_json("https://nfs.faireconomy.media/ff_calendar_thisweek.json", silent=True)
    if isinstance(res, list):
        filtered = []
        for item in res:
            try:
                if item.get("country") == "USD" and item.get("impact") == "High":
                    title = item.get("title", "")
                    if any(w.lower() in title.lower() for w in MARKET_MOVING_NEWS):
                        filtered.append({
                            "title": title,
                            "timestamp": datetime.fromisoformat(item["date"]).timestamp(),
                        })
            except Exception:
                continue
        cached_mega_news = filtered
        last_news_fetch = now
    return cached_mega_news


def is_mega_news_window():
    global news_pause_notified
    now_ts = time.time()
    buffer_sec = NEWS_BUFFER_MINUTES * 60
    for ev in fetch_market_moving_news():
        diff = ev["timestamp"] - now_ts
        if -buffer_sec <= diff <= buffer_sec:
            if not news_pause_notified:
                mins_left = int(diff / 60)
                status = f"{mins_left} min mein aane wali hai" if mins_left > 0 else "abhi release hui hai"
                send_telegram(
                    f"🚨 <b>MEGA NEWS SHIELD — APEX RADAR PAUSED</b>\n"
                    f"💣 <b>Event:</b> {html.escape(ev['title'])} ({status})\n"
                    f"🛡️ <i>Agle {NEWS_BUFFER_MINUTES} min tak alerts band hain.</i>"
                )
                news_pause_notified = True
            return True
    if news_pause_notified:
        send_telegram("✅ <b>Mega News Over — Apex Institutional Radar Resumed!</b>")
        news_pause_notified = False
    return False


# ==========================================
# 6. INDICATORS & SIGNAL ENGINE
# ==========================================
def calculate_ema(prices, period=200):
    if not prices:
        return 0.0
    if len(prices) < period:
        return sum(prices) / len(prices)
    mult = 2 / (period + 1)
    ema = sum(prices[:period]) / period
    for p in prices[period:]:
        ema = (p - ema) * mult + ema
    return ema


def fetch_klines_with_fallback(symbol, interval_bin, interval_bybit, limit=210):
    res = safe_get_json(
        f"https://data-api.binance.vision/api/v3/klines?symbol={symbol}&interval={interval_bin}&limit={limit}",
        silent=True,
    )
    if isinstance(res, list) and len(res) >= 12:
        return [[float(k[1]), float(k[2]), float(k[3]), float(k[4])] for k in res]

    byb = safe_get_json(
        f"https://api.bybit.com/v5/market/kline?category=linear&symbol={symbol}&interval={interval_bybit}&limit={limit}",
        silent=True,
    )
    if isinstance(byb, dict) and byb.get("retCode") == 0:
        raw = list(reversed(byb.get("result", {}).get("list", [])))
        if len(raw) >= 12:
            return [[float(k[1]), float(k[2]), float(k[3]), float(k[4])] for k in raw]
    return None


def get_slow_structure_data(symbol):
    now = time.time()
    cached = slow_data_cache[symbol]
    if cached["data"] and (now - cached["last_update"] < 30):
        return cached["data"]

    with ThreadPoolExecutor(max_workers=4) as ex:
        f5 = ex.submit(fetch_klines_with_fallback, symbol, "5m", "5", 25)
        f15 = ex.submit(fetch_klines_with_fallback, symbol, "15m", "15", 210)
        f1h = ex.submit(fetch_klines_with_fallback, symbol, "1h", "60", 210)
        f4h = ex.submit(fetch_klines_with_fallback, symbol, "4h", "240", 210)
        c5, c15, c1h, c4h = f5.result(), f15.result(), f1h.result(), f4h.result()

    if not c5 or not c15 or not c1h or not c4h:
        return cached["data"]

    current_price = c5[-1][3]
    recent_5m = c5[-10:-1]
    data = {
        "price": current_price,
        "swing_low_5m": min(x[2] for x in recent_5m),
        "swing_high_5m": max(x[1] for x in recent_5m),
        "last_5m_low": c5[-1][2],
        "last_5m_high": c5[-1][1],
        "range_1h": max(x[1] for x in c1h[-3:]) - min(x[2] for x in c1h[-3:]),
        "ema200_1h": calculate_ema([x[3] for x in c1h], 200),
        "ema200_4h": calculate_ema([x[3] for x in c4h], 200),
    }
    slow_data_cache[symbol] = {"last_update": now, "data": data}
    return data


def analyze_institutional_flow(symbol):
    cfg = SYMBOLS[symbol]
    mem = trade_memory[symbol]
    struct = get_slow_structure_data(symbol)
    if not struct:
        return

    now = time.time()
    if now - last_alert_time[symbol] < DUPLICATE_LOCK_SECONDS:
        return
    if struct["range_1h"] < cfg["min_range_1h"]:
        return

    spot_cvd = sum(x[0] for x in list(mem["spot"])[-1500:])
    fut_cvd = sum(x[0] for x in list(mem["fut"])[-1500:]) + sum(list(mem["bybit_fut"])[-1500:])
    cb_cvd = sum(list(mem["cb_spot"])[-500:]) if cfg["cb_pair"] else 0

    price = struct["price"]
    buf = cfg["sweep_buffer"]

    if struct["last_5m_low"] < (struct["swing_low_5m"] - buf) and price > struct["swing_low_5m"]:
        sweep_history[symbol]["last_low_sweep_time"] = now
    if struct["last_5m_high"] > (struct["swing_high_5m"] + buf) and price < struct["swing_high_5m"]:
        sweep_history[symbol]["last_high_sweep_time"] = now

    recent_low_sweep = (now - sweep_history[symbol]["last_low_sweep_time"]) < 900
    recent_high_sweep = (now - sweep_history[symbol]["last_high_sweep_time"]) < 900

    bull_cvd = (
        spot_cvd >= cfg["spot_whale_usd"]
        or fut_cvd >= cfg["fut_whale_usd"]
        or (cfg["cb_inst_usd"] > 0 and cb_cvd >= cfg["cb_inst_usd"])
    )
    bear_cvd = (
        spot_cvd <= -cfg["spot_whale_usd"]
        or fut_cvd <= -cfg["fut_whale_usd"]
        or (cfg["cb_inst_usd"] > 0 and cb_cvd <= -cfg["cb_inst_usd"])
    )

    ema_bias = (
        "BULLISH 🟢" if (price > struct["ema200_1h"] and price > struct["ema200_4h"])
        else ("BEARISH 🔴" if (price < struct["ema200_1h"] and price < struct["ema200_4h"]) else "MIXED / REVERSAL ⚖️")
    )

    signal_type = None
    direction = None
    reason = ""

    if recent_low_sweep and bull_cvd:
        signal_type = "LIQUIDITY SWEEP + WHALE ABSORPTION"
        direction = "LONG / BUY 🟢"
        reason = f"5m Swing Low (${struct['swing_low_5m']:,.2f}) sweep ke baad strong Institutional Buying CVD!"
    elif recent_high_sweep and bear_cvd:
        signal_type = "LIQUIDITY SWEEP + WHALE DISTRIBUTION"
        direction = "SHORT / SELL 🔴"
        reason = f"5m Swing High (${struct['swing_high_5m']:,.2f}) sweep ke baad heavy Institutional Selling CVD!"
    elif abs(spot_cvd + fut_cvd) >= cfg["mega_whale_usd"]:
        direction = "LONG / BUY 🟢" if (spot_cvd + fut_cvd) > 0 else "SHORT / SELL 🔴"
        signal_type = "MEGA INSTITUTIONAL FLOW ALERT"
        reason = "Extreme multi-exchange whale volume spike detected!"

    if signal_type and direction:
        last_alert_time[symbol] = now
        msg = (
            f"🚨 <b>{cfg['name']} — {signal_type}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"📊 <b>Direction:</b> {direction}\n"
            f"💰 <b>Current Price:</b> <code>${price:,.2f}</code>\n"
            f"📈 <b>1H/4H 200 EMA Bias:</b> {ema_bias}\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🏦 <b>Spot CVD:</b> <code>${spot_cvd:,.0f}</code>\n"
            f"⚡ <b>Futures CVD:</b> <code>${fut_cvd:,.0f}</code>\n"
            f"🇺🇸 <b>Coinbase Inst:</b> <code>${cb_cvd:,.0f}</code>\n"
            f"📏 <b>1H Range:</b> <code>${struct['range_1h']:,.2f}</code>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🧠 <b>Logic:</b> {reason}\n"
            f"🕒 <b>Time:</b> {get_ist_now().strftime('%I:%M:%S %p IST')}"
        )
        send_telegram(msg)


# ==========================================
# 7. TELEGRAM REMOTE LISTENER
# ==========================================
def _skip_pending_updates(base_url):
    try:
        r = requests.get(base_url, params={"offset": -1, "timeout": 0}, timeout=HTTP_TIMEOUT).json()
        result = r.get("result", [])
        return result[-1]["update_id"] + 1 if result else 0
    except Exception:
        return 0


def telegram_remote_listener():
    global manual_pause, connection_lost, last_recorded_error, trade_memory
    base_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
    offset = _skip_pending_updates(base_url)

    while True:
        try:
            res = requests.get(base_url, params={"offset": offset, "timeout": 20}, timeout=25)
            if res.status_code != 200:
                time.sleep(5)
                continue

            for upd in res.json().get("result", []):
                offset = upd["update_id"] + 1
                msg = upd.get("message", {})
                if str(msg.get("chat", {}).get("id", "")) != str(TELEGRAM_CHAT_ID):
                    continue
                text = (msg.get("text") or "").strip()
                if not text:
                    continue
                handle_command(text.lower())
        except Exception as e:
            print(f"Listener error: {e}")
            report_error_with_solution(
                "listener", "Telegram Listener Error",
                str(e)[:120],
                "1. Bot 5 second mein dobara try karega."
            )
            time.sleep(5)


def handle_command(cmd):
    global manual_pause, connection_lost, last_recorded_error, trade_memory

    if cmd in ("/start", "/status"):
        uptime_mins = int((time.time() - bot_start_time) / 60)
        btc = trade_memory["BTCUSDT"]
        gold = trade_memory["PAXGUSDT"]
        btc_total = len(btc["spot"]) + len(btc["fut"]) + len(btc["cb_spot"]) + len(btc["bybit_fut"])
        gold_total = len(gold["spot"]) + len(gold["fut"]) +
