# -*- coding: utf-8 -*-
"""
بوت الذكاء الاصطناعي المستقل - الإصدار V6 (القناص الذكي المتكامل - Sniper Pro Max)
- كاشف التصريف المفاجئ للحيتان في الصفقات المفتوحة (تنبيه خروج مبكر قبل ضرب SL).
- حظر تلقائي لمدة 24 ساعة لأي عملة ضربت وقف الخسارة (Smart Loss Blacklist).
- فلتر حالة السوق العام: يشدد الشروط تلقائياً عند الخوف الشديد (< 20) أو هبوط البيتكوين.
- منع الشراء في التشبع الشرائي (RSI > 74) + ملاحقة الأرباح وتأمين الدخول بعد TP1.
"""

import os
import re
import threading
import time
import html
import json
import logging
from datetime import datetime, timezone
import xml.etree.ElementTree as ET

import requests
from requests.adapters import HTTPAdapter
from concurrent.futures import ThreadPoolExecutor

# ============================================================
#                         الإعدادات
# ============================================================
TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "").strip()
CHAT_ID = os.environ.get("CHAT_ID", "").strip()
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()

STATE_FILE = os.environ.get("STATE_FILE") or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "state.json")

# ---- الذكاء الاصطناعي ----
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "").strip() or "gemini-3.1-flash-lite-preview"
GEMINI_FALLBACK_MODELS = [
    "gemini-3-flash-preview",
    "gemini-3.5-flash",
    "gemini-3.1-pro-preview",
]
IGNORED_MODELS = {"gemini-2.5-flash", "gemini-2.0-flash", "gemini-1.5-flash", "gemini-1.5-pro"}

BASE_MIN_AI_SCORE = 8            # القناعة الأساسية في السوق الطبيعي
FEAR_MIN_AI_SCORE = 9            # القناعة المطلوبة عند الخوف الشديد أو هبوط BTC
MAX_SIGNALS_PER_CYCLE = 2        # بحد أقصى أقوى فرصتين فقط في الدورة
MAX_24H_PUMP_PCT = 12.0          # حظر أي عملة صعدت أكثر من +12% في 24 ساعة
BASE_MIN_TAKER_BUY_PCT = 60.0    # شراء الحيتان الفوري في السوق الطبيعي
FEAR_MIN_TAKER_BUY_PCT = 70.0    # شراء الحيتان الفوري في السوق الخائف/الهابط
MAX_ENTRY_RSI = 74.0             # منع الدخول عند التشبع الشرائي
MIN_RR_RATIO = 1.6               # الحد الأدنى لنسبة الهدف الثاني إلى وقف الخسارة
BATCH_SIZE = 10
MAX_BATCHES_PER_SCAN = 2
GEMINI_MIN_INTERVAL = 6.0
GEMINI_TIMEOUT = 25
GEMINI_RATE_LIMIT_WAIT = 8

# ---- الميزانية الزمنية ----
TOTAL_TIME_BUDGET = 240
SCAN_PHASE_BUDGET = 110
MIN_TIME_FOR_AI_CALL = 25
HARD_KILL_SECONDS = 280

# ---- المنصات والبيانات ----
BINANCE_BASES = ["https://data-api.binance.vision", "https://api.binance.com"]
GATE_BASES = ["https://api.gateio.ws/api/v4"]
MIN_QUOTE_VOLUME = 1_500_000     # الحد الأدنى للسيولة 1.5 مليون دولار
FETCH_WORKERS = 8
REQUEST_DELAY = 0.08
REQUEST_TIMEOUT = 12
COOLDOWN_SECONDS = 6 * 60 * 60   # تهدئة 6 ساعات للصفقات العادية
LOSS_BLACKLIST_SECONDS = 24 * 60 * 60  # حظر 24 ساعة للعملة التي ضربت SL
MAX_DECISIONS_HISTORY = 30
MAX_TRACKED_TRADES = 25
TRADE_MONITOR_TTL = 48 * 3600

EXCLUDED_BASES = {
    "XAUT", "PAXG", "GOOGLB", "SOXLB", "AAPLB", "TSLA", "NVDA", "AMZN", "MSFT",
    "EUR", "FDUSD", "USDC", "TUSD", "USDP", "DAI", "BUSD", "USDD", "USDE",
    "USD1", "PYUSD", "XUSD", "UST", "EURI", "AEUR", "GBP", "TRY", "BRL",
    "EURC", "EURT", "USDJ", "GUSD", "LUSD", "FRAX", "USDX", "USDG", "RLUSD",
}
LEVERAGED_RE = re.compile(r"(?:2|3|5)[LS]$")
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("sniper-pro-max")

session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0 (sniper-pro-max)"})
session.mount("https://", HTTPAdapter(pool_connections=6, pool_maxsize=FETCH_WORKERS * 2))

last_signal_time = {}
loss_blacklist = {}
pending_scan = []
ai_notes = "لا توجد ملاحظات سابقة بعد. هذه أول دورة تفكير وتعلم."
past_decisions = []
active_trades = []

_last_request_at = 0.0
_throttle_lock = threading.Lock()
_last_gemini_at = 0.0
_dead_models = set()
_limited_models = set()
_discovered_models = None
_gemini_blocked = False
_fng_cache = {"t": 0.0, "data": None}
_rss_cache = {"t": 0.0, "items": []}
_supply_cache = {"t": 0.0, "map": {}}

RUN_START = time.time()


def time_left():
    return TOTAL_TIME_BUDGET - (time.time() - RUN_START)


# ------------------------------------------------------------
#  إدارة الذاكرة والحظر الذكي (state.json)
# ------------------------------------------------------------
def load_state():
    global ai_notes
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            data = json.load(f)
    except (FileNotFoundError, OSError, ValueError):
        log.info("بداية ذاكرة جديدة لعقل القناص V6.")
        return

    now = time.time()
    for sym, t in (data.get("last_signal_time") or {}).items():
        try:
            if now - float(t) < COOLDOWN_SECONDS:
                last_signal_time[sym] = float(t)
        except (TypeError, ValueError):
            continue

    for sym, t in (data.get("loss_blacklist") or {}).items():
        try:
            if now - float(t) < LOSS_BLACKLIST_SECONDS:
                loss_blacklist[sym] = float(t)
        except (TypeError, ValueError):
            continue

    pending_scan[:] = [b for b in (data.get("pending_scan") or []) if isinstance(b, str)][:3000]
    if isinstance(data.get("ai_notes"), str) and data["ai_notes"].strip():
        ai_notes = data["ai_notes"].strip()
    if isinstance(data.get("past_decisions"), list):
        past_decisions[:] = data["past_decisions"][-MAX_DECISIONS_HISTORY:]
    if isinstance(data.get("active_trades"), list):
        active_trades[:] = [
            tr for tr in data["active_trades"]
            if isinstance(tr, dict) and (now - float(tr.get("timestamp", 0))) < TRADE_MONITOR_TTL
        ][-MAX_TRACKED_TRADES:]

    log.info("الذاكرة جاهزة: صفقات مفتوحة=%s | عملات محظورة 24س=%s",
             len(active_trades), len(loss_blacklist))


def save_state():
    try:
        now = time.time()
        clean_cd = {k: int(v) for k, v in last_signal_time.items() if now - v < COOLDOWN_SECONDS}
        clean_bl = {k: int(v) for k, v in loss_blacklist.items() if now - v < LOSS_BLACKLIST_SECONDS}
        data = {
            "last_signal_time": clean_cd,
            "loss_blacklist": clean_bl,
            "pending_scan": list(pending_scan)[:3000],
            "ai_notes": ai_notes[:4000],
            "past_decisions": past_decisions[-MAX_DECISIONS_HISTORY:],
            "active_trades": active_trades[-MAX_TRACKED_TRADES:],
        }
        new_text = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(new_text)
        os.replace(tmp, STATE_FILE)
    except Exception as e:
        log.error("تعذر حفظ state.json: %s", e)


# ------------------------------------------------------------
#  الشبكة وجلب بيانات السوق ورادار بداية الانطلاق
# ------------------------------------------------------------
def _throttle():
    global _last_request_at
    with _throttle_lock:
        wait = REQUEST_DELAY - (time.time() - _last_request_at)
        if wait > 0:
            time.sleep(wait)
        _last_request_at = time.time()


def api_get(bases, path, params=None, retries=2):
    for attempt in range(1, retries + 1):
        for base in bases:
            if time_left() <= 0:
                return None
            try:
                _throttle()
                r = session.get(base + path, params=params, timeout=REQUEST_TIMEOUT)
                if r.status_code == 200:
                    return r.json()
                if r.status_code in (429, 418):
                    time.sleep(min(15, max(0, time_left())))
                    break
                if r.status_code in (400, 404):
                    return None
            except Exception:
                pass
        time.sleep(min(1.5 * attempt, max(0, time_left())))
    return None


def is_excluded(base, last, high, low):
    if not base or base in EXCLUDED_BASES or LEVERAGED_RE.search(base):
        return True
    try:
        return 0.96 <= last <= 1.04 and high <= 1.06 and low >= 0.94 and (high - low) / last < 0.008
    except ZeroDivisionError:
        return False


def compute_sniper_candidate_score(venues, total_vol, btc_pct_24h):
    v = venues[0]
    last, high, low = v["last"], v["high_24h"], v["low_24h"]
    pct_24h = v["pct_24h"]
    rng = (high - low) / low * 100 if low > 0 else 0
    pos_in_range = (last - low) / (high - low) if high > low else 0.5

    rel_strength = pct_24h - btc_pct_24h
    rs_score = max(0.0, min(rel_strength / 2.5, 4.5))
    vol_score = min(total_vol / 10_000_000, 4.5)
    early_rocket_bonus = 4.0 if (2.5 <= pct_24h <= MAX_24H_PUMP_PCT and pos_in_range >= 0.65) else 0.0
    bounce_bonus = 2.0 if (-5.0 <= pct_24h < 2.5 and 0.15 <= pos_in_range <= 0.55 and rng >= 3.0) else 0.0

    return round(rs_score + vol_score + early_rocket_bonus + bounce_bonus, 3)


def get_all_markets():
    b_raw = api_get(BINANCE_BASES, "/api/v3/ticker/24hr") or []
    g_raw = api_get(GATE_BASES, "/spot/tickers") or []
    merged = {}
    live_prices = {}
    btc_benchmark = {"price": 0.0, "pct_24h": 0.0, "high_24h": 0.0, "low_24h": 0.0}

    for t in b_raw if isinstance(b_raw, list) else []:
        try:
            sym = t["symbol"]
            if not sym.endswith("USDT"):
                continue
            base = sym[:-4]
            last = float(t["lastPrice"])
            high, low = float(t["highPrice"]), float(t["lowPrice"])
            vol = float(t["quoteVolume"])
            pct_24h = float(t["priceChangePercent"])
            live_prices[base] = last

            if base == "BTC":
                btc_benchmark = {"price": last, "pct_24h": pct_24h, "high_24h": high, "low_24h": low}

            if is_excluded(base, last, high, low) or vol < MIN_QUOTE_VOLUME or pct_24h > MAX_24H_PUMP_PCT:
                continue

            merged.setdefault(base, []).append({
                "name": "Binance", "pair": sym, "base": base,
                "last": last, "pct_24h": pct_24h,
                "vol_24h": vol, "high_24h": high, "low_24h": low,
            })
        except Exception:
            continue

    for t in g_raw if isinstance(g_raw, list) else []:
        try:
            pair = t["currency_pair"]
            if not pair.endswith("_USDT"):
                continue
            base = pair[:-5]
            last = float(t["last"])
            high = float(t.get("high_24h") or last)
            low = float(t.get("low_24h") or last)
            vol = float(t.get("quote_volume") or 0)
            pct_24h = float(t.get("change_percentage") or 0)
            live_prices.setdefault(base, last)

            if base == "BTC" and btc_benchmark["price"] == 0:
                btc_benchmark = {"price": last, "pct_24h": pct_24h, "high_24h": high, "low_24h": low}

            if is_excluded(base, last, high, low) or vol < MIN_QUOTE_VOLUME or pct_24h > MAX_24H_PUMP_PCT:
                continue

            existing = merged.get(base)
            if existing and existing[0]["last"] > 0:
                diff_ratio = abs(last - existing[0]["last"]) / existing[0]["last"]
                if diff_ratio > 0.05:
                    continue

            merged.setdefault(base, []).append({
                "name": "Gate.io", "pair": pair, "base": base,
                "last": last, "pct_24h": pct_24h,
                "vol_24h": vol, "high_24h": high, "low_24h": low,
            })
        except Exception:
            continue

    universe = []
    btc_pct = btc_benchmark["pct_24h"]
    for base, venues in merged.items():
        if any(v["pct_24h"] > MAX_24H_PUMP_PCT for v in venues):
            continue
        venues.sort(key=lambda v: v["vol_24h"], reverse=True)
        total_vol = sum(v["vol_24h"] for v in venues)
        universe.append({
            "base": base,
            "venues": venues,
            "total_vol": total_vol,
            "rel_strength_vs_btc": round(venues[0]["pct_24h"] - btc_pct, 2),
            "activity_score": compute_sniper_candidate_score(venues, total_vol, btc_pct),
        })
    universe.sort(key=lambda x: x["activity_score"], reverse=True)
    return universe, live_prices, btc_benchmark


# ------------------------------------------------------------
#  كاشف المحافظ الكبيرة (Whale Trades + Orderbook) والتوتال سبلاي
# ------------------------------------------------------------
def fetch_supply_and_mcap_map():
    if _supply_cache["map"] and time.time() - _supply_cache["t"] < 3600:
        return _supply_cache["map"]
    supply_map = {}
    for page in (1, 2):
        try:
            r = session.get(
                "https://api.coingecko.com/api/v3/coins/markets",
                params={"vs_currency": "usd", "order": "volume_desc", "per_page": 250, "page": page},
                timeout=10,
            )
            if r.status_code == 200:
                for c in r.json():
                    sym = str(c.get("symbol", "")).upper().strip()
                    if not sym or sym in supply_map:
                        continue
                    circ = float(c.get("circulating_supply") or 0)
                    tot = float(c.get("total_supply") or 0)
                    max_s = float(c.get("max_supply") or tot or 0)
                    mcap = float(c.get("market_cap") or 0)
                    circ_ratio = round((circ / max_s) * 100, 1) if max_s > 0 and circ > 0 else None
                    supply_map[sym] = {
                        "market_cap_usd": round(mcap, 0) if mcap > 0 else None,
                        "circulating_supply": round(circ, 0) if circ > 0 else None,
                        "total_supply": round(tot, 0) if tot > 0 else None,
                        "circulating_pct": circ_ratio,
                    }
        except Exception:
            break
    if supply_map:
        _supply_cache.update(t=time.time(), map=supply_map)
    return _supply_cache["map"]


def fetch_whale_and_orderbook(venue):
    buy_usd = sell_usd = 0.0
    whale_buys = whale_sells = 0
    max_single_buy_usd = 0.0
    bid_depth_usd = ask_depth_usd = 0.0
    biggest_bid_wall_usd = 0.0

    try:
        if venue["name"] == "Binance":
            trades = api_get(BINANCE_BASES, "/api/v3/trades", {"symbol": venue["pair"], "limit": 100}, retries=1)
            if isinstance(trades, list):
                amounts = []
                for tr in trades:
                    usd = float(tr["price"]) * float(tr["qty"])
                    amounts.append(usd)
                    if not tr.get("isBuyerMaker"):
                        buy_usd += usd
                        if usd > max_single_buy_usd:
                            max_single_buy_usd = usd
                    else:
                        sell_usd += usd
                avg_tr = (sum(amounts) / len(amounts)) if amounts else 0
                whale_thresh = max(avg_tr * 3.5, 2500.0)
                for tr in trades:
                    usd = float(tr["price"]) * float(tr["qty"])
                    if usd >= whale_thresh:
                        if not tr.get("isBuyerMaker"):
                            whale_buys += 1
                        else:
                            whale_sells += 1

            depth = api_get(BINANCE_BASES, "/api/v3/depth", {"symbol": venue["pair"], "limit": 20}, retries=1)
            if isinstance(depth, dict):
                for p, q in depth.get("bids") or []:
                    val = float(p) * float(q)
                    bid_depth_usd += val
                    if val > biggest_bid_wall_usd:
                        biggest_bid_wall_usd = val
                for p, q in depth.get("asks") or []:
                    ask_depth_usd += float(p) * float(q)
        else:
            trades = api_get(GATE_BASES, "/spot/trades", {"currency_pair": venue["pair"], "limit": 100}, retries=1)
            if isinstance(trades, list):
                amounts = []
                for tr in trades:
                    usd = float(tr["price"]) * float(tr["amount"])
                    amounts.append(usd)
                    if tr.get("side") == "buy":
                        buy_usd += usd
                        if usd > max_single_buy_usd:
                            max_single_buy_usd = usd
                    else:
                        sell_usd += usd
                avg_tr = (sum(amounts) / len(amounts)) if amounts else 0
                whale_thresh = max(avg_tr * 3.5, 2000.0)
                for tr in trades:
                    usd = float(tr["price"]) * float(tr["amount"])
                    if usd >= whale_thresh:
                        if tr.get("side") == "buy":
                            whale_buys += 1
                        else:
                            whale_sells += 1

            depth = api_get(GATE_BASES, "/spot/order_book", {"currency_pair": venue["pair"], "limit": 20}, retries=1)
            if isinstance(depth, dict):
                for p, q in depth.get("bids") or []:
                    val = float(p) * float(q)
                    bid_depth_usd += val
                    if val > biggest_bid_wall_usd:
                        biggest_bid_wall_usd = val
                for p, q in depth.get("asks") or []:
                    ask_depth_usd += float(p) * float(q)
    except Exception:
        pass

    tot_trade_usd = buy_usd + sell_usd
    taker_buy_pct = round((buy_usd / tot_trade_usd) * 100, 1) if tot_trade_usd > 0 else 50.0
    tot_book_usd = bid_depth_usd + ask_depth_usd
    orderbook_bid_pct = round((bid_depth_usd / tot_book_usd) * 100, 1) if tot_book_usd > 0 else 50.0

    return {
        "taker_buy_ratio_pct": taker_buy_pct,
        "whale_buy_orders": whale_buys,
        "whale_sell_orders": whale_sells,
        "largest_single_buy_usd": round(max_single_buy_usd, 0),
        "orderbook_buy_wall_pct": orderbook_bid_pct,
        "biggest_buy_wall_usd": round(biggest_bid_wall_usd, 0),
    }


# ------------------------------------------------------------
#  المؤشرات الفنية + حساب التقلب الحقيقي (ATR)
# ------------------------------------------------------------
def fetch_raw_candles(venue, interval, limit=48):
    now = time.time()
    step_map = {"15m": 900, "1h": 3600, "4h": 14400}
    step = step_map.get(interval, 3600)
    try:
        if venue["name"] == "Binance":
            raw = api_get(BINANCE_BASES, "/api/v3/klines",
                          {"symbol": venue["pair"], "interval": interval, "limit": limit})
            if not isinstance(raw, list):
                return None
            rows = [
                {"o": float(k[1]), "h": float(k[2]), "l": float(k[3]), "c": float(k[4]), "v": round(float(k[5]), 2)}
                for k in raw if k[6] <= now * 1000
            ]
        else:
            raw = api_get(GATE_BASES, "/spot/candlesticks",
                          {"currency_pair": venue["pair"], "interval": interval, "limit": limit})
            if not isinstance(raw, list):
                return None
            rows = [
                {"t": int(k[0]), "o": float(k[5]), "h": float(k[3]), "l": float(k[4]), "c": float(k[2]), "v": round(float(k[1]), 2)}
                for k in raw if int(k[0]) + step <= now
            ]
            rows.sort(key=lambda r: r["t"])
            for r in rows:
                r.pop("t", None)
        return rows[-30:] if len(rows) >= 16 else None
    except Exception:
        return None


def calc_rsi(closes, period=14):
    if len(closes) <= period:
        return None
    gains, losses = [], []
    for i in range(1, len(closes)):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100 - (100 / (1 + rs)), 1)


def calc_atr_pct(candles, period=14):
    if len(candles) <= period:
        return 2.5
    trs = []
    for i in range(1, len(candles)):
        h, l, prev_c = candles[i]["h"], candles[i]["l"], candles[i - 1]["c"]
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c))
        trs.append(tr)
    atr = sum(trs[-period:]) / period
    last_c = candles[-1]["c"]
    return round((atr / last_c) * 100, 2) if last_c > 0 else 2.5


def summarize_technical_series(candles):
    closes = [c["c"] for c in candles]
    vols = [c["v"] for c in candles]
    highs = [c["h"] for c in candles]
    lows = [c["l"] for c in candles]

    avg_vol = sum(vols[:-1]) / max(1, len(vols) - 1)
    support = min(lows[-12:])
    resistance = max(highs[-12:])
    last_close = closes[-1]
    atr_pct = calc_atr_pct(candles, 14)

    buy_ratios = []
    for c in candles[-6:]:
        span = c["h"] - c["l"]
        if span > 0:
            buy_ratios.append((c["c"] - c["l"]) / span)
    buyer_pressure_pct = round((sum(buy_ratios) / len(buy_ratios)) * 100, 1) if buy_ratios else 50.0

    dist_to_support_pct = round((last_close - support) / support * 100, 2) if support > 0 else 0
    dist_to_resist_pct = round((resistance - last_close) / last_close * 100, 2) if last_close > 0 else 0

    return {
        "rsi_14": calc_rsi(closes, 14),
        "atr_volatility_pct": atr_pct,
        "recommended_min_sl_pct": round(max(atr_pct * 1.8, 3.0), 2),
        "support_level": support,
        "resistance_level": resistance,
        "dist_above_support_pct": dist_to_support_pct,
        "dist_below_resistance_pct": dist_to_resist_pct,
        "buyer_pressure_pct": buyer_pressure_pct,
        "last_vol_vs_avg": round(vols[-1] / avg_vol, 2) if avg_vol > 0 else 0,
        "change_6_candles_pct": round((closes[-1] / closes[-7] - 1) * 100, 2) if len(closes) >= 7 and closes[-7] > 0 else 0,
        "last_8_closes": closes[-8:],
    }


def get_fng():
    if time.time() - _fng_cache["t"] < 1800:
        return _fng_cache["data"]
    try:
        r = session.get("https://api.alternative.me/fng/", params={"limit": 1}, timeout=8)
        if r.status_code == 200:
            d = r.json()["data"][0]
            res = {"value": int(d["value"]), "classification": d["value_classification"]}
            _fng_cache.update(t=time.time(), data=res)
            return res
    except Exception:
        pass
    return _fng_cache["data"]


def fetch_general_news():
    if _rss_cache["t"] and time.time() - _rss_cache["t"] < 900:
        return _rss_cache["items"]
    titles = []
    for url in ["https://www.coindesk.com/arc/outboundfeeds/rss/", "https://cointelegraph.com/rss"]:
        try:
            r = session.get(url, timeout=8)
            if r.status_code == 200:
                root = ET.fromstring(r.content)
                for it in list(root.iter("item"))[:5]:
                    t = (it.findtext("title") or "").strip()
                    if t:
                        titles.append(t[:160])
        except Exception:
            pass
    _rss_cache.update(t=time.time(), items=titles[:8])
    return _rss_cache["items"]


# ------------------------------------------------------------
#  مراقبة الصفقات + كاشف التصريف المفاجئ للحيتان + ملاحقة الربح
# ------------------------------------------------------------
def monitor_active_trades(live_prices, universe_map):
    if not active_trades:
        return
    now = time.time()
    still_open = []
    alerts = []

    for tr in active_trades:
        sym = tr.get("symbol")
        cur = live_prices.get(sym)
        if not sym or not cur or (now - float(tr.get("timestamp", 0))) >= TRADE_MONITOR_TTL:
            continue

        entry = float(tr.get("entry_price", 0))
        t1 = float(tr.get("target_1", 0))
        t2 = float(tr.get("target_2", 0))
        sl = float(tr.get("stop_loss", 0))
        pnl_pct = round((cur / entry - 1) * 100, 2) if entry > 0 else 0
        closed = False

        if t2 > 0 and cur >= t2:
            alerts.append(
                f"🏆 <b>{html.escape(sym)}/USDT — تحقق الهدف الثاني (TP2)</b>\n"
                f"• الدخول: {fmt_price(entry)} ← الحالي: {fmt_price(cur)} (<b>{pnl_pct:+.2f}%</b>)"
            )
            tr["status"] = "HIT_TP2"
            closed = True
        elif t1 > 0 and cur >= t1 and not tr.get("tp1_notified"):
            alerts.append(
                f"🎯 <b>{html.escape(sym)}/USDT — تحقق الهدف الأول (TP1)</b>\n"
                f"• الدخول: {fmt_price(entry)} ← الحالي: {fmt_price(cur)} (<b>{pnl_pct:+.2f}%</b>)\n"
                f"• 🛡️ <i>تم تأمين وقف الخسارة تلقائياً عند نقطة الدخول ({fmt_price(entry)}).</i>"
            )
            tr["tp1_notified"] = True
            tr["stop_loss"] = entry
            tr["status"] = "HIT_TP1_SECURED"
        elif tr.get("tp1_notified") and t2 > t1 and cur >= (t1 + (t2 - t1) * 0.5) and sl < t1:
            tr["stop_loss"] = t1
            alerts.append(
                f"📈 <b>{html.escape(sym)}/USDT — رفع وقف الخسارة لحجز الأرباح</b>\n"
                f"• السعر الحالي: {fmt_price(cur)} (<b>{pnl_pct:+.2f}%</b>) — تم رفع الوقف إلى <b>{fmt_price(t1)}</b>."
            )
        elif sl > 0 and cur <= sl:
            if tr.get("tp1_notified"):
                alerts.append(
                    f"🛡️ <b>{html.escape(sym)}/USDT — إغلاق آمن بعد جني ربح TP1</b>\n"
                    f"• الدخول: {fmt_price(entry)} ← الحالي: {fmt_price(cur)} (<b>{pnl_pct:+.2f}%</b>)"
                )
                tr["status"] = "CLOSED_PROFIT_PROTECTED"
            else:
                alerts.append(
                    f"🛑 <b>{html.escape(sym)}/USDT — ضرب وقف الخسارة (SL)</b>\n"
                    f"• الدخول: {fmt_price(entry)} ← الحالي: {fmt_price(cur)} (<b>{pnl_pct:+.2f}%</b>)\n"
                    f"• 🚫 <i>تم حظر العملة تلقائياً لمدة 24 ساعة.</i>"
                )
                tr["status"] = "HIT_SL"
                loss_blacklist[sym] = int(now)
            closed = True
        elif not tr.get("whale_dump_warned") and sym in universe_map:
            v = universe_map[sym]["venues"][0]
            w_now = fetch_whale_and_orderbook(v)
            if w_now["taker_buy_ratio_pct"] < 35.0 and w_now["whale_sell_orders"] >= 2:
                alerts.append(
                    f"🚨🐋 <b>تحذير تصريف حيتان مفاجئ — {html.escape(sym)}/USDT</b>\n"
                    f"• هبط الشراء الفوري إلى <b>{w_now['taker_buy_ratio_pct']}%</b> مع {w_now['whale_sell_orders']} أوامر بيع حيتان!\n"
                    f"• السعر الحالي: {fmt_price(cur)} (<b>{pnl_pct:+.2f}%</b>) — <i>يُنصح بالخروج المبكر لحماية رأس المال.</i>"
                )
                tr["whale_dump_warned"] = True

        for d in past_decisions:
            if d.get("symbol") == sym and d.get("timestamp") == tr.get("timestamp"):
                d["trade_status"] = tr.get("status", "OPEN")
                d["outcome_pct"] = pnl_pct

        if not closed:
            still_open.append(tr)

    active_trades[:] = still_open

    if alerts:
        header = f"📡 <b>تحديث الرادار الحي للصفقات المفتوحة ({len(alerts)})</b>\n━━━━━━━━━━━━━━━\n"
        send_telegram(header + "\n\n".join(alerts))


def evaluate_past_decisions(live_prices):
    if not past_decisions:
        return []
    report = []
    now = time.time()
    for d in past_decisions[-10:]:
        sym = d.get("symbol")
        entry = d.get("price_at_decision")
        cur = live_prices.get(sym)
        if not sym or not entry or not cur:
            continue
        change_pct = round((cur / entry - 1) * 100, 2)
        hours_elapsed = round((now - d.get("timestamp", now)) / 3600, 1)
        d["latest_price"] = cur
        d["outcome_pct"] = change_pct
        report.append({
            "symbol": sym,
            "hours_ago": hours_elapsed,
            "trade_status": d.get("trade_status", "OPEN"),
            "price_then": entry,
            "price_now": cur,
            "actual_move_pct": change_pct,
            "your_past_reasoning": d.get("reasoning", "")[:220],
        })
    return report


# ------------------------------------------------------------
#  اكتشاف النماذج المتاحة وعقل الذكاء الاصطناعي الحر (Gemini)
# ------------------------------------------------------------
def discover_available_models():
    global _discovered_models
    if _discovered_models is not None:
        return _discovered_models

    preferred = []
    for m in [GEMINI_MODEL] + GEMINI_FALLBACK_MODELS:
        if m and m not in preferred and m not in IGNORED_MODELS:
            preferred.append(m)

    try:
        r = requests.get(
            "https://generativelanguage.googleapis.com/v1beta/models",
            headers={"x-goog-api-key": GEMINI_API_KEY},
            timeout=15,
        )
        if r.status_code == 200:
            available = []
            for m in r.json().get("models") or []:
                methods = m.get("supportedGenerationMethods") or []
                name = (m.get("name") or "").replace("models/", "")
                if (
                    "generateContent" in methods
                    and "gemini" in name
                    and name not in IGNORED_MODELS
                    and "embedding" not in name
                    and "image" not in name
                    and "tts" not in name
                ):
                    available.append(name)
            if available:
                ordered = [m for m in preferred if m in available]
                flash_others = [m for m in available if m not in ordered and "flash" in m]
                rest = [m for m in available if m not in ordered and m not in flash_others]
                _discovered_models = (ordered + flash_others + rest)[:4]
                return _discovered_models
    except Exception:
        pass

    _discovered_models = preferred
    return _discovered_models


GEMINI_SYSTEM = (
    "أنت قناص تداول مؤسسي (Sniper Trader) في أسواق العملات الرقمية (Spot). "
    "مهمتك الصارمة هي الجودة الفائقة وليس الكثرة: إذا كان السوق خائفاً أو لا توجد فرص استثنائية، ارفض كل العملات (approve = false).\n"
    "قواعدك الإلزامية:\n"
    "1) لا تمنح is_rocket_move = true إلا لعملة تجمع بين: شراء فوري >= 70% + انفجار فوليوم >= 3.0x على 15m أو 1h + صعود مبكر بين +3% و +12%.\n"
    "2) التزم بقيمة recommended_min_sl_pct المبنية على ATR لوضع وقف خسارة منطقي لا يضربه التذبذب العابر.\n"
    "3) يجب أن يكون الهدف الثاني أكبر من وقف الخسارة بمقدار 1.6 ضعف على الأقل.\n"
    "4) راجع أخطاءك السابقة في actual_outcomes_of_your_past_decisions وتجنب تكرار الصفقات التي ضربت SL.\n"
    "أرجع JSON صالحاً فقط."
)

GEMINI_SCHEMA = {
    "type": "OBJECT",
    "properties": {
        "updated_ai_notes": {"type": "STRING"},
        "opportunities": {
            "type": "ARRAY",
            "items": {
                "type": "OBJECT",
                "properties": {
                    "symbol": {"type": "STRING"},
                    "approve": {"type": "BOOLEAN"},
                    "confidence_score": {"type": "INTEGER"},
                    "risk_level": {"type": "STRING"},
                    "is_rocket_move": {"type": "BOOLEAN"},
                    "whale_and_supply_verdict_ar": {"type": "STRING"},
                    "own_strategy_name": {"type": "STRING"},
                    "reasoning_ar": {"type": "STRING"},
                    "risk_ar": {"type": "STRING"},
                    "entry_zone": {"type": "STRING"},
                    "target_1": {"type": "NUMBER"},
                    "target_2": {"type": "NUMBER"},
                    "stop_loss": {"type": "NUMBER"},
                },
                "required": [
                    "symbol", "approve", "confidence_score", "risk_level", "is_rocket_move",
                    "whale_and_supply_verdict_ar", "own_strategy_name", "reasoning_ar",
                    "risk_ar", "entry_zone", "target_1", "target_2", "stop_loss"
                ],
            },
        },
    },
    "required": ["updated_ai_notes", "opportunities"],
}


def ask_gemini_autonomous(batch_data, past_report, fng, news, btc_benchmark, req_min_score):
    global _last_gemini_at, _gemini_blocked
    if not GEMINI_API_KEY or _gemini_blocked:
        return None

    payload_data = {
        "current_time_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
        "btc_market_benchmark": btc_benchmark,
        "your_previous_self_notes": ai_notes,
        "actual_outcomes_of_your_past_decisions": past_report if past_report else "لا توجد قرارات سابقة بعد",
        "market_sentiment_fng": fng,
        "latest_crypto_headlines": news,
        "sniper_verified_candidates": batch_data,
    }

    prompt = (
        "أمامك مرجع البيتكوين وعملات اجتازت فلاتر الحيتان والتشبع السعري:\n\n"
        + json.dumps(payload_data, ensure_ascii=False)
        + "\n\nالمطلوب منك بصرامة القناص:\n"
        f"1. لا تعتمد إلا العملات الاستثنائية التي تستحق فعلاً الدخول الآن (confidence_score >= {req_min_score}). إذا لم تجد فرصة قوية، اجعل approve = false للجميع.\n"
        "2. احترم recommended_min_sl_pct الموجود في بيانات كل عملة حتى لا يضرب السعر وقف الخسارة بتذبذب عادي.\n"
        "3. اكتب في (whale_and_supply_verdict_ar) خلاصة دقيقة عن شراء المحافظ وحالة التوتال سبلاي.\n"
        "4. اكتب في (updated_ai_notes) خلاصة الدروس المستفادة من الصفقات السابقة (بالعربية، بحد أقصى 600 حرف)."
    )

    headers = {"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"}
    cfg = {
        "maxOutputTokens": 8192,
        "responseMimeType": "application/json",
        "responseSchema": GEMINI_SCHEMA,
    }
    all_models = discover_available_models()
    models = [m for m in all_models if m not in _dead_models and m not in _limited_models]

    for idx, model in enumerate(models):
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        max_attempts = 2 if idx == 0 else 1
        for attempt in range(1, max_attempts + 1):
            if time_left() < MIN_TIME_FOR_AI_CALL:
                _gemini_blocked = True
                return None
            wait = GEMINI_MIN_INTERVAL - (time.time() - _last_gemini_at)
            if wait > 0:
                time.sleep(min(wait, max(0, time_left() - MIN_TIME_FOR_AI_CALL)))
            _last_gemini_at = time.time()
            try:
                body = {
                    "systemInstruction": {"parts": [{"text": GEMINI_SYSTEM}]},
                    "contents": [{"role": "user", "parts": [{"text": prompt}]}],
                    "generationConfig": cfg,
                }
                r = requests.post(url, headers=headers, json=body, timeout=GEMINI_TIMEOUT)
                if r.status_code == 200:
                    cands = r.json().get("candidates") or []
                    parts = (cands[0].get("content") or {}).get("parts") or []
                    text = "".join(p.get("text", "") for p in parts if not p.get("thought")).strip()
                    text = re.sub(r"^```(?:json)?|```$", "", text, flags=re.M).strip()
                    return json.loads(text)
                if r.status_code == 404:
                    _dead_models.add(model)
                    break
                if r.status_code == 429:
                    if attempt < max_attempts:
                        time.sleep(min(GEMINI_RATE_LIMIT_WAIT, max(0, time_left() - MIN_TIME_FOR_AI_CALL)))
                        continue
                    _limited_models.add(model)
                    break
                break
            except Exception:
                break

    if not [m for m in all_models if m not in _dead_models and m not in _limited_models]:
        _gemini_blocked = True
    return None


# ------------------------------------------------------------
#  تنسيق وإرسال الرسالة المجمّعة الواحدة على تليجرام
# ------------------------------------------------------------
def fmt_price(p):
    try:
        p = float(p)
        if p >= 1000:
            return f"{p:,.2f}"
        if p >= 1:
            return f"{p:.4f}"
        if p >= 0.01:
            return f"{p:.5f}"
        return f"{p:.8f}"
    except Exception:
        return str(p)


def fmt_money(v):
    if not v:
        return "غير متاح"
    if v >= 1_000_000_000:
        return f"{v / 1_000_000_000:.2f} مليار $"
    if v >= 1_000_000:
        return f"{v / 1_000_000:.1f} مليون $"
    return f"{v:,.0f} $"


def fmt_supply_num(n):
    if not n:
        return "غير متاح"
    if n >= 1_000_000_000:
        return f"{n / 1_000_000_000:.2f}B"
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M"
    return f"{n:,.0f}"


def _post_telegram_chunk(text):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    chat_ids = [cid.strip() for cid in CHAT_ID.split(",") if cid.strip()]
    any_sent = False
    for cid in chat_ids:
        try:
            r = requests.post(url, json={
                "chat_id": cid,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }, timeout=15)
            if r.status_code == 200:
                any_sent = True
        except Exception as e:
            log.error("خطأ اتصال بتيليجرام (%s): %s", cid, e)
    return any_sent


def send_telegram(text):
    if not TELEGRAM_TOKEN or not CHAT_ID:
        log.warning("بيانات تيليجرام غير مضبوطة:\n%s", text)
        return False
    if len(text) <= 4000:
        return _post_telegram_chunk(text)

    parts = text.split("\n━━━━━━━━━━━━━━━\n")
    buf = ""
    ok = True
    for part in parts:
        candidate = (buf + "\n━━━━━━━━━━━━━━━\n" + part) if buf else part
        if len(candidate) > 3900 and buf:
            ok = _post_telegram_chunk(buf) and ok
            buf = part
        else:
            buf = candidate
    if buf:
        ok = _post_telegram_chunk(buf) and ok
    return ok


def _risk_badge(risk_level, is_rocket):
    rl = str(risk_level or "")
    if is_rocket or "مرتفع" in rl or "صاروخ" in rl:
        return "🚀🔴 <b>بداية صاروخ سعري حقيقي — خطر مرتفع جداً</b>"
    if "متوسط" in rl:
        return "🟡 <b>صفقة قناص متوازنة — خطر متوسط</b>"
    return "🟢 <b>صفقة قناص آمنة — خطر منخفض</b>"


def format_single_opportunity_block(index, item):
    opp = item["opp"]
    coin_info = item["coin_info"]
    price = item["price"]
    whale = item.get("whale_flow") or {}
    sup = item.get("supply_info") or {}

    pct = lambda x: ((float(x) - price) / price * 100) if price > 0 else 0
    names = " + ".join(v["name"] for v in coin_info["venues"])
    vols = " | ".join(f"{v['name']}: {fmt_money(v['vol_24h'])}" for v in coin_info["venues"])
    t1, t2, sl = opp.get("target_1", 0), opp.get("target_2", 0), opp.get("stop_loss", 0)
    rs_val = coin_info.get("rel_strength_vs_btc", 0)
    day_pct = coin_info["venues"][0]["pct_24h"]
    badge = _risk_badge(opp.get("risk_level"), opp.get("is_rocket_move"))

    taker_b = whale.get("taker_buy_ratio_pct", 50)
    w_buys = whale.get("whale_buy_orders", 0)
    w_sells = whale.get("whale_sell_orders", 0)
    wall_b = whale.get("orderbook_buy_wall_pct", 50)

    if sup.get("total_supply"):
        circ_txt = f"{sup['circulating_pct']}%" if sup.get("circulating_pct") else "؟"
        supply_line = (
            f"📦 <b>السبلاي:</b> متداول {fmt_supply_num(sup.get('circulating_supply'))} / "
            f"توتال {fmt_supply_num(sup.get('total_supply'))} ({circ_txt}) | "
            f"قيمة سوقية: {fmt_money(sup.get('market_cap_usd'))}"
        )
    else:
        supply_line = "📦 <b>السبلاي:</b> عملة حديثة / غير مدرجة في التتبع العام"

    return (
        f"<b>{index}) 💎 {html.escape(coin_info['base'])}/USDT</b> | ⭐ القناعة: <b>{opp.get('confidence_score')}/10</b>\n"
        f"{badge}\n"
        f"💡 <b>الاستراتيجية:</b> {html.escape(str(opp.get('own_strategy_name', '')))}\n"
        f"🏦 <b>المنصة:</b> {html.escape(names)} | 💧 {html.escape(vols)}\n"
        f"💵 <b>السعر:</b> {fmt_price(price)} ({day_pct:+.1f}% اليوم) | ⚡ <b>مقابل BTC:</b> {rs_val:+.1f}%\n"
        f"🐋 <b>المحافظ الحية:</b> شراء فوري <b>{taker_b}%</b> | أوامر حيتان: <b>{w_buys} شراء</b> / {w_sells} بيع | دعم دفتر الأوامر: <b>{wall_b}%</b>\n"
        f"{supply_line}\n"
        f"🔍 <b>قراءة المحافظ والسبلاي:</b> {html.escape(str(opp.get('whale_and_supply_verdict_ar', '')))}\n"
        f"📊 <b>التحليل الفني:</b> {html.escape(str(opp.get('reasoning_ar', '')))}\n"
        f"⚠️ <b>تحذير المخاطر:</b> {html.escape(str(opp.get('risk_ar', '')))}\n"
        f"🎯 <b>الخطة:</b> دخول <code>{html.escape(str(opp.get('entry_zone', '')))}</code>\n"
        f"   • هدف 1: <b>{fmt_price(t1)}</b> ({pct(t1):+.1f}%) | هدف 2: <b>{fmt_price(t2)}</b> ({pct(t2):+.1f}%)\n"
        f"   • وقف خسارة: <b>{fmt_price(sl)}</b> ({pct(sl):+.1f}%)"
    )


def build_cycle_digest_message(approved_items, fng, btc_benchmark, is_defensive_mode):
    fng_txt = f"{fng['value']} ({fng['classification']})" if fng else "غير متاح"
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    btc_txt = f"${btc_benchmark['price']:,.0f} ({btc_benchmark['pct_24h']:+.2f}%)" if btc_benchmark.get("price") else "غير متاح"
    mode_txt = "🛡️ وضع دفاعي مشدد (خوف شديد / هبوط السوق)" if is_defensive_mode else "⚡ وضع القناص القياسي"

    header = (
        f"🎯 <b>رادار القناص الذكي V6 — أقوى ({len(approved_items)}) فرص</b>\n"
        f"🧭 <b>حالة الرادار:</b> {mode_txt}\n"
        f"₿ <b>البيتكوين (24س):</b> {btc_txt} | 😨 <b>الخوف والطمع:</b> {html.escape(fng_txt)}\n"
        f"🕒 {now}\n"
        f"━━━━━━━━━━━━━━━\n"
    )
    blocks = [
        format_single_opportunity_block(idx, item)
        for idx, item in enumerate(approved_items, start=1)
    ]
    footer = (
        "\n━━━━━━━━━━━━━━━\n"
        "🛡️ <i>مراقبة حية لتصريف الحيتان + تأمين تلقائي لنقطة الدخول بعد TP1.</i>"
    )
    return header + "\n━━━━━━━━━━━━━━━\n".join(blocks) + footer


# ------------------------------------------------------------
#  دورة التشغيل الرئيسية (مع الفلاتر البرمجية الصارمة)
# ------------------------------------------------------------
def fetch_coin_full_pack(coin, supply_map, req_min_taker_buy):
    v = coin["venues"][0]
    whale_flow = fetch_whale_and_orderbook(v)

    # 1. فلتر الحيتان الديناميكي حسب حالة السوق
    if whale_flow["taker_buy_ratio_pct"] < req_min_taker_buy:
        return None
    if whale_flow["whale_sell_orders"] > whale_flow["whale_buy_orders"]:
        return None

    c1 = fetch_raw_candles(v, "1h", limit=36)
    if not c1:
        return None
    c15 = fetch_raw_candles(v, "15m", limit=32)
    c4 = fetch_raw_candles(v, "4h", limit=30)

    tf1_sum = summarize_technical_series(c1)
    tf4_sum = summarize_technical_series(c4) if c4 else "unavailable"

    # 2. فلتر منع الشراء عند التشبع الشرائي (RSI > 74)
    rsi_1h = tf1_sum.get("rsi_14") or 50
    rsi_4h = tf4_sum.get("rsi_14") if isinstance(tf4_sum, dict) else 50
    if rsi_1h > MAX_ENTRY_RSI or (rsi_4h and rsi_4h > MAX_ENTRY_RSI):
        return None

    supply_info = supply_map.get(coin["base"]) or {"status": "unlisted_or_new_token"}

    return {
        "symbol": coin["base"],
        "exchanges": [x["name"] for x in coin["venues"]],
        "current_price": v["last"],
        "change_24h_pct": v["pct_24h"],
        "rel_strength_vs_btc": coin["rel_strength_vs_btc"],
        "volume_24h_usd": round(coin["total_vol"], 0),
        "whale_and_orderbook_flow": whale_flow,
        "token_supply_and_mcap": supply_info,
        "tf_15m_rocket_radar": summarize_technical_series(c15) if c15 else "unavailable",
        "tf_1h_technical": tf1_sum,
        "tf_4h_trend": tf4_sum,
    }


def validate_sniper_rules(opp, coin_info, pack):
    price = coin_info["venues"][0]["last"]
    day_pct = coin_info["venues"][0]["pct_24h"]
    whale = pack.get("whale_and_orderbook_flow") or {}
    tf15 = pack.get("tf_15m_rocket_radar") if isinstance(pack.get("tf_15m_rocket_radar"), dict) else {}
    tf1 = pack.get("tf_1h_technical") if isinstance(pack.get("tf_1h_technical"), dict) else {}

    t1 = float(opp.get("target_1") or 0)
    t2 = float(opp.get("target_2") or 0)
    sl = float(opp.get("stop_loss") or 0)

    if price <= 0 or sl <= 0 or sl >= price or t1 <= price or t2 <= t1:
        return False

    risk_pct = (price - sl) / price * 100
    reward2_pct = (t2 - price) / price * 100
    if risk_pct < 1.8 or (reward2_pct / risk_pct) < MIN_RR_RATIO:
        return False

    vol_15m = float(tf15.get("last_vol_vs_avg") or 0)
    vol_1h = float(tf1.get("last_vol_vs_avg") or 0)
    taker_b = float(whale.get("taker_buy_ratio_pct") or 0)

    is_true_rocket = (
        taker_b >= 70.0
        and max(vol_15m, vol_1h) >= 3.0
        and 3.0 <= day_pct <= MAX_24H_PUMP_PCT
    )
    opp["is_rocket_move"] = is_true_rocket
    if not is_true_rocket and "صاروخ" in str(opp.get("risk_level", "")):
        opp["risk_level"] = "متوسط"

    return True


def scan_once():
    global ai_notes
    now = time.time()
    universe, live_prices, btc_benchmark = get_all_markets()
    universe_map = {c["base"]: c for c in universe}
    supply_map = fetch_supply_and_mcap_map()
    fng = get_fng()

    # تحديد حالة السوق (Market Regime): هل السوق خائف بشدة أو البيتكوين هابط؟
    fng_val = int(fng["value"]) if fng and "value" in fng else 50
    btc_pct = float(btc_benchmark.get("pct_24h") or 0)
    is_defensive_mode = (fng_val < 20) or (btc_pct <= -1.5)

    req_min_taker_buy = FEAR_MIN_TAKER_BUY_PCT if is_defensive_mode else BASE_MIN_TAKER_BUY_PCT
    req_min_ai_score = FEAR_MIN_AI_SCORE if is_defensive_mode else BASE_MIN_AI_SCORE

    log.info("العملات المؤهلة: %s | BTC: %s$ (%+.2f%%) | الخوف والطمع: %s | الوضع الدفاعي: %s",
             len(universe), f"{btc_benchmark['price']:,.0f}", btc_pct, fng_val, is_defensive_mode)

    # 1. متابعة الصفقات المفتوحة + كاشف التصريف المفاجئ للحيتان + ملاحقة الأرباح
    monitor_active_trades(live_prices, universe_map)

    # 2. تقييم نتائج القرارات السابقة
    past_report = evaluate_past_decisions(live_prices)

    # 3. استبعاد العملات في فترة التهدئة أو القائمة السوداء (24 ساعة)
    todo = [
        c for c in universe
        if (now - last_signal_time.get(c["base"], 0)) >= COOLDOWN_SECONDS
        and (now - loss_blacklist.get(c["base"], 0)) >= LOSS_BLACKLIST_SECONDS
    ]
    target_count = BATCH_SIZE * MAX_BATCHES_PER_SCAN
    selected_coins = todo[:target_count]
    pending_scan[:] = [c["base"] for c in todo[target_count:]]

    # 4. الفحص بالتوازي مع فلاتر الحيتان والتشبع
    full_packs = []
    pack_map = {}
    coin_map = {c["base"]: c for c in selected_coins}
    with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
        futures = [
            pool.submit(fetch_coin_full_pack, c, supply_map, req_min_taker_buy)
            for c in selected_coins
        ]
        for fut in futures:
            if time.time() - RUN_START > SCAN_PHASE_BUDGET:
                break
            try:
                res = fut.result(timeout=18)
                if res:
                    full_packs.append(res)
                    pack_map[res["symbol"]] = res
            except Exception:
                pass

    log.info("اجتازت فلاتر الحيتان (≥ %s%%) والتشبع السعري: %s عملة من أصل %s.",
             req_min_taker_buy, len(full_packs), len(selected_coins))
    if not full_packs:
        log.info("لا توجد عملات تستوفي شروط السيولة والحيتان حالياً — البوت يلتزم الصمت.")
        return

    news = fetch_general_news()

    # 5. التحليل عبر Gemini واختيار أقوى فرصتين فقط
    ai_calls = 0
    approved_items = []
    seen_in_cycle = set()

    for i in range(0, len(full_packs), BATCH_SIZE):
        if _gemini_blocked or time_left() < MIN_TIME_FOR_AI_CALL + 10:
            break
        batch = full_packs[i:i + BATCH_SIZE]
        ai_calls += 1
        result = ask_gemini_autonomous(batch, past_report, fng, news, btc_benchmark, req_min_ai_score)
        if not result:
            continue

        new_notes = (result.get("updated_ai_notes") or "").strip()
        if new_notes:
            ai_notes = new_notes

        for opp in result.get("opportunities") or []:
            sym = str(opp.get("symbol", "")).upper().strip()
            score = int(opp.get("confidence_score") or 0)
            if not opp.get("approve") or score < req_min_ai_score or sym not in coin_map or sym in seen_in_cycle:
                continue

            c_info = coin_map[sym]
            p_data = pack_map.get(sym) or {}
            if not validate_sniper_rules(opp, c_info, p_data):
                continue

            seen_in_cycle.add(sym)
            approved_items.append({
                "opp": opp,
                "coin_info": c_info,
                "price": c_info["venues"][0]["last"],
                "whale_flow": p_data.get("whale_and_orderbook_flow"),
                "supply_info": p_data.get("token_supply_and_mcap"),
            })

    # 6. الإبقاء على أقوى فرصتين فقط وإرسالها في رسالة واحدة
    if approved_items:
        approved_items.sort(
            key=lambda x: (
                int(x["opp"].get("confidence_score") or 0),
                float((x.get("whale_flow") or {}).get("taker_buy_ratio_pct") or 0),
            ),
            reverse=True,
        )
        approved_items = approved_items[:MAX_SIGNALS_PER_CYCLE]

        digest_msg = build_cycle_digest_message(approved_items, fng, btc_benchmark, is_defensive_mode)
        if send_telegram(digest_msg):
            ts = int(time.time())
            for item in approved_items:
                sym = item["coin_info"]["base"]
                price = item["price"]
                opp = item["opp"]
                last_signal_time[sym] = ts
                past_decisions.append({
                    "symbol": sym,
                    "timestamp": ts,
                    "price_at_decision": price,
                    "trade_status": "OPEN",
                    "strategy": opp.get("own_strategy_name", ""),
                    "reasoning": opp.get("reasoning_ar", ""),
                })
                active_trades.append({
                    "symbol": sym,
                    "timestamp": ts,
                    "entry_price": price,
                    "target_1": float(opp.get("target_1") or 0),
                    "target_2": float(opp.get("target_2") or 0),
                    "stop_loss": float(opp.get("stop_loss") or 0),
                    "tp1_notified": False,
                    "whale_dump_warned": False,
                    "status": "OPEN",
                })
            save_state()
    else:
        log.info("لم تستوفِ أي عملة شروط القناص (%s/10) في هذه الدورة — لا إرسال.", req_min_ai_score)

    log.info("انتهت الدورة - طلبات Gemini: %s | إشارات القناص المرسلة: %s | الوقت %.0f ث",
             ai_calls, len(approved_items), time.time() - RUN_START)


def _watchdog():
    log.error("تجاوز التشغيل %s ثانية - حفظ الحالة وإنهاء فوري.", HARD_KILL_SECONDS)
    try:
        save_state()
    finally:
        os._exit(0)


def main():
    watchdog = threading.Timer(HARD_KILL_SECONDS, _watchdog)
    watchdog.daemon = True
    watchdog.start()
    log.info("تشغيل البوت المستقل V6 (القناص الذكي المتكامل - Sniper Pro Max)")
    load_state()
    try:
        scan_once()
    except Exception as e:
        log.error("خطأ في دورة التشغيل: %s", e)
    finally:
        save_state()
        watchdog.cancel()


if __name__ == "__main__":
    main()
