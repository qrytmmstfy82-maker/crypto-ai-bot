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
            tr["status"] = "HIT_
