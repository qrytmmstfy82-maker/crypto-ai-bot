# -*- coding: utf-8 -*-
"""
بوت الذكاء الاصطناعي المستقل - الإصدار V3.1 (صائد بداية الانطلاق السعري)
- يستبعد تماماً أي عملة صعدت أكثر من +12% في 24 ساعة لمنع الدخول المتأخر بعد فوات الأوان.
- يقتنص الصواريخ السعرية في بدايتها (+2% إلى +12% مع انفجار فوليوم مفاجئ على 15m/1h).
- يقارن كل عملة بأداء البيتكوين (BTC/USDT) لاقتناص العملات الصاعدة عكس التيار.
- يجمع الفرص العادية والصاروخية في رسالة واحدة مع توضيح مستوى الخطر لكل صفقة.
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

# ---- الذكاء الاصطناعي (مرتب للسرعة مع الإبقاء على gemini-3.5-flash) ----
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "").strip() or "gemini-3.1-flash-lite-preview"
GEMINI_FALLBACK_MODELS = [
    "gemini-3-flash-preview",
    "gemini-3.5-flash",
    "gemini-3.1-pro-preview",
]
IGNORED_MODELS = {"gemini-2.5-flash", "gemini-2.0-flash", "gemini-1.5-flash", "gemini-1.5-pro"}

MIN_AI_SCORE = 7                 # الحد الأدنى لدرجة القناعة (7/10 فأكثر)
MAX_24H_PUMP_PCT = 12.0          # حظر أي عملة صعدت أكثر من +12% في 24 ساعة (لا ملاحقة للقمم)
BATCH_SIZE = 10                  # 10 عملات في كل طلب
MAX_BATCHES_PER_SCAN = 2         # دفعتان = أنشط 20 عملة في السوق
GEMINI_MIN_INTERVAL = 6.0
GEMINI_TIMEOUT = 25
GEMINI_RATE_LIMIT_WAIT = 8

# ---- الميزانية الزمنية ----
TOTAL_TIME_BUDGET = 240
SCAN_PHASE_BUDGET = 100
MIN_TIME_FOR_AI_CALL = 25
HARD_KILL_SECONDS = 280

# ---- المنصات والبيانات ----
BINANCE_BASES = ["https://data-api.binance.vision", "https://api.binance.com"]
GATE_BASES = ["https://api.gateio.ws/api/v4"]
MIN_QUOTE_VOLUME = 500_000       # الحد الأدنى للسيولة 500 ألف دولار
FETCH_WORKERS = 8
REQUEST_DELAY = 0.10
REQUEST_TIMEOUT = 12
COOLDOWN_SECONDS = 4 * 60 * 60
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
log = logging.getLogger("autonomous-ai-bot")

session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0 (autonomous-ai-bot)"})
session.mount("https://", HTTPAdapter(pool_connections=4, pool_maxsize=FETCH_WORKERS * 2))

last_signal_time = {}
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

RUN_START = time.time()


def time_left():
    return TOTAL_TIME_BUDGET - (time.time() - RUN_START)


# ------------------------------------------------------------
#  إدارة الذاكرة والتعلم الذاتي (state.json)
# ------------------------------------------------------------
def load_state():
    global ai_notes
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            data = json.load(f)
    except (FileNotFoundError, OSError, ValueError):
        log.info("بداية ذاكرة جديدة لعقل البوت.")
        return

    now = time.time()
    for sym, t in (data.get("last_signal_time") or {}).items():
        try:
            if now - float(t) < COOLDOWN_SECONDS:
                last_signal_time[sym] = float(t)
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

    log.info("تم تحميل الذاكرة: قرارات سابقة=%s | صفقات تحت المراقبة=%s | طول مفكرة العقل=%s حرف",
             len(past_decisions), len(active_trades), len(ai_notes))


def save_state():
    try:
        now = time.time()
        clean_cd = {k: int(v) for k, v in last_signal_time.items() if now - v < COOLDOWN_SECONDS}
        data = {
            "last_signal_time": clean_cd,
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


def compute_early_rocket_and_rs_score(venues, total_vol, btc_pct_24h):
    """يعطي الأولوية للعملات في بداية الانطلاق (+2% إلى +12%) والعملات المقاومة لهبوط البيتكوين."""
    v = venues[0]
    last, high, low = v["last"], v["high_24h"], v["low_24h"]
    pct_24h = v["pct_24h"]
    rng = (high - low) / low * 100 if low > 0 else 0
    pos_in_range = (last - low) / (high - low) if high > low else 0.5

    # 1. القوة النسبية مقابل البيتكوين (سقف محكوم حتى لا يطارد القمم)
    rel_strength = pct_24h - btc_pct_24h
    rs_score = max(0.0, min(rel_strength / 2.5, 4.5))

    # 2. نقاط السيولة
    vol_score = min(total_vol / 5_000_000, 4.5)

    # 3. مكافأة "بداية الصاروخ": صعود مبكر بين +2% و +12% فقط مع اختراق النصف العلوي للقناة
    early_rocket_bonus = 4.0 if (2.0 <= pct_24h <= MAX_24H_PUMP_PCT and pos_in_range >= 0.65) else 0.0

    # 4. مكافأة الارتداد الآمن من القاع
    bounce_bonus = 2.5 if (-6.0 <= pct_24h < 2.0 and 0.15 <= pos_in_range <= 0.55 and rng >= 3.0) else 0.0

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

            # استبعاد العملات المستقرة والرافعة والسيولة الضعيفة وأي عملة طارت أكثر من +12%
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
        # تأكيد إضافي أن أعلى نسبة صعود عبر أي منصة للعملة لا تتجاوز +12%
        if any(v["pct_24h"] > MAX_24H_PUMP_PCT for v in venues):
            continue
        venues.sort(key=lambda v: v["vol_24h"], reverse=True)
        total_vol = sum(v["vol_24h"] for v in venues)
        universe.append({
            "base": base,
            "venues": venues,
            "total_vol": total_vol,
            "rel_strength_vs_btc": round(venues[0]["pct_24h"] - btc_pct, 2),
            "activity_score": compute_early_rocket_and_rs_score(venues, total_vol, btc_pct),
        })
    universe.sort(key=lambda x: x["activity_score"], reverse=True)
    return universe, live_prices, btc_benchmark


# ------------------------------------------------------------
#  المؤشرات الفنية المحسوبة بدقة والشموع متعددة الفريمات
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


def summarize_technical_series(candles):
    closes = [c["c"] for c in candles]
    vols = [c["v"] for c in candles]
    highs = [c["h"] for c in candles]
    lows = [c["l"] for c in candles]

    avg_vol = sum(vols[:-1]) / max(1, len(vols) - 1)
    support = min(lows[-12:])
    resistance = max(highs[-12:])
    last_close = closes[-1]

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
#  نظام المتابعة الحية للصفقات (تحديث مجمّع في رسالة واحدة)
# ------------------------------------------------------------
def monitor_active_trades(live_prices):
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
                f"• <i>يُنصح بتأمين جزء من الربح ورفع وقف الخسارة.</i>"
            )
            tr["tp1_notified"] = True
            tr["status"] = "HIT_TP1"
        elif sl > 0 and cur <= sl:
            alerts.append(
                f"🛑 <b>{html.escape(sym)}/USDT — ضرب وقف الخسارة (SL)</b>\n"
                f"• الدخول: {fmt_price(entry)} ← الحالي: {fmt_price(cur)} (<b>{pnl_pct:+.2f}%</b>)"
            )
            tr["status"] = "HIT_SL"
            closed = True

        for d in past_decisions:
            if d.get("symbol") == sym and d.get("timestamp") == tr.get("timestamp"):
                d["trade_status"] = tr.get("status", "OPEN")
                d["outcome_pct"] = pnl_pct

        if not closed:
            still_open.append(tr)

    active_trades[:] = still_open

    if alerts:
        header = f"📡 <b>تحديث متابعة الصفقات المفتوحة ({len(alerts)})</b>\n━━━━━━━━━━━━━━━\n"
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
                log.info("النماذج النشطة المرتبة: %s", ", ".join(_discovered_models))
                return _discovered_models
    except Exception as e:
        log.warning("تعذر جلب قائمة النماذج تلقائياً: %s", type(e).__name__)

    _discovered_models = preferred
    return _discovered_models


GEMINI_SYSTEM = (
    "أنت عقل ذكاء اصطناعي مستقل ذاتي التفكير والتعلم في أسواق العملات الرقمية (Spot). "
    "ممنوع تماماً ترشيح أي عملة صعدت بالفعل بأكثر من +12%؛ مهمتك هي اقتناص الفرص في بدايتها فقط:\n"
    "1) صفقات عادية آمنة: عملات ذات قوة نسبية تتفوق على البيتكوين أو ترتد من دعم قوي مع ضغط شراء مؤسسي.\n"
    "2) بداية الصواريخ السعرية (Early Rocket Moves): عملات لم تصعد بعد أكثر من +2% إلى +12% لكن دخلها للتو فوليوم انفجاري مفاجئ (أكثر من 2.5x المتوسط) على فريم 15 دقيقة وساعة وتخترق مقاومة.\n"
    "حدد مستوى الخطر بدقة لكل فرصة: 'منخفض' أو 'متوسط' أو 'مرتفع جداً - مضاربة صاروخية'. "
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
                    "own_strategy_name", "reasoning_ar", "risk_ar", "entry_zone",
                    "target_1", "target_2", "stop_loss"
                ],
            },
        },
    },
    "required": ["updated_ai_notes", "opportunities"],
}


def ask_gemini_autonomous(batch_data, past_report, fng, news, btc_benchmark):
    global _last_gemini_at, _gemini_blocked
    if not GEMINI_API_KEY:
        log.error("GEMINI_API_KEY غير مضبوط!")
        return None
    if _gemini_blocked:
        return None

    payload_data = {
        "current_time_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
        "btc_market_benchmark": btc_benchmark,
        "your_previous_self_notes": ai_notes,
        "actual_outcomes_of_your_past_decisions": past_report if past_report else "لا توجد قرارات سابقة بعد",
        "market_sentiment_fng": fng,
        "latest_crypto_headlines": news,
        "early_stage_market_candidates": batch_data,
    }

    prompt = (
        "أمامك مرجع البيتكوين (btc_market_benchmark) وعملات لم تتجاوز +12% صعوداً في 24 ساعة مزودة بالمؤشرات الفنية (15m, 1h, 4h):\n\n"
        + json.dumps(payload_data, ensure_ascii=False)
        + "\n\nالمطلوب منك:\n"
        "1. اجمع في اختياراتك بين الصفقات العادية المتوازنة وبين العملات التي تظهر بداية انفجار فوليوم على 15m/1h قبل أن تطير.\n"
        "2. قارن كل عملة بحركة البيتكوين (rel_strength_vs_btc)؛ واقتنص العملات الصاعدة رغم ضعف السوق.\n"
        "3. إذا كانت العملة بداية صاروخ سعري (فوليوم مفاجئ >= 2.5x على 15m/1h مع اختراق مقاومة)، اجعل is_rocket_move = true و risk_level = 'مرتفع جداً - مضاربة صاروخية'.\n"
        "4. اكتب في (updated_ai_notes) خلاصة ما تعلمته وقواعدك الاستراتيجية المحدثة (بالعربية، بحد أقصى 600 حرف).\n"
        f"5. اعتمد فقط الفرص التي تقتنع بها بقوة (confidence_score >= {MIN_AI_SCORE})."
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
                log.warning("انتهت الميزانية الزمنية قبل استكمال طلبات Gemini.")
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
                    log.warning("النموذج %s غير متاح (404) - الانتقال للاحتياطي.", model)
                    _dead_models.add(model)
                    break
                if r.status_code == 429:
                    if attempt < max_attempts:
                        log.warning("Gemini 429 على %s - انتظار %ss", model, GEMINI_RATE_LIMIT_WAIT)
                        time.sleep(min(GEMINI_RATE_LIMIT_WAIT, max(0, time_left() - MIN_TIME_FOR_AI_CALL)))
                        continue
                    log.warning("Gemini 429 مستمر على %s - الانتقال للنموذج الاحتياطي.", model)
                    _limited_models.add(model)
                    break
                log.warning("رد غير متوقع من %s: HTTP %s - %s", model, r.status_code, r.text[:150])
                break
            except Exception as e:
                log.warning("خطأ أثناء استدعاء %s: %s", model, type(e).__name__)
                break

    if not [m for m in all_models if m not in _dead_models and m not in _limited_models]:
        log.warning("تم استنفاد نماذج Gemini المتاحة لهذه الدورة.")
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
    if v >= 1_000_000_000:
        return f"{v / 1_000_000_000:.2f} مليار $"
    return f"{v / 1_000_000:.1f} مليون $"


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
            else:
                log.error("فشل إرسال تيليجرام إلى %s: %s", cid, r.text[:150])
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
        return f"🚀🔴 <b>بداية صاروخ سعري — خطر مرتفع جداً</b>"
    if "متوسط" in rl:
        return f"🟡 <b>صفقة متوازنة — خطر متوسط</b>"
    return f"🟢 <b>صفقة عادية — خطر منخفض / آمن نسبياً</b>"


def format_single_opportunity_block(index, item):
    opp = item["opp"]
    coin_info = item["coin_info"]
    price = item["price"]

    pct = lambda x: ((float(x) - price) / price * 100) if price > 0 else 0
    names = " + ".join(v["name"] for v in coin_info["venues"])
    vols = " | ".join(f"{v['name']}: {fmt_money(v['vol_24h'])}" for v in coin_info["venues"])
    t1, t2, sl = opp.get("target_1", 0), opp.get("target_2", 0), opp.get("stop_loss", 0)
    rs_val = coin_info.get("rel_strength_vs_btc", 0)
    day_pct = coin_info["venues"][0]["pct_24h"]
    badge = _risk_badge(opp.get("risk_level"), opp.get("is_rocket_move"))

    return (
        f"<b>{index}) 💎 {html.escape(coin_info['base'])}/USDT</b> | ⭐ القناعة: <b>{opp.get('confidence_score')}/10</b>\n"
        f"{badge}\n"
        f"💡 <b>الاستراتيجية:</b> {html.escape(str(opp.get('own_strategy_name', '')))}\n"
        f"🏦 <b>المنصة:</b> {html.escape(names)} | 💧 {html.escape(vols)}\n"
        f"💵 <b>السعر:</b> {fmt_price(price)} ({day_pct:+.1f}% اليوم) | ⚡ <b>مقابل BTC:</b> {rs_val:+.1f}%\n"
        f"📊 <b>التحليل:</b> {html.escape(str(opp.get('reasoning_ar', '')))}\n"
        f"⚠️ <b>تحذير المخاطر:</b> {html.escape(str(opp.get('risk_ar', '')))}\n"
        f"🎯 <b>الخطة:</b> دخول <code>{html.escape(str(opp.get('entry_zone', '')))}</code>\n"
        f"   • هدف 1: <b>{fmt_price(t1)}</b> ({pct(t1):+.1f}%) | هدف 2: <b>{fmt_price(t2)}</b> ({pct(t2):+.1f}%)\n"
        f"   • وقف خسارة: <b>{fmt_price(sl)}</b> ({pct(sl):+.1f}%)"
    )


def build_cycle_digest_message(approved_items, fng, btc_benchmark):
    fng_txt = f"{fng['value']} ({fng['classification']})" if fng else "غير متاح"
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    btc_txt = f"${btc_benchmark['price']:,.0f} ({btc_benchmark['pct_24h']:+.2f}%)" if btc_benchmark.get("price") else "غير متاح"

    header = (
        f"🧠 <b>رادار الفرص المبكرة ({len(approved_items)} فرص)</b>\n"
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
        "⚠️ <i>الصواريخ السعرية عالية المخاطرة — ادخل بجزء صغير والتزم بوقف الخسارة.</i>"
    )
    return header + "\n━━━━━━━━━━━━━━━\n".join(blocks) + footer


# ------------------------------------------------------------
#  دورة التشغيل الرئيسية
# ------------------------------------------------------------
def fetch_coin_technical_pack(coin):
    v = coin["venues"][0]
    c1 = fetch_raw_candles(v, "1h", limit=36)
    if not c1:
        return None
    c15 = fetch_raw_candles(v, "15m", limit=32)
    c4 = fetch_raw_candles(v, "4h", limit=30)
    return {
        "symbol": coin["base"],
        "exchanges": [x["name"] for x in coin["venues"]],
        "current_price": v["last"],
        "change_24h_pct": v["pct_24h"],
        "rel_strength_vs_btc": coin["rel_strength_vs_btc"],
        "volume_24h_usd": round(coin["total_vol"], 0),
        "high_24h": v["high_24h"],
        "low_24h": v["low_24h"],
        "tf_15m_rocket_radar": summarize_technical_series(c15) if c15 else "unavailable",
        "tf_1h_technical": summarize_technical_series(c1),
        "tf_4h_trend": summarize_technical_series(c4) if c4 else "unavailable",
    }


def scan_once():
    global ai_notes
    now = time.time()
    universe, live_prices, btc_benchmark = get_all_markets()
    log.info("العملات المؤهلة (صعود <= %s%% | سيولة >= %s$): %s عملة | BTC: %s$",
             MAX_24H_PUMP_PCT, f"{MIN_QUOTE_VOLUME:,}", len(universe), f"{btc_benchmark['price']:,.0f}")

    # 1. متابعة الصفقات المفتوحة وإرسال تحديث مجمّع عند وجود أهداف محققة
    monitor_active_trades(live_prices)

    # 2. تقييم نتائج القرارات السابقة للتعلم الذاتي
    past_report = evaluate_past_decisions(live_prices)
    if past_report:
        log.info("تمت مراجعة %s قرارات سابقة لعرض نتائجها على الذكاء الاصطناعي.", len(past_report))

    # 3. اختيار أنشط 20 عملة في بداية الانطلاق أو الارتداد
    todo = [c for c in universe if (now - last_signal_time.get(c["base"], 0)) >= COOLDOWN_SECONDS]
    target_count = BATCH_SIZE * MAX_BATCHES_PER_SCAN
    selected_coins = todo[:target_count]
    pending_scan[:] = [c["base"] for c in todo[target_count:]]

    # 4. جلب البيانات والمؤشرات الفنية بالتوازي عبر الفريمات الثلاثة
    tech_packs = []
    coin_map = {c["base"]: c for c in selected_coins}
    with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
        futures = [pool.submit(fetch_coin_technical_pack, c) for c in selected_coins]
        for fut in futures:
            if time.time() - RUN_START > SCAN_PHASE_BUDGET:
                break
            try:
                res = fut.result(timeout=15)
                if res:
                    tech_packs.append(res)
            except Exception:
                pass

    log.info("تم تجهيز المؤشرات الفنية (15m + 1h + 4h) لـ %s عملة نشطة.", len(tech_packs))
    if not tech_packs:
        return

    fng = get_fng()
    news = fetch_general_news()

    # 5. التفكير والتحليل الجماعي الحر عبر Gemini وتجميع كل الفرص المعتمدة
    ai_calls = 0
    approved_items = []
    seen_in_cycle = set()

    for i in range(0, len(tech_packs), BATCH_SIZE):
        if _gemini_blocked or time_left() < MIN_TIME_FOR_AI_CALL + 10:
            break
        batch = tech_packs[i:i + BATCH_SIZE]
        ai_calls += 1
        log.info("إرسال الدفعة %s إلى Gemini للتفكير والتحليل (%s عملات)...", ai_calls, len(batch))
        result = ask_gemini_autonomous(batch, past_report, fng, news, btc_benchmark)
        if not result:
            continue

        new_notes = (result.get("updated_ai_notes") or "").strip()
        if new_notes:
            ai_notes = new_notes
            log.info("🧠 حدّث الذكاء الاصطناعي مفكرته الذاتية: %s", ai_notes)

        for opp in result.get("opportunities") or []:
            sym = str(opp.get("symbol", "")).upper().strip()
            score = int(opp.get("confidence_score") or 0)
            if not opp.get("approve") or score < MIN_AI_SCORE or sym not in coin_map or sym in seen_in_cycle:
                continue

            # حماية برمجية إضافية لمنع أي عملة صعدت أكثر من +12%
            c_info = coin_map[sym]
            if c_info["venues"][0]["pct_24h"] > MAX_24H_PUMP_PCT:
                continue

            seen_in_cycle.add(sym)
            price = c_info["venues"][0]["last"]
            approved_items.append({
                "opp": opp,
                "coin_info": c_info,
                "price": price,
            })
            log.info("✅ اعتمد الذكاء الاصطناعي فرصة مبكرة على %s (قناعة %s/10 | خطر: %s).",
                     sym, score, opp.get("risk_level"))

    # 6. إرسال جميع الفرص المعتمدة في رسالة واحدة مجمّعة وتسجيلها في الذاكرة
    if approved_items:
        approved_items.sort(key=lambda x: int(x["opp"].get("confidence_score") or 0), reverse=True)
        digest_msg = build_cycle_digest_message(approved_items, fng, btc_benchmark)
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
                    "status": "OPEN",
                })
            save_state()

    log.info("انتهت الدورة - طلبات Gemini: %s | إشارات مبكرة مجمّعة: %s | الوقت %.0f ث",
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
    log.info("تشغيل البوت المستقل V3.1 (صائد بداية الانطلاق السعري) | Binance + Gate.io")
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
