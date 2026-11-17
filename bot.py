# -*- coding: utf-8 -*-
"""
بوت الذكاء الاصطناعي المستقل ذاتي التفكير والتعلم (Autonomous Self-Thinking & Self-Learning AI Agent)
- بيانات سوق خام فقط (سيولة >= 500,000$) على Binance و Gate.io بدون استراتيجيات مكتوبة مسبقاً.
- يكتشف نماذج Gemini المتاحة تلقائياً في مفتاحك، يفكر بحرية، ويراجع نتائج قراراته السابقة في state.json.
- إرسال التوصيات المعتمدة عبر تليجرام فقط (يدعم تعدد CHAT_ID للزملاء).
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
CHAT_ID = os.environ.get("CHAT_ID", "").strip()                 # يدعم رقم واحد أو عدة أرقام مفصولة بفاصلة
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

MIN_AI_SCORE = 7                 # لا يرسل إلا الفرص التي يقتنع بها بقوة (7/10 فأكثر)
BATCH_SIZE = 10                  # 10 عملات في كل طلب لتقليل عدد الطلبات وتجنب الحظر
MAX_BATCHES_PER_SCAN = 2         # دفعتان فقط = 20 عملة كاملة في طلبين سريعين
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
REQUEST_DELAY = 0.12
REQUEST_TIMEOUT = 12
COOLDOWN_SECONDS = 4 * 60 * 60
MAX_DECISIONS_HISTORY = 30       # عدد القرارات السابقة المحفوظة للمراجعة والتعلم الذاتي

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

# ذاكرة البوت المستقل
last_signal_time = {}
pending_scan = []
ai_notes = "لا توجد ملاحظات سابقة بعد. هذه أول دورة تفكير وتعلم."
past_decisions = []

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

    log.info("تم تحميل الذاكرة: قرارات سابقة=%s | كولداون=%s | طول مفكرة العقل=%s حرف",
             len(past_decisions), len(last_signal_time), len(ai_notes))


def save_state():
    try:
        now = time.time()
        clean_cd = {k: int(v) for k, v in last_signal_time.items() if now - v < COOLDOWN_SECONDS}
        data = {
            "last_signal_time": clean_cd,
            "pending_scan": list(pending_scan)[:3000],
            "ai_notes": ai_notes[:4000],
            "past_decisions": past_decisions[-MAX_DECISIONS_HISTORY:],
        }
        new_text = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(new_text)
        os.replace(tmp, STATE_FILE)
    except Exception as e:
        log.error("تعذر حفظ state.json: %s", e)


# ------------------------------------------------------------
#  الشبكة وجلب بيانات السوق الخام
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


def get_all_markets():
    b_raw = api_get(BINANCE_BASES, "/api/v3/ticker/24hr") or []
    g_raw = api_get(GATE_BASES, "/spot/tickers") or []
    merged = {}
    live_prices = {}

    for t in b_raw if isinstance(b_raw, list) else []:
        try:
            sym = t["symbol"]
            if not sym.endswith("USDT"):
                continue
            base = sym[:-4]
            last = float(t["lastPrice"])
            high, low = float(t["highPrice"]), float(t["lowPrice"])
            vol = float(t["quoteVolume"])
            live_prices[base] = last
            if is_excluded(base, last, high, low) or vol < MIN_QUOTE_VOLUME:
                continue
            merged.setdefault(base, []).append({
                "name": "Binance", "pair": sym, "base": base,
                "last": last, "pct_24h": float(t["priceChangePercent"]),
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
            live_prices.setdefault(base, last)
            if is_excluded(base, last, high, low) or vol < MIN_QUOTE_VOLUME:
                continue
            merged.setdefault(base, []).append({
                "name": "Gate.io", "pair": pair, "base": base,
                "last": last, "pct_24h": float(t.get("change_percentage") or 0),
                "vol_24h": vol, "high_24h": high, "low_24h": low,
            })
        except Exception:
            continue

    universe = []
    for base, venues in merged.items():
        venues.sort(key=lambda v: v["vol_24h"], reverse=True)
        universe.append({
            "base": base,
            "venues": venues,
            "total_vol": sum(v["vol_24h"] for v in venues),
        })
    universe.sort(key=lambda x: x["total_vol"], reverse=True)
    return universe, live_prices


def fetch_raw_candles(venue, interval, limit=48):
    """جلب شموع خام مختصرة (الفتح، الأعلى، الأدنى، الإغلاق، الحجم)."""
    now = time.time()
    step = 3600 if interval == "1h" else 14400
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
        return rows[-30:] if len(rows) >= 20 else None
    except Exception:
        return None


def summarize_raw_series(candles):
    """يلخص سلسلة الشموع الخام في أرقام مجردة بدون أي تحيز استراتيجي."""
    closes = [c["c"] for c in candles]
    vols = [c["v"] for c in candles]
    highs = [c["h"] for c in candles]
    lows = [c["l"] for c in candles]
    avg_vol = sum(vols[:-1]) / max(1, len(vols) - 1)
    return {
        "last_12_closes": closes[-12:],
        "last_6_volumes": vols[-6:],
        "last_vol_vs_avg": round(vols[-1] / avg_vol, 2) if avg_vol > 0 else 0,
        "period_high": max(highs),
        "period_low": min(lows),
        "change_6_candles_pct": round((closes[-1] / closes[-7] - 1) * 100, 2) if len(closes) >= 7 and closes[-7] > 0 else 0,
        "change_24_candles_pct": round((closes[-1] / closes[-25] - 1) * 100, 2) if len(closes) >= 25 and closes[-25] > 0 else 0,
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
#  مراجعة نتائج القرارات السابقة (التعلم الذاتي)
# ------------------------------------------------------------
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
            "price_then": entry,
            "price_now": cur,
            "actual_move_pct": change_pct,
            "your_past_reasoning": d.get("reasoning", "")[:250],
        })
    return report


# ------------------------------------------------------------
#  اكتشاف النماذج المتاحة وعقل الذكاء الاصطناعي الحر (Gemini)
# ------------------------------------------------------------
def discover_available_models():
    """يجلب قائمة النماذج الفعلية المتاحة لمفتاح API ويرتبها للسرعة والاستقرار."""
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
    "لم تُفرض عليك أي استراتيجية مسبقة. مهمتك أن تقرأ بيانات السوق الخام ونتائج قراراتك السابقة، "
    "تستنتج بنفسك ما الذي ينجح وما يفشل في السوق، تطور مفكرتك الاستراتيجية لنفسك، "
    "وتقرر بحرية تامة ما إذا كانت هناك فرص تستحق التنبيه أم لا. "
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
                    "own_strategy_name": {"type": "STRING"},
                    "reasoning_ar": {"type": "STRING"},
                    "risk_ar": {"type": "STRING"},
                    "entry_zone": {"type": "STRING"},
                    "target_1": {"type": "NUMBER"},
                    "target_2": {"type": "NUMBER"},
                    "stop_loss": {"type": "NUMBER"},
                },
                "required": ["symbol", "approve", "confidence_score", "own_strategy_name",
                             "reasoning_ar", "risk_ar", "entry_zone", "target_1", "target_2", "stop_loss"],
            },
        },
    },
    "required": ["updated_ai_notes", "opportunities"],
}


def ask_gemini_autonomous(batch_data, past_report, fng, news):
    global _last_gemini_at, _gemini_blocked
    if not GEMINI_API_KEY:
        log.error("GEMINI_API_KEY غير مضبوط!")
        return None
    if _gemini_blocked:
        return None

    payload_data = {
        "current_time_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
        "your_previous_self_notes": ai_notes,
        "actual_outcomes_of_your_past_decisions": past_report if past_report else "لا توجد قرارات سابقة بعد",
        "market_sentiment_fng": fng,
        "latest_crypto_headlines": news,
        "raw_market_candidates": batch_data,
    }

    prompt = (
        "أمامك بيانات السوق الخام ونتائج قراراتك السابقة ومفكرتك الذاتية:\n\n"
        + json.dumps(payload_data, ensure_ascii=False)
        + "\n\nالمطلوب منك:\n"
        "1. راجع نتائج قراراتك السابقة في السوق الفعلي (إن وجدت) وقارنها بمفكرتك السابقة.\n"
        "2. فكر بعقلك الخاص، حلل الأرقام الخام للعملات المعروضة كما تراها، واستنتج ما ينجح وما يفشل.\n"
        "3. اكتب في (updated_ai_notes) خلاصة ما تعلمته وقواعدك الاستراتيجية التي ابتكرتها لنفسك لتستخدمها في الدورات القادمة (بالعربية، بحد أقصى 600 حرف).\n"
        f"4. في (opportunities): قيّم العملات المعروضة؛ وإذا وجدت فرصة تقتنع بها تماماً (confidence_score >= {MIN_AI_SCORE}) "
        "اجعل approve = true، واذكر اسم الاستراتيجية التي ابتكرتها لها، وتحليلك، ومخاطرها، ومنطقة الدخول والأهداف ووقف الخسارة المنطقية وفق رؤيتك. "
        "وإذا لم تقتنع بأي عملة اجعل approve = false أو اترك القائمة فارغة."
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
#  تنسيق وإرسال الرسائل على تليجرام (لك وللزملاء)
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


def send_telegram(text):
    if not TELEGRAM_TOKEN or not CHAT_ID:
        log.warning("بيانات تيليجرام غير مضبوطة:\n%s", text)
        return False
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


def build_signal_message(opp, coin_info, price, fng):
    pct = lambda x: ((float(x) - price) / price * 100) if price > 0 else 0
    names = " + ".join(v["name"] for v in coin_info["venues"])
    vols = " | ".join(f"{v['name']}: {fmt_money(v['vol_24h'])}" for v in coin_info["venues"])
    fng_txt = f"{fng['value']} ({fng['classification']})" if fng else "غير متاح"
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    t1, t2, sl = opp.get("target_1", 0), opp.get("target_2", 0), opp.get("stop_loss", 0)
    return (
        f"🧠 <b>إشارة من الذكاء الاصطناعي المستقل</b>\n"
        f"💡 <b>الاستراتيجية المبتكرة:</b> {html.escape(str(opp.get('own_strategy_name', '')))}\n"
        f"━━━━━━━━━━━━━━━\n"
        f"💎 <b>العملة:</b> {html.escape(coin_info['base'])}/USDT\n"
        f"🏦 <b>المنصة:</b> {html.escape(names)}\n"
        f"💧 <b>السيولة (24س):</b> {html.escape(vols)}\n"
        f"💵 <b>السعر الحالي:</b> {fmt_price(price)}\n"
        f"😨 <b>الخوف والطمع:</b> {html.escape(fng_txt)}\n"
        f"━━━━━━━━━━━━━━━\n"
        f"⭐ <b>درجة القناعة: {opp.get('confidence_score')}/10</b>\n"
        f"📊 <b>رؤية وتحليل الذكاء الاصطناعي:</b>\n{html.escape(str(opp.get('reasoning_ar', '')))}\n\n"
        f"⚠️ <b>المخاطر المحتملة:</b>\n{html.escape(str(opp.get('risk_ar', '')))}\n"
        f"━━━━━━━━━━━━━━━\n"
        f"🎯 <b>خطة الصفقة المقترحة ذاتياً:</b>\n"
        f"• منطقة الدخول: {html.escape(str(opp.get('entry_zone', '')))}\n"
        f"• الهدف الأول: {fmt_price(t1)} ({pct(t1):+.1f}%)\n"
        f"• الهدف الثاني: {fmt_price(t2)} ({pct(t2):+.1f}%)\n"
        f"• وقف الخسارة: {fmt_price(sl)} ({pct(sl):+.1f}%)\n"
        f"━━━━━━━━━━━━━━━\n"
        f"🕒 {now}\n"
        f"⚠️ <i>تحليل آلي ذاتي التعلم وليس نصيحة مالية. أدر مخاطرك.</i>"
    )


# ------------------------------------------------------------
#  دورة التشغيل الرئيسية
# ------------------------------------------------------------
def fetch_coin_raw_pack(coin):
    v = coin["venues"][0]
    c1 = fetch_raw_candles(v, "1h", limit=48)
    if not c1:
        return None
    c4 = fetch_raw_candles(v, "4h", limit=36)
    return {
        "symbol": coin["base"],
        "exchanges": [x["name"] for x in coin["venues"]],
        "current_price": v["last"],
        "change_24h_pct": v["pct_24h"],
        "volume_24h_usd": round(coin["total_vol"], 0),
        "high_24h": v["high_24h"],
        "low_24h": v["low_24h"],
        "timeframe_1h_raw": summarize_raw_series(c1),
        "timeframe_4h_raw": summarize_raw_series(c4) if c4 else "unavailable",
    }


def scan_once():
    global ai_notes
    now = time.time()
    universe, live_prices = get_all_markets()
    log.info("العملات المؤهلة (سيولة >= %s$): %s عملة", f"{MIN_QUOTE_VOLUME:,}", len(universe))

    # 1. تقييم نتائج القرارات السابقة للتعلم الذاتي
    past_report = evaluate_past_decisions(live_prices)
    if past_report:
        log.info("تمت مراجعة %s قرارات سابقة لعرض نتائجها على الذكاء الاصطناعي.", len(past_report))

    # 2. ترتيب العملات مع إعطاء الأولوية لما لم يُفحص في الدورة السابقة
    if pending_scan:
        pset = set(pending_scan)
        universe.sort(key=lambda c: c["base"] not in pset)

    todo = [c for c in universe if (now - last_signal_time.get(c["base"], 0)) >= COOLDOWN_SECONDS]
    target_count = BATCH_SIZE * MAX_BATCHES_PER_SCAN
    selected_coins = todo[:target_count]
    pending_scan[:] = [c["base"] for c in todo[target_count:]]

    # 3. جلب البيانات الخام بالتوازي
    raw_packs = []
    coin_map = {c["base"]: c for c in selected_coins}
    with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
        futures = [pool.submit(fetch_coin_raw_pack, c) for c in selected_coins]
        for fut in futures:
            if time.time() - RUN_START > SCAN_PHASE_BUDGET:
                break
            try:
                res = fut.result(timeout=15)
                if res:
                    raw_packs.append(res)
            except Exception:
                pass

    log.info("تم تجهيز البيانات الخام لـ %s عملة لإرسالها إلى عقل الذكاء الاصطناعي.", len(raw_packs))
    if not raw_packs:
        return

    fng = get_fng()
    news = fetch_general_news()

    # 4. التفكير والتحليل الجماعي الحر عبر Gemini
    ai_calls = approved_count = 0
    for i in range(0, len(raw_packs), BATCH_SIZE):
        if _gemini_blocked or time_left() < MIN_TIME_FOR_AI_CALL + 10:
            break
        batch = raw_packs[i:i + BATCH_SIZE]
        ai_calls += 1
        log.info("إرسال الدفعة %s إلى Gemini للتفكير والتحليل (%s عملات)...", ai_calls, len(batch))
        result = ask_gemini_autonomous(batch, past_report, fng, news)
        if not result:
            continue

        # تحديث مفكرة العقل الذاتية
        new_notes = (result.get("updated_ai_notes") or "").strip()
        if new_notes:
            ai_notes = new_notes
            log.info("🧠 حدّث الذكاء الاصطناعي مفكرته الذاتية: %s", ai_notes)

        # فحص الفرص التي اعتمدها الذكاء الاصطناعي
        for opp in result.get("opportunities") or []:
            sym = str(opp.get("symbol", "")).upper().strip()
            score = int(opp.get("confidence_score") or 0)
            if not opp.get("approve") or score < MIN_AI_SCORE or sym not in coin_map:
                continue

            c_info = coin_map[sym]
            price = c_info["venues"][0]["last"]
            msg = build_signal_message(opp, c_info, price, fng)
            if send_telegram(msg):
                approved_count += 1
                last_signal_time[sym] = time.time()
                past_decisions.append({
                    "symbol": sym,
                    "timestamp": int(time.time()),
                    "price_at_decision": price,
                    "strategy": opp.get("own_strategy_name", ""),
                    "reasoning": opp.get("reasoning_ar", ""),
                })
                log.info("✅ اعتمد الذكاء الاصطناعي فرصة على %s (قناعة %s/10) وأرسلها.", sym, score)

        save_state()

    log.info("انتهت الدورة - طلبات Gemini: %s | إشارات معتمدة ومرسلة: %s | الوقت %.0f ث",
             ai_calls, approved_count, time.time() - RUN_START)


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
    log.info("تشغيل البوت المستقل ذاتي التفكير والتعلم | Binance + Gate.io")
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
