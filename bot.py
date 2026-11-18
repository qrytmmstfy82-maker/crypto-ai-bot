# -*- coding: utf-8 -*-
import os
import time
import html
import json
import logging
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor
import requests
from requests.adapters import HTTPAdapter

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "").strip()
CHAT_ID = os.environ.get("CHAT_ID", "").strip()
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
STATE_FILE = os.environ.get("STATE_FILE") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "state.json")

GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "").strip() or "gemini-3.1-flash-lite-preview"
GEMINI_FALLBACK_MODELS = ["gemini-3-flash-preview", "gemini-3.5-flash", "gemini-3.1-pro-preview"]
IGNORED_MODELS = {"gemini-2.5-flash", "gemini-2.0-flash", "gemini-1.5-flash", "gemini-1.5-pro"}

BINANCE_API = "https://data-api.binance.vision"
BINANCE_FAPI = "https://fapi.binance.com"
GATE_API = "https://api.gateio.ws/api/v4"
BYBIT_ENDPOINTS = [
    "https://api.bytick.com",
    "https://api.bybitglobal.com",
    "https://api.bybit.com",
]
ACTIVE_BYBIT_API = None

DEFAULT_CAPITAL_USD = 5000.0
RISK_PER_TRADE_PCT = 1.5
MAX_POSITION_PCT = 25.0
MIN_VOLUME_USD = 1_200_000
MAX_SPREAD_PCT = 0.25
MAX_FUNDING_RATE_PCT = 0.06
MAX_ACTIVE_TRADES = 25
COOLDOWN_SECONDS = 4 * 3600
LOSS_BLACKLIST_SECONDS = 24 * 3600

DEFAULT_TUNING = {
    "min_whale_buy_normal": 60.0,
    "min_whale_buy_defensive": 70.0,
    "max_rsi": 72.0,
    "min_rr_ratio": 1.6,
    "min_tech_score": 55,
}

CAIRO_TZ = timezone(timedelta(hours=2))
STABLE_BASES = {
    "USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDP", "USDE", "USD1",
    "EUR", "EURI", "AEUR", "PAXG", "XAUT", "WBTC", "WETH", "BETH", "WBETH"
}
LEVERAGED_SUFFIXES = ("UP", "DOWN", "BULL", "BEAR", "3L", "3S", "5L", "5S")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
log = logging.getLogger("SniperV9Ultra")

SESSION = requests.Session()
SESSION.mount("https://", HTTPAdapter(pool_connections=40, pool_maxsize=40, max_retries=2))
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "application/json",
})
GEMINI_CALL_COUNT = 0


def bybit_get(path, params=None, timeout=10):
    """جلب البيانات من Bybit مع التبديل التلقائي بين النطاقات الرسمية لتجاوز حظر خوادم GitHub."""
    global ACTIVE_BYBIT_API
    endpoints = [ACTIVE_BYBIT_API] + [e for e in BYBIT_ENDPOINTS if e != ACTIVE_BYBIT_API] if ACTIVE_BYBIT_API else BYBIT_ENDPOINTS
    for base_url in endpoints:
        try:
            r = SESSION.get(f"{base_url}{path}", params=params, timeout=timeout)
            if r.ok:
                data = r.json()
                if data.get("retCode") == 0:
                    ACTIVE_BYBIT_API = base_url
                    return data
        except Exception:
            continue
    return None


def format_price_smart(price):
    if price < 0.0001:
        return round(price, 8)
    elif price < 0.01:
        return round(price, 7)
    elif price < 1.0:
        return round(price, 5)
    elif price < 100.0:
        return round(price, 4)
    return round(price, 2)


def default_state():
    return {
        "paused": False,
        "force_scan_report": False,
        "capital_usd": DEFAULT_CAPITAL_USD,
        "risk_pct": RISK_PER_TRADE_PCT,
        "last_update_id": 0,
        "last_daily_report_date": "",
        "last_signal_time": {},
        "loss_blacklist": {},
        "pending_scan": [],
        "tuning": dict(DEFAULT_TUNING),
        "strategy_stats": {},
        "self_rules": ["ادمج دائماً زخم MACD واتجاه EMA مع فريم 4H وسيولة الحيتان مع تجنب السبريد المرتفع."],
        "ai_notes": "تفعيل المسح الثلاثي (Binance + Gate.io + Bybit) مع MTF 4H و Funding Rate V9.",
        "past_decisions": [],
        "active_trades": [],
    }


def load_state():
    base = default_state()
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                for k, v in data.items():
                    if k == "tuning" and isinstance(v, dict):
                        base["tuning"].update(v)
                        if base["tuning"].get("min_whale_buy_defensive", 70.0) > 80.0:
                            base["tuning"]["min_whale_buy_defensive"] = 74.0
                    else:
                        base[k] = v
        except Exception as e:
            log.warning(f"تعذر قراءة الذاكرة: {e}")
    return base


def save_state(state):
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
    except Exception as e:
        log.error(f"فشل حفظ الذاكرة: {e}")


def send_telegram(text):
    if not TELEGRAM_TOKEN or not CHAT_ID:
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    ok = True
    for chunk in [text[i:i + 4000] for i in range(0, len(text), 4000)]:
        try:
            r = SESSION.post(
                url,
                json={"chat_id": CHAT_ID, "text": chunk, "parse_mode": "HTML", "disable_web_page_preview": True},
                timeout=15
            )
            if not r.ok:
                ok = False
        except Exception:
            ok = False
    return ok


def process_telegram_commands(state, binance_map=None, gate_map=None, bybit_map=None):
    if not TELEGRAM_TOKEN or not CHAT_ID:
        return
    offset = int(state.get("last_update_id", 0)) + 1
    try:
        r = SESSION.get(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates",
            params={"offset": offset, "timeout": 1},
            timeout=6
        )
        if not r.ok:
            return
        updates = r.json().get("result", [])
    except Exception:
        return

    for upd in updates:
        upd_id = upd.get("update_id", 0)
        if upd_id > state.get("last_update_id", 0):
            state["last_update_id"] = upd_id
        msg = upd.get("message") or {}
        if str((msg.get("chat") or {}).get("id", "")) != str(CHAT_ID):
            continue
        text = (msg.get("text") or "").strip()
        if not text.startswith("/"):
            continue
        parts = text.split()
        cmd = parts[0].lower().split("@")[0]

        if cmd == "/pause":
            state["paused"] = True
            send_telegram("⏸️ <b>تم إيقاف إشارات الدخول مؤقتاً.</b>\nسيستمر البوت في مراقبة الصفقات المفتوحة وتأمين الأرباح فقط. أرسل /resume للاستئناف.")
        elif cmd == "/resume":
            state["paused"] = False
            send_telegram("▶️ <b>تم استئناف عمل القناص الثلاثي V9 (Binance + Gate.io + Bybit) بالكامل.</b>")
        elif cmd == "/scan":
            state["force_scan_report"] = True
            send_telegram("🔎 <b>تم استلام طلب الفحص الفوري!</b>\nسيتم إرسال تقرير بأقوى 3 عملات مرشحة في نهاية هذه الدورة.")
        elif cmd == "/trades":
            active = state.get("active_trades", [])
            if not active:
                send_telegram("📭 <b>لا توجد صفقات مفتوحة حالياً.</b>")
            else:
                t_lines = [f"📂 <b>الصفقات المفتوحة حالياً ({len(active)})</b>\n"]
                for idx, tr in enumerate(active, 1):
                    b = tr["base"]
                    ex = tr.get("exchange", "Binance")
                    entry = float(tr["entry"])
                    cur_info = (
                        (gate_map or {}).get(b) if ex == "Gate.io"
                        else ((bybit_map or {}).get(b) if ex == "Bybit" else (binance_map or {}).get(b))
                    )
                    cur_p = cur_info["price"] if cur_info else entry
                    pnl = ((cur_p - entry) / entry) * 100.0
                    icon = "🟢" if pnl >= 0 else "🔴"
                    t_lines.append(
                        f"{idx}) <b>{b}/USDT ({ex})</b> {icon} <b>{pnl:+.2f}%</b>\n"
                        f"   • دخول: <code>{entry}</code> | حالي: <code>{cur_p}</code>\n"
                        f"   • TP1: <code>{tr['tp1']}</code> {'✅' if tr.get('tp1_hit') else ''} | TP2: <code>{tr['tp2']}</code> | SL: <code>{tr['sl']}</code>"
                    )
                send_telegram("\n".join(t_lines))
        elif cmd == "/reset":
            cap = state.get("capital_usd", DEFAULT_CAPITAL_USD)
            last_id = state.get("last_update_id", 0)
            fresh = default_state()
            fresh["capital_usd"] = cap
            fresh["last_update_id"] = last_id
            state.clear()
            state.update(fresh)
            send_telegram(f"🧹 <b>تم تصفير الذاكرة والصفقات القديمة بنجاح.</b>\nرأس المال المحفوظ: <b>{cap:,.0f}$</b>.")
        elif cmd == "/capital":
            if len(parts) >= 2:
                try:
                    new_cap = float(parts[1].replace("$", "").replace(",", ""))
                    if new_cap >= 50:
                        state["capital_usd"] = new_cap
                        risk_usd = new_cap * (state.get("risk_pct", RISK_PER_TRADE_PCT) / 100.0)
                        send_telegram(f"💰 <b>تم تحديث رأس المال بنجاح:</b> {new_cap:,.0f}$\n🛡️ الحد الأقصى للمخاطرة بالصفقة ({state.get('risk_pct', RISK_PER_TRADE_PCT)}%): <b>{risk_usd:,.1f}$</b>")
                except ValueError:
                    send_telegram("⚠️ اكتب الرقم بشكل صحيح مثل: <code>/capital 6000</code>")
            else:
                send_telegram(f"💰 رأس المال الحالي: <b>{state.get('capital_usd', DEFAULT_CAPITAL_USD):,.0f}$</b>\nلتغييره أرسل: <code>/capital 6000</code>")
        elif cmd == "/status":
            t = state.get("tuning", DEFAULT_TUNING)
            rules_txt = "\n".join([f"• {html.escape(r)}" for r in state.get("self_rules", [])[-3:]]) or "لا توجد قواعد مضافة بعد."
            send_telegram(
                f"🧠 <b>حالة القناص الثلاثي V9 (Binance + Gate + Bybit)</b>\n"
                f"• الحالة: {'⏸️ متوقف مؤقتاً' if state.get('paused') else '🟢 نشط ويعمل'}\n"
                f"• رأس المال: <b>{state.get('capital_usd', DEFAULT_CAPITAL_USD):,.0f}$</b> | المخاطرة: <b>{state.get('risk_pct', RISK_PER_TRADE_PCT)}%</b>\n"
                f"• الصفقات المفتوحة: <b>{len(state.get('active_trades', []))}</b> | المحظورة 24س: <b>{len(state.get('loss_blacklist', {}))}</b>\n"
                f"⚙️ <b>معايير الفلترة الذاتية:</b>\n"
                f"• شراء الحيتان (عادي / دفاعي): <b>{t['min_whale_buy_normal']:.0f}%</b> / <b>{t['min_whale_buy_defensive']:.0f}%</b>\n"
                f"• سقف RSI: <b>{t['max_rsi']:.0f}</b> | التقييم الفني: <b>{t.get('min_tech_score', 55)}/100</b> | R:R: <b>{t['min_rr_ratio']:.1f}</b>\n"
                f"📜 <b>أحدث القواعد الذاتية:</b>\n{rules_txt}"
            )


def get_market_regime():
    btc_24h, btc_1h, btc_price, fng_val, fng_label = 0.0, 0.0, 0.0, 50, "Neutral"
    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/ticker/24hr", params={"symbol": "BTCUSDT"}, timeout=10)
        if r.ok:
            d = r.json()
            btc_24h, btc_price = float(d.get("priceChangePercent", 0)), float(d.get("lastPrice", 0))
    except Exception:
        pass
    if btc_price == 0:
        data = bybit_get("/v5/market/tickers", params={"category": "spot", "symbol": "BTCUSDT"}, timeout=10)
        if data:
            lst = data.get("result", {}).get("list", [])
            if lst:
                btc_price = float(lst[0].get("lastPrice", 0))
                btc_24h = float(lst[0].get("price24hPcnt", 0)) * 100.0
    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": "BTCUSDT", "interval": "1h", "limit": 2}, timeout=10)
        if r.ok and len(r.json()) >= 2:
            kl = r.json()
            open_1h, close_1h = float(kl[-1][1]), float(kl[-1][4])
            if open_1h > 0:
                btc_1h = ((close_1h - open_1h) / open_1h) * 100.0
    except Exception:
        pass
    try:
        r = SESSION.get("https://api.alternative.me/fng/?limit=1", timeout=8)
        if r.ok:
            item = r.json()["data"][0]
            fng_val, fng_label = int(item.get("value", 50)), item.get("value_classification", "Neutral")
    except Exception:
        pass

    return {
        "btc_price": btc_price,
        "btc_24h": btc_24h,
        "btc_1h": btc_1h,
        "fng_val": fng_val,
        "fng_label": fng_label,
        "defensive": (fng_val <= 25) or (btc_24h <= -2.5) or (btc_1h <= -0.7),
        "panic_brake": btc_1h <= -1.2,
    }


def is_valid_base(base):
    if not base or base in STABLE_BASES:
        return False
    return not any(base.endswith(suf) and len(base) > len(suf) + 1 for suf in LEVERAGED_SUFFIXES)


def fetch_all_tickers():
    binance_map, gate_map, bybit_map = {}, {}, {}

    # 1. Binance Spot
    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/ticker/24hr", timeout=15)
        if r.ok:
            for item in r.json():
                sym = item.get("symbol", "")
                if sym.endswith("USDT"):
                    base = sym[:-4]
                    vol, price = float(item.get("quoteVolume", 0)), float(item.get("lastPrice", 0))
                    if is_valid_base(base) and price > 0 and vol >= MIN_VOLUME_USD:
                        binance_map[base] = {
                            "symbol": sym,
                            "price": price,
                            "chg_24h": float(item.get("priceChangePercent", 0)),
                            "vol_usd": vol
                        }
    except Exception as e:
        log.warning(f"تعذر جلب Binance: {e}")

    # 2. Gate.io Spot
    try:
        r = SESSION.get(f"{GATE_API}/spot/tickers", timeout=15)
        if r.ok:
            for item in r.json():
                pair = item.get("currency_pair", "")
                if pair.endswith("_USDT"):
                    base = pair[:-5]
                    vol, price = float(item.get("quote_volume", 0)), float(item.get("last", 0))
                    if is_valid_base(base) and price > 0 and vol >= MIN_VOLUME_USD:
                        gate_map[base] = {
                            "pair": pair,
                            "price": price,
                            "chg_24h": float(item.get("change_percentage", 0)),
                            "vol_usd": vol
                        }
    except Exception as e:
        log.warning(f"تعذر جلب Gate.io: {e}")

    # 3. Bybit Spot (بنفس آلية المنصات الأخرى عبر النطاقات البديلة الرسمية)
    data = bybit_get("/v5/market/tickers", params={"category": "spot"}, timeout=15)
    if data:
        for item in data.get("result", {}).get("list", []):
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                base = sym[:-4]
                vol, price = float(item.get("turnover24h", 0)), float(item.get("lastPrice", 0))
                if is_valid_base(base) and price > 0 and vol >= MIN_VOLUME_USD:
                    bybit_map[base] = {
                        "symbol": sym,
                        "price": price,
                        "chg_24h": float(item.get("price24hPcnt", 0)) * 100.0,
                        "vol_usd": vol
                    }
    else:
        log.warning("تعذر جلب Bybit من جميع النطاقات.")

    return binance_map, gate_map, bybit_map


def fetch_funding_rates_map():
    """جلب معدلات التمويل من العقود الآجلة لاكتشاف تكدس الشراء المفرط."""
    funding_map = {}
    try:
        r = SESSION.get(f"{BINANCE_FAPI}/fapi/v1/premiumIndex", timeout=10)
        if r.ok:
            for item in r.json():
                sym = item.get("symbol", "")
                if sym.endswith("USDT"):
                    base = sym[:-4]
                    rate_pct = float(item.get("lastFundingRate", 0)) * 100.0
                    funding_map[base] = round(rate_pct, 4)
    except Exception:
        pass
    return funding_map


def calc_ema_series(values, period):
    if len(values) < period:
        return []
    k = 2.0 / (period + 1.0)
    ema = [sum(values[:period]) / period]
    for price in values[period:]:
        ema.append(price * k + ema[-1] * (1.0 - k))
    return ema


def calc_wilder_rsi(closes, period=14):
    if len(closes) <= period:
        return 50.0
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(d, 0.0) for d in deltas]
    losses = [max(-d, 0.0) for d in deltas]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    return 100.0 if avg_loss == 0 else 100.0 - (100.0 / (1.0 + (avg_gain / avg_loss)))


def calc_full_indicators(closes, highs, lows, vols, btc_chg_24h=0.0, coin_chg_24h=0.0):
    if len(closes) < 55:
        return None
    closes, highs, lows, vols = closes[:-1], highs[:-1], lows[:-1], vols[:-1]
    last_close = closes[-1]
    if last_close <= 0:
        return None

    sum_4h = sum(vols[-4:])
    if sum_4h <= 0:
        return None
    vol_consistent = ((max(vols[-4:]) / sum_4h) * 100.0) <= 75.0
    avg_vol_20 = sum(vols[-21:-1]) / 20.0 if len(vols) >= 21 else (sum(vols) / len(vols))
    vol_spike_ratio = round(vols[-1] / avg_vol_20, 2) if avg_vol_20 > 0 else 1.0

    rsi = calc_wilder_rsi(closes, 14)

    trs = [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(-14, 0)
    ]
    atr_pct = ((sum(trs) / 14.0) / last_close) * 100.0

    ema20 = calc_ema_series(closes, 20)[-1]
    ema50 = calc_ema_series(closes, 50)[-1]
    dist_ema20_pct = ((last_close - ema20) / ema20) * 100.0

    if last_close > ema20 > ema50:
        ema_trend = "صاعد قوي (فوق EMA20 و EMA50)"
    elif last_close > ema20:
        ema_trend = "ارتداد صاعد (فوق EMA20)"
    elif last_close > ema50:
        ema_trend = "متماسك (فوق EMA50)"
    else:
        ema_trend = "هابط (تحت المتوسطات)"

    ema12_s = calc_ema_series(closes, 12)
    ema26_s = calc_ema_series(closes, 26)
    min_len = min(len(ema12_s), len(ema26_s))
    macd_s = [ema12_s[-min_len + i] - ema26_s[-min_len + i] for i in range(min_len)]
    sig_s = calc_ema_series(macd_s, 9)
    macd_val, signal_val = macd_s[-1], sig_s[-1]
    macd_hist = macd_val - signal_val
    prev_hist = (macd_s[-2] - sig_s[-2]) if len(sig_s) >= 2 else macd_hist
    macd_bullish = (macd_val > signal_val) or (macd_hist > prev_hist and macd_hist > -abs(last_close) * 0.001)

    bb_slice = closes[-20:]
    bb_mid = sum(bb_slice) / 20.0
    bb_std = (sum((x - bb_mid) ** 2 for x in bb_slice) / 20.0) ** 0.5
    bb_upper = bb_mid + (2.0 * bb_std)
    bb_lower = bb_mid - (2.0 * bb_std)
    bb_width = bb_upper - bb_lower
    bb_pos_pct = ((last_close - bb_lower) / bb_width) * 100.0 if bb_width > 0 else 50.0

    # القوة النسبية مقابل البيتكوين (Relative Strength)
    rs_vs_btc = round(coin_chg_24h - btc_chg_24h, 2)
    strong_vs_btc = (btc_chg_24h < -0.5 and coin_chg_24h > 1.0) or (rs_vs_btc >= 4.0)

    score = 0
    if last_close > ema20 > ema50:
        score += 28
    elif last_close > ema20:
        score += 18
    elif last_close > ema50:
        score += 10

    if macd_val > signal_val and macd_hist > prev_hist:
        score += 22
    elif macd_val > signal_val:
        score += 16
    elif macd_hist > prev_hist:
        score += 9

    if 42.0 <= rsi <= 66.0:
        score += 18
    elif 32.0 <= rsi < 42.0:
        score += 14
    elif 66.0 < rsi <= 72.0:
        score += 7

    if 15.0 <= bb_pos_pct <= 75.0:
        score += 12
    elif bb_pos_pct < 15.0:
        score += 8

    if vol_spike_ratio >= 1.3:
        score += 10
    elif vol_spike_ratio >= 1.0:
        score += 5

    if strong_vs_btc:
        score += 12

    if dist_ema20_pct > 6.0:
        score -= 15

    return {
        "rsi": round(rsi, 1),
        "atr_pct": round(atr_pct, 2),
        "vol_consistent": vol_consistent,
        "vol_spike_ratio": vol_spike_ratio,
        "ema20": format_price_smart(ema20),
        "ema50": format_price_smart(ema50),
        "dist_ema20_pct": round(dist_ema20_pct, 2),
        "ema_trend": ema_trend,
        "macd_bullish": macd_bullish,
        "macd_status": "إيجابي متصاعد" if (macd_val > signal_val and macd_hist > prev_hist) else ("إيجابي" if macd_val > signal_val else ("تحسن زخم" if macd_hist > prev_hist else "سلبي")),
        "bb_lower": format_price_smart(bb_lower),
        "bb_upper": format_price_smart(bb_upper),
        "bb_pos_pct": round(bb_pos_pct, 1),
        "rs_vs_btc": rs_vs_btc,
        "strong_vs_btc": strong_vs_btc,
        "tech_score": max(0, min(100, score)),
    }


def check_4h_trend(base, exchange):
    """تأكيد الفريم الأكبر (4H) للعملات المرشحة فقط."""
    try:
        closes = []
        if exchange == "Binance":
            r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": f"{base}USDT", "interval": "4h", "limit": 60}, timeout=8)
            if r.ok:
                closes = [float(k[4]) for k in r.json()][:-1]
        elif exchange == "Gate.io":
            r = SESSION.get(f"{GATE_API}/spot/candlesticks", params={"currency_pair": f"{base}_USDT", "interval": "4h", "limit": 60}, timeout=8)
            if r.ok:
                closes = [float(k[2]) for k in r.json()][:-1]
        elif exchange == "Bybit":
            data = bybit_get("/v5/market/kline", params={"category": "spot", "symbol": f"{base}USDT", "interval": "240", "limit": 60}, timeout=8)
            if data:
                lst = list(reversed(data.get("result", {}).get("list", [])))
                closes = [float(k[4]) for k in lst][:-1]

        if len(closes) >= 50:
            ema50_4h = calc_ema_series(closes, 50)[-1]
            rsi_4h = calc_wilder_rsi(closes, 14)
            above_ema50 = closes[-1] >= ema50_4h * 0.985
            status = "صاعد (فوق EMA50 4H)" if closes[-1] >= ema50_4h else ("قرب دعم EMA50 4H" if above_ema50 else "هابط (تحت EMA50 4H)")
            return {"trend_4h": status, "rsi_4h": round(rsi_4h, 1), "bullish_4h": above_ema50 and rsi_4h <= 74.0}
    except Exception:
        pass
    return {"trend_4h": "غير متاح", "rsi_4h": 50.0, "bullish_4h": True}


def analyze_on_binance(base, b_info, total_vol_m, platforms_str, btc_chg_24h):
    sym = b_info["symbol"]
    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": sym, "interval": "1h", "limit": 80}, timeout=10)
        if not r.ok:
            return None
        klines = r.json()
        ind = calc_full_indicators(
            [float(k[4]) for k in klines], [float(k[2]) for k in klines],
            [float(k[3]) for k in klines], [float(k[7]) for k in klines],
            btc_chg_24h, b_info["chg_24h"]
        )
        if not ind:
            return None
    except Exception:
        return None

    taker_buy_pct, whale_buys, whale_sells, largest_buy_usd = 50.0, 0, 0, 0.0
    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/trades", params={"symbol": sym, "limit": 100}, timeout=10)
        if r.ok:
            buy_vol, total_vol = 0.0, 0.0
            for t in r.json():
                usd = float(t["price"]) * float(t["qty"])
                total_vol += usd
                if not bool(t.get("isBuyerMaker")):
                    buy_vol += usd
                    if usd >= 5000:
                        whale_buys += 1
                    if usd > largest_buy_usd:
                        largest_buy_usd = usd
                elif usd >= 5000:
                    whale_sells += 1
            if total_vol > 0:
                taker_buy_pct = (buy_vol / total_vol) * 100.0
    except Exception:
        pass

    ob_support_pct, spread_pct = 50.0, 0.05
    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/depth", params={"symbol": sym, "limit": 20}, timeout=10)
        if r.ok:
            ob = r.json()
            bids, asks = ob.get("bids", []), ob.get("asks", [])
            if bids and asks:
                best_bid, best_ask = float(bids[0][0]), float(asks[0][0])
                if best_bid > 0:
                    spread_pct = ((best_ask - best_bid) / best_bid) * 100.0
            bids_usd = sum(float(p) * float(q) for p, q in bids)
            asks_usd = sum(float(p) * float(q) for p, q in asks)
            if (bids_usd + asks_usd) > 0:
                ob_support_pct = (bids_usd / (bids_usd + asks_usd)) * 100.0
    except Exception:
        pass

    res = {
        "base": base,
        "primary_exchange": "Binance",
        "platforms": platforms_str,
        "price": b_info["price"],
        "chg_24h": b_info["chg_24h"],
        "total_vol_m": total_vol_m,
        "taker_buy_pct": round(taker_buy_pct, 1),
        "whale_buys": whale_buys,
        "whale_sells": whale_sells,
        "largest_buy_usd": round(largest_buy_usd, 0),
        "ob_support_pct": round(ob_support_pct, 1),
        "spread_pct": round(spread_pct, 3),
    }
    res.update(ind)
    return res


def analyze_on_gate(base, g_info, total_vol_m, platforms_str, btc_chg_24h):
    pair = g_info["pair"]
    try:
        r = SESSION.get(f"{GATE_API}/spot/candlesticks", params={"currency_pair": pair, "interval": "1h", "limit": 80}, timeout=10)
        if not r.ok:
            return None
        klines = r.json()
        ind = calc_full_indicators(
            [float(k[2]) for k in klines], [float(k[3]) for k in klines],
            [float(k[4]) for k in klines], [float(k[1]) for k in klines],
            btc_chg_24h, g_info["chg_24h"]
        )
        if not ind:
            return None
    except Exception:
        return None

    taker_buy_pct, whale_buys, whale_sells, largest_buy_usd = 50.0, 0, 0, 0.0
    try:
        r = SESSION.get(f"{GATE_API}/spot/trades", params={"currency_pair": pair, "limit": 100}, timeout=10)
        if r.ok:
            buy_vol, total_vol = 0.0, 0.0
            for t in r.json():
                usd = float(t["price"]) * float(t["amount"])
                total_vol += usd
                if t.get("side") == "buy":
                    buy_vol += usd
                    if usd >= 3000:
                        whale_buys += 1
                    if usd > largest_buy_usd:
                        largest_buy_usd = usd
                elif usd >= 3000:
                    whale_sells += 1
            if total_vol > 0:
                taker_buy_pct = (buy_vol / total_vol) * 100.0
    except Exception:
        pass

    ob_support_pct, spread_pct = 50.0, 0.08
    try:
        r = SESSION.get(f"{GATE_API}/spot/order_book", params={"currency_pair": pair, "limit": 20}, timeout=10)
        if r.ok:
            ob = r.json()
            bids, asks = ob.get("bids", []), ob.get("asks", [])
            if bids and asks:
                best_bid, best_ask = float(bids[0][0]), float(asks[0][0])
                if best_bid > 0:
                    spread_pct = ((best_ask - best_bid) / best_bid) * 100.0
            bids_usd = sum(float(p) * float(q) for p, q in bids)
            asks_usd = sum(float(p) * float(q) for p, q in asks)
            if (bids_usd + asks_usd) > 0:
                ob_support_pct = (bids_usd / (bids_usd + asks_usd)) * 100.0
    except Exception:
        pass

    res = {
        "base": base,
        "primary_exchange": "Gate.io",
        "platforms": platforms_str,
        "price": g_info["price"],
        "chg_24h": g_info["chg_24h"],
        "total_vol_m": total_vol_m,
        "taker_buy_pct": round(taker_buy_pct, 1),
        "whale_buys": whale_buys,
        "whale_sells": whale_sells,
        "largest_buy_usd": round(largest_buy_usd, 0),
        "ob_support_pct": round(ob_support_pct, 1),
        "spread_pct": round(spread_pct, 3),
    }
    res.update(ind)
    return res


def analyze_on_bybit(base, y_info, total_vol_m, platforms_str, btc_chg_24h):
    sym = y_info["symbol"]
    data = bybit_get("/v5/market/kline", params={"category": "spot", "symbol": sym, "interval": "60", "limit": 80}, timeout=10)
    if not data:
        return None
    klines = list(reversed(data.get("result", {}).get("list", [])))
    ind = calc_full_indicators(
        [float(k[4]) for k in klines], [float(k[2]) for k in klines],
        [float(k[3]) for k in klines], [float(k[6]) for k in klines],
        btc_chg_24h, y_info["chg_24h"]
    )
    if not ind:
        return None

    taker_buy_pct, whale_buys, whale_sells, largest_buy_usd = 50.0, 0, 0, 0.0
    t_data = bybit_get("/v5/market/recent-trade", params={"category": "spot", "symbol": sym, "limit": 60}, timeout=10)
    if t_data:
        buy_vol, total_vol = 0.0, 0.0
        for t in t_data.get("result", {}).get("list", []):
            usd = float(t["price"]) * float(t["size"])
            total_vol += usd
            if t.get("side") == "Buy":
                buy_vol += usd
                if usd >= 4000:
                    whale_buys += 1
                if usd > largest_buy_usd:
                    largest_buy_usd = usd
            elif usd >= 4000:
                whale_sells += 1
        if total_vol > 0:
            taker_buy_pct = (buy_vol / total_vol) * 100.0

    ob_support_pct, spread_pct = 50.0, 0.06
    ob_data = bybit_get("/v5/market/orderbook", params={"category": "spot", "symbol": sym, "limit": 25}, timeout=10)
    if ob_data:
        ob = ob_data.get("result", {})
        bids, asks = ob.get("b", []), ob.get("a", [])
        if bids and asks:
            best_bid, best_ask = float(bids[0][0]), float(asks[0][0])
            if best_bid > 0:
                spread_pct = ((best_ask - best_bid) / best_bid) * 100.0
        bids_usd = sum(float(p) * float(q) for p, q in bids)
        asks_usd = sum(float(p) * float(q) for p, q in asks)
        if (bids_usd + asks_usd) > 0:
            ob_support_pct = (bids_usd / (bids_usd + asks_usd)) * 100.0

    res = {
        "base": base,
        "primary_exchange": "Bybit",
        "platforms": platforms_str,
        "price": y_info["price"],
        "chg_24h": y_info["chg_24h"],
        "total_vol_m": total_vol_m,
        "taker_buy_pct": round(taker_buy_pct, 1),
        "whale_buys": whale_buys,
        "whale_sells": whale_sells,
        "largest_buy_usd": round(largest_buy_usd, 0),
        "ob_support_pct": round(ob_support_pct, 1),
        "spread_pct": round(spread_pct, 3),
    }
    res.update(ind)
    return res


def analyze_coin_triple(base, b_info, g_info, y_info, btc_chg_24h):
    """يفحص العملة من المنصة الأعلى سيولة بين Binance و Gate.io و Bybit."""
    vols = []
    names = []
    if b_info:
        vols.append(("Binance", b_info["vol_usd"], b_info))
        names.append("Binance")
    if g_info:
        vols.append(("Gate.io", g_info["vol_usd"], g_info))
        names.append("Gate.io")
    if y_info:
        vols.append(("Bybit", y_info["vol_usd"], y_info))
        names.append("Bybit")

    if not vols:
        return None

    vols.sort(key=lambda x: x[1], reverse=True)
    total_vol_m = round(sum(v[1] for v in vols) / 1_000_000, 2)
    platforms_str = " + ".join(names)

    for exch_name, _, info in vols:
        if exch_name == "Binance":
            res = analyze_on_binance(base, info, total_vol_m, platforms_str, btc_chg_24h)
        elif exch_name == "Gate.io":
            res = analyze_on_gate(base, info, total_vol_m, platforms_str, btc_chg_24h)
        else:
            res = analyze_on_bybit(base, info, total_vol_m, platforms_str, btc_chg_24h)
        if res:
            return res
    return None


def check_live_whale_flow_triple(base, exchange):
    try:
        if exchange == "Gate.io":
            r = SESSION.get(f"{GATE_API}/spot/trades", params={"currency_pair": f"{base}_USDT", "limit": 80}, timeout=8)
            if r.ok:
                buy_vol, total_vol, whale_sells = 0.0, 0.0, 0
                for t in r.json():
                    usd = float(t["price"]) * float(t["amount"])
                    total_vol += usd
                    if t.get("side") == "buy":
                        buy_vol += usd
                    elif usd >= 3000:
                        whale_sells += 1
                if total_vol > 0:
                    return round((buy_vol / total_vol) * 100.0, 1), whale_sells
        elif exchange == "Bybit":
            data = bybit_get("/v5/market/recent-trade", params={"category": "spot", "symbol": f"{base}USDT", "limit": 60}, timeout=8)
            if data:
                buy_vol, total_vol, whale_sells = 0.0, 0.0, 0
                for t in data.get("result", {}).get("list", []):
                    usd = float(t["price"]) * float(t["size"])
                    total_vol += usd
                    if t.get("side") == "Buy":
                        buy_vol += usd
                    elif usd >= 4000:
                        whale_sells += 1
                if total_vol > 0:
                    return round((buy_vol / total_vol) * 100.0, 1), whale_sells
        else:
            r = SESSION.get(f"{BINANCE_API}/api/v3/trades", params={"symbol": f"{base}USDT", "limit": 80}, timeout=8)
            if r.ok:
                buy_vol, total_vol, whale_sells = 0.0, 0.0, 0
                for t in r.json():
                    usd = float(t["price"]) * float(t["qty"])
                    total_vol += usd
                    if not bool(t.get("isBuyerMaker")):
                        buy_vol += usd
                    elif usd >= 5000:
                        whale_sells += 1
                if total_vol > 0:
                    return round((buy_vol / total_vol) * 100.0, 1), whale_sells
    except Exception:
        pass
    return None


def monitor_active_trades(state, binance_map, gate_map, bybit_map):
    active = state.get("active_trades", [])
    if not active:
        return
    now_ts = int(time.time())
    updates, still_active = [], []

    for tr in active:
        base = tr["base"]
        exch = tr.get("exchange", "Binance")
        info = gate_map.get(base) if exch == "Gate.io" else (bybit_map.get(base) if exch == "Bybit" else binance_map.get(base))
        if not info:
            still_active.append(tr)
            continue

        cur = info["price"]
        entry, tp1, tp2, sl = float(tr["entry"]), float(tr["tp1"]), float(tr["tp2"]), float(tr["sl"])
        pnl_pct = ((cur - entry) / entry) * 100.0

        if cur <= sl:
            outcome = "WIN_PROTECTED" if tr.get("tp1_hit") else "LOSS"
            updates.append(
                f"🛑 <b>إغلاق صفقة {base}/USDT ({exch})</b> ({'ربح مؤمّن' if tr.get('tp1_hit') else 'وقف خسارة'})\n"
                f"• الدخول: <code>{entry}</code> ← الخروج: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>)"
            )
            if outcome == "LOSS":
                state.setdefault("loss_blacklist", {})[base] = now_ts + LOSS_BLACKLIST_SECONDS
            record_trade_outcome(state, tr, outcome, pnl_pct)
            continue

        if cur >= tp2:
            updates.append(
                f"🏆 <b>تحقق الهدف الثاني (TP2) — {base}/USDT ({exch})!</b>\n"
                f"• الدخول: <code>{entry}</code> ← الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>)"
            )
            record_trade_outcome(state, tr, "WIN_TP2", pnl_pct)
            continue

        if cur >= tp1 and not tr.get("tp1_hit"):
            tr["tp1_hit"] = True
            tr["sl"] = entry
            updates.append(
                f"🎯 <b>تحقق الهدف الأول (TP1) — {base}/USDT ({exch})</b>\n"
                f"• الدخول: <code>{entry}</code> ← الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>)\n"
                f"• 🛡️ تم رفع وقف الخسارة تلقائياً لنقطة الدخول (<code>{entry}</code>)."
            )
        elif tr.get("tp1_hit"):
            new_sl = format_price_smart(cur * 0.988)
            if new_sl > sl:
                tr["sl"] = new_sl
                updates.append(
                    f"📈 <b>رفع وقف الخسارة لحجز الأرباح — {base}/USDT ({exch})</b>\n"
                    f"• السعر الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>) — الوقف الجديد: <code>{new_sl}</code>"
                )

        if not tr.get("whale_warned"):
            flow = check_live_whale_flow_triple(base, exch)
            if flow and flow[0] < 32.0 and flow[1] >= 2:
                tr["whale_warned"] = True
                updates.append(
                    f"🐋 <b>تحذير تصريف حيتان مفاجئ — {base}/USDT ({exch})!</b>\n"
                    f"• هبط الشراء الفوري إلى <b>{flow[0]}%</b> مع <b>{flow[1]}</b> أوامر بيع حيتان!\n"
                    f"• السعر الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>) — يُنصح بالخروج المبكر لحماية رأس المال."
                )

        still_active.append(tr)

    state["active_trades"] = still_active
    if updates:
        send_telegram(f"📡 <b>تحديث الرادار الحي للصفقات المفتوحة ({len(updates)})</b>\n\n" + "\n\n".join(updates))


def record_trade_outcome(state, trade, outcome, pnl_pct):
    strat = trade.get("strategy", "Sniper General")
    stats = state.setdefault("strategy_stats", {}).setdefault(strat, {"wins": 0, "losses": 0})
    stats["wins" if outcome.startswith("WIN") else "losses"] += 1
    closed = state.setdefault("past_decisions", [])
    closed.append({
        "base": trade["base"],
        "exchange": trade.get("exchange", "Binance"),
        "strategy": strat,
        "outcome": outcome,
        "pnl_pct": round(pnl_pct, 2),
        "closed_at": datetime.now(CAIRO_TZ).strftime("%Y-%m-%d %H:%M"),
        "evaluated": False
    })
    state["past_decisions"] = closed[-40:]


def send_daily_scorecard_if_due(state):
    now_cairo = datetime.now(CAIRO_TZ)
    today_str = now_cairo.strftime("%Y-%m-%d")
    if now_cairo.hour < 23 or state.get("last_daily_report_date") == today_str:
        return
    todays = [d for d in state.get("past_decisions", []) if str(d.get("closed_at", "")).startswith(today_str)]
    state["last_daily_report_date"] = today_str
    if not todays:
        return
    wins = sum(1 for d in todays if str(d.get("outcome", "")).startswith("WIN"))
    net_pnl = sum(float(d.get("pnl_pct", 0)) for d in todays)
    send_telegram(
        f"📊 <b>التقرير اليومي لأداء القناص الثلاثي V9 ({today_str})</b>\n\n"
        f"• الصفقات المغلقة اليوم: <b>{len(todays)}</b>\n"
        f"• صفقات رابحة: <b>{wins}</b> ✅ | خاسرة: <b>{len(todays) - wins}</b> 🛑\n"
        f"• نسبة النجاح: <b>{(wins / len(todays)) * 100.0:.0f}%</b>\n"
        f"• صافي الحركة السعرية: <b>{net_pnl:+.2f}%</b>\n"
        f"• الصفقات المفتوحة حالياً: <b>{len(state.get('active_trades', []))}</b>"
    )


def call_gemini(prompt):
    global GEMINI_CALL_COUNT
    if not GEMINI_API_KEY:
        return None
    models_to_try = [m for m in ([GEMINI_MODEL] + GEMINI_FALLBACK_MODELS) if m and m not in IGNORED_MODELS]
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.25, "responseMimeType": "application/json"}
    }
    for model in dict.fromkeys(models_to_try):
        try:
            GEMINI_CALL_COUNT += 1
            r = SESSION.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={GEMINI_API_KEY}",
                json=payload,
                timeout=35
            )
            if r.ok:
                return json.loads(r.json()["candidates"][0]["content"]["parts"][0]["text"])
        except Exception:
            pass
    return None


def calculate_position_size(capital_usd, risk_pct, entry, sl):
    risk_usd = capital_usd * (risk_pct / 100.0)
    sl_dist_pct = max(abs((entry - sl) / entry) if entry > 0 else 0.03, 0.005)
    return round(min(risk_usd / sl_dist_pct, capital_usd * (MAX_POSITION_PCT / 100.0)), 0), round(risk_usd, 1)


def run_self_evolving_brain(state, regime, candidates):
    tuning = state.get("tuning", DEFAULT_TUNING)
    unevaluated = [d for d in state.get("past_decisions", []) if not d.get("evaluated")]
    if not candidates and not unevaluated:
        return []

    prompt = f"""
أنت العقل المدبر لنظام تداول كريبتو متكامل يمسح منصات Binance و Gate.io و Bybit معاً (Sniper Pro Ultra V9).
تم تزويدك بقراءات شاملة لكل عملة مرشحة:
- `tech_score` (0-100)، `ema20`، `ema50`، `ema_trend`، `macd_status`، `bb_lower`، `bb_upper`، `bb_pos_pct`.
- `trend_4h` و `rsi_4h`: اتجاه الفريم الأكبر (4 ساعات).
- `rs_vs_btc` و `strong_vs_btc`: تفوق العملة النسبي مقارنة بالبيتكوين.
- `funding_rate_pct`: معدل التمويل في العقود الآجلة.
- `spread_pct`: الفارق السعري الفوري في دفتر الأوامر.

المطلوب:
1. راجع الصفقات المنتهية حديثاً وحدّث المعايير إذا لزم الأمر (سقف min_whale_buy_defensive لا يتجاوز 78%).
2. اختر الصفقات التي تتوافق فيها المؤشرات الفنية (1H + 4H) مع سيولة الحيتان. استخدم `ema20` أو `bb_lower` كمرجع ذكي لوضع وقف الخسارة (`sl`).
3. اقبل قناعة 8/10 فأعلى بشرط ألا تقل نسبة العائد للمخاطرة عن {tuning['min_rr_ratio']}.

حالة السوق: BTC {regime['btc_price']}$ (24س: {regime['btc_24h']:+.2f}% | 1س: {regime['btc_1h']:+.2f}%) | الخوف والطمع: {regime['fng_val']} | دفاعي: {regime['defensive']}
المعايير الحالية: {json.dumps(tuning, ensure_ascii=False)}
إحصائيات الاستراتيجيات: {json.dumps(state.get('strategy_stats', {}), ensure_ascii=False)}
الصفقات المنتهية للمراجعة: {json.dumps(unevaluated, ensure_ascii=False)}
قواعدك الذاتية: {json.dumps(state.get('self_rules', []), ensure_ascii=False)}
العملات المرشحة: {json.dumps(candidates, ensure_ascii=False)}

أرجع JSON بهذه البنية الدقيقة فقط:
{{
  "evolution": {{
    "lesson_learned": "جملة قصيرة",
    "updated_tuning": {{"min_whale_buy_normal": 60.0, "min_whale_buy_defensive": 72.0, "max_rsi": 72.0, "min_rr_ratio": 1.6, "min_tech_score": 55}},
    "new_self_rules": ["قائمة القواعد المحدثة"]
  }},
  "signals": [
    {{"base": "XRP", "confidence": 9, "risk_level": "خطر منخفض", "strategy": "MTF EMA + MACD Confluence", "entry_low": 0.0, "entry_high": 0.0, "tp1": 0.0, "tp2": 0.0, "sl": 0.0, "whale_read": "قراءة المحافظ والتمويل", "tech_read": "قراءة فريم 1H و 4H", "risk_note": "تحذير مخاطر"}}
  ]
}}
"""
    res = call_gemini(prompt)
    if not isinstance(res, dict):
        return []

    evo = res.get("evolution") or {}
    if isinstance(evo, dict):
        if evo.get("lesson_learned"):
            state["ai_notes"] = str(evo["lesson_learned"])[:300]
        upd_t = evo.get("updated_tuning")
        if isinstance(upd_t, dict):
            state["tuning"]["min_whale_buy_normal"] = max(55.0, min(72.0, float(upd_t.get("min_whale_buy_normal", tuning["min_whale_buy_normal"]))))
            state["tuning"]["min_whale_buy_defensive"] = max(65.0, min(78.0, float(upd_t.get("min_whale_buy_defensive", tuning["min_whale_buy_defensive"]))))
            state["tuning"]["max_rsi"] = max(65.0, min(76.0, float(upd_t.get("max_rsi", tuning["max_rsi"]))))
            state["tuning"]["min_rr_ratio"] = max(1.4, min(2.8, float(upd_t.get("min_rr_ratio", tuning["min_rr_ratio"]))))
            state["tuning"]["min_tech_score"] = max(45, min(75, int(upd_t.get("min_tech_score", tuning.get("min_tech_score", 55)))))
        if isinstance(evo.get("new_self_rules"), list) and evo["new_self_rules"]:
            state["self_rules"] = [str(r)[:180] for r in evo["new_self_rules"][:6]]

    for d in state.get("past_decisions", []):
        d["evaluated"] = True
    return res.get("signals") or []


def main():
    start_t = time.time()
    log.info("تشغيل القناص الثلاثي الشامل (Binance + Gate.io + Bybit) - Sniper V9 Ultra")
    state = load_state()

    regime = get_market_regime()
    binance_map, gate_map, bybit_map = fetch_all_tickers()
    process_telegram_commands(state, binance_map, gate_map, bybit_map)

    now_ts = int(time.time())
    state["loss_blacklist"] = {k: v for k, v in state.get("loss_blacklist", {}).items() if int(v) > now_ts}

    monitor_active_trades(state, binance_map, gate_map, bybit_map)
    send_daily_scorecard_if_due(state)

    log.info(f"BTC: {regime['btc_price']:,.0f}$ (24س: {regime['btc_24h']:+.2f}% | 1س: {regime['btc_1h']:+.2f}%) | الخوف والطمع: {regime['fng_val']} | دفاعي: {regime['defensive']}")
    log.info(f"العملات النشطة — Binance: {len(binance_map)} | Gate.io: {len(gate_map)} | Bybit: {len(bybit_map)}")

    if state.get("paused") or regime["panic_brake"] or len(state.get("active_trades", [])) >= MAX_ACTIVE_TRADES:
        save_state(state)
        return

    all_bases = set(binance_map.keys()) | set(gate_map.keys()) | set(bybit_map.keys())
    active_bases = {t["base"] for t in state.get("active_trades", [])}
    blacklist, last_sig = state.get("loss_blacklist", {}), state.get("last_signal_time", {})

    eligible = []
    for b in all_bases:
        if b in active_bases or b in blacklist or (now_ts - int(last_sig.get(b, 0))) < COOLDOWN_SECONDS:
            continue
        b_i, g_i, y_i = binance_map.get(b), gate_map.get(b), bybit_map.get(b)
        ref = b_i or y_i or g_i
        chg = ref["chg_24h"]
        if -8.0 <= chg <= 28.0:
            tot_vol = (b_i["vol_usd"] if b_i else 0.0) + (g_i["vol_usd"] if g_i else 0.0) + (y_i["vol_usd"] if y_i else 0.0)
            eligible.append((b, tot_vol))

    eligible.sort(key=lambda x: x[1], reverse=True)
    top_mixed = [b for b, _ in eligible[:22]]
    alt_only = [b for b, _ in eligible if b not in binance_map][:8]
    scan_batch = list(dict.fromkeys(top_mixed + alt_only))

    tuning = state.get("tuning", DEFAULT_TUNING)
    req_whale = tuning["min_whale_buy_defensive"] if regime["defensive"] else tuning["min_whale_buy_normal"]
    max_rsi = tuning["max_rsi"]
    min_tech = tuning.get("min_tech_score", 55)

    funding_map = fetch_funding_rates_map()
    all_analyzed = []
    candidates = []

    with ThreadPoolExecutor(max_workers=14) as ex:
        for res in ex.map(
            lambda b: analyze_coin_triple(b, binance_map.get(b), gate_map.get(b), bybit_map.get(b), regime["btc_24h"]),
            scan_batch
        ):
            if not res:
                continue
            f_rate = funding_map.get(res["base"], 0.01)
            res["funding_rate_pct"] = f_rate
            all_analyzed.append(res)

            if (
                res["taker_buy_pct"] >= req_whale
                and res["rsi"] <= max_rsi
                and res["vol_consistent"]
                and res["whale_buys"] >= res["whale_sells"]
                and res["tech_score"] >= min_tech
                and res["macd_bullish"]
                and res["spread_pct"] <= MAX_SPREAD_PCT
                and f_rate <= MAX_FUNDING_RATE_PCT
            ):
                candidates.append(res)

    candidates.sort(key=lambda x: (x["tech_score"], x["taker_buy_pct"]), reverse=True)
    top_candidates = candidates[:6]

    # فحص فريم 4 ساعات لأفضل 6 مرشحين فقط لتسريع الدورة
    confirmed_candidates = []
    for c in top_candidates:
        mtf = check_4h_trend(c["base"], c["primary_exchange"])
        c.update(mtf)
        if mtf["bullish_4h"]:
            confirmed_candidates.append(c)

    log.info(f"اجتازت فلاتر 1H + 4H + Spread + Funding + الحيتان (≥{req_whale:.0f}%): {len(confirmed_candidates)} عملة من أصل {len(scan_batch)}.")

    # تنفيذ تقرير الفحص الفوري إذا طلبه المستخدم بأمر /scan
    if state.get("force_scan_report"):
        state["force_scan_report"] = False
        all_analyzed.sort(key=lambda x: (x["tech_score"], x["taker_buy_pct"]), reverse=True)
        top_watch = all_analyzed[:3]
        if top_watch:
            w_lines = ["🔎 <b>تقرير الفحص الفوري — أقوى 3 عملات تحت المراقبة الآن:</b>\n"]
            for i, w in enumerate(top_watch, 1):
                w_lines.append(
                    f"{i}) <b>{w['base']}/USDT ({w['primary_exchange']})</b> — التقييم الفني: <b>{w['tech_score']}/100</b>\n"
                    f"   • السعر: <code>{w['price']}</code> ({w['chg_24h']:+.1f}%) | حيتان: <b>{w['taker_buy_pct']}%</b>\n"
                    f"   • RSI: <b>{w['rsi']}</b> | MACD: <b>{w['macd_status']}</b> | سبريد: <b>{w['spread_pct']}%</b>"
                )
            send_telegram("\n".join(w_lines))

    signals = run_self_evolving_brain(state, regime, confirmed_candidates)
    min_conf = 8
    max_picks = 2 if regime["defensive"] else 3
    valid_signals, cand_map = [], {c["base"]: c for c in confirmed_candidates}

    for sig in signals:
        base = str(sig.get("base", "")).upper().strip()
        if base in cand_map and int(sig.get("confidence", 0)) >= min_conf:
            entry_high = float(sig.get("entry_high", 0))
            tp1 = float(sig.get("tp1", 0))
            tp2 = float(sig.get("tp2", 0))
            sl = float(sig.get("sl", 0))
            risk = entry_high - sl
            reward = tp1 - entry_high
            rr_ratio = (reward / risk) if risk > 0 else 0.0

            if sl < entry_high < tp1 < tp2 and rr_ratio >= tuning["min_rr_ratio"]:
                valid_signals.append((sig, cand_map[base]))
                if len(valid_signals) >= max_picks:
                    break

    if valid_signals:
        cap, risk_pct = float(state.get("capital_usd", DEFAULT_CAPITAL_USD)), float(state.get("risk_pct", RISK_PER_TRADE_PCT))
        mode_txt = "🛡️ وضع دفاعي (تأكيد 1H+4H)" if regime["defensive"] else "⚡ وضع القناص الثلاثي النشط"
        lines = [
            f"🎯 <b>رادار المنصات الثلاث (Binance + Gate + Bybit) V9 — أقوى ({len(valid_signals)}) فرص</b>",
            f"🧭 الحالة: <b>{mode_txt}</b> | الخوف والطمع: <b>{regime['fng_val']}</b>",
            f"₿ البيتكوين: <b>{regime['btc_price']:,.0f}$</b> (24س: {regime['btc_24h']:+.2f}% | 1س: {regime['btc_1h']:+.2f}%)",
            f"💰 رأس المال: <b>{cap:,.0f}$</b> | المخاطرة: <b>{risk_pct}%</b>\n",
        ]
        for idx, (sig, c) in enumerate(valid_signals, 1):
            base = c["base"]
            exch = c["primary_exchange"]
            entry_low = float(sig["entry_low"])
            entry_high = float(sig["entry_high"])
            tp1 = float(sig["tp1"])
            tp2 = float(sig["tp2"])
            sl = float(sig["sl"])
            pos_usd, risk_usd = calculate_position_size(cap, risk_pct, entry_high, sl)

            lines.append(
                f"<b>{idx}) 💎 {base}/USDT | ⭐ القناعة: {sig['confidence']}/10 | 📈 التقييم الفني: {c['tech_score']}/100</b>\n"
                f"🟢 {html.escape(str(sig.get('risk_level', 'صفقة قناص MTF')))}\n"
                f"💡 <b>الاستراتيجية:</b> {html.escape(str(sig.get('strategy', 'Sniper V9 Ultra')))}\n"
                f"🏦 <b>المنصة:</b> {c['platforms']} (الرصد من <b>{exch}</b>) | سيولة: <b>{c['total_vol_m']} مليون $</b> | سبريد: <b>{c['spread_pct']}%</b>\n"
                f"💵 <b>السعر:</b> <code>{c['price']}</code> (<b>{c['chg_24h']:+.1f}%</b> اليوم | مقابل BTC: <b>{c['rs_vs_btc']:+.1f}%</b>)\n"
                f"📐 <b>المؤشرات الفنية (1H + 4H):</b>\n"
                f"   • <b>فريم 4 ساعات:</b> {c['trend_4h']} (RSI 4H: <b>{c['rsi_4h']}</b>)\n"
                f"   • <b>فريم 1 ساعة:</b> {c['ema_trend']} (EMA20: <code>{c['ema20']}</code> | EMA50: <code>{c['ema50']}</code>)\n"
                f"   • <b>الزخم والسيولة:</b> RSI <b>{c['rsi']}</b> | MACD: <b>{c['macd_status']}</b> | فوليوم: <b>{c['vol_spike_ratio']}x</b>\n"
                f"   • <b>البولينجر باند:</b> موقع السعر <b>{c['bb_pos_pct']}%</b> (<code>{c['bb_lower']}</code> - <code>{c['bb_upper']}</code>)\n"
                f"🐋 <b>المحافظ والفيوتشر ({exch}):</b> شراء فوري <b>{c['taker_buy_pct']}%</b> | حيتان: {c['whale_buys']}/{c['whale_sells']} | تمويل: <b>{c['funding_rate_pct']:+.3f}%</b>\n"
                f"📊 <b>قراءة المؤشرات:</b> {html.escape(str(sig.get('tech_read', '')))}\n"
                f"🧠 <b>قراءة المحافظ:</b> {html.escape(str(sig.get('whale_read', '')))}\n"
                f"🎯 <b>الخطة:</b> دخول <code>{entry_low}</code> - <code>{entry_high}</code>\n"
                f"   • هدف 1: <code>{tp1}</code> (<b>+{((tp1 - entry_high) / entry_high) * 100.0:.1f}%</b>) | هدف 2: <code>{tp2}</code> (<b>+{((tp2 - entry_high) / entry_high) * 100.0:.1f}%</b>)\n"
                f"   • وقف خسارة: <code>{sl}</code> (<b>{((sl - entry_high) / entry_high) * 100.0:.1f}%</b>)\n"
                f"🧮 <b>حاسبة الدخول (لرأس مال {cap:,.0f}$):</b> ادخل بمبلغ <b>{pos_usd:,.0f}$</b> (أقصى خسارة عند SL = <b>{risk_usd:,.1f}$</b>)\n"
                f"⚠️ <b>ملاحظة المخاطر:</b> {html.escape(str(sig.get('risk_note', '')))}\n"
            )
            state["last_signal_time"][base] = now_ts
            state["active_trades"].append({
                "base": base,
                "exchange": exch,
                "strategy": str(sig.get("strategy", "Sniper V9 Ultra")),
                "entry": entry_high,
                "tp1": tp1,
                "tp2": tp2,
                "sl": sl,
                "tp1_hit": False,
                "whale_warned": False,
                "opened_at": datetime.now(CAIRO_TZ).strftime("%Y-%m-%d %H:%M")
            })
        send_telegram("\n".join(lines))

    log.info(f"انتهت الدورة V9 | طلبات Gemini: {GEMINI_CALL_COUNT} | إشارات مرسلة: {len(valid_signals)} | الوقت: {round(time.time() - start_t, 1)}ث")
    save_state(state)


if __name__ == "__main__":
    main()
