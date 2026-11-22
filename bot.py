# -*- coding: utf-8 -*-
import os
import csv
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
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.environ.get("STATE_FILE") or os.path.join(BASE_DIR, "state.json")
HISTORY_CSV_FILE = os.path.join(BASE_DIR, "signals_history.csv")

GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "").strip() or "gemini-3.1-flash-lite-preview"
GEMINI_FALLBACK_MODELS = ["gemini-3-flash-preview", "gemini-3.1-pro-preview", "gemini-2.5-flash"]
IGNORED_MODELS = {"gemini-2.0-flash", "gemini-1.5-flash", "gemini-1.5-pro"}


def clean_url(url):
    for ch in ("\u200b", "\u200c", "\u200d", "\u200e", "\u200f", "\ufeff"):
        url = url.replace(ch, "")
    return url.strip()


BINANCE_API = clean_url("https://data-api.binance.vision")
BINANCE_FAPI = clean_url("https://fapi.binance.com")
GATE_API = clean_url("https://api.gateio.ws/api/v4")
FNG_API = clean_url("https://api.alternative.me/fng/?limit=1")

DEFAULT_CAPITAL_USD = 5000.0
RISK_PER_TRADE_PCT = 1.0
MAX_POSITION_PCT = 20.0
MAX_TOTAL_EXPOSURE_PCT = 60.0
MIN_VOLUME_USD = 1_000_000
MAX_SCAN_COINS = 400
MAX_SPREAD_PCT = 0.20
MAX_FUNDING_RATE_PCT = 0.05
MAX_TP2_GAIN_PCT = 14.0
MIN_SL_DIST_PCT = 2.4
MAX_SL_DIST_PCT = 7.5
MAX_ACTIVE_TRADES = 6
MAX_NEW_PICKS_NORMAL = 2
MAX_NEW_PICKS_DEFENSIVE = 1
COOLDOWN_SECONDS = 6 * 3600
LOSS_BLACKLIST_SECONDS = 36 * 3600
STALE_TRADE_SECONDS = 48 * 3600
TUNING_COOLDOWN_SECONDS = 12 * 3600

DEFAULT_TUNING = {
    "min_whale_buy_normal": 53.5,
    "min_whale_buy_defensive": 57.5,
    "max_rsi": 62.0,                # منع الدخول في القمم والتشبع الشرائي
    "min_rr_ratio": 1.35,
    "min_tech_score": 62,
    "min_adx": 19.0,
    "min_mfi": 48.0,
}

CAIRO_TZ = timezone(timedelta(hours=2))
STABLE_BASES = {
    "USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDP", "USDE", "USD1",
    "RWUSD", "USD0", "USDD", "PYUSD", "RLUSD", "GUSD", "FRAX", "LUSD", "CRVUSD",
    "EUR", "EURI", "AEUR", "PAXG", "XAUT", "WBTC", "WETH", "BETH", "WBETH"
}
LEVERAGED_SUFFIXES = ("UP", "DOWN", "BULL", "BEAR", "3L", "3S", "5L", "5S")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
log = logging.getLogger("SniperV17")

SESSION = requests.Session()
SESSION.trust_env = False
SESSION.mount("https://", HTTPAdapter(pool_connections=50, pool_maxsize=50, max_retries=2))
SESSION.mount("http://", HTTPAdapter(pool_connections=10, pool_maxsize=10, max_retries=2))
SESSION.headers.update({"User-Agent": "SniperProMaxV17SmartWave/1.0"})
GEMINI_CALL_COUNT = 0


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
        "version": "V17_SMART_WAVE",
        "paused": False,
        "force_scan_report": False,
        "capital_usd": DEFAULT_CAPITAL_USD,
        "risk_pct": RISK_PER_TRADE_PCT,
        "last_update_id": 0,
        "last_daily_report_date": "",
        "last_gemini_alert_ts": 0,
        "last_signal_created_ts": int(time.time()),
        "last_tuning_ts": 0,
        "last_signal_time": {},
        "loss_blacklist": {},
        "tuning": dict(DEFAULT_TUNING),
        "strategy_stats": {},
        "exchange_stats": {"Binance": {"wins": 0, "losses": 0}, "Gate.io": {"wins": 0, "losses": 0}},
        "learning_log": [
            "ترقية النظام إلى Sniper V17 Smart Wave: منع الدخول عند القمم + ركوب الموجة الصاعدة بلا سقف إغلاق ثابت."
        ],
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
                is_old_version = data.get("version") != "V17_SMART_WAVE"
                for k, v in data.items():
                    if k == "tuning":
                        if is_old_version:
                            base["tuning"] = dict(DEFAULT_TUNING)
                        elif isinstance(v, dict):
                            base["tuning"].update(v)
                    else:
                        base[k] = v
                base["version"] = "V17_SMART_WAVE"
                base["tuning"]["min_whale_buy_normal"] = max(51.5, min(float(base["tuning"].get("min_whale_buy_normal", 53.5)), 58.0))
                base["tuning"]["min_whale_buy_defensive"] = max(55.0, min(float(base["tuning"].get("min_whale_buy_defensive", 57.5)), 64.0))
                base["tuning"]["max_rsi"] = max(58.0, min(float(base["tuning"].get("max_rsi", 62.0)), 65.0))
                base["tuning"]["min_tech_score"] = max(58, min(int(base["tuning"].get("min_tech_score", 62)), 70))
                base["tuning"]["min_adx"] = max(17.0, min(float(base["tuning"].get("min_adx", 19.0)), 24.0))
                base["tuning"]["min_mfi"] = max(45.0, min(float(base["tuning"].get("min_mfi", 48.0)), 55.0))
                base["tuning"]["min_rr_ratio"] = max(1.25, min(float(base["tuning"].get("min_rr_ratio", 1.35)), 1.60))
        except Exception as e:
            log.warning(f"تعذر قراءة الذاكرة ({type(e).__name__}: {e})")
    return base


def save_state(state):
    tmp_file = f"{STATE_FILE}.tmp"
    try:
        with open(tmp_file, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
        os.replace(tmp_file, STATE_FILE)
    except Exception as e:
        log.error(f"فشل حفظ الذاكرة ({type(e).__name__}: {e})")


def append_csv_history(row_dict):
    fieldnames = [
        "timestamp", "event", "base", "exchange", "strategy", "confidence",
        "tech_score", "adx", "mfi", "rsi", "taker_buy_pct",
        "entry", "tp1", "tp2", "sl_initial", "sl_final", "tp1_hit", "outcome", "pnl_pct"
    ]
    try:
        file_exists = os.path.exists(HISTORY_CSV_FILE)
        with open(HISTORY_CSV_FILE, "a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            if not file_exists:
                writer.writeheader()
            writer.writerow({k: row_dict.get(k, "") for k in fieldnames})
    except Exception as e:
        log.warning(f"تعذر التدوين في CSV ({type(e).__name__}: {e})")


def build_stats_report(state):
    closed_rows = []
    if os.path.exists(HISTORY_CSV_FILE):
        try:
            with open(HISTORY_CSV_FILE, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row.get("event") == "CLOSE" and row.get("pnl_pct") not in (None, ""):
                        closed_rows.append({
                            "base": row.get("base", ""),
                            "exchange": row.get("exchange", "Binance"),
                            "strategy": row.get("strategy", "Sniper General"),
                            "pnl_pct": float(row.get("pnl_pct", 0.0)),
                            "outcome": row.get("outcome", ""),
                        })
        except Exception as e:
            log.warning(f"تعذر قراءة CSV للإحصائيات ({type(e).__name__})")

    if not closed_rows:
        for d in state.get("past_decisions", []):
            closed_rows.append({
                "base": d.get("base", ""),
                "exchange": d.get("exchange", "Binance"),
                "strategy": d.get("strategy", "Sniper General"),
                "pnl_pct": float(d.get("pnl_pct", 0.0)),
                "outcome": d.get("outcome", ""),
            })

    if not closed_rows:
        return (
            "📊 <b>إحصائيات الأداء (Sniper V17 Smart Wave)</b>\n\n"
            "لا توجد صفقات مغلقة مسجّلة حتى الآن.\n"
            f"• الصفقات المفتوحة حالياً: <b>{len(state.get('active_trades', []))}</b>"
        )

    total = len(closed_rows)
    wins = [r for r in closed_rows if r["pnl_pct"] > 0.0]
    losses = [r for r in closed_rows if r["pnl_pct"] < 0.0]
    evens = total - len(wins) - len(losses)
    counted = len(wins) + len(losses)
    win_rate = (len(wins) / counted * 100.0) if counted > 0 else 0.0
    net_pnl = sum(r["pnl_pct"] for r in closed_rows)
    avg_win = (sum(r["pnl_pct"] for r in wins) / len(wins)) if wins else 0.0
    avg_loss = (sum(r["pnl_pct"] for r in losses) / len(losses)) if losses else 0.0

    ex_summary = {}
    st_summary = {}
    for r in closed_rows:
        ex = r["exchange"] or "Binance"
        ex_d = ex_summary.setdefault(ex, {"w": 0, "l": 0, "pnl": 0.0})
        ex_d["pnl"] += r["pnl_pct"]
        if r["pnl_pct"] > 0:
            ex_d["w"] += 1
        elif r["pnl_pct"] < 0:
            ex_d["l"] += 1

        st = r["strategy"] or "Sniper General"
        st_d = st_summary.setdefault(st, {"w": 0, "l": 0, "pnl": 0.0})
        st_d["pnl"] += r["pnl_pct"]
        if r["pnl_pct"] > 0:
            st_d["w"] += 1
        elif r["pnl_pct"] < 0:
            st_d["l"] += 1

    ex_lines = []
    for ex, d in ex_summary.items():
        tot_ex = d["w"] + d["l"]
        wr_ex = (d["w"] / tot_ex * 100.0) if tot_ex > 0 else 0.0
        ex_lines.append(f"• <b>{html.escape(ex)}:</b> {d['w']} ربح / {d['l']} خسارة ({wr_ex:.0f}%) | صافي: <b>{d['pnl']:+.2f}%</b>")

    sorted_strats = sorted(st_summary.items(), key=lambda x: (x[1]["pnl"], x[1]["w"]), reverse=True)[:5]
    st_lines = []
    for st, d in sorted_strats:
        tot_st = d["w"] + d["l"]
        wr_st = (d["w"] / tot_st * 100.0) if tot_st > 0 else 0.0
        st_lines.append(f"• <b>{html.escape(st)}:</b> {d['w']}W/{d['l']}L ({wr_st:.0f}%) | <b>{d['pnl']:+.2f}%</b>")

    return (
        f"📊 <b>التقرير الإحصائي الشامل — Sniper V17 Smart Wave</b>\n\n"
        f"• إجمالي الصفقات المغلقة: <b>{total}</b> (ربح: <b>{len(wins)}</b> ✅ | خسارة: <b>{len(losses)}</b> 🛑 | تعادل: <b>{evens}</b>)\n"
        f"• نسبة النجاح الصافية: <b>{win_rate:.1f}%</b>\n"
        f"• صافي الحركة السعرية التراكمي: <b>{net_pnl:+.2f}%</b>\n"
        f"• متوسط الصفقة الرابحة: <b>{avg_win:+.2f}%</b> | الخاسرة: <b>{avg_loss:+.2f}%</b>\n\n"
        f"🏦 <b>الأداء حسب المنصة:</b>\n" + "\n".join(ex_lines) + "\n\n"
        f"🎯 <b>أبرز الاستراتيجيات:</b>\n" + "\n".join(st_lines)
    )


def send_telegram(text):
    if not TELEGRAM_TOKEN or not CHAT_ID:
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    chunks = []
    current = ""
    for block in text.split("\n\n"):
        if len(current) + len(block) + 2 <= 3900:
            current = f"{current}\n\n{block}" if current else block
        else:
            if current:
                chunks.append(current)
            if len(block) <= 3900:
                current = block
            else:
                for i in range(0, len(block), 3900):
                    chunks.append(block[i:i + 3900])
                current = ""
    if current:
        chunks.append(current)

    ok = True
    for chunk in chunks:
        try:
            r = SESSION.post(
                url,
                json={"chat_id": CHAT_ID, "text": chunk, "parse_mode": "HTML", "disable_web_page_preview": True},
                timeout=15
            )
            if not r.ok:
                log.warning(f"فشل إرسال تليجرام (HTTP {r.status_code})")
                ok = False
        except Exception as e:
            log.warning(f"خطأ اتصال بتليجرام ({type(e).__name__}: {e})")
            ok = False
    return ok


def evolve_bot_mathematically(state, allow_loosen=True):
    tuning = state.setdefault("tuning", dict(DEFAULT_TUNING))
    decisions = state.get("past_decisions", [])
    unevaluated = [d for d in decisions if not d.get("evaluated")]
    now_ts = int(time.time())

    last_sig_ts = int(state.get("last_signal_created_ts", now_ts))
    if allow_loosen and not unevaluated and (now_ts - last_sig_ts) >= 12 * 3600:
        old_whale = tuning["min_whale_buy_normal"]
        old_score = tuning["min_tech_score"]
        tuning["min_whale_buy_normal"] = round(max(51.5, tuning["min_whale_buy_normal"] - 0.5), 1)
        tuning["min_tech_score"] = max(58, int(tuning["min_tech_score"]) - 1)
        state["last_signal_created_ts"] = now_ts
        if tuning["min_whale_buy_normal"] != old_whale or tuning["min_tech_score"] != old_score:
            msg = (
                f"معايرة محافظة (12س): "
                f"الحيتان {old_whale}%→{tuning['min_whale_buy_normal']}% | "
                f"التقييم {old_score}→{tuning['min_tech_score']}"
            )
            state.setdefault("learning_log", []).append(msg)
            state["learning_log"] = state["learning_log"][-8:]
            log.info(f"🧠 [تعلّم ذاتي]: {msg}")
        return

    if not unevaluated:
        return

    for d in unevaluated:
        d["evaluated"] = True

    window = decisions[-20:]
    wins = [d for d in window if float(d.get("pnl_pct", 0)) > 0.0]
    losses = [d for d in window if float(d.get("pnl_pct", 0)) < 0.0]
    total_counted = len(wins) + len(losses)

    if total_counted < 6:
        return
    if (now_ts - int(state.get("last_tuning_ts", 0))) < TUNING_COOLDOWN_SECONDS:
        return

    win_rate = (len(wins) / total_counted) * 100.0
    changes = []

    if win_rate < 55.0:
        new_w = round(min(58.0, tuning["min_whale_buy_normal"] + 1.0), 1)
        if new_w != tuning["min_whale_buy_normal"]:
            changes.append(f"حيتان {tuning['min_whale_buy_normal']}%→{new_w}%")
            tuning["min_whale_buy_normal"] = new_w
        new_score = min(70, int(tuning["min_tech_score"]) + 2)
        if new_score != tuning["min_tech_score"]:
            changes.append(f"التقييم {tuning['min_tech_score']}→{new_score}")
            tuning["min_tech_score"] = new_score
    elif allow_loosen and win_rate >= 70.0 and total_counted >= 8:
        new_w = round(max(51.5, tuning["min_whale_buy_normal"] - 0.5), 1)
        if new_w != tuning["min_whale_buy_normal"]:
            changes.append(f"حيتان {tuning['min_whale_buy_normal']}%→{new_w}%")
            tuning["min_whale_buy_normal"] = new_w

    if changes:
        state["last_tuning_ts"] = now_ts
        summary = f"نسبة النجاح ({win_rate:.0f}% من {total_counted} صفقات) ← تعديل تلقائي: " + " | ".join(changes)
        state.setdefault("learning_log", []).append(summary)
        state["learning_log"] = state["learning_log"][-8:]
        log.info(f"🧠 [تعلّم ذاتي]: {summary}")


def process_telegram_commands(state, binance_all=None, gate_all=None):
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
            send_telegram("⏸️ <b>تم إيقاف إشارات الدخول مؤقتاً.</b>\nسيستمر البوت في مراقبة الصفقات المفتوحة وركوب الموجات الصاعدة. أرسل /resume للاستئناف.")
        elif cmd == "/resume":
            state["paused"] = False
            send_telegram("▶️ <b>تم استئناف عمل القناص الثنائي Sniper V17 Smart Wave بالكامل.</b>")
        elif cmd == "/scan":
            state["force_scan_report"] = True
            send_telegram("🔎 <b>تم استلام طلب الفحص الفوري!</b>\nسيتم إرسال تقرير بأقوى 3 عملات مرشحة (بعيداً عن القمم) في نهاية هذه الدورة.")
        elif cmd == "/stats":
            send_telegram(build_stats_report(state))
        elif cmd == "/trades":
            active = state.get("active_trades", [])
            if not active:
                send_telegram("📭 <b>لا توجد صفقات مفتوحة حالياً.</b>")
            else:
                total_alloc = sum(float(t.get("pos_usd", 0)) for t in active)
                t_lines = [f"📂 <b>الصفقات المفتوحة حالياً ({len(active)})</b> | المحجوز: <b>{total_alloc:,.0f}$</b>\n"]
                for idx, tr in enumerate(active, 1):
                    b = tr["base"]
                    ex = tr.get("exchange", "Binance")
                    entry = float(tr["entry"])
                    cur_info = (gate_all or {}).get(b) if ex == "Gate.io" else (binance_all or {}).get(b)
                    cur_p = cur_info["price"] if cur_info else entry
                    pnl = ((cur_p - entry) / entry) * 100.0
                    icon = "🚀" if tr.get("tp2_hit") else ("🟢" if pnl >= 0 else "🔴")
                    mode_tag = " [ركوب القمة 🌊]" if tr.get("tp2_hit") else (" [مؤمّنة 🛡️]" if tr.get("tp1_hit") else "")
                    t_lines.append(
                        f"{idx}) <b>{b}/USDT ({ex})</b> {icon} <b>{pnl:+.2f}%</b>{mode_tag}\n"
                        f"   • دخول: <code>{entry}</code> | حالي: <code>{cur_p}</code> | أعلى قمة: <code>{tr.get('highest_price', cur_p)}</code>\n"
                        f"   • TP1: <code>{tr['tp1']}</code> {'✅' if tr.get('tp1_hit') else ''} | TP2: <code>{tr['tp2']}</code> {'✅' if tr.get('tp2_hit') else ''} | SL المتحرك: <code>{tr['sl']}</code>"
                    )
                send_telegram("\n".join(t_lines))
        elif cmd == "/close":
            if len(parts) < 2:
                send_telegram("⚠️ اكتب رمز العملة للإغلاق اليدوي مثل: <code>/close XRP</code>")
            else:
                target = parts[1].upper().replace("/USDT", "").replace("USDT", "").strip()
                active = state.get("active_trades", [])
                found = [t for t in active if t["base"] == target]
                if not found:
                    send_telegram(f"⚠️ لا توجد صفقة مفتوحة لعملة <b>{html.escape(target)}</b>.")
                else:
                    tr = found[0]
                    ex = tr.get("exchange", "Binance")
                    entry = float(tr["entry"])
                    cur_info = (gate_all or {}).get(target) if ex == "Gate.io" else (binance_all or {}).get(target)
                    cur_p = cur_info["price"] if cur_info else entry
                    pnl = ((cur_p - entry) / entry) * 100.0
                    state["active_trades"] = [t for t in active if t["base"] != target]
                    record_trade_outcome(state, tr, "MANUAL_CLOSE", pnl)
                    send_telegram(f"✅ <b>تم إغلاق صفقة {target}/USDT يدوياً</b> بسعر <code>{cur_p}</code> (<b>{pnl:+.2f}%</b>).")
        elif cmd == "/reset":
            active_count = len(state.get("active_trades", []))
            if active_count > 0 and (len(parts) < 2 or parts[1].lower() != "confirm"):
                send_telegram(
                    f"⚠️ <b>تنبيه:</b> لديك حالياً <b>{active_count}</b> صفقات مفتوحة!\n"
                    f"لتأكيد التصفير الكامل وحذف الصفقات أرسل: <code>/reset confirm</code>"
                )
            else:
                cap = state.get("capital_usd", DEFAULT_CAPITAL_USD)
                last_id = state.get("last_update_id", 0)
                fresh = default_state()
                fresh["capital_usd"] = cap
                fresh["last_update_id"] = last_id
                state.clear()
                state.update(fresh)
                send_telegram(f"🧹 <b>تم تصفير الذاكرة والصفقات بنجاح.</b>\nرأس المال المحفوظ: <b>{cap:,.0f}$</b>.")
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
            active = state.get("active_trades", [])
            total_alloc = sum(float(tr.get("pos_usd", 0)) for tr in active)
            learn_txt = "\n".join([f"• {html.escape(r)}" for r in state.get("learning_log", [])[-3:]]) or "لم يبدأ التعديل بعد."
            send_telegram(
                f"🧠 <b>حالة القناص الثنائي — Sniper V17 Smart Wave</b>\n"
                f"• الحالة: {'⏸️ متوقف مؤقتاً' if state.get('paused') else '🟢 نشط ويعمل'}\n"
                f"• رأس المال: <b>{state.get('capital_usd', DEFAULT_CAPITAL_USD):,.0f}$</b> | المخاطرة: <b>{state.get('risk_pct', RISK_PER_TRADE_PCT)}%</b>\n"
                f"• الصفقات المفتوحة: <b>{len(active)}</b> (سيولة محجوزة: <b>{total_alloc:,.0f}$</b>)\n"
                f"⚙️ <b>معايير منع القمم وركوب الموجات:</b>\n"
                f"• شراء الحيتان (عادي / دفاعي): <b>{t['min_whale_buy_normal']:.1f}%</b> / <b>{t['min_whale_buy_defensive']:.1f}%</b>\n"
                f"• سقف RSI (منع القمم): <b>{t['max_rsi']:.1f}</b> | التقييم الفني: <b>{t.get('min_tech_score', 62)}/100</b> | R:R: <b>{t['min_rr_ratio']:.2f}</b>\n"
                f"• قوة الاتجاه والمال: <b>ADX ≥ {t.get('min_adx', 19.0):.1f}</b> | <b>MFI ≥ {t.get('min_mfi', 48.0):.0f}</b>\n"
                f"📈 <b>سجل التعلّم الذاتي للبوت:</b>\n{learn_txt}"
            )
        elif cmd == "/help":
            send_telegram(
                "🤖 <b>أوامر التحكم في القناص V17 Smart Wave:</b>\n\n"
                "• <code>/status</code> — حالة البوت والمعايير الحالية\n"
                "• <code>/trades</code> — عرض الصفقات المفتوحة وأعلى قمة وصلت لها\n"
                "• <code>/stats</code> — إحصائيات النجاح والأداء لكل منصة واستراتيجية\n"
                "• <code>/scan</code> — فحص فوري لأقوى 3 عملات مرشحة\n"
                "• <code>/close BTC</code> — إغلاق صفقة يدوياً\n"
                "• <code>/capital 6000</code> — تعديل رأس المال\n"
                "• <code>/pause</code> | <code>/resume</code> — إيقاف/استئناف الإشارات الجديدة\n"
                "• <code>/reset</code> — تصفير الذاكرة والصفقات"
            )


def get_market_regime():
    btc_24h, btc_1h, btc_price, fng_val, fng_label = 0.0, 0.0, 0.0, 50, "Neutral"
    btc_4h_bullish = True
    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/ticker/24hr", params={"symbol": "BTCUSDT"}, timeout=10)
        if r.ok:
            d = r.json()
            btc_24h, btc_price = float(d.get("priceChangePercent", 0)), float(d.get("lastPrice", 0))
    except Exception:
        pass
    if btc_price == 0:
        try:
            r = SESSION.get(f"{GATE_API}/spot/tickers", params={"currency_pair": "BTC_USDT"}, timeout=10)
            if r.ok and r.json():
                d = r.json()[0]
                btc_price = float(d.get("last", 0))
                btc_24h = float(d.get("change_percentage", 0))
        except Exception:
            pass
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
        r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": "BTCUSDT", "interval": "4h", "limit": 55}, timeout=10)
        if r.ok and len(r.json()) >= 50:
            closes_4h = [float(k[4]) for k in r.json()][:-1]
            ema50_btc = calc_ema_series(closes_4h, 50)[-1]
            btc_4h_bullish = closes_4h[-1] >= ema50_btc * 0.99
    except Exception:
        pass
    try:
        r = SESSION.get(FNG_API, timeout=8)
        if r.ok:
            item = r.json()["data"][0]
            fng_val, fng_label = int(item.get("value", 50)), item.get("value_classification", "Neutral")
    except Exception:
        pass

    return {
        "btc_price": btc_price,
        "btc_24h": btc_24h,
        "btc_1h": btc_1h,
        "btc_4h_bullish": btc_4h_bullish,
        "fng_val": fng_val,
        "fng_label": fng_label,
        "defensive": (not btc_4h_bullish) or (btc_24h <= -1.5) or (btc_1h <= -0.4) or (fng_val <= 22),
        "panic_brake": (btc_1h <= -0.8) or (btc_24h <= -3.5),
    }


def is_valid_base(base):
    if not base or base in STABLE_BASES:
        return False
    return not any(base.endswith(suf) and len(base) > len(suf) + 1 for suf in LEVERAGED_SUFFIXES)


def fetch_all_tickers():
    binance_all, gate_all = {}, {}

    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/ticker/24hr", timeout=15)
        if r.ok:
            for item in r.json():
                sym = item.get("symbol", "")
                if sym.endswith("USDT"):
                    base = sym[:-4]
                    vol, price = float(item.get("quoteVolume", 0)), float(item.get("lastPrice", 0))
                    if is_valid_base(base) and price > 0:
                        binance_all[base] = {
                            "symbol": sym,
                            "price": price,
                            "chg_24h": float(item.get("priceChangePercent", 0)),
                            "vol_usd": vol
                        }
    except Exception as e:
        log.warning(f"تعذر جلب Binance ({type(e).__name__}: {e})")

    try:
        r = SESSION.get(f"{GATE_API}/spot/tickers", timeout=15)
        if r.ok:
            for item in r.json():
                pair = item.get("currency_pair", "")
                if pair.endswith("_USDT"):
                    base = pair[:-5]
                    vol, price = float(item.get("quote_volume", 0)), float(item.get("last", 0))
                    if is_valid_base(base) and price > 0:
                        gate_all[base] = {
                            "pair": pair,
                            "price": price,
                            "chg_24h": float(item.get("change_percentage", 0)),
                            "vol_usd": vol
                        }
    except Exception as e:
        log.warning(f"تعذر جلب Gate.io ({type(e).__name__}: {e})")

    return binance_all, gate_all


def fetch_funding_rates_map():
    funding_map = {}
    try:
        r = SESSION.get(f"{BINANCE_FAPI}/fapi/v1/premiumIndex", timeout=10)
        if r.ok:
            for item in r.json():
                sym = item.get("symbol", "")
                if sym.endswith("USDT"):
                    base = sym[:-4]
                    rate_pct = round(float(item.get("lastFundingRate", 0)) * 100.0, 4)
                    funding_map[base] = rate_pct
                    if base.startswith("1000") and len(base) > 4:
                        funding_map[base[4:]] = rate_pct
    except Exception as e:
        log.warning(f"تعذر جلب معدل التمويل ({type(e).__name__}: {e})")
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


def calc_adx(highs, lows, closes, period=14):
    if len(closes) < period * 2 + 2:
        return 20.0, 20.0, 20.0
    trs, plus_dms, minus_dms = [], [], []
    for i in range(1, len(closes)):
        up_move = highs[i] - highs[i - 1]
        down_move = lows[i - 1] - lows[i]
        plus_dms.append(up_move if (up_move > down_move and up_move > 0) else 0.0)
        minus_dms.append(down_move if (down_move > up_move and down_move > 0) else 0.0)
        trs.append(max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])))

    tr_s = sum(trs[:period])
    pdm_s = sum(plus_dms[:period])
    mdm_s = sum(minus_dms[:period])
    dx_list = []
    plus_di, minus_di = 0.0, 0.0

    for i in range(period, len(trs)):
        tr_s = tr_s - (tr_s / period) + trs[i]
        pdm_s = pdm_s - (pdm_s / period) + plus_dms[i]
        mdm_s = mdm_s - (mdm_s / period) + minus_dms[i]
        if tr_s > 0:
            plus_di = 100.0 * (pdm_s / tr_s)
            minus_di = 100.0 * (mdm_s / tr_s)
            di_sum = plus_di + minus_di
            dx_list.append(100.0 * abs(plus_di - minus_di) / di_sum if di_sum > 0 else 0.0)

    if len(dx_list) < period:
        return 20.0, round(plus_di, 1), round(minus_di, 1)
    adx = sum(dx_list[:period]) / period
    for dx in dx_list[period:]:
        adx = ((adx * (period - 1)) + dx) / period
    return round(adx, 1), round(plus_di, 1), round(minus_di, 1)


def calc_mfi(highs, lows, closes, quote_vols, period=14):
    if len(closes) <= period:
        return 50.0
    pos_flow, neg_flow = 0.0, 0.0
    for i in range(-period, 0):
        tp_cur = (highs[i] + lows[i] + closes[i]) / 3.0
        tp_prev = (highs[i - 1] + lows[i - 1] + closes[i - 1]) / 3.0
        raw_mf = quote_vols[i]
        if tp_cur > tp_prev:
            pos_flow += raw_mf
        elif tp_cur < tp_prev:
            neg_flow += raw_mf
    if neg_flow == 0:
        return 100.0
    mfr = pos_flow / neg_flow
    return round(100.0 - (100.0 / (1.0 + mfr)), 1)


def calc_full_indicators(closes, highs, lows, vols, btc_chg_24h=0.0, coin_chg_24h=0.0, min_adx=19.0, min_mfi=48.0, defensive=False):
    if len(closes) < 55:
        return None
    closes, highs, lows, vols = closes[:-1], highs[:-1], lows[:-1], vols[:-1]
    last_close = closes[-1]
    if last_close <= 0:
        return None

    range_24h_pct = ((max(highs[-24:]) - min(lows[-24:])) / last_close) * 100.0
    if range_24h_pct < 2.0:
        return None

    # --- بوابة منع الدخول في القمة (Anti-Top Guard) ---
    # 1. يجب أن يكون السعر أقل من أعلى قمة في آخر 12 ساعة بنسبة 1.2% على الأقل (ندخل في تراجع صحي، لا عند القمة)
    recent_peak_12h = max(highs[-12:])
    pullback_from_peak_pct = ((recent_peak_12h - last_close) / recent_peak_12h) * 100.0
    if pullback_from_peak_pct < 1.2 or pullback_from_peak_pct > 9.5:
        return None

    sum_4h = sum(vols[-4:])
    if sum_4h <= 0:
        return None
    vol_consistent = ((max(vols[-4:]) / sum_4h) * 100.0) <= 75.0
    avg_vol_20 = sum(vols[-21:-1]) / 20.0 if len(vols) >= 21 else (sum(vols) / len(vols))
    vol_spike_ratio = round(vols[-1] / avg_vol_20, 2) if avg_vol_20 > 0 else 1.0

    if vol_spike_ratio < 0.85:
        return None

    rsi = calc_wilder_rsi(closes, 14)
    adx, plus_di, minus_di = calc_adx(highs, lows, closes, 14)
    mfi = calc_mfi(highs, lows, closes, vols, 14)

    if adx < min_adx or plus_di <= minus_di or mfi < min_mfi:
        return None

    trs = [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(-14, 0)
    ]
    atr_val = sum(trs) / 14.0
    atr_pct = (atr_val / last_close) * 100.0
    suggested_sl_atr = format_price_smart(last_close - (2.2 * atr_val))

    ema20 = calc_ema_series(closes, 20)[-1]
    ema50 = calc_ema_series(closes, 50)[-1]
    dist_ema20_pct = ((last_close - ema20) / ema20) * 100.0

    # 2. لا ندخل عملة ابتعدت عن EMA20 بأكثر من 2.0% (تجنب مطاردة القمة) ولا تحت EMA50
    if dist_ema20_pct > 2.0 or last_close < ema50:
        return None

    if last_close > ema20 > ema50:
        ema_trend = "ارتداد منظم فوق EMA20 و EMA50"
    elif last_close > ema20:
        ema_trend = "بداية انطلاق فوق EMA20"
    else:
        ema_trend = "تجميع فوق دعم EMA50"

    ema12_s = calc_ema_series(closes, 12)
    ema26_s = calc_ema_series(closes, 26)
    min_len = min(len(ema12_s), len(ema26_s))
    macd_s = [ema12_s[-min_len + i] - ema26_s[-min_len + i] for i in range(min_len)]
    sig_s = calc_ema_series(macd_s, 9)
    macd_val, signal_val = macd_s[-1], sig_s[-1]
    macd_hist = macd_val - signal_val
    prev_hist = (macd_s[-2] - sig_s[-2]) if len(sig_s) >= 2 else macd_hist
    macd_bullish = (macd_val > signal_val) or (macd_hist > prev_hist)

    bb_slice = closes[-20:]
    bb_mid = sum(bb_slice) / 20.0
    bb_std = (sum((x - bb_mid) ** 2 for x in bb_slice) / 20.0) ** 0.5
    bb_upper = bb_mid + (2.0 * bb_std)
    bb_lower = bb_mid - (2.0 * bb_std)
    bb_width = bb_upper - bb_lower
    bb_pos_pct = ((last_close - bb_lower) / bb_width) * 100.0 if bb_width > 0 else 50.0

    # 3. لا ندخل قرب سقف البولينجر العلوي (فوق 62%) لأنها منطقة مقاومة وقمة
    if bb_pos_pct > 62.0:
        return None

    rs_vs_btc = round(coin_chg_24h - btc_chg_24h, 2)
    strong_vs_btc = (coin_chg_24h >= 1.5) and (rs_vs_btc >= 2.5)

    if defensive and not strong_vs_btc:
        return None

    score = 0
    if last_close > ema20 > ema50:
        score += 24
    elif last_close > ema20:
        score += 17
    else:
        score += 12

    if macd_val > signal_val and macd_hist > prev_hist:
        score += 18
    elif macd_val > signal_val:
        score += 14
    elif macd_hist > prev_hist:
        score += 10

    if 44.0 <= rsi <= 58.0:
        score += 18
    elif 38.0 <= rsi < 44.0:
        score += 13
    elif 58.0 < rsi <= 62.0:
        score += 8

    if adx >= 26.0:
        score += 14
    elif adx >= 19.0:
        score += 9

    if 50.0 <= mfi <= 75.0:
        score += 10
    elif mfi >= 48.0:
        score += 6

    if 20.0 <= bb_pos_pct <= 55.0:
        score += 12

    if vol_spike_ratio >= 1.25:
        score += 8
    elif vol_spike_ratio >= 0.85:
        score += 5

    if strong_vs_btc:
        score += 10

    return {
        "rsi": round(rsi, 1),
        "adx": adx,
        "plus_di": plus_di,
        "minus_di": minus_di,
        "mfi": mfi,
        "atr_val": atr_val,
        "atr_pct": round(atr_pct, 2),
        "suggested_sl_atr": suggested_sl_atr,
        "pullback_from_peak_pct": round(pullback_from_peak_pct, 2),
        "vol_consistent": vol_consistent,
        "vol_spike_ratio": vol_spike_ratio,
        "ema20": format_price_smart(ema20),
        "ema50": format_price_smart(ema50),
        "dist_ema20_pct": round(dist_ema20_pct, 2),
        "ema_trend": ema_trend,
        "macd_bullish": macd_bullish,
        "macd_status": "إيجابي متصاعد" if (macd_val > signal_val and macd_hist > prev_hist) else ("إيجابي" if macd_val > signal_val else "تحسن زخم"),
        "bb_lower": format_price_smart(bb_lower),
        "bb_upper": format_price_smart(bb_upper),
        "bb_pos_pct": round(bb_pos_pct, 1),
        "rs_vs_btc": rs_vs_btc,
        "strong_vs_btc": strong_vs_btc,
        "tech_score": max(0, min(100, score)),
    }


def check_4h_trend(base, exchange):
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

        if len(closes) >= 50:
            ema50_4h = calc_ema_series(closes, 50)[-1]
            rsi_4h = calc_wilder_rsi(closes, 14)
            above_ema50 = closes[-1] >= ema50_4h
            status = "صاعد مؤكد (فوق EMA50 4H)" if above_ema50 else "هابط (تحت EMA50 4H)"
            return {"trend_4h": status, "rsi_4h": round(rsi_4h, 1), "bullish_4h": above_ema50 and rsi_4h <= 66.0}
    except Exception:
        pass
    return {"trend_4h": "غير متاح", "rsi_4h": 50.0, "bullish_4h": False}


def analyze_tech_stage1(base, b_info, g_info, btc_chg_24h, min_adx, min_mfi, defensive):
    vols, names = [], []
    if b_info and b_info["vol_usd"] >= MIN_VOLUME_USD:
        vols.append(("Binance", b_info["vol_usd"], b_info))
        names.append("Binance")
    if g_info and g_info["vol_usd"] >= MIN_VOLUME_USD:
        vols.append(("Gate.io", g_info["vol_usd"], g_info))
        names.append("Gate.io")
    if not vols:
        return None

    vols.sort(key=lambda x: x[1], reverse=True)
    total_vol_m = round(sum(v[1] for v in vols) / 1_000_000, 2)
    platforms_str = " + ".join(names)

    for exch_name, _, info in vols:
        try:
            if exch_name == "Binance":
                r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": info["symbol"], "interval": "1h", "limit": 80}, timeout=8)
                if not r.ok:
                    continue
                klines = r.json()
                ind = calc_full_indicators(
                    [float(k[4]) for k in klines], [float(k[2]) for k in klines],
                    [float(k[3]) for k in klines], [float(k[7]) for k in klines],
                    btc_chg_24h, info["chg_24h"], min_adx, min_mfi, defensive
                )
            else:
                r = SESSION.get(f"{GATE_API}/spot/candlesticks", params={"currency_pair": info["pair"], "interval": "1h", "limit": 80}, timeout=8)
                if not r.ok:
                    continue
                klines = r.json()
                ind = calc_full_indicators(
                    [float(k[2]) for k in klines], [float(k[3]) for k in klines],
                    [float(k[4]) for k in klines], [float(k[1]) for k in klines],
                    btc_chg_24h, info["chg_24h"], min_adx, min_mfi, defensive
                )
            if ind:
                res = {
                    "base": base,
                    "primary_exchange": exch_name,
                    "platforms": platforms_str,
                    "price": info["price"],
                    "chg_24h": info["chg_24h"],
                    "total_vol_m": total_vol_m,
                    "_raw_info": info,
                }
                res.update(ind)
                return res
        except Exception:
            continue
    return None


def analyze_trade_flow_smart(trades_chrono, min_single_floor, max_single_cap, cluster_min_usd):
    if not trades_chrono:
        return 50.0, 0, 0, 0, 0.0, 0.0

    total_vol = sum(t["usd"] for t in trades_chrono)
    avg_usd = (total_vol / len(trades_chrono)) if trades_chrono else 0.0
    dynamic_whale_thresh = max(min_single_floor, min(max_single_cap, avg_usd * 4.0))

    buy_vol, sell_vol = 0.0, 0.0
    whale_buys, whale_sells = 0, 0
    largest_buy_usd = 0.0
    minute_buckets = {}

    for idx, t in enumerate(trades_chrono):
        usd = t["usd"]
        is_buy = t["is_buy"]
        ts_ms = t["ts_ms"]
        bucket_key = (ts_ms // 60000) if ts_ms > 0 else (idx // 15)
        b_stat = minute_buckets.setdefault(bucket_key, {"b_cnt": 0, "b_usd": 0.0, "s_usd": 0.0})

        if is_buy:
            buy_vol += usd
            b_stat["b_cnt"] += 1
            b_stat["b_usd"] += usd
            if usd >= dynamic_whale_thresh:
                whale_buys += 1
            if usd > largest_buy_usd:
                largest_buy_usd = usd
        else:
            sell_vol += usd
            b_stat["s_usd"] += usd
            if usd >= dynamic_whale_thresh:
                whale_sells += 1

    twap_clusters = 0
    for b_stat in minute_buckets.values():
        if (
            b_stat["b_cnt"] >= 3
            and b_stat["b_usd"] >= cluster_min_usd
            and b_stat["b_usd"] >= b_stat["s_usd"] * 1.25
        ):
            twap_clusters += 1

    taker_buy_pct = (buy_vol / total_vol * 100.0) if total_vol > 0 else 50.0
    net_delta_usd = buy_vol - sell_vol
    return taker_buy_pct, whale_buys, whale_sells, twap_clusters, largest_buy_usd, net_delta_usd


def enrich_whales_stage2(item):
    exch = item["primary_exchange"]
    info = item.pop("_raw_info", {})
    taker_buy_pct, whale_buys, whale_sells, twap_clusters = 50.0, 0, 0, 0
    largest_buy_usd, net_delta_usd = 0.0, 0.0
    ob_support_pct, spread_pct = 50.0, 0.06

    if exch == "Binance":
        sym = info["symbol"]
        try:
            r = SESSION.get(f"{BINANCE_API}/api/v3/aggTrades", params={"symbol": sym, "limit": 500}, timeout=8)
            if r.ok:
                parsed = []
                for t in r.json():
                    parsed.append({
                        "usd": float(t["p"]) * float(t["q"]),
                        "is_buy": not bool(t.get("m")),
                        "ts_ms": int(t.get("T", 0)),
                    })
                taker_buy_pct, whale_buys, whale_sells, twap_clusters, largest_buy_usd, net_delta_usd = analyze_trade_flow_smart(
                    parsed, min_single_floor=1500.0, max_single_cap=4500.0, cluster_min_usd=800.0
                )
        except Exception:
            pass
        try:
            r = SESSION.get(f"{BINANCE_API}/api/v3/depth", params={"symbol": sym, "limit": 20}, timeout=8)
            if r.ok:
                ob = r.json()
                bids, asks = ob.get("bids", []), ob.get("asks", [])
                if bids and asks and float(bids[0][0]) > 0:
                    spread_pct = ((float(asks[0][0]) - float(bids[0][0])) / float(bids[0][0])) * 100.0
                bids_usd = sum(float(p) * float(q) for p, q in bids)
                asks_usd = sum(float(p) * float(q) for p, q in asks)
                if (bids_usd + asks_usd) > 0:
                    ob_support_pct = (bids_usd / (bids_usd + asks_usd)) * 100.0
        except Exception:
            pass
    else:
        pair = info["pair"]
        try:
            r = SESSION.get(f"{GATE_API}/spot/trades", params={"currency_pair": pair, "limit": 200}, timeout=8)
            if r.ok:
                parsed = []
                for t in reversed(r.json()):
                    ts_val = int(float(t.get("create_time_ms") or (float(t.get("create_time", 0)) * 1000)))
                    parsed.append({
                        "usd": float(t["price"]) * float(t["amount"]),
                        "is_buy": t.get("side") == "buy",
                        "ts_ms": ts_val,
                    })
                taker_buy_pct, whale_buys, whale_sells, twap_clusters, largest_buy_usd, net_delta_usd = analyze_trade_flow_smart(
                    parsed, min_single_floor=1000.0, max_single_cap=3000.0, cluster_min_usd=500.0
                )
        except Exception:
            pass
        try:
            r = SESSION.get(f"{GATE_API}/spot/order_book", params={"currency_pair": pair, "limit": 20}, timeout=8)
            if r.ok:
                ob = r.json()
                bids, asks = ob.get("bids", []), ob.get("asks", [])
                if bids and asks and float(bids[0][0]) > 0:
                    spread_pct = ((float(asks[0][0]) - float(bids[0][0])) / float(bids[0][0])) * 100.0
                bids_usd = sum(float(p) * float(q) for p, q in bids)
                asks_usd = sum(float(p) * float(q) for p, q in asks)
                if (bids_usd + asks_usd) > 0:
                    ob_support_pct = (bids_usd / (bids_usd + asks_usd)) * 100.0
        except Exception:
            pass

    item.update({
        "taker_buy_pct": round(taker_buy_pct, 1),
        "whale_buys": whale_buys,
        "whale_sells": whale_sells,
        "twap_clusters": twap_clusters,
        "net_delta_usd": round(net_delta_usd, 0),
        "largest_buy_usd": round(largest_buy_usd, 0),
        "ob_support_pct": round(ob_support_pct, 1),
        "spread_pct": round(spread_pct, 3),
    })
    return item


def check_live_whale_flow_dual(base, exchange):
    try:
        if exchange == "Gate.io":
            r = SESSION.get(f"{GATE_API}/spot/trades", params={"currency_pair": f"{base}_USDT", "limit": 150}, timeout=8)
            if r.ok:
                buy_vol, total_vol, whale_sells = 0.0, 0.0, 0
                for t in r.json():
                    usd = float(t["price"]) * float(t["amount"])
                    total_vol += usd
                    if t.get("side") == "buy":
                        buy_vol += usd
                    elif usd >= 2000:
                        whale_sells += 1
                if total_vol > 0:
                    return round((buy_vol / total_vol) * 100.0, 1), whale_sells
        else:
            r = SESSION.get(f"{BINANCE_API}/api/v3/aggTrades", params={"symbol": f"{base}USDT", "limit": 300}, timeout=8)
            if r.ok:
                buy_vol, total_vol, whale_sells = 0.0, 0.0, 0
                for t in r.json():
                    usd = float(t["p"]) * float(t["q"])
                    total_vol += usd
                    if not bool(t.get("m")):
                        buy_vol += usd
                    elif usd >= 3000:
                        whale_sells += 1
                if total_vol > 0:
                    return round((buy_vol / total_vol) * 100.0, 1), whale_sells
    except Exception:
        pass
    return None


def monitor_active_trades(state, binance_all, gate_all):
    active = state.get("active_trades", [])
    if not active:
        return
    now_ts = int(time.time())
    updates, still_active = [], []

    for tr in active:
        base = tr["base"]
        exch = tr.get("exchange", "Binance")
        exch_loaded = bool(gate_all) if exch == "Gate.io" else bool(binance_all)
        info = gate_all.get(base) if exch == "Gate.io" else binance_all.get(base)
        if not info:
            if exch_loaded:
                tr["missing_ticks"] = int(tr.get("missing_ticks", 0)) + 1
                if tr["missing_ticks"] >= 24:
                    updates.append(f"⚠️ <b>إزالة عملة {base}/USDT ({exch})</b> لاختفائها من المنصة لفترة طويلة.")
                    continue
            still_active.append(tr)
            continue

        tr["missing_ticks"] = 0
        cur = info["price"]
        entry, tp1, tp2, sl = float(tr["entry"]), float(tr["tp1"]), float(tr["tp2"]), float(tr["sl"])
        highest_price = max(float(tr.get("highest_price", entry)), cur)
        tr["highest_price"] = highest_price
        pnl_pct = ((cur - entry) / entry) * 100.0
        peak_pnl_pct = ((highest_price - entry) / entry) * 100.0
        opened_ts = int(tr.get("opened_ts", now_ts))

        # 1. كسر وقف الخسارة (أو كسر وقف التتبع بعد ركوب القمة)
        if cur <= sl:
            if tr.get("tp2_hit") and pnl_pct > 0.0:
                outcome = "WIN_WAVE_RIDER"
                label = f"جني ربح القمة بالتتبع المتحرك (أعلى قمة +{peak_pnl_pct:.1f}%)"
            elif tr.get("tp1_hit") and pnl_pct > 0.0:
                outcome = "WIN_PROTECTED"
                label = "ربح مؤمّن بعد TP1"
            elif tr.get("tp1_hit"):
                outcome = "BREAKEVEN_TP1"
                label = "تحقق TP1 وخروج على الدخول"
            else:
                outcome = "LOSS"
                label = "وقف خسارة"
            updates.append(
                f"{'🏆' if pnl_pct > 0 else '🛑'} <b>إغلاق صفقة {base}/USDT ({exch})</b> ({label})\n"
                f"• الدخول: <code>{entry}</code> ← الخروج: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>)"
            )
            if outcome == "LOSS":
                state.setdefault("loss_blacklist", {})[base] = now_ts + LOSS_BLACKLIST_SECONDS
            record_trade_outcome(state, tr, outcome, pnl_pct)
            continue

        # 2. تجاوز الهدف الثاني TP2: لا نغلق الصفقة! بل نفعّل وضع "ركوب الموجة المفتوحة"
        if cur >= tp2 and not tr.get("tp2_hit"):
            tr["tp2_hit"] = True
            tr["tp1_hit"] = True
            atr_val = float(tr.get("atr_val", 0))
            trail_dist = (atr_val * 1.4) if atr_val > 0 else (highest_price * 0.02)
            new_sl = max(sl, format_price_smart(highest_price - trail_dist), format_price_smart(tp1))
            tr["sl"] = new_sl
            updates.append(
                f"🚀 <b>اختراق الهدف الثاني (TP2) — تفعيل وضع ركوب القمة لـ {base}/USDT ({exch})!</b>\n"
                f"• السعر الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>) — لن نغلق الصفقة ما دامت تصعد!\n"
                f"• 🛡️ تم تأمين الحد الأدنى للربح عند <code>{new_sl}</code> وسيتحرك الوقف صعوداً مع كل قمة جديدة."
            )
        elif tr.get("tp2_hit"):
            # تتبع مستمر للقمة المفتوحة بلا سقف
            atr_val = float(tr.get("atr_val", 0))
            trail_dist = (atr_val * 1.4) if atr_val > 0 else (highest_price * 0.02)
            new_sl = format_price_smart(highest_price - trail_dist)
            if new_sl >= sl * 1.006:
                tr["sl"] = new_sl
                updates.append(
                    f"🌊 <b>قمة جديدة ورفع وقف التتبع — {base}/USDT ({exch})</b>\n"
                    f"• السعر الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b> | القمة: <code>{highest_price}</code>)\n"
                    f"• 🛡️ الوقف المتحرك الجديد: <code>{new_sl}</code>"
                )
        elif cur >= tp1 and not tr.get("tp1_hit"):
            tr["tp1_hit"] = True
            tr["sl"] = format_price_smart(entry * 1.003)
            updates.append(
                f"🎯 <b>تحقق الهدف الأول (TP1) — {base}/USDT ({exch})</b>\n"
                f"• الدخول: <code>{entry}</code> ← الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>)\n"
                f"• 🛡️ تم تأمين الصفقة بربح صافٍ عند (<code>{tr['sl']}</code>) ومواصلة الصعود نحو TP2 وما بعده."
            )
        elif tr.get("tp1_hit"):
            atr_val = float(tr.get("atr_val", 0))
            trail_dist = (atr_val * 1.5) if atr_val > 0 else (highest_price * 0.022)
            new_sl = format_price_smart(highest_price - trail_dist)
            if new_sl >= sl * 1.005:
                tr["sl"] = new_sl
                updates.append(
                    f"📈 <b>رفع وقف الخسارة الديناميكي — {base}/USDT ({exch})</b>\n"
                    f"• السعر الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>) — الوقف الجديد: <code>{new_sl}</code>"
                )

        if (now_ts - opened_ts) >= STALE_TRADE_SECONDS and not tr.get("tp1_hit"):
            outcome = "WIN_TIMEOUT" if pnl_pct > 0.2 else "TIMEOUT_FLAT"
            updates.append(
                f"⏳ <b>إغلاق صفقة راكدة (48 ساعة) — {base}/USDT ({exch})</b>\n"
                f"• الدخول: <code>{entry}</code> ← الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>) — تم تحرير السيولة."
            )
            record_trade_outcome(state, tr, outcome, pnl_pct)
            continue

        if not tr.get("whale_warned"):
            flow = check_live_whale_flow_dual(base, exch)
            if flow and flow[0] < 32.0 and flow[1] >= 2:
                tr["whale_warned"] = True
                updates.append(
                    f"🐋 <b>تحذير تصريف حيتان مفاجئ — {base}/USDT ({exch})!</b>\n"
                    f"• هبط الشراء الفوري إلى <b>{flow[0]}%</b> مع <b>{flow[1]}</b> أوامر بيع حيتان!\n"
                    f"• السعر الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>)."
                )

        still_active.append(tr)

    state["active_trades"] = still_active
    if updates:
        send_telegram(f"📡 <b>تحديث الرادار الحي للصفقات المفتوحة ({len(updates)})</b>\n\n" + "\n\n".join(updates))


def record_trade_outcome(state, trade, outcome, pnl_pct):
    strat = trade.get("strategy", "Sniper General")
    exch = trade.get("exchange", "Binance")
    tp1_hit = bool(trade.get("tp1_hit", False))
    is_real_win = pnl_pct > 0.0

    stats = state.setdefault("strategy_stats", {}).setdefault(strat, {"wins": 0, "losses": 0})
    ex_stats = state.setdefault("exchange_stats", {}).setdefault(exch, {"wins": 0, "losses": 0})
    if is_real_win:
        stats["wins"] += 1
        ex_stats["wins"] += 1
    elif pnl_pct < 0.0:
        stats["losses"] += 1
        ex_stats["losses"] += 1

    now_str = datetime.now(CAIRO_TZ).strftime("%Y-%m-%d %H:%M")
    closed = state.setdefault("past_decisions", [])
    closed.append({
        "base": trade["base"],
        "exchange": exch,
        "strategy": strat,
        "tp1_hit": tp1_hit,
        "outcome": outcome,
        "pnl_pct": round(pnl_pct, 2),
        "entry_adx": trade.get("entry_adx", 0),
        "entry_mfi": trade.get("entry_mfi", 0),
        "entry_rsi": trade.get("entry_rsi", 0),
        "entry_whale": trade.get("entry_whale", 0),
        "entry_score": trade.get("entry_score", 0),
        "closed_at": now_str,
        "evaluated": False
    })
    state["past_decisions"] = closed[-50:]
    append_csv_history({
        "timestamp": now_str,
        "event": "CLOSE",
        "base": trade["base"],
        "exchange": exch,
        "strategy": strat,
        "tech_score": trade.get("entry_score", ""),
        "adx": trade.get("entry_adx", ""),
        "mfi": trade.get("entry_mfi", ""),
        "rsi": trade.get("entry_rsi", ""),
        "taker_buy_pct": trade.get("entry_whale", ""),
        "entry": trade.get("entry"),
        "tp1": trade.get("tp1"),
        "tp2": trade.get("tp2"),
        "sl_initial": trade.get("sl_initial", trade.get("sl")),
        "sl_final": trade.get("sl"),
        "tp1_hit": tp1_hit,
        "outcome": outcome,
        "pnl_pct": round(pnl_pct, 2),
    })


def send_daily_scorecard_if_due(state):
    now_cairo = datetime.now(CAIRO_TZ)
    today_str = now_cairo.strftime("%Y-%m-%d")
    if now_cairo.hour < 23 or state.get("last_daily_report_date") == today_str:
        return
    todays = [d for d in state.get("past_decisions", []) if str(d.get("closed_at", "")).startswith(today_str)]
    state["last_daily_report_date"] = today_str
    if not todays:
        return
    wins = sum(1 for d in todays if float(d.get("pnl_pct", 0)) > 0.0)
    net_pnl = sum(float(d.get("pnl_pct", 0)) for d in todays)
    send_telegram(
        f"📊 <b>التقرير اليومي لأداء القناص V17 Smart Wave ({today_str})</b>\n\n"
        f"• الصفقات المغلقة اليوم: <b>{len(todays)}</b>\n"
        f"• صفقات رابحة (ربح صافٍ): <b>{wins}</b> ✅ | خاسرة/تعادل: <b>{len(todays) - wins}</b> 🛑\n"
        f"• نسبة النجاح: <b>{(wins / len(todays)) * 100.0:.0f}%</b>\n"
        f"• صافي الحركة السعرية: <b>{net_pnl:+.2f}%</b>\n"
        f"• الصفقات المفتوحة حالياً: <b>{len(state.get('active_trades', []))}</b>"
    )


def call_gemini(state, prompt):
    global GEMINI_CALL_COUNT
    if not GEMINI_API_KEY:
        log.warning("مفتاح GEMINI_API_KEY غير موجود!")
        return None
    models_to_try = [m for m in ([GEMINI_MODEL] + GEMINI_FALLBACK_MODELS) if m and m not in IGNORED_MODELS]
    headers = {"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"}
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.15, "responseMimeType": "application/json"}
    }
    for model in dict.fromkeys(models_to_try):
        try:
            GEMINI_CALL_COUNT += 1
            r = SESSION.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                headers=headers,
                json=payload,
                timeout=35
            )
            if r.ok:
                raw_text = r.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
                if raw_text.startswith("```"):
                    raw_text = raw_text.strip("`")
                    if raw_text.lower().startswith("json"):
                        raw_text = raw_text[4:].strip()
                return json.loads(raw_text)
            log.warning(f"فشل نموذج {model} (HTTP {r.status_code})")
        except Exception as e:
            log.warning(f"خطأ أثناء استدعاء {model} ({type(e).__name__}: {e})")

    now_ts = int(time.time())
    if now_ts - int(state.get("last_gemini_alert_ts", 0)) >= 6 * 3600:
        state["last_gemini_alert_ts"] = now_ts
        send_telegram("⚠️ <b>تنبيه نظام:</b> تعذّر الاتصال بجميع نماذج Gemini في هذه الدورة.")
    return None


def calculate_position_size(capital_usd, risk_pct, entry, sl):
    risk_usd = capital_usd * (risk_pct / 100.0)
    sl_dist_pct = max(abs((entry - sl) / entry) if entry > 0 else 0.035, 0.01)
    return round(min(risk_usd / sl_dist_pct, capital_usd * (MAX_POSITION_PCT / 100.0)), 0), round(risk_usd, 1)


def select_signals_with_ai(state, regime, candidates):
    if not candidates:
        return []
    tuning = state.get("tuning", DEFAULT_TUNING)
    clean_candidates = [{k: v for k, v in c.items() if k != "atr_val"} for c in candidates]

    prompt = f"""
أنت مدير مخاطر ومحلل فني محترف لنظام Sniper V17 Smart Wave على Binance و Gate.io.
كل عملة في القائمة مرت بفلتر (منع الدخول في القمة) وهي حالياً في منطقة ارتداد/تجميع صحية أسفل قمتها الأخيرة بـ `pullback_from_peak_pct`:
1. اجعل `entry_high` مساوياً للسعر الحالي `price`، واجعل `entry_low` منطقة شراء عند الدعم أقل من `entry_high` بنسبة 0.8% إلى 1.8%.
2. اعتمد على `suggested_sl_atr` لوضع وقف خسارة (`sl`) بمسافة بين 2.5% و 6.5% أسفل الدخول.
3. اجعل `tp1` هدف التأمين الأول بعائد للمخاطرة لا يقل عن {tuning['min_rr_ratio']}، واجعل `tp2` بداية انطلاق الموجة المفتوحة (علماً أن النظام سيكمل مع العملة بعد TP2 بوقف متحرك ولن يغلقها عند القمة).
4. أعط العملات القوية فعلاً تقييماً من 8 إلى 10، واكتب `whale_read` و `tech_read` بلغة عربية مالية واضحة دون ذكر أي أسماء متغيرات برمجية بالإنجليزية.

حالة السوق: BTC {regime['btc_price']}$ (24س: {regime['btc_24h']:+.2f}% | 1س: {regime['btc_1h']:+.2f}% | ترند 4H: {'صاعد' if regime['btc_4h_bullish'] else 'هابط'}) | الخوف والطمع: {regime['fng_val']}
العملات المرشحة: {json.dumps(clean_candidates, ensure_ascii=False)}

أرجع JSON بهذه البنية الدقيقة فقط:
{{
  "signals": [
    {{"base": "XRP", "confidence": 8, "risk_level": "خطر منخفض", "strategy": "Pullback Entry + Open Wave Ride", "entry_low": 0.0, "entry_high": 0.0, "tp1": 0.0, "tp2": 0.0, "sl": 0.0, "whale_read": "قراءة التدفق الشرائي والمحافظ", "tech_read": "قراءة فريم 1H و 4H والزخم", "risk_note": "تحذير مخاطر"}}
  ]
}}
"""
    res = call_gemini(state, prompt)
    if not isinstance(res, dict):
        return []
    return res.get("signals") or []


def main():
    start_t = time.time()
    log.info("تشغيل القناص الذكي (Binance + Gate.io - Sniper V17 Smart Wave)")
    state = load_state()

    regime = get_market_regime()
    binance_all, gate_all = fetch_all_tickers()
    process_telegram_commands(state, binance_all, gate_all)

    now_ts = int(time.time())
    state["loss_blacklist"] = {k: v for k, v in state.get("loss_blacklist", {}).items() if int(v) > now_ts}

    monitor_active_trades(state, binance_all, gate_all)

    can_trade = not (state.get("paused") or regime["panic_brake"] or len(state.get("active_trades", [])) >= MAX_ACTIVE_TRADES)
    allow_loosen = can_trade and not regime["defensive"]
    evolve_bot_mathematically(state, allow_loosen=allow_loosen)
    send_daily_scorecard_if_due(state)

    binance_active = {k: v for k, v in binance_all.items() if v["vol_usd"] >= MIN_VOLUME_USD}
    gate_active = {k: v for k, v in gate_all.items() if v["vol_usd"] >= MIN_VOLUME_USD}

    log.info(f"BTC: {regime['btc_price']:,.0f}$ (24س: {regime['btc_24h']:+.2f}% | 1س: {regime['btc_1h']:+.2f}% | 4H صاعد: {regime['btc_4h_bullish']}) | الخوف والطمع: {regime['fng_val']} | دفاعي: {regime['defensive']} | مكابح: {regime['panic_brake']}")
    log.info(f"العملات النشطة (سيولة ≥ 1M$) — Binance: {len(binance_active)} | Gate.io: {len(gate_active)}")

    if not can_trade and not state.get("force_scan_report"):
        save_state(state)
        return

    all_bases = set(binance_active.keys()) | set(gate_active.keys())
    active_bases = {t["base"] for t in state.get("active_trades", [])}
    blacklist, last_sig = state.get("loss_blacklist", {}), state.get("last_signal_time", {})

    eligible = []
    for b in all_bases:
        if b in active_bases or b in blacklist or (now_ts - int(last_sig.get(b, 0))) < COOLDOWN_SECONDS:
            continue
        b_i, g_i = binance_active.get(b), gate_active.get(b)
        if b_i and g_i:
            ref = b_i if b_i["vol_usd"] >= g_i["vol_usd"] else g_i
        else:
            ref = b_i or g_i
        chg = ref["chg_24h"]
        if -2.0 <= chg <= 18.0:
            tot_vol = (b_i["vol_usd"] if b_i else 0.0) + (g_i["vol_usd"] if g_i else 0.0)
            eligible.append((b, tot_vol))

    eligible.sort(key=lambda x: x[1], reverse=True)
    scan_batch = [b for b, _ in eligible[:MAX_SCAN_COINS]]

    tuning = state.get("tuning", DEFAULT_TUNING)
    req_whale = tuning["min_whale_buy_defensive"] if regime["defensive"] else tuning["min_whale_buy_normal"]
    max_rsi = tuning["max_rsi"]
    min_tech = tuning.get("min_tech_score", 62)
    min_adx = float(tuning.get("min_adx", 19.0))
    min_mfi = float(tuning.get("min_mfi", 48.0))

    funding_map = fetch_funding_rates_map()

    tech_passed = []
    with ThreadPoolExecutor(max_workers=20) as ex:
        for res in ex.map(
            lambda b: analyze_tech_stage1(b, binance_active.get(b), gate_active.get(b), regime["btc_24h"], min_adx, min_mfi, regime["defensive"]),
            scan_batch
        ):
            if not res:
                continue
            f_rate = funding_map.get(res["base"])
            res["funding_rate_pct"] = f_rate
            funding_ok = (f_rate is None) or (f_rate <= MAX_FUNDING_RATE_PCT)
            if (
                res["rsi"] <= max_rsi
                and res["vol_consistent"]
                and res["tech_score"] >= min_tech
                and res["macd_bullish"]
                and funding_ok
            ):
                tech_passed.append(res)

    tech_passed.sort(key=lambda x: x["tech_score"], reverse=True)

    all_analyzed = []
    candidates = []
    with ThreadPoolExecutor(max_workers=15) as ex:
        for res in ex.map(enrich_whales_stage2, tech_passed[:35]):
            all_analyzed.append(res)
            flow_ok = (
                (res["taker_buy_pct"] >= req_whale and res["net_delta_usd"] > 0)
                or (res["twap_clusters"] >= 2 and res["taker_buy_pct"] >= 52.0 and res["net_delta_usd"] > 0)
            )
            if flow_ok and res["spread_pct"] <= MAX_SPREAD_PCT:
                candidates.append(res)

    candidates.sort(key=lambda x: (x["tech_score"], x["taker_buy_pct"], x["twap_clusters"]), reverse=True)
    top_candidates = candidates[:8]

    confirmed_candidates = []
    for c in top_candidates:
        mtf = check_4h_trend(c["base"], c["primary_exchange"])
        c.update(mtf)
        if mtf["bullish_4h"]:
            confirmed_candidates.append(c)

    log.info(
        f"قمع الفلترة V17: مسح {len(scan_batch)} -> فني 1H (منع القمم): {len(tech_passed)} -> "
        f"تدفق سيولة (≥{req_whale:.1f}%): {len(candidates)} -> تأكيد 4H: {len(confirmed_candidates)}"
    )

    if state.get("force_scan_report"):
        state["force_scan_report"] = False
        all_analyzed.sort(key=lambda x: (x["tech_score"], x["taker_buy_pct"]), reverse=True)
        top_watch = all_analyzed[:3]
        if top_watch:
            w_lines = ["🔎 <b>تقرير الفحص الفوري — أقوى 3 عملات في مناطق دخول صحية (بعيداً عن القمم):</b>\n"]
            for i, w in enumerate(top_watch, 1):
                w_lines.append(
                    f"{i}) <b>{w['base']}/USDT ({w['primary_exchange']})</b> — التقييم الفني: <b>{w['tech_score']}/100</b>\n"
                    f"   • السعر: <code>{w['price']}</code> (تراجع عن القمة: <b>-{w['pullback_from_peak_pct']}%</b>) | شراء فوري: <b>{w['taker_buy_pct']}%</b>\n"
                    f"   • ADX: <b>{w['adx']}</b> | MFI: <b>{w['mfi']}</b> | RSI: <b>{w['rsi']}</b> | حيتان: {w['whale_buys']}/{w['whale_sells']}"
                )
            send_telegram("\n".join(w_lines))
        else:
            send_telegram("🔎 <b>تقرير الفحص الفوري:</b> لا توجد عملات حققت شروط الدخول الآمن بعيداً عن القمم حالياً.")

    if not can_trade:
        save_state(state)
        return

    signals = select_signals_with_ai(state, regime, confirmed_candidates)
    if confirmed_candidates and not signals:
        log.info("Gemini لم يرجع إشارات للعملات المرشحة في هذه الدورة.")

    min_conf = 8
    max_picks = MAX_NEW_PICKS_DEFENSIVE if regime["defensive"] else MAX_NEW_PICKS_NORMAL
    valid_signals, cand_map = [], {c["base"]: c for c in confirmed_candidates}

    cap = float(state.get("capital_usd", DEFAULT_CAPITAL_USD))
    risk_pct = float(state.get("risk_pct", RISK_PER_TRADE_PCT))
    max_exposure_usd = cap * (MAX_TOTAL_EXPOSURE_PCT / 100.0)
    current_exposure_usd = sum(float(t.get("pos_usd", 0)) for t in state.get("active_trades", []))

    for sig in signals:
        base = str(sig.get("base", "")).upper().strip()
        conf = int(sig.get("confidence", 0))
        if base not in cand_map:
            continue
        if conf < min_conf:
            log.info(f"استبعاد {base} من Gemini: القناعة {conf}/10 أقل من {min_conf}.")
            continue

        c = cand_map[base]
        live_price = float(c["price"])
        entry_low = float(sig.get("entry_low", 0))
        entry_high = float(sig.get("entry_high", 0))
        tp1 = float(sig.get("tp1", 0))
        tp2 = float(sig.get("tp2", 0))
        sl = float(sig.get("sl", 0))

        if live_price <= 0:
            continue
        if entry_high <= 0 or abs(entry_high - live_price) / live_price > 0.02:
            entry_high = live_price

        if entry_low <= 0 or entry_low < entry_high * 0.96 or entry_low > entry_high:
            entry_low = format_price_smart(entry_high * 0.988)

        sl_pct = ((entry_high - sl) / entry_high) * 100.0 if (sl > 0 and sl < entry_high) else 0.0
        if sl_pct < MIN_SL_DIST_PCT or sl_pct > MAX_SL_DIST_PCT:
            fallback_sl = float(c.get("suggested_sl_atr", 0))
            fb_pct = ((entry_high - fallback_sl) / entry_high) * 100.0 if (fallback_sl > 0 and fallback_sl < entry_high) else 0.0
            if MIN_SL_DIST_PCT <= fb_pct <= MAX_SL_DIST_PCT:
                sl = fallback_sl
            else:
                sl = format_price_smart(entry_high * 0.968)

        risk = entry_high - sl
        sl_pct = (risk / entry_high) * 100.0
        min_req_tp1 = format_price_smart(entry_high + (risk * tuning["min_rr_ratio"]))
        if tp1 < min_req_tp1:
            if ((min_req_tp1 - entry_high) / entry_high) * 100.0 <= 7.5:
                tp1 = min_req_tp1

        min_req_tp2 = format_price_smart(entry_high + ((tp1 - entry_high) * 1.45))
        if tp2 < min_req_tp2:
            tp2 = min_req_tp2

        max_tp2 = format_price_smart(entry_high * (1.0 + MAX_TP2_GAIN_PCT / 100.0))
        if tp2 > max_tp2:
            tp2 = max_tp2

        reward = tp1 - entry_high
        rr_ratio = (reward / risk) if risk > 0 else 0.0

        if (
            MIN_SL_DIST_PCT <= sl_pct <= MAX_SL_DIST_PCT
            and sl < entry_high < tp1 < tp2
            and rr_ratio >= tuning["min_rr_ratio"]
        ):
            pos_usd, risk_usd = calculate_position_size(cap, risk_pct, entry_high, sl)
            if current_exposure_usd + pos_usd > max_exposure_usd:
                log.info(f"تخطي {base} لتجاوز سقف انكشاف المحفظة ({max_exposure_usd:,.0f}$).")
                continue
            current_exposure_usd += pos_usd
            valid_signals.append((sig, c, pos_usd, risk_usd, entry_low, entry_high, tp1, tp2, sl))
            if len(valid_signals) >= max_picks:
                break
        else:
            log.info(f"استبعاد {base}: SL {sl_pct:.2f}% | R:R {rr_ratio:.2f} (المطلوب {tuning['min_rr_ratio']}).")

    if valid_signals:
        state["last_signal_created_ts"] = now_ts
        mode_txt = "🛡️ وضع دفاعي ذكي" if regime["defensive"] else "🌊 وضع القناص وركوب الموجات V17"
        lines = [
            f"🎯 <b>رادار المنصتين (Binance + Gate.io) V17 — أقوى ({len(valid_signals)}) فرص</b>",
            f"🧭 الحالة: <b>{mode_txt}</b> | الخوف والطمع: <b>{regime['fng_val']}</b>",
            f"₿ البيتكوين: <b>{regime['btc_price']:,.0f}$</b> (24س: {regime['btc_24h']:+.2f}% | 1س: {regime['btc_1h']:+.2f}%)",
            f"💰 رأس المال: <b>{cap:,.0f}$</b> | المخاطرة: <b>{risk_pct}%</b>\n",
        ]
        now_str = datetime.now(CAIRO_TZ).strftime("%Y-%m-%d %H:%M")
        for idx, (sig, c, pos_usd, risk_usd, entry_low, entry_high, tp1, tp2, sl) in enumerate(valid_signals, 1):
            base = c["base"]
            exch = c["primary_exchange"]
            f_txt = f"<b>{c['funding_rate_pct']:+.4f}%</b>" if c.get("funding_rate_pct") is not None else "<b>Spot فقط</b>"

            lines.append(
                f"<b>{idx}) 💎 {base}/USDT | ⭐ القناعة: {sig['confidence']}/10 | 📈 التقييم الفني: {c['tech_score']}/100</b>\n"
                f"🟢 {html.escape(str(sig.get('risk_level', 'دخول صحي بعيداً عن القمة')))}\n"
                f"💡 <b>الاستراتيجية:</b> {html.escape(str(sig.get('strategy', 'Sniper V17 Smart Wave')))}\n"
                f"🏦 <b>المنصة:</b> {c['platforms']} (الرصد من <b>{exch}</b>) | سيولة: <b>{c['total_vol_m']} مليون $</b> | سبريد: <b>{c['spread_pct']}%</b>\n"
                f"💵 <b>السعر:</b> <code>{c['price']}</code> (تراجع عن آخر قمة: <b>-{c['pullback_from_peak_pct']}%</b> | مقابل BTC: <b>{c['rs_vs_btc']:+.1f}%</b>)\n"
                f"📐 <b>المؤشرات (1H + 4H):</b>\n"
                f"   • <b>قوة الاتجاه والسيولة:</b> ADX <b>{c['adx']}</b> (+DI: {c['plus_di']} / -DI: {c['minus_di']}) | MFI: <b>{c['mfi']}</b>\n"
                f"   • <b>فريم 4 ساعات:</b> {c['trend_4h']} (RSI 4H: <b>{c['rsi_4h']}</b>)\n"
                f"   • <b>فريم 1 ساعة:</b> {c['ema_trend']} (EMA20: <code>{c['ema20']}</code> | EMA50: <code>{c['ema50']}</code>)\n"
                f"   • <b>الزخم والفوليوم:</b> RSI <b>{c['rsi']}</b> | MACD: <b>{c['macd_status']}</b> | فوليوم: <b>{c['vol_spike_ratio']}x</b>\n"
                f"   • <b>البولينجر باند:</b> موقع السعر <b>{c['bb_pos_pct']}%</b> (<code>{c['bb_lower']}</code> - <code>{c['bb_upper']}</code>)\n"
                f"🐋 <b>المحافظ والتجميع ({exch}):</b> شراء فوري <b>{c['taker_buy_pct']}%</b> | تجميع مقسّم (TWAP): <b>{c['twap_clusters']} موجات</b> | حيتان: {c['whale_buys']}/{c['whale_sells']} | تمويل: {f_txt}\n"
                f"📊 <b>قراءة المؤشرات:</b> {html.escape(str(sig.get('tech_read', '')))}\n"
                f"🧠 <b>قراءة المحافظ:</b> {html.escape(str(sig.get('whale_read', '')))}\n"
                f"🎯 <b>الخطة:</b> دخول <code>{entry_low}</code> - <code>{entry_high}</code>\n"
                f"   • هدف 1 (تأمين): <code>{tp1}</code> (<b>+{((tp1 - entry_high) / entry_high) * 100.0:.1f}%</b>) | هدف 2 (انطلاق مفتوح 🚀): <code>{tp2}</code> (<b>+{((tp2 - entry_high) / entry_high) * 100.0:.1f}%+</b>)\n"
                f"   • وقف خسارة: <code>{sl}</code> (<b>{((sl - entry_high) / entry_high) * 100.0:.1f}%</b>)\n"
                f"🧮 <b>حاسبة الدخول (لرأس مال {cap:,.0f}$):</b> ادخل بمبلغ <b>{pos_usd:,.0f}$</b> (أقصى خسارة عند SL = <b>{risk_usd:,.1f}$</b>)\n"
                f"⚠️ <b>ملاحظة المخاطر:</b> {html.escape(str(sig.get('risk_note', '')))}\n"
            )
            state["last_signal_time"][base] = now_ts
            state["active_trades"].append({
                "base": base,
                "exchange": exch,
                "strategy": str(sig.get("strategy", "Sniper V17 Smart Wave")),
                "entry": entry_high,
                "highest_price": entry_high,
                "tp1": tp1,
                "tp2": tp2,
                "sl": sl,
                "sl_initial": sl,
                "atr_val": round(float(c.get("atr_val", 0)), 8),
                "pos_usd": pos_usd,
                "entry_adx": c["adx"],
                "entry_mfi": c["mfi"],
                "entry_rsi": c["rsi"],
                "entry_whale": c["taker_buy_pct"],
                "entry_score": c["tech_score"],
                "tp1_hit": False,
                "tp2_hit": False,
                "whale_warned": False,
                "opened_ts": now_ts,
                "opened_at": now_str
            })
            append_csv_history({
                "timestamp": now_str,
                "event": "OPEN",
                "base": base,
                "exchange": exch,
                "strategy": str(sig.get("strategy", "Sniper V17 Smart Wave")),
                "confidence": sig["confidence"],
                "tech_score": c["tech_score"],
                "adx": c["adx"],
                "mfi": c["mfi"],
                "rsi": c["rsi"],
                "taker_buy_pct": c["taker_buy_pct"],
                "entry": entry_high,
                "tp1": tp1,
                "tp2": tp2,
                "sl_initial": sl,
                "sl_final": sl,
                "tp1_hit": False,
            })
        send_telegram("\n".join(lines))

    log.info(f"انتهت الدورة V17 | طلبات Gemini: {GEMINI_CALL_COUNT} | إشارات مرسلة: {len(valid_signals)} | الوقت: {round(time.time() - start_t, 1)}ث")
    save_state(state)


if __name__ == "__main__":
    main()
