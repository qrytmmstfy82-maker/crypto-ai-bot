# -*- coding: utf-8 -*-
import os
import io
import csv
import time
import html
import json
import logging
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor
import requests
from requests.adapters import HTTPAdapter

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "").strip()
CHAT_ID = os.environ.get("CHAT_ID", "").strip()
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GIST_ID = os.environ.get("GIST_ID", "").strip()
GIST_TOKEN = os.environ.get("GIST_TOKEN", "").strip()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.environ.get("STATE_FILE") or os.path.join(BASE_DIR, "state.json")
HISTORY_CSV_FILE = os.path.join(BASE_DIR, "signals_history.csv")

GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "").strip() or "gemini-3.1-flash-lite-preview"
GEMINI_FALLBACK_MODELS = [
    "gemini-2.5-flash-lite",
    "gemini-3-flash-preview",
    "gemini-2.5-pro",
    "gemini-3.1-pro-preview",
]
IGNORED_MODELS = {"gemini-2.0-flash", "gemini-1.5-flash", "gemini-1.5-pro", "gemini-2.5-flash"}


def clean_url(url):
    for ch in ("\u200b", "\u200c", "\u200d", "\u200e", "\u200f", "\ufeff"):
        url = url.replace(ch, "")
    return url.strip()


BINANCE_API = clean_url("https://data-api.binance.vision")
BINANCE_FAPI = clean_url("https://fapi.binance.com")
GATE_API = clean_url("https://api.gateio.ws/api/v4")
FNG_API = clean_url("https://api.alternative.me/fng/?limit=1")
COINGECKO_API = clean_url("https://api.coingecko.com/api/v3")

NEWS_FEEDS = [
    ("The Block", "https://www.theblock.co/rss.xml"),
    ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
    ("Cointelegraph", "https://cointelegraph.com/rss"),
    ("Decrypt", "https://decrypt.co/feed"),
    ("CryptoSlate", "https://cryptoslate.com/feed/"),
]

DEFAULT_CAPITAL_USD = 5000.0
RISK_PER_TRADE_PCT = 1.0
MAX_POSITION_PCT = 20.0
MAX_TOTAL_EXPOSURE_PCT = 65.0
MAX_EXCHANGE_EXPOSURE_PCT = 50.0
ROUND_TRIP_FEE_PCT = 0.20
MIN_VOLUME_USD = 500_000
MAX_SCAN_COINS = 450
MAX_SPREAD_PCT = 0.25
MAX_FUNDING_RATE_PCT = 0.06
MAX_TP1_GAIN_PCT = 7.5
MAX_TP2_GAIN_PCT = 14.0
MIN_SL_DIST_PCT = 2.2
MAX_SL_DIST_PCT = 6.5
MAX_ACTIVE_TRADES = 8
MAX_NEW_PICKS_BULL = 3
MAX_NEW_PICKS_DIP = 2
COOLDOWN_SECONDS = 3 * 3600
LOSS_BLACKLIST_SECONDS = 12 * 3600
STALE_TRADE_SECONDS = 36 * 3600
TUNING_COOLDOWN_SECONDS = 12 * 3600
MAX_CSV_ROWS = 500

DEFAULT_TUNING = {
    "min_whale_buy_normal": 52.0,
    "min_whale_buy_defensive": 54.5,
    "max_rsi_dip": 35.0,
    "max_bb_pos_dip": 22.0,
    "max_rsi_mom": 63.0,
    "min_adx_mom": 19.0,
    "min_mfi_mom": 48.0,
    "min_rr_ratio": 1.35,
    "min_score": 58,
}

try:
    CAIRO_TZ = ZoneInfo("Africa/Cairo")
except Exception:
    CAIRO_TZ = timezone(timedelta(hours=2))

STABLE_BASES = {
    "USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDP", "USDE", "USD1",
    "RWUSD", "USD0", "USDD", "PYUSD", "RLUSD", "GUSD", "FRAX", "LUSD", "CRVUSD",
    "EUR", "EURI", "AEUR", "PAXG", "XAUT", "WBTC", "WETH", "BETH", "WBETH"
}
LEVERAGED_SUFFIXES = ("UP", "DOWN", "BULL", "BEAR", "3L", "3S", "5L", "5S")

# أسهم البورصة المرمّزة على Binance (bStocks) لتجنب الفجوات السعرية وساعات السوق الأمريكي
BSTOCK_TICKERS = {
    "CRWVB", "CRCLB", "NVDAB", "MSTRB", "COINB", "AAPLB", "TSLAB", "MSFTB",
    "AMZNB", "GOOGLB", "METAB", "NFLXB", "AMDB", "INTCB", "PLTRB", "HOOD",
    "HOODB", "MARAB", "RIOTB", "CLSKB", "GMEB", "AMCB", "SPYB", "QQQB", "MSTR"
}
US_EQUITY_ROOTS = {
    "CRWV", "CRCL", "NVDA", "MSTR", "COIN", "AAPL", "TSLA", "MSFT", "AMZN",
    "GOOGL", "GOOG", "META", "NFLX", "AMD", "INTC", "PLTR", "HOOD", "MARA",
    "RIOT", "CLSK", "GME", "AMC", "SPY", "QQQ", "IBIT", "FBTC", "BABA", "NIO"
}

ETHICAL_BLOCKED_BASES = {
    "FUN", "WIN", "DICE", "BET", "RLB", "ROLLBIT", "BETS", "AZUR", "SX", "DG",
    "TABOO", "PORN", "XXX", "CUMMIES", "NSFW", "TIT", "SEXY", "SPANK", "INTIMATE",
    "BEER", "WINE", "VODKA", "RUM", "WEED", "POT", "CBD", "THC", "CANNABIS", "HEMP",
    "DOPE", "HIGH", "BONG", "420",
    "AAVE", "COMP", "MKR", "VENUS", "XVS", "RDNT", "ALPACA", "CREAM", "KAVA", "BENQI", "QI"
}
ETHICAL_BLOCKED_SUBSTRINGS = (
    "PORN", "XXX", "SEXY", "NSFW", "TABOO", "BET", "CASINO", "DICE", "POKER",
    "SLOT", "GAMBL", "LOTTO", "BEER", "WINE", "WEED", "CANNAB", "VODKA"
)
BLOCKED_CG_KEYWORDS = (
    "gambling", "casino", "betting", "sportsbook", "lottery",
    "adult", "nsfw", "porn", "erotic",
    "cannabis", "marijuana", "alcohol", "beer", "wine",
    "lending/borrowing", "lending & borrowing", "money market", "decentralized lending", "borrowing protocol"
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
log = logging.getLogger("SniperV22")

SESSION = requests.Session()
SESSION.trust_env = False
SESSION.mount("https://", HTTPAdapter(pool_connections=50, pool_maxsize=50, max_retries=2))
SESSION.mount("http://", HTTPAdapter(pool_connections=10, pool_maxsize=10, max_retries=2))
SESSION.headers.update({"User-Agent": "SniperV22ActiveDaily/2.2.4-Hardened"})
GEMINI_CALL_COUNT = 0
COINGECKO_CACHE = {}
GIST_CSV_BUFFER = ""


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


def classify_pnl_result(pnl_val, outcome=""):
    """تصنيف دقيق للنتيجة: يميز التعادل المؤمّن (مع هامش الانزلاق السعري) عن الربح والخسارة الحقيقية."""
    p = round(float(pnl_val), 2)
    is_real_win = p > 0.10
    is_real_loss = (p < -0.15) and (outcome != "BREAKEVEN_LOCKED")
    return is_real_win, is_real_loss


def default_lifetime_stats():
    return {
        "total": 0,
        "wins": 0,
        "losses": 0,
        "evens": 0,
        "net_pnl": 0.0,
        "sum_win_pnl": 0.0,
        "sum_loss_pnl": 0.0,
        "by_exchange": {},
        "by_strategy": {},
    }


def default_state():
    return {
        "version": "V22_4_HARDENED",
        "paused": False,
        "news_enabled": True,
        "force_scan_report": False,
        "capital_usd": DEFAULT_CAPITAL_USD,
        "risk_pct": RISK_PER_TRADE_PCT,
        "last_update_id": 0,
        "last_daily_report_date": "",
        "last_gemini_alert_ts": 0,
        "last_trusted_news_alert": 0,
        "last_depeg_alert": 0,
        "last_signal_created_ts": int(time.time()),
        "last_tuning_ts": 0,
        "seen_news_links": [],
        "seen_news_titles": [],
        "last_signal_time": {},
        "loss_blacklist": {},
        "shariah_cache": {},
        "tuning": dict(DEFAULT_TUNING),
        "lifetime_stats": default_lifetime_stats(),
        "strategy_stats": {},
        "exchange_stats": {"Binance": {"wins": 0, "losses": 0}, "Gate.io": {"wins": 0, "losses": 0}},
        "learning_log": [
            "ترقية النظام إلى Sniper V22.4: درع الانهيار اليومي (Daily Crash Shield) + حظر bStocks + قفل التعادل الحقيقي الصارم."
        ],
        "past_decisions": [],
        "active_trades": [],
    }


def _apply_state_migrations(base, data):
    is_old_version = data.get("version") not in (
        "V20_DUAL_ENGINE", "V21_DUAL_ENGINE", "V22_ACTIVE_ANTISPOOF",
        "V22_2_HARDENED", "V22_3_HARDENED", "V22_4_HARDENED"
    )
    for k, v in data.items():
        if k == "tuning":
            if is_old_version:
                base["tuning"] = dict(DEFAULT_TUNING)
            elif isinstance(v, dict):
                base["tuning"].update(v)
        elif k == "lifetime_stats":
            if isinstance(v, dict):
                base["lifetime_stats"].update(v)
        else:
            base[k] = v
    base["version"] = "V22_4_HARDENED"
    base.setdefault("shariah_cache", {})
    base.setdefault("seen_news_titles", [])
    base.setdefault("last_trusted_news_alert", 0)
    base.setdefault("last_depeg_alert", 0)
    base.setdefault("lifetime_stats", default_lifetime_stats())
    base["tuning"]["min_whale_buy_normal"] = max(50.5, min(float(base["tuning"].get("min_whale_buy_normal", 52.0)), 56.5))
    base["tuning"]["min_whale_buy_defensive"] = max(52.0, min(float(base["tuning"].get("min_whale_buy_defensive", 54.5)), 59.0))
    base["tuning"]["max_rsi_dip"] = max(29.0, min(float(base["tuning"].get("max_rsi_dip", 35.0)), 39.0))
    base["tuning"]["max_bb_pos_dip"] = max(14.0, min(float(base["tuning"].get("max_bb_pos_dip", 22.0)), 28.0))
    base["tuning"]["max_rsi_mom"] = max(58.0, min(float(base["tuning"].get("max_rsi_mom", 63.0)), 66.0))
    base["tuning"]["min_score"] = max(54, min(int(base["tuning"].get("min_score", 58)), 66))
    base["tuning"]["min_rr_ratio"] = max(1.25, min(float(base["tuning"].get("min_rr_ratio", 1.35)), 1.50))
    return base


def _trim_csv_text(csv_text, max_rows=MAX_CSV_ROWS):
    lines = [ln for ln in csv_text.splitlines() if ln.strip()]
    if len(lines) <= max_rows + 1:
        return "\n".join(lines) + ("\n" if lines else "")
    header = lines[0]
    kept = lines[-max_rows:]
    return "\n".join([header] + kept) + "\n"


def _seed_lifetime_stats_from_history(migrated):
    """ترحيل الصفقات المغلقة السابقة مرة واحدة إلى lifetime_stats عند الترقية من نسخة أقدم."""
    lt = migrated.setdefault("lifetime_stats", default_lifetime_stats())
    if int(lt.get("total", 0)) > 0:
        return

    historical_rows = []
    if GIST_CSV_BUFFER.strip():
        try:
            reader = csv.DictReader(io.StringIO(GIST_CSV_BUFFER))
            for row in reader:
                if row.get("event") == "CLOSE" and row.get("pnl_pct") not in (None, ""):
                    historical_rows.append({
                        "exchange": row.get("exchange") or "Binance",
                        "strategy": row.get("strategy") or "Dual Engine",
                        "outcome": row.get("outcome") or "",
                        "pnl_pct": float(row["pnl_pct"]),
                    })
        except Exception:
            pass

    if not historical_rows:
        for d in migrated.get("past_decisions", []):
            if d.get("pnl_pct") is not None:
                historical_rows.append({
                    "exchange": d.get("exchange") or "Binance",
                    "strategy": d.get("strategy") or "Dual Engine",
                    "outcome": d.get("outcome") or "",
                    "pnl_pct": float(d["pnl_pct"]),
                })

    if not historical_rows:
        return

    for r in historical_rows:
        p = round(float(r["pnl_pct"]), 2)
        ex = r["exchange"]
        st = r["strategy"]
        is_real_win, is_real_loss = classify_pnl_result(p, r.get("outcome", ""))

        lt["total"] = int(lt.get("total", 0)) + 1
        lt["net_pnl"] = round(float(lt.get("net_pnl", 0.0)) + p, 2)

        ex_d = lt.setdefault("by_exchange", {}).setdefault(ex, {"w": 0, "l": 0, "pnl": 0.0})
        st_d = lt.setdefault("by_strategy", {}).setdefault(st, {"w": 0, "l": 0, "pnl": 0.0})
        ex_d["pnl"] = round(float(ex_d.get("pnl", 0.0)) + p, 2)
        st_d["pnl"] = round(float(st_d.get("pnl", 0.0)) + p, 2)

        if is_real_win:
            lt["wins"] = int(lt.get("wins", 0)) + 1
            lt["sum_win_pnl"] = round(float(lt.get("sum_win_pnl", 0.0)) + p, 2)
            ex_d["w"] = int(ex_d.get("w", 0)) + 1
            st_d["w"] = int(st_d.get("w", 0)) + 1
        elif is_real_loss:
            lt["losses"] = int(lt.get("losses", 0)) + 1
            lt["sum_loss_pnl"] = round(float(lt.get("sum_loss_pnl", 0.0)) + p, 2)
            ex_d["l"] = int(ex_d.get("l", 0)) + 1
            st_d["l"] = int(st_d.get("l", 0)) + 1
        else:
            lt["evens"] = int(lt.get("evens", 0)) + 1


def load_state():
    global GIST_CSV_BUFFER
    base = default_state()

    if GIST_ID and GIST_TOKEN:
        try:
            r = SESSION.get(
                f"https://api.github.com/gists/{GIST_ID}",
                headers={"Authorization": f"Bearer {GIST_TOKEN}", "Accept": "application/vnd.github+json"},
                timeout=12
            )
            if r.ok:
                files = r.json().get("files", {})
                if "signals_history.csv" in files:
                    GIST_CSV_BUFFER = _trim_csv_text(files["signals_history.csv"].get("content", ""))
                if "state.json" in files:
                    raw_content = files["state.json"].get("content", "").strip()
                    if raw_content:
                        data = json.loads(raw_content)
                        if isinstance(data, dict) and data:
                            migrated = _apply_state_migrations(base, data)
                            _seed_lifetime_stats_from_history(migrated)
                            migrated["_gist_load_failed"] = False
                            return migrated
                if os.path.exists(STATE_FILE):
                    with open(STATE_FILE, "r", encoding="utf-8") as f:
                        local_data = json.load(f)
                    if isinstance(local_data, dict):
                        migrated = _apply_state_migrations(base, local_data)
                        _seed_lifetime_stats_from_history(migrated)
                        migrated["_gist_load_failed"] = False
                        return migrated
                base["_gist_load_failed"] = False
                return base
            else:
                log.warning(f"تعذر قراءة Secret Gist (HTTP {r.status_code}) — تفعيل درع منع الكتابة فوق الذاكرة")
                base["_gist_load_failed"] = True
                return base
        except Exception as e:
            log.warning(f"خطأ أثناء قراءة Secret Gist ({type(e).__name__}: {e}) — تفعيل درع منع الكتابة")
            base["_gist_load_failed"] = True
            return base

    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                migrated = _apply_state_migrations(base, data)
                _seed_lifetime_stats_from_history(migrated)
                return migrated
        except Exception as e:
            log.warning(f"تعذر قراءة الذاكرة ({type(e).__name__}: {e})")
    return base


def save_state(state):
    global GIST_CSV_BUFFER
    if state.get("_gist_load_failed"):
        log.warning("🛡️ تم تخطي الحفظ في Gist لحماية الصفقات المفتوحة من المسح بسبب فشل القراءة الأولية.")
        return

    clean_state = {k: v for k, v in state.items() if not k.startswith("_")}
    if GIST_ID and GIST_TOKEN:
        try:
            files_payload = {
                "state.json": {"content": json.dumps(clean_state, ensure_ascii=False, indent=2)}
            }
            if GIST_CSV_BUFFER:
                GIST_CSV_BUFFER = _trim_csv_text(GIST_CSV_BUFFER)
                files_payload["signals_history.csv"] = {"content": GIST_CSV_BUFFER}
            r = SESSION.patch(
                f"https://api.github.com/gists/{GIST_ID}",
                headers={"Authorization": f"Bearer {GIST_TOKEN}", "Accept": "application/vnd.github+json"},
                json={"files": files_payload},
                timeout=15
            )
            if r.ok:
                return
            log.warning(f"فشل الحفظ في Secret Gist (HTTP {r.status_code})")
        except Exception as e:
            log.error(f"خطأ أثناء الحفظ في Secret Gist ({type(e).__name__}: {e})")

    tmp_file = f"{STATE_FILE}.tmp"
    try:
        with open(tmp_file, "w", encoding="utf-8") as f:
            json.dump(clean_state, f, ensure_ascii=False, indent=2)
        os.replace(tmp_file, STATE_FILE)
    except Exception as e:
        log.error(f"فشل حفظ الذاكرة ({type(e).__name__}: {e})")


def append_csv_history(row_dict):
    global GIST_CSV_BUFFER
    fieldnames = [
        "timestamp", "event", "base", "exchange", "strategy", "confidence",
        "tech_score", "adx", "mfi", "rsi", "taker_buy_pct",
        "entry", "tp1", "tp2", "sl_initial", "sl_final", "tp1_hit", "outcome", "pnl_pct"
    ]
    if GIST_ID and GIST_TOKEN:
        try:
            out = io.StringIO()
            writer = csv.DictWriter(out, fieldnames=fieldnames)
            if not GIST_CSV_BUFFER.strip():
                writer.writeheader()
            writer.writerow({k: row_dict.get(k, "") for k in fieldnames})
            GIST_CSV_BUFFER = _trim_csv_text(GIST_CSV_BUFFER + out.getvalue())
            return
        except Exception as e:
            log.warning(f"تعذر التدوين في سجل Gist ({type(e).__name__}: {e})")

    try:
        file_exists = os.path.exists(HISTORY_CSV_FILE)
        with open(HISTORY_CSV_FILE, "a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            if not file_exists:
                writer.writeheader()
            writer.writerow({k: row_dict.get(k, "") for k in fieldnames})
    except Exception as e:
        log.warning(f"تعذر التدوين في CSV ({type(e).__name__}: {e})")


def fetch_coingecko_profile(symbol):
    """جلب بيانات وتصنيفات المشروع تلقائياً من CoinGecko مع وسم نجاح/فشل الاتصال."""
    sym = symbol.upper().replace("/USDT", "").replace("USDT", "").strip()
    if sym in COINGECKO_CACHE:
        return COINGECKO_CACHE[sym]

    profile = {"name": sym, "categories": [], "description": "", "ok": False}
    try:
        r = SESSION.get(f"{COINGECKO_API}/search", params={"query": sym}, timeout=8)
        if r.ok:
            coins = r.json().get("coins", [])
            exact = [c for c in coins if str(c.get("symbol", "")).upper() == sym]
            target_coin = exact[0] if exact else (coins[0] if coins else None)
            if target_coin and target_coin.get("id"):
                cg_id = target_coin["id"]
                profile["name"] = target_coin.get("name", sym)
                r2 = SESSION.get(
                    f"{COINGECKO_API}/coins/{cg_id}",
                    params={"localization": "false", "tickers": "false", "market_data": "false", "community_data": "false", "developer_data": "false"},
                    timeout=8
                )
                if r2.ok:
                    c_data = r2.json()
                    profile["categories"] = [c for c in (c_data.get("categories") or []) if c]
                    raw_desc = (c_data.get("description") or {}).get("en", "")
                    profile["description"] = raw_desc[:900]
                    profile["ok"] = True
            elif not coins:
                profile["ok"] = True
        time.sleep(0.5)
    except Exception as e:
        log.warning(f"تعذر جلب بيانات CoinGecko لـ {sym}: {e}")

    if profile["ok"]:
        COINGECKO_CACHE[sym] = profile
    return profile


def auto_verify_coin_shariah(state, symbol, use_ai_for_unknown=False):
    """فحص شرعي تلقائي شامل لا يحفظ في الكاش الدائم عند فشل اتصال CoinGecko."""
    sym = symbol.upper().replace("/USDT", "").replace("USDT", "").strip()
    if not sym:
        return False, "رمز فارغ", {}

    if sym in ETHICAL_BLOCKED_BASES or any(sub in sym for sub in ETHICAL_BLOCKED_SUBSTRINGS):
        return False, "العملة مدرجة في قائمة الأنشطة المحظورة شرعاً (قمار/ربا/محتوى محرم)", {"project_name": sym, "sector_ar": "محظور"}

    cache = state.setdefault("shariah_cache", {})
    now_ts = int(time.time())
    cached = cache.get(sym)
    if isinstance(cached, dict) and (now_ts - int(cached.get("ts", 0))) < 30 * 86400:
        return bool(cached.get("allowed", True)), str(cached.get("reason_ar", "")), cached

    cg = fetch_coingecko_profile(sym)
    cats_lower = " | ".join(cg["categories"]).lower()
    desc_lower = cg["description"].lower()

    for kw in BLOCKED_CG_KEYWORDS:
        if kw in cats_lower or kw in desc_lower:
            info = {
                "allowed": False,
                "verdict": "HARAM",
                "project_name": cg["name"],
                "sector_ar": ", ".join(cg["categories"][:3]) or kw,
                "project_summary_ar": f"مشروع {cg['name']} يرتبط بنشاط ({kw}) المخالف للضوابط الشرعية.",
                "reason_ar": f"تصنيف/وصف المشروع يتضمن ({kw})",
                "ts": now_ts
            }
            cache[sym] = info
            return False, info["reason_ar"], info

    sector_txt = ", ".join(cg["categories"][:2]) if cg["categories"] else "تقنية / بلوكتشين"
    if not use_ai_for_unknown:
        info = {
            "allowed": True,
            "verdict": "HALAL",
            "project_name": cg["name"],
            "sector_ar": sector_txt,
            "project_summary_ar": f"مشروع {cg['name']} ({sector_txt})",
            "reason_ar": "اجتازت الفحص المبدئي لبيانات CoinGecko" if cg.get("ok") else "فحص مبدئي مؤقت (بانتظار استجابة CoinGecko)",
            "ts": now_ts
        }
        if cg.get("ok"):
            cache[sym] = info
        return True, info["reason_ar"], info

    prompt = f"""
افحص عملة **{sym}** ({cg['name']}) شرعياً:
- التصنيفات: {json.dumps(cg['categories'], ensure_ascii=False)}
- الوصف: "{cg['description']}"
القواعد: HARAM (allowed: false) للقمار/المراهنات، محتوى البالغين، الخمور/المخدرات، أو الإقراض الربوي (Lending/Borrowing). غير ذلك HALAL (allowed: true).
أرجع JSON فقط:
{{"allowed": true, "verdict": "HALAL", "project_name": "{cg['name']}", "sector_ar": "القطاع بالعربية", "project_summary_ar": "وصف سطر بالعربية", "reason_ar": "سبب الحكم"}}
"""
    ai_res = call_gemini(state, prompt)
    if isinstance(ai_res, dict):
        allowed = bool(ai_res.get("allowed", True)) and str(ai_res.get("verdict", "HALAL")).upper() != "HARAM"
        info = {
            "allowed": allowed,
            "verdict": "HALAL" if allowed else "HARAM",
            "project_name": str(ai_res.get("project_name") or cg["name"]),
            "sector_ar": str(ai_res.get("sector_ar") or sector_txt),
            "project_summary_ar": str(ai_res.get("project_summary_ar") or ""),
            "reason_ar": str(ai_res.get("reason_ar") or "نشاط تقني مباح"),
            "ts": now_ts
        }
        if cg.get("ok") or not allowed:
            cache[sym] = info
        return allowed, info["reason_ar"], info

    return True, "نشاط تقني مباح", {"project_name": cg["name"], "sector_ar": sector_txt}


def cleanup_non_compliant_active_trades(state, binance_all, gate_all):
    """مراجعة تلقائية للصفقات المفتوحة وإغلاق أي عملة يثبت أن نشاطها محرم شرعاً."""
    active = state.get("active_trades", [])
    if not active:
        return
    remaining = []
    removed_msgs = []
    for tr in active:
        sym = tr["base"]
        allowed, reason, _ = auto_verify_coin_shariah(state, sym, use_ai_for_unknown=False)
        if not allowed:
            ex = tr.get("exchange", "Binance")
            entry = float(tr["entry"])
            cur_info = (gate_all or {}).get(sym) if ex == "Gate.io" else (binance_all or {}).get(sym)
            cur_p = cur_info["price"] if cur_info else entry
            net_pnl = (((cur_p - entry) / entry) * 100.0) - ROUND_TRIP_FEE_PCT
            record_trade_outcome(state, tr, "SHARIAH_AUTO_CLOSE", net_pnl)
            removed_msgs.append(
                f"🚫 <b>تم إغلاق صفقة {sym}/USDT ({ex}) تلقائياً</b> (صافي الربح/الخسارة: <b>{net_pnl:+.2f}%</b>)\n"
                f"• <b>السبب:</b> {html.escape(reason)}"
            )
        else:
            remaining.append(tr)

    if removed_msgs:
        state["active_trades"] = remaining
        send_telegram("🛡️ <b>تنبيه الفلتر الشرعي التلقائي (تنظيف المحفظة):</b>\n\n" + "\n\n".join(removed_msgs))


def build_stats_report(state):
    lt = state.get("lifetime_stats") or {}
    if int(lt.get("total", 0)) > 0:
        total = int(lt["total"])
        wins = int(lt.get("wins", 0))
        losses = int(lt.get("losses", 0))
        evens = int(lt.get("evens", 0))
        counted = wins + losses
        win_rate = (wins / counted * 100.0) if counted > 0 else 0.0
        net_pnl = float(lt.get("net_pnl", 0.0))
        avg_win = (float(lt.get("sum_win_pnl", 0.0)) / wins) if wins > 0 else 0.0
        avg_loss = (float(lt.get("sum_loss_pnl", 0.0)) / losses) if losses > 0 else 0.0
        ex_summary = lt.get("by_exchange") or {}
        st_summary = lt.get("by_strategy") or {}
    else:
        closed_rows = []
        if GIST_CSV_BUFFER.strip():
            try:
                reader = csv.DictReader(io.StringIO(GIST_CSV_BUFFER))
                for row in reader:
                    if row.get("event") == "CLOSE" and row.get("pnl_pct") not in (None, ""):
                        closed_rows.append({
                            "exchange": row.get("exchange", "Binance"),
                            "strategy": row.get("strategy", "Dual Engine"),
                            "outcome": row.get("outcome", ""),
                            "pnl_pct": float(row.get("pnl_pct", 0.0)),
                        })
            except Exception:
                pass
        if not closed_rows:
            for d in state.get("past_decisions", []):
                closed_rows.append({
                    "exchange": d.get("exchange", "Binance"),
                    "strategy": d.get("strategy", "Dual Engine"),
                    "outcome": d.get("outcome", ""),
                    "pnl_pct": float(d.get("pnl_pct", 0.0)),
                })

        if not closed_rows:
            return (
                "📊 <b>إحصائيات الأداء الصافية (Sniper V22.4)</b>\n\n"
                "لا توجد صفقات مغلقة مسجّلة حتى الآن.\n"
                f"• الصفقات المفتوحة حالياً: <b>{len(state.get('active_trades', []))}</b>"
            )

        total = len(closed_rows)
        win_list, loss_list = [], []
        ex_summary, st_summary = {}, {}
        for r in closed_rows:
            p = r["pnl_pct"]
            is_real_win, is_real_loss = classify_pnl_result(p, r.get("outcome", ""))
            ex = r["exchange"] or "Binance"
            ex_d = ex_summary.setdefault(ex, {"w": 0, "l": 0, "pnl": 0.0})
            ex_d["pnl"] += p

            st = r["strategy"] or "Dual Engine"
            st_d = st_summary.setdefault(st, {"w": 0, "l": 0, "pnl": 0.0})
            st_d["pnl"] += p

            if is_real_win:
                win_list.append(p)
                ex_d["w"] += 1
                st_d["w"] += 1
            elif is_real_loss:
                loss_list.append(p)
                ex_d["l"] += 1
                st_d["l"] += 1

        wins, losses = len(win_list), len(loss_list)
        evens = total - wins - losses
        counted = wins + losses
        win_rate = (wins / counted * 100.0) if counted > 0 else 0.0
        net_pnl = sum(r["pnl_pct"] for r in closed_rows)
        avg_win = (sum(win_list) / wins) if wins > 0 else 0.0
        avg_loss = (sum(loss_list) / losses) if losses > 0 else 0.0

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
        f"📊 <b>التقرير الإحصائي الدائم بعد خصم العمولات — Sniper V22.4</b>\n\n"
        f"• إجمالي الصفقات المغلقة: <b>{total}</b> (ربح: <b>{wins}</b> ✅ | خسارة: <b>{losses}</b> 🛑 | تعادل مؤمّن: <b>{evens}</b> 🔒)\n"
        f"• نسبة النجاح الصافية: <b>{win_rate:.1f}%</b>\n"
        f"• صافي الربح التراكمي (بعد خصم {ROUND_TRIP_FEE_PCT}% رسوم): <b>{net_pnl:+.2f}%</b>\n"
        f"• متوسط الصفقة الرابحة: <b>{avg_win:+.2f}%</b> | الخاسرة: <b>{avg_loss:+.2f}%</b>\n\n"
        f"🏦 <b>الأداء حسب المنصة:</b>\n" + ("\n".join(ex_lines) if ex_lines else "• لا يوجد") + "\n\n"
        f"🎯 <b>أبرز الاستراتيجيات:</b>\n" + ("\n".join(st_lines) if st_lines else "• لا يوجد")
    )


def _split_block_safely(block, limit=3900):
    parts = []
    cur = ""
    for line in block.split("\n"):
        if len(cur) + len(line) + 1 <= limit:
            cur = f"{cur}\n{line}" if cur else line
        else:
            if cur:
                parts.append(cur)
            cur = line[:limit]
    if cur:
        parts.append(cur)
    return parts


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
                chunks.extend(_split_block_safely(block, 3900))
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


def check_coin_shariah_and_project(state, symbol, binance_all=None, gate_all=None):
    """فحص يدوي فوري عند طلب المستخدم /check."""
    sym = symbol.upper().replace("/USDT", "").replace("USDT", "").strip()
    if not sym:
        return "⚠️ اكتب رمز العملة بعد الأمر مثل: <code>/check BEAT</code>"

    if is_tokenized_stock_base(sym):
        return (
            f"🏦 <b>تنبيه أصول البورصة المرمّزة — {html.escape(sym)}</b>\n"
            f"• <b>الحالة:</b> 🚫 <b>مستبعد تلقائياً من التداول</b>\n"
            f"• <b>السبب:</b> هذا الرمز يمثل سهماً أمريكياً مرمّزاً (bStock) وليس عملة رقمية، ويخضع لساعات البورصة الأمريكية وفجواتها السعرية."
        )

    state.get("shariah_cache", {}).pop(sym, None)
    COINGECKO_CACHE.pop(sym, None)
    allowed, reason, info = auto_verify_coin_shariah(state, sym, use_ai_for_unknown=True)

    b_info = (binance_all or {}).get(sym)
    g_info = (gate_all or {}).get(sym)
    market_line = ""
    if b_info or g_info:
        parts = []
        if b_info:
            parts.append(f"Binance: <code>{b_info['price']}</code> ({b_info['chg_24h']:+.1f}%)")
        if g_info:
            parts.append(f"Gate.io: <code>{g_info['price']}</code> ({g_info['chg_24h']:+.1f}%)")
        market_line = "\n💵 <b>السعر الحي:</b> " + " | ".join(parts)

    badge = "✅ <b>مباحة النشاط (تجوز المضاربة الفورية Spot)</b>" if allowed else "🚫 <b>محرمة النشاط (مستبعدة تلقائياً)</b>"
    proj_name = info.get("project_name", sym)
    sector = info.get("sector_ar", "غير محدد")
    summary = info.get("project_summary_ar", "")

    return (
        f"🕌 <b>الفحص الشرعي والتعريفي — {html.escape(sym)} ({html.escape(str(proj_name))})</b>\n"
        f"• <b>النتيجة:</b> {badge}{market_line}\n"
        f"• <b>القطاع:</b> {html.escape(str(sector))}\n"
        f"• <b>طبيعة المشروع:</b> {html.escape(str(summary))}\n"
        f"• <b>البيان الشرعي:</b> {html.escape(str(reason))}"
    )


def fetch_crypto_news(max_age_minutes=45):
    """جلب الأخبار الحديثة بدقة صارمة ورفض أي خبر قديم أو بدون تاريخ نشر صالح."""
    now_utc = datetime.now(timezone.utc)
    collected = []
    headers = {"User-Agent": "Mozilla/5.0"}
    for source_name, feed_url in NEWS_FEEDS:
        try:
            r = SESSION.get(clean_url(feed_url), headers=headers, timeout=10)
            if not r.ok:
                continue
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:8]:
                title = (item.findtext("title") or "").strip()
                raw_link = (item.findtext("link") or "").strip()
                link = raw_link.split("?")[0].rstrip("/")
                pub_date_str = (item.findtext("pubDate") or "").strip()
                if not title or not link or not pub_date_str:
                    continue
                try:
                    pub_dt = parsedate_to_datetime(pub_date_str)
                    if pub_dt.tzinfo is None:
                        pub_dt = pub_dt.replace(tzinfo=timezone.utc)
                    age_mins = (now_utc - pub_dt).total_seconds() / 60.0
                except Exception:
                    continue
                if -5 <= age_mins <= max_age_minutes:
                    collected.append({
                        "source": source_name,
                        "title": title,
                        "link": link,
                        "age_mins": max(0, round(age_mins))
                    })
        except Exception as e:
            log.warning(f"تعذر جلب أخبار {source_name}: {e}")
    return collected


def check_trusted_news_danger(news_list):
    """يفحص عناوين المواقع الموثوقة بحثاً عن الكوارث السوقية الكبرى فقط."""
    critical_words = (
        "usdt depeg", "usdc depeg", "binance delisting", "binance hack",
        "exchange hack", "insolvency", "bankruptcy", "sec lawsuit", "emergency halt"
    )
    positive_overrides = (
        "dismissed", "dropped", "wins", "settled", "recovered", "avoids", "no hack", "return crypto", "frozen after"
    )
    for item in news_list:
        title_low = item["title"].lower()
        if any(pos in title_low for pos in positive_overrides):
            continue
        if any(word in title_low for word in critical_words):
            return True, f"[{item['source']}] {item['title']}"
    return False, ""


def inspect_news_coin_snapshot(state, base, b_info, g_info):
    """قراءة سريعة ومستقلة لوضع العملة وقت الخبر (سعر + RSI + سيولة الحيتان) دون فتح أي صفقة."""
    if not is_valid_base(base):
        return None, "مستبعدة بالفلتر الأخلاقي/الأصول"

    allowed, shariah_reason, shariah_info = auto_verify_coin_shariah(state, base, use_ai_for_unknown=False)
    if not allowed:
        return None, f"مستبعدة شرعياً ({shariah_reason})"

    vols = []
    if b_info and b_info["vol_usd"] > 0:
        vols.append(("Binance", b_info["vol_usd"], b_info))
    if g_info and g_info["vol_usd"] > 0:
        vols.append(("Gate.io", g_info["vol_usd"], g_info))
    if not vols:
        return None, "غير مدرجة على Binance أو Gate.io"

    vols.sort(key=lambda x: x[1], reverse=True)
    exch_name, _, info = vols[0]

    rsi_txt = "غير متاح"
    try:
        if exch_name == "Binance":
            r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": info["symbol"], "interval": "1h", "limit": 35}, timeout=7)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list) and len(kl) >= 20:
                    closes = [float(k[4]) for k in kl][:-1]
                    rsi_txt = f"{calc_wilder_rsi(closes, 14):.1f}"
        else:
            r = SESSION.get(f"{GATE_API}/spot/candlesticks", params={"currency_pair": info["pair"], "interval": "1h", "limit": 35}, timeout=7)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list) and len(kl) >= 20:
                    kl = sorted(kl, key=lambda x: int(float(x[0])))
                    closes = [float(k[2]) for k in kl][:-1]
                    rsi_txt = f"{calc_wilder_rsi(closes, 14):.1f}"
    except Exception:
        pass

    item = {
        "base": base,
        "primary_exchange": exch_name,
        "engine_used": "MOMENTUM",
        "price": info["price"],
        "chg_24h": info["chg_24h"],
        "rsi": rsi_txt,
        "project_name": shariah_info.get("project_name", base),
        "sector_ar": shariah_info.get("sector_ar", "تقنية"),
        "_raw_info": info,
    }
    item = enrich_whales_stage2(item)
    return item, "OK"


def _has_actionable_news_keywords(news_items, active_coins):
    catalyst_hints = (
        "list", "listing", "partner", "partnership", "burn", "buyback",
        "mainnet", "launch", "upgrade", "airdrop", "grant", "integrate",
        "integration", "adopt", "adoption", "hack", "exploit", "delist", "sec"
    )
    active_low = [c.lower() for c in active_coins]
    for n in news_items:
        t_low = n["title"].lower()
        if any(c in t_low for c in active_low):
            return True
        if any(h in t_low for h in catalyst_hints):
            return True
    return False


def process_news_driven_trades(state, raw_news=None, force_manual=False, binance_all=None, gate_all=None):
    """رادار أخبار مستقل تماماً: يرصد الخبر ويوضح وضع العملة فقط دون فتح صفقات أو إرسال أهداف."""
    if not force_manual and not state.get("news_enabled", True):
        return

    seen_links = set(state.get("seen_news_links", []))
    seen_titles = set(state.get("seen_news_titles", []))
    if raw_news is None:
        raw_news = fetch_crypto_news(max_age_minutes=180 if force_manual else 45)
    fresh_news = (
        [n for n in raw_news if n["link"] not in seen_links and n["title"].lower() not in seen_titles]
        if not force_manual else raw_news[:18]
    )

    if not fresh_news:
        if force_manual:
            send_telegram("📰 <b>رادار أخبار العملات:</b> لا توجد أخبار جديدة عاجلة في الوقت الحالي.")
        return

    active_coins = [t["base"] for t in state.get("active_trades", [])]
    if not force_manual and not _has_actionable_news_keywords(fresh_news, active_coins):
        for n in fresh_news:
            seen_links.add(n["link"])
            seen_titles.add(n["title"].lower())
        state["seen_news_links"] = list(seen_links)[-250:]
        state["seen_news_titles"] = list(seen_titles)[-250:]
        return

    prompt = f"""
أنت رادار متابعة أخبار لنظام Sniper V22.4.
العملات المفتوحة حالياً في محفظة المستخدم: {active_coins if active_coins else "لا يوجد"}.

قواعد الفلتر الأخلاقي والشرعي الصارم (إلزامي):
- استبعد فوراً أي عملة أو خبر يرتبط بـ: القمار والمراهنات (Gambling/Betting/Casino)، الدعارة أو محتوى البالغين (Adult/NSFW)، الخمور والمخدرات (Alcohol/Cannabis)، أو المنصات الربوية الصرفة للإقراض بفائدة (Lending/Borrowing).

المطلوب بدقة:
1. استخرج الأخبار المهمة (`coin_news`) التي تخص **عملة رقمية محددة ومباحة النشاط** (ليست البيتكوين العام) مثل: إدراج على منصة، شراكة كبرى، حرق عملات، إعادة شراء Buyback، إطلاق شبكة، اعتماد مؤسسي، أو ترقية مهمة.
2. استخرج `portfolio_warnings` **فقط** إذا كان هناك خبر سلبي خطير يخص إحدى العملات المفتوحة حالياً في محفظة المستخدم ({active_coins}).
3. تجاهل المقالات العامة أو مقالات الرأي.

الأخبار الخام:
{json.dumps(fresh_news[:20], ensure_ascii=False)}

أرجع JSON بهذه البنية الدقيقة فقط:
{{
  "coin_news": [
    {{
      "coin_symbol": "الرمز بالإنجليزية مثل SOL أو LINK",
      "catalyst_type": "إدراج / شراكة / حرق / إعادة شراء / تطوير",
      "headline_ar": "شرح الخبر بالعربية في سطر واحد واضح ومباشر",
      "source": "اسم المصدر",
      "link": "الرابط الأصلي"
    }}
  ],
  "portfolio_warnings": [
    {{
      "coin_symbol": "رمز العملة المفتوحة",
      "headline_ar": "ملخص التحذير بالعربية",
      "source": "اسم المصدر",
      "link": "الرابط الأصلي"
    }}
  ]
}}
"""
    res = call_gemini(state, prompt)
    for n in fresh_news:
        seen_links.add(n["link"])
        seen_titles.add(n["title"].lower())
    state["seen_news_links"] = list(seen_links)[-250:]
    state["seen_news_titles"] = list(seen_titles)[-250:]

    if not isinstance(res, dict):
        return

    warnings = res.get("portfolio_warnings") or []
    for w in warnings:
        sym = str(w.get("coin_symbol", "")).upper().strip()
        if sym in active_coins:
            send_telegram(
                f"🚨 <b>تنبيه خبر سلبي على عملة في محفظتك ({html.escape(sym)})!</b>\n"
                f"• <b>الخبر:</b> {html.escape(str(w.get('headline_ar', '')))}\n"
                f"• المصدر: <a href=\"{html.escape(str(w.get('link', '')))}\">{html.escape(str(w.get('source', 'المصدر')))}</a>"
            )

    news_items = res.get("coin_news") or []
    if not news_items:
        if force_manual:
            send_telegram("📰 <b>رادار أخبار العملات:</b> تم فحص آخر الأخبار ولا يوجد حالياً خبر مؤثر على عملة مباحة النشاط.")
        return

    news_blocks = []
    for item in news_items[:5]:
        sym = str(item.get("coin_symbol", "")).upper().replace("/USDT", "").replace("USDT", "").strip()
        if not sym or sym in ("BTC", "USDT", "USDC") or not is_valid_base(sym):
            continue

        headline_ar = str(item.get("headline_ar", "")).strip()
        catalyst = str(item.get("catalyst_type", "تطور / خبر")).strip()
        source = str(item.get("source", "المصدر")).strip()
        link = str(item.get("link", "")).strip()

        b_info = (binance_all or {}).get(sym)
        g_info = (gate_all or {}).get(sym)
        snap, status = inspect_news_coin_snapshot(state, sym, b_info, g_info)

        if not snap:
            if status.startswith("مستبعدة شرعياً"):
                continue
            news_blocks.append(
                f"📰 <b>{html.escape(sym)}</b> ({html.escape(catalyst)})\n"
                f"• <b>الخبر:</b> {html.escape(headline_ar)}\n"
                f"• <b>الوضع:</b> {html.escape(status)}\n"
                f"• المصدر: <a href=\"{html.escape(link)}\">{html.escape(source)}</a>"
            )
            continue

        buy_pct = snap["taker_buy_pct"]
        if buy_pct >= 54.0 and snap["chg_24h"] < 12.0:
            flow_note = f"سيولة شراء حقيقية داعمة ({buy_pct}%)"
        elif snap["chg_24h"] >= 12.0:
            flow_note = f"العملة صعدت مسبقاً (+{snap['chg_24h']:.1f}%) — احذر مطاردة القمة"
        elif buy_pct < 45.0:
            flow_note = f"ضغط بيع/تصريف رغم الخبر (الشراء الفوري {buy_pct}% فقط)"
        else:
            flow_note = f"توازن/ترقّب في السيولة (الشراء الفوري {buy_pct}%)"

        news_blocks.append(
            f"📰 <b>{html.escape(sym)}/USDT ({snap['primary_exchange']})</b> — {html.escape(catalyst)}\n"
            f"• <b>الخبر:</b> {html.escape(headline_ar)}\n"
            f"• <b>وضع العملة لحظة الخبر:</b> السعر <code>{snap['price']}</code> (<b>{snap['chg_24h']:+.1f}%</b>) | RSI: <b>{snap['rsi']}</b>\n"
            f"• <b>قراءة السيولة:</b> {flow_note}\n"
            f"• المصدر: <a href=\"{html.escape(link)}\">{html.escape(source)}</a>"
        )

    if news_blocks:
        send_telegram(
            "📡 <b>رادار أخبار العملات (متابعة إخبارية مستقلة — بدون فتح صفقات):</b>\n\n"
            + "\n\n".join(news_blocks)
        )


def evolve_bot_mathematically(state, allow_loosen=True):
    tuning = state.setdefault("tuning", dict(DEFAULT_TUNING))
    decisions = state.get("past_decisions", [])
    unevaluated = [d for d in decisions if not d.get("evaluated")]
    now_ts = int(time.time())

    last_sig_ts = int(state.get("last_signal_created_ts", now_ts))
    if allow_loosen and not unevaluated and (now_ts - last_sig_ts) >= 4 * 3600:
        old_rsi = tuning["max_rsi_dip"]
        old_whale = tuning["min_whale_buy_normal"]
        tuning["max_rsi_dip"] = round(min(39.0, tuning["max_rsi_dip"] + 1.0), 1)
        tuning["min_whale_buy_normal"] = round(max(50.5, tuning["min_whale_buy_normal"] - 0.5), 1)
        state["last_signal_created_ts"] = now_ts
        if tuning["max_rsi_dip"] != old_rsi or tuning["min_whale_buy_normal"] != old_whale:
            msg = (
                f"معايرة هدوء السوق (4س): "
                f"RSI القاع {old_rsi}→{tuning['max_rsi_dip']} | "
                f"الحيتان {old_whale}%→{tuning['min_whale_buy_normal']}%"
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
    wins, losses = [], []
    for d in window:
        is_w, is_l = classify_pnl_result(d.get("pnl_pct", 0), d.get("outcome", ""))
        if is_w:
            wins.append(d)
        elif is_l:
            losses.append(d)
    total_counted = len(wins) + len(losses)

    if total_counted < 6:
        return
    if (now_ts - int(state.get("last_tuning_ts", 0))) < TUNING_COOLDOWN_SECONDS:
        return

    win_rate = (len(wins) / total_counted) * 100.0
    changes = []

    if win_rate < 52.0:
        new_rsi = round(max(29.0, tuning["max_rsi_dip"] - 1.0), 1)
        if new_rsi != tuning["max_rsi_dip"]:
            changes.append(f"RSI القاع {tuning['max_rsi_dip']}→{new_rsi}")
            tuning["max_rsi_dip"] = new_rsi
        new_w = round(min(56.5, tuning["min_whale_buy_normal"] + 0.5), 1)
        if new_w != tuning["min_whale_buy_normal"]:
            changes.append(f"حيتان {tuning['min_whale_buy_normal']}%→{new_w}%")
            tuning["min_whale_buy_normal"] = new_w
    elif allow_loosen and win_rate >= 68.0 and total_counted >= 8:
        new_rsi = round(min(39.0, tuning["max_rsi_dip"] + 1.0), 1)
        if new_rsi != tuning["max_rsi_dip"]:
            changes.append(f"RSI القاع {tuning['max_rsi_dip']}→{new_rsi}")
            tuning["max_rsi_dip"] = new_rsi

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

    if not updates:
        return

    state_dirty = False
    for upd in updates:
        upd_id = upd.get("update_id", 0)
        if upd_id > state.get("last_update_id", 0):
            state["last_update_id"] = upd_id
            state_dirty = True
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
            state_dirty = True
            send_telegram("⏸️ <b>تم إيقاف الإشارات الجديدة مؤقتاً.</b>\nسيستمر البوت في مراقبة الصفقات المفتوحة وتأمين الأرباح. أرسل /resume للاستئناف.")
        elif cmd == "/resume":
            state["paused"] = False
            state_dirty = True
            send_telegram("▶️ <b>تم استئناف عمل القناص الهجين V22.4 بالكامل.</b>")
        elif cmd == "/scan":
            state["force_scan_report"] = True
            state_dirty = True
            send_telegram("🔎 <b>تم استلام طلب الفحص والتشخيص الفوري!</b>\nسيتم فحص السوق الآن وتوضيح أقرب الفرص وأسباب الانتظار.")
        elif cmd == "/check":
            if len(parts) < 2:
                send_telegram("⚠️ اكتب رمز العملة بعد الأمر مثل: <code>/check BEAT</code>")
            else:
                report = check_coin_shariah_and_project(state, parts[1], binance_all, gate_all)
                state_dirty = True
                send_telegram(report)
        elif cmd == "/news":
            if len(parts) >= 2 and parts[1].lower() in ("off", "stop"):
                state["news_enabled"] = False
                state_dirty = True
                send_telegram("🔕 <b>تم إيقاف رادار الأخبار التلقائي.</b>\nيمكنك تشغيله يدوياً في أي وقت بإرسال <code>/news</code> أو تفعيله بـ <code>/news on</code>.")
            elif len(parts) >= 2 and parts[1].lower() in ("on", "start"):
                state["news_enabled"] = True
                state_dirty = True
                send_telegram("🔔 <b>تم تفعيل رادار أخبار العملات التلقائي (للمتابعة فقط دون فتح صفقات).</b>")
            else:
                process_news_driven_trades(state, force_manual=True, binance_all=binance_all, gate_all=gate_all)
                state_dirty = True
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
                    if tr.get("tp2_hit"):
                        mode_tag = " [ركوب القمة 🌊]"
                    elif tr.get("tp1_hit"):
                        mode_tag = " [مؤمّنة بربح 🛡️]"
                    elif tr.get("mid_lock_hit"):
                        mode_tag = " [سُلّم الأرباح 💰]"
                    elif tr.get("be_hit"):
                        mode_tag = " [نقطة الدخول 🔒]"
                    else:
                        mode_tag = ""
                    t_lines.append(
                        f"{idx}) <b>{b}/USDT ({ex})</b> {icon} <b>{pnl:+.2f}%</b>{mode_tag}\n"
                        f"   • دخول: <code>{entry}</code> | حالي: <code>{cur_p}</code> | أعلى قمة: <code>{tr.get('highest_price', cur_p)}</code>\n"
                        f"   • TP1: <code>{tr['tp1']}</code> {'✅' if tr.get('tp1_hit') else ''} | TP2: <code>{tr['tp2']}</code> {'✅' if tr.get('tp2_hit') else ''} | SL: <code>{tr['sl']}</code>"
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
                    net_pnl = (((cur_p - entry) / entry) * 100.0) - ROUND_TRIP_FEE_PCT
                    state["active_trades"] = [t for t in active if t["base"] != target]
                    record_trade_outcome(state, tr, "MANUAL_CLOSE", net_pnl)
                    state_dirty = True
                    send_telegram(f"✅ <b>تم إغلاق صفقة {target}/USDT يدوياً</b> بسعر <code>{cur_p}</code> (صافي بعد الرسوم: <b>{net_pnl:+.2f}%</b>).")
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
                state_dirty = True
                send_telegram(f"🧹 <b>تم تصفير الذاكرة والصفقات بنجاح.</b>\nرأس المال المحفوظ: <b>{cap:,.0f}$</b>.")
        elif cmd == "/capital":
            if len(parts) >= 2:
                try:
                    new_cap = float(parts[1].replace("$", "").replace(",", ""))
                    if new_cap >= 50:
                        state["capital_usd"] = new_cap
                        state_dirty = True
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
            news_status = "مفعّل 🟢 (5 مصادر موثوقة)" if state.get("news_enabled", True) else "متوقف 🔕"
            send_telegram(
                f"⚡ <b>حالة القناص الهجين — Sniper V22.4 Hardened</b>\n"
                f"• الحالة: {'⏸️ متوقف مؤقتاً' if state.get('paused') else '🟢 نشط يومياً (درع الانهيار اليومي + حظر bStocks + قفل التعادل الحقيقي)'}\n"
                f"• الفحص الشرعي التلقائي (CoinGecko + AI): <b>مفعّل تلقائياً 100% 🛡️</b>\n"
                f"• رادار الأخبار: <b>{news_status}</b>\n"
                f"• رأس المال: <b>{state.get('capital_usd', DEFAULT_CAPITAL_USD):,.0f}$</b> | المخاطرة: <b>{state.get('risk_pct', RISK_PER_TRADE_PCT)}%</b>\n"
                f"• الصفقات المفتوحة: <b>{len(active)}</b> (سيولة محجوزة: <b>{total_alloc:,.0f}$</b>)\n"
                f"⚙️ <b>المعايير الحالية للمحركين:</b>\n"
                f"• 🧲 محرك القيعان والارتداد السريع: <b>RSI ≤ {t['max_rsi_dip']:.1f}</b> | بولينجر <b>≤ {t['max_bb_pos_dip']:.0f}%</b> (تأمين +0.35% بعد صعود +2.0%)\n"
                f"• 🚀 محرك الزخم (السوق الصاعد): <b>ADX ≥ {t['min_adx_mom']:.0f}</b> | <b>MFI ≥ {t['min_mfi_mom']:.0f}</b> | <b>RSI ≤ {t['max_rsi_mom']:.0f}</b>\n"
                f"• 🐋 شراء الحيتان (عادي / دفاعي): <b>{t['min_whale_buy_normal']:.1f}%</b> / <b>{t['min_whale_buy_defensive']:.1f}%</b>\n"
                f"📈 <b>سجل التعلّم الذاتي للبوت:</b>\n{learn_txt}"
            )
        elif cmd == "/help":
            send_telegram(
                "🤖 <b>أوامر التحكم في القناص الهجين V22.4:</b>\n\n"
                "• <code>/check BEAT</code> — فحص مشروع العملة وحكمها الشرعي فوراً\n"
                "• <code>/status</code> — حالة البوت ومعايير المحركين\n"
                "• <code>/trades</code> — عرض الصفقات المفتوحة وأرباحها الحية\n"
                "• <code>/news</code> — فحص آخر أخبار العملات (متابعة مستقلة بدون صفقات)\n"
                "• <code>/news off</code> | <code>/news on</code> — إيقاف/تفعيل رادار الأخبار التلقائي\n"
                "• <code>/stats</code> — إحصائيات النجاح الصافية الدائمة بعد خصم الرسوم\n"
                "• <code>/scan</code> — فحص وتشخيص فوري لحالة السوق وأقرب الفرص\n"
                "• <code>/close BTC</code> — إغلاق صفقة يدوياً\n"
                "• <code>/capital 6000</code> — تعديل رأس المال\n"
                "• <code>/pause</code> | <code>/resume</code> — إيقاف/استئناف العمل\n"
                "• <code>/reset</code> — تصفير الذاكرة والصفقات"
            )

    if state_dirty:
        save_state(state)


def get_market_regime():
    """قراءة نبض البيتكوين والإيثريوم والعملات المستقرة والخوف والطمع + درع الانهيار اليومي."""
    btc_24h, btc_1h, btc_15m, btc_price = 0.0, 0.0, 0.0, 0.0
    eth_24h, eth_1h = 0.0, 0.0
    fng_val, fng_label = 50, "Neutral"
    btc_4h_bullish = False
    btc_1h_bleeding = False
    eth_1h_bleeding = False
    stablecoin_depeg = False
    depeg_detail = ""

    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/ticker/24hr", params={"symbols": '["BTCUSDT","ETHUSDT"]'}, timeout=10)
        if r.ok:
            data = r.json()
            if isinstance(data, list):
                for d in data:
                    if d.get("symbol") == "BTCUSDT":
                        btc_24h = float(d.get("priceChangePercent", 0))
                        btc_price = float(d.get("lastPrice", 0))
                    elif d.get("symbol") == "ETHUSDT":
                        eth_24h = float(d.get("priceChangePercent", 0))
    except Exception:
        pass

    if btc_price == 0:
        try:
            r = SESSION.get(f"{GATE_API}/spot/tickers", params={"currency_pair": "BTC_USDT"}, timeout=10)
            if r.ok:
                data = r.json()
                if isinstance(data, list) and data:
                    d = data[0]
                    btc_price = float(d.get("last", 0))
                    btc_24h = float(d.get("change_percentage", 0))
        except Exception:
            pass

    for sym in ("BTCUSDT", "ETHUSDT"):
        try:
            r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": sym, "interval": "1h", "limit": 25}, timeout=10)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list) and len(kl) >= 21:
                    open_1h, close_1h = float(kl[-1][1]), float(kl[-1][4])
                    chg_1h = ((close_1h - open_1h) / open_1h) * 100.0 if open_1h > 0 else 0.0
                    closes_1h = [float(k[4]) for k in kl][:-1]
                    ema20_1h = calc_ema_series(closes_1h, 20)[-1]
                    is_bleeding = closes_1h[-1] < (ema20_1h * 0.99)
                    if sym == "BTCUSDT":
                        btc_1h, btc_1h_bleeding = chg_1h, is_bleeding
                    else:
                        eth_1h, eth_1h_bleeding = chg_1h, is_bleeding
        except Exception:
            pass

    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": "BTCUSDT", "interval": "15m", "limit": 3}, timeout=8)
        if r.ok:
            kl = r.json()
            if isinstance(kl, list) and len(kl) >= 2:
                cur_15 = kl[-1]
                o15, c15 = float(cur_15[1]), float(cur_15[4])
                btc_15m = ((c15 - o15) / o15) * 100.0 if o15 > 0 else 0.0
    except Exception:
        pass

    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/ticker/price", timeout=10)
        if r.ok:
            data = r.json()
            if isinstance(data, list):
                stables = {"USDCUSDT", "FDUSDUSDT", "USDEUSDT", "USD1USDT", "TUSDUSDT"}
                for item in data:
                    s = item.get("symbol", "")
                    if s in stables:
                        p = float(item.get("price", 1.0))
                        if 0 < p < 0.985:
                            stablecoin_depeg = True
                            depeg_detail = f"{s.replace('USDT', '')} = {p:.4f}$"
                            break
                        if s == "USDCUSDT" and p > 1.015:
                            stablecoin_depeg = True
                            depeg_detail = f"USDT ≈ {1.0 / p:.4f}$ (USDC/USDT = {p:.4f})"
                            break
    except Exception:
        pass

    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": "BTCUSDT", "interval": "4h", "limit": 55}, timeout=10)
        if r.ok:
            kl = r.json()
            if isinstance(kl, list) and len(kl) >= 50:
                closes_4h = [float(k[4]) for k in kl][:-1]
                ema50_btc = calc_ema_series(closes_4h, 50)[-1]
                btc_4h_bullish = closes_4h[-1] >= ema50_btc
    except Exception:
        pass

    try:
        r = SESSION.get(FNG_API, timeout=8)
        if r.ok:
            item = r.json()["data"][0]
            fng_val, fng_label = int(item.get("value", 50)), item.get("value_classification", "Neutral")
    except Exception:
        pass

    is_bull_trend = btc_4h_bullish and (btc_1h > -0.3)
    engine_mode = "MOMENTUM" if is_bull_trend else "DIP_HUNTER"

    extreme_panic = fng_val <= 10
    daily_crash_defensive = (btc_24h <= -5.5) or (eth_24h <= -6.5)
    daily_crash_halt = ((btc_24h <= -9.0) or (eth_24h <= -10.0)) and not (btc_1h > 0.4)

    defensive = (
        btc_1h_bleeding
        or eth_1h_bleeding
        or (btc_1h <= -0.55)
        or (btc_15m <= -0.30)
        or extreme_panic
        or daily_crash_defensive
    )
    abnormal_market_crash = (
        stablecoin_depeg
        or (btc_15m <= -0.75)
        or (btc_1h <= -1.4)
        or (eth_1h <= -1.8)
        or daily_crash_halt
    )

    return {
        "btc_price": btc_price,
        "btc_24h": btc_24h,
        "btc_1h": btc_1h,
        "btc_15m": btc_15m,
        "eth_24h": eth_24h,
        "eth_1h": eth_1h,
        "btc_4h_bullish": btc_4h_bullish,
        "fng_val": fng_val,
        "fng_label": fng_label,
        "extreme_panic": extreme_panic,
        "daily_crash_defensive": daily_crash_defensive,
        "daily_crash_halt": daily_crash_halt,
        "engine_mode": engine_mode,
        "defensive": defensive,
        "flash_crash_pause": abnormal_market_crash,
        "depeg_detail": depeg_detail,
    }


def is_tokenized_stock_base(base):
    """اكتشاف أسهم البورصة المرمّزة على Binance (bStocks) مثل CRWVB, CRCLB, NVDAB, MSTRB."""
    if not base:
        return False
    b = base.upper().strip()
    if b in BSTOCK_TICKERS or b in US_EQUITY_ROOTS:
        return True
    if len(b) >= 4 and b.endswith("B") and b[:-1] in US_EQUITY_ROOTS:
        return True
    return False


def is_valid_base(base):
    if not base or base in STABLE_BASES or base in ETHICAL_BLOCKED_BASES:
        return False
    if is_tokenized_stock_base(base):
        return False
    if any(sub in base for sub in ETHICAL_BLOCKED_SUBSTRINGS):
        return False
    return not any(base.endswith(suf) and len(base) > len(suf) + 1 for suf in LEVERAGED_SUFFIXES)


def get_active_tradable_sets():
    binance_tradable = set()
    gate_tradable = set()

    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/exchangeInfo", timeout=15)
        if r.ok:
            for s in r.json().get("symbols", []):
                if s.get("quoteAsset") == "USDT" and s.get("status") == "TRADING" and s.get("isSpotTradingAllowed", True):
                    binance_tradable.add(s.get("baseAsset", ""))
    except Exception as e:
        log.warning(f"تعذر جلب حالة أزواج Binance ({type(e).__name__}: {e})")

    try:
        r = SESSION.get(f"{GATE_API}/spot/currency_pairs", timeout=15)
        if r.ok:
            for p in r.json():
                if p.get("quote") == "USDT" and p.get("trade_status") == "tradable":
                    gate_tradable.add(p.get("base", ""))
    except Exception as e:
        log.warning(f"تعذر جلب حالة أزواج Gate.io ({type(e).__name__}: {e})")

    return binance_tradable, gate_tradable


def fetch_all_tickers():
    binance_all, gate_all = {}, {}
    binance_tradable, gate_tradable = get_active_tradable_sets()

    try:
        r = SESSION.get(f"{BINANCE_API}/api/v3/ticker/24hr", timeout=15)
        if r.ok:
            for item in r.json():
                sym = item.get("symbol", "")
                if sym.endswith("USDT"):
                    base = sym[:-4]
                    if binance_tradable and base not in binance_tradable:
                        continue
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
                    if gate_tradable and base not in gate_tradable:
                        continue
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


def calc_dip_indicators(opens, closes, highs, lows, vols, btc_chg_24h, coin_chg_24h, tuning):
    if len(closes) < 55:
        return None
    opens, closes, highs, lows, vols = opens[:-1], closes[:-1], highs[:-1], lows[:-1], vols[:-1]
    last_close, last_open, last_high, last_low = closes[-1], opens[-1], highs[-1], lows[-1]
    if last_close <= 0:
        return None

    rsi = calc_wilder_rsi(closes, 14)
    prev_rsi = calc_wilder_rsi(closes[:-1], 14)
    if rsi > float(tuning.get("max_rsi_dip", 35.0)):
        return None

    bb_slice = closes[-20:]
    bb_mid = sum(bb_slice) / 20.0
    bb_std = (sum((x - bb_mid) ** 2 for x in bb_slice) / 20.0) ** 0.5
    bb_upper = bb_mid + (2.0 * bb_std)
    bb_lower = bb_mid - (2.0 * bb_std)
    bb_width = bb_upper - bb_lower
    bb_pos_pct = ((last_close - bb_lower) / bb_width) * 100.0 if bb_width > 0 else 50.0
    if bb_pos_pct > float(tuning.get("max_bb_pos_dip", 22.0)):
        return None

    candle_range = max(last_high - last_low, 1e-12)
    lower_wick = min(last_open, last_close) - last_low
    lower_wick_ratio = lower_wick / candle_range
    is_green_candle = last_close > last_open

    bullish_div = (last_low <= min(lows[-5:-1])) and (rsi > prev_rsi)
    if not (is_green_candle or lower_wick_ratio >= 0.40 or rsi >= prev_rsi or bullish_div):
        return None

    avg_vol_20 = sum(vols[-21:-1]) / 20.0 if len(vols) >= 21 else (sum(vols) / len(vols))
    vol_spike_ratio = round(vols[-1] / avg_vol_20, 2) if avg_vol_20 > 0 else 1.0
    if vol_spike_ratio < 0.75:
        return None

    mfi = calc_mfi(highs, lows, closes, vols, 14)
    swing_low_6h = min(lows[-6:])
    trs = [max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])) for i in range(-14, 0)]
    atr_val = sum(trs) / 14.0
    suggested_sl = format_price_smart(min(swing_low_6h * 0.99, last_close - (1.8 * atr_val)))

    ema20 = calc_ema_series(closes, 20)[-1]
    ema50 = calc_ema_series(closes, 50)[-1]
    dist_to_ema20_pct = round(((ema20 - last_close) / last_close) * 100.0, 2)
    if dist_to_ema20_pct < 2.0:
        return None

    rs_vs_btc = round(coin_chg_24h - btc_chg_24h, 2)
    score = 0
    score += 28 if rsi <= 25.0 else (22 if rsi <= 30.0 else 16)
    score += 22 if bb_pos_pct <= 0.0 else (17 if bb_pos_pct <= 12.0 else 12)
    score += 20 if bullish_div else (18 if (is_green_candle and lower_wick_ratio >= 0.30) else 12)
    score += 15 if vol_spike_ratio >= 1.4 else (10 if vol_spike_ratio >= 0.9 else 6)
    score += 15 if dist_to_ema20_pct >= 3.8 else 10
    if rs_vs_btc >= 2.0:
        score += 5

    bounce_signal = (
        "انحراف إيجابي مبكر (RSI Divergence)" if bullish_div
        else ("شمعة ارتداد + ذيل رفض" if (is_green_candle and lower_wick_ratio >= 0.30) else "تشبع بيعي وامتصاص هبوط")
    )

    return {
        "engine_used": "DIP_HUNTER",
        "rsi": round(rsi, 1),
        "mfi": mfi,
        "adx": 24.0,
        "atr_val": atr_val,
        "suggested_sl": suggested_sl,
        "vol_spike_ratio": vol_spike_ratio,
        "ema20": format_price_smart(ema20),
        "ema50": format_price_smart(ema50),
        "bb_lower": format_price_smart(bb_lower),
        "bb_mid": format_price_smart(bb_mid),
        "bb_upper": format_price_smart(bb_upper),
        "bb_pos_pct": round(bb_pos_pct, 1),
        "setup_summary": f"قاع تشبّع بيعي ({bounce_signal}) | بُعد عن EMA20: +{dist_to_ema20_pct}%",
        "score": max(0, min(100, score)),
    }


def calc_momentum_indicators(closes, highs, lows, vols, btc_chg_24h, coin_chg_24h, tuning):
    if len(closes) < 55:
        return None
    closes, highs, lows, vols = closes[:-1], highs[:-1], lows[:-1], vols[:-1]
    last_close = closes[-1]
    if last_close <= 0:
        return None

    recent_peak_12h = max(highs[-12:])
    pullback_pct = ((recent_peak_12h - last_close) / recent_peak_12h) * 100.0
    if pullback_pct < 1.0 or pullback_pct > 8.5:
        return None

    avg_vol_20 = sum(vols[-21:-1]) / 20.0 if len(vols) >= 21 else (sum(vols) / len(vols))
    vol_spike_ratio = round(vols[-1] / avg_vol_20, 2) if avg_vol_20 > 0 else 1.0
    if vol_spike_ratio < 0.85:
        return None

    rsi = calc_wilder_rsi(closes, 14)
    if rsi > float(tuning.get("max_rsi_mom", 63.0)):
        return None

    adx, plus_di, minus_di = calc_adx(highs, lows, closes, 14)
    mfi = calc_mfi(highs, lows, closes, vols, 14)
    if adx < float(tuning.get("min_adx_mom", 19.0)) or plus_di <= minus_di or mfi < float(tuning.get("min_mfi_mom", 48.0)):
        return None

    trs = [max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])) for i in range(-14, 0)]
    atr_val = sum(trs) / 14.0
    suggested_sl = format_price_smart(last_close - (2.1 * atr_val))

    ema20 = calc_ema_series(closes, 20)[-1]
    ema50 = calc_ema_series(closes, 50)[-1]
    dist_ema20_pct = ((last_close - ema20) / ema20) * 100.0
    if dist_ema20_pct > 2.2 or last_close < ema50:
        return None

    ema12_s = calc_ema_series(closes, 12)
    ema26_s = calc_ema_series(closes, 26)
    min_len = min(len(ema12_s), len(ema26_s))
    macd_s = [ema12_s[-min_len + i] - ema26_s[-min_len + i] for i in range(min_len)]
    sig_s = calc_ema_series(macd_s, 9)
    if macd_s[-1] <= sig_s[-1]:
        return None

    bb_slice = closes[-20:]
    bb_mid = sum(bb_slice) / 20.0
    bb_std = (sum((x - bb_mid) ** 2 for x in bb_slice) / 20.0) ** 0.5
    bb_upper = bb_mid + (2.0 * bb_std)
    bb_lower = bb_mid - (2.0 * bb_std)
    bb_width = bb_upper - bb_lower
    bb_pos_pct = ((last_close - bb_lower) / bb_width) * 100.0 if bb_width > 0 else 50.0
    if bb_pos_pct > 65.0:
        return None

    bb_bandwidth_pct = (bb_width / bb_mid) * 100.0 if bb_mid > 0 else 10.0
    is_squeeze = bb_bandwidth_pct <= 4.5

    rs_vs_btc = round(coin_chg_24h - btc_chg_24h, 2)
    score = 0
    score += 24 if (last_close > ema20 > ema50) else 15
    score += 18
    score += 18 if (44.0 <= rsi <= 58.0) else 10
    score += 14 if adx >= 26.0 else 9
    score += 10 if mfi >= 52.0 else 6
    score += 10 if (20.0 <= bb_pos_pct <= 58.0) else 5
    score += 6 if (rs_vs_btc >= 2.0 or is_squeeze) else 3

    squeeze_tag = " + ضغط بولينجر جاهز للانفجار" if is_squeeze else ""
    return {
        "engine_used": "MOMENTUM",
        "rsi": round(rsi, 1),
        "mfi": mfi,
        "adx": adx,
        "atr_val": atr_val,
        "suggested_sl": suggested_sl,
        "vol_spike_ratio": vol_spike_ratio,
        "ema20": format_price_smart(ema20),
        "ema50": format_price_smart(ema50),
        "bb_lower": format_price_smart(bb_lower),
        "bb_mid": format_price_smart(bb_mid),
        "bb_upper": format_price_smart(bb_upper),
        "bb_pos_pct": round(bb_pos_pct, 1),
        "setup_summary": f"ارتداد منظم فوق EMA50 (تراجع -{pullback_pct:.1f}%){squeeze_tag} | ADX: {adx}",
        "score": max(0, min(100, score)),
    }


def analyze_stage1_dual(base, b_info, g_info, btc_chg_24h, engine_mode, tuning):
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
                r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": info["symbol"], "interval": "1h", "limit": 75}, timeout=8)
                if not r.ok:
                    continue
                klines = r.json()
                if not isinstance(klines, list) or len(klines) < 55:
                    continue
                opens, closes, highs, lows, qvols = (
                    [float(k[1]) for k in klines], [float(k[4]) for k in klines],
                    [float(k[2]) for k in klines], [float(k[3]) for k in klines], [float(k[7]) for k in klines]
                )
            else:
                r = SESSION.get(f"{GATE_API}/spot/candlesticks", params={"currency_pair": info["pair"], "interval": "1h", "limit": 75}, timeout=8)
                if not r.ok:
                    continue
                klines = r.json()
                if not isinstance(klines, list) or len(klines) < 55:
                    continue
                klines = sorted(klines, key=lambda x: int(float(x[0])))
                opens, closes, highs, lows, qvols = (
                    [float(k[5]) for k in klines], [float(k[2]) for k in klines],
                    [float(k[3]) for k in klines], [float(k[4]) for k in klines], [float(k[1]) for k in klines]
                )

            if engine_mode == "DIP_HUNTER":
                ind = calc_dip_indicators(opens, closes, highs, lows, qvols, btc_chg_24h, info["chg_24h"], tuning)
            else:
                ind = calc_momentum_indicators(closes, highs, lows, qvols, btc_chg_24h, info["chg_24h"], tuning)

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
        except Exception as e:
            log.debug(f"تخطي تحليل المرحلة الأولى لـ {base} ({exch_name}): {type(e).__name__}")
            continue
    return None


def check_15m_fast_pulse(base, exchange):
    """فحص سريع على فريم 15 دقيقة للتأكد من بداية نبض الارتداد السريع وانفجار حجم الشراء."""
    try:
        if exchange == "Binance":
            r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": f"{base}USDT", "interval": "15m", "limit": 10}, timeout=6)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list) and len(kl) >= 6:
                    cur_c, prev_c, prev_h = float(kl[-1][4]), float(kl[-2][4]), float(kl[-2][2])
                    vols = [float(k[7]) for k in kl[-6:-1]]
                    avg_v = sum(vols) / len(vols) if vols else 1.0
                    vol_boost = float(kl[-1][7]) >= (avg_v * 1.15)
                    pulse_up = (cur_c >= prev_c) or (cur_c > prev_h)
                    return pulse_up, vol_boost
        elif exchange == "Gate.io":
            r = SESSION.get(f"{GATE_API}/spot/candlesticks", params={"currency_pair": f"{base}_USDT", "interval": "15m", "limit": 10}, timeout=6)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list) and len(kl) >= 6:
                    kl = sorted(kl, key=lambda x: int(float(x[0])))
                    cur_c, prev_c, prev_h = float(kl[-1][2]), float(kl[-2][2]), float(kl[-2][3])
                    vols = [float(k[1]) for k in kl[-6:-1]]
                    avg_v = sum(vols) / len(vols) if vols else 1.0
                    vol_boost = float(kl[-1][1]) >= (avg_v * 1.15)
                    pulse_up = (cur_c >= prev_c) or (cur_c > prev_h)
                    return pulse_up, vol_boost
    except Exception:
        pass
    return True, False


def check_4h_dual(base, exchange, engine_mode):
    try:
        closes = []
        if exchange == "Binance":
            r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": f"{base}USDT", "interval": "4h", "limit": 55}, timeout=8)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list):
                    closes = [float(k[4]) for k in kl][:-1]
        elif exchange == "Gate.io":
            r = SESSION.get(f"{GATE_API}/spot/candlesticks", params={"currency_pair": f"{base}_USDT", "interval": "4h", "limit": 55}, timeout=8)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list):
                    kl = sorted(kl, key=lambda x: int(float(x[0])))
                    closes = [float(k[2]) for k in kl][:-1]

        if len(closes) >= 50:
            rsi_4h = calc_wilder_rsi(closes, 14)
            ema50_4h = calc_ema_series(closes, 50)[-1]
            if engine_mode == "DIP_HUNTER":
                ok = rsi_4h <= 46.0
                status = f"تشبع بيعي/دعم 4H (RSI: {rsi_4h:.1f})"
            else:
                ok = (closes[-1] >= ema50_4h) and (rsi_4h <= 66.0)
                status = f"ترند صاعد 4H فوق EMA50 (RSI: {rsi_4h:.1f})"
            return {"context_4h": status, "rsi_4h": round(rsi_4h, 1), "ok_4h": ok}
    except Exception:
        pass
    return {"context_4h": "غير متاح", "rsi_4h": 45.0, "ok_4h": (engine_mode == "DIP_HUNTER")}


def analyze_trade_flow_smart(trades_chrono, min_single_floor, max_single_cap, cluster_min_usd):
    if not trades_chrono:
        return 50.0, 0, 0, 0, 0.0, 0.0

    total_vol = sum(t["usd"] for t in trades_chrono)
    avg_usd = (total_vol / len(trades_chrono)) if trades_chrono else 0.0
    dynamic_whale_thresh = max(min_single_floor, min(max_single_cap, avg_usd * 3.8))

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
            b_stat["b_cnt"] >= 2
            and b_stat["b_usd"] >= cluster_min_usd
            and b_stat["b_usd"] >= b_stat["s_usd"] * 1.15
        ):
            twap_clusters += 1

    taker_buy_pct = (buy_vol / total_vol * 100.0) if total_vol > 0 else 50.0
    net_delta_usd = buy_vol - sell_vol
    return taker_buy_pct, whale_buys, whale_sells, twap_clusters, largest_buy_usd, net_delta_usd


def detect_orderbook_spoofing(bids, asks, taker_buy_pct, engine_mode="MOMENTUM"):
    """كاشف الطلبات الوهمية (Anti-Spoofing Filter) المعاير حسب المحرك النشط."""
    if not bids or not asks:
        return 50.0, 0.06, False

    best_bid = float(bids[0][0])
    best_ask = float(asks[0][0])
    if best_bid <= 0:
        return 50.0, 0.06, False

    spread_pct = ((best_ask - best_bid) / best_bid) * 100.0
    bid_values = [(float(p), float(p) * float(q)) for p, q in bids]
    ask_values = [(float(p), float(p) * float(q)) for p, q in asks]

    total_bids_usd = sum(v for _, v in bid_values)
    total_asks_usd = sum(v for _, v in ask_values)
    if (total_bids_usd + total_asks_usd) <= 0:
        return 50.0, spread_pct, False

    raw_ob_support = (total_bids_usd / (total_bids_usd + total_asks_usd)) * 100.0
    is_spoofed = False

    if total_bids_usd > 0:
        max_single_bid = max(v for _, v in bid_values)
        if (max_single_bid / total_bids_usd) >= 0.55:
            is_spoofed = True

        near_bids_usd = sum(v for p, v in bid_values if ((best_bid - p) / best_bid) <= 0.01)
        if raw_ob_support >= 65.0 and (near_bids_usd / total_bids_usd) < 0.30:
            is_spoofed = True

    min_tape_for_ob = 49.0 if engine_mode == "DIP_HUNTER" else 54.0
    if raw_ob_support >= 68.0 and taker_buy_pct < min_tape_for_ob:
        is_spoofed = True

    effective_ob_support = 50.0 if is_spoofed else raw_ob_support
    return round(effective_ob_support, 1), round(spread_pct, 3), is_spoofed


def enrich_whales_stage2(item):
    exch = item["primary_exchange"]
    engine_mode = item.get("engine_used", "MOMENTUM")
    info = item.pop("_raw_info", {})
    taker_buy_pct, whale_buys, whale_sells, twap_clusters = 50.0, 0, 0, 0
    largest_buy_usd, net_delta_usd = 0.0, 0.0
    ob_support_pct, spread_pct, is_spoofed = 50.0, 0.06, False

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
                    parsed, min_single_floor=1200.0, max_single_cap=4000.0, cluster_min_usd=600.0
                )
        except Exception:
            pass
        try:
            r = SESSION.get(f"{BINANCE_API}/api/v3/depth", params={"symbol": sym, "limit": 20}, timeout=8)
            if r.ok:
                ob = r.json()
                ob_support_pct, spread_pct, is_spoofed = detect_orderbook_spoofing(
                    ob.get("bids", []), ob.get("asks", []), taker_buy_pct, engine_mode=engine_mode
                )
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
                    parsed, min_single_floor=800.0, max_single_cap=2500.0, cluster_min_usd=400.0
                )
        except Exception:
            pass
        try:
            r = SESSION.get(f"{GATE_API}/spot/order_book", params={"currency_pair": pair, "limit": 20}, timeout=8)
            if r.ok:
                ob = r.json()
                ob_support_pct, spread_pct, is_spoofed = detect_orderbook_spoofing(
                    ob.get("bids", []), ob.get("asks", []), taker_buy_pct, engine_mode=engine_mode
                )
        except Exception:
            pass

    pulse_15m, vol_boost_15m = check_15m_fast_pulse(item["base"], exch)

    bonus = 0
    if net_delta_usd > 0 and taker_buy_pct >= 56.0:
        bonus += 6
    if not is_spoofed and ob_support_pct >= 60.0:
        bonus += 5
    if is_spoofed:
        bonus -= 5
    if twap_clusters >= 4:
        bonus += 5
    if pulse_15m and vol_boost_15m:
        bonus += 6

    if "score" in item:
        item["score"] = max(0, min(100, int(item["score"]) + bonus))

    item.update({
        "taker_buy_pct": round(taker_buy_pct, 1),
        "whale_buys": whale_buys,
        "whale_sells": whale_sells,
        "twap_clusters": twap_clusters,
        "net_delta_usd": round(net_delta_usd, 0),
        "largest_buy_usd": round(largest_buy_usd, 0),
        "ob_support_pct": ob_support_pct,
        "is_spoofed": is_spoofed,
        "spread_pct": spread_pct,
        "pulse_15m": pulse_15m,
        "vol_boost_15m": vol_boost_15m,
    })
    return item


def get_recent_candle_peak_and_trough(base, exchange, cur_price, opened_ts=0):
    peak_p = cur_price
    trough_p = cur_price
    try:
        if exchange == "Binance":
            r = SESSION.get(f"{BINANCE_API}/api/v3/klines", params={"symbol": f"{base}USDT", "interval": "5m", "limit": 3}, timeout=6)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list) and kl:
                    valid_k = [k for k in kl if (int(k[0]) // 1000) >= opened_ts]
                    if valid_k:
                        peak_p = max([float(k[2]) for k in valid_k] + [cur_price])
                        trough_p = min([float(k[3]) for k in valid_k] + [cur_price])
        elif exchange == "Gate.io":
            r = SESSION.get(f"{GATE_API}/spot/candlesticks", params={"currency_pair": f"{base}_USDT", "interval": "5m", "limit": 3}, timeout=6)
            if r.ok:
                kl = r.json()
                if isinstance(kl, list) and kl:
                    kl = sorted(kl, key=lambda x: int(float(x[0])))
                    valid_k = [k for k in kl if int(float(k[0])) >= opened_ts]
                    if valid_k:
                        peak_p = max([float(k[3]) for k in valid_k] + [cur_price])
                        trough_p = min([float(k[4]) for k in valid_k] + [cur_price])
    except Exception:
        pass
    return peak_p, trough_p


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


def monitor_active_trades(state, binance_all, gate_all, market_shock=False):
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
                if tr["missing_ticks"] >= 12:
                    updates.append(f"⚠️ <b>إزالة عملة {base}/USDT ({exch})</b> لاختفائها أو إيقاف تداولها على المنصة.")
                    continue
            still_active.append(tr)
            continue

        tr["missing_ticks"] = 0
        cur = info["price"]
        opened_ts = int(tr.get("opened_ts", now_ts))
        peak_5m, trough_5m = get_recent_candle_peak_and_trough(base, exch, cur, opened_ts)

        entry, tp1, tp2, sl = float(tr["entry"]), float(tr["tp1"]), float(tr["tp2"]), float(tr["sl"])
        highest_price = max(float(tr.get("highest_price", entry)), cur, peak_5m)
        tr["highest_price"] = highest_price

        atr_val = float(tr.get("atr_val", 0))
        if atr_val <= 0:
            atr_val = entry * 0.015
        normal_noise_buffer = max(atr_val * 1.1, entry * 0.012)

        pnl_pct = ((cur - entry) / entry) * 100.0
        peak_pnl_pct = ((highest_price - entry) / entry) * 100.0
        is_dip_trade = str(tr.get("strategy", "")).startswith("DIP_HUNTER")
        be_trigger_pct = 2.0 if is_dip_trade else 2.8

        # الحد الأدنى الصارم للتعادل الحقيقي: سعر الدخول + 0.35% (لتغطية العمولات والانزلاق السعري دون سحب الوقف للخسارة أبداً)
        be_floor_sl = format_price_smart(entry * (1.0 + ((ROUND_TRIP_FEE_PCT + 0.15) / 100.0)))

        tp1_dist = tp1 - entry
        new_sl = sl
        step_msg = None
        max_allowed_sl = format_price_smart(cur - normal_noise_buffer)

        # 1. مرحلة اختراق الهدف الثاني (TP2) — وضع ركوب القمة
        if highest_price >= tp2:
            was_tp2 = tr.get("tp2_hit", False)
            tr["tp2_hit"] = True
            tr["tp1_hit"] = True
            tr["mid_lock_hit"] = True
            tr["be_hit"] = True
            lock_75_pct = format_price_smart(entry + ((highest_price - entry) * 0.75))
            atr_trail = format_price_smart(highest_price - (atr_val * 1.25))
            raw_candidate = max(sl, be_floor_sl, lock_75_pct, atr_trail, format_price_smart(tp1))
            candidate_sl = min(raw_candidate, max_allowed_sl)
            if candidate_sl > sl * 1.003 and candidate_sl < cur:
                new_sl = candidate_sl
                tr["sl"] = new_sl
                if not was_tp2:
                    step_msg = (
                        f"🚀 <b>اختراق الهدف الثاني (TP2) — تفعيل وضع ركوب القمة لـ {base}/USDT ({exch})!</b>\n"
                        f"• السعر الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b> | القمة: <code>{highest_price}</code>)\n"
                        f"• 🛡️ تم قفل الربح عند: <code>{new_sl}</code> (<b>+{((new_sl - entry) / entry) * 100.0:.2f}%</b>)"
                    )
                else:
                    step_msg = (
                        f"🌊 <b>قمة جديدة ورفع قفل الأرباح — {base}/USDT ({exch})</b>\n"
                        f"• السعر الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b> | القمة: <code>{highest_price}</code>)\n"
                        f"• 🛡️ الوقف المؤمّن الجديد: <code>{new_sl}</code> (<b>+{((new_sl - entry) / entry) * 100.0:.2f}%</b>)"
                    )

        # 2. مرحلة تحقق الهدف الأول (TP1) — قفل 65% من القمة
        elif highest_price >= tp1:
            was_tp1 = tr.get("tp1_hit", False)
            tr["tp1_hit"] = True
            tr["mid_lock_hit"] = True
            tr["be_hit"] = True
            min_tp1_lock = format_price_smart(entry + (tp1_dist * 0.55))
            peak_65_lock = format_price_smart(entry + ((highest_price - entry) * 0.65))
            raw_candidate = max(sl, be_floor_sl, min_tp1_lock, peak_65_lock)
            candidate_sl = min(raw_candidate, max_allowed_sl)
            if candidate_sl > sl * 1.003 and candidate_sl < cur:
                new_sl = candidate_sl
                tr["sl"] = new_sl
                locked_gain = ((new_sl - entry) / entry) * 100.0
                if not was_tp1:
                    step_msg = (
                        f"🎯 <b>تحقق الهدف الأول (TP1) — {base}/USDT ({exch})</b>\n"
                        f"• الدخول: <code>{entry}</code> ← الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b>)\n"
                        f"• 🛡️ تم قفل ربح صافٍ مضمون عند <code>{new_sl}</code> (<b>+{locked_gain:.2f}%</b>) ومواصلة الصعود."
                    )
                else:
                    step_msg = (
                        f"📈 <b>رفع قفل الأرباح الديناميكي — {base}/USDT ({exch})</b>\n"
                        f"• الحالي: <code>{cur}</code> (<b>{pnl_pct:+.2f}%</b> | القمة: <code>{highest_price}</code>)\n"
                        f"• 🛡️ تم رفع الوقف المضمون إلى: <code>{new_sl}</code> (<b>+{locked_gain:.2f}%</b>)"
                    )

        # 3. سُلّم قفل الأرباح الوسطى (قبل TP1: صعود +4.5% يقفل +2.2% | صعود +6.0% يقفل +4.0%)
        elif peak_pnl_pct >= 4.5:
            target_lock_pct = 4.0 if peak_pnl_pct >= 6.0 else 2.2
            ladder_sl = format_price_smart(entry * (1.0 + (target_lock_pct / 100.0)))
            safe_ceiling = format_price_smart(cur * 0.994)
            candidate_sl = max(be_floor_sl, min(ladder_sl, safe_ceiling))
            if candidate_sl > sl * 1.002 and cur >= candidate_sl * 1.003:
                tr["be_hit"] = True
                tr["mid_lock_hit"] = True
                tr["sl"] = candidate_sl
                locked_gain = ((candidate_sl - entry) / entry) * 100.0
                step_msg = (
                    f"💰 <b>قفل ربح متدرج (سُلّم الأرباح) — {base}/USDT ({exch})</b>\n"
                    f"• بعد صعود العملة إلى <code>{highest_price}</code> (<b>+{peak_pnl_pct:.2f}%</b>)\n"
                    f"• 🛡️ تم تأمين ربح مضمون عند <code>{candidate_sl}</code> (<b>+{locked_gain:.2f}%</b>) ومواصلة الصعود نحو الهدف."
                )

        # 4. مرحلة تأمين الدخول والرسوم الصارمة (مبكر عند +2.0% لصفقات DIP_HUNTER، وعند +2.8% للزخم)
        elif peak_pnl_pct >= be_trigger_pct and (not tr.get("be_hit") or sl < be_floor_sl):
            if be_floor_sl > sl and cur >= be_floor_sl * 1.003:
                tr["be_hit"] = True
                tr["sl"] = be_floor_sl
                step_msg = (
                    f"🔒 <b>تأمين الدخول والرسوم — {base}/USDT ({exch})</b>\n"
                    f"• تم التفعيل بعد الصعود إلى <code>{highest_price}</code> (<b>+{peak_pnl_pct:.2f}%</b>)\n"
                    f"• 🛡️ تم رفع الوقف إلى <code>{be_floor_sl}</code> (<b>+0.35%</b> فوق الدخول) لحماية رأس المال ورسوم المنصة بالكامل."
                )

        if step_msg:
            updates.append(step_msg)

        sl = float(tr["sl"])
        if cur <= sl or trough_5m <= sl:
            exit_price = cur if cur <= sl else sl
            raw_pnl = ((exit_price - entry) / entry) * 100.0
            net_pnl = round(raw_pnl - ROUND_TRIP_FEE_PCT, 2)
            if tr.get("tp2_hit") and net_pnl > 0.10:
                outcome = "WIN_WAVE_RIDER"
                label = f"جني ربح القمة بالتتبع المتحرك (أعلى قمة +{peak_pnl_pct:.1f}%)"
            elif tr.get("tp1_hit") and net_pnl > 0.10:
                outcome = "WIN_PROTECTED"
                label = f"ربح مؤمّن بقفل الأرباح (أعلى قمة +{peak_pnl_pct:.1f}%)"
            elif net_pnl > 0.10:
                outcome = "WIN_LOCKED"
                label = f"خروج بربح مضمون من سُلّم الأرباح (أعلى قمة +{peak_pnl_pct:.1f}%)"
            elif tr.get("be_hit") or tr.get("tp1_hit"):
                outcome = "BREAKEVEN_LOCKED"
                label = "حماية رأس المال والخروج عند التعادل"
            else:
                outcome = "LOSS"
                label = "وقف خسارة"
            updates.append(
                f"{'🏆' if net_pnl > 0.10 else ('🔒' if outcome == 'BREAKEVEN_LOCKED' else '🛑')} <b>إغلاق صفقة {base}/USDT ({exch})</b> ({label})\n"
                f"• الدخول: <code>{entry}</code> ← الخروج: <code>{exit_price}</code> | الصافي بعد الرسوم: <b>{net_pnl:+.2f}%</b>"
            )
            if outcome == "LOSS":
                state.setdefault("loss_blacklist", {})[base] = now_ts + LOSS_BLACKLIST_SECONDS
            record_trade_outcome(state, tr, outcome, net_pnl)
            continue

        if (now_ts - opened_ts) >= STALE_TRADE_SECONDS and not tr.get("tp1_hit"):
            net_pnl = round(pnl_pct - ROUND_TRIP_FEE_PCT, 2)
            outcome = "WIN_TIMEOUT" if net_pnl > 0.2 else "TIMEOUT_FLAT"
            updates.append(
                f"⏳ <b>إغلاق صفقة راكدة (36 ساعة) — {base}/USDT ({exch})</b>\n"
                f"• الدخول: <code>{entry}</code> ← الحالي: <code>{cur}</code> | الصافي بعد الرسوم: <b>{net_pnl:+.2f}%</b> — تحرير السيولة."
            )
            record_trade_outcome(state, tr, outcome, net_pnl)
            continue

        if not tr.get("whale_warned"):
            flow = check_live_whale_flow_dual(base, exch)
            if flow and flow[0] < 25.0 and flow[1] >= 4:
                tr["whale_warned"] = True
                whale_sl_note = ""
                if cur > entry + (atr_val * 1.5):
                    tight_whale_sl = format_price_smart(entry + ((cur - entry) * 0.5))
                    if tight_whale_sl > sl and tight_whale_sl < max_allowed_sl:
                        tr["sl"] = tight_whale_sl
                        whale_sl_note = f"\n• 🛡️ تذبذب بيعي غير طبيعي: تم رفع الوقف تلقائياً إلى <code>{tight_whale_sl}</code> لحماية 50% من الربح."
                elif cur > sl:
                    mid_defensive_sl = format_price_smart(sl + ((cur - sl) * 0.5))
                    if mid_defensive_sl > sl and mid_defensive_sl < max_allowed_sl:
                        tr["sl"] = mid_defensive_sl
                        whale_sl_note = f"\n• 🛡️ تذبذب بيعي غير طبيعي: تم تضييق وقف الخسارة دفاعياً إلى <code>{mid_defensive_sl}</code> لتقليل الخسارة المحتملة للنصف."
                updates.append(
                    f"🐋 <b>رصد تذبذب غير طبيعي (تفريغ حيتان) — {base}/USDT ({exch})!</b>\n"
                    f"• هبط الشراء الفوري إلى <b>{flow[0]}%</b> مع <b>{flow[1]}</b> أوامر بيع ضخمة!{whale_sl_note}"
                )

        still_active.append(tr)

    state["active_trades"] = still_active
    if updates:
        send_telegram(f"📡 <b>تحديث الرادار الحي للصفقات المفتوحة ({len(updates)})</b>\n\n" + "\n\n".join(updates))


def record_trade_outcome(state, trade, outcome, pnl_pct):
    strat = trade.get("strategy", "Dual Engine")
    exch = trade.get("exchange", "Binance")
    tp1_hit = bool(trade.get("tp1_hit", False))
    pnl_val = round(float(pnl_pct), 2)
    is_real_win, is_real_loss = classify_pnl_result(pnl_val, outcome)

    stats = state.setdefault("strategy_stats", {}).setdefault(strat, {"wins": 0, "losses": 0})
    ex_stats = state.setdefault("exchange_stats", {}).setdefault(exch, {"wins": 0, "losses": 0})
    if is_real_win:
        stats["wins"] += 1
        ex_stats["wins"] += 1
    elif is_real_loss:
        stats["losses"] += 1
        ex_stats["losses"] += 1

    lt = state.setdefault("lifetime_stats", default_lifetime_stats())
    lt["total"] = int(lt.get("total", 0)) + 1
    lt["net_pnl"] = round(float(lt.get("net_pnl", 0.0)) + pnl_val, 2)
    if is_real_win:
        lt["wins"] = int(lt.get("wins", 0)) + 1
        lt["sum_win_pnl"] = round(float(lt.get("sum_win_pnl", 0.0)) + pnl_val, 2)
    elif is_real_loss:
        lt["losses"] = int(lt.get("losses", 0)) + 1
        lt["sum_loss_pnl"] = round(float(lt.get("sum_loss_pnl", 0.0)) + pnl_val, 2)
    else:
        lt["evens"] = int(lt.get("evens", 0)) + 1

    lt_ex = lt.setdefault("by_exchange", {}).setdefault(exch, {"w": 0, "l": 0, "pnl": 0.0})
    lt_ex["pnl"] = round(float(lt_ex.get("pnl", 0.0)) + pnl_val, 2)
    if is_real_win:
        lt_ex["w"] = int(lt_ex.get("w", 0)) + 1
    elif is_real_loss:
        lt_ex["l"] = int(lt_ex.get("l", 0)) + 1

    lt_st = lt.setdefault("by_strategy", {}).setdefault(strat, {"w": 0, "l": 0, "pnl": 0.0})
    lt_st["pnl"] = round(float(lt_st.get("pnl", 0.0)) + pnl_val, 2)
    if is_real_win:
        lt_st["w"] = int(lt_st.get("w", 0)) + 1
    elif is_real_loss:
        lt_st["l"] = int(lt_st.get("l", 0)) + 1

    now_str = datetime.now(CAIRO_TZ).strftime("%Y-%m-%d %H:%M")
    closed = state.setdefault("past_decisions", [])
    closed.append({
        "base": trade["base"],
        "exchange": exch,
        "strategy": strat,
        "tp1_hit": tp1_hit,
        "outcome": outcome,
        "pnl_pct": pnl_val,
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
        "pnl_pct": pnl_val,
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
    wins, losses = 0, 0
    for d in todays:
        is_w, is_l = classify_pnl_result(d.get("pnl_pct", 0), d.get("outcome", ""))
        if is_w:
            wins += 1
        elif is_l:
            losses += 1
    evens = len(todays) - wins - losses
    counted = wins + losses
    win_rate = (wins / counted * 100.0) if counted > 0 else 0.0
    net_pnl = sum(float(d.get("pnl_pct", 0)) for d in todays)
    send_telegram(
        f"📊 <b>التقرير اليومي للقناص الهجين V22.4 ({today_str})</b>\n\n"
        f"• الصفقات المغلقة اليوم: <b>{len(todays)}</b>\n"
        f"• رابحة: <b>{wins}</b> ✅ | خاسرة: <b>{losses}</b> 🛑 | تعادل مؤمّن: <b>{evens}</b> 🔒\n"
        f"• نسبة النجاح الصافية: <b>{win_rate:.0f}%</b>\n"
        f"• صافي الربح اليومي (بعد الرسوم): <b>{net_pnl:+.2f}%</b>\n"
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
                timeout=20
            )
            if r.ok:
                raw_text = r.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
                if raw_text.startswith("```"):
                    raw_text = raw_text.strip("`")
                    if raw_text.lower().startswith("json"):
                        raw_text = raw_text[4:].strip()
                return json.loads(raw_text)
            log.warning(f"فشل نموذج {model} (HTTP {r.status_code})")
            if r.status_code in (429, 503):
                time.sleep(1.5)
        except Exception as e:
            log.warning(f"خطأ أثناء استدعاء {model} ({type(e).__name__})")
            time.sleep(1.0)

    now_ts = int(time.time())
    if now_ts - int(state.get("last_gemini_alert_ts", 0)) >= 6 * 3600:
        state["last_gemini_alert_ts"] = now_ts
        send_telegram("⚠️ <b>تنبيه نظام:</b> ضغط مؤقت على خوادم Gemini في هذه الدورة؛ سيعاود البوت المحاولة تلقائياً في الدورة القادمة.")
    return None


def calculate_position_size(capital_usd, risk_pct, entry, sl):
    risk_usd = capital_usd * (risk_pct / 100.0)
    sl_dist_pct = max(abs((entry - sl) / entry) if entry > 0 else 0.03, 0.01)
    return round(min(risk_usd / sl_dist_pct, capital_usd * (MAX_POSITION_PCT / 100.0)), 0), round(risk_usd, 1)


def select_signals_dual_ai(state, regime, candidates):
    if not candidates:
        return []
    tuning = state.get("tuning", DEFAULT_TUNING)
    clean_candidates = [{k: v for k, v in c.items() if k != "atr_val"} for c in candidates]
    engine_desc = (
        "محرك اصطياد القيعان والارتدادات السريعة بالتجميع الحقيقي (Dip Hunter + Anti-Spoof) لأن السوق هابط/عرضي"
        if regime["engine_mode"] == "DIP_HUNTER"
        else "محرك الزخم والاختراقات السريعة (Momentum + Anti-Spoof) لأن البيتكوين في ترند صاعد 4H"
    )

    prompt = f"""
أنت مدير مخاطر ومحلل فني محترف لنظام Sniper V22.4 Hardened على Binance و Gate.io.
المحرك النشط حالياً: {engine_desc}.

أولاً — الفلتر الأخلاقي والشرعي الإلزامي (لا يُستثنى منه أي عملة):
- استبعد تماماً ولا تُرجع أي عملة يقوم مشروعها الأساسي على: القمار والمراهنات (Gambling/Betting/Casino)، الدعارة أو محتوى البالغين (Adult/NSFW)، الخمور والمخدرات (Alcohol/Cannabis)، أو المنصات الربوية الصرفة للإقراض بفائدة (Lending/Borrowing Protocols)، أو أسهم البورصة المرمّزة.

ثانياً — قواعد خطة الصفقة:
1. اجعل `entry_high` مساوياً للسعر الحالي `price`، واجعل `entry_low` منطقة شراء منطقية أقل من `entry_high` بنسبة 0.8% إلى 1.8%.
2. اعتمد على `suggested_sl` لوضع وقف خسارة (`sl`) بمسافة بين 2.2% و 6.5% أسفل الدخول.
3. اجعل `tp1` هدف تأمين سريع بعائد للمخاطرة لا يقل عن {tuning['min_rr_ratio']} (وبحد أقصى +7.5%)، واجعل `tp2` بداية انطلاق الموجة المفتوحة (النظام يكمّل بعد TP2 بوقف متحرك وقفل أرباح متدرج لاصطياد +20% إلى +50%).
4. أعط الفرص القوية فعلاً والمباحة النشاط تقييماً من 8 إلى 10، واكتب `whale_read` (توضيح تجميع الحيتان الحقيقي وصافي السيولة الداخلة وتجاوز الطلبات الوهمية) و `tech_read` بلغة عربية مالية واضحة دون ذكر أي أسماء متغيرات برمجية بالإنجليزية.

حالة السوق: BTC {regime['btc_price']}$ (15د: {regime['btc_15m']:+.2f}% | 1س: {regime['btc_1h']:+.2f}% | 24س: {regime['btc_24h']:+.2f}% | 4H صاعد: {regime['btc_4h_bullish']})
الفرص المرشحة: {json.dumps(clean_candidates, ensure_ascii=False)}

أرجع JSON بهذه البنية الدقيقة فقط:
{{
  "signals": [
    {{"base": "XRP", "confidence": 8, "risk_level": "فرصة مدروسة", "strategy": "Anti-Spoof Smart Flow", "entry_low": 0.0, "entry_high": 0.0, "tp1": 0.0, "tp2": 0.0, "sl": 0.0, "whale_read": "قراءة التجميع الفعلي وصافي السيولة الداخلة", "tech_read": "قراءة المؤشرات الفنية ونبض الارتداد", "risk_note": "تحذير مخاطر"}}
  ]
}}
"""
    res = call_gemini(state, prompt)
    if not isinstance(res, dict):
        return []
    return res.get("signals") or []


def main():
    start_t = time.time()
    state = load_state()
    if state.get("_gist_load_failed"):
        log.warning("⏸️ إيقاف هذه الدورة مؤقتاً لتعذر الاتصال بـ Secret Gist لضمان عدم تكرار الصفقات.")
        return

    regime = get_market_regime()
    engine_mode = regime["engine_mode"]

    log.info(f"تشغيل القناص الهجين V22.4 | المحرك النشط تلقائياً: {engine_mode}")
    binance_all, gate_all = fetch_all_tickers()
    funding_map = fetch_funding_rates_map()

    now_ts = int(time.time())
    state["loss_blacklist"] = {k: v for k, v in state.get("loss_blacklist", {}).items() if int(v) > now_ts}

    cleanup_non_compliant_active_trades(state, binance_all, gate_all)
    monitor_active_trades(state, binance_all, gate_all, market_shock=regime["flash_crash_pause"])
    process_telegram_commands(state, binance_all, gate_all)

    latest_news = fetch_crypto_news(max_age_minutes=45)
    process_news_driven_trades(state, raw_news=latest_news, force_manual=False, binance_all=binance_all, gate_all=gate_all)

    effective_max_trades = 3 if regime["defensive"] else MAX_ACTIVE_TRADES
    can_trade = not (
        state.get("paused")
        or regime["flash_crash_pause"]
        or len(state.get("active_trades", [])) >= effective_max_trades
    )

    news_danger, danger_msg = check_trusted_news_danger(latest_news)
    if news_danger and regime["btc_15m"] <= -0.45:
        can_trade = False
        last_alert = int(state.get("last_trusted_news_alert", 0))
        if now_ts - last_alert > 7200:
            send_telegram(
                f"🛡️ <b>تفعيل درع الأخبار اللحظي (إيقاف الشراء مؤقتاً):</b>\n"
                f"• <b>الخبر المرصود:</b> {html.escape(danger_msg)}\n"
                f"• <b>حركة البيتكوين اللحظية (15د):</b> {regime['btc_15m']:+.2f}% | سيعود البوت تلقائياً فور ظهور أول ارتداد."
            )
            state["last_trusted_news_alert"] = now_ts

    if regime.get("depeg_detail"):
        can_trade = False
        last_depeg = int(state.get("last_depeg_alert", 0))
        if now_ts - last_depeg > 7200:
            send_telegram(
                f"🚨 <b>تحذير طارئ — فك ارتباط عملة مستقرة على المنصة:</b>\n"
                f"• <b>المرصود:</b> {html.escape(regime['depeg_detail'])}\n"
                f"• تم إيقاف فتح أي صفقات جديدة تلقائياً لحين عودة الاستقرار."
            )
            state["last_depeg_alert"] = now_ts

    evolve_bot_mathematically(state, allow_loosen=can_trade)
    send_daily_scorecard_if_due(state)

    binance_active = {k: v for k, v in binance_all.items() if v["vol_usd"] >= MIN_VOLUME_USD}
    gate_active = {k: v for k, v in gate_all.items() if v["vol_usd"] >= MIN_VOLUME_USD}

    log.info(
        f"BTC: {regime['btc_price']:,.0f}$ (15د: {regime['btc_15m']:+.2f}% | 1س: {regime['btc_1h']:+.2f}% | 24س: {regime['btc_24h']:+.2f}%) | المحرك: {engine_mode}"
    )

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
        ref = (b_i if b_i["vol_usd"] >= g_i["vol_usd"] else g_i) if (b_i and g_i) else (b_i or g_i)
        chg = ref["chg_24h"]
        if engine_mode == "DIP_HUNTER":
            in_range = (-32.0 <= chg <= 4.5)
        else:
            in_range = (-2.5 <= chg <= 22.0)
        if in_range:
            tot_vol = (b_i["vol_usd"] if b_i else 0.0) + (g_i["vol_usd"] if g_i else 0.0)
            eligible.append((b, tot_vol))

    eligible.sort(key=lambda x: x[1], reverse=True)
    scan_batch = [b for b, _ in eligible[:MAX_SCAN_COINS]]

    tuning = state.get("tuning", DEFAULT_TUNING)
    req_whale = tuning["min_whale_buy_defensive"] if regime["defensive"] else tuning["min_whale_buy_normal"]
    if regime.get("daily_crash_defensive"):
        req_whale = max(req_whale, 57.0)
    if regime.get("extreme_panic"):
        req_whale = max(req_whale, 56.0)
    min_score = int(tuning.get("min_score", 58))

    stage1_passed = []
    with ThreadPoolExecutor(max_workers=25) as ex:
        for res in ex.map(
            lambda b: analyze_stage1_dual(b, binance_active.get(b), gate_active.get(b), regime["btc_24h"], engine_mode, tuning),
            scan_batch
        ):
            if not res:
                continue
            f_rate = funding_map.get(res["base"])
            res["funding_rate_pct"] = f_rate
            funding_ok = (f_rate is None) or (f_rate <= MAX_FUNDING_RATE_PCT)
            if res["score"] >= min_score and funding_ok:
                stage1_passed.append(res)

    stage1_passed.sort(key=lambda x: x["score"], reverse=True)

    all_analyzed = []
    candidates = []
    min_ob_tape = 49.0 if engine_mode == "DIP_HUNTER" else 51.5
    with ThreadPoolExecutor(max_workers=15) as ex:
        for res in ex.map(enrich_whales_stage2, stage1_passed[:50]):
            all_analyzed.append(res)
            real_ob_ok = (not res.get("is_spoofed", False)) and res["ob_support_pct"] >= 60.0 and res["taker_buy_pct"] >= min_ob_tape
            flow_ok = (
                (res["taker_buy_pct"] >= req_whale and res["net_delta_usd"] > 0)
                or (res["twap_clusters"] >= 2 and res["taker_buy_pct"] >= 51.0 and res["net_delta_usd"] > 0)
                or real_ob_ok
            )
            if flow_ok and res["spread_pct"] <= MAX_SPREAD_PCT:
                candidates.append(res)

    candidates.sort(key=lambda x: (x["score"], x["taker_buy_pct"], x["twap_clusters"]), reverse=True)
    top_candidates = candidates[:10]

    confirmed_candidates = []
    for c in top_candidates:
        ctx = check_4h_dual(c["base"], c["primary_exchange"], engine_mode)
        if not ctx["ok_4h"]:
            continue
        allowed, shariah_reason, shariah_info = auto_verify_coin_shariah(state, c["base"], use_ai_for_unknown=True)
        if not allowed:
            log.info(f"🛡️ استبعاد {c['base']} تلقائياً بالفلتر الشرعي: {shariah_reason}")
            continue
        c.update(ctx)
        c["project_name"] = shariah_info.get("project_name", c["base"])
        c["sector_ar"] = shariah_info.get("sector_ar", "تقنية")
        confirmed_candidates.append(c)

    log.info(
        f"قمع الفلترة V22.4 ({engine_mode}): مسح {len(scan_batch)} -> فني 1H: {len(stage1_passed)} -> "
        f"حيتان/Anti-Spoof (≥{req_whale:.1f}%): {len(candidates)} -> شرعي + 4H: {len(confirmed_candidates)}"
    )

    if state.get("force_scan_report"):
        state["force_scan_report"] = False
        all_analyzed.sort(key=lambda x: (x["score"], x["taker_buy_pct"]), reverse=True)
        top_watch = []
        for w in all_analyzed:
            ok_s, _, s_inf = auto_verify_coin_shariah(state, w["base"], use_ai_for_unknown=False)
            if ok_s:
                w["sector_ar"] = s_inf.get("sector_ar", "تقنية")
                top_watch.append(w)
            if len(top_watch) >= 3:
                break

        eng_ar = "🧲 محرك القيعان والارتداد السريع" if engine_mode == "DIP_HUNTER" else "🚀 محرك الزخم"
        if regime.get("daily_crash_halt"):
            pause_note = f" | 🛑 درع الانهيار اليومي مفعّل (هبوط 24س: BTC {regime['btc_24h']:+.1f}% | ETH {regime['eth_24h']:+.1f}%) بانتظار ارتداد 1H"
        elif not can_trade:
            pause_note = " | ⏸️ درع الحماية اللحظي مفعّل بسبب هبوط عنيف غير طبيعي"
        else:
            pause_note = ""

        diag_header = (
            f"🔎 <b>تقرير الفحص الفوري والتشخيص ({eng_ar})</b>\n"
            f"• <b>حالة السوق اللحظية:</b> BTC: <b>{regime['btc_price']:,.0f}$</b> (15د: {regime['btc_15m']:+.2f}% | 1س: {regime['btc_1h']:+.2f}% | 24س: {regime['btc_24h']:+.2f}%){pause_note}\n"
            f"• <b>نتيجة الغربلة:</b> فحص <b>{len(scan_batch)}</b> عملة ← نجح فنياً <b>{len(stage1_passed)}</b> ← عدّى الحيتان/Anti-Spoof <b>{len(candidates)}</b> ← جاهز بالكامل <b>{len(confirmed_candidates)}</b>\n\n"
        )

        if top_watch:
            w_lines = [diag_header + "📋 <b>أقرب 3 عملات مباحة وسبب عدم إرسالها كصفقة:</b>\n"]
            for i, w in enumerate(top_watch, 1):
                reasons = []
                if not can_trade:
                    reasons.append("درع حماية السوق/الانهيار اليومي يوقف الدخول حالياً")
                if w.get("is_spoofed"):
                    reasons.append("⚠️ رصد طلبات شراء وهمية (Spoofing) في الأوردر بوك")
                if w["taker_buy_pct"] < req_whale:
                    reasons.append(f"شراء الحيتان <b>{w['taker_buy_pct']}%</b> (المطلوب ≥ {req_whale:.1f}%)")
                if w["spread_pct"] > MAX_SPREAD_PCT:
                    reasons.append(f"السبريد مرتفع <b>{w['spread_pct']}%</b>")
                ctx_check = check_4h_dual(w["base"], w["primary_exchange"], engine_mode)
                if not ctx_check["ok_4h"]:
                    reasons.append(f"فريم 4 ساعات غير داعم ({ctx_check['context_4h']})")
                why_txt = " + ".join(reasons) if reasons else "بانتظار تأكيد الذكاء الاصطناعي ونقطة دخول آمنة"

                w_lines.append(
                    f"{i}) <b>{w['base']}/USDT ({w['primary_exchange']})</b> — التقييم: <b>{w['score']}/100</b>\n"
                    f"   • السعر: <code>{w['price']}</code> (<b>{w['chg_24h']:+.1f}%</b>) | RSI: <b>{w['rsi']}</b> | شراء فوري: <b>{w['taker_buy_pct']}%</b> | تجميع: <b>{w['twap_clusters']}</b>\n"
                    f"   • <b>سبب الانتظار:</b> {why_txt}"
                )
            send_telegram("\n".join(w_lines))
        else:
            send_telegram(
                diag_header +
                "⚠️ <b>السبب:</b> السوق في حالة ركود/ترقّب شديد، ولم تصل أي عملة مباحة حتى للتقييم الفني المبدئي في هذه اللحظة."
            )

    if not can_trade:
        save_state(state)
        return

    signals = select_signals_dual_ai(state, regime, confirmed_candidates)
    if confirmed_candidates and not signals:
        log.info("Gemini لم يرجع إشارات للعملات المرشحة في هذه الدورة.")

    min_conf = 8
    if regime["defensive"] or regime.get("extreme_panic"):
        max_picks = 1
    else:
        max_picks = MAX_NEW_PICKS_BULL if engine_mode == "MOMENTUM" else MAX_NEW_PICKS_DIP
    valid_signals, cand_map = [], {c["base"]: c for c in confirmed_candidates}

    cap = float(state.get("capital_usd", DEFAULT_CAPITAL_USD))
    risk_pct = float(state.get("risk_pct", RISK_PER_TRADE_PCT))
    max_exposure_usd = cap * (MAX_TOTAL_EXPOSURE_PCT / 100.0)
    max_exch_usd = cap * (MAX_EXCHANGE_EXPOSURE_PCT / 100.0)
    current_exposure_usd = sum(float(t.get("pos_usd", 0)) for t in state.get("active_trades", []))
    exch_exposure = {
        "Binance": sum(float(t.get("pos_usd", 0)) for t in state.get("active_trades", []) if t.get("exchange") == "Binance"),
        "Gate.io": sum(float(t.get("pos_usd", 0)) for t in state.get("active_trades", []) if t.get("exchange") == "Gate.io"),
    }

    for sig in signals:
        base = str(sig.get("base", "")).upper().strip()
        conf = int(sig.get("confidence", 0))
        if base not in cand_map or not is_valid_base(base):
            continue
        if conf < min_conf:
            log.info(f"استبعاد {base} من Gemini: القناعة {conf}/10 أقل من {min_conf}.")
            continue

        c = cand_map[base]
        exch = c["primary_exchange"]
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
            fallback_sl = float(c.get("suggested_sl", 0))
            fb_pct = ((entry_high - fallback_sl) / entry_high) * 100.0 if (fallback_sl > 0 and fallback_sl < entry_high) else 0.0
            if MIN_SL_DIST_PCT <= fb_pct <= MAX_SL_DIST_PCT:
                sl = fallback_sl
            else:
                sl = format_price_smart(entry_high * 0.966)

        risk = entry_high - sl
        sl_pct = (risk / entry_high) * 100.0
        min_req_tp1 = format_price_smart(entry_high + (risk * tuning["min_rr_ratio"]))
        max_allowed_tp1 = format_price_smart(entry_high * (1.0 + MAX_TP1_GAIN_PCT / 100.0))
        if tp1 < min_req_tp1:
            tp1 = min_req_tp1
        if tp1 > max_allowed_tp1:
            tp1 = max_allowed_tp1

        min_req_tp2 = format_price_smart(max(entry_high + ((tp1 - entry_high) * 1.40), tp1 * 1.025))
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
            if exch_exposure.get(exch, 0.0) + pos_usd > max_exch_usd:
                log.info(f"تخطي {base} لتجاوز سقف انكشاف منصة {exch} ({max_exch_usd:,.0f}$).")
                continue
            current_exposure_usd += pos_usd
            exch_exposure[exch] = exch_exposure.get(exch, 0.0) + pos_usd
            valid_signals.append((sig, c, pos_usd, risk_usd, entry_low, entry_high, tp1, tp2, sl))
            if len(valid_signals) >= max_picks:
                break
        else:
            log.info(f"استبعاد {base}: SL {sl_pct:.2f}% | R:R {rr_ratio:.2f} (المطلوب {tuning['min_rr_ratio']}).")

    if valid_signals:
        state["last_signal_created_ts"] = now_ts
        mode_txt = "🧲 محرك القيعان والارتداد السريع (سوق هابط/عرضي)" if engine_mode == "DIP_HUNTER" else "🚀 محرك الزخم والاختراقات السريعة (ترند صاعد)"
        lines = [
            f"🎯 <b>رادار القناص الهجين V22.4 (Binance + Gate.io) — أقوى ({len(valid_signals)}) فرص</b>",
            f"⚙️ المحرك النشط تلقائياً: <b>{mode_txt}</b> | الخوف والطمع: <b>{regime['fng_val']}</b>",
            f"₿ البيتكوين: <b>{regime['btc_price']:,.0f}$</b> (15د: {regime['btc_15m']:+.2f}% | 1س: {regime['btc_1h']:+.2f}% | 24س: {regime['btc_24h']:+.2f}%)",
            f"💰 رأس المال: <b>{cap:,.0f}$</b> | المخاطرة: <b>{risk_pct}%</b>\n",
        ]
        now_str = datetime.now(CAIRO_TZ).strftime("%Y-%m-%d %H:%M")
        for idx, (sig, c, pos_usd, risk_usd, entry_low, entry_high, tp1, tp2, sl) in enumerate(valid_signals, 1):
            base = c["base"]
            exch = c["primary_exchange"]
            f_txt = f"<b>{c['funding_rate_pct']:+.4f}%</b>" if c.get("funding_rate_pct") is not None else "<b>Spot فقط</b>"
            proj_label = f"{html.escape(str(c.get('project_name', base)))} ({html.escape(str(c.get('sector_ar', 'تقنية')))})"
            cvd_sign = "+" if c.get("net_delta_usd", 0) >= 0 else ""
            ob_note = "⚠️ جدار وهمي مستبعد" if c.get("is_spoofed") else f"<b>{c['ob_support_pct']}%</b> (حقيقي)"

            lines.append(
                f"<b>{idx}) 💎 {base}/USDT | ⭐ القناعة: {sig['confidence']}/10 | 📈 التقييم: {c['score']}/100</b>\n"
                f"🕌 <b>الفحص الشرعي التلقائي:</b> ✅ مباحة النشاط | المشروع: <b>{proj_label}</b>\n"
                f"🟢 {html.escape(str(sig.get('risk_level', 'فرصة هجينة متوازنة')))}\n"
                f"💡 <b>الاستراتيجية:</b> {html.escape(str(sig.get('strategy', engine_mode)))}\n"
                f"🏦 <b>المنصة:</b> {c['platforms']} (الرصد من <b>{exch}</b>) | سيولة: <b>{c['total_vol_m']} مليون $</b> | سبريد: <b>{c['spread_pct']}%</b>\n"
                f"💵 <b>السعر:</b> <code>{c['price']}</code> (تغير 24س: <b>{c['chg_24h']:+.1f}%</b>)\n"
                f"📐 <b>المؤشرات الفنية (15m + 1H + 4H):</b>\n"
                f"   • <b>الحالة الفنية:</b> {c['setup_summary']}\n"
                f"   • <b>فريم 4 ساعات:</b> {c['context_4h']} | RSI 1H: <b>{c['rsi']}</b> | MFI: <b>{c['mfi']}</b>\n"
                f"   • <b>البولينجر والمتوسطات:</b> موقع السعر <b>{c['bb_pos_pct']}%</b> | EMA20: <code>{c['ema20']}</code> | EMA50: <code>{c['ema50']}</code>\n"
                f"🐋 <b>المحافظ والتجميع ({exch}):</b> شراء فوري <b>{c['taker_buy_pct']}%</b> | صافي السيولة (CVD): <b>{cvd_sign}{c.get('net_delta_usd', 0):,.0f}$</b> | تجميع مقسّم (TWAP): <b>{c['twap_clusters']} موجات</b> | دعم الأوردر بوك: {ob_note} | تمويل: {f_txt}\n"
                f"📊 <b>قراءة المؤشرات:</b> {html.escape(str(sig.get('tech_read', '')))}\n"
                f"🧠 <b>قراءة المحافظ والتجميع:</b> {html.escape(str(sig.get('whale_read', '')))}\n"
                f"🎯 <b>الخطة:</b> دخول <code>{entry_low}</code> - <code>{entry_high}</code>\n"
                f"   • هدف 1 (تأمين): <code>{tp1}</code> (<b>+{((tp1 - entry_high) / entry_high) * 100.0:.1f}%</b>) | هدف 2 (ركوب الموجة 🚀): <code>{tp2}</code> (<b>+{((tp2 - entry_high) / entry_high) * 100.0:.1f}%+</b>)\n"
                f"   • وقف خسارة: <code>{sl}</code> (<b>{((sl - entry_high) / entry_high) * 100.0:.1f}%</b>)\n"
                f"🧮 <b>حاسبة الدخول (لرأس مال {cap:,.0f}$):</b> ادخل بمبلغ <b>{pos_usd:,.0f}$</b> (أقصى خسارة عند SL = <b>{risk_usd:,.1f}$</b>)\n"
                f"⚠️ <b>ملاحظة المخاطر:</b> {html.escape(str(sig.get('risk_note', '')))}\n"
            )
            state["last_signal_time"][base] = now_ts
            state["active_trades"].append({
                "base": base,
                "exchange": exch,
                "strategy": f"{engine_mode}: {sig.get('strategy', 'Anti-Spoof Flow')}",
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
                "entry_score": c["score"],
                "be_hit": False,
                "mid_lock_hit": False,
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
                "strategy": f"{engine_mode}: {sig.get('strategy', 'Anti-Spoof Flow')}",
                "confidence": sig["confidence"],
                "tech_score": c["score"],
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

    log.info(f"انتهت الدورة V22.4 ({engine_mode}) | طلبات Gemini: {GEMINI_CALL_COUNT} | إشارات مرسلة: {len(valid_signals)} | الوقت: {round(time.time() - start_t, 1)}ث")
    save_state(state)


if __name__ == "__main__":
    main()
