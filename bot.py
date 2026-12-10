import os
import re
import json
import time
import base64
import asyncio
import logging
import requests
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from urllib.parse import urlparse, parse_qs, quote
from http.server import HTTPServer, BaseHTTPRequestHandler
from threading import Thread
from zoneinfo import ZoneInfo

from supabase import create_client, Client
from telegram import BotCommand, Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Application, CallbackQueryHandler, CommandHandler, ContextTypes

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
IST = ZoneInfo("Asia/Kolkata")

# --- ENVIRONMENT VARIABLES ---
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip()
SUPABASE_KEY = (
    os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
    or os.environ.get("SUPABASE_KEY")
    or ""
).strip()
UPSTOX_API_KEY = os.environ.get("UPSTOX_API_KEY", "").strip()
UPSTOX_API_SECRET = os.environ.get("UPSTOX_API_SECRET", "").strip()
UPSTOX_REDIRECT_URI = os.environ.get(
    "UPSTOX_REDIRECT_URI", "https://telegram-bot-bharat-quant.onrender.com/callback"
).strip()
PORT = int(os.environ.get("PORT", 10000))

supabase: Client | None = (
    create_client(SUPABASE_URL, SUPABASE_KEY) if (SUPABASE_URL and SUPABASE_KEY) else None
)

# --- INDICES & VALIDATED F&O WATCHLIST ---
# Weekly expiry weekdays: NIFTY=Tuesday (1), SENSEX=Thursday (3); BANKNIFTY=Monthly last Tuesday
INDICES = {
    "NIFTY": {
        "key": "NSE_INDEX|Nifty 50",
        "exchange": "NSE",
        "step": 50,
        "lot": 65,
        "weekly": True,
        "expiry_weekday": 1,
    },
    "BANKNIFTY": {
        "key": "NSE_INDEX|Nifty Bank",
        "exchange": "NSE",
        "step": 100,
        "lot": 30,
        "weekly": False,
        "expiry_weekday": 1,
    },
    "SENSEX": {
        "key": "BSE_INDEX|SENSEX",
        "exchange": "BSE",
        "step": 100,
        "lot": 20,
        "weekly": True,
        "expiry_weekday": 3,
    },
}

FO_STOCKS = {
    "SBIN": "NSE_EQ|INE062A01020",
    "BHARTIARTL": "NSE_EQ|INE397D01024",
    "LT": "NSE_EQ|INE018A01030",
    "ICICIBANK": "NSE_EQ|INE090A01021",
    "INFY": "NSE_EQ|INE009A01021",
    "AXISBANK": "NSE_EQ|INE238A01034",
    "BAJFINANCE": "NSE_EQ|INE296A01032",
    "TATASTEEL": "NSE_EQ|INE081A01020",
    "KOTAKBANK": "NSE_EQ|INE237A01036",
    "RELIANCE": "NSE_EQ|INE002A01018",
    "HDFCBANK": "NSE_EQ|INE040A01034",
    "TCS": "NSE_EQ|INE467B01029",
}

DEFAULT_CALIBRATED_PARAMS = {
    "supertrend_period": 10,
    "supertrend_mult": 3.0,
    "rsi_min": 40.0,
    "rsi_max": 73.0,
    "atr_sl_mult": 1.5,
    "atr_t1_mult": 1.2,
    "atr_t2_mult": 2.0,
    "pcr_bull_min": 0.72,
    "pcr_bear_max": 1.35,
}

BOT_COMMANDS = [
    BotCommand("start", "🚀 Start Bharat Quant Cloud Bot & check status"),
    BotCommand("login", "🔐 1-Tap Upstox login & refresh daily token"),
    BotCommand("scan", "🔍 Run live NIFTY, SENSEX, BANKNIFTY & F&O scan"),
    BotCommand("positions", "📊 View active open trades & trailed SL"),
    BotCommand("pnl", "🤖 View Telegram Bot realized P&L & win rate"),
    BotCommand("app_pnl", "🖥️ View Bharat Quant App realized P&L & trades"),
    BotCommand("brain", "🧠 Check synced AI rules & validated symbols"),
    BotCommand("pause", "⏸️ Pause automated 5m market scanner"),
    BotCommand("resume", "▶️ Resume automated 5m market scanner"),
]

# In-memory milestone guard preventing duplicate alerts within a session
_TRADE_MONITOR_STATE: dict[str, dict] = {}


# --- TOKEN & SUPABASE HELPERS ---
def _is_jwt_expired(token: str) -> bool:
    """Checks Upstox JWT expiration cleanly with 60s clock skew buffer."""
    tok = str(token or "").strip()
    if not tok:
        return True
    parts = tok.split(".")
    if len(parts) != 3:
        return False
    try:
        b64 = parts[1] + "=" * (-len(parts[1]) % 4)
        payload = json.loads(base64.urlsafe_b64decode(b64))
        exp = float(payload.get("exp") or 0)
        return exp > 0 and time.time() >= (exp - 60.0)
    except Exception:
        return False


def get_config() -> dict:
    if not supabase:
        return {}
    res = supabase.table("bq_config").select("*").eq("id", 1).execute()
    return res.data[0] if res.data else {}


def update_config(fields: dict):
    if not supabase:
        return
    supabase.table("bq_config").update(fields).eq("id", 1).execute()


def save_dual_upstox_token(token: str):
    """Persists token to BOTH `upstox_token` and `upstox_access_token` in bq_config (id=1)."""
    clean_tok = str(token or "").strip()
    if not clean_tok:
        return
    update_config({
        "upstox_token": clean_tok,
        "upstox_access_token": clean_tok,
        "updated_at": datetime.now(IST).isoformat(),
    })


def resolve_active_token(cfg: dict) -> str:
    """Reads upstox_token / upstox_access_token, validates expiry, and auto-syncs both columns."""
    tok_p = str(cfg.get("upstox_token") or "").strip()
    tok_l = str(cfg.get("upstox_access_token") or "").strip()
    for tok in (tok_p, tok_l):
        if tok and not _is_jwt_expired(tok):
            if tok_p != tok or tok_l != tok:
                try:
                    save_dual_upstox_token(tok)
                except Exception:
                    pass
            return tok
    return ""


def get_optimized_params_map() -> dict:
    if not supabase:
        return {}
    try:
        res = supabase.table("optimized_params").select("*").execute()
        return {str(r["symbol"]).upper(): r for r in (res.data or []) if r.get("symbol")}
    except Exception as e:
        logging.warning(f"optimized_params fetch warning: {e}")
        return {}


def get_symbol_params(symbol: str, params_map: dict | None = None) -> tuple[dict, bool]:
    sym_u = str(symbol or "").upper().strip()
    if params_map is not None and sym_u in params_map:
        return params_map[sym_u], True
    if supabase:
        try:
            res = supabase.table("optimized_params").select("*").eq("symbol", sym_u).execute()
            if res.data:
                return res.data[0], True
        except Exception:
            pass
    return dict(DEFAULT_CALIBRATED_PARAMS), False


def get_active_rules_count() -> int:
    if not supabase:
        return 0
    try:
        res_lr = supabase.table("learned_rules").select("id").eq("is_active", True).execute()
        if res_lr.data:
            return len(res_lr.data)
        res_ai = supabase.table("ai_rules").select("id").eq("is_active", True).execute()
        return len(res_ai.data) if res_ai.data else 0
    except Exception:
        return 0


# --- HTTP SERVER: UPTIMEROBOT (GET + HEAD) & 1-TAP OAUTH CALLBACK ---
class HealthAndOAuthHandler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain")
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/callback":
            params = parse_qs(parsed.query)
            code = params.get("code", [None])[0]
            if not code:
                self._respond(400, "Missing OAuth code.")
                return
            try:
                token_resp = requests.post(
                    "https://api.upstox.com/v2/login/authorization/token",
                    headers={"accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
                    data={
                        "code": code,
                        "client_id": UPSTOX_API_KEY,
                        "client_secret": UPSTOX_API_SECRET,
                        "redirect_uri": UPSTOX_REDIRECT_URI,
                        "grant_type": "authorization_code",
                    },
                    timeout=15,
                )
                data = token_resp.json()
                access_token = data.get("access_token")
                if access_token:
                    save_dual_upstox_token(access_token)
                    cfg = get_config()
                    chat_id = cfg.get("chat_id") or cfg.get("telegram_chat_id")
                    if chat_id and BOT_TOKEN:
                        requests.post(
                            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                            json={
                                "chat_id": chat_id,
                                "text": "✅ *1-Tap Login Successful!*\nUpstox Access Token auto-saved in Supabase. Live Option & F&O Scanner is ACTIVE.",
                                "parse_mode": "Markdown",
                            },
                            timeout=10,
                        )
                    self._respond(200, "Bharat Quant Login Successful! You can close this tab and return to Telegram.")
                else:
                    self._respond(400, f"Token exchange failed: {data}")
            except Exception as e:
                self._respond(500, f"Callback error: {e}")
        else:
            self._respond(200, "Bharat Quant 24/7 Cloud Bot Active")

    def _respond(self, status: int, body: str):
        self.send_response(status)
        self.send_header("Content-type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(body.encode("utf-8"))

    def log_message(self, format, *args):
        return


def start_http_server():
    server = HTTPServer(("0.0.0.0", PORT), HealthAndOAuthHandler)
    server.serve_forever()


# --- UPSTOX DATA & INDICATORS ENGINE ---
def upstox_headers(token: str) -> dict:
    return {"Accept": "application/json", "Authorization": f"Bearer {token}"}


def _candles_list_to_df(raw_candles: list) -> pd.DataFrame:
    if not raw_candles:
        return pd.DataFrame()
    df = pd.DataFrame(raw_candles, columns=["ts", "open", "high", "low", "close", "volume", "oi"])
    df["dt"] = pd.to_datetime(df["ts"])
    if df["dt"].dt.tz is None:
        df["dt"] = df["dt"].dt.tz_localize(IST)
    else:
        df["dt"] = df["dt"].dt.tz_convert(IST)
    df = df.drop_duplicates(subset=["ts"]).sort_values("dt").set_index("dt")
    for col in ("open", "high", "low", "close", "volume", "oi"):
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)
    return df


def fetch_5m_candles(instrument_key: str, token: str, days_back: int = 4) -> pd.DataFrame:
    """Fetches multi-day 5m historical + today intraday candles via Upstox API V3/V2."""
    encoded = quote(instrument_key, safe="")
    now_ist = datetime.now(IST)
    to_d = now_ist.strftime("%Y-%m-%d")
    from_d = (now_ist - timedelta(days=days_back)).strftime("%Y-%m-%d")
    merged = []

    hist_url = f"https://api.upstox.com/v3/historical-candle/{encoded}/minutes/5/{to_d}/{from_d}"
    try:
        r_h = requests.get(hist_url, headers=upstox_headers(token), timeout=10)
        if r_h.status_code == 200:
            merged.extend(r_h.json().get("data", {}).get("candles", []) or [])
    except Exception:
        pass

    for intra_url in (
        f"https://api.upstox.com/v3/historical-candle/intraday/{encoded}/minutes/5",
        f"https://api.upstox.com/v2/historical-candle/intraday/{encoded}/5minute",
    ):
        try:
            r_i = requests.get(intra_url, headers=upstox_headers(token), timeout=10)
            if r_i.status_code == 200:
                c_i = r_i.json().get("data", {}).get("candles", []) or []
                if c_i:
                    merged.extend(c_i)
                    break
        except Exception:
            pass

    return _candles_list_to_df(merged)


def fetch_live_quote_and_1m_hl(instrument_key: str, token: str) -> dict | None:
    """Fetches live LTP and latest 1-minute candle high/low for an instrument_key."""
    if not instrument_key or not token:
        return None
    encoded = quote(instrument_key, safe="")
    ltp = 0.0
    candle_high = 0.0
    candle_low = 0.0
    candle_close = 0.0

    try:
        r_ltp = requests.get(
            f"https://api.upstox.com/v2/market-quote/ltp?instrument_key={encoded}",
            headers=upstox_headers(token),
            timeout=8,
        )
        if r_ltp.status_code == 200:
            data = r_ltp.json().get("data", {}) or {}
            for v in data.values():
                val = float(v.get("last_price") or 0.0)
                if val > 0:
                    ltp = val
                    break
    except Exception:
        pass

    for intra_1m_url in (
        f"https://api.upstox.com/v3/historical-candle/intraday/{encoded}/minutes/1",
        f"https://api.upstox.com/v2/historical-candle/intraday/{encoded}/1minute",
    ):
        try:
            r_1m = requests.get(intra_1m_url, headers=upstox_headers(token), timeout=8)
            if r_1m.status_code == 200:
                raw_1m = r_1m.json().get("data", {}).get("candles", []) or []
                df_1m = _candles_list_to_df(raw_1m)
                if not df_1m.empty:
                    latest = df_1m.iloc[-1]
                    candle_high = float(latest["high"] or 0.0)
                    candle_low = float(latest["low"] or 0.0)
                    candle_close = float(latest["close"] or 0.0)
                    break
        except Exception:
            pass

    eff_ltp = ltp if ltp > 0 else candle_close
    if eff_ltp <= 0 and candle_high <= 0:
        return None
    eff_high = max(x for x in (candle_high, eff_ltp) if x > 0)
    eff_low = min(x for x in (candle_low, eff_ltp) if x > 0)
    return {
        "ltp": round(eff_ltp, 2),
        "high": round(eff_high, 2),
        "low": round(eff_low, 2),
    }


def fetch_india_vix(token: str) -> float:
    try:
        enc = quote("NSE_INDEX|India VIX", safe="")
        r = requests.get(f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={enc}", headers=upstox_headers(token), timeout=8)
        if r.status_code == 200:
            data = r.json().get("data", {})
            for v in data.values():
                ltp = float(v.get("last_price") or 0.0)
                if ltp > 0:
                    return round(ltp, 2)
    except Exception:
        pass
    return 14.0


def compute_adx_and_rsi(df: pd.DataFrame, period: int = 14) -> tuple[float, float]:
    """Wilder smoothing ADX(14) & RSI(14)."""
    if df is None or df.empty or len(df) < period + 2:
        return 0.0, 50.0
    high = df["high"].astype(float)
    low = df["low"].astype(float)
    close = df["close"].astype(float)

    delta = close.diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta).clip(lower=0.0)
    avg_gain = gain.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    rsi_s = 100.0 - (100.0 / (1.0 + rs))
    rsi_val = float(rsi_s.iloc[-1]) if not np.isnan(rsi_s.iloc[-1]) else 50.0

    up = high.diff()
    down = -low.diff()
    plus_dm = up.where((up > down) & (up > 0.0), 0.0)
    minus_dm = down.where((down > up) & (down > 0.0), 0.0)
    prev_c = close.shift(1)
    tr = pd.concat([(high - low).abs(), (high - prev_c).abs(), (low - prev_c).abs()], axis=1).max(axis=1)
    atr_w = tr.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    plus_di = 100.0 * (plus_dm.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean() / atr_w.replace(0.0, np.nan))
    minus_di = 100.0 * (minus_dm.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean() / atr_w.replace(0.0, np.nan))
    dx = 100.0 * ((plus_di - minus_di).abs() / (plus_di + minus_di).replace(0.0, np.nan))
    adx_s = dx.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    adx_val = float(adx_s.iloc[-1]) if not np.isnan(adx_s.iloc[-1]) else 0.0
    return round(adx_val, 2), round(rsi_val, 2)


def compute_supertrend_sig(df: pd.DataFrame, period: int = 10, mult: float = 3.0) -> tuple[str, float, float]:
    """Computes Supertrend direction ('BUY'/'SELL'), line value, and 14-period ATR."""
    if df is None or df.empty or len(df) < max(5, period + 2):
        c = float(df["close"].iloc[-1]) if (df is not None and not df.empty) else 0.0
        return "BUY", c, c * 0.0075
    high, low, close = df["high"].astype(float), df["low"].astype(float), df["close"].astype(float)
    prev_c = close.shift(1).fillna(df["open"].astype(float))
    tr = pd.concat([(high - low).abs(), (high - prev_c).abs(), (low - prev_c).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    atr_14 = float(tr.tail(14).mean() or (float(close.iloc[-1]) * 0.0075))
    hl2 = (high + low) / 2.0
    upper = (hl2 + mult * atr).copy()
    lower = (hl2 - mult * atr).copy()
    trend = [1] * len(df)
    for i in range(1, len(df)):
        if close.iloc[i] > upper.iloc[i - 1]:
            trend[i] = 1
        elif close.iloc[i] < lower.iloc[i - 1]:
            trend[i] = -1
        else:
            trend[i] = trend[i - 1]
            if trend[i] == 1 and lower.iloc[i] < lower.iloc[i - 1]:
                lower.iloc[i] = lower.iloc[i - 1]
            if trend[i] == -1 and upper.iloc[i] > upper.iloc[i - 1]:
                upper.iloc[i] = upper.iloc[i - 1]
    sig = "BUY" if trend[-1] == 1 else "SELL"
    st_val = float(lower.iloc[-1] if trend[-1] == 1 else upper.iloc[-1])
    return sig, round(st_val, 2), round(atr_14, 2)


def compute_ut_bot_sig(df: pd.DataFrame, key_value: float = 1.0, atr_period: int = 10) -> str:
    """Computes UT Bot signal ('BUY'/'SELL') on 5m candles."""
    if df is None or df.empty or len(df) < atr_period + 2:
        return "BUY"
    high, low, close = df["high"].astype(float), df["low"].astype(float), df["close"].astype(float)
    prev_c = close.shift(1).fillna(close)
    tr = pd.concat([(high - low).abs(), (high - prev_c).abs(), (low - prev_c).abs()], axis=1).max(axis=1)
    n_loss = key_value * tr.rolling(atr_period, min_periods=1).mean()
    stop = float(close.iloc[0])
    pos = 1
    for i in range(1, len(df)):
        c_now = float(close.iloc[i])
        c_prev = float(close.iloc[i - 1])
        nl = float(n_loss.iloc[i] or 0.0)
        if c_now > stop and c_prev > stop:
            stop = max(stop, c_now - nl)
        elif c_now < stop and c_prev < stop:
            stop = min(stop, c_now + nl)
        elif c_now > stop:
            stop = c_now - nl
            pos = 1
        else:
            stop = c_now + nl
            pos = -1
    return "BUY" if pos == 1 else "SELL"


def compute_scalp_option_levels(entry: float, vix: float = 14.0) -> tuple[float, float, float, float, float]:
    """Returns (sl, t1, t2, t3, entry_pct_sl): -18% (-20% VIX>=16) / +18% T1 / +32% T2 / +55% T3."""
    sl_pct = 0.20 if float(vix or 14.0) >= 16.0 else 0.18
    sl = round(entry * (1.0 - sl_pct), 1)
    t1 = round(entry * 1.18, 1)
    t2 = round(entry * 1.32, 1)
    t3 = round(entry * 1.55, 1)
    return sl, t1, t2, t3, sl_pct


def analyze_symbol_metrics(df_5m: pd.DataFrame, params: dict, is_index: bool = False) -> dict | None:
    """Computes tuned 15m ST, 5m UT Bot, VWAP, 5m EMAs, normalized vol, and dual-mode ADX/RSI."""
    if df_5m is None or df_5m.empty or len(df_5m) < 20:
        return None
    df_15m = (
        df_5m[["open", "high", "low", "close", "volume"]]
        .resample("15min")
        .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
        .dropna()
    )
    if len(df_15m) < 16:
        df_15m = df_5m

    last_dt = df_5m.index[-1].date()
    today_df = df_5m[df_5m.index.date == last_dt]
    if today_df.empty:
        today_df = df_5m.tail(20)

    curr_price = float(df_5m["close"].iloc[-1])
    vol_sum = float(today_df["volume"].sum())
    if vol_sum > 0:
        vwap = float((today_df["close"] * today_df["volume"]).sum() / vol_sum)
    else:
        tp = (today_df["high"] + today_df["low"] + today_df["close"]) / 3.0
        vwap = float(tp.mean())

    ema_9_5m = float(df_5m["close"].ewm(span=9, adjust=False).mean().iloc[-1])
    ema_20_5m = float(df_5m["close"].ewm(span=20, adjust=False).mean().iloc[-1])

    st_p = int(params.get("supertrend_period", 10))
    st_m = float(params.get("supertrend_mult", 3.0))
    st_sig, st_val, atr_14 = compute_supertrend_sig(df_15m, period=st_p, mult=st_m)
    ut_sig = compute_ut_bot_sig(df_5m, key_value=1.0, atr_period=10)
    adx_15m, rsi_15m = compute_adx_and_rsi(df_15m, period=14)
    adx_5m, rsi_5m = compute_adx_and_rsi(df_5m, period=14)

    # Bar-normalized volume spike (recent 3 x 5m vs trailing 60-bar positive mean)
    recent_v = float(today_df["volume"].tail(min(3, len(today_df))).mean())
    pos_v = df_5m["volume"].tail(60)
    pos_v = pos_v[pos_v > 0]
    avg_v = float(pos_v.mean()) if not pos_v.empty else 0.0
    vol_spike = round(recent_v / avg_v, 2) if avg_v > 0 else 1.2

    # ±0.05% EMA-20 buffer when Spot, VWAP, Supertrend, and UT Bot confirm same bias
    bull_aligned = curr_price > vwap and (
        curr_price > ema_20_5m or (st_sig == "BUY" and ut_sig == "BUY" and curr_price >= ema_20_5m * 0.9995)
    )
    bear_aligned = curr_price < vwap and (
        curr_price < ema_20_5m or (st_sig == "SELL" and ut_sig == "SELL" and curr_price <= ema_20_5m * 1.0005)
    )

    bias = "BULLISH" if (bull_aligned and st_sig == "BUY" and ut_sig == "BUY") else (
        "BEARISH" if (bear_aligned and st_sig == "SELL" and ut_sig == "SELL") else "NEUTRAL"
    )
    vwap_diff_pct = ((curr_price - vwap) / vwap) * 100.0 if vwap > 0 else 0.0
    ema9_ok = (ema_9_5m >= ema_20_5m * 0.9997) if bias == "BULLISH" else (ema_9_5m <= ema_20_5m * 1.0003)

    return {
        "price": round(curr_price, 2),
        "vwap": round(vwap, 2),
        "vwap_diff_pct": round(vwap_diff_pct, 3),
        "ema_9_5m": round(ema_9_5m, 2),
        "ema_20_5m": round(ema_20_5m, 2),
        "ema9_ok": ema9_ok,
        "st_sig": st_sig,
        "st_val": st_val,
        "ut_sig": ut_sig,
        "adx_15m": adx_15m,
        "rsi_15m": rsi_15m,
        "adx_5m": adx_5m,
        "rsi_5m": rsi_5m,
        "vol_spike": vol_spike,
        "atr_14": atr_14,
        "bias": bias,
    }


def passes_index_scalp_vwap_gate(m: dict, opt_vol_spike: float) -> bool:
    """
    Enforces the 0.05% VWAP separation buffer on 5m INDEX_SCALP with fast-momentum override:
    15m Supertrend + 5m UT Bot + 5m EMA(9/20) aligned in the same direction AND
    (5m ADX(14) >= 20.0 OR ATM option volume >= 1.5x 10-bar average).
    """
    if abs(float(m.get("vwap_diff_pct") or 0.0)) >= 0.05:
        return True
    bias = m.get("bias")
    if bias == "BULLISH":
        dir_aligned = (
            m.get("st_sig") == "BUY"
            and m.get("ut_sig") == "BUY"
            and float(m.get("ema_9_5m") or 0.0) > float(m.get("ema_20_5m") or 0.0)
        )
    elif bias == "BEARISH":
        dir_aligned = (
            m.get("st_sig") == "SELL"
            and m.get("ut_sig") == "SELL"
            and float(m.get("ema_9_5m") or 0.0) < float(m.get("ema_20_5m") or 0.0)
        )
    else:
        dir_aligned = False
    if not dir_aligned:
        return False
    return float(m.get("adx_5m") or 0.0) >= 20.0 or float(opt_vol_spike or 0.0) >= 1.5


def select_contract_expiry(contracts: list, meta: dict, now_ist: datetime) -> str | None:
    """
    Rule #13 Per-Symbol 0DTE Expiry Selector:
    - NIFTY (Tuesday weekly) & SENSEX (Thursday weekly): never pick same-day 0DTE expiry; shift to next week.
    - BANKNIFTY (monthly): pick nearest valid current-month expiry (> today if same-day 0DTE).
    """
    today_str = now_ist.strftime("%Y-%m-%d")
    is_zero_dte_day = (now_ist.weekday() == meta["expiry_weekday"]) if meta.get("weekly") else False
    all_exps = sorted({c["expiry"] for c in contracts if c.get("expiry") and c["expiry"] >= today_str})
    if not all_exps:
        return None
    if meta.get("weekly"):
        eligible = [e for e in all_exps if e > today_str] if is_zero_dte_day else all_exps
        return eligible[0] if eligible else all_exps[-1]
    eligible = [e for e in all_exps if e > today_str]
    return eligible[0] if eligible else all_exps[0]


def _pick_best_inst(index_name: str, step: float, spot_price: float, side: str, chain: list) -> tuple[int, float, float, str] | None:
    """
    Selects best option strike within the ₹60-₹220 sweet spot.
    Scans ATM through 4-OTM (+ 1-ITM fallback) for SENSEX and BANKNIFTY, and up to 2-OTM for NIFTY.
    """
    if not chain or step <= 0:
        return None
    atm_k = round(spot_price / step) * step
    otm_dir = 1 if side == "CE" else -1
    max_otm = 4 if index_name in ("SENSEX", "BANKNIFTY") else 2
    pref_strikes = [atm_k + i * otm_dir * step for i in range(max_otm + 1)] + [atm_k - otm_dir * step]

    by_strike = {float(r.get("strike_price") or 0.0): r for r in chain}
    opt_key_field = "call_options" if side == "CE" else "put_options"
    candidates = []
    for idx, k in enumerate(pref_strikes):
        row = by_strike.get(float(k))
        if not row:
            continue
        blk = row.get(opt_key_field) or {}
        ltp = float((blk.get("market_data") or {}).get("ltp") or 0.0)
        okey = blk.get("instrument_key") or ""
        if ltp > 0 and okey:
            candidates.append((idx, float(k), ltp, okey))

    if not candidates:
        return None

    atm_1otm_sweet = [c for c in candidates if c[0] <= 1 and 60.0 <= c[2] <= 220.0]
    sweet = [c for c in candidates if 60.0 <= c[2] <= 220.0]
    usable = [c for c in candidates if 50.0 <= c[2] <= 260.0]
    if atm_1otm_sweet:
        picked = sorted(atm_1otm_sweet, key=lambda c: (abs(c[2] - 140.0), c[0]))[0]
    elif sweet:
        picked = sorted(sweet, key=lambda c: (abs(c[2] - 140.0), c[0]))[0]
    elif usable:
        picked = sorted(usable, key=lambda c: (0 if c[0] <= 1 else 1, abs(c[2] - 140.0), c[0]))[0]
    else:
        picked = candidates[0]

    max_cap = 1650.0 if index_name == "BANKNIFTY" else 750.0
    if picked[2] > max_cap:
        return None
    return picked


def fetch_best_option_contract(index_name: str, meta: dict, spot_price: float, side: str, token: str, now_ist: datetime):
    """
    Fetches live Option Chain (with 0DTE Rule #13 skip, PCR, OI Walls) and selects
    best strike via _pick_best_inst prioritizing the ₹60-₹220 sweet spot.
    """
    encoded = quote(meta["key"], safe="")
    c_res = requests.get(f"https://api.upstox.com/v2/option/contract?instrument_key={encoded}", headers=upstox_headers(token), timeout=10).json()
    contracts = c_res.get("data", [])
    if not contracts:
        return None

    target_expiry = select_contract_expiry(contracts, meta, now_ist)
    if not target_expiry:
        return None

    oc_res = requests.get(
        f"https://api.upstox.com/v2/option/chain?instrument_key={encoded}&expiry_date={target_expiry}",
        headers=upstox_headers(token),
        timeout=10,
    ).json()
    chain = oc_res.get("data", [])
    if not chain:
        return None

    total_pe_oi = sum(int(r.get("put_options", {}).get("market_data", {}).get("oi") or 0) for r in chain)
    total_ce_oi = sum(int(r.get("call_options", {}).get("market_data", {}).get("oi") or 0) for r in chain)
    pcr = round(total_pe_oi / max(total_ce_oi, 1), 2)

    # Top Call / Put OI Walls for 0.15% room guard
    call_wall = max(chain, key=lambda r: int(r.get("call_options", {}).get("market_data", {}).get("oi") or 0)).get("strike_price", 0.0)
    put_wall = max(chain, key=lambda r: int(r.get("put_options", {}).get("market_data", {}).get("oi") or 0)).get("strike_price", 0.0)

    picked = _pick_best_inst(index_name, meta["step"], spot_price, side, chain)
    if not picked:
        return None

    # Fetch 5m option candles to verify ATM/contract volume surge & 5m breakout high
    opt_vol_spike = 0.0
    opt_5m_high = picked[2]
    try:
        opt_df = fetch_5m_candles(picked[3], token, days_back=2)
        if not opt_df.empty and len(opt_df) >= 3:
            opt_5m_high = float(opt_df["high"].iloc[-1] or picked[2])
            vols = opt_df["volume"].tolist()
            recent_v = float(vols[-1] or 0.0)
            prior = [float(v) for v in vols[-11:-1] if float(v) > 0]
            if prior and recent_v > 0:
                opt_vol_spike = round(recent_v / (sum(prior) / len(prior)), 2)
    except Exception:
        pass

    return {
        "expiry": target_expiry,
        "strike": picked[1],
        "side": side,
        "premium": picked[2],
        "opt_key": picked[3],
        "pcr": pcr,
        "call_wall": float(call_wall or 0.0),
        "put_wall": float(put_wall or 0.0),
        "opt_vol_spike": opt_vol_spike,
        "opt_5m_high": round(opt_5m_high, 1),
    }


def _already_open_trade(contract_label: str, base_sym: str, today_str: str) -> bool:
    if not supabase:
        return False
    try:
        r1 = supabase.table("bq_trades").select("id").eq("symbol", contract_label).eq("status", "OPEN").execute()
        if r1.data:
            return True
        r2 = (
            supabase.table("morning_trades")
            .select("id")
            .eq("trade_date", today_str)
            .eq("symbol", base_sym)
            .eq("status", "OPEN")
            .execute()
        )
        return bool(r2.data)
    except Exception:
        return False


def persist_signal_to_supabase(signal: dict):
    """Writes signal cleanly to BOTH `bq_trades` (exact live schema) AND `morning_trades` + `paper_trades`."""
    if not supabase:
        return
    contract_label = signal["contract_label"]
    try:
        supabase.table("bq_trades").insert({
            "symbol": contract_label,
            "instrument_key": signal["instrument_key"],
            "side": signal["side_action"],
            "entry_price": signal["entry"],
            "stop_loss": signal["sl"],
            "target_1": signal["t1"],
            "target_2": signal["t2"],
            "status": "OPEN",
            "strategy_reason": signal["strategy_reason"],
            "segment": signal["bq_segment"],
            "option_type": signal.get("option_type"),
            "strike_price": signal.get("strike"),
            "expiry_date": signal.get("expiry"),
        }).execute()
    except Exception as e:
        logging.error(f"bq_trades insert error ({contract_label}): {e}")

    reason_text = f"{signal['action_text']} | {signal['strategy_reason']}"
    if signal.get("t3"):
        reason_text += f" | T3: ₹{signal['t3']}"

    mt_payload = {
        "trade_date": signal["trade_date"],
        "symbol": signal["base_symbol"],
        "exchange": signal["exchange"],
        "instrument": signal["instrument"],
        "action": signal["action_text"],
        "side": signal["side_action"],
        "direction": signal["direction"],
        "lots": signal["lots"],
        "lot_size": signal["lot_size"],
        "quantity": signal["quantity"],
        "is_paper": True,
        "expiry_date": signal.get("expiry"),
        "strike": signal.get("strike"),
        "option_type": signal.get("option_type"),
        "entry_price": signal["entry"],
        "stop_loss": signal["sl"],
        "target_1": signal["t1"],
        "target_2": signal["t2"],
        "pnl": 0.0,
        "status": "OPEN",
        "outcome": "PENDING",
        "timeframe": signal["timeframe"],
        "strategy": signal["strategy"][:100],
        "confidence": signal["confidence"],
        "reason": reason_text,
    }
    try:
        supabase.table("morning_trades").insert(mt_payload).execute()
    except Exception as e:
        logging.warning(f"morning_trades mirror notice ({contract_label}): {e}")

    pt_payload = {
        "trade_date": signal["trade_date"],
        "symbol": signal["base_symbol"],
        "side": signal["side_action"],
        "direction": signal["direction"],
        "quantity": signal["quantity"],
        "entry_price": signal["entry"],
        "stop_loss": signal["sl"],
        "target_1": signal["t1"],
        "target_2": signal["t2"],
        "pnl": 0.0,
        "status": "OPEN",
        "outcome": "PENDING",
        "reason": reason_text,
    }
    try:
        supabase.table("paper_trades").insert(pt_payload).execute()
    except Exception as e:
        logging.warning(f"paper_trades mirror notice ({contract_label}): {e}")


# --- LIVE POSITION MILESTONE MONITOR ---
def _extract_reason_number(text: str, pattern: str) -> float | None:
    if not text:
        return None
    m = re.search(pattern, str(text))
    if not m:
        return None
    try:
        return float(m.group(1))
    except (TypeError, ValueError):
        return None


def _safe_update_trade_row(table_name: str, row_id, primary_fields: dict, optional_fields: dict | None = None):
    if not supabase or row_id is None:
        return
    if primary_fields:
        try:
            supabase.table(table_name).update(primary_fields).eq("id", row_id).execute()
        except Exception as e:
            logging.warning(f"{table_name} update warning (id={row_id}): {e}")
    if optional_fields:
        try:
            supabase.table(table_name).update(optional_fields).eq("id", row_id).execute()
        except Exception:
            pass


def _build_contract_label_from_mt(mt_row: dict) -> str:
    sym = str(mt_row.get("symbol") or "").strip()
    inst = str(mt_row.get("instrument") or "").upper().strip()
    if inst == "OPT" or mt_row.get("option_type"):
        exp = str(mt_row.get("expiry_date") or "").strip()
        strike = mt_row.get("strike")
        opt_type = str(mt_row.get("option_type") or "").strip()
        if exp and strike is not None and opt_type:
            return f"{sym} {exp} {int(float(strike))} {opt_type}"
    elif inst == "EQ":
        return f"{sym} EQ"
    return str(mt_row.get("action") or sym).strip()


def _collect_open_trades_for_monitor(today_str: str) -> list[dict]:
    if not supabase:
        return []
    mt_rows = []
    bq_rows = []
    try:
        res_mt = (
            supabase.table("morning_trades")
            .select("*")
            .eq("trade_date", today_str)
            .eq("status", "OPEN")
            .execute()
        )
        mt_rows = res_mt.data or []
    except Exception as e:
        logging.warning(f"morning_trades open fetch warning: {e}")

    try:
        res_bq = supabase.table("bq_trades").select("*").eq("status", "OPEN").execute()
        bq_rows = res_bq.data or []
    except Exception as e:
        logging.warning(f"bq_trades open fetch warning: {e}")

    matched_bq_ids = set()
    trades = []

    for mt in mt_rows:
        label = _build_contract_label_from_mt(mt)
        base_sym = str(mt.get("symbol") or "").upper().strip()
        inst = str(mt.get("instrument") or ("OPT" if mt.get("option_type") else "EQ")).upper().strip()
        matched_bq = None
        for bq in bq_rows:
            bq_id = bq.get("id")
            if bq_id in matched_bq_ids:
                continue
            bq_sym = str(bq.get("symbol") or "").strip()
            if bq_sym == label:
                matched_bq = bq
                break
            if (
                inst == "OPT"
                and bq_sym.startswith(base_sym)
                and bq.get("option_type") == mt.get("option_type")
                and str(bq.get("expiry_date") or "") == str(mt.get("expiry_date") or "")
                and bq.get("strike_price") is not None
                and mt.get("strike") is not None
                and abs(float(bq.get("strike_price")) - float(mt.get("strike"))) < 0.01
            ):
                matched_bq = bq
                break
        if matched_bq and matched_bq.get("id") is not None:
            matched_bq_ids.add(matched_bq["id"])

        reason_str = " | ".join(
            str(x) for x in (mt.get("reason"), (matched_bq or {}).get("strategy_reason")) if x
        )
        entry_px = float(mt.get("entry_price") or (matched_bq or {}).get("entry_price") or 0.0)
        if entry_px <= 0:
            continue
        inst_key = (
            mt.get("instrument_key")
            or (matched_bq or {}).get("instrument_key")
            or (FO_STOCKS.get(base_sym) if inst == "EQ" else "")
            or ""
        )
        qty = int(mt.get("quantity") or (int(mt.get("lots") or 1) * int(mt.get("lot_size") or 1)) or 1)
        t3_val = mt.get("target_3") or (matched_bq or {}).get("target_3") or _extract_reason_number(
            reason_str, r"T3:\s*₹?\s*([0-9]+(?:\.[0-9]+)?)"
        )
        if t3_val is None and inst == "OPT":
            t3_val = round(entry_px * 1.55, 1)
        abv_val = _extract_reason_number(reason_str, r"ABV\s*₹?\s*([0-9]+(?:\.[0-9]+)?)")
        trigger_px = float(mt.get("trigger_price") or (matched_bq or {}).get("trigger_price") or abv_val or entry_px)
        trades.append({
            "state_key": f"mt:{mt.get('id')}" if mt.get("id") is not None else f"{today_str}:{label}",
            "mt_id": mt.get("id"),
            "bq_id": (matched_bq or {}).get("id"),
            "label": label,
            "base_symbol": base_sym,
            "instrument": inst,
            "instrument_key": inst_key,
            "side": str(mt.get("side") or (matched_bq or {}).get("side") or "BUY").upper(),
            "entry_price": entry_px,
            "stop_loss": float(mt.get("stop_loss") or (matched_bq or {}).get("stop_loss") or 0.0),
            "target_1": float(mt.get("target_1") or (matched_bq or {}).get("target_1") or 0.0),
            "target_2": float(mt.get("target_2") or (matched_bq or {}).get("target_2") or 0.0),
            "target_3": float(t3_val) if t3_val is not None else None,
            "trigger_price": trigger_px,
            "quantity": qty,
            "triggered_db": bool(mt.get("triggered") or (matched_bq or {}).get("triggered")),
            "t1_hit_db": bool(mt.get("t1_hit") or (matched_bq or {}).get("t1_hit")),
            "t2_hit_db": bool(mt.get("t2_hit") or (matched_bq or {}).get("t2_hit")),
        })

    for bq in bq_rows:
        bq_id = bq.get("id")
        if bq_id in matched_bq_ids:
            continue
        label = str(bq.get("symbol") or "").strip()
        base_sym = label.split()[0].upper() if label else ""
        inst = "OPT" if (bq.get("option_type") or str(bq.get("segment") or "").startswith("OPT")) else "EQ"
        entry_px = float(bq.get("entry_price") or 0.0)
        if entry_px <= 0:
            continue
        reason_str = str(bq.get("strategy_reason") or "")
        t3_val = bq.get("target_3") or _extract_reason_number(reason_str, r"T3:\s*₹?\s*([0-9]+(?:\.[0-9]+)?)")
        if t3_val is None and inst == "OPT":
            t3_val = round(entry_px * 1.55, 1)
        abv_val = _extract_reason_number(reason_str, r"ABV\s*₹?\s*([0-9]+(?:\.[0-9]+)?)")
        trigger_px = float(bq.get("trigger_price") or abv_val or entry_px)
        default_lot = INDICES.get(base_sym, {}).get("lot", 1) if inst == "OPT" else 1
        trades.append({
            "state_key": f"bq:{bq_id}" if bq_id is not None else f"{today_str}:{label}",
            "mt_id": None,
            "bq_id": bq_id,
            "label": label,
            "base_symbol": base_sym,
            "instrument": inst,
            "instrument_key": str(bq.get("instrument_key") or (FO_STOCKS.get(base_sym) if inst == "EQ" else "") or ""),
            "side": str(bq.get("side") or "BUY").upper(),
            "entry_price": entry_px,
            "stop_loss": float(bq.get("stop_loss") or 0.0),
            "target_1": float(bq.get("target_1") or 0.0),
            "target_2": float(bq.get("target_2") or 0.0),
            "target_3": float(t3_val) if t3_val is not None else None,
            "trigger_price": trigger_px,
            "quantity": int(bq.get("quantity") or default_lot),
            "triggered_db": bool(bq.get("triggered")),
            "t1_hit_db": bool(bq.get("t1_hit")),
            "t2_hit_db": bool(bq.get("t2_hit")),
        })

    return trades


async def monitor_open_trades_and_notify(bot, chat_id: int, now_ist: datetime | None = None):
    """
    Checks all OPEN trades every 60s during market hours against live LTP / 1m candle H/L:
    - Respects ABV trigger rules for Option trades.
    - T1 Hit: trails stop_loss to entry_price (Rule #31) and alerts.
    - T2 Hit: sends momentum milestone alert.
    - T3 Hit: closes as TARGET_3 with realized P&L.
    - Breakeven SL Hit (after T1): closes as BREAKEVEN_EXIT.
    - Stop-Loss Hit (before T1): closes as STOP_LOSS with realized P&L.
    """
    if not supabase or not chat_id:
        return
    cfg = get_config()
    token = resolve_active_token(cfg)
    if not token:
        return

    now_ist = now_ist or datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    open_trades = _collect_open_trades_for_monitor(today_str)
    if not open_trades:
        return

    quote_cache: dict[str, dict | None] = {}
    for tr in open_trades:
        ikey = tr.get("instrument_key") or ""
        if not ikey:
            continue
        if ikey not in quote_cache:
            quote_cache[ikey] = fetch_live_quote_and_1m_hl(ikey, token)
        q = quote_cache[ikey]
        if not q:
            continue

        ltp = float(q["ltp"])
        high = float(q["high"])
        low = float(q["low"])
        entry = float(tr["entry_price"])
        current_sl = float(tr["stop_loss"])
        t1 = float(tr["target_1"])
        t2 = float(tr["target_2"])
        t3 = float(tr["target_3"]) if tr["target_3"] is not None else 0.0
        qty = int(tr["quantity"] or 1)
        is_buy = (tr["side"] != "SELL")
        label = tr["label"]
        skey = tr["state_key"]

        t1_inferred = entry > 0 and current_sl > 0 and abs(current_sl - entry) < 0.01
        state = _TRADE_MONITOR_STATE.setdefault(
            skey,
            {
                "triggered": bool(tr["triggered_db"] or tr["t1_hit_db"] or tr["t2_hit_db"] or t1_inferred or tr["instrument"] == "EQ"),
                "t1_hit": bool(tr["t1_hit_db"] or t1_inferred),
                "t2_hit": bool(tr["t2_hit_db"]),
                "closed": False,
                "stop_loss": current_sl,
            },
        )
        if state.get("closed"):
            continue

        if tr["t1_hit_db"] or t1_inferred:
            state["t1_hit"] = True
            state["triggered"] = True
        if tr["t2_hit_db"]:
            state["t2_hit"] = True
            state["triggered"] = True

        # Respect ABV trigger rule for OPT trades before alerting SL/targets
        if not state["triggered"]:
            trig_px = float(tr["trigger_price"] or entry)
            crossed = (high >= trig_px) if is_buy else (low <= trig_px)
            if not crossed:
                continue
            state["triggered"] = True
            _safe_update_trade_row("morning_trades", tr["mt_id"], {}, {"triggered": True})
            _safe_update_trade_row("bq_trades", tr["bq_id"], {}, {"triggered": True})

        effective_sl = float(entry if state["t1_hit"] else (state["stop_loss"] or current_sl))
        t1_hit_prior = bool(state["t1_hit"])
        t1_reached = (t1 > 0) and ((high >= t1) if is_buy else (low <= t1))
        t2_reached = (t2 > 0) and ((high >= t2) if is_buy else (low <= t2))
        t3_reached = (t3 > 0) and ((high >= t3) if is_buy else (low <= t3))
        sl_reached = (effective_sl > 0) and ((low <= effective_sl) if is_buy else (high >= effective_sl))

        # 1. Before T1: check Stop-Loss first unless LTP itself already cleared T1 on the same bar
        ltp_cleared_t1 = (ltp >= t1) if is_buy else (ltp <= t1)
        if not t1_hit_prior and sl_reached and not (t1_reached and ltp_cleared_t1):
            exit_px = round((min(ltp, effective_sl) if is_buy else max(ltp, effective_sl)), 2)
            pnl = round(((exit_px - entry) if is_buy else (entry - exit_px)) * qty, 2)
            pct_move = round((((exit_px - entry) if is_buy else (entry - exit_px)) / entry) * 100)
            loss_abs = abs(pnl)
            closed_ts = now_ist.isoformat()
            _safe_update_trade_row(
                "morning_trades",
                tr["mt_id"],
                {"status": "STOP_LOSS", "outcome": "LOSS", "pnl": pnl},
                {"exit_price": exit_px, "closed_at": closed_ts},
            )
            _safe_update_trade_row(
                "bq_trades",
                tr["bq_id"],
                {"status": "STOP_LOSS", "pnl": pnl},
                {"exit_price": exit_px, "closed_at": closed_ts},
            )
            state["closed"] = True
            await bot.send_message(
                chat_id,
                f"🛑⚠️ *STOP-LOSS HIT:* `{label}`\n"
                f"• Entry: ₹{entry} | Exit: *₹{exit_px}* ({pct_move:+d}%)\n"
                f"• Realized P&L: *-₹{loss_abs:,.2f}*",
                parse_mode="Markdown",
            )
            continue

        # 2. T1 Hit -> Rule #31 breakeven trail (stop_loss = entry_price)
        t1_just_hit = False
        if not state["t1_hit"] and t1_reached:
            t1_px = round((max(ltp, t1) if is_buy else min(ltp, t1)), 2)
            pct_move = round((((t1_px - entry) if is_buy else (entry - t1_px)) / entry) * 100)
            state["t1_hit"] = True
            state["stop_loss"] = entry
            effective_sl = entry
            t1_just_hit = True
            _safe_update_trade_row(
                "morning_trades",
                tr["mt_id"],
                {"stop_loss": entry},
                {"t1_hit": True},
            )
            _safe_update_trade_row(
                "bq_trades",
                tr["bq_id"],
                {"stop_loss": entry},
                {"t1_hit": True},
            )
            await bot.send_message(
                chat_id,
                f"✅🎯 *T1 HIT:* `{label}` @ *₹{t1_px}* ({pct_move:+d}%)\n"
                f"🛡️ SL automatically trailed to Entry Cost (*₹{entry}*) — *Risk-Free Trade!* 🔒",
                parse_mode="Markdown",
            )

        # 3. T2 Hit
        if state["t1_hit"] and not state["t2_hit"] and t2_reached:
            t2_px = round((max(ltp, t2) if is_buy else min(ltp, t2)), 2)
            pct_move = round((((t2_px - entry) if is_buy else (entry - t2_px)) / entry) * 100)
            state["t2_hit"] = True
            _safe_update_trade_row("morning_trades", tr["mt_id"], {}, {"t2_hit": True})
            _safe_update_trade_row("bq_trades", tr["bq_id"], {}, {"t2_hit": True})
            await bot.send_message(
                chat_id,
                f"🔥🚀 *TARGET 2 ACHIEVED:* `{label}`!\n"
                f"• Entry: ₹{entry} | LTP: *₹{t2_px}* ({pct_move:+d}%) 🔥💰",
                parse_mode="Markdown",
            )

        # 4. T3 Jackpot Hit -> Close trade as TARGET_3
        if state["t1_hit"] and t3_reached:
            t3_px = round((max(ltp, t3) if is_buy else min(ltp, t3)), 2)
            pct_move = round((((t3_px - entry) if is_buy else (entry - t3_px)) / entry) * 100)
            pnl = round(((t3_px - entry) if is_buy else (entry - t3_px)) * qty, 2)
            closed_ts = now_ist.isoformat()
            _safe_update_trade_row(
                "morning_trades",
                tr["mt_id"],
                {"status": "TARGET_3", "outcome": "WIN", "pnl": pnl},
                {"exit_price": t3_px, "closed_at": closed_ts},
            )
            _safe_update_trade_row(
                "bq_trades",
                tr["bq_id"],
                {"status": "TARGET_3", "pnl": pnl},
                {"exit_price": t3_px, "closed_at": closed_ts},
            )
            state["closed"] = True
            await bot.send_message(
                chat_id,
                f"🏆💎 *TARGET 3 JACKPOT HIT:* `{label}`!\n"
                f"• Entry: ₹{entry} | Exit: *₹{t3_px}* ({pct_move:+d}%)\n"
                f"• Net Profit: *+₹{pnl:,.2f}* 🚀🎉",
                parse_mode="Markdown",
            )
            continue

        # 5. Breakeven SL Hit (after T1) -> Close trade as BREAKEVEN_EXIT
        be_ltp_breached = (ltp <= effective_sl) if is_buy else (ltp >= effective_sl)
        if state["t1_hit"] and sl_reached and (not t1_just_hit or be_ltp_breached):
            closed_ts = now_ist.isoformat()
            _safe_update_trade_row(
                "morning_trades",
                tr["mt_id"],
                {"status": "BREAKEVEN_EXIT", "outcome": "BREAKEVEN", "pnl": 0.0},
                {"exit_price": entry, "closed_at": closed_ts},
            )
            _safe_update_trade_row(
                "bq_trades",
                tr["bq_id"],
                {"status": "BREAKEVEN_EXIT", "pnl": 0.0},
                {"exit_price": entry, "closed_at": closed_ts},
            )
            state["closed"] = True
            await bot.send_message(
                chat_id,
                f"🛡️⚖️ *BREAKEVEN SL HIT:* `{label}`\n"
                f"• Closed safely at Entry Cost (*₹{entry}*) — Zero Loss! ✅",
                parse_mode="Markdown",
            )


# --- SCANNER LOGIC ---
async def run_market_scan(bot, chat_id: int, manual: bool = False):
    cfg = get_config()
    token = resolve_active_token(cfg)
    if not token:
        if manual:
            await bot.send_message(chat_id, "⚠️ Upstox token missing/expired. Use /login for 1-Tap Login.")
        return

    now_ist = datetime.now(IST)
    mins_now = now_ist.hour * 60 + now_ist.minute
    is_live_market_hours = (now_ist.weekday() < 5) and (555 <= mins_now <= 930)  # 09:15 AM - 03:30 PM IST
    today_str = now_ist.strftime("%Y-%m-%d")
    params_map = get_optimized_params_map()
    vix = fetch_india_vix(token)
    rules_count = get_active_rules_count()
    signals_sent = 0

    # Pre-compute Index metrics concurrently so NIFTY vs BANKNIFTY consensus can be checked
    index_metrics = {}
    for name, meta in INDICES.items():
        try:
            df_5m = fetch_5m_candles(meta["key"], token, days_back=4)
            params, _ = get_symbol_params(name, params_map)
            m = analyze_symbol_metrics(df_5m, params, is_index=True)
            if m:
                index_metrics[name] = (m, params)
        except Exception as e:
            logging.error(f"Index fetch error {name}: {e}")

    nf_bias = (index_metrics.get("NIFTY", ({}, {}))[0]).get("bias", "NEUTRAL")
    bnf_bias = (index_metrics.get("BANKNIFTY", ({}, {}))[0]).get("bias", "NEUTRAL")
    conflicted_indices = nf_bias in ("BULLISH", "BEARISH") and bnf_bias in ("BULLISH", "BEARISH") and nf_bias != bnf_bias

    # 1. Index Options (NIFTY Tuesday, SENSEX Thursday, BANKNIFTY Monthly)
    for name, meta in INDICES.items():
        try:
            if name not in index_metrics or conflicted_indices:
                continue
            m, params = index_metrics[name]
            bias = m["bias"]
            if bias not in ("BULLISH", "BEARISH"):
                continue

            if vix < 10.8 and abs(m["vwap_diff_pct"]) < 0.20:
                continue

            rsi_min = min(float(params.get("rsi_min") or 40.0), 42.0)
            rsi_max = max(float(params.get("rsi_max") or 73.0), 73.0)
            if bias == "BULLISH" and not (rsi_min <= m["rsi_15m"] <= rsi_max):
                continue
            if bias == "BEARISH" and not ((100.0 - rsi_max) <= m["rsi_15m"] <= (100.0 - rsi_min)):
                continue

            side = "CE" if bias == "BULLISH" else "PE"
            opt = fetch_best_option_contract(name, meta, m["price"], side, token, now_ist)
            if not opt or opt["premium"] <= 0:
                continue

            # Dual-mode trigger: 15m ADX >= 18 OR 5m INDEX_SCALP (with 0.05% VWAP buffer + fast-momentum override)
            scalp_ok = bool(
                m["ema9_ok"]
                and (m["adx_5m"] >= 16.0 or opt["opt_vol_spike"] >= 1.2)
                and passes_index_scalp_vwap_gate(m, opt["opt_vol_spike"])
            )
            if m["adx_15m"] < 18.0 and not scalp_ok:
                continue
            mode_label = "5m INDEX_SCALP" if m["adx_15m"] < 18.0 else "15m TREND_ORB"

            # PCR & 0.15% OI Wall room guard
            pcr_bull_min = max(0.68, min(float(params.get("pcr_bull_min") or 0.72), 0.75))
            pcr_bear_max = min(1.40, max(float(params.get("pcr_bear_max") or 1.35), 1.30))
            if side == "CE" and opt["pcr"] < pcr_bull_min:
                continue
            if side == "PE" and opt["pcr"] > pcr_bear_max:
                continue
            if side == "CE" and opt["call_wall"] > m["price"] and ((opt["call_wall"] - m["price"]) / m["price"]) < 0.0015:
                continue
            if side == "PE" and opt["put_wall"] > 0 and m["price"] > opt["put_wall"] and ((m["price"] - opt["put_wall"]) / m["price"]) < 0.0015:
                continue

            entry = round(opt["premium"], 2)
            sl, t1, t2, t3, sl_pct = compute_scalp_option_levels(entry, vix=vix)
            abv = round(opt["opt_5m_high"] if entry < opt["opt_5m_high"] <= entry * 1.05 else entry * 1.01, 1)
            contract_label = f"{name} {opt['expiry']} {int(opt['strike'])} {side}"

            if _already_open_trade(contract_label, name, today_str):
                continue

            signal_data = {
                "contract_label": contract_label,
                "base_symbol": name,
                "exchange": meta["exchange"],
                "instrument": "OPT",
                "bq_segment": "OPTIDX",
                "instrument_key": opt["opt_key"],
                "action_text": f"BUY {name} {int(opt['strike'])} {side}",
                "side_action": "BUY",
                "direction": bias,
                "lots": 1,
                "lot_size": meta["lot"],
                "quantity": meta["lot"],
                "option_type": side,
                "strike": opt["strike"],
                "expiry": opt["expiry"],
                "entry": entry,
                "sl": sl,
                "t1": t1,
                "t2": t2,
                "t3": t3,
                "trade_date": today_str,
                "timeframe": "5m" if mode_label == "5m INDEX_SCALP" else "15m",
                "strategy": f"{mode_label} | ST={m['st_sig']} + UT={m['ut_sig']} + VWAP",
                "confidence": 88 if mode_label == "15m TREND_ORB" else 84,
                "strategy_reason": f"{mode_label} | ABV ₹{abv} | PCR {opt['pcr']} | 5m ADX {m['adx_5m']} | OptVol {opt['opt_vol_spike']}x",
            }
            if is_live_market_hours:
                persist_signal_to_supabase(signal_data)
            preview_tag = "" if is_live_market_hours else "\n⚠️ _Market Closed: Preview only (Not logged to Journal)_"

            msg = (
                f"🔥 *BHARAT QUANT OPTION SIGNAL ({mode_label})*\n"
                f"📌 *Contract:* `{contract_label}` ({'CALL' if side == 'CE' else 'PUT'})\n"
                f"• *Expiry:* {opt['expiry']} | *Strike:* {int(opt['strike'])}\n"
                f"• *Spot:* ₹{m['price']:.2f} | *VWAP:* ₹{m['vwap']:.2f} | *Lot:* {meta['lot']}\n"
                f"• *Buy Premium:* ₹{entry} (*Trigger ABV ₹{abv}*)\n"
                f"• *Stop-Loss:* ₹{sl} (-{int(sl_pct * 100)}%)\n"
                f"• *Targets:* T1 ₹{t1} (+18% ⏩ Trail SL to Cost) | T2 ₹{t2} (+32%) | T3 ₹{t3} (+55%)\n"
                f"• *PCR:* {opt['pcr']} | *VIX:* {vix} | *AI Rules:* {rules_count}\n"
                f"• *Time:* {now_ist.strftime('%I:%M %p IST')}{preview_tag}"
            )
            await bot.send_message(chat_id, msg, parse_mode="Markdown")
            signals_sent += 1
        except Exception as e:
            logging.error(f"Index scan error {name}: {e}")

    # 2. Validated Cash Equity (EQ) Breakouts / Breakdowns
    for sym, key in FO_STOCKS.items():
        try:
            params, is_validated = get_symbol_params(sym, params_map)
            if not is_validated:
                continue
            df_5m = fetch_5m_candles(key, token, days_back=4)
            m = analyze_symbol_metrics(df_5m, params, is_index=False)
            if not m or m["bias"] not in ("BULLISH", "BEARISH"):
                continue
            if m["adx_15m"] < 18.0 or m["vol_spike"] < 1.2:
                continue

            bias = m["bias"]
            rsi_min = min(float(params.get("rsi_min") or 40.0), 42.0)
            rsi_max = max(float(params.get("rsi_max") or 73.0), 73.0)
            if bias == "BULLISH" and not (rsi_min <= m["rsi_15m"] <= rsi_max):
                continue
            if bias == "BEARISH" and not ((100.0 - rsi_max) <= m["rsi_15m"] <= (100.0 - rsi_min)):
                continue

            entry = m["price"]
            sl_dist = max(float(params.get("atr_sl_mult") or 1.5) * m["atr_14"], entry * 0.010)
            t2_mult = max(1.0, float(params.get("atr_t2_mult") or 2.0))
            t1_mult = max(1.0, float(params.get("atr_t1_mult") or round(t2_mult * 0.6, 2)))
            is_bull = (bias == "BULLISH")
            sl = round(entry - sl_dist if is_bull else entry + sl_dist, 2)
            t1 = round(entry + sl_dist * t1_mult if is_bull else entry - sl_dist * t1_mult, 2)
            t2 = round(entry + sl_dist * t2_mult if is_bull else entry - sl_dist * t2_mult, 2)
            shares = 50 if entry < 1000 else 25
            action_text = f"BUY {sym} ({shares} SHARES)" if is_bull else f"SELL (MIS) {sym} ({shares} SHARES)"
            contract_label = f"{sym} EQ"

            if _already_open_trade(contract_label, sym, today_str):
                continue

            signal_data = {
                "contract_label": contract_label,
                "base_symbol": sym,
                "exchange": "NSE",
                "instrument": "EQ",
                "bq_segment": "EQ",
                "instrument_key": key,
                "action_text": action_text,
                "side_action": "BUY" if is_bull else "SELL",
                "direction": bias,
                "lots": shares,
                "lot_size": 1,
                "quantity": shares,
                "option_type": None,
                "strike": None,
                "expiry": None,
                "entry": entry,
                "sl": sl,
                "t1": t1,
                "t2": t2,
                "t3": None,
                "trade_date": today_str,
                "timeframe": "15m",
                "strategy": f"Walk-Forward EQ | ST={m['st_sig']} + UT={m['ut_sig']} + VWAP",
                "confidence": 82,
                "strategy_reason": f"15m ADX {m['adx_15m']} | Vol {m['vol_spike']}x | RSI {m['rsi_15m']}",
            }
            if is_live_market_hours:
                persist_signal_to_supabase(signal_data)
            preview_tag = "" if is_live_market_hours else "\n⚠️ _Market Closed: Preview only (Not logged to Journal)_"

            msg = (
                f"📈 *BHARAT QUANT CASH EQ SIGNAL*\n"
                f"📌 *Setup:* `{action_text}`\n"
                f"• *Entry:* ₹{entry} | *VWAP:* ₹{m['vwap']:.2f}\n"
                f"• *Stop-Loss:* ₹{sl} (Min 1.0% Breathable SL)\n"
                f"• *Target 1:* ₹{t1} | *Target 2:* ₹{t2}\n"
                f"• *ADX:* {m['adx_15m']} | *Vol:* {m['vol_spike']}x | *RSI:* {m['rsi_15m']}\n"
                f"• *Time:* {now_ist.strftime('%I:%M %p IST')}{preview_tag}"
            )
            await bot.send_message(chat_id, msg, parse_mode="Markdown")
            signals_sent += 1
        except Exception as e:
            logging.error(f"Stock scan error {sym}: {e}")

    if manual:
        await bot.send_message(
            chat_id,
            f"✅ *Manual Scan Complete*\n• Indices: NIFTY, BANKNIFTY, SENSEX\n• Validated F&O Stocks: {len(params_map)}\n• New Signals Found: {signals_sent}\n• VIX: {vix} | Synced AI Rules: {rules_count}",
            parse_mode="Markdown",
        )


# --- TELEGRAM COMMANDS ---
def build_login_keyboard():
    login_url = (
        f"https://api.upstox.com/v2/login/authorization/dialog"
        f"?response_type=code&client_id={UPSTOX_API_KEY}&redirect_uri={quote(UPSTOX_REDIRECT_URI, safe='')}"
    )
    return InlineKeyboardMarkup([[InlineKeyboardButton("🔐 1-Tap Login to Upstox", url=login_url)]])


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    update_config({"chat_id": chat_id, "telegram_chat_id": chat_id})
    await update.message.reply_text(
        "🚀 *Bharat Quant 24/7 Cloud Bot Active!*\n\n"
        "1️⃣ `/login` — 🔐 1-Tap Upstox login & refresh daily token\n"
        "2️⃣ `/scan` — 🔍 Run live NIFTY, SENSEX, BANKNIFTY & F&O scan\n"
        "3️⃣ `/positions` — 📊 View active open trades & trailed SL\n"
        "4️⃣ `/pnl` — 🤖 View Telegram Bot realized P&L & win rate\n"
        "5️⃣ `/app_pnl` — 🖥️ View Bharat Quant App P&L & trades\n"
        "6️⃣ `/brain` — 🧠 Check synced AI rules & validated symbols\n"
        "7️⃣ `/pause` / `/resume` — ⏸️▶️ Toggle automated 5m market scanner",
        parse_mode="Markdown",
        reply_markup=build_login_keyboard() if UPSTOX_API_KEY else None,
    )


async def cmd_login(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not UPSTOX_API_KEY:
        await update.message.reply_text("⚠️ `UPSTOX_API_KEY` Render Environment mein set nahi hai.", parse_mode="Markdown")
        return
    await update.message.reply_text(
        "🔐 *1-Tap Upstox Login*\n👇 Neeche button par tap karke Upstox PIN dalein — daily token auto-save ho jayega:",
        parse_mode="Markdown",
        reply_markup=build_login_keyboard(),
    )


async def cmd_token(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Usage: `/token YOUR_ACCESS_TOKEN` ya `/login` use karein.", parse_mode="Markdown")
        return
    save_dual_upstox_token(context.args[0].strip())
    await update.message.reply_text("✅ *Upstox Token Saved (Dual Columns Synced)!*", parse_mode="Markdown")


async def cmd_scan(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("🔍 Scanning *NIFTY*, *SENSEX*, *BANKNIFTY* (5m Scalp / 15m ORB) & F&O Stocks...", parse_mode="Markdown")
    await run_market_scan(context.bot, update.effective_chat.id, manual=True)


def _bq_created_date_ist(row: dict) -> str:
    raw_ts = str(row.get("created_at") or "").strip()
    if not raw_ts:
        return ""
    try:
        iso_s = raw_ts.replace(" ", "T").replace("Z", "+00:00")
        dt = datetime.fromisoformat(iso_s)
        if dt.tzinfo is None:
            return raw_ts[:10]
        return dt.astimezone(IST).strftime("%Y-%m-%d")
    except Exception:
        return raw_ts[:10]


def reconcile_bq_and_eod_trades(now_ist: datetime | None = None, squareoff_eod: bool = False):
    """Syncs bq_trades with already-closed morning_trades, expires stale past OPEN rows, and squares off after 15:30 IST."""
    if not supabase:
        return
    now_ist = now_ist or datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    try:
        mt_all = (supabase.table("morning_trades").select("*").eq("trade_date", today_str).execute().data) or []
        bq_open = (supabase.table("bq_trades").select("*").eq("status", "OPEN").execute().data) or []
    except Exception as e:
        logging.warning(f"reconcile_bq_and_eod_trades fetch warning: {e}")
        return

    # 1. Sync any OPEN bq_trades that already closed in morning_trades, and close stale previous-day OPEN rows
    for bq in bq_open:
        bq_id = bq.get("id")
        bq_date = _bq_created_date_ist(bq)
        bq_sym = str(bq.get("symbol") or "").upper().strip()
        bq_base = bq_sym.split()[0] if bq_sym else ""
        bq_ep = float(bq.get("entry_price") or 0.0)
        if bq_date and bq_date < today_str:
            _safe_update_trade_row(
                "bq_trades",
                bq_id,
                {"status": "EXPIRED_EOD", "pnl": 0.0},
                {"exit_price": bq_ep, "closed_at": f"{bq_date}T15:30:00+05:30"},
            )
            continue
        for mt in mt_all:
            if str(mt.get("status") or "").upper() == "OPEN":
                continue
            mt_base = str(mt.get("symbol") or "").upper().strip()
            mt_ep = float(mt.get("entry_price") or 0.0)
            if mt_base == bq_base and abs(mt_ep - bq_ep) < 0.05:
                _safe_update_trade_row(
                    "bq_trades",
                    bq_id,
                    {"status": str(mt.get("status")).upper(), "pnl": float(mt.get("pnl") or 0.0)},
                    {"exit_price": mt.get("exit_price"), "closed_at": mt.get("closed_at") or now_ist.isoformat()},
                )
                break

    # 2. If past 15:30 IST on a weekday and squareoff_eod=True, settle remaining OPEN today trades at close LTP
    if squareoff_eod and now_ist.weekday() < 5 and (now_ist.hour * 60 + now_ist.minute) >= 930:
        cfg = get_config()
        token = resolve_active_token(cfg)
        open_trades = _collect_open_trades_for_monitor(today_str)
        eod_ts = f"{today_str}T15:30:00+05:30"
        for tr in open_trades:
            entry = float(tr["entry_price"] or 0.0)
            qty = int(tr["quantity"] or 1)
            is_buy = (tr["side"] != "SELL")
            exit_px = entry
            if token and tr.get("instrument_key"):
                q = fetch_live_quote_and_1m_hl(tr["instrument_key"], token)
                if q and float(q.get("ltp") or 0.0) > 0:
                    exit_px = round(float(q["ltp"]), 2)
            pnl = round(((exit_px - entry) if is_buy else (entry - exit_px)) * qty, 2)
            outcome_val = "WIN" if pnl > 0 else ("LOSS" if pnl < 0 else "BREAKEVEN")
            _safe_update_trade_row(
                "morning_trades",
                tr["mt_id"],
                {"status": "EOD_SQUAREOFF", "outcome": outcome_val, "pnl": pnl},
                {"exit_price": exit_px, "closed_at": eod_ts},
            )
            _safe_update_trade_row(
                "bq_trades",
                tr["bq_id"],
                {"status": "EOD_SQUAREOFF", "pnl": pnl},
                {"exit_price": exit_px, "closed_at": eod_ts},
            )


async def cmd_positions(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not supabase:
        await update.message.reply_text("⚠️ Supabase configured nahi hai.")
        return
    now_ist = datetime.now(IST)
    reconcile_bq_and_eod_trades(now_ist=now_ist, squareoff_eod=False)
    today_str = now_ist.strftime("%Y-%m-%d")
    open_trades = _collect_open_trades_for_monitor(today_str)
    if not open_trades:
        await update.message.reply_text("📭 Abhi koi *OPEN* position nahi hai.", parse_mode="Markdown")
        return
    lines = ["📊 *ACTIVE OPEN POSITIONS:*"]
    for t in open_trades:
        entry = t["entry_price"]
        sl_v = t["stop_loss"]
        t1_v = t["target_1"]
        t2_v = t["target_2"]
        trailed = entry > 0 and sl_v > 0 and abs(sl_v - entry) < 0.01
        sl_tag = "🛡️ *Risk-Free (Trailed to Cost)*" if trailed else f"🛑 SL: ₹{sl_v}"
        lines.append(
            f"• `{t['label']}` ({t['side']} | Qty: {t['quantity']})\n"
            f"  Entry: ₹{entry} | {sl_tag} | 🎯 T1: ₹{t1_v} | T2: ₹{t2_v}"
        )
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


def _calc_pnl_stats(rows: list[dict]) -> dict:
    void_statuses = {"TEST_VOID", "DUPLICATE_VOID", "INVALID_GLITCH"}
    valid = [r for r in rows if str(r.get("status") or "").upper() not in void_statuses and str(r.get("outcome") or "").upper() not in void_statuses]
    open_cnt = sum(1 for r in valid if str(r.get("status") or "").upper() in ("OPEN", "PENDING"))
    closed = [r for r in valid if str(r.get("status") or "").upper() not in ("OPEN", "PENDING")]
    wins = 0
    losses = 0
    breakevens = 0
    for r in closed:
        p = float(r.get("pnl") or 0.0)
        st = str(r.get("status") or "").upper()
        if p > 0 or st == "TARGET_3":
            wins += 1
        elif p < 0:
            losses += 1
        else:
            breakevens += 1
    realized = round(sum(float(r.get("pnl") or 0.0) for r in closed), 2)
    win_rate = round((wins / len(closed)) * 100.0, 1) if closed else 0.0
    return {
        "closed_cnt": len(closed),
        "open_cnt": open_cnt,
        "wins": wins,
        "losses": losses,
        "be": breakevens,
        "pnl": realized,
        "win_rate": win_rate,
    }


def _fmt_inr_pnl(val: float) -> str:
    return f"+₹{val:,.2f}" if val >= 0 else f"-₹{abs(val):,.2f}"


def _build_pnl_keyboard(active_view: str = "bot", target_date: str = "", avail_dates: list[str] | None = None):
    views = [
        ("bot", "🤖 Bot P&L"),
        ("app", "🖥️ App P&L"),
        ("all", "💰 Combined"),
    ]
    view_row = [
        InlineKeyboardButton(
            f"• {lbl} •" if key == active_view else lbl,
            callback_data=f"pnl_view:{key}:{target_date}",
        )
        for key, lbl in views
    ]
    rows = [view_row]
    dates = list(avail_dates or ([] if not target_date else [target_date]))
    if target_date and target_date not in dates:
        dates = sorted(set(dates + [target_date]), reverse=True)
    if target_date and dates:
        idx = dates.index(target_date)
        date_row = []
        if idx + 1 < len(dates):
            prev_d = dates[idx + 1]
            date_row.append(InlineKeyboardButton(f"◀️ {prev_d[5:]}", callback_data=f"pnl_view:{active_view}:{prev_d}"))
        date_row.append(InlineKeyboardButton(f"📅 {target_date}", callback_data=f"pnl_view:{active_view}:{target_date}"))
        if idx - 1 >= 0:
            next_d = dates[idx - 1]
            date_row.append(InlineKeyboardButton(f"{next_d[5:]} ▶️", callback_data=f"pnl_view:{active_view}:{next_d}"))
        rows.append(date_row)
    return InlineKeyboardMarkup(rows)


def _get_available_pnl_dates(limit: int = 12) -> list[str]:
    dates_set: set[str] = set()
    try:
        res_mt = supabase.table("morning_trades").select("trade_date").order("id", desc=True).limit(120).execute()
        for r in (res_mt.data or []):
            td = str(r.get("trade_date") or "").strip()[:10]
            if td:
                dates_set.add(td)
    except Exception:
        pass
    try:
        res_bq = supabase.table("bq_trades").select("created_at").order("id", desc=True).limit(120).execute()
        for r in (res_bq.data or []):
            bd = _bq_created_date_ist(r)
            if bd:
                dates_set.add(bd)
    except Exception:
        pass
    return sorted(dates_set, reverse=True)[:limit]


def _resolve_target_pnl_date(args, now_ist: datetime, avail_dates: list[str]) -> tuple[str, bool]:
    today_str = now_ist.strftime("%Y-%m-%d")
    raw_args = args if isinstance(args, (list, tuple)) else []
    if raw_args:
        arg0 = str(raw_args[0]).strip().lower()
        if arg0 in ("yesterday", "kal"):
            return (now_ist - timedelta(days=1)).strftime("%Y-%m-%d"), False
        if arg0 in ("today", "aaj"):
            return today_str, False
        m_iso = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", arg0)
        if m_iso:
            return arg0, False
        m_dmy = re.match(r"^(\d{2})[-/](\d{2})[-/](\d{4})$", arg0)
        if m_dmy:
            return f"{m_dmy.group(3)}-{m_dmy.group(2)}-{m_dmy.group(1)}", False

    if today_str in avail_dates:
        return today_str, False
    if avail_dates:
        return avail_dates[0], True
    return today_str, False


def _fetch_split_pnl_data(today_str: str) -> dict:
    mt_rows = []
    bq_rows_today = []
    try:
        res_mt = supabase.table("morning_trades").select("*").eq("trade_date", today_str).execute()
        mt_rows = res_mt.data or []
        res_bq = supabase.table("bq_trades").select("*").order("id", desc=True).limit(100).execute()
        bq_rows_today = [r for r in (res_bq.data or []) if _bq_created_date_ist(r) == today_str]
    except Exception as e:
        logging.warning(f"cmd_pnl fetch warning: {e}")

    bq_keys = {
        (str(r.get("symbol") or "").upper().split()[0], round(float(r.get("entry_price") or 0.0), 2))
        for r in bq_rows_today
        if r.get("symbol")
    }
    bot_mt_rows = []
    app_mt_rows = []
    for r in mt_rows:
        key = (str(r.get("symbol") or "").upper().strip(), round(float(r.get("entry_price") or 0.0), 2))
        if key in bq_keys:
            bot_mt_rows.append(r)
        else:
            app_mt_rows.append(r)

    bot_rows = bot_mt_rows if bot_mt_rows else bq_rows_today
    return {
        "bot_rows": bot_rows,
        "app_rows": app_mt_rows,
        "all_rows": mt_rows if mt_rows else bq_rows_today,
    }


def _render_pnl_view(view: str, target_date: str, split: dict, is_latest_fallback: bool = False) -> str:
    void_statuses = {"TEST_VOID", "DUPLICATE_VOID", "INVALID_GLITCH"}
    bot_rows = split["bot_rows"]
    app_rows = split["app_rows"]
    all_rows = split["all_rows"]
    date_tag = f"{target_date} • Latest Session" if is_latest_fallback else target_date

    def _trade_lines(rows: list[dict]) -> list[str]:
        out = []
        for r in rows:
            st = str(r.get("status") or "OPEN").upper()
            if st in void_statuses:
                continue
            label = str(r.get("action") or r.get("symbol") or "TRADE").strip()
            p = float(r.get("pnl") or 0.0)
            icon = "🟢" if p > 0 else ("🔴" if p < 0 else ("⏳" if st in ("OPEN", "PENDING") else "⚖️"))
            pnl_part = "OPEN" if st in ("OPEN", "PENDING") else f"{_fmt_inr_pnl(p)} (`{st}`)"
            out.append(f"  {icon} `{label}`: {pnl_part}")
        return out

    if view == "app":
        st = _calc_pnl_stats(app_rows)
        all_st = _calc_pnl_stats(all_rows)
        lines = [
            f"🖥️ *BHARAT QUANT APP P&L ({date_tag})*",
            f"• {'🟢📈' if st['pnl'] >= 0 else '🔴📉'} *App Net P&L:* *{_fmt_inr_pnl(st['pnl'])}*",
            f"• 🎯 *Win Rate:* *{st['win_rate']}%* ({st['wins']}W / {st['losses']}L / {st['be']} BE)",
            f"• ✅ *Closed:* `{st['closed_cnt']}` | 📊 *Open:* `{st['open_cnt']}`",
        ]
        t_lines = _trade_lines(app_rows)
        if t_lines:
            lines.append("\n*App Trades:*")
            lines.extend(t_lines[:15])
        else:
            lines.append(f"\n📭 `{target_date}` ko Bharat Quant App se koi trade log nahi hua.")
        lines.append(f"\n💰 *Combined (Bot + App):* *{_fmt_inr_pnl(all_st['pnl'])}*")
        return "\n".join(lines)

    if view == "all":
        bot_st = _calc_pnl_stats(bot_rows)
        app_st = _calc_pnl_stats(app_rows)
        all_st = _calc_pnl_stats(all_rows)
        return "\n".join([
            f"💰 *COMBINED PORTFOLIO P&L ({date_tag})*",
            f"• {'🟢📈' if all_st['pnl'] >= 0 else '🔴📉'} *Total Net P&L:* *{_fmt_inr_pnl(all_st['pnl'])}*",
            f"• 🎯 *Overall Win Rate:* *{all_st['win_rate']}%* ({all_st['wins']}W / {all_st['losses']}L / {all_st['be']} BE)",
            f"• ✅ *Closed:* `{all_st['closed_cnt']}` | 📊 *Open:* `{all_st['open_cnt']}`",
            "",
            f"• 🤖 *Telegram Bot:* *{_fmt_inr_pnl(bot_st['pnl'])}* ({bot_st['wins']}W/{bot_st['losses']}L/{bot_st['be']}BE)",
            f"• 🖥️ *Bharat Quant App:* *{_fmt_inr_pnl(app_st['pnl'])}* ({app_st['wins']}W/{app_st['losses']}L/{app_st['be']}BE)",
        ])

    # Default: "bot" — strictly Telegram Bot's own trades
    st = _calc_pnl_stats(bot_rows)
    lines = [
        f"🤖 *TELEGRAM BOT P&L ({date_tag})*",
        f"• {'🟢📈' if st['pnl'] >= 0 else '🔴📉'} *Bot Net P&L:* *{_fmt_inr_pnl(st['pnl'])}*",
        f"• 🎯 *Win Rate:* *{st['win_rate']}%* ({st['wins']}W / {st['losses']}L / {st['be']} BE)",
        f"• ✅ *Closed:* `{st['closed_cnt']}` | 📊 *Open:* `{st['open_cnt']}`",
    ]
    t_lines = _trade_lines(bot_rows)
    if t_lines:
        lines.append("\n*Bot Trades:*")
        lines.extend(t_lines[:15])
    else:
        lines.append(f"\n📭 `{target_date}` ko Telegram Bot ne koi trade generate nahi kiya.")
    return "\n".join(lines)


async def cmd_pnl(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not supabase:
        await update.message.reply_text("⚠️ Supabase configured nahi hai.")
        return
    now_ist = datetime.now(IST)
    reconcile_bq_and_eod_trades(now_ist=now_ist, squareoff_eod=False)
    avail_dates = _get_available_pnl_dates()
    target_date, is_latest = _resolve_target_pnl_date(getattr(context, "args", None), now_ist, avail_dates)
    split = _fetch_split_pnl_data(target_date)
    await update.message.reply_text(
        _render_pnl_view("bot", target_date, split, is_latest_fallback=is_latest),
        parse_mode="Markdown",
        reply_markup=_build_pnl_keyboard("bot", target_date, avail_dates),
    )


async def cmd_app_pnl(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not supabase:
        await update.message.reply_text("⚠️ Supabase configured nahi hai.")
        return
    now_ist = datetime.now(IST)
    reconcile_bq_and_eod_trades(now_ist=now_ist, squareoff_eod=False)
    avail_dates = _get_available_pnl_dates()
    target_date, is_latest = _resolve_target_pnl_date(getattr(context, "args", None), now_ist, avail_dates)
    split = _fetch_split_pnl_data(target_date)
    await update.message.reply_text(
        _render_pnl_view("app", target_date, split, is_latest_fallback=is_latest),
        parse_mode="Markdown",
        reply_markup=_build_pnl_keyboard("app", target_date, avail_dates),
    )


async def cb_pnl_switch(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query:
        return
    await query.answer()
    if not supabase:
        await query.edit_message_text("⚠️ Supabase configured nahi hai.")
        return
    parts = str(query.data or "pnl_view:bot").split(":")
    view = parts[1] if len(parts) > 1 else "bot"
    if view not in ("bot", "app", "all"):
        view = "bot"
    now_ist = datetime.now(IST)
    avail_dates = _get_available_pnl_dates()
    req_date = parts[2].strip() if len(parts) > 2 and parts[2].strip() else ""
    if req_date:
        target_date = req_date
        is_latest = False
    else:
        target_date, is_latest = _resolve_target_pnl_date(None, now_ist, avail_dates)
    split = _fetch_split_pnl_data(target_date)
    await query.edit_message_text(
        _render_pnl_view(view, target_date, split, is_latest_fallback=is_latest),
        parse_mode="Markdown",
        reply_markup=_build_pnl_keyboard(view, target_date, avail_dates),
    )


async def cmd_brain(update: Update, context: ContextTypes.DEFAULT_TYPE):
    params_map = get_optimized_params_map()
    rules_count = get_active_rules_count()
    await update.message.reply_text(
        f"🧠 *Bharat Quant Cloud Brain Status*\n"
        f"• ✅ Walk-Forward Symbols Synced: `{len(params_map)}`\n"
        f"• 🤖 Active Learned AI Rules: `{rules_count}/20`\n"
        f"• ⚡ Index Modes: `NIFTY (Tue) + SENSEX (Thu) + BANKNIFTY` (`5m INDEX_SCALP` + `15m TREND`)",
        parse_mode="Markdown",
    )


async def cmd_pause(update: Update, context: ContextTypes.DEFAULT_TYPE):
    update_config({"is_paused": True, "updated_at": datetime.now(IST).isoformat()})
    await update.message.reply_text("⏸️ *Auto Scanner Paused.* Use `/resume` to restart.", parse_mode="Markdown")


async def cmd_resume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    update_config({"is_paused": False, "updated_at": datetime.now(IST).isoformat()})
    await update.message.reply_text("▶️ *Auto Scanner Resumed!*", parse_mode="Markdown")


# --- BACKGROUND SCHEDULER ---
async def scheduler_loop(app: Application):
    last_reminder_date = None
    last_eod_date = None
    last_scan_minute = -1
    last_monitor_ts = 0.0
    while True:
        try:
            now = datetime.now(IST)
            cfg = get_config()
            chat_id = cfg.get("chat_id") or cfg.get("telegram_chat_id")
            mins = now.hour * 60 + now.minute

            # 9:00 AM IST 1-Tap Login Reminder
            if chat_id and now.weekday() < 5 and now.hour == 9 and now.minute == 0 and last_reminder_date != now.date():
                last_reminder_date = now.date()
                await app.bot.send_message(
                    chat_id,
                    "☀️ *Good Morning! Market 9:15 AM par khulega.*\n1-Tap Login karke aaj ka Upstox session activate karein:",
                    parse_mode="Markdown",
                    reply_markup=build_login_keyboard() if UPSTOX_API_KEY else None,
                )

            # Live Position Milestone Monitor every 60s during market hours (09:15 - 15:30 IST)
            if chat_id and now.weekday() < 5 and (555 <= mins <= 930):
                mono_now = time.monotonic()
                if (mono_now - last_monitor_ts) >= 60.0:
                    last_monitor_ts = mono_now
                    await monitor_open_trades_and_notify(app.bot, chat_id, now_ist=now)

            # 3:31 PM IST Daily EOD Square-Off + bq_trades Reconciliation
            if now.weekday() < 5 and mins >= 931 and last_eod_date != now.date():
                last_eod_date = now.date()
                reconcile_bq_and_eod_trades(now_ist=now, squareoff_eod=True)

            # Every 5 minutes between 9:20 AM and 3:10 PM IST (when not paused)
            if chat_id and not cfg.get("is_paused") and now.weekday() < 5:
                if 560 <= mins <= 910 and now.minute % 5 == 0 and now.minute != last_scan_minute:
                    last_scan_minute = now.minute
                    await run_market_scan(app.bot, chat_id, manual=False)
        except Exception as e:
            logging.error(f"Scheduler error: {e}")
        await asyncio.sleep(20)


async def post_init(app: Application):
    try:
        await app.bot.set_my_commands(BOT_COMMANDS)
    except Exception as e:
        logging.warning(f"set_my_commands warning: {e}")
    asyncio.create_task(scheduler_loop(app))


def main():
    Thread(target=start_http_server, daemon=True).start()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    app = Application.builder().token(BOT_TOKEN).post_init(post_init).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("login", cmd_login))
    app.add_handler(CommandHandler("token", cmd_token))
    app.add_handler(CommandHandler("scan", cmd_scan))
    app.add_handler(CommandHandler("positions", cmd_positions))
    app.add_handler(CommandHandler("pnl", cmd_pnl))
    app.add_handler(CommandHandler("app_pnl", cmd_app_pnl))
    app.add_handler(CallbackQueryHandler(cb_pnl_switch, pattern=r"^pnl_view:"))
    app.add_handler(CommandHandler("brain", cmd_brain))
    app.add_handler(CommandHandler("pause", cmd_pause))
    app.add_handler(CommandHandler("resume", cmd_resume))
    logging.info("Bharat Quant 24/7 Cloud Bot (SENSEX+NIFTY 5m Scalp + Brain Sync) is running...")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
