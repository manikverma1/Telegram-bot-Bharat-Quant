import os
import time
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
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, ContextTypes

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
IST = ZoneInfo("Asia/Kolkata")

# --- ENVIRONMENT VARIABLES ---
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip()
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip()
UPSTOX_API_KEY = os.environ.get("UPSTOX_API_KEY", "").strip()
UPSTOX_API_SECRET = os.environ.get("UPSTOX_API_SECRET", "").strip()
UPSTOX_REDIRECT_URI = os.environ.get(
    "UPSTOX_REDIRECT_URI", "https://telegram-bot-bharat-quant.onrender.com/callback"
).strip()
PORT = int(os.environ.get("PORT", 10000))

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# --- INDICES & TOP F&O WATCHLIST ---
INDICES = {
    "NIFTY": {"key": "NSE_INDEX|Nifty 50", "step": 50, "lot": 75},
    "BANKNIFTY": {"key": "NSE_INDEX|Nifty Bank", "step": 100, "lot": 30},
    "SENSEX": {"key": "BSE_INDEX|SENSEX", "step": 100, "lot": 20},
}

FO_STOCKS = {
    "RELIANCE": "NSE_EQ|INE002A01018",
    "HDFCBANK": "NSE_EQ|INE040A01034",
    "ICICIBANK": "NSE_EQ|INE090A01021",
    "INFY": "NSE_EQ|INE009A01021",
    "TCS": "NSE_EQ|INE467B01029",
    "SBIN": "NSE_EQ|INE062A01020",
    "TATAMOTORS": "NSE_EQ|INE155A01022",
    "AXISBANK": "NSE_EQ|INE238A01034",
    "BHARTIARTL": "NSE_EQ|INE397D01024",
    "BAJFINANCE": "NSE_EQ|INE296A01024",
}

# --- SUPABASE HELPERS ---
def get_config():
    res = supabase.table("bq_config").select("*").eq("id", 1).execute()
    return res.data[0] if res.data else {}

def update_config(fields: dict):
    supabase.table("bq_config").update(fields).eq("id", 1).execute()

def get_symbol_params(symbol: str) -> dict:
    res = supabase.table("optimized_params").select("*").eq("symbol", symbol).execute()
    if res.data:
        return res.data[0]
    return {
        "supertrend_period": 10,
        "supertrend_mult": 3.0,
        "rsi_min": 55,
        "rsi_max": 72,
        "atr_sl_mult": 1.5,
        "atr_t1_mult": 2.0,
        "atr_t2_mult": 3.5,
        "pcr_bull_min": 1.15,
        "pcr_bear_max": 0.85,
    }

def get_active_rules_count() -> int:
    res = supabase.table("ai_rules").select("id").eq("is_active", True).execute()
    return len(res.data) if res.data else 0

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
                    update_config({"upstox_token": access_token, "updated_at": datetime.now(IST).isoformat()})
                    cfg = get_config()
                    chat_id = cfg.get("chat_id")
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

# --- UPSTOX DATA & OPTION CHAIN ENGINE ---
def upstox_headers(token: str):
    return {"Accept": "application/json", "Authorization": f"Bearer {token}"}

def fetch_intraday_candles(instrument_key: str, token: str) -> pd.DataFrame:
    encoded = quote(instrument_key, safe="")
    url = f"https://api.upstox.com/v2/historical-candle/intraday/{encoded}/5minute"
    r = requests.get(url, headers=upstox_headers(token), timeout=10)
    candles = r.json().get("data", {}).get("candles", [])
    if not candles:
        return pd.DataFrame()
    df = pd.DataFrame(candles, columns=["ts", "open", "high", "low", "close", "volume", "oi"])
    df = df.iloc[::-1].reset_index(drop=True)
    return df

def compute_indicators(df: pd.DataFrame, params: dict) -> pd.DataFrame:
    period = int(params.get("supertrend_period", 10))
    mult = float(params.get("supertrend_mult", 3.0))

    high, low, close = df["high"], df["low"], df["close"]
    tr = pd.concat([high - low, (high - close.shift()).abs(), (low - close.shift()).abs()], axis=1).max(axis=1)
    df["atr"] = tr.rolling(period).mean()

    hl2 = (high + low) / 2
    upper = hl2 + mult * df["atr"]
    lower = hl2 - mult * df["atr"]
    st_dir = [1] * len(df)
    for i in range(1, len(df)):
        if close.iloc[i] > upper.iloc[i - 1]:
            st_dir[i] = 1
        elif close.iloc[i] < lower.iloc[i - 1]:
            st_dir[i] = -1
        else:
            st_dir[i] = st_dir[i - 1]
    df["st_dir"] = st_dir

    delta = close.diff()
    gain = delta.clip(lower=0).rolling(14).mean()
    loss = (-delta.clip(upper=0)).rolling(14).mean()
    rs = gain / loss.replace(0, np.nan)
    df["rsi"] = 100 - (100 / (1 + rs))
    return df

def get_nearest_expiry_and_option(index_key: str, spot_price: float, step: int, side: str, token: str):
    """Fetch nearest expiry & ATM Option Chain data (Strike, Premium, PCR)."""
    encoded = quote(index_key, safe="")
    c_url = f"https://api.upstox.com/v2/option/contract?instrument_key={encoded}"
    c_res = requests.get(c_url, headers=upstox_headers(token), timeout=10).json()
    contracts = c_res.get("data", [])
    if not contracts:
        return None

    expiries = sorted({c["expiry"] for c in contracts if c.get("expiry")})
    if not expiries:
        return None
    nearest_expiry = expiries[0]

    oc_url = f"https://api.upstox.com/v2/option/chain?instrument_key={encoded}&expiry_date={nearest_expiry}"
    oc_res = requests.get(oc_url, headers=upstox_headers(token), timeout=10).json()
    chain = oc_res.get("data", [])
    if not chain:
        return None

    total_pe_oi = sum(row.get("put_options", {}).get("market_data", {}).get("oi", 0) for row in chain)
    total_ce_oi = sum(row.get("call_options", {}).get("market_data", {}).get("oi", 0) for row in chain)
    pcr = round(total_pe_oi / max(total_ce_oi, 1), 2)

    atm_strike = round(spot_price / step) * step
    best_row = min(chain, key=lambda r: abs(r.get("strike_price", 0) - atm_strike))
    opt_block = best_row.get("call_options" if side == "CE" else "put_options", {})
    premium = opt_block.get("market_data", {}).get("ltp", 0)
    opt_key = opt_block.get("instrument_key", "")

    return {
        "expiry": nearest_expiry,
        "strike": best_row.get("strike_price", atm_strike),
        "side": side,
        "premium": premium,
        "opt_key": opt_key,
        "pcr": pcr,
    }

# --- SCANNER LOGIC ---
async def run_market_scan(bot, chat_id: int, manual: bool = False):
    cfg = get_config()
    token = cfg.get("upstox_token", "")
    if not token:
        if manual:
            await bot.send_message(chat_id, "⚠️ Upstox token missing. Use /login for 1-Tap Login.")
        return

    signals_sent = 0
    rules_count = get_active_rules_count()

    # 1. Scan Nifty, BankNifty & Sensex Options (CE/PE) with PCR Filter
    for name, meta in INDICES.items():
        try:
            df = fetch_intraday_candles(meta["key"], token)
            if len(df) < 20:
                continue
            params = get_symbol_params(name)
            df = compute_indicators(df, params)
            last = df.iloc[-2]  # Closed 5-min candle
            prev_high = df["high"].iloc[-17:-2].max()
            prev_low = df["low"].iloc[-17:-2].min()

            side = None
            if last["close"] > prev_high and last["st_dir"] == 1 and params["rsi_min"] <= last["rsi"] <= params["rsi_max"]:
                side = "CE"
            elif last["close"] < prev_low and last["st_dir"] == -1 and (100 - params["rsi_max"]) <= last["rsi"] <= (100 - params["rsi_min"]):
                side = "PE"

            if not side:
                continue

            opt = get_nearest_expiry_and_option(meta["key"], last["close"], meta["step"], side, token)
            if not opt or opt["premium"] <= 0:
                continue

            # PCR Confirmation Filter
            if side == "CE" and opt["pcr"] < float(params["pcr_bull_min"]):
                continue
            if side == "PE" and opt["pcr"] > float(params["pcr_bear_max"]):
                continue

            entry = round(opt["premium"], 2)
            sl = round(entry * 0.80, 2)
            t1 = round(entry * 1.25, 2)
            t2 = round(entry * 1.50, 2)
            contract_label = f"{name} {opt['expiry']} {int(opt['strike'])} {side}"

            # Avoid duplicate open trade
            existing = supabase.table("bq_trades").select("id").eq("symbol", contract_label).eq("status", "OPEN").execute()
            if existing.data:
                continue

            supabase.table("bq_trades").insert({
                "symbol": contract_label,
                "segment": "OPTIDX",
                "option_type": side,
                "strike_price": opt["strike"],
                "expiry_date": opt["expiry"],
                "instrument_key": opt["opt_key"],
                "entry_price": entry,
                "sl_price": sl,
                "t1_price": t1,
                "t2_price": t2,
                "status": "OPEN",
            }).execute()

            msg = (
                f"🔥 *BHARAT QUANT OPTION SIGNAL*\n"
                f"📌 *Contract:* `{contract_label}` ({'CALL' if side == 'CE' else 'PUT'})\n"
                f"• *Expiry:* {opt['expiry']} | *Strike:* {int(opt['strike'])}\n"
                f"• *Spot Price:* ₹{last['close']:.2f} | *Lot Size:* {meta['lot']}\n"
                f"• *Buy Premium:* ₹{entry}\n"
                f"• *Stop-Loss:* ₹{sl} (-20%)\n"
                f"• *Target 1:* ₹{t1} | *Target 2:* ₹{t2}\n"
                f"• *Option Chain PCR:* {opt['pcr']} | *AI Rules Active:* {rules_count}\n"
                f"• *Time:* {datetime.now(IST).strftime('%I:%M %p IST')}"
            )
            await bot.send_message(chat_id, msg, parse_mode="Markdown")
            signals_sent += 1
        except Exception as e:
            logging.error(f"Index scan error {name}: {e}")

    # 2. Scan Top F&O Stocks (Futures / Equity Breakout)
    for sym, key in FO_STOCKS.items():
        try:
            df = fetch_intraday_candles(key, token)
            if len(df) < 20:
                continue
            params = get_symbol_params(sym)
            df = compute_indicators(df, params)
            last = df.iloc[-2]
            prev_high = df["high"].iloc[-17:-2].max()
            avg_vol = df["volume"].iloc[-17:-2].mean()

            if last["close"] > prev_high and last["st_dir"] == 1 and params["rsi_min"] <= last["rsi"] <= params["rsi_max"] and last["volume"] > 1.5 * avg_vol:
                entry = round(last["close"], 2)
                atr = last["atr"]
                sl = round(entry - float(params["atr_sl_mult"]) * atr, 2)
                t1 = round(entry + float(params["atr_t1_mult"]) * atr, 2)
                t2 = round(entry + float(params["atr_t2_mult"]) * atr, 2)

                existing = supabase.table("bq_trades").select("id").eq("symbol", f"{sym} FUT/EQ").eq("status", "OPEN").execute()
                if existing.data:
                    continue

                supabase.table("bq_trades").insert({
                    "symbol": f"{sym} FUT/EQ",
                    "segment": "FUTSTK",
                    "instrument_key": key,
                    "entry_price": entry,
                    "sl_price": sl,
                    "t1_price": t1,
                    "t2_price": t2,
                    "status": "OPEN",
                }).execute()

                msg = (
                    f"📈 *BHARAT QUANT F&O BREAKOUT*\n"
                    f"📌 *Stock / Futures:* `{sym}` (Current Month Future / Cash)\n"
                    f"• *Entry:* ₹{entry}\n"
                    f"• *Stop-Loss:* ₹{sl}\n"
                    f"• *Target 1:* ₹{t1} | *Target 2:* ₹{t2}\n"
                    f"• *RSI:* {last['rsi']:.1f} | *Brain Params:* Walk-Forward Synced\n"
                    f"• *Time:* {datetime.now(IST).strftime('%I:%M %p IST')}"
                )
                await bot.send_message(chat_id, msg, parse_mode="Markdown")
                signals_sent += 1
        except Exception as e:
            logging.error(f"Stock scan error {sym}: {e}")

    if manual:
        await bot.send_message(
            chat_id,
            f"✅ *Manual Scan Complete*\n• Indices Scanned: NIFTY, BANKNIFTY, SENSEX\n• F&O Stocks Scanned: {len(FO_STOCKS)}\n• New Signals Found: {signals_sent}\n• Synced AI Rules: {rules_count}",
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
    update_config({"chat_id": chat_id})
    await update.message.reply_text(
        "🚀 *Bharat Quant 24/7 Cloud Bot Active!*\n\n"
        "• `/login` — 1-Tap Phone Login (No Copy-Paste)\n"
        "• `/scan` — Live Nifty, BankNifty, Sensex Options & F&O Scan\n"
        "• `/positions` — Active Option & F&O Trades\n"
        "• `/brain` — Check Synced Walk-Forward Params & AI Rules",
        parse_mode="Markdown",
        reply_markup=build_login_keyboard() if UPSTOX_API_KEY else None,
    )

async def cmd_login(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not UPSTOX_API_KEY:
        await update.message.reply_text("⚠️ `UPSTOX_API_KEY` Render Environment mein set nahi hai.", parse_mode="Markdown")
        return
    await update.message.reply_text(
        "👇 *Neeche button par tap karke Upstox PIN dalein — token auto-save ho jayega:*",
        parse_mode="Markdown",
        reply_markup=build_login_keyboard(),
    )

async def cmd_token(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Usage: `/token YOUR_ACCESS_TOKEN` ya `/login` use karein.", parse_mode="Markdown")
        return
    update_config({"upstox_token": context.args[0].strip(), "updated_at": datetime.now(IST).isoformat()})
    await update.message.reply_text("✅ *Upstox Token Saved!*", parse_mode="Markdown")

async def cmd_scan(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("🔍 Scanning NIFTY, BANKNIFTY, SENSEX Option Chains & F&O Stocks...")
    await run_market_scan(context.bot, update.effective_chat.id, manual=True)

async def cmd_positions(update: Update, context: ContextTypes.DEFAULT_TYPE):
    res = supabase.table("bq_trades").select("*").eq("status", "OPEN").execute()
    if not res.data:
        await update.message.reply_text("📭 Abhi koi OPEN position nahi hai.")
        return
    lines = ["📊 *OPEN POSITIONS:*"]
    for t in res.data:
        lines.append(f"• `{t['symbol']}` | Entry: ₹{t['entry_price']} | SL: ₹{t['sl_price']} | T1: ₹{t['t1_price']}")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

async def cmd_brain(update: Update, context: ContextTypes.DEFAULT_TYPE):
    params_res = supabase.table("optimized_params").select("symbol").execute()
    rules_count = get_active_rules_count()
    await update.message.reply_text(
        f"🧠 *Bharat Quant Cloud Brain Status*\n"
        f"• Walk-Forward Symbols Synced: `{len(params_res.data)}`\n"
        f"• Active Learned AI Rules: `{rules_count}/20`",
        parse_mode="Markdown",
    )

# --- BACKGROUND SCHEDULER ---
async def scheduler_loop(app: Application):
    last_reminder_date = None
    last_scan_minute = -1
    while True:
        try:
            now = datetime.now(IST)
            cfg = get_config()
            chat_id = cfg.get("chat_id")

            # 9:00 AM IST 1-Tap Login Reminder
            if chat_id and now.weekday() < 5 and now.hour == 9 and now.minute == 0 and last_reminder_date != now.date():
                last_reminder_date = now.date()
                await app.bot.send_message(
                    chat_id,
                    "☀️ *Good Morning! Market 9:15 AM par khulega.*\n1-Tap Login karke aaj ka Upstox session activate karein:",
                    parse_mode="Markdown",
                    reply_markup=build_login_keyboard() if UPSTOX_API_KEY else None,
                )

            # Every 5 minutes between 9:20 AM and 3:10 PM IST
            if chat_id and now.weekday() < 5:
                mins = now.hour * 60 + now.minute
                if 560 <= mins <= 910 and now.minute % 5 == 0 and now.minute != last_scan_minute:
                    last_scan_minute = now.minute
                    await run_market_scan(app.bot, chat_id, manual=False)
        except Exception as e:
            logging.error(f"Scheduler error: {e}")
        await asyncio.sleep(20)

async def post_init(app: Application):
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
    app.add_handler(CommandHandler("brain", cmd_brain))
    logging.info("Bharat Quant 24/7 Cloud Bot (Options + 1-Tap Login + Brain Sync) is running...")
    app.run_polling(drop_pending_updates=True)

if __name__ == "__main__":
    main()
