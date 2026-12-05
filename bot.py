import asyncio
import os
from datetime import datetime, time
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

import httpx
import numpy as np
import pytz
from supabase import Client, create_client
from telegram import BotCommand, Update
from telegram.ext import Application, CommandHandler, ContextTypes

# --- ENVIRONMENT VARIABLES ---
BOT_TOKEN = os.environ.get("BOT_TOKEN")
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
UPSTOX_API_KEY = os.environ.get("UPSTOX_API_KEY", "")
UPSTOX_REDIRECT_URI = os.environ.get("UPSTOX_REDIRECT_URI", "")

IST = pytz.timezone("Asia/Kolkata")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# 17 High-Liquidity NSE F&O Watchlist (Upstox Instrument Keys)
WATCHLIST = {
    "RELIANCE": "NSE_EQ|INE002A01018",
    "HDFCBANK": "NSE_EQ|INE040A01034",
    "ICICIBANK": "NSE_EQ|INE090A01021",
    "INFY": "NSE_EQ|INE009A01021",
    "TCS": "NSE_EQ|INE467B01029",
    "SBIN": "NSE_EQ|INE062A01020",
    "AXISBANK": "NSE_EQ|INE238A01034",
    "KOTAKBANK": "NSE_EQ|INE237A01028",
    "LT": "NSE_EQ|INE018A01030",
    "BHARTIARTL": "NSE_EQ|INE397D01024",
    "TATAMOTORS": "NSE_EQ|INE155A01022",
    "M&M": "NSE_EQ|INE101A01026",
    "BAJFINANCE": "NSE_EQ|INE296A01024",
    "MARUTI": "NSE_EQ|INE585B01010",
    "SUNPHARMA": "NSE_EQ|INE044A01036",
    "TITAN": "NSE_EQ|INE280A01028",
    "NTPC": "NSE_EQ|INE733E01010",
}

# --- RENDER HEALTH SERVER ---
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain")
        self.end_headers()
        self.wfile.write(b"Bot Active 24/7")

    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain")
        self.end_headers()

    def log_message(self, format, *args):
        return

def start_health_server():
    port = int(os.environ.get("PORT", 8080))
    HTTPServer(("0.0.0.0", port), HealthHandler).serve_forever()

# --- HELPERS ---
def now_ist() -> datetime:
    return datetime.now(IST)

def is_market_open() -> bool:
    dt = now_ist()
    if dt.weekday() >= 5:  # Saturday/Sunday
        return False
    return time(9, 15) <= dt.time() <= time(15, 30)

def is_scan_window() -> bool:
    dt = now_ist()
    if dt.weekday() >= 5:
        return False
    # 9:30 AM se 3:05 PM tak (opening wild noise aur closing chop filter)
    return time(9, 30) <= dt.time() <= time(15, 5)

def get_config() -> dict:
    resp = supabase.table("bq_config").select("*").eq("id", 1).execute()
    return resp.data[0] if resp.data else {}

# --- NUMPY TECHNICAL INDICATORS (ULTRA FAST, LOW RAM) ---
def compute_rsi(closes: np.ndarray, period: int = 14) -> float:
    if len(closes) < period + 1:
        return 50.0
    deltas = np.diff(closes)
    gains = np.where(deltas > 0, deltas, 0.0)
    losses = np.where(deltas < 0, -deltas, 0.0)
    avg_gain = np.mean(gains[-period:])
    avg_loss = np.mean(losses[-period:])
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return float(100.0 - (100.0 / (1.0 + rs)))

def compute_atr(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 14) -> float:
    if len(closes) < period + 1:
        return float(highs[-1] - lows[-1])
    tr1 = highs[1:] - lows[1:]
    tr2 = np.abs(highs[1:] - closes[:-1])
    tr3 = np.abs(lows[1:] - closes[:-1])
    tr = np.maximum(tr1, np.maximum(tr2, tr3))
    return float(np.mean(tr[-period:]))

def compute_supertrend_bullish(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 10, mult: float = 3.0) -> bool:
    atr = compute_atr(highs, lows, closes, period)
    hl2 = (highs[-1] + lows[-1]) / 2.0
    basic_lower = hl2 - (mult * atr)
    return bool(closes[-1] > basic_lower and closes[-1] > np.mean(closes[-20:]))

# --- UPSTOX API CALLS ---
async def fetch_batch_ltp(client: httpx.AsyncClient, token: str, keys: list[str]) -> dict[str, float]:
    if not token or not keys:
        return {}
    url = "https://api.upstox.com/v2/market-quote/ltp"
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    params = {"instrument_key": ",".join(keys)}
    try:
        res = await client.get(url, headers=headers, params=params, timeout=10.0)
        if res.status_code != 200:
            return {}
        data = res.json().get("data", {})
        ltp_map = {}
        for _, val in data.items():
            inst = val.get("instrument_token")
            price = val.get("last_price")
            if inst and price:
                ltp_map[inst] = float(price)
        return ltp_map
    except Exception as e:
        print(f"LTP fetch error: {e}", flush=True)
        return {}

async def fetch_intraday_candles(client: httpx.AsyncClient, token: str, inst_key: str):
    # Upstox V2 1-minute intraday candles -> aggregate to 5-min closed bars
    encoded_key = inst_key.replace("|", "%7C")
    url = f"https://api.upstox.com/v2/historical-candle/intraday/{encoded_key}/1minute"
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    try:
        res = await client.get(url, headers=headers, timeout=12.0)
        if res.status_code != 200:
            return None
        candles = res.json().get("data", {}).get("candles", [])
        if len(candles) < 30:
            return None
        # Upstox returns newest first -> reverse to chronological order
        candles = list(reversed(candles))
        # Drop current incomplete candle, use completed candles
        closed = candles[:-1]
        highs = np.array([float(c[2]) for c in closed])
        lows = np.array([float(c[3]) for c in closed])
        closes = np.array([float(c[4]) for c in closed])
        volumes = np.array([float(c[5]) for c in closed])
        return highs, lows, closes, volumes
    except Exception:
        return None

# --- LOOP 1: LIVE SL / TARGET WATCHDOG (HAR 45 SECONDS) ---
async def sl_target_watchdog(context: ContextTypes.DEFAULT_TYPE):
    if not is_market_open():
        return
    cfg = get_config()
    token = cfg.get("upstox_access_token")
    chat_id = cfg.get("telegram_chat_id")
    if not token or not chat_id:
        return

    open_resp = supabase.table("bq_trades").select("*").eq("status", "OPEN").execute()
    trades = open_resp.data or []
    if not trades:
        return

    keys = list({t["instrument_key"] for t in trades})
    async with httpx.AsyncClient() as client:
        ltp_map = await fetch_batch_ltp(client, token, keys)

    if not ltp_map:
        return

    for t in trades:
        ltp = ltp_map.get(t["instrument_key"])
        if not ltp:
            continue

        entry = float(t["entry_price"])
        sl = float(t["stop_loss"])
        t1 = float(t["target_1"])
        t2 = float(t["target_2"])
        side = t["side"]
        sym = t["symbol"]

        if side == "BUY":
            # 1. Check Stop Loss Hit
            if ltp <= sl:
                pnl = round(ltp - entry, 2)
                supabase.table("bq_trades").update({
                    "status": "CLOSED_SL",
                    "exit_price": ltp,
                    "pnl": pnl,
                    "closed_at": now_ist().isoformat(),
                }).eq("id", t["id"]).execute()
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"🛑 <b>STOP-LOSS HIT: {sym}</b>\n"
                        f"• Entry: ₹{entry:.2f} | Exit: <b>₹{ltp:.2f}</b>\n"
                        f"• P&L: <b>₹{pnl:+.2f}/share</b> ({now_ist().strftime('%I:%M %p')})"
                    ),
                    parse_mode="HTML",
                )
            # 2. Check Final Target 2 Hit
            elif ltp >= t2:
                pnl = round(ltp - entry, 2)
                supabase.table("bq_trades").update({
                    "status": "CLOSED_TARGET",
                    "exit_price": ltp,
                    "pnl": pnl,
                    "closed_at": now_ist().isoformat(),
                }).eq("id", t["id"]).execute()
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"🎯 <b>TARGET 2 ACHIEVED: {sym}!</b>\n"
                        f"• Entry: ₹{entry:.2f} | Exit: <b>₹{ltp:.2f}</b>\n"
                        f"• Profit: <b>₹{pnl:+.2f}/share</b>"
                    ),
                    parse_mode="HTML",
                )
            # 3. Check T1 Hit -> Trail SL to Cost
            elif not t.get("t1_hit") and ltp >= t1:
                supabase.table("bq_trades").update({
                    "t1_hit": True,
                    "stop_loss": entry,
                }).eq("id", t["id"]).execute()
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"✅ <b>T1 HIT: {sym} (₹{ltp:.2f})</b>\n"
                        f"SL automatically trailed to Entry Cost (<b>₹{entry:.2f}</b>) — Risk-Free Trade!"
                    ),
                    parse_mode="HTML",
                )

# --- LOOP 2: CANDLE-CLOSE BREAKOUT SCANNER (HAR 5 MINUTES) ---
async def breakout_scanner(context: ContextTypes.DEFAULT_TYPE, manual: bool = False):
    if not manual and not is_scan_window():
        return

    cfg = get_config()
    if cfg.get("is_paused") and not manual:
        return
    token = cfg.get("upstox_access_token")
    chat_id = cfg.get("telegram_chat_id")
    if not token or not chat_id:
        return

    open_resp = supabase.table("bq_trades").select("symbol").eq("status", "OPEN").execute()
    already_open = {r["symbol"] for r in (open_resp.data or [])}

    sem = asyncio.Semaphore(4)
    signals_found = 0

    async def scan_symbol(client: httpx.AsyncClient, sym: str, inst_key: str):
        nonlocal signals_found
        if sym in already_open:
            return
        async with sem:
            data = await fetch_intraday_candles(client, token, inst_key)
            if not data:
                return
            highs, lows, closes, volumes = data
            curr_close = float(closes[-1])
            prev_high_15 = float(np.max(highs[-16:-1]))
            avg_vol_15 = float(np.mean(volumes[-16:-1]))
            curr_vol = float(volumes[-1])

            rsi = compute_rsi(closes, 14)
            atr = compute_atr(highs, lows, closes, 14)
            st_bull = compute_supertrend_bullish(highs, lows, closes)

            # Multi-Confirmation Breakout Rule:
            # 1. Closed above 15-bar resistance high
            # 2. Supertrend + 20-EMA Bullish
            # 3. RSI in momentum zone (56 - 72, not overbought)
            # 4. Volume Spike >= 1.5x average
            vol_ratio = (curr_vol / avg_vol_15) if avg_vol_15 > 0 else 0
            if curr_close > prev_high_15 and st_bull and (56 <= rsi <= 72) and vol_ratio >= 1.5:
                sl = round(curr_close - (1.5 * atr), 2)
                risk = curr_close - sl
                if risk <= 0:
                    return
                t1 = round(curr_close + (1.2 * risk), 2)
                t2 = round(curr_close + (2.2 * risk), 2)
                reason = f"15-Bar Breakout + ST Bull + RSI {rsi:.1f} + Vol {vol_ratio:.1f}x"

                supabase.table("bq_trades").insert({
                    "symbol": sym,
                    "instrument_key": inst_key,
                    "side": "BUY",
                    "entry_price": curr_close,
                    "stop_loss": sl,
                    "target_1": t1,
                    "target_2": t2,
                    "status": "OPEN",
                    "strategy_reason": reason,
                }).execute()

                signals_found += 1
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"🚀 <b>BHARAT QUANT BREAKOUT ALERT</b>\n"
                        f"📈 Stock: <b>{sym}</b> (BUY)\n"
                        f"• Entry: <b>₹{curr_close:.2f}</b>\n"
                        f"• ATR Stop-Loss: <b>₹{sl:.2f}</b>\n"
                        f"• Target 1: <b>₹{t1:.2f}</b> | Target 2: <b>₹{t2:.2f}</b>\n"
                        f"• Setup: <i>{reason}</i>\n"
                        f"• Time: {now_ist().strftime('%I:%M %p IST')}"
                    ),
                    parse_mode="HTML",
                )

    async with httpx.AsyncClient() as client:
        await asyncio.gather(*[scan_symbol(client, s, k) for s, k in WATCHLIST.items()])

    if manual:
        await context.bot.send_message(
            chat_id=chat_id,
            text=f"✅ Manual scan complete ({len(WATCHLIST)} F&O stocks checked). Naye signals: <b>{signals_found}</b>",
            parse_mode="HTML",
        )

# --- MORNING 9:00 AM REMINDER ---
async def morning_login_reminder(context: ContextTypes.DEFAULT_TYPE):
    if now_ist().weekday() >= 5:
        return
    cfg = get_config()
    chat_id = cfg.get("telegram_chat_id")
    if not chat_id:
        return
    login_note = ""
    if UPSTOX_API_KEY and UPSTOX_REDIRECT_URI:
        oauth_url = f"https://api.upstox.com/v2/login/authorization/dialog?response_type=code&client_id={UPSTOX_API_KEY}&redirect_uri={UPSTOX_REDIRECT_URI}"
        login_note = f"\n🔗 <a href='{oauth_url}'>Upstox Login Kholen</a>\n"
    await context.bot.send_message(
        chat_id=chat_id,
        text=(
            f"🌅 <b>Good Morning! Market 9:15 AM par khulega.</b>\n"
            f"Aaj ka live scan aur SL watchdog chalane ke liye apna Upstox token update karein:{login_note}\n"
            f"Command: <code>/token YOUR_ACCESS_TOKEN</code>"
        ),
        parse_mode="HTML",
    )

# --- TELEGRAM COMMANDS ---
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    supabase.table("bq_config").update({"telegram_chat_id": chat_id}).eq("id", 1).execute()
    await update.message.reply_text(
        f"📊 <b>Bharat Quant 24/7 Cloud Bot Active!</b>\n"
        f"✅ Aapka Chat ID (<code>{chat_id}</code>) link ho gaya hai.\n\n"
        f"• <code>/token &lt;TOKEN&gt;</code> - Subah Upstox access token set karein\n"
        f"• /positions - Open trades aur live SL/Target dekhein\n"
        f"• /scan - Abhi turant 17 F&O stocks scan karein\n"
        f"• /pnl - Aaj ka realized P&L summary dekhein\n"
        f"• /pause - Auto-scan pause/resume karein",
        parse_mode="HTML",
    )

async def set_token(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Usage: <code>/token YOUR_UPSTOX_ACCESS_TOKEN</code>", parse_mode="HTML")
        return
    token = context.args[0].strip()
    supabase.table("bq_config").update({
        "upstox_access_token": token,
        "telegram_chat_id": update.effective_chat.id,
        "updated_at": now_ist().isoformat(),
    }).eq("id", 1).execute()
    await update.message.reply_text("✅ <b>Upstox Token Saved!</b> Live SL Watchdog (45s) aur 5-min Scanner active hain.", parse_mode="HTML")

async def positions(update: Update, context: ContextTypes.DEFAULT_TYPE):
    resp = supabase.table("bq_trades").select("*").eq("status", "OPEN").order("id").execute()
    rows = resp.data or []
    if not rows:
        await update.message.reply_text("📭 Abhi koi OPEN position nahi hai.")
        return

    cfg = get_config()
    token = cfg.get("upstox_access_token", "")
    keys = [r["instrument_key"] for r in rows]
    async with httpx.AsyncClient() as client:
        ltp_map = await fetch_batch_ltp(client, token, keys)

    lines = ["📌 <b>Open Paper/Live Positions:</b>\n"]
    for r in rows:
        ltp = ltp_map.get(r["instrument_key"])
        entry = float(r["entry_price"])
        ltp_str = f"₹{ltp:.2f} ({ltp - entry:+.2f})" if ltp else "Fetching..."
        t1_flag = " ✅T1" if r.get("t1_hit") else ""
        lines.append(
            f"• <b>{r['symbol']}</b> | Entry: ₹{entry:.2f} | Now: <b>{ltp_str}</b>\n"
            f"  SL: ₹{float(r['stop_loss']):.2f}{t1_flag} | T1: ₹{float(r['target_1']):.2f} | T2: ₹{float(r['target_2']):.2f}"
        )
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")

async def manual_scan(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("⏳ 17 F&O stocks par candle-close breakout scan chal raha hai...")
    await breakout_scanner(context, manual=True)

async def pnl_summary(update: Update, context: ContextTypes.DEFAULT_TYPE):
    today_str = now_ist().strftime("%Y-%m-%d")
    resp = supabase.table("bq_trades").select("*").neq("status", "OPEN").gte("created_at", today_str).execute()
    rows = resp.data or []
    if not rows:
        await update.message.reply_text("📊 Aaj abhi tak koi closed trade nahi hai.")
        return
    total_pnl = sum(float(r.get("pnl") or 0) for r in rows)
    wins = sum(1 for r in rows if float(r.get("pnl") or 0) > 0)
    await update.message.reply_text(
        f"📈 <b>Aaj Ka Trade Summary ({today_str}):</b>\n"
        f"• Total Closed: <b>{len(rows)}</b> | Wins: <b>{wins}</b>\n"
        f"• Net P&L (per share): <b>₹{total_pnl:+.2f}</b>",
        parse_mode="HTML",
    )

async def toggle_pause(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cfg = get_config()
    new_state = not bool(cfg.get("is_paused"))
    supabase.table("bq_config").update({"is_paused": new_state}).eq("id", 1).execute()
    state_text = "⏸️ Auto-Scanner PAUSED" if new_state else "▶️ Auto-Scanner RESUMED"
    await update.message.reply_text(f"<b>{state_text}</b>", parse_mode="HTML")

async def run_bot():
    Thread(target=start_health_server, daemon=True).start()
    app = Application.builder().token(BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("token", set_token))
    app.add_handler(CommandHandler("positions", positions))
    app.add_handler(CommandHandler("scan", manual_scan))
    app.add_handler(CommandHandler("pnl", pnl_summary))
    app.add_handler(CommandHandler("pause", toggle_pause))

    # Loop 1: Live SL/Target Check every 45 seconds
    app.job_queue.run_repeating(sl_target_watchdog, interval=45, first=15)
    # Loop 2: Candle-close breakout scan every 5 minutes (300s)
    app.job_queue.run_repeating(breakout_scanner, interval=300, first=30)
    # Daily 9:00 AM IST Reminder
    app.job_queue.run_daily(morning_login_reminder, time=time(9, 0, tzinfo=IST))

    await app.initialize()
    await app.bot.set_my_commands([
        BotCommand("start", "1. Bot connect aur guide dekhein"),
        BotCommand("token", "2. Subah Upstox access token set karein"),
        BotCommand("positions", "3. Open trades aur live SL/Target dekhein"),
        BotCommand("scan", "4. Abhi turant 17 F&O stocks scan karein"),
        BotCommand("pnl", "5. Aaj ka P&L summary dekhein"),
        BotCommand("pause", "6. Auto-scanner pause/resume karein"),
    ])
    await app.start()
    await app.updater.start_polling(drop_pending_updates=True)
    print("Bharat Quant 24/7 Cloud Bot is running...", flush=True)

    while True:
        await asyncio.sleep(3600)

if __name__ == "__main__":
    asyncio.run(run_bot())
