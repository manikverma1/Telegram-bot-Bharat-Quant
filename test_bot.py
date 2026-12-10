import sys
import types
import unittest
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

import pandas as pd


def _run_coro(coro):
    """Drives mock-awaited coroutines without opening a loopback self-pipe socket."""
    try:
        while True:
            coro.send(None)
    except StopIteration as exc:
        return exc.value

# Allow importing bot.py even when python-telegram-bot is installed only on Render
if "telegram" not in sys.modules:
    tg = types.ModuleType("telegram")
    tg.Update = object
    tg.BotCommand = lambda command, description: types.SimpleNamespace(command=command, description=description)
    tg.InlineKeyboardButton = lambda *a, **kw: None
    tg.InlineKeyboardMarkup = lambda *a, **kw: None
    tg_ext = types.ModuleType("telegram.ext")
    tg_ext.Application = object
    tg_ext.CommandHandler = lambda *a, **kw: None
    tg_ext.CallbackQueryHandler = lambda *a, **kw: None
    tg_ext.ContextTypes = types.SimpleNamespace(DEFAULT_TYPE=object)
    sys.modules["telegram"] = tg
    sys.modules["telegram.ext"] = tg_ext

import bot  # noqa: E402

IST = ZoneInfo("Asia/Kolkata")


class TestBharatQuantBot(unittest.TestCase):
    def test_per_symbol_rule13_expiry_skip(self):
        # NIFTY Tuesday 0DTE (Dec 8) must skip Dec 8 -> Dec 15
        nifty_meta = bot.INDICES["NIFTY"]
        contracts_nf = [{"expiry": "2026-12-08"}, {"expiry": "2026-12-15"}, {"expiry": "2026-12-22"}]
        exp_tue = bot.select_contract_expiry(contracts_nf, nifty_meta, datetime(2026, 12, 8, 9, 30, tzinfo=IST))
        self.assertEqual(exp_tue, "2026-12-15")
        exp_wed = bot.select_contract_expiry(contracts_nf, nifty_meta, datetime(2026, 12, 9, 9, 30, tzinfo=IST))
        self.assertEqual(exp_wed, "2026-12-15")

        # SENSEX Thursday 0DTE (Dec 10) must skip Dec 10 -> Dec 17; on Wed Dec 9 uses Dec 10
        sx_meta = bot.INDICES["SENSEX"]
        contracts_sx = [{"expiry": "2026-12-10"}, {"expiry": "2026-12-17"}]
        self.assertEqual(bot.select_contract_expiry(contracts_sx, sx_meta, datetime(2026, 12, 9, 10, 0, tzinfo=IST)), "2026-12-10")
        self.assertEqual(bot.select_contract_expiry(contracts_sx, sx_meta, datetime(2026, 12, 10, 9, 30, tzinfo=IST)), "2026-12-17")

    def test_scalp_levels_and_lot_sizes(self):
        self.assertEqual(bot.INDICES["NIFTY"]["lot"], 65)
        self.assertEqual(bot.INDICES["SENSEX"]["lot"], 20)
        self.assertEqual(bot.INDICES["BANKNIFTY"]["lot"], 30)

        sl, t1, t2, t3, sl_pct = bot.compute_scalp_option_levels(100.0, vix=14.4)
        self.assertEqual(sl_pct, 0.18)
        self.assertEqual((sl, t1, t2, t3), (82.0, 118.0, 132.0, 155.0))

        sl_h, t1_h, t2_h, t3_h, sl_pct_h = bot.compute_scalp_option_levels(200.0, vix=17.5)
        self.assertEqual(sl_pct_h, 0.20)
        self.assertEqual((sl_h, t1_h, t2_h, t3_h), (160.0, 236.0, 264.0, 310.0))

    def test_ema_tolerance_buffer_and_bq_trades_schema(self):
        deltas = [-12.0, 7.0, -14.0, 6.0, -10.0, 5.0] * 5
        closes = []
        px = 84620.0
        for d in deltas[:-1]:
            px += d
            closes.append(px)
        closes.append(closes[-1] + 2.0)
        idx = pd.date_range("2026-12-09 13:00", periods=30, freq="5min", tz=IST)
        df = pd.DataFrame({
            "ts": [t.isoformat() for t in idx],
            "open": [c + 6.0 for c in closes],
            "high": [c + 14.0 for c in closes],
            "low": [c - 12.0 for c in closes],
            "close": closes,
            "volume": [0.0] * 30,
            "oi": [0.0] * 30,
        }, index=idx)

        m = bot.analyze_symbol_metrics(df, {"supertrend_period": 7, "supertrend_mult": 2.0}, is_index=True)
        self.assertIsNotNone(m)
        self.assertEqual(m["bias"], "BEARISH")

        # Verify persist_signal_to_supabase uses stop_loss/target_1/target_2 (NOT sl_price!)
        recorded = {}

        class _FakeTbl:
            def __init__(self, name):
                self._name = name
                self._payload = None
            def insert(self, payload):
                self._payload = payload
                return self
            def execute(self):
                recorded.setdefault(self._name, []).append(self._payload)
                return types.SimpleNamespace(data=[self._payload])

        fake_sp = MagicMock()
        fake_sp.table.side_effect = lambda name: _FakeTbl(name)
        orig_sp = bot.supabase
        bot.supabase = fake_sp
        try:
            bot.persist_signal_to_supabase({
                "contract_label": "SENSEX 2026-12-10 84300 PE",
                "base_symbol": "SENSEX",
                "exchange": "BSE",
                "instrument": "OPT",
                "bq_segment": "OPTIDX",
                "instrument_key": "BSE_FO|823796",
                "action_text": "BUY SENSEX 84300 PE",
                "side_action": "BUY",
                "direction": "BEARISH",
                "lots": 1,
                "lot_size": 20,
                "quantity": 20,
                "option_type": "PE",
                "strike": 84300.0,
                "expiry": "2026-12-10",
                "entry": 148.0,
                "sl": 121.4,
                "t1": 174.6,
                "t2": 195.4,
                "t3": 229.4,
                "trade_date": "2026-12-09",
                "timeframe": "5m",
                "strategy": "5m INDEX_SCALP",
                "confidence": 84,
                "strategy_reason": "ABV ₹152.0",
            })
        finally:
            bot.supabase = orig_sp

        bq_row = recorded["bq_trades"][0]
        self.assertIn("stop_loss", bq_row)
        self.assertIn("target_1", bq_row)
        self.assertIn("target_2", bq_row)
        self.assertNotIn("sl_price", bq_row)
        self.assertNotIn("t1_price", bq_row)

        mt_row = recorded["morning_trades"][0]
        self.assertEqual(mt_row["instrument"], "OPT")
        self.assertEqual(mt_row["lot_size"], 20)
        self.assertEqual(mt_row["exchange"], "BSE")

    def test_telegram_command_menu_sequence_and_post_init(self):
        expected_order = ["start", "login", "scan", "positions", "pnl", "app_pnl", "brain", "pause", "resume"]
        actual_order = [c.command for c in bot.BOT_COMMANDS]
        self.assertEqual(actual_order, expected_order)
        self.assertEqual(actual_order[2], "scan")
        self.assertIn("Telegram Bot", bot.BOT_COMMANDS[4].description)
        self.assertIn("Bharat Quant App", bot.BOT_COMMANDS[5].description)

        fake_app = types.SimpleNamespace(bot=MagicMock())
        fake_app.bot.set_my_commands = AsyncMock()
        async def _run():
            with patch("bot.asyncio.create_task", side_effect=lambda coro: coro.close()) as mock_task:
                await bot.post_init(fake_app)
                mock_task.assert_called_once()
        _run_coro(_run())
        fake_app.bot.set_my_commands.assert_awaited_once_with(bot.BOT_COMMANDS)

    def test_pick_best_inst_4otm_and_strike_cap(self):
        # SENSEX spot 84000 CE: ATM..3-OTM > 220, 4-OTM (84400) = 140 inside 60..220 sweet spot
        chain_sx = [
            {"strike_price": 84000, "call_options": {"instrument_key": "BSE_FO|0", "market_data": {"ltp": 480.0}}},
            {"strike_price": 84100, "call_options": {"instrument_key": "BSE_FO|1", "market_data": {"ltp": 370.0}}},
            {"strike_price": 84200, "call_options": {"instrument_key": "BSE_FO|2", "market_data": {"ltp": 290.0}}},
            {"strike_price": 84300, "call_options": {"instrument_key": "BSE_FO|3", "market_data": {"ltp": 235.0}}},
            {"strike_price": 84400, "call_options": {"instrument_key": "BSE_FO|4", "market_data": {"ltp": 140.0}}},
        ]
        picked_sx = bot._pick_best_inst("SENSEX", 100, 84010.0, "CE", chain_sx)
        self.assertIsNotNone(picked_sx)
        self.assertEqual(picked_sx[1], 84400.0)
        self.assertEqual(picked_sx[2], 140.0)

        # BANKNIFTY spot 52000 PE: 4-OTM (51600) = 155 inside 60..220 sweet spot
        chain_bn = [
            {"strike_price": 52000, "put_options": {"instrument_key": "NSE_FO|0", "market_data": {"ltp": 450.0}}},
            {"strike_price": 51900, "put_options": {"instrument_key": "NSE_FO|1", "market_data": {"ltp": 350.0}}},
            {"strike_price": 51800, "put_options": {"instrument_key": "NSE_FO|2", "market_data": {"ltp": 280.0}}},
            {"strike_price": 51700, "put_options": {"instrument_key": "NSE_FO|3", "market_data": {"ltp": 230.0}}},
            {"strike_price": 51600, "put_options": {"instrument_key": "NSE_FO|4", "market_data": {"ltp": 155.0}}},
        ]
        picked_bn = bot._pick_best_inst("BANKNIFTY", 100, 52010.0, "PE", chain_bn)
        self.assertIsNotNone(picked_bn)
        self.assertEqual(picked_bn[1], 51600.0)
        self.assertEqual(picked_bn[2], 155.0)

    def test_index_scalp_vwap_buffer_and_fast_momentum_override(self):
        base_m = {
            "bias": "BULLISH",
            "vwap_diff_pct": 0.02,  # < 0.05% buffer
            "st_sig": "BUY",
            "ut_sig": "BUY",
            "ema_9_5m": 24510.0,
            "ema_20_5m": 24500.0,
            "adx_5m": 17.0,
        }
        # Below 0.05% VWAP separation without fast momentum -> blocked
        self.assertFalse(bot.passes_index_scalp_vwap_gate(base_m, opt_vol_spike=1.2))
        # Fast-momentum override via 5m ADX >= 20.0 -> allowed
        self.assertTrue(bot.passes_index_scalp_vwap_gate({**base_m, "adx_5m": 20.5}, opt_vol_spike=1.1))
        # Fast-momentum override via ATM option volume >= 1.5x -> allowed
        self.assertTrue(bot.passes_index_scalp_vwap_gate(base_m, opt_vol_spike=1.5))
        # Misaligned EMA(9/20) blocks override even with high ADX/volume
        self.assertFalse(bot.passes_index_scalp_vwap_gate({**base_m, "ema_9_5m": 24495.0, "adx_5m": 24.0}, opt_vol_spike=1.8))
        # >= 0.05% VWAP separation passes directly
        self.assertTrue(bot.passes_index_scalp_vwap_gate({**base_m, "vwap_diff_pct": 0.06}, opt_vol_spike=1.0))

    def test_monitor_abv_trigger_and_t1_t2_t3_lifecycle(self):
        bot._TRADE_MONITOR_STATE.clear()
        today = "2026-12-10"
        now_ist = datetime(2026, 12, 10, 10, 15, tzinfo=IST)
        mt_rows = [{
            "id": 101,
            "trade_date": today,
            "symbol": "SENSEX",
            "instrument": "OPT",
            "side": "BUY",
            "quantity": 20,
            "expiry_date": "2026-12-17",
            "strike": 84400.0,
            "option_type": "CE",
            "entry_price": 100.0,
            "stop_loss": 82.0,
            "target_1": 118.0,
            "target_2": 132.0,
            "status": "OPEN",
            "reason": "BUY SENSEX 84400 CE | ABV ₹105.0 | T3: ₹155.0",
        }]
        bq_rows = [{
            "id": 201,
            "symbol": "SENSEX 2026-12-17 84400 CE",
            "instrument_key": "BSE_FO|999",
            "side": "BUY",
            "entry_price": 100.0,
            "stop_loss": 82.0,
            "target_1": 118.0,
            "target_2": 132.0,
            "status": "OPEN",
            "segment": "OPTIDX",
            "option_type": "CE",
            "strike_price": 84400.0,
            "expiry_date": "2026-12-17",
            "strategy_reason": "ABV ₹105.0",
        }]

        class _MockTable:
            def __init__(self, rows):
                self._rows = rows
                self._filters = []
                self._update_payload = None
            def select(self, *_a):
                return self
            def eq(self, col, val):
                self._filters.append((col, val))
                return self
            def update(self, payload):
                self._update_payload = payload
                return self
            def execute(self):
                if self._update_payload is not None:
                    allowed = {"id", "trade_date", "status", "outcome", "pnl", "stop_loss"}
                    for k in self._update_payload:
                        if k not in allowed:
                            raise Exception(f"Unknown column {k}")
                    for r in self._rows:
                        if all(r.get(c) == v for c, v in self._filters):
                            r.update(self._update_payload)
                    return types.SimpleNamespace(data=[])
                res = [r for r in self._rows if all(r.get(c) == v for c, v in self._filters)]
                return types.SimpleNamespace(data=res)

        fake_sp = MagicMock()
        fake_sp.table.side_effect = lambda name: _MockTable(mt_rows if name == "morning_trades" else bq_rows)
        fake_bot = MagicMock()
        fake_bot.send_message = AsyncMock()

        orig_sp = bot.supabase
        bot.supabase = fake_sp
        try:
            with patch("bot.get_config", return_value={"upstox_token": "tok"}), \
                 patch("bot.resolve_active_token", return_value="tok"):
                # 1) Before ABV (105.0) is crossed, even low <= 82.0 must NOT alert SL
                with patch("bot.fetch_live_quote_and_1m_hl", return_value={"ltp": 98.0, "high": 103.0, "low": 80.0}):
                    _run_coro(bot.monitor_open_trades_and_notify(fake_bot, 12345, now_ist=now_ist))
                fake_bot.send_message.assert_not_awaited()

                # 2) T1 hit (high >= 118.0) -> trails SL to 100.0 + sends T1 alert
                with patch("bot.fetch_live_quote_and_1m_hl", return_value={"ltp": 118.5, "high": 119.0, "low": 100.0}):
                    _run_coro(bot.monitor_open_trades_and_notify(fake_bot, 12345, now_ist=now_ist))
                self.assertEqual(mt_rows[0]["stop_loss"], 100.0)
                self.assertEqual(bq_rows[0]["stop_loss"], 100.0)
                self.assertEqual(fake_bot.send_message.await_count, 1)
                self.assertIn("T1 HIT", fake_bot.send_message.await_args.args[1])

                # 3) Repeat tick at T1 -> no duplicate T1 alert
                with patch("bot.fetch_live_quote_and_1m_hl", return_value={"ltp": 120.0, "high": 121.0, "low": 116.0}):
                    _run_coro(bot.monitor_open_trades_and_notify(fake_bot, 12345, now_ist=now_ist))
                self.assertEqual(fake_bot.send_message.await_count, 1)

                # 4) T2 hit (high >= 132.0)
                with patch("bot.fetch_live_quote_and_1m_hl", return_value={"ltp": 132.5, "high": 133.0, "low": 120.0}):
                    _run_coro(bot.monitor_open_trades_and_notify(fake_bot, 12345, now_ist=now_ist))
                self.assertEqual(fake_bot.send_message.await_count, 2)
                self.assertIn("TARGET 2 ACHIEVED", fake_bot.send_message.await_args.args[1])

                # 5) T3 jackpot hit (high >= 155.0) -> closes trade TARGET_3
                with patch("bot.fetch_live_quote_and_1m_hl", return_value={"ltp": 155.5, "high": 156.0, "low": 135.0}):
                    _run_coro(bot.monitor_open_trades_and_notify(fake_bot, 12345, now_ist=now_ist))
                self.assertEqual(fake_bot.send_message.await_count, 3)
                self.assertIn("TARGET 3 JACKPOT HIT", fake_bot.send_message.await_args.args[1])
                self.assertEqual(mt_rows[0]["status"], "TARGET_3")
                self.assertEqual(bq_rows[0]["status"], "TARGET_3")
                self.assertEqual(mt_rows[0]["pnl"], 1110.0)
        finally:
            bot.supabase = orig_sp
            bot._TRADE_MONITOR_STATE.clear()

    def test_monitor_breakeven_stoploss_and_cmd_pnl(self):
        bot._TRADE_MONITOR_STATE.clear()
        today = datetime.now(IST).strftime("%Y-%m-%d")
        now_ist = datetime.now(IST).replace(hour=11, minute=0, second=0, microsecond=0)
        mt_rows = [
            {
                "id": 1,
                "trade_date": today,
                "symbol": "NIFTY",
                "instrument": "OPT",
                "side": "BUY",
                "quantity": 65,
                "expiry_date": "2026-12-15",
                "strike": 24500.0,
                "option_type": "CE",
                "entry_price": 100.0,
                "stop_loss": 100.0,  # Already trailed after T1
                "target_1": 118.0,
                "target_2": 132.0,
                "status": "OPEN",
                "outcome": "PENDING",
                "pnl": 0.0,
                "reason": "BUY NIFTY 24500 CE | ABV ₹101.0 | T3: ₹155.0",
            },
            {
                "id": 2,
                "trade_date": today,
                "symbol": "SBIN",
                "instrument": "EQ",
                "side": "BUY",
                "quantity": 50,
                "entry_price": 800.0,
                "stop_loss": 790.0,
                "target_1": 815.0,
                "target_2": 825.0,
                "status": "OPEN",
                "outcome": "PENDING",
                "pnl": 0.0,
                "reason": "BUY SBIN (50 SHARES)",
            },
        ]
        bq_rows = [
            {
                "id": 11,
                "symbol": f"NIFTY 2026-12-15 24500 CE",
                "instrument_key": "NSE_FO|111",
                "side": "BUY",
                "entry_price": 100.0,
                "stop_loss": 100.0,
                "target_1": 118.0,
                "target_2": 132.0,
                "status": "OPEN",
                "segment": "OPTIDX",
                "option_type": "CE",
                "strike_price": 24500.0,
                "expiry_date": "2026-12-15",
                "created_at": now_ist.isoformat(),
            },
            {
                "id": 12,
                "symbol": "SBIN EQ",
                "instrument_key": "NSE_EQ|INE062A01020",
                "side": "BUY",
                "entry_price": 800.0,
                "stop_loss": 790.0,
                "target_1": 815.0,
                "target_2": 825.0,
                "status": "OPEN",
                "segment": "EQ",
                "created_at": now_ist.isoformat(),
            },
        ]

        class _MockTable:
            def __init__(self, rows):
                self._rows = rows
                self._filters = []
                self._update_payload = None
                self._limit = None
            def select(self, *_a):
                return self
            def order(self, *_a, **_kw):
                return self
            def limit(self, n):
                self._limit = n
                return self
            def eq(self, col, val):
                self._filters.append((col, val))
                return self
            def update(self, payload):
                self._update_payload = payload
                return self
            def execute(self):
                if self._update_payload is not None:
                    for r in self._rows:
                        if all(r.get(c) == v for c, v in self._filters):
                            r.update(self._update_payload)
                    return types.SimpleNamespace(data=[])
                res = [r for r in self._rows if all(r.get(c) == v for c, v in self._filters)]
                if self._limit is not None:
                    res = res[:self._limit]
                return types.SimpleNamespace(data=res)

        fake_sp = MagicMock()
        fake_sp.table.side_effect = lambda name: _MockTable(mt_rows if name == "morning_trades" else bq_rows)
        fake_bot = MagicMock()
        fake_bot.send_message = AsyncMock()

        def _fake_quote(ikey, _tok):
            if ikey == "NSE_FO|111":
                return {"ltp": 99.5, "high": 104.0, "low": 99.0}
            return {"ltp": 789.0, "high": 796.0, "low": 788.0}

        orig_sp = bot.supabase
        bot.supabase = fake_sp
        try:
            with patch("bot.get_config", return_value={"upstox_token": "tok"}), \
                 patch("bot.resolve_active_token", return_value="tok"), \
                 patch("bot.fetch_live_quote_and_1m_hl", side_effect=_fake_quote):
                _run_coro(bot.monitor_open_trades_and_notify(fake_bot, 12345, now_ist=now_ist))

            self.assertEqual(mt_rows[0]["status"], "BREAKEVEN_EXIT")
            self.assertEqual(mt_rows[0]["pnl"], 0.0)
            self.assertEqual(mt_rows[1]["status"], "STOP_LOSS")
            self.assertEqual(mt_rows[1]["pnl"], -550.0)
            sent_texts = [call.args[1] for call in fake_bot.send_message.await_args_list]
            self.assertTrue(any("BREAKEVEN SL HIT" in t for t in sent_texts))
            self.assertTrue(any("STOP-LOSS HIT" in t for t in sent_texts))

            # Verify /pnl shows Telegram Bot's own trades AND /app_pnl shows Bharat Quant App trades separately
            self.assertEqual(bq_rows[1]["status"], "STOP_LOSS")
            self.assertEqual(bq_rows[1]["pnl"], -550.0)
            mt_rows.append({
                "id": 99,
                "trade_date": today,
                "symbol": "MARUTI",
                "action": "BUY MARUTI (5 SHARES)",
                "entry_price": 13500.0,
                "status": "TARGET_1",
                "outcome": "TARGET_1",
                "pnl": 900.0,
            })
            fake_update = MagicMock()
            fake_update.message.reply_text = AsyncMock()
            _run_coro(bot.cmd_pnl(fake_update, MagicMock()))
            pnl_msg = fake_update.message.reply_text.await_args.args[0]
            self.assertIn("TELEGRAM BOT P&L", pnl_msg)
            self.assertIn("-₹550.00", pnl_msg)
            self.assertIn("0W / 1L / 1 BE", pnl_msg)
            self.assertNotIn("MARUTI", pnl_msg)

            fake_app_update = MagicMock()
            fake_app_update.message.reply_text = AsyncMock()
            _run_coro(bot.cmd_app_pnl(fake_app_update, MagicMock()))
            app_msg = fake_app_update.message.reply_text.await_args.args[0]
            self.assertIn("BHARAT QUANT APP P&L", app_msg)
            self.assertIn("+₹900.00", app_msg)
            self.assertIn("MARUTI", app_msg)
            self.assertNotIn("SBIN", app_msg)

            # After midnight (next calendar day with zero trades), auto-fallback to latest session date
            after_midnight_ctx = types.SimpleNamespace(args=[])
            resolved_d, is_fb = bot._resolve_target_pnl_date(
                after_midnight_ctx.args, datetime(2026, 12, 31, 0, 48, tzinfo=IST), [today, "2026-12-09"]
            )
            self.assertEqual(resolved_d, today)
            self.assertTrue(is_fb)
            explicit_d, is_fb2 = bot._resolve_target_pnl_date(
                ["2026-12-09"], datetime(2026, 12, 31, 0, 48, tzinfo=IST), [today, "2026-12-09"]
            )
            self.assertEqual(explicit_d, "2026-12-09")
            self.assertFalse(is_fb2)
        finally:
            bot.supabase = orig_sp
            bot._TRADE_MONITOR_STATE.clear()


if __name__ == "__main__":
    unittest.main(verbosity=2)
