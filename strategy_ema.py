# -*- coding: utf-8 -*-
"""
EMA 50/200 + ATR stop/target strategy - standalone component
Signal: EMA fast/slow cross on 1h candle close -> telegram message (same format as V91)
Stop = 2xATR, targets = structural swing levels
"""
import asyncio
import os
from datetime import datetime, timezone

TAG = "EMA_ATR"

# Settings (configurable via Deplexo environment variables)
FAST_LEN   = int(os.getenv("EMA_FAST", "50"))
SLOW_LEN   = int(os.getenv("EMA_SLOW", "200"))
ATR_LEN    = int(os.getenv("EMA_ATR_LEN", "14"))
SL_MULT    = float(os.getenv("EMA_SL_MULT", "2.0"))
TP_MULT    = float(os.getenv("EMA_TP_MULT", "3.0"))
TF_MIN     = os.getenv("EMA_TF", "60")
SYMBOLS    = [s.strip() for s in os.getenv("EMA_SYMBOLS", "BTCUSDT").split(",") if s.strip()]
POLL_SEC   = int(os.getenv("EMA_POLL_SEC", "60"))
TRADE_BOTH = os.getenv("EMA_BOTH_DIR", "1") == "1"


def _log(msg):
    print(f"[{datetime.now(timezone.utc).strftime('%m-%d %H:%M:%S')}] {msg}", flush=True)


def _fmt(p):
    if p is None:
        return "---"
    if p >= 100:
        return f"{p:.2f}"
    if p >= 1:
        return f"{p:.3f}"
    return f"{p:.6f}"


def _extract_candles(tf_data):
    """Build candle tuples from get_tf_data output.
    Supports column-style dict (times/opens/highs/lows/closes) and list-of-candles."""
    if tf_data is None:
        return []
    if isinstance(tf_data, (list, tuple)):
        return list(tf_data)
    if isinstance(tf_data, dict):
        times  = tf_data.get("times") or tf_data.get("ms")
        opens  = tf_data.get("opens")
        highs  = tf_data.get("highs")
        lows   = tf_data.get("lows")
        closes = tf_data.get("closes")
        if times and opens and highs and lows and closes:
            n = min(len(times), len(opens), len(highs), len(lows), len(closes))
            return [(times[i], times[i], opens[i], highs[i], lows[i], closes[i]) for i in range(n)]
        best, best_n = [], 0
        for v in tf_data.values():
            if isinstance(v, (list, tuple)) and len(v) > best_n:
                first = v[0] if len(v) else None
                if isinstance(first, (list, tuple)) and len(first) >= 6:
                    best, best_n = list(v), len(v)
        return best
    return []


class EmaAtrStrategy:
    def __init__(self, market_data):
        self.market_data = market_data
        self.telegram_bot = None
        self.last_signal_ms = {}
        self._task = None

    @staticmethod
    def _ema(values, length):
        if len(values) < length:
            return []
        k = 2 / (length + 1)
        out = [sum(values[:length]) / length]
        for v in values[length:]:
            out.append(v * k + out[-1] * (1 - k))
        return out

    @staticmethod
    def _atr(candles, length):
        if len(candles) < length + 1:
            return None
        trs = []
        for i in range(1, len(candles)):
            _, _, o, h, l, c = candles[i][:6]
            pc = candles[i - 1][5]
            trs.append(max(h - l, abs(h - pc), abs(l - pc)))
        atr = sum(trs[:length]) / length
        for tr in trs[length:]:
            atr = (atr * (length - 1) + tr) / length
        return atr

    @staticmethod
    def _find_swings(candles, k=3):
        highs, lows = [], []
        n = len(candles)
        for i in range(k, n - k):
            h, l = candles[i][3], candles[i][4]
            if all(h >= candles[j][3] for j in range(i - k, i + k + 1) if j != i):
                highs.append((candles[i][1], h))
            if all(l <= candles[j][4] for j in range(i - k, i + k + 1) if j != i):
                lows.append((candles[i][1], l))
        return highs, lows

    async def _check_symbol(self, symbol):
        md = self.market_data
        tf_data = await md.get_tf_data(symbol, TF_MIN)
        candles = _extract_candles(tf_data)
        need = max(SLOW_LEN, ATR_LEN + 1) + 5
        if len(candles) < need:
            _log(f"[{TAG}][{symbol}] data short: {len(candles)}/{need}")
            return

        closes = [c[5] for c in candles[-(SLOW_LEN + ATR_LEN + 60):]]
        times  = [c[1] for c in candles[-(SLOW_LEN + ATR_LEN + 60):]]

        ef = self._ema(closes, FAST_LEN)
        es = self._ema(closes, SLOW_LEN)
        n = min(len(ef), len(es))
        if n < 2:
            return
        ef, es, tm = ef[-n:], es[-n:], times[-n:]

        last_i = n - 1
        last_ms = tm[last_i]
        if self.last_signal_ms.get(symbol) == last_ms:
            return

        prev_i = last_i - 1
        crossed_up   = ef[prev_i] <= es[prev_i] and ef[last_i] > es[last_i]
        crossed_down = ef[prev_i] >= es[prev_i] and ef[last_i] < es[last_i]

        if not crossed_up and not crossed_down:
            return

        if not TRADE_BOTH and crossed_down:
            _log(f"[{TAG}][{symbol}] down cross ignored")
            self.last_signal_ms[symbol] = last_ms
            return

        atr = self._atr(candles, ATR_LEN)
        if not atr or atr <= 0:
            return

        entry = closes[last_i]
        direction = "LONG" if crossed_up else "SHORT"
        sl = entry - atr * SL_MULT if crossed_up else entry + atr * SL_MULT
        tp_atr = entry + atr * TP_MULT if crossed_up else entry - atr * TP_MULT
        stop_dist = abs(entry - sl)

        highs, lows = self._find_swings(candles, k=3)
        buf = atr * 0.25
        notes_struct = []
        if crossed_up:
            levels = sorted(h for _, h in highs if h > entry + atr * 0.5)
            tp1_struct = levels[0] - buf if levels else None
            tp2_struct = levels[1] - buf if len(levels) > 1 else None
        else:
            levels = sorted((l for _, l in lows if l < entry - atr * 0.5), reverse=True)
            tp1_struct = levels[0] + buf if levels else None
            tp2_struct = levels[1] + buf if len(levels) > 1 else None

        tp1 = tp_atr
        if tp1_struct is not None:
            if (crossed_up and tp1_struct < tp_atr) or (not crossed_up and tp1_struct > tp_atr):
                if abs(tp1_struct - entry) >= stop_dist * 1.0:
                    tp1 = tp1_struct
                    notes_struct.append(f"TP1 structural {_fmt(tp1_struct)}")
                else:
                    notes_struct.append(f"structural level {_fmt(tp1_struct)} too close (<1R); TP1 kept at ATR")

        tp2 = None
        if tp2_struct is not None and abs(tp2_struct - entry) >= stop_dist * 2.0:
            tp2 = tp2_struct
            notes_struct.append(f"TP2 structural {_fmt(tp2_struct)}")
        elif tp2_struct is not None:
            notes_struct.append(f"next level {_fmt(tp2_struct)} closer than 2R; no TP2")
        else:
            notes_struct.append("no second structural level; no TP2")

        signal = {
            'symbol': symbol,
            'type': ("EMA | " + ('BUY' if crossed_up else 'SELL')),
            'direction': direction,
            'entry_price': entry,
            'stop_loss': round(sl, 6),
            'take_profit_1': round(tp1, 6),
            'take_profit_2': round(tp2, 6) if tp2 else 0,
            'take_profit_3': 0,
            'strategy': f'{TAG}_1h_ema{FAST_LEN}-{SLOW_LEN}_atr{ATR_LEN}',
            'note': f'EMA{FAST_LEN} {"above" if crossed_up else "below"} EMA{SLOW_LEN} (1h close) | SL {SL_MULT}xATR | ' + ' | '.join(notes_struct),
            'counter_trend': False,
            'confirm_score': 0,
            'grade': '',
            'grade_points': 0,
        }
        self.last_signal_ms[symbol] = last_ms
        _log(f"[{TAG}][{symbol}] SIGNAL {signal['type']} | Entry {_fmt(entry)} | SL {_fmt(sl)} | TP1 {_fmt(tp1)} | TP2 {_fmt(tp2) if tp2 else '-'}")

        if not self.telegram_bot:
            _log(f"[{TAG}][{symbol}] telegram_bot not set; signal not sent")
            return signal
        try:
            await self.telegram_bot.send_signal(signal)
            _log(f"[{TAG}][{symbol}] signal sent to telegram")
        except Exception as e:
            _log(f"[{TAG}][{symbol}] telegram send failed: {e!r}")
        return signal

    async def start_monitoring(self):
        _log(f"[{TAG}] monitoring started | symbols: {SYMBOLS} | tf: {TF_MIN}m | EMA {FAST_LEN}/{SLOW_LEN} | SL {SL_MULT}xATR")
        while True:
            for symbol in SYMBOLS:
                try:
                    await self._check_symbol(symbol)
                except Exception as e:
                    _log(f"[{TAG}][{symbol}] check error: {e!r}")
            await asyncio.sleep(POLL_SEC)

    def stop(self):
        if self._task:
            self._task.cancel()
