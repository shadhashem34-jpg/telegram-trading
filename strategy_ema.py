# -*- coding: utf-8 -*-
"""
استراتژی EMA 50/200 + استاپ/تارگت ATR — کامپوننت مستقل
سیگنال: کراس EMA سریع از روی کند (کلوز کندل ۱ساعته) → پیام به تلگرام با همان فرمت V91
استاپ = 2×ATR ، تارگت ساختاری بر اساس سطوح سوئینگ چارت
"""
import asyncio
import os
from datetime import datetime, timezone

TAG = "EMA_ATR"

# ── تنظیمات (قابل تغییر با متغیرهای محیطی Deplexo) ──
FAST_LEN   = int(os.getenv("EMA_FAST", "50"))
SLOW_LEN   = int(os.getenv("EMA_SLOW", "200"))
ATR_LEN    = int(os.getenv("EMA_ATR_LEN", "14"))
SL_MULT    = float(os.getenv("EMA_SL_MULT", "2.0"))
TP_MULT    = float(os.getenv("EMA_TP_MULT", "3.0"))
TF_MIN     = os.getenv("EMA_TF", "60")            # تایم‌فریم سیگنال (۶۰ = ۱ ساعته)
SYMBOLS    = [s.strip() for s in os.getenv("EMA_SYMBOLS", "BTCUSDT").split(",") if s.strip()]
POLL_SEC   = int(os.getenv("EMA_POLL_SEC", "60")) # فاصله‌ی بررسی
TRADE_BOTH = os.getenv("EMA_BOTH_DIR", "1") == "1"  # 1 = لانگ و شورت، 0 = فقط لانگ


def _log(msg):
    print(f"[{datetime.now(timezone.utc).strftime('%m-%d %H:%M:%S')}] {msg}", flush=True)


def _fmt(p):
    if p is None:
        return "—"
    if p >= 100:
        return f"{p:.2f}"
    if p >= 1:
        return f"{p:.3f}"
    return f"{p:.6f}"


def _extract_candles(tf_data):
    """از خروجی market_data.get_tf_data لیست کندل‌های بسته‌شده را بیرون می‌کشد.
    فرمت مورد انتظار بر اساس V91: هر کندل (c[1]=زمان باز شدن ms، c[2]=O، c[3]=H، c[4]=L، c[5]=C)
    اگر کلیدها متفاوت بود، فقط همین تابع را تنظیم کن."""
    if tf_data is None:
        return []
    for key in ("candles", "candle_list", "data", "list", "klines"):
        raw = tf_data.get(key)
        if raw:
            return raw
    # اگر خود tf_data لیست بود
    if isinstance(tf_data, (list, tuple)):
        return list(tf_data)
    return []


class EmaAtrStrategy:
    def __init__(self, market_data):
        self.market_data = market_data
        self.telegram_bot = None          # توسط bot.py وصل می‌شود
        self.last_signal_ms = {}          # symbol -> آخرین کندلی که برایش سیگنال فرستادیم
        self._task = None

    # ── محاسبات اندیکاتور (بدون کتابخانه‌ی خارجی) ──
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
        """سقف‌ها و کف‌های سوئینگ (پیوت فرکتالی): کندلی که k کندل دو طرفش پایین‌تر/بالاتر باشد.
        خروجی: (لیست سقف‌های سوئینگ، لیست کف‌های سوئینگ) به‌صورت (زمان_ms، قیمت)"""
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
            _log(f"⚠️ [{TAG}][{symbol}] دیتا کافی نیست: {len(candles)}/{need} کندل")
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
            return  # این کندل قبلاً چک شده

        prev_i = last_i - 1
        crossed_up   = ef[prev_i] <= es[prev_i] and ef[last_i] > es[last_i]
        crossed_down = ef[prev_i] >= es[prev_i] and ef[last_i] < es[last_i]

        if not crossed_up and not crossed_down:
            return

        if not TRADE_BOTH and crossed_down:
            _log(f"[{TAG}][{symbol}] کراس نزولی (شورت غیرفعال) — نادیده گرفته شد")
            self.last_signal_ms[symbol] = last_ms
            return

        atr = self._atr(candles, ATR_LEN)
        if not atr or atr <= 0:
            _log(f"⚠️ [{TAG}][{symbol}] ATR نامعتبر")
            return

        entry = closes[last_i]
        direction = "LONG" if crossed_up else "SHORT"
        sl = entry - atr * SL_MULT if crossed_up else entry + atr * SL_MULT
        tp_atr = entry + atr * TP_MULT if crossed_up else entry - atr * TP_MULT
        stop_dist = abs(entry - sl)

        # ── تارگت ساختاری: سطوح سوئینگ مقابلِ جهت معامله ──
        # TP1: نزدیک‌ترین سطح مقاومت/حمایت جلوی مسیر — اگر قبل از تارگت ATR باشد، همان‌جا کپ می‌شود
        # TP2: فقط اگر سطح بعدی در فاصله‌ای باشد که نسبت R:R معنادار بدهد (فضای چارت اجازه بدهد)
        highs, lows = self._find_swings(candles, k=3)
        buf = atr * 0.25   # کمی قبل از سطح بسته می‌شود، نه دقیقاً روی آن
        notes_struct = []
        if crossed_up:
            levels = sorted(h for _, h in highs if h > entry + atr * 0.5)
            tp1_struct = levels[0] - buf if levels else None
            tp2_struct = levels[1] - buf if len(levels) > 1 else None
        else:
            levels = sorted((l for _, l in lows if l < entry - atr * 0.5), reverse=True)
            tp1_struct = levels[0] + buf if levels else None
            tp2_struct = levels[1] + buf if len(levels) > 1 else None

        # TP1 نهایی: مینیممِ (تارگت ATR، سطح ساختاری نزدیک) — ولی فقط اگر حداقل 1R فضا بماند
        tp1 = tp_atr
        if tp1_struct is not None:
            if (crossed_up and tp1_struct < tp_atr) or (not crossed_up and tp1_struct > tp_atr):
                if abs(tp1_struct - entry) >= stop_dist * 1.0:
                    tp1 = tp1_struct
                    notes_struct.append(f"TP1 کپ‌شده روی سطح ساختاری {_fmt(tp1_struct)}")
                else:
                    notes_struct.append(f"⚠️ سطح ساختاری {_fmt(tp1_struct)} خیلی نزدیک است (<1R)؛ TP1 روی ATR ماند")

        # TP2: سطح ساختاری بعدی — فقط اگر حداقل 2R از ورود فاصله داشته باشد (فضای حرکت وجود دارد)
        tp2 = None
        if tp2_struct is not None and abs(tp2_struct - entry) >= stop_dist * 2.0:
            tp2 = tp2_struct
            notes_struct.append(f"TP2 ساختاری {_fmt(tp2_struct)} (فضای چارت کافی است)")
        elif tp2_struct is not None:
            notes_struct.append(f"سطح بعدی {_fmt(tp2_struct)} نزدیک‌تر از 2R است؛ TP2 تنظیم نشد")
        else:
            notes_struct.append("سطح ساختاری دومی در مسیر نیست؛ TP2 ندارد")

        signal = {
            'symbol': symbol,
            '
