import os
import runpy
import time
from datetime import datetime, timezone
from logger import get_trading_logger

logger = get_trading_logger()

TAG = "V92"     # بریک‌اوت بدون تغییر؛ ریجکشن با دو کندل ۱ساعته

_H1_TXT = {
    'BREAK': 'کلوز بیرون زون (شکست)',
    'FAKE': 'فیک‌بریک (سایه از لبه‌ی دور زون رد شد ولی کلوز برگشت)',
    'REJECT': 'لمس و برگشت بدون عبور از زون (رد شدن ساده؛ طبق تنظیمات نادیده گرفته شد)',
    'INSIDE': 'کلوز داخل زون؛ نه شکست نه فیک‌بریک',
    'NONE': 'نه شکست بود نه فیک‌بریک',
}
_KIND_TXT = {'BREAK': 'پولبک بعد از شکست', 'FAKE': 'فیک‌بریک', 'REJECT': 'رد شدن از سطح'}


def _log(msg):
    logger.log_system_event(msg)


def _fmt(p):
    if p is None:
        return "—"
    if p >= 100:
        return f"{p:.2f}"
    if p >= 1:
        return f"{p:.3f}"
    return f"{p:.6f}"


def _ts(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime('%m-%d %H:%M')


def _tsi(ms):
    """ساعت ایران (UTC+3:30)."""
    return datetime.fromtimestamp(ms / 1000 + 3.5 * 3600, tz=timezone.utc).strftime('%H:%M')


def _parse_updated(s):
    """LEVELS_UPDATED به وقت ایران: 'YYYY-MM-DD HH:MM' یا 'YYYY-MM-DD' → epoch UTC."""
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(str(s), fmt)
            return dt.replace(tzinfo=timezone.utc).timestamp() - 3.5 * 3600
        except Exception:
            continue
    return None


def _tail(tf, now_ms, tail=60):
    """کندل‌های بسته‌شده: (open_ms, close_ms, o, h, l, c) — فقط tail تای آخر."""
    ms = tf.get('ms') or 60_000
    n = len(tf['times'])
    out = []
    for i in range(max(0, n - tail), n):
        cm = tf['times'][i] + ms
        if cm <= now_ms:
            out.append((tf['times'][i], cm, tf['opens'][i], tf['highs'][i], tf['lows'][i], tf['closes'][i]))
    return out


class StrategyManager:
    """V91: سطوح دستی ۱ساعته. لمس زون → صبر تا کندل ۱ساعته‌ی آن بسته شود:
       بریک (کلوز بیرون زون) یا فیک‌بریک (سایه بیرون، کلوز برگشته) ← تأیید ۱۵دقیقه (اول آخرین ۱۵دقیقه‌ی همان ساعت، وگرنه کندل‌های بعدی)
       ← کندل تأیید ۵دقیقه (پولبک/رد شدن، با امتیازدهی) ← سیگنال.
       اگر کندل ۱ساعته داخل زون بسته شود (نه بریک نه فیک‌بریک) سیگنالی ساخته نمی‌شود."""

    def __init__(self, telegram_bot=None):
        self.running = False
        self.telegram_bot = telegram_bot
        self.market_data = None

        # ================= سطوح دستی =================
        self.SINGLE_LEVEL_HALF_WIDTH_PCT = 0.125   # اگر فقط یک عدد دادی: ±این‌قدر درصد
        self.STALE_LEVELS_HOURS = 30               # سطوح قدیمی‌تر از این: هشدار در لاگ
        self.WARN_EVERY_MIN = 60

        # ================= تأیید ۱ساعته (بسته‌شدن کندل) =================
        self.BREAK_MARGIN_ATR1H = 0.1       # کلوز ۱ساعته حداقل این‌قدر ATR(1H) بیرون لبه‌ی دور زون = بریک
        self.FAKE_PIERCE_ATR1H = 0.05       # سایه حداقل این‌قدر ATR(1H) از لبه‌ی دور زون رد شود و کلوز برگردد = فیک‌بریک
        self.TOUCH_TOL_ATR1H = 0.1          # تلورانس لمس زون
        self.MAX_1H_UNRESOLVED = 3          # این‌قدر کندل ۱ساعته‌ی بسته‌شده بدون بریک/فیک‌بریک → ستاپ حذف
        self.ALLOW_PLAIN_REJECT = False     # True = «لمس و برگشت بدون عبور از زون» هم ستاپ شود (پیش‌فرض: فقط بریک/فیک‌بریک)

        # ================= تأیید ۱۵دقیقه =================
        self.BREAK_MARGIN_ATR15 = 0.2       # کلوز ۱۵دقیقه حداقل این‌قدر ATR(15m) بیرون لبه‌ی دور زون
        self.BREAK_MIN_BODY_RATIO = 0.5     # و بدنه ≥ این نسبت از کل کندل (قاطع، نه دوجی)
        self.REJECT15_MARGIN_ATR15 = 0.1    # فیک‌بریک/رد شدن: کلوز ۱۵دقیقه حداقل این‌قدر بیرون لبه‌ی نزدیک زون (سمت معامله)
        self.WAIT_15M_MAX_MIN = 60          # بعد از بسته‌شدن کندل ۱ساعته، حداکثر این‌قدر دقیقه منتظر تأیید ۱۵دقیقه

        # ================= مهلت‌ها =================
        self.RETEST_EXPIRE_H = 6            # مهلت پولبک ۵دقیقه بعد از تأیید ۱۵دقیقه‌ی «بریک»
        self.REJECT_EXPIRE_H = 3            # مهلت ورود ۵دقیقه بعد از تأیید ۱۵دقیقه‌ی «فیک‌بریک/رد شدن»
        self.APPROACH_FILTER = True         # فقط برای «رد شدن ساده»: قیمت ساعت‌ها کنار سطح نچرخیده باشد
        self.APPROACH_LOOKBACK_C15 = 16
        self.APPROACH_CLEAR_C15 = 8
        self.APPROACH_MIN_DIST_ATR15 = 1.0
        self.SKIP_BLOCK_H = 1
        self.START_INSIDE_TOL_PCT = 0.03
        self.LOG_ONLY_COOLDOWN_H = 2

        # ================= کندل تأیید ۵دقیقه =================
        self.TOUCH_TOL_ATR5 = 0.15          # رسیدن سایه تا این‌قدر نزدیک زون هم «لمس» است
        self.MIN_RANGE_ATR5 = 0.4           # کندل خیلی ریز (رنج < این‌قدر ATR(5m)) اصلاً بررسی نمی‌شود
        self.MIN_CONFIRM_SCORE = 3          # حداقل امتیاز (از ۸) برای سیگنال
        self.PIN_WICK_RATIO = 0.5           # سایه‌ی رد کننده ≥ ۵۰٪ کل کندل
        self.STRONG_BODY_RATIO = 0.5
        self.CLOSE_EXTREME_RATIO = 0.30     # کلوز در ۳۰٪ انتهایی کندل
        self.SHALLOW_ATR5 = 0.3             # سایه بیشتر از این‌قدر ATR(5m) از لبه‌ی دور زون عبور نکرده
        self.VOL_LOOKBACK = 20              # میانگین حجم ۲۰ کندل قبل
        self.VOL_SPIKE_RATIO = 1.3          # حجم کندل تأیید ≥ ۱.۳ برابر میانگین → امتیاز

        # ================= ستاپ و سیگنال =================
        self.MAX_SETUPS = 2
        self.ZONE_COOLDOWN_H = 2
        self.SIGNAL_COOLDOWN_MIN = 15
        self.MAX_DRIFT_ATR5 = 2.0           # قیمت زنده بیشتر از این‌قدر ATR(5m) از ورود دور شد → رد
        self.COUNTER_TREND_NOTE_IN_TYPE = True   # اگر ربات تلگرام ایراد گرفت False کن
        self.GRADE_IN_TYPE = True           # رتبه و امتیاز کندل کنار Type در تلگرام بیاید (اگر ربات تلگرام ایراد گرفت False کن)

        # ================= رتبه‌بندی سیگنال (A/B/C از ۱۲) =================
        self.GRADE_MAX = 12
        self.GRADE_A_MIN = 9                # A: حداقل ۹ از ۱۲ و امتیاز کندل ۵دقیقه حداقل ۴
        self.GRADE_B_MIN = 7                # B: ۷ و ۸ (با امتیاز کندل ≥۴)؛ بقیه = C
        self.BREAK_KIND_POINTS = 2          # «بریک ← پولبک» ۲ امتیاز می‌گیرد، فیک‌بریک ۰ (طبق تجربه‌ی معامله‌گر: بریک تأییدشده قابل‌اعتمادتر است)
        self.GOOD_RISK_ATR15 = 2.5          # ریسک ≤ این‌قدر ATR(15m) = ۱ امتیاز
        self.GOOD_H1_Q = 0.5                # کندل ۱ساعته: بدنه (بریک) یا سایه‌ی رد کننده (فیک‌بریک) ≥ ۵۰٪ = ۱ امتیاز

        # ================= حد ضرر / هدف =================
        self.SL_ATR5_BUFFER = 0.5
        self.MIN_RISK_ATR15 = 0.75
        self.MAX_RISK_ATR15 = 4.0
        self.RR1 = 1.5
        self.MIN_ROOM_R = 1.0               # سطح مخالف نزدیک‌تر از این‌قدر R بود، سیگنال نده (۰ = خاموش)
        self.TRACK_MAX_H = 24

        # ================= اسکن =================
        self.SCAN_SLEEP_SYMBOL = 3
        self.SCAN_SLEEP_CYCLE = 10
        self.STATUS_LOG_EVERY_SEC = 180

        self.setups = {}
        self.prev_scan = {}
        self.blocked = {}
        self.log_only_until = {}
        self.warn_until = {}
        self.last_signal_ms = {}
        self.last_status = {}
        self.tracked = []
        self.seq = 0
        self.stats = {k: {'n': 0, 'tp': 0, 'sl': 0, 'r': 0.0} for k in ('کل', 'هم‌جهت', 'ضدروند')}
        self.flag_stats = {}
        self.grade_stats = {}     # رتبه -> [تعداد, TP, جمع R]
        self.kind_stats = {}      # نوع ستاپ (BREAK/FAKE/REJECT) -> [تعداد, TP, جمع R]

        # ---- سطوح (با بازخوانی خودکار) ----
        self._lv_mtime = None
        self._lv_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'levels.py')
        self.levels, self.levels_updated, self.cfg_symbols, self.levels_error = {}, None, [], None
        self._load_levels(first=True)
        if self.levels_error:
            _log(f"❌ [{TAG}] فایل levels.py خوانده نشد: {self.levels_error} — بدون سطح، سیگنالی صادر نمی‌شود")
        else:
            _log(f"✅ [{TAG}] سطوح ۱ساعته خوانده شد (به‌روزرسانی: {self.levels_updated}) | "
                 + " | ".join(f"{s}: {len(v)} زون" for s, v in self.levels.items()))

    # ==========================================================
    def set_market_data_handler(self, handler):
        self.market_data = handler

    def _now_ms(self):
        return int(time.time() * 1000)

    @property
    def symbols(self):
        return [s for s in self.cfg_symbols if self.levels.get(s)]

    async def start_monitoring(self):
        self.running = True
        _log(f"🚀 {TAG} Started (سطح ۱ساعته → بسته‌شدن کندل ۱ساعته: بریک/فیک‌بریک → تأیید ۱۵دقیقه → ورود ۵دقیقه)")
        while self.running:
            self._check_levels_reload()
            syms = self.symbols
            now = self._now_ms()
            for sym in self.cfg_symbols:
                if sym not in syms:
                    self._warn(sym, 'nolevels', "هیچ سطحی در levels.py ندارد؛ این نماد اسکن نمی‌شود (لیستش خالی یا کامنت است)", now)
            if not syms:
                self._warn('ALL', 'empty', "هیچ نمادی سطح ندارد؛ levels.py را پر کن", self._now_ms())
            for symbol in syms:
                try:
                    await self.process_symbol(symbol)
                except Exception as e:
                    _log(f"❌ [{TAG}] Error in {symbol}: {e!r}")
                await asyncio.sleep(self.SCAN_SLEEP_SYMBOL)
            await asyncio.sleep(self.SCAN_SLEEP_CYCLE)

    async def stop(self):
        self.running = False
        _log("StrategyManager stopped")

    # ==========================================================
    # سطوح دستی (با بازخوانی خودکار وقتی فایل تغییر کرد)
    # ==========================================================
    def _mtime(self):
        try:
            return os.path.getmtime(self._lv_path)
        except Exception:
            return None

    def _load_levels(self, first=False):
        """فایل levels.py را مستقیم اجرا و می‌خواند (نه import)؛ پس کش .pyc یا مسیر اجرا مشکل نمی‌سازد."""
        try:
            ns = runpy.run_path(self._lv_path)
            self.levels = dict(ns['LEVELS'])
            self.levels_updated = ns.get('LEVELS_UPDATED')
            self.cfg_symbols = list(ns.get('SYMBOLS') or self.levels.keys())
            self.levels_error = None
        except Exception as e:
            self.levels_error = repr(e)
        self._lv_mtime = self._mtime()
        return self.levels_error is None

    def _check_levels_reload(self):
        try:
            m = self._mtime()
            if m == self._lv_mtime:
                return
            if self._load_levels():
                self.prev_scan.clear()      # اسکن بعدی با سطوح جدید شروع شود
                _log(f"🔄 [{TAG}] levels.py تغییر کرد و دوباره خوانده شد (به‌روزرسانی: {self.levels_updated}) | "
                     + " | ".join(f"{s}: {len(v)} زون" for s, v in self.levels.items()))
            else:
                _log(f"❌ [{TAG}] levels.py تغییر کرد ولی خطا دارد؛ سطوح قبلی نگه داشته شد: {self.levels_error}")
        except Exception as e:
            _log(f"❌ [{TAG}] خطا در بازخوانی سطوح: {e!r}")

    def _get_levels(self, symbol):
        out = []
        for item in self.levels.get(symbol, []):
            try:
                if isinstance(item, (int, float)):
                    c = float(item)
                    w = c * self.SINGLE_LEVEL_HALF_WIDTH_PCT / 100
                    lo, hi = c - w, c + w
                else:
                    lo, hi = float(item[0]), float(item[1])
            except Exception:
                continue
            if lo > hi:
                lo, hi = hi, lo
            out.append({'low': lo, 'high': hi, 'mid': (lo + hi) / 2})
        out.sort(key=lambda b: b['low'])
        return out

    @staticmethod
    def _pick_active(book, price):
        """نزدیک‌ترین زون بالای قیمت (مقاومت) و نزدیک‌ترین زیر قیمت (حمایت) فعال‌اند.
        نقش‌ها از موقعیت نسبت به قیمت می‌آید؛ بعد از شکست، سطح شکسته خودکار نقش مقابل را می‌گیرد."""
        for b in book:
            if b['mid'] > price:
                b['role'], b['dist'] = 'RES', max(0.0, b['low'] - price)
            else:
                b['role'], b['dist'] = 'SUP', max(0.0, price - b['high'])
            b['active'] = False
        for role in ('RES', 'SUP'):
            side = [b for b in book if b['role'] == role]
            if side:
                min(side, key=lambda b: b['dist'])['active'] = True

    def _warn(self, symbol, key, msg, now_ms):
        k = (symbol, key)
        if self.warn_until.get(k, 0) <= now_ms:
            self.warn_until[k] = now_ms + self.WARN_EVERY_MIN * 60_000
            _log(f"⚠️ [{TAG}][{symbol}] {msg}")

    def _check_warnings(self, symbol, book, price, now_ms):
        tol = price * self.START_INSIDE_TOL_PCT / 100
        inside = any(b['low'] - tol <= price <= b['high'] + tol for b in book)
        if inside:
            pass        # قیمت داخل یکی از زون‌هاست؛ سطحِ «پیدا نشد» معنی ندارد (رویداد جداگانه ثبت می‌شود)
        elif not any(b['role'] == 'RES' for b in book):
            self._warn(symbol, 'nores', f"قیمت ({_fmt(price)}) بالاتر از همه‌ی سطوح است؛ مقاومتی نیست. سطوح را به‌روز کن", now_ms)
        if inside:
            pass
        elif not any(b['role'] == 'SUP' for b in book):
            self._warn(symbol, 'nosup', f"قیمت ({_fmt(price)}) پایین‌تر از همه‌ی سطوح است؛ حمایتی نیست. سطوح را به‌روز کن", now_ms)
        if self.levels_updated:
            ts = _parse_updated(self.levels_updated)
            if ts is not None:
                age_h = (now_ms / 1000 - ts) / 3600
                if age_h > self.STALE_LEVELS_HOURS:
                    self._warn(symbol, 'stale', f"سطوح {age_h:.0f} ساعت پیش به‌روز شده‌اند. لطفاً به‌روز کن", now_ms)

    # ==========================================================
    # رویدادها: لمس / شکست
    # ==========================================================
    def _is_blocked(self, symbol, z, now_ms):
        lst = [b for b in self.blocked.get(symbol, []) if b[2] > now_ms]
        self.blocked[symbol] = lst
        tol = z['high'] * 0.001
        return any(not (z['high'] < b[0] - tol or z['low'] > b[1] + tol) for b in lst)

    def _block(self, symbol, z, now_ms, hours=None):
        h = self.ZONE_COOLDOWN_H if hours is None else hours
        self.blocked.setdefault(symbol, []).append((z['low'], z['high'], now_ms + h * 3_600_000))

    def _detect_events(self, symbol, prev, c5, price, now_ms):
        """هر سطحی از اسکن قبلی که تا الان لمس/رد شده (قبلش از سمت درست آمده بوده)."""
        pp = prev['price']
        candles = [c for c in c5 if c[1] > prev['ms']]
        active = self.setups.get(symbol, [])
        found = []
        for lv in prev['levels']:
            if self._is_blocked(symbol, lv, now_ms):
                continue
            tol = lv['high'] * 0.001
            if any(not (lv['high'] < s['zone']['low'] - tol or lv['low'] > s['zone']['high'] + tol) for s in active):
                continue
            if pp < lv['low']:
                role = 'RES'
            elif pp > lv['high']:
                role = 'SUP'
            else:
                continue
            ev = None
            for (t, cm, o, h, l, c) in candles:
                if (role == 'RES' and h >= lv['low']) or (role == 'SUP' and l <= lv['high']):
                    ev = t
                    break
            if ev is None and ((role == 'RES' and price >= lv['low']) or (role == 'SUP' and price <= lv['high'])):
                ev = now_ms
            if ev is not None:
                found.append((lv, role, ev))
        found.sort(key=lambda x: x[2])
        return found

    @staticmethod
    def _zs(z):
        return f"{_fmt(z['low'])}–{_fmt(z['high'])}"

    @staticmethod
    def _beyond(role, z, close):
        return (role == 'RES' and close > z['high']) or (role == 'SUP' and close < z['low'])

    def _is_break(self, role, z, c, atr15):
        """شکست واقعی در ۱۵دقیقه: کلوز بیرون لبه‌ی دور زون با فاصله + بدنه‌ی قاطع در جهت شکست."""
        _, _, o, h, l, cl = c
        rng = max(h - l, 1e-12)
        if abs(cl - o) < self.BREAK_MIN_BODY_RATIO * rng:
            return False
        margin = self.BREAK_MARGIN_ATR15 * atr15
        if role == 'RES':
            return cl > z['high'] + margin and cl > o
        return cl < z['low'] - margin and cl < o

    def _side_from_history(self, z, price, c5, c15):
        """قیمت داخل زون است: از کدام سمت آمده؟ آخرین کلوزِ بیرون زون."""
        for series in (c5, c15):
            for c in reversed(series):
                if c[5] < z['low']:
                    return 'RES'
                if c[5] > z['high']:
                    return 'SUP'
        return 'RES' if price < (z['low'] + z['high']) / 2 else 'SUP'

    def _fresh_approach(self, lv, role, c15, atr15, ev_ms, price):
        """لمس معتبر = قیمت از دور آمده؛ نه اینکه ساعت‌ها کنار سطح چرخیده باشد."""
        if not self.APPROACH_FILTER:
            return True, "فیلتر خاموش است"
        prior = [c for c in c15 if c[1] <= ev_ms][-self.APPROACH_LOOKBACK_C15:]
        if len(prior) < self.APPROACH_CLEAR_C15:
            return True, "دیتا کافی نیست؛ بدون فیلتر"
        tol = price * 0.0003
        clear = prior[-self.APPROACH_CLEAR_C15:]
        if role == 'RES':
            touched = any(c[3] >= lv['low'] - tol for c in clear)
            far = lv['low'] - min(c[4] for c in prior)
        else:
            touched = any(c[4] <= lv['high'] + tol for c in clear)
            far = max(c[3] for c in prior) - lv['high']
        if touched:
            return False, f"قیمت در {self.APPROACH_CLEAR_C15 * 15} دقیقه‌ی اخیر کنار سطح بوده"
        if atr15 and far < self.APPROACH_MIN_DIST_ATR15 * atr15:
            return False, f"دورترین فاصله‌ی قیمت از سطح فقط {far / atr15:.2f} ATR(15m) بوده"
        return True, "ok"

    def _new_setup(self, symbol, lv, role, ev_ms, price, now_ms, c15, atr15, fresh_ok, fresh_why, origin):
        """فقط ثبت رویداد؛ تا بسته‌شدن کندل ۱ساعته هیچ تصمیمی گرفته نمی‌شود."""
        z = {'low': lv['low'], 'high': lv['high']}
        st = {'state': 'WAIT_1H', 'role': role, 'orig_role': role, 'zone': z, 'event_ms': ev_ms, 'kind': None,
              'since_ms': ev_ms, 'checked_ms': ev_ms, 'h1_checked_ms': 0, 'h1_n': 0, 'h1_close_ms': 0,
              'c15_from': 0, 'c15_checked_ms': 0, 'fresh_ok': fresh_ok, 'fresh_why': fresh_why,
              'h1_txt': '—', 'c15_txt': '—'}
        fa = 'مقاومت' if role == 'RES' else 'حمایت'
        _log(f"🎯 [{TAG}][{symbol}] {origin}: {fa} {self._zs(z)} | قیمت {_fmt(price)} | ثبت شد؛ منتظر بسته‌شدن کندل ۱ساعته")
        return st

    # ==========================================================
    # کندل تأیید ۵دقیقه
    # ==========================================================
    def _eval_confirm(self, role, z, c, prev, atr5, relvol):
        """None اگر دروازه رد شد؛ وگرنه {'score','flags',...}.
        دروازه: رنج کندل کافی، سایه به زون برسد، کلوز بیرون زون (در جهت ستاپ)، جهت کندل درست.
        امتیاز (حداکثر ۸): پین‌بار ۲، انگالف ۲، بدنه‌ی قوی ۱، کلوز در انتهای کندل ۱، پولبک کم‌عمق ۱، حجم بالا ۱."""
        _, _, o, h, l, cl = c
        rng = max(h - l, 1e-12)
        if rng < self.MIN_RANGE_ATR5 * atr5:
            return None
        body = abs(cl - o)
        tol = self.TOUCH_TOL_ATR5 * atr5
        if role == 'RES':
            if not (h >= z['low'] - tol and cl < z['low'] and cl < o):
                return None
            wick = h - max(o, cl)
            close_ext = (cl - l) / rng
            engulf = bool(prev and prev[5] > prev[2] and o >= prev[5] and cl <= prev[2] and body >= abs(prev[5] - prev[2]))
            shallow = h <= z['high'] + self.SHALLOW_ATR5 * atr5
            pen = h - z['low']
        else:
            if not (l <= z['high'] + tol and cl > z['high'] and cl > o):
                return None
            wick = min(o, cl) - l
            close_ext = (h - cl) / rng
            engulf = bool(prev and prev[5] < prev[2] and o <= prev[5] and cl >= prev[2] and body >= abs(prev[5] - prev[2]))
            shallow = l >= z['low'] - self.SHALLOW_ATR5 * atr5
            pen = z['high'] - l
        flags = {
            'pin': wick / rng >= self.PIN_WICK_RATIO,
            'engulf': engulf,
            'body': body / rng >= self.STRONG_BODY_RATIO,
            'close': close_ext <= self.CLOSE_EXTREME_RATIO,
            'shallow': shallow,
            'vol': relvol is not None and relvol >= self.VOL_SPIKE_RATIO,
        }
        score = 2 * flags['pin'] + 2 * flags['engulf'] + flags['body'] + flags['close'] + flags['shallow'] + flags['vol']
        return {'score': int(score), 'flags': flags, 'pen': pen, 'wick': wick / rng, 'body': body / rng, 'relvol': relvol}

    def _relvol(self, c5, i, v5):
        cur = v5.get(c5[i][0])
        prior = [v5.get(p[0]) for p in c5[max(0, i - self.VOL_LOOKBACK):i]]
        prior = [v for v in prior if v is not None and v > 0]
        if cur is None or len(prior) < 5:
            return None
        return cur / (sum(prior) / len(prior))

    def _eval_rejection_h1(self, role, z, c, prev, atr1h, relvol):
        """امتیازدهی کندل دوم ۱ساعته با همان وزن‌ها/نسبت‌های تأیید ۵دقیقه؛ بدون الزام لمس مجدد زون."""
        _, _, o, h, l, cl = c
        rng = max(h - l, 1e-12)
        if not atr1h or rng < self.MIN_RANGE_ATR5 * atr1h:
            return None
        body = abs(cl - o)
        if role == 'RES':
            if not (cl < z['low'] and cl < o): return None
            wick = h - max(o, cl)
            close_ext = (cl - l) / rng
            engulf = bool(prev and prev[5] > prev[2] and o >= prev[5] and cl <= prev[2] and body >= abs(prev[5] - prev[2]))
            shallow = h <= z['high'] + self.SHALLOW_ATR5 * atr1h
            pen = h - z['low']
        else:
            if not (cl > z['high'] and cl > o): return None
            wick = min(o, cl) - l
            close_ext = (h - cl) / rng
            engulf = bool(prev and prev[5] < prev[2] and o <= prev[5] and cl >= prev[2] and body >= abs(prev[5] - prev[2]))
            shallow = l >= z['low'] - self.SHALLOW_ATR5 * atr1h
            pen = z['high'] - l
        flags = {'pin': wick / rng >= self.PIN_WICK_RATIO, 'engulf': engulf,
                 'body': body / rng >= self.STRONG_BODY_RATIO,
                 'close': close_ext <= self.CLOSE_EXTREME_RATIO, 'shallow': shallow,
                 'vol': relvol is not None and relvol >= self.VOL_SPIKE_RATIO}
        score = 2 * flags['pin'] + 2 * flags['engulf'] + flags['body'] + flags['close'] + flags['shallow'] + flags['vol']
        return {'score': int(score), 'flags': flags, 'pen': pen, 'wick': wick / rng, 'body': body / rng, 'relvol': relvol}

    def _relvol_h1(self, c1, i, v1):
        cur = v1.get(c1[i][0])
        prior = [v1.get(p[0]) for p in c1[max(0, i - self.VOL_LOOKBACK):i]]
        prior = [v for v in prior if v is not None and v > 0]
        if cur is None or len(prior) < 5: return None
        return cur / (sum(prior) / len(prior))

    # ==========================================================
    # ماشین حالت: WAIT_15M -> ARMED -> سیگنال
    # ==========================================================
    def _classify_1h(self, role, z, c, atr1h):
        """نتیجه‌ی یک کندل ۱ساعته‌ی بسته‌شده نسبت به زون: BREAK / FAKE / REJECT / INSIDE / NONE."""
        _, _, o, h, l, cl = c
        m = self.BREAK_MARGIN_ATR1H * atr1h
        p = self.FAKE_PIERCE_ATR1H * atr1h
        tol = self.TOUCH_TOL_ATR1H * atr1h
        if role == 'RES':
            if cl > z['high'] + m:
                return 'BREAK'
            if h > z['high'] + p and cl <= z['high']:
                return 'FAKE'
            if h >= z['low'] - tol and cl < z['low']:
                return 'REJECT'
        else:
            if cl < z['low'] - m:
                return 'BREAK'
            if l < z['low'] - p and cl >= z['low']:
                return 'FAKE'
            if l <= z['high'] + tol and cl > z['high']:
                return 'REJECT'
        if z['low'] <= cl <= z['high']:
            return 'INSIDE'
        return 'NONE'

    def _confirm15(self, kind, orig_role, z, c, atr15):
        """تأیید ۱۵دقیقه.
        BREAK: کندل شکست قاطع (کلوز بیرون لبه‌ی دور زون با فاصله + بدنه‌ی قوی).
        FAKE/REJECT: کندل ۱۵دقیقه‌ای که کلوزش به سمت معامله از زون بیرون آمده و جهتش درست است،
                     و یا سایه‌اش از لبه‌ی دور زون رد شده (فیک‌بریک ۱۵دقیقه‌ای) یا بدنه‌ی قاطع دارد."""
        if kind == 'BREAK':
            return self._is_break(orig_role, z, c, atr15)
        _, _, o, h, l, cl = c
        rng = max(h - l, 1e-12)
        body = abs(cl - o)
        m = self.REJECT15_MARGIN_ATR15 * atr15
        if orig_role == 'RES':
            if not (cl < z['low'] - m and cl < o):
                return False
            swept = h > z['high']
        else:
            if not (cl > z['high'] + m and cl > o):
                return False
            swept = l < z['low']
        return swept or body >= self.BREAK_MIN_BODY_RATIO * rng

    def _step_wait_1h(self, symbol, st, h1c, atr1h, now_ms):
        """منتظر بسته‌شدن کندل ۱ساعته‌ی بعد از لمس؛ بریک/فیک‌بریک → WAIT_15M، وگرنه صبر یا حذف."""
        z = st['zone']
        for c in h1c:
            if c[1] <= st['event_ms'] or c[1] <= st['h1_checked_ms']:
                continue
            st['h1_checked_ms'] = c[1]
            res = self._classify_1h(st['role'], z, c, atr1h)
            ctxt = f"کندل ۱ساعته {_ts(c[0])} UTC ({_tsi(c[0])} ایران) O{_fmt(c[2])} H{_fmt(c[3])} L{_fmt(c[4])} C{_fmt(c[5])}"
            first_reject = ((st['role'] == 'RES' and c[5] < z['low'] and c[5] < c[2]) or
                            (st['role'] == 'SUP' and c[5] > z['high'] and c[5] > c[2]))
            if res in ('FAKE', 'REJECT') and first_reject:
                rng1 = max(c[3] - c[4], 1e-12)
                h1q = ((c[3] - max(c[2], c[5])) / rng1 if st['role'] == 'RES'
                       else (min(c[2], c[5]) - c[4]) / rng1)
                st.update(state='WAIT_REJECT_2', kind='REJECT', h1_close_ms=c[1],
                          first_reject_ms=c[1], since_ms=c[1], checked_ms=c[1], h1_q=h1q,
                          h1_txt=f"{ctxt} → کندل اول ریجکشن")
                _log(f"🪤 [{TAG}][{symbol}] کندل اول ریجکشن تأیید شد | {ctxt} | زون {self._zs(z)} | منتظر بسته‌شدن کندل ۱ساعته‌ی دوم")
                return
            go = res in ('BREAK', 'FAKE') or (res == 'REJECT' and self.ALLOW_PLAIN_REJECT)
            if not go:
                st['h1_n'] += 1
                _log(f"⏳ [{TAG}][{symbol}] {ctxt} | زون {self._zs(z)}: {_H1_TXT[res]} → سیگنالی ساخته نمی‌شود "
                     f"({st['h1_n']}/{self.MAX_1H_UNRESOLVED}؛ منتظر کندل ۱ساعته‌ی بعدی)")
                if st['h1_n'] >= self.MAX_1H_UNRESOLVED:
                    _log(f"⌛ [{TAG}][{symbol}] ستاپ زون {self._zs(z)} بدون بریک/فیک‌بریک ۱ساعته حذف شد")
                    self._block(symbol, z, now_ms, self.SKIP_BLOCK_H)
                    st['state'] = 'DEAD'
                    return
                continue
            if res == 'REJECT' and not st.get('fresh_ok', True):
                _log(f"🚫 [{TAG}][{symbol}] رد شدن ساده از زون {self._zs(z)} نادیده گرفته شد: {st['fresh_why']}")
                self._block(symbol, z, now_ms, self.SKIP_BLOCK_H)
                st['state'] = 'DEAD'
                return
            st['h1_txt'] = f"{ctxt} → {_H1_TXT[res]}"
            rng1 = max(c[3] - c[4], 1e-12)
            if res == 'BREAK':
                st['h1_q'] = abs(c[5] - c[2]) / rng1
            elif st['orig_role'] == 'RES':
                st['h1_q'] = (c[3] - max(c[2], c[5])) / rng1
            else:
                st['h1_q'] = (min(c[2], c[5]) - c[4]) / rng1
            if res == 'BREAK':
                st['role'] = 'SUP' if st['orig_role'] == 'RES' else 'RES'
            st.update(state='WAIT_15M', kind=res, h1_close_ms=c[1], since_ms=c[1], checked_ms=c[1],
                      c15_from=c[1] - 15 * 60_000, c15_checked_ms=0)
            fa = 'مقاومت' if st['orig_role'] == 'RES' else 'حمایت'
            extra = (f" | زون الان {'مقاومت' if st['role'] == 'RES' else 'حمایت'} است (منتظر پولبک)" if res == 'BREAK'
                     else " | منتظر رد شدن و برگشت از زون")
            _log(f"{'💥' if res == 'BREAK' else '🪤'} [{TAG}][{symbol}] {st['h1_txt']} | {fa} {self._zs(z)}{extra} | "
                 f"الان آخرین کندل ۱۵دقیقه‌ی همان ساعت بررسی می‌شود")
            return

    def _step_wait_15m(self, symbol, st, c15, atr15, now_ms):
        """اول آخرین کندل ۱۵دقیقه‌ی همان ساعت (که با کندل ۱ساعته بسته شد)، اگر تأیید نکرد کندل‌های ۱۵دقیقه‌ی بعدی."""
        z = st['zone']
        for c in c15:
            if c[0] < st['c15_from'] or c[1] <= st['c15_checked_ms']:
                continue
            st['c15_checked_ms'] = c[1]
            if self._confirm15(st['kind'], st['orig_role'], z, c, atr15):
                which = "آخرین ۱۵دقیقه‌ی همان ساعت" if c[0] == st['c15_from'] else "کندل ۱۵دقیقه‌ی بعدی"
                st.update(state='ARMED', since_ms=c[1], checked_ms=c[1],
                          c15_txt=f"{which}: {_ts(c[0])} UTC ({_tsi(c[0])} ایران) O{_fmt(c[2])} H{_fmt(c[3])} L{_fmt(c[4])} C{_fmt(c[5])}")
                _log(f"✅ [{TAG}][{symbol}] تأیید ۱۵دقیقه ({_KIND_TXT[st['kind']]}) | {st['c15_txt']} | زون {self._zs(z)} | "
                     f"منتظر کندل تأیید ۵دقیقه")
                return
            if st['kind'] in ('FAKE', 'REJECT') and self._beyond(st['orig_role'], z, c[5]):
                _log(f"❎ [{TAG}][{symbol}] {_KIND_TXT[st['kind']]} روی زون {self._zs(z)} شکست خورد: کلوز ۱۵دقیقه ({_fmt(c[5])}) دوباره از لبه‌ی دور زون رد شد؛ ستاپ باطل شد")
                st['state'] = 'DEAD'
                return
            if c[0] == st['c15_from']:
                _log(f"⏳ [{TAG}][{symbol}] آخرین ۱۵دقیقه‌ی ساعت تأیید نکرد (C{_fmt(c[5])}) | زون {self._zs(z)} | منتظر بسته‌شدن کندل ۱۵دقیقه‌ی بعدی")
        if st['state'] == 'WAIT_15M' and now_ms - st['h1_close_ms'] > self.WAIT_15M_MAX_MIN * 60_000:
            _log(f"⌛ [{TAG}][{symbol}] ستاپ {st['kind']} روی زون {self._zs(z)}: تأیید ۱۵دقیقه در {self.WAIT_15M_MAX_MIN} دقیقه نیامد؛ حذف شد")
            self._block(symbol, z, now_ms, self.SKIP_BLOCK_H)
            st['state'] = 'DEAD'

    # ==========================================================
    # ماشین حالت: WAIT_1H -> WAIT_15M -> ARMED -> سیگنال
    # ==========================================================
    def _advance(self, symbol, st, trend, price, h1c, c15, c5, v5, v1h, atr5, atr15, atr1h, targets, now_ms):
        z = st['zone']

        if st['state'] == 'WAIT_1H':
            self._step_wait_1h(symbol, st, h1c, atr1h, now_ms)
        if st['state'] == 'WAIT_REJECT_2':
            second = next(((i, c) for i, c in enumerate(h1c) if c[1] > st['first_reject_ms']), None)
            if second is None:
                return None
            i, trig = second
            ev = self._eval_rejection_h1(st['role'], z, trig, h1c[i - 1] if i > 0 else None,
                                         atr1h, self._relvol_h1(h1c, i, v1h))
            if ev is None or ev['score'] < self.MIN_CONFIRM_SCORE:
                score_txt = 'شرایط جهت/کلوز/رنج را نداشت' if ev is None else f"امتیاز {ev['score']}/۸؛ حداقل {self.MIN_CONFIRM_SCORE}"
                _log(f"❎ [{TAG}][{symbol}] کندل دوم ۱ساعته ریجکشن تأیید نشد ({score_txt})؛ ستاپ حذف شد")
                self._block(symbol, z, now_ms, self.SKIP_BLOCK_H)
                st['state'] = 'DEAD'
                return None
            ev['path'] = 'H1_REJECTION'
            direction = 'SHORT' if st['role'] == 'RES' else 'LONG'
            counter = (direction == 'SHORT' and trend != 'DOWNTREND') or (direction == 'LONG' and trend != 'UPTREND')
            entry = trig[5]
            if now_ms - self.last_signal_ms.get(symbol, 0) < self.SIGNAL_COOLDOWN_MIN * 60_000:
                _log(f"⏸️ [{TAG}][{symbol}] تأیید ریجکشن دیده شد ولی کول‌داون سیگنال فعال است")
                return None
            trade = self._build_trade(symbol, direction, entry, z, trig, atr5, atr15, targets)
            if trade is None:
                st['state'] = 'DEAD'; return None
            grade = self._grade(st, ev, counter, trade, atr15)
            g, gpts, _ = grade
            flags_txt = "+".join(k for k, v in ev['flags'].items() if v) or "—"
            self.last_signal_ms[symbol] = now_ms; self.seq += 1; sid = self.seq
            rv = f"{ev['relvol']:.2f}x" if ev['relvol'] is not None else "—"
            _, _, to, th, tl, tc = trig
            _log(f"🏆 [{TAG}][{symbol}] {direction} Entry Triggered! #{sid} (ریجکشن دو کندل ۱ساعته) | "
                 f"کندل دوم {_ts(trig[0])} UTC ({_tsi(trig[0])} ایران): O{_fmt(to)} H{_fmt(th)} L{_fmt(tl)} C{_fmt(tc)} | "
                 f"امتیاز {ev['score']}/۸ [{flags_txt}] | حجم {rv} | رتبه {g} ({gpts}/{self.GRADE_MAX}) | زون {self._zs(z)}")
            self.send_signal(symbol, direction, entry, trade, counter, trend, ev, grade)
            self._track_add(sid, symbol, direction, entry, trade, trig[1], now_ms, counter, ev, g, 'REJECT')
            self._block(symbol, z, now_ms); st['state'] = 'DEAD'; return True
            return None
        if st['state'] == 'WAIT_15M':
            self._step_wait_15m(symbol, st, c15, atr15, now_ms)
        if st['state'] != 'ARMED':
            return None

        # ---- کلوز ۱ساعته‌ی بعدی علیه ستاپ: ساختار خراب شد ----
        for c in h1c:
            if c[1] > st['h1_close_ms'] and self._beyond(st['role'], z, c[5]):
                _log(f"❎ [{TAG}][{symbol}] کلوز ۱ساعته ({_fmt(c[5])}) علیه ستاپ {st['kind']} روی زون {self._zs(z)} بسته شد؛ ستاپ باطل شد")
                st['state'] = 'DEAD'
                return None

        # ---- انقضا ----
        hours = self.RETEST_EXPIRE_H if st['kind'] == 'BREAK' else self.REJECT_EXPIRE_H
        if now_ms - st['since_ms'] > hours * 3_600_000:
            _log(f"⌛ [{TAG}][{symbol}] ستاپ {st['kind']} روی زون {self._zs(z)} بدون سیگنال منقضی شد")
            self._block(symbol, z, now_ms)
            st['state'] = 'DEAD'
            return None

        # ---- پولبک عمیق: کلوز ۱۵دقیقه داخل زون که از وسط زون گذشته → ستاپ می‌ماند ولی سیگنال متوقف می‌شود،
        #      تا یک کندل ۱۵دقیقه‌ی بعدی دوباره بیرون زون (سمت معامله) ببندد ----
        mid = (z['low'] + z['high']) / 2
        for c in c15:
            if c[1] <= max(st['since_ms'], st.get('deep_checked_ms', 0)):
                continue
            st['deep_checked_ms'] = c[1]
            if st['role'] == 'RES':
                deep, back = c[5] > mid, c[5] < z['low']
            else:
                deep, back = c[5] < mid, c[5] > z['high']
            if deep and not st.get('paused'):
                st['paused'] = True
                _log(f"⏸️ [{TAG}][{symbol}] کلوز ۱۵دقیقه ({_fmt(c[5])}) داخل زون {self._zs(z)} از وسط زون گذشت؛ پولبک عمیق است | "
                     f"سیگنال متوقف تا کندل ۱۵دقیقه‌ی بعدی دوباره بیرون زون ببندد")
            elif back and st.get('paused'):
                st['paused'] = False
                st['checked_ms'] = max(st['checked_ms'], c[1])
                _log(f"▶️ [{TAG}][{symbol}] کلوز ۱۵دقیقه ({_fmt(c[5])}) دوباره بیرون زون {self._zs(z)} بسته شد؛ منتظر کندل تأیید ۵دقیقه")
        if st.get('paused'):
            if c5:
                st['checked_ms'] = max(st['checked_ms'], c5[-1][1])      # کندل‌های ۵دقیقه‌ی دوره‌ی توقف نادیده گرفته شوند
            return None

        # ---- کندل تأیید ۵دقیقه ----
        best = None
        last_cm = st['checked_ms']
        for i, c in enumerate(c5):
            if c[1] <= max(st['since_ms'], st['checked_ms']):
                continue
            last_cm = max(last_cm, c[1])
            ev = self._eval_confirm(st['role'], z, c, c5[i - 1] if i > 0 else None, atr5, self._relvol(c5, i, v5))
            if ev is None:
                continue
            if ev['score'] >= self.MIN_CONFIRM_SCORE:
                best = (c, ev)
            else:
                _log(f"➖ [{TAG}][{symbol}] کندل ۵دقیقه {_ts(c[0])} UTC ({_tsi(c[0])} ایران) به زون {self._zs(z)} رسید ولی تأیید ضعیف بود "
                     f"(امتیاز {ev['score']} از ۸؛ حداقل {self.MIN_CONFIRM_SCORE})")
        st['checked_ms'] = last_cm
        if not best:
            return None
        trig, ev = best

        direction = 'SHORT' if st['role'] == 'RES' else 'LONG'
        counter = (direction == 'SHORT' and trend != 'DOWNTREND') or (direction == 'LONG' and trend != 'UPTREND')
        entry = trig[5]
        if atr5 and abs(price - entry) > self.MAX_DRIFT_ATR5 * atr5:
            _log(f"⏭️ [{TAG}][{symbol}] تأیید {direction} دیده شد ولی قیمت از ورود ({_fmt(entry)}) دور شده ({_fmt(price)})؛ فرصت از دست رفت")
            return None
        if now_ms - self.last_signal_ms.get(symbol, 0) < self.SIGNAL_COOLDOWN_MIN * 60_000:
            _log(f"⏸️ [{TAG}][{symbol}] تأیید {direction} دیده شد ولی کمتر از {self.SIGNAL_COOLDOWN_MIN} دقیقه از سیگنال قبلی گذشته")
            return None

        trade = self._build_trade(symbol, direction, entry, z, trig, atr5, atr15, targets)
        if trade is None:
            return None
        grade = self._grade(st, ev, counter, trade, atr15)
        g, gpts, gparts = grade
        gtxt = f"رتبه {g} ({gpts}/{self.GRADE_MAX}: " + " ".join(f"{k}{v}" for k, v in gparts.items()) + ")"

        self.last_signal_ms[symbol] = now_ms
        self.seq += 1
        sid = self.seq
        flags_txt = "+".join(k for k, v in ev['flags'].items() if v) or "—"
        ctag = ' ⚠️ برخلاف روند ۴ساعته' if counter else ''
        _, _, to, th, tl, tc = trig
        kind_t = _KIND_TXT.get(st['kind'], st['kind'])
        rv = f"{ev['relvol']:.2f}x" if ev['relvol'] is not None else "—"
        _log(f"🏆 [{TAG}][{symbol}] {direction} Entry Triggered! #{sid} ({kind_t}){ctag} | تأیید ۱ساعته: {st.get('h1_txt', '—')} | تأیید ۱۵دقیقه: {st.get('c15_txt', '—')} | "
             f"کندل ۵دقیقه {_ts(trig[0])} UTC ({_tsi(trig[0])} ایران): O{_fmt(to)} H{_fmt(th)} L{_fmt(tl)} C{_fmt(tc)} | "
             f"امتیاز {ev['score']}/۸ [{flags_txt}] | حجم {rv} | {gtxt} | زون {self._zs(z)}")
        _log(f"📒 JOURNAL | #{sid} | {symbol} | {direction} | {st['kind']} | امتیاز {ev['score']}/۸ [{flags_txt}] | {gtxt} | حجم {rv} | "
             f"سایه {ev['wick'] * 100:.0f}% بدنه {ev['body'] * 100:.0f}% | زون {self._zs(z)} | ورود {_fmt(entry)} SL {_fmt(trade['sl'])} "
             f"TP1 {_fmt(trade['tp1'])} TP2 {_fmt(trade['tp2']) if trade['tp2'] else '—'} | "
             f"ریسک {trade['risk'] / entry * 100:.2f}% = {trade['risk'] / atr15:.2f} ATR(15m) | {trade['room_txt']} | "
             f"روند {trend}{' (ضدروند)' if counter else ''} | {_ts(now_ms)} UTC")
        self.send_signal(symbol, direction, entry, trade, counter, trend, ev, grade)
        self._track_add(sid, symbol, direction, entry, trade, trig[1], now_ms, counter, ev, g, st['kind'])
        self._block(symbol, z, now_ms)
        st['state'] = 'DEAD'
        return True

    # ==========================================================
    # رتبه‌بندی سیگنال
    # ==========================================================
    def _grade(self, st, ev, counter, trade, atr15):
        """امتیاز از ۱۲: نوع ستاپ (بریک ۲، فیک‌بریک ۰)، کندل ۵دقیقه تا ۴ (۳→۱، ۴→۲، ۵→۳، ≥۶→۴)، هم‌جهت با روند ۲، TP1 کامل ۱.۵R ۱،
        وجود TP2 ۱، ریسک مناسب ۱، کندل ۱ساعته‌ی قوی ۱. A فقط وقتی که امتیاز کندل ≥۴ باشد."""
        sc = ev['score']
        parts = {
            'کندل': 4 if sc >= 6 else (3 if sc == 5 else (2 if sc == 4 else 1)),
            'روند': 0 if counter else 2,
            'TP1‌کامل': 1 if trade['r_tp1'] >= self.RR1 - 1e-6 else 0,
            'TP2': 1 if trade['tp2'] else 0,
            'ریسک': 1 if atr15 and trade['risk'] <= self.GOOD_RISK_ATR15 * atr15 else 0,
            'کندل۱ساعته': 1 if st.get('h1_q', 0) >= self.GOOD_H1_Q else 0,
            'نوع': self.BREAK_KIND_POINTS if st.get('kind') == 'BREAK' else 0,
        }
        pts = sum(parts.values())
        if pts >= self.GRADE_A_MIN and sc >= 4:
            g = 'A'
        elif pts >= self.GRADE_B_MIN and sc >= 4:
            g = 'B'
        else:
            g = 'C'
        return g, pts, parts

    # ==========================================================
    # حد ضرر / هدف
    # ==========================================================
    def _build_trade(self, symbol, direction, entry, z, trig, atr5, atr15, targets):
        buf = self.SL_ATR5_BUFFER * atr5
        sl = (max(z['high'], trig[3]) + buf) if direction == 'SHORT' else (min(z['low'], trig[4]) - buf)
        risk = abs(entry - sl)
        if atr15:
            if risk > self.MAX_RISK_ATR15 * atr15:
                _log(f"🚫 [{TAG}][{symbol}] {direction} روی {self._zs(z)} رد شد: ریسک {risk / atr15:.2f} ATR(15m) از سقف {self.MAX_RISK_ATR15} بیشتر است")
                return None
            if risk < self.MIN_RISK_ATR15 * atr15:
                risk = self.MIN_RISK_ATR15 * atr15
                sl = entry + risk if direction == 'SHORT' else entry - risk
        if risk <= 0:
            return None

        # نزدیک‌ترین سطوح در جهت معامله (لبه‌ی نزدیک به قیمت)
        if direction == 'SHORT':
            edges = sorted({b['high'] for b in targets if b['high'] < entry - 1e-9 and b['mid'] < z['low']}, reverse=True)
            dists = [entry - e for e in edges]
        else:
            edges = sorted({b['low'] for b in targets if b['low'] > entry + 1e-9 and b['mid'] > z['high']})
            dists = [e - entry for e in edges]

        d1 = self.RR1 * risk
        tp1_dist, tp2_edge = d1, 0
        room_txt = "سطحی در مسیر نیست"
        if dists:
            room_txt = f"نزدیک‌ترین سطح مسیر {dists[0] / risk:.2f}R ({_fmt(edges[0])})"
            if self.MIN_ROOM_R and dists[0] < self.MIN_ROOM_R * risk:
                _log(f"🚫 [{TAG}][{symbol}] {direction} روی {self._zs(z)} رد شد: سطح مسیر فقط {dists[0] / risk:.2f}R آن‌طرف‌تر است "
                     f"({_fmt(edges[0])}؛ حداقل {self.MIN_ROOM_R}R)")
                return None
            if dists[0] < d1:
                tp1_dist = dists[0]                      # TP1 قبل از مانع
                tp2_edge = edges[1] if len(edges) > 1 else 0
            else:
                tp2_edge = edges[0]
        tp1 = entry - tp1_dist if direction == 'SHORT' else entry + tp1_dist
        return {'sl': sl, 'tp1': tp1, 'tp2': tp2_edge, 'risk': risk, 'r_tp1': tp1_dist / risk, 'room_txt': room_txt}

    def send_signal(self, symbol, direction, entry, trade, counter=False, trend='', ev=None, grade=None):
        base = 'SELL' if direction == 'SHORT' else 'BUY'
        gmark = {'A': '🟢', 'B': '🟡', 'C': '🔴'}
        gt = ''
        if grade and self.GRADE_IN_TYPE:
            gt = f" | {gmark.get(grade[0], '')} {grade[0]} ({grade[1]}/{self.GRADE_MAX})" + (f" | کندل {ev['score']}/8" if ev else '')
        typ = base + gt + (' ⚠️ برخلاف روند ۴ساعته' if (counter and self.COUNTER_TREND_NOTE_IN_TYPE) else '')
        note = (f"⚠️ برخلاف روند ۴ساعته ({'نزولی' if trend == 'DOWNTREND' else 'صعودی'}، EMA200) — تصمیم با خودت" if counter else '')
        signal = {
            'symbol': symbol, 'type': typ, 'direction': direction, 'entry_price': entry,
            'stop_loss': round(trade['sl'], 4), 'take_profit_1': round(trade['tp1'], 4),
            'take_profit_2': round(trade['tp2'], 4) if trade['tp2'] else 0, 'take_profit_3': 0,
            'strategy': (f'{TAG}_1H_rejection_2candles' if ev and ev.get('path') == 'H1_REJECTION' else f'{TAG}_1H_levels_15m_5m') + (' | ⚠️ برخلاف روند' if counter else ''),
            'note': note, 'counter_trend': counter, 'confirm_score': ev['score'] if ev else 0,
            'grade': grade[0] if grade else '', 'grade_points': grade[1] if grade else 0,
        }
        _log(f"📤 [{TAG}][{symbol}] SIGNAL {typ} | Entry {_fmt(entry)} | SL {_fmt(trade['sl'])} | TP1 {_fmt(trade['tp1'])} ({trade['r_tp1']:.2f}R) | "
             f"TP2 {_fmt(trade['tp2']) if trade['tp2'] else '—'}")
        if not self.telegram_bot:
            _log(f"⚠️ [{TAG}][{symbol}] telegram_bot تنظیم نشده؛ سیگنال ارسال نشد")
            return signal
        task = asyncio.create_task(self.telegram_bot.send_signal(signal))
        task.add_done_callback(self._on_send_done)
        return signal

    @staticmethod
    def _on_send_done(task):
        try:
            exc = task.exception()
        except asyncio.CancelledError:
            return
        _log(f"❌ ارسال سیگنال به تلگرام شکست خورد: {exc!r}" if exc else "✅ سیگنال به تلگرام فرستاده شد")

    # ==========================================================
    # ردیابی نتیجه‌ی سیگنال‌ها
    # ==========================================================
    def _track_add(self, sid, symbol, direction, entry, trade, start_ms, now_ms, counter, ev, grade='?', kind='?'):
        self.tracked.append({'id': sid, 'symbol': symbol, 'direction': direction, 'entry': entry, 'sl': trade['sl'],
                             'tp': trade['tp1'], 'risk': trade['risk'], 'r_tp': trade['r_tp1'], 'start_ms': start_ms,
                             'created_ms': now_ms, 'last_cm': start_ms, 'mfe': 0.0, 'mae': 0.0, 'status': 'OPEN',
                             'counter': counter, 'flags': [k for k, v in ev['flags'].items() if v], 'score': ev['score'], 'grade': grade, 'kind': kind})

    def _track_update(self, symbol, c5, now_ms):
        for t in self.tracked:
            if t['symbol'] != symbol or t['status'] != 'OPEN':
                continue
            for (ot, cm, o, h, l, c) in c5:
                if ot < t['start_ms'] or cm <= t['last_cm']:
                    continue
                t['last_cm'] = cm
                if t['direction'] == 'SHORT':
                    t['mfe'] = max(t['mfe'], (t['entry'] - l) / t['risk'])
                    t['mae'] = max(t['mae'], (h - t['entry']) / t['risk'])
                    hit_sl, hit_tp = h >= t['sl'], l <= t['tp']
                else:
                    t['mfe'] = max(t['mfe'], (h - t['entry']) / t['risk'])
                    t['mae'] = max(t['mae'], (t['entry'] - l) / t['risk'])
                    hit_sl, hit_tp = l <= t['sl'], h >= t['tp']
                if hit_sl or hit_tp:
                    self._track_close(t, 'SL' if hit_sl else 'TP1', cm, hit_sl and hit_tp)
                    break
            if t['status'] == 'OPEN' and now_ms - t['created_ms'] > self.TRACK_MAX_H * 3_600_000:
                self._track_close(t, 'OPEN-EXPIRED', now_ms, False)

    def _track_close(self, t, result, ms, ambiguous):
        t['status'] = result
        r = t['r_tp'] if result == 'TP1' else (-1.0 if result == 'SL' else 0.0)
        group = 'ضدروند' if t['counter'] else 'هم‌جهت'
        if result in ('TP1', 'SL'):
            for k in ('کل', group):
                s = self.stats[k]
                s['n'] += 1
                s['tp' if result == 'TP1' else 'sl'] += 1
                s['r'] += r
            gs = self.grade_stats.setdefault(t.get('grade', '?'), [0, 0, 0.0])
            gs[0] += 1
            gs[1] += 1 if result == 'TP1' else 0
            gs[2] += r
            ks = self.kind_stats.setdefault(t.get('kind', '?'), [0, 0, 0.0])
            ks[0] += 1
            ks[1] += 1 if result == 'TP1' else 0
            ks[2] += r
            for f in (t['flags'] or ['بدون‌الگو']):
                fs = self.flag_stats.setdefault(f, [0, 0])
                fs[0] += 1
                fs[1] += 1 if result == 'TP1' else 0
        _log(f"📒 RESULT | #{t['id']} | {t['symbol']} | {t['direction']}{' (ضدروند)' if t['counter'] else ''} | {result}"
             f"{' (هر دو در یک کندل؛ SL فرض شد)' if ambiguous else ''} | R={r:+.2f} | {t.get('kind', '?')} | رتبه {t.get('grade', '?')} | امتیاز {t['score']} [{'+'.join(t['flags']) or '—'}] | "
             f"بیشترین پیشروی {t['mfe']:.2f}R / برگشت {t['mae']:.2f}R | مدت {(ms - t['created_ms']) / 3_600_000:.1f}h | "
             f"ورود {_fmt(t['entry'])} SL {_fmt(t['sl'])} TP {_fmt(t['tp'])}")
        parts = [f"{k}: {s['n']} معامله، وین‌ریت {s['tp'] / s['n'] * 100:.0f}%، جمع R {s['r']:+.2f}" for k, s in self.stats.items() if s['n']]
        if parts:
            _log(f"📈 آمار | " + " | ".join(parts))
        if self.kind_stats:
            _log("📈 نوع ستاپ | " + " ، ".join(f"{k}: {v[1]}/{v[0]} TP (جمع R {v[2]:+.2f})" for k, v in sorted(self.kind_stats.items())))
        if self.grade_stats:
            _log("📈 رتبه‌ها | " + " ، ".join(f"{k}: {v[1]}/{v[0]} TP (جمع R {v[2]:+.2f})" for k, v in sorted(self.grade_stats.items())))
        if self.flag_stats:
            _log("📈 الگوها | " + " ، ".join(f"{f}: {v[1]}/{v[0]} TP" for f, v in self.flag_stats.items()))
        self.tracked = [x for x in self.tracked if x['status'] == 'OPEN']

    # ==========================================================
    # حلقه‌ی اصلی هر نماد
    # ==========================================================
    async def process_symbol(self, symbol):
        md = self.market_data
        h4 = await md.get_tf_data(symbol, "240")      # فقط EMA200 برای جهت روند
        h1 = await md.get_tf_data(symbol, "60")
        m15 = await md.get_tf_data(symbol, "15")
        m5 = await md.get_tf_data(symbol, "5")
        if not all([h4, h1, m15, m5]):
            _log(f"⚠️ [{TAG}] {symbol}: data missing (4H={bool(h4)}, 1H={bool(h1)}, 15m={bool(m15)}, 5m={bool(m5)})")
            return

        now_ms = self._now_ms()
        price = m5['price']
        trend = "UPTREND" if price > h4['ema_200'] else "DOWNTREND"
        atr5, atr15, atr1h = m5['atr'], m15['atr'], h1['atr']

        book = self._get_levels(symbol)
        self._pick_active(book, price)
        self._check_warnings(symbol, book, price, now_ms)

        h1c = _tail(h1, now_ms, 30)
        c15 = _tail(m15, now_ms, 60)
        c5 = _tail(m5, now_ms, 80)
        v5 = dict(zip(m5['times'], m5.get('volumes', [])))
        v1h = dict(zip(h1['times'], h1.get('volumes', [])))
        lst = self.setups.setdefault(symbol, [])
        open_n = lambda: len([x for x in lst if x['state'] != 'DEAD'])

        # --- رویدادهای جدید ---
        prev = self.prev_scan.get(symbol)
        if not prev:
            # دیپلوی/ری‌استارت/بازخوانی سطوح: اگر قیمت همین الان داخل یک زون است، همان لحظه به‌عنوان رویداد ثبت می‌شود
            # و منتظر بسته‌شدن کندل ۱ساعته می‌ماند (بقیه‌ی مراحل مثل لمس عادی).
            tol = price * self.START_INSIDE_TOL_PCT / 100
            for lv in book:
                if not (lv['low'] - tol <= price <= lv['high'] + tol):
                    continue
                if open_n() >= self.MAX_SETUPS:
                    break
                if any(not (lv['high'] < x['zone']['low'] - lv['high'] * 0.001 or lv['low'] > x['zone']['high'] + lv['high'] * 0.001)
                       for x in lst if x['state'] != 'DEAD'):
                    continue            # برای همین زون ستاپ باز داریم
                if self._is_blocked(symbol, lv, now_ms):
                    self._warn(symbol, ('blocked', round(lv['low'], 4)),
                               f"قیمت داخل زون {self._zs(lv)} است ولی این زون به‌خاطر کول‌داون (سیگنال/انقضای اخیر) موقتاً بلاک است", now_ms)
                    continue
                role = self._side_from_history(lv, price, c5, c15)
                lst.append(self._new_setup(symbol, lv, role, now_ms, price, now_ms, c15, atr15, True, 'ok',
                                           f"شروع/بازخوانی سطوح: قیمت داخل زون ۱ساعته است ({'از پایین' if role == 'RES' else 'از بالا'} آمده)"))
        else:
            logged = 0
            for lv, role, ev_ms in self._detect_events(symbol, prev, c5, price, now_ms):
                # «عبور»: قیمت اسکن قبلی یک طرف زون بود و الان کامل آن طرف دیگر است (حتی اگر زون فعال/نزدیک‌ترین نبود)
                passed = self._beyond(role, lv, price)
                if not lv.get('active') and not passed:
                    key = (symbol, round(lv['low'], 4))
                    if logged < 5 and self.log_only_until.get(key, 0) <= now_ms:
                        self.log_only_until[key] = now_ms + self.LOG_ONLY_COOLDOWN_H * 3_600_000
                        logged += 1
                        _log(f"📝 [{TAG}][{symbol}] سطح غیرفعال {'مقاومت' if role == 'RES' else 'حمایت'} {self._zs(lv)} در {_ts(ev_ms)} لمس شد | "
                             f"قیمت {_fmt(price)} (فقط ثبت)")
                    continue
                if open_n() >= self.MAX_SETUPS:
                    continue
                ok, why = self._fresh_approach(lv, role, c15, atr15, ev_ms, price)
                origin = (f"عبور/شکست احتمالی بین دو اسکن (قبلی {_fmt(prev['price'])} → الان {_fmt(price)})" if passed
                          else f"لمس سطح در {_ts(ev_ms)} UTC")
                lst.append(self._new_setup(symbol, lv, role, ev_ms, price, now_ms, c15, atr15, ok, why, origin))

        # --- پیشبرد ستاپ‌ها ---
        for st in lst:
            if st['state'] != 'DEAD':
                self._advance(symbol, st, trend, price, h1c, c15, c5, v5, v1h, atr5, atr15, atr1h, book, now_ms)
        self.setups[symbol] = lst = [x for x in lst if x['state'] != 'DEAD']

        # --- نتیجه‌ی سیگنال‌های قبلی ---
        self._track_update(symbol, c5, now_ms)
        self.prev_scan[symbol] = {'levels': book, 'price': price, 'ms': now_ms}

        # --- لاگ وضعیت (کم‌تکرار) ---
        sig = tuple((s['state'], s['kind'], s['role'], bool(s.get('paused'))) for s in lst)
        ls = self.last_status.get(symbol)
        if not ls or ls[0] != sig or now_ms - ls[1] >= self.STATUS_LOG_EVERY_SEC * 1000:
            self.last_status[symbol] = (sig, now_ms)

            def _lv(b):
                mark = ('▲مقاومت' if b['role'] == 'RES' else '▼حمایت') if b['active'] else ('ر' if b['role'] == 'RES' else 'ح')
                return f"{mark} {self._zs(b)}"
            parts = [f"{s['state']}/{s['kind'] or 'EVENT'} {s['role']} {self._zs(s['zone'])}" + (" ⏸متوقف" if s.get('paused') else "") for s in lst]
            _log(f"📊 [{TAG}] {symbol} — {trend} | قیمت {_fmt(price)} | سطوح ۱ساعته: "
                 + (" ، ".join(_lv(b) for b in sorted(book, key=lambda b: -b['low'])) or "—")
                 + " | ستاپ‌ها: " + (" || ".join(parts) if parts else "—"))
