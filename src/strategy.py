required by strategy.py:
# LEVELS = {"SYMBOL": [[low, high], [low, high], ...]}
# Each zone is a two-number list. Do NOT split into resistance/support keys;
# V91 determines each zone's role dynamically from current market price.
# ==========================================================

LEVELS_UPDATED = "2026-12-11"
SYMBOLS = ["BTCUSDT", "ETHUSDT", "XAUUSDT"]

LEVELS = {
    "BTCUSDT": [
        [47700, 48000],
        [48500, 48900],
        [50800, 51100],
        [46600, 46850],
        [43300, 44000],
        [40800, 41000],
    ],

    "ETHUSDT": [
        [1470, 1490],
        [1505, 1525],
        [1535, 1545],
        [1420, 1440],
        [1390, 1405],
        [1245, 1260],
    ],

    "XAUUSDT": [
        [3750, 3780],
        [3800, 3825],
        [3850, 3860],
        [3640, 3660],
        [3535, 3555],
        [3430, 3450],
    ],

    # LTCUSDT فعلاً اضافه نشده؛ تصویر چارت آن موجود نیست.
}

