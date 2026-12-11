# levels.py
# Manual support/resistance zones extracted from the chart screenshots.
# Format is compatible with V91: each zone is [lower_price, upper_price].
# IMPORTANT: These are screenshot-based reference levels, not live-verified levels.

LEVELS_UPDATED = "2026-12-11"
SYMBOLS = ["BTCUSDT", "ETHUSDT", "XAUUSDT"]

LEVELS = {
    "BTCUSDT": {
        "resistance": [
            [47700, 48000],
            [48500, 48900],
            [50800, 51100],
        ],
        "support": [
            [46600, 46850],
            [43300, 44000],
            [40800, 41000],
        ],
    },
    "ETHUSDT": {
        "resistance": [
            [1470, 1490],
            [1505, 1525],
            [1535, 1545],
        ],
        "support": [
            [1420, 1440],
            [1390, 1405],
            [1245, 1260],
        ],
    },
    "XAUUSDT": {
        "resistance": [
            [3750, 3780],
            [3800, 3825],
            [3850, 3860],
        ],
        "support": [
            [3640, 3660],
            [3535, 3555],
            [3430, 3450],
        ],
    },
    # LTCUSDT intentionally omitted until its chart is provided.
