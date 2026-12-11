# levels.py
# Manual multi-timeframe levels
# Analysis: 4H / 1H / 15M
# Updated: 2026-12-11

LEVELS_UPDATED = "2026-12-11 06:20"

SYMBOLS = ["BTCUSDT", "ETHUSDT", "XAUUSDT"]

LEVELS = {

    "BTCUSDT": [
        # Resistance zones
        [47450, 47800],
        [48400, 48900],
        [50800, 51100],

        # Support zones
        [46600, 46800],
        [45900, 46100],
        [43200, 43500],
        [40800, 41000],
    ],

    "ETHUSDT": [
        # Resistance zones
        [1468, 1480],
        [1490, 1510],
        [1530, 1545],

        # Support zones
        [1435, 1445],
        [1400, 1410],
        [1370, 1385],
        [1240, 1260],
    ],

    "XAUUSDT": [
        # Resistance zones
        [3695, 3720],
        [3750, 3770],
        [3800, 3820],
        [3845, 3860],

        # Support zones
        [3640, 3660],
        [3540, 3560],
        [3430, 3450],
    ],

    "LTCUSDT": [],
}
