"""Frozen appendix-B control numbers used by strategy smoke tests."""

CONTROL_NUMBERS = {
    "trend": {
        "sma_cross": {
            "state_changes": 14,
            "first_change_indexes": [49, 71, 94, 125, 267, 272],
            "long_bars": 406,
        },
        "ema_cross": {
            "state_changes": 18,
            "first_change_indexes": [25, 62, 83, 119, 255, 259],
            "long_bars": 407,
        },
        "donchian_breakout": {
            "state_changes": 22,
            "first_change_indexes": [20, 59, 81, 120, 167, 173],
            "long_bars": 388,
        },
        "bollinger_reversion": {
            "state_changes": 19,
            "first_change_indexes": [19, 36, 58, 81, 105, 168],
            "long_bars": 186,
        },
        "rsi_reversion": {
            "state_changes": 13,
            "first_change_indexes": [14, 18, 58, 101, 106, 294],
            "long_bars": 129,
        },
    },
    "range": {
        "sma_cross": {
            "state_changes": 20,
            "first_change_indexes": [49, 80, 131, 153, 177, 250],
            "long_bars": 319,
        },
        "ema_cross": {
            "state_changes": 41,
            "first_change_indexes": [25, 30, 74, 122, 144, 169],
            "long_bars": 341,
        },
        "donchian_breakout": {
            "state_changes": 34,
            "first_change_indexes": [20, 74, 121, 142, 162, 185],
            "long_bars": 363,
        },
        "bollinger_reversion": {
            "state_changes": 25,
            "first_change_indexes": [19, 121, 137, 162, 180, 226],
            "long_bars": 122,
        },
        "rsi_reversion": {
            "state_changes": 7,
            "first_change_indexes": [14, 221, 241, 327, 346, 422],
            "long_bars": 46,
        },
    },
}
