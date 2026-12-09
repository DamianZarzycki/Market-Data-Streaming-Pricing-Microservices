"""Shared lesson-21 series and strategy parameter maps for reference checks."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)


def _load_reference():
    path = SERVICE / "tests" / "reference.py"
    spec = importlib.util.spec_from_file_location("strategy_service_reference", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


reference = _load_reference()
STRATEGIES = reference.STRATEGIES
simulate_range = reference.simulate_range
simulate_trend = reference.simulate_trend

STRATEGY_CASES = [
    pytest.param(
        "sma_crossover",
        "sma_cross",
        {"fast_window": 20, "slow_window": 50},
        {},
        id="sma_cross",
    ),
    pytest.param(
        "ema_crossover",
        "ema_cross",
        {"fast_span": 12, "slow_span": 26},
        {},
        id="ema_cross",
    ),
    pytest.param(
        "donchian_breakout",
        "donchian_breakout",
        {"window": 20},
        {},
        id="donchian_breakout",
    ),
    pytest.param(
        "bollinger_reversion",
        "bollinger_reversion",
        {"window": 20, "k": 2.0},
        {},
        id="bollinger_reversion",
    ),
    pytest.param(
        "rsi_reversion",
        "rsi_reversion",
        {"period": 14, "oversold": 30, "overbought": 50},
        {"window": 14, "oversold": 30, "exit_at": 50},
        id="rsi_reversion",
    ),
]


def lesson_series() -> list:
    """Return pytest params for the fixed trend and range series from lesson 21."""
    return [
        pytest.param(
            "trend",
            simulate_trend(n=756, seed=5),
            {"kind": "trend", "seed": 5, "n": 756, "vol": 0.18},
            id="trend",
        ),
        pytest.param(
            "range",
            simulate_range(n=756, seed=17),
            {"kind": "range", "seed": 17, "n": 756, "vol": 0.012},
            id="range",
        ),
    ]


def random_series(count: int = 30) -> list:
    """Build `count` reproducible series with lengths in [60, 5000] and varied volatility."""
    rng = np.random.default_rng(21)
    lengths = np.linspace(60, 5000, count, dtype=int)
    lengths[0] = 60
    lengths[-1] = 5000
    out = []
    for index, length in enumerate(lengths):
        seed = int(rng.integers(1, 10_000))
        if index % 2 == 0:
            vol = float(rng.uniform(0.08, 0.35))
            prices = simulate_trend(n=int(length), seed=seed, vol=vol)
            meta = {"kind": "trend", "seed": seed, "n": int(length), "vol": vol}
            name = f"random_trend_{index}_seed{seed}_n{length}"
        else:
            vol = float(rng.uniform(0.004, 0.03))
            prices = simulate_range(n=int(length), seed=seed, vol=vol)
            meta = {"kind": "range", "seed": seed, "n": int(length), "vol": vol}
            name = f"random_range_{index}_seed{seed}_n{length}"
        out.append(pytest.param(name, prices, meta, id=name))
    return out


def reference_states(ref_name: str, prices: np.ndarray, ref_kwargs: dict) -> list[str]:
    """Return the reference strategy state list for a close series."""
    series = pd.Series(prices)
    return STRATEGIES[ref_name](series, **ref_kwargs).tolist()
