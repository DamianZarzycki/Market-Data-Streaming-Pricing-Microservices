"""Indicator values against the lesson-21 pandas reference at relative tolerance 1e-9."""

from __future__ import annotations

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

from domain.indicators.donchian import Donchian
from domain.indicators.ema import Ema
from domain.indicators.rolling import RollingMean, RollingStd
from domain.indicators.rsi import Rsi

# Reuse the same loaded reference module as strategy tests.
sys.path.insert(0, str(BACKEND / "tests" / "strategies"))
from reference_cases import lesson_series, reference  # noqa: E402

REL = 1e-9
BOLLINGER_K = 2.0


def _bounded_walk(n: int, seed: int = 5, vol: float = 0.001) -> np.ndarray:
    """Long series that stays in float64 range for drift-resistant rolling checks."""
    rng = np.random.default_rng(seed)
    changes = vol * rng.standard_normal(n)
    return 100.0 * np.exp(np.cumsum(changes) - np.cumsum(changes) / n)


def _window_sma(prices: np.ndarray, window: int) -> np.ndarray:
    out = np.full(len(prices), np.nan)
    for index in range(window - 1, len(prices)):
        out[index] = float(np.mean(prices[index - window + 1 : index + 1]))
    return out


def _window_std(prices: np.ndarray, window: int) -> np.ndarray:
    out = np.full(len(prices), np.nan)
    for index in range(window - 1, len(prices)):
        out[index] = float(np.std(prices[index - window + 1 : index + 1], ddof=1))
    return out


def _feed(indicator, prices):
    return [indicator.update(float(price)) for price in prices]


def _match_optional_series(actual, expected) -> None:
    """Match None/NaN before readiness, then relative tolerance on floats."""
    assert len(actual) == len(expected)
    ready = ~np.isnan(expected)
    for got, wanted in zip(actual, expected):
        if np.isnan(wanted):
            assert got is None
        else:
            assert got is not None
    if not np.any(ready):
        return
    np.testing.assert_allclose(
        np.asarray([value for value, keep in zip(actual, ready) if keep], dtype=float),
        expected[ready],
        rtol=REL,
        atol=0.0,
    )


def _check_sma_std_bollinger(prices: np.ndarray, sma_expected, std_expected) -> None:
    _match_optional_series(_feed(RollingMean(20), prices), sma_expected)
    _match_optional_series(_feed(RollingMean(50), prices), _window_sma(prices, 50))
    _match_optional_series(_feed(RollingStd(20), prices), std_expected)

    mids = _feed(RollingMean(20), prices)
    stds = _feed(RollingStd(20), prices)
    ready = ~np.isnan(sma_expected)
    for mid_got, std_got, mid_wanted, std_wanted, is_ready in zip(
        mids,
        stds,
        sma_expected,
        std_expected,
        ready,
    ):
        if not is_ready:
            assert mid_got is None
            assert std_got is None
            continue
        assert mid_got == pytest.approx(float(mid_wanted), rel=REL, abs=0.0)
        assert std_got == pytest.approx(float(std_wanted), rel=REL, abs=0.0)
        assert mid_got + BOLLINGER_K * std_got == pytest.approx(
            float(mid_wanted) + BOLLINGER_K * float(std_wanted),
            rel=REL,
            abs=0.0,
        )
        assert mid_got - BOLLINGER_K * std_got == pytest.approx(
            float(mid_wanted) - BOLLINGER_K * float(std_wanted),
            rel=REL,
            abs=0.0,
        )


def _check_ema_rsi_donchian(prices: np.ndarray) -> None:
    series = pd.Series(prices)
    _match_optional_series(_feed(Ema(12), prices), reference.ema(series, 12).to_numpy())
    _match_optional_series(_feed(Ema(26), prices), reference.ema(series, 26).to_numpy())
    _match_optional_series(_feed(Rsi(14), prices), reference.rsi(series, 14).to_numpy())

    ref_upper, ref_lower = reference.donchian(series, 20)
    channels = _feed(Donchian(20), prices)
    upper = ref_upper.to_numpy()
    lower = ref_lower.to_numpy()
    for got, up, down in zip(channels, upper, lower):
        if np.isnan(up):
            assert got is None
            assert np.isnan(down)
        else:
            assert got.upper == pytest.approx(float(up), rel=REL, abs=0.0)
            assert got.lower == pytest.approx(float(down), rel=REL, abs=0.0)


def _check_lesson(prices: np.ndarray) -> None:
    series = pd.Series(prices)
    sma20 = reference.sma(series, 20).to_numpy()
    std20 = reference.rolling_std(series, 20).to_numpy()
    _check_sma_std_bollinger(prices, sma20, std20)
    mid, upper, lower = reference.bollinger(series, 20, BOLLINGER_K)
    mids = _feed(RollingMean(20), prices)
    stds = _feed(RollingStd(20), prices)
    for index, (mid_got, std_got) in enumerate(zip(mids, stds)):
        if np.isnan(mid.iloc[index]):
            assert mid_got is None
            assert std_got is None
            continue
        assert mid_got + BOLLINGER_K * std_got == pytest.approx(
            float(upper.iloc[index]),
            rel=REL,
            abs=0.0,
        )
        assert mid_got - BOLLINGER_K * std_got == pytest.approx(
            float(lower.iloc[index]),
            rel=REL,
            abs=0.0,
        )
    _check_ema_rsi_donchian(prices)


@pytest.mark.parametrize("series_name,prices,meta", lesson_series())
def test_lesson_indicator_values_match_reference(series_name, prices, meta):
    assert len(prices) == 756
    _check_lesson(prices)


def test_three_hundred_thousand_bars_stay_within_relative_tolerance():
    """Long-series check uses window recomputation for SMA/std.

    Pandas rolling.std itself drifts over hundreds of thousands of bars, so the
    durable reference for those indicators is a direct sample over the window —
    the same class of fix the production ring uses (resync / window recompute).
    """
    prices = _bounded_walk(300_000)
    assert len(prices) == 300_000
    _check_sma_std_bollinger(prices, _window_sma(prices, 20), _window_std(prices, 20))
    _check_ema_rsi_donchian(prices)
