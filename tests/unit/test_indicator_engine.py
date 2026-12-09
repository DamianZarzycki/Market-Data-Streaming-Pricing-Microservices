import statistics
import sys
import time
import tracemalloc
from decimal import Decimal
from pathlib import Path

import numpy as np
import pytest

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from domain.indicators.donchian import Donchian
from domain.indicators.ema import Ema
from domain.indicators.engine import IndicatorEngine
from domain.indicators.rolling import RollingMean, RollingStd
from domain.indicators.rsi import Rsi

REL = 1e-9
SMA_WINDOW = 20
STD_WINDOW = 20
EMA_SPAN = 12
RSI_PERIOD = 14
DONCHIAN_WINDOW = 20


def simulate_trend(n=756, seed=5, vol=0.18):
    """Same series as reference.simulate_trend. Kept here so the test does not import pandas."""
    rng = np.random.default_rng(seed)
    drift = np.repeat([0.35, -0.30, 0.25], [n // 3, n // 3, n - 2 * (n // 3)])
    daily = drift / 252 + vol / np.sqrt(252) * rng.standard_normal(n)
    return 100 * np.exp(np.cumsum(daily))


def simulate_range(n=756, seed=17, theta=0.05, vol=0.012):
    """Same series as reference.simulate_range."""
    rng = np.random.default_rng(seed)
    values = np.zeros(n)
    for index in range(1, n):
        values[index] = values[index - 1] - theta * values[index - 1] + vol * rng.standard_normal()
    return 100 * np.exp(values)


def reference_sma(prices, window):
    """rolling(window).mean(), ready from t = window - 1."""
    out = np.full(len(prices), np.nan)
    for index in range(window - 1, len(prices)):
        out[index] = np.mean(prices[index - window + 1 : index + 1])
    return out


def reference_std(prices, window):
    """rolling(window).std() with ddof = 1, ready from t = window - 1."""
    out = np.full(len(prices), np.nan)
    for index in range(window - 1, len(prices)):
        out[index] = np.std(prices[index - window + 1 : index + 1], ddof=1)
    return out


def reference_ema(prices, span):
    """ewm(span, adjust=False), ready from t = span - 1."""
    alpha = 2.0 / (span + 1)
    ema = float(prices[0])
    out = np.full(len(prices), np.nan)
    out[0] = ema
    for index in range(1, len(prices)):
        ema = ema + alpha * (float(prices[index]) - ema)
        out[index] = ema
    out[: span - 1] = np.nan
    return out


def reference_rsi(prices, period):
    """Wilder RSI from reference.rsi, ready from t = period."""
    out = np.full(len(prices), np.nan)
    avg_gain = None
    avg_loss = None
    alpha = 1.0 / period
    for index in range(1, len(prices)):
        delta = float(prices[index]) - float(prices[index - 1])
        gain = delta if delta > 0.0 else 0.0
        loss = -delta if delta < 0.0 else 0.0
        if avg_gain is None:
            avg_gain = gain
            avg_loss = loss
        else:
            avg_gain = avg_gain + alpha * (gain - avg_gain)
            avg_loss = avg_loss + alpha * (loss - avg_loss)
        if index < period:
            continue
        if avg_loss == 0.0 and avg_gain > 0.0:
            out[index] = 100.0
        elif avg_loss == 0.0 and avg_gain == 0.0:
            out[index] = 50.0
        else:
            out[index] = 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
    return out


def reference_donchian(prices, window):
    """rolling(window).max/min().shift(1), ready from t = window."""
    upper = np.full(len(prices), np.nan)
    lower = np.full(len(prices), np.nan)
    for index in range(window, len(prices)):
        previous = prices[index - window : index]
        upper[index] = np.max(previous)
        lower[index] = np.min(previous)
    return upper, lower


def _feed(indicator, prices):
    return [indicator.update(float(price)) for price in prices]


def _close(got, wanted):
    if np.isnan(wanted):
        assert got is None
    else:
        assert got == pytest.approx(float(wanted), rel=REL, abs=0.0)


def _match_series(actual, expected):
    assert len(actual) == len(expected)
    for got, wanted in zip(actual, expected):
        _close(got, wanted)


def _match_channel(actual, upper, lower):
    assert len(actual) == len(upper) == len(lower)
    for got, up, down in zip(actual, upper, lower):
        if np.isnan(up):
            assert got is None
            assert np.isnan(down)
        else:
            assert got.upper == pytest.approx(float(up), rel=REL, abs=0.0)
            assert got.lower == pytest.approx(float(down), rel=REL, abs=0.0)


def _check_prices(prices):
    _match_series(_feed(RollingMean(SMA_WINDOW), prices), reference_sma(prices, SMA_WINDOW))
    _match_series(_feed(RollingStd(STD_WINDOW), prices), reference_std(prices, STD_WINDOW))
    _match_series(_feed(Ema(EMA_SPAN), prices), reference_ema(prices, EMA_SPAN))
    _match_series(_feed(Rsi(RSI_PERIOD), prices), reference_rsi(prices, RSI_PERIOD))
    upper, lower = reference_donchian(prices, DONCHIAN_WINDOW)
    _match_channel(_feed(Donchian(DONCHIAN_WINDOW), prices), upper, lower)
    assert _feed(RollingMean(SMA_WINDOW), prices)[-1] is not None


def test_reference_trend_and_range_match_including_the_last_bar():
    for prices in (simulate_trend(), simulate_range()):
        assert len(prices) == 756
        _check_prices(prices)
        assert _feed(Rsi(RSI_PERIOD), prices)[755] is not None
        assert _feed(Donchian(DONCHIAN_WINDOW), prices)[755] is not None


def test_thirty_random_series_match_the_reference():
    for seed in range(30):
        _check_prices(simulate_trend(n=200, seed=seed))


def test_flat_rsi_is_50_and_a_rise_is_100():
    flat = _feed(Rsi(3), [10, 10, 10, 10])
    assert flat[:3] == [None, None, None]
    assert flat[3] == 50.0

    rising = _feed(Rsi(3), [1, 2, 3, 4])
    assert rising[3] == 100.0


def test_donchian_excludes_the_current_close():
    channel = Donchian(1)
    assert channel.update(10) is None
    current = channel.update(99)
    assert current.upper == 10
    assert current.lower == 10


def test_running_sum_matches_the_ring_after_resync():
    mean = RollingMean(8)
    for index in range(300_000):
        mean.update(100.0 + (index % 17))
    assert mean._ring.updates % 5_000 == 0
    assert mean._ring.total == sum(mean._ring.values)
    assert len(mean._ring.values) == 8


def test_memory_stays_within_32kb_after_a_million_closes():
    engine = IndicatorEngine()
    engine.add("sma", RollingMean(20))
    engine.add("std", RollingStd(20))
    engine.add("ema", Ema(12))
    engine.add("rsi", Rsi(14))
    engine.add("donchian", Donchian(20))

    def live_bytes():
        snapshot = tracemalloc.take_snapshot()
        return sum(
            trace.size
            for trace in snapshot.traces
            if any("indicators" in frame.filename for frame in trace.traceback)
        )

    tracemalloc.start()
    for index in range(1_000):
        engine.update(100.0 + (index % 11))
    after_thousand = live_bytes()
    for index in range(1_000, 1_000_000):
        engine.update(100.0 + (index % 11))
    after_million = live_bytes()
    tracemalloc.stop()

    assert after_thousand <= 32 * 1024, after_thousand
    assert after_million <= 32 * 1024, after_million


def _median_update_seconds(update) -> float:
    for index in range(100):
        update(100.0 + index)
    samples = []
    for _ in range(100):
        started = time.perf_counter()
        for index in range(100):
            update(100.0 + (index % 11))
        samples.append((time.perf_counter() - started) / 100)
    return statistics.median(samples)


def test_each_indicator_update_stays_under_two_microseconds():
    # One indicator per call. The engine fans those calls out, so its cost is their sum.
    medians = {
        "sma": _median_update_seconds(RollingMean(20).update),
        "std": _median_update_seconds(RollingStd(20).update),
        "ema": _median_update_seconds(Ema(12).update),
        "rsi": _median_update_seconds(Rsi(14).update),
        "donchian": _median_update_seconds(Donchian(20).update),
    }
    for name, median in medians.items():
        assert median < 2e-6, (name, median)


def test_engine_ready_waits_for_every_indicator_and_accepts_decimal():
    engine = IndicatorEngine()
    engine.add("sma", RollingMean(2))
    engine.add("donchian", Donchian(2))

    first = engine.update(Decimal("10"))
    assert first.ready is False
    assert first.values["sma"] is None
    assert first.values["donchian"] is None

    second = engine.update(Decimal("12"))
    assert second.ready is False
    assert second.values["sma"] == pytest.approx(11.0)

    third = engine.update(Decimal("14"))
    assert third.ready is True
    assert third.values["donchian"].upper == 12
    assert third.values["donchian"].lower == 10


def test_bad_windows_are_rejected():
    with pytest.raises(ValueError):
        RollingMean(0)
    with pytest.raises(ValueError):
        RollingStd(1)
    with pytest.raises(ValueError):
        Donchian(True)
    with pytest.raises(ValueError):
        Ema(0)
    with pytest.raises(ValueError):
        Rsi(0)
    with pytest.raises(ValueError):
        IndicatorEngine().add(" ", RollingMean(2))
