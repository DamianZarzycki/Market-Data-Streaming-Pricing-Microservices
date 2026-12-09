"""Strategy state stays the same order of magnitude after a million closes."""

from __future__ import annotations

import gc
import tracemalloc

import pytest

import domain.strategies  # noqa: F401
from domain.strategies.base import BaseStrategy

CASES = [
    ("sma_cross", {"fast_window": 2, "slow_window": 3}),
    ("ema_cross", {"fast_span": 2, "slow_span": 3}),
    ("rsi_reversion", {"period": 2, "oversold": 30.0, "overbought": 70.0}),
    ("donchian_breakout", {"window": 2}),
    ("bollinger_reversion", {"window": 2, "k": 2.0}),
]


def _domain_bytes() -> int:
    gc.collect()
    snapshot = tracemalloc.take_snapshot()
    return sum(
        trace.size
        for trace in snapshot.traces
        if any("strategy-service/domain" in frame.filename for frame in trace.traceback)
    )


@pytest.mark.parametrize(("strategy_type", "params"), CASES)
def test_state_memory_stays_the_same_order_as_history_grows(strategy_type, params):
    strategy = BaseStrategy.create(strategy_type, params)
    tracemalloc.start()
    try:
        for index in range(1_000):
            strategy.advance(100.0 + (index % 11))
        after_thousand = _domain_bytes()
        for index in range(1_000, 1_000_000):
            strategy.advance(100.0 + (index % 11))
        after_million = _domain_bytes()
    finally:
        tracemalloc.stop()

    assert after_thousand > 0, after_thousand
    assert after_million <= after_thousand * 10, (strategy_type, after_thousand, after_million)
