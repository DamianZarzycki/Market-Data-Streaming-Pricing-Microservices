"""None, NaN, a negative price, a late timestamp, or a duplicate never moves state."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from hypothesis import given
from hypothesis import strategies as st

import domain.strategies  # noqa: F401
from domain.strategies.base import BaseStrategy
from market_data.bars.bar_builder import BarBuilder

from generators import examples, replay_states, strategy_cases

AT = datetime(2026, 11, 28, 12, tzinfo=timezone.utc)
FAULTS = st.sampled_from(["none", "nan", "negative", "late", "duplicate"])


def _quote(stamp: datetime, last) -> dict:
    return {
        "provider": "FINNHUB",
        "symbol": "AAPL",
        "last": last,
        "bid": None,
        "ask": None,
        "provider_timestamp": stamp,
    }


@examples
@given(case=strategy_cases(), faults=st.lists(FAULTS, min_size=1, max_size=5))
def test_invalid_quotes_do_not_raise_or_change_state(case, faults):
    strategy_type, params, prices = case
    clean = replay_states(strategy_type, params, prices)
    strategy = BaseStrategy.create(strategy_type, params)
    builder = BarBuilder(0)
    second = 0

    def accept(price: float) -> datetime:
        nonlocal second
        stamp = AT + timedelta(seconds=second)
        second += 1
        result = builder.on_quote(_quote(stamp, price))
        assert result.reason is None
        assert result.bar is not None
        strategy.advance(float(result.bar.close))
        return stamp

    last_stamp = AT
    for price in prices:
        last_stamp = accept(price)
    assert strategy.machine.state.value == clean[-1]

    for fault in faults:
        before = strategy.machine.state
        if fault == "late":
            quote = _quote(last_stamp - timedelta(seconds=1), 10)
        elif fault == "duplicate":
            quote = _quote(last_stamp, 10)
        elif fault == "none":
            quote = _quote(AT + timedelta(seconds=second), None)
        elif fault == "nan":
            quote = _quote(AT + timedelta(seconds=second), float("nan"))
        else:
            quote = _quote(AT + timedelta(seconds=second), -2)
        result = builder.on_quote(quote)
        assert result.reason is not None
        assert result.bar is None
        assert strategy.machine.state is before

    accept(prices[-1])
    assert strategy.bars_processed == len(prices) + 1
