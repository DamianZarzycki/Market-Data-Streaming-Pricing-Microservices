"""The same closes always produce the same states."""

from __future__ import annotations

from hypothesis import given

import domain.strategies  # noqa: F401
from domain.strategies.base import BaseStrategy

from generators import examples, replay_states, strategy_cases


@examples
@given(case=strategy_cases())
def test_same_prices_produce_the_same_states(case):
    strategy_type, params, prices = case
    batch = replay_states(strategy_type, params, prices)
    repeated = replay_states(strategy_type, params, prices)
    strategy = BaseStrategy.create(strategy_type, params)
    candle_by_candle = [
        strategy.advance(price).transition.current_state.value for price in prices
    ]
    assert batch == repeated == candle_by_candle
