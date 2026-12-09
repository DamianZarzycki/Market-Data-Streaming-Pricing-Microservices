"""Leading WAIT count matches appendix A for the drawn parameters."""

from __future__ import annotations

from hypothesis import given

import domain.strategies  # noqa: F401
from domain.strategies.base import BaseStrategy

from generators import appendix_a_waits, examples, replay_states, strategy_cases


@examples
@given(case=strategy_cases())
def test_leading_waits_equal_appendix_a(case):
    strategy_type, params, prices = case
    expected = appendix_a_waits(strategy_type, params)
    states = replay_states(strategy_type, params, prices)
    strategy = BaseStrategy.create(strategy_type, params)

    assert states[:expected] == ["WAIT"] * expected
    assert states[expected] != "WAIT"
    assert expected == strategy.warmup_bars - 1
