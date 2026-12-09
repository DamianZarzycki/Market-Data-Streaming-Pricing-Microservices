"""States stay in WAIT, FLAT, LONG, and each change is exactly one event."""

from __future__ import annotations

from hypothesis import given

import domain.strategies  # noqa: F401
from domain.strategies.base import BaseStrategy
from orchestration.replay import run_replay

from generators import examples, strategy_cases

ALLOWED = {"WAIT", "FLAT", "LONG"}


@examples
@given(case=strategy_cases())
def test_states_are_only_wait_flat_or_long_and_each_change_emits_one_event(case):
    strategy_type, params, prices = case
    steps = run_replay(BaseStrategy.create(strategy_type, params), prices)

    assert len(steps) == len(prices)
    for step in steps:
        transition = step.transition
        assert transition.previous_state.value in ALLOWED
        assert transition.current_state.value in ALLOWED
        assert transition.changed is (transition.previous_state != transition.current_state)

    changes = [step for step in steps if step.transition.changed]
    observed = [
        index
        for index, step in enumerate(steps)
        if (index == 0 and step.transition.current_state.value != "WAIT")
        or (
            index > 0
            and step.transition.current_state != steps[index - 1].transition.current_state
        )
    ]
    assert [step.bar_index for step in changes] == observed
    assert len(changes) == len(observed)
