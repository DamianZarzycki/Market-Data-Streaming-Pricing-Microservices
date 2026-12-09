"""State at candle t depends only on closes through t."""

from __future__ import annotations

from hypothesis import given

from generators import examples, replay_states, strategy_cases


@examples
@given(case=strategy_cases())
def test_state_through_t_depends_only_on_prices_through_t(case):
    strategy_type, params, prices = case
    full = replay_states(strategy_type, params, prices)
    for end in range(1, len(prices) + 1):
        prefix = replay_states(strategy_type, params, prices[:end])
        assert prefix == full[:end], (
            f"{strategy_type} {params} changed state before bar {end - 1} "
            f"when later closes were dropped"
        )
