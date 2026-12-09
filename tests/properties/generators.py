"""Draw strategy types, valid parameters, and positive close series."""

from __future__ import annotations

from hypothesis import HealthCheck, settings
from hypothesis import strategies as st

import domain.strategies  # noqa: F401
from domain.strategies.base import BaseStrategy
from orchestration.replay import run_replay

examples = settings(
    max_examples=40,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)


def appendix_a_waits(strategy_type: str, params: dict) -> int:
    """Leading WAIT count from appendix A for these parameters.

    SMA is ready from t = slow_window - 1, EMA from t = slow_span - 1,
    Bollinger from t = window - 1, RSI from t = period, Donchian from t = window.
    """
    if strategy_type == "sma_cross":
        return params["slow_window"] - 1
    if strategy_type == "ema_cross":
        return params["slow_span"] - 1
    if strategy_type == "bollinger_reversion":
        return params["window"] - 1
    if strategy_type == "rsi_reversion":
        return params["period"]
    if strategy_type == "donchian_breakout":
        return params["window"]
    raise AssertionError(strategy_type)


def replay_states(strategy_type: str, params: dict, prices: list[float]) -> list[str]:
    """Return the state value after each close, on a fresh strategy."""
    strategy = BaseStrategy.create(strategy_type, params)
    return [step.transition.current_state.value for step in run_replay(strategy, prices)]


def _params_for(strategy_type: str):
    if strategy_type == "sma_cross":
        fast = st.integers(min_value=1, max_value=8)
        return fast.flatmap(
            lambda fast_window: st.integers(min_value=fast_window + 1, max_value=16).map(
                lambda slow_window: {"fast_window": fast_window, "slow_window": slow_window}
            )
        )
    if strategy_type == "ema_cross":
        fast = st.integers(min_value=1, max_value=8)
        return fast.flatmap(
            lambda fast_span: st.integers(min_value=fast_span + 1, max_value=16).map(
                lambda slow_span: {"fast_span": fast_span, "slow_span": slow_span}
            )
        )
    if strategy_type == "rsi_reversion":
        return st.tuples(
            st.integers(min_value=1, max_value=12),
            st.integers(min_value=1, max_value=40),
            st.integers(min_value=41, max_value=99),
        ).map(
            lambda parts: {
                "period": parts[0],
                "oversold": float(parts[1]),
                "overbought": float(parts[2]),
            }
        )
    if strategy_type == "donchian_breakout":
        return st.integers(min_value=1, max_value=12).map(lambda window: {"window": window})
    return st.tuples(
        st.integers(min_value=2, max_value=12),
        st.floats(min_value=0.5, max_value=3.0, allow_nan=False, allow_infinity=False),
    ).map(lambda parts: {"window": parts[0], "k": parts[1]})


@st.composite
def strategy_cases(draw):
    """One registered strategy, valid params, and a close series longer than its warmup."""
    strategy_type = draw(
        st.sampled_from(
            [
                "sma_cross",
                "ema_cross",
                "rsi_reversion",
                "donchian_breakout",
                "bollinger_reversion",
            ]
        )
    )
    params = draw(_params_for(strategy_type))
    waits = appendix_a_waits(strategy_type, params)
    length = draw(st.integers(min_value=waits + 2, max_value=waits + 20))
    prices = draw(
        st.lists(
            st.floats(
                min_value=1.0,
                max_value=400.0,
                allow_nan=False,
                allow_infinity=False,
                allow_subnormal=False,
            ),
            min_size=length,
            max_size=length,
        )
    )
    return strategy_type, params, prices
