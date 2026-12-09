"""Full-series signal equality against the lesson-21 pandas reference."""

from __future__ import annotations

import pytest

import domain.strategies  # noqa: F401
from domain.strategies.base import BaseStrategy
from orchestration.replay import run_replay

from reference_cases import (
    STRATEGY_CASES,
    lesson_series,
    random_series,
    reference_states,
)


def _actual_states(strategy_type: str, params: dict, prices) -> list[str]:
    strategy = BaseStrategy.create(strategy_type, params)
    return [step.transition.current_state.value for step in run_replay(strategy, prices)]


@pytest.mark.parametrize(("series_name", "prices", "meta"), lesson_series())
@pytest.mark.parametrize(("ref_name", "strategy_type", "params", "ref_kwargs"), STRATEGY_CASES)
def test_lesson_signals_match_reference(
    series_name,
    prices,
    meta,
    ref_name,
    strategy_type,
    params,
    ref_kwargs,
):
    expected = reference_states(ref_name, prices, ref_kwargs)
    actual = _actual_states(strategy_type, params, prices)
    assert actual == expected


def test_random_series_cover_length_bounds():
    series_list = random_series(30)
    assert len(series_list) == 30
    assert series_list[0].values[2]["n"] == 60
    assert series_list[-1].values[2]["n"] == 5000


@pytest.mark.parametrize(("series_name", "prices", "meta"), random_series(30))
@pytest.mark.parametrize(("ref_name", "strategy_type", "params", "ref_kwargs"), STRATEGY_CASES)
def test_random_series_signals_match_reference(
    series_name,
    prices,
    meta,
    ref_name,
    strategy_type,
    params,
    ref_kwargs,
):
    expected = reference_states(ref_name, prices, ref_kwargs)
    actual = _actual_states(strategy_type, params, prices)
    assert actual == expected
