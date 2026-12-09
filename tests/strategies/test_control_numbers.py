"""Smoke checks against frozen control numbers for the lesson-21 series."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import domain.strategies  # noqa: F401
from domain.strategies.base import BaseStrategy
from orchestration.replay import run_replay

from reference_cases import STRATEGY_CASES, lesson_series

CONTROLS_PATH = Path(__file__).with_name("control_numbers.json")


def _control_numbers(states: list[str]) -> dict:
    changes = [index for index in range(1, len(states)) if states[index] != states[index - 1]]
    long_indexes = [index for index, state in enumerate(states) if state == "LONG"]
    flat_indexes = [index for index, state in enumerate(states) if state == "FLAT"]
    return {
        "state_changes": len(changes),
        "first_change_index": changes[0] if changes else None,
        "first_long_index": long_indexes[0] if long_indexes else None,
        "first_flat_index": flat_indexes[0] if flat_indexes else None,
        "long_bars": len(long_indexes),
    }


@pytest.fixture(scope="module")
def frozen_controls() -> dict:
    return json.loads(CONTROLS_PATH.read_text())


@pytest.mark.parametrize("series_name,prices,meta", lesson_series())
@pytest.mark.parametrize("ref_name,strategy_type,params,ref_kwargs", STRATEGY_CASES)
def test_control_numbers_match_frozen_appendix_values(
    series_name,
    prices,
    meta,
    ref_name,
    strategy_type,
    params,
    ref_kwargs,
    frozen_controls,
):
    states = [
        step.transition.current_state.value
        for step in run_replay(BaseStrategy.create(strategy_type, params), prices)
    ]
    assert _control_numbers(states) == frozen_controls[series_name][strategy_type]
