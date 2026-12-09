"""Warm-up then stream must match a single contiguous replay for every split k."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

import pytest

import domain.strategies  # noqa: F401
from api.schemas import ExecutionMode, StrategyResponse, StrategyStatus
from domain.strategies.base import BaseStrategy
from market_data.bars.bar_builder import Bar
from orchestration.registry import StrategyRegistry
from orchestration.replay import run_replay
from orchestration.runner import StrategyRunner

from reference_cases import STRATEGY_CASES, lesson_series

AT = datetime(2026, 11, 28, 12, tzinfo=timezone.utc)


def _config(strategy_type: str, params: dict) -> StrategyResponse:
    return StrategyResponse(
        strategy_id=uuid4(),
        type=strategy_type,
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params=params,
        bar_interval_seconds=60,
        execution_mode=ExecutionMode.PAPER,
        status=StrategyStatus.ACTIVE,
    )


def _bars(prices) -> list[Bar]:
    bars = []
    for index, price in enumerate(prices):
        close = Decimal(str(float(price)))
        bars.append(
            Bar(
                "finnhub",
                "AAPL",
                60,
                AT + timedelta(minutes=index),
                close,
                close,
                close,
                close,
            )
        )
    return bars


def _split_steps(strategy_type: str, params: dict, bars: list[Bar], k: int, publisher):
    registry = StrategyRegistry()
    config = _config(strategy_type, params)
    registry._configs = {str(config.strategy_id): config}
    runner = StrategyRunner(publisher, registry=registry, heartbeat_bars=0)
    steps = []
    for index, bar in enumerate(bars):
        if index < k:
            assert runner.on_historical_bar(config, bar) is True
        else:
            runner.on_bar(bar)
        step = runner.instance(config).last_step
        assert step is not None
        steps.append(
            (
                step.transition.current_state.value,
                step.price,
                step.indicators,
            )
        )
    return steps


@pytest.mark.parametrize(("series_name", "prices", "meta"), lesson_series())
@pytest.mark.parametrize(("ref_name", "strategy_type", "params", "ref_kwargs"), STRATEGY_CASES)
def test_split_warmup_and_stream_match_single_replay_for_every_k(
    series_name,
    prices,
    meta,
    ref_name,
    strategy_type,
    params,
    ref_kwargs,
    mute_strategy_audit,
    quiet_publisher,
):
    bars = _bars(prices)
    full = [
        (step.transition.current_state.value, step.price, step.indicators)
        for step in run_replay(BaseStrategy.create(strategy_type, params), prices)
    ]
    for k in range(len(bars) + 1):
        split = _split_steps(strategy_type, params, bars, k, quiet_publisher)
        assert split == full
