"""Paused strategies keep their indicators and do not publish or trade."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

import domain.strategies  # noqa: F401
from api.schemas import StrategyResponse, StrategyStatus
from market_data.bars.bar_builder import Bar
from orchestration.runner import StrategyRunner
from orchestration.registry import StrategyRegistry
from orchestration.warmup import HistoryWarmup
from domain.state_machine import StrategyState

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


class _Publisher:
    def __init__(self) -> None:
        self.events = []

    def deliver(self, event) -> None:
        self.events.append(event)


class _Execution:
    def __init__(self) -> None:
        self.enqueued = []

    def enqueue(self, event, price, timestamp) -> bool:
        self.enqueued.append((event, price, timestamp))
        return True


def _config(status: StrategyStatus, *, interval: int = 60) -> StrategyResponse:
    return StrategyResponse(
        strategy_id=uuid4(),
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="alpha",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=interval,
        status=status,
    )


def _bar(close: str, *, index: int, interval: int = 60) -> Bar:
    start = START + timedelta(seconds=index * max(interval, 1))
    price = Decimal(close)
    return Bar(
        provider="alpha",
        symbol="AAPL",
        interval_seconds=interval,
        bucket_start=start,
        open=price,
        high=price,
        low=price,
        close=price,
    )


def _runner(configs: list[StrategyResponse]):
    registry = StrategyRegistry()
    registry._configs = {str(config.strategy_id): config for config in configs}
    publisher = _Publisher()
    execution = _Execution()
    submitted = []

    def submit(record) -> bool:
        submitted.append(record)
        return True

    runner = StrategyRunner(
        publisher,
        execution,
        registry,
        submit_signal=submit,
    )
    return runner, publisher, execution, submitted


def test_paused_strategy_tracks_the_same_indicators_without_signals():
    paused = _config(StrategyStatus.PAUSED)
    active = _config(StrategyStatus.ACTIVE)
    runner, _, execution, submitted = _runner([paused, active])

    for index, close in enumerate(("10", "10", "10", "20")):
        runner.on_bar(_bar(close, index=index))

    paused_state = runner.instance(paused)
    active_state = runner.instance(active)
    assert paused_state.bars_processed == active_state.bars_processed == 4
    assert paused_state.machine.state is StrategyState.LONG
    assert paused_state.machine.state is active_state.machine.state
    assert paused_state.last_step is not None and active_state.last_step is not None
    assert paused_state.last_step.indicators == active_state.last_step.indicators
    assert submitted
    assert all(record.event.strategy_id != str(paused.strategy_id) for record in submitted)
    assert execution.enqueued == []


def test_deferred_order_is_dropped_when_the_next_bar_arrives_paused():
    config = _config(StrategyStatus.ACTIVE, interval=0)
    runner, _, execution, submitted = _runner([config])

    for index, close in enumerate(("10", "10", "10")):
        runner.on_bar(
            _bar(close, index=index, interval=0),
            execution_price=Decimal(close),
            execution_timestamp=START,
        )

    assert str(config.strategy_id) in runner._pending
    runner.release_saved_signal(submitted[-1], True)
    assert execution.enqueued == []

    config.status = StrategyStatus.PAUSED
    before = len(submitted)
    runner.on_bar(
        _bar("20", index=3, interval=0),
        execution_price=Decimal("20"),
        execution_timestamp=START,
    )

    assert runner._pending == {}
    assert execution.enqueued == []
    assert len(submitted) == before
    assert runner.instance(config).bars_processed == 4


def test_paused_history_warmup_advances_without_a_signal():
    config = _config(StrategyStatus.PAUSED)
    runner, publisher, execution, submitted = _runner([config])
    warmup = HistoryWarmup(None, runner, None, max_quotes=10)

    assert warmup._needs_warmup(config) is True
    assert runner.on_historical_bar(config, _bar("10", index=0)) is True
    assert runner.instance(config).bars_processed == 1
    assert warmup._needs_warmup(config) is False
    assert publisher.events == []
    assert submitted == []
    assert execution.enqueued == []
