import asyncio
import logging
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import domain.strategies  # noqa: F401
from market_data.bars.bar_builder import Bar
from orchestration.runner import StrategyRunner
from api.schemas import MISSING_DATA, STALE_DATA, ExecutionMode, SignalUpdateEvent, StrategyResponse
from signals.publisher import SignalPublisher
from domain.state_machine import StrategyState


def _watch(bucket: list, sse_queue_max: int = 10) -> SignalPublisher:
    """Publisher whose deliver appends each confirmed signal to bucket."""
    publisher = SignalPublisher(sse_queue_max=sse_queue_max)
    deliver = publisher.deliver

    def spy(event) -> None:
        bucket.append(event)
        deliver(event)

    publisher.deliver = spy
    return publisher


def _event(bar_index: int = 0) -> SignalUpdateEvent:
    return SignalUpdateEvent(
        strategy_id="sma_cross:finnhub:AAPL:60s",
        strategy_type="sma_cross",
        provider="finnhub",
        symbol="AAPL",
        interval="60s",
        bar_index=bar_index,
        timestamp=datetime(2026, 11, 25, tzinfo=timezone.utc),
        previous_state=StrategyState.WAIT,
        state=StrategyState.FLAT,
        state_changed=True,
        price=123.5,
    )


def test_publisher_fans_out_and_generator_unsubscribes():
    async def run():
        publisher = SignalPublisher(sse_queue_max=2)
        first = publisher.subscribe()
        second = publisher.subscribe()
        event = _event()
        publisher.deliver(event)

        assert await first.queue.get() == event
        assert await second.queue.get() == event
        assert publisher.latest() == [event]

        publisher.deliver(event)
        stream = publisher.iter_events(first)
        frame = await anext(stream)
        assert frame.startswith("event: signal_update\ndata: ")
        await stream.aclose()
        assert publisher.subscriber_count() == 1

    asyncio.run(run())


def test_full_sse_queue_keeps_the_latest_event(caplog):
    publisher = SignalPublisher(sse_queue_max=1)
    subscriber = publisher.subscribe()
    first = _event(0)
    second = _event(1)

    publisher.deliver(first)
    publisher.deliver(second)

    assert subscriber.queue.get_nowait() == second
    assert publisher.sse_dropped == 1
    assert "dropping oldest frame" in caplog.text


def test_publisher_tracks_latest_events_and_can_forget_one():
    publisher = SignalPublisher(sse_queue_max=2)
    first = _event(0)
    second = first.model_copy(
        update={
            "strategy_id": "other",
            "symbol": "MSFT",
            "bar_index": 1,
        }
    )
    publisher.deliver(first)
    publisher.deliver(second)

    assert publisher.latest(strategy_id=first.strategy_id) == [first]
    assert publisher.latest(symbol="msft") == [second]
    publisher.forget(first.strategy_id)
    assert publisher.latest() == [second]


def test_runner_publishes_all_strategies_with_isolated_series_indexes():
    persisted = []
    publisher = _watch(persisted)
    at = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
    apple = Bar("finnhub", "AAPL", 60, at, *(Decimal("100"),) * 4)
    quiet = StrategyRunner(publisher)
    quiet.on_bar(apple)
    assert persisted == []

    runner = StrategyRunner(publisher, heartbeat_bars=1)
    runner.on_bar(apple)
    first_batch = persisted[:5]
    assert {event.strategy_type for event in first_batch} == {
        "bollinger_reversion",
        "donchian_breakout",
        "ema_cross",
        "rsi_reversion",
        "sma_cross",
    }
    assert {event.bar_index for event in first_batch} == {0}
    assert {event.state for event in first_batch} == {StrategyState.WAIT}
    assert {event.state_changed for event in first_batch} == {False}

    runner.on_bar(Bar("finnhub", "MSFT", 60, at, *(Decimal("200"),) * 4))
    second_batch = persisted[5:10]
    assert {event.symbol for event in second_batch} == {"MSFT"}
    assert {event.bar_index for event in second_batch} == {0}


def test_runner_uses_registered_strategy_identity_and_execution_terms():
    persisted = []
    publisher = _watch(persisted)
    config = StrategyResponse(
        strategy_id=UUID("16b50db7-d300-4d05-a9bc-3e405a38bcf1"),
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=60,
        book_id=UUID("d997fd8f-6600-4b6a-9c70-12f652ab783c"),
        quantity=Decimal("10"),
        execution_mode=ExecutionMode.LIVE,
    )

    class Registry:
        def matching(self, bar):
            return [config]

    runner = StrategyRunner(publisher, registry=Registry())
    at = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
    for _ in range(3):
        runner.on_bar(Bar("finnhub", "AAPL", 60, at, *(Decimal("100"),) * 4))

    assert len(persisted) == 1
    assert persisted[0].strategy_id == str(config.strategy_id)
    assert persisted[0].previous_state is StrategyState.WAIT
    assert persisted[0].state is StrategyState.FLAT
    assert persisted[0].state_changed is True
    assert persisted[0].metadata["book_id"] == str(config.book_id)
    assert persisted[0].metadata["execution_mode"] == "LIVE"

    first_instance = runner.instance(config)
    assert first_instance.bars_processed == 3
    runner.discard(str(config.strategy_id))
    replacement = runner.instance(config)
    assert replacement is not first_instance
    assert replacement.bars_processed == 0
    assert replacement.machine.state is StrategyState.WAIT


def _sma(interval_seconds: int = 60) -> StrategyResponse:
    return StrategyResponse(
        strategy_id=UUID("16b50db7-d300-4d05-a9bc-3e405a38bcf1"),
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=interval_seconds,
        book_id=UUID("d997fd8f-6600-4b6a-9c70-12f652ab783c"),
        quantity=Decimal("10"),
        execution_mode=ExecutionMode.LIVE,
    )


class _Registry:
    def __init__(self, config: StrategyResponse) -> None:
        self.config = config

    def list(self):
        return [self.config]

    def matching(self, bar: Bar):
        if (
            bar.symbol.upper() == self.config.symbol
            and bar.interval_seconds == self.config.bar_interval_seconds
        ):
            return [self.config]
        return []


class _Worker:
    def __init__(self) -> None:
        self.calls = []

    def enqueue(self, event, price, timestamp) -> bool:
        self.calls.append((event, price, timestamp))
        return True


def _bar(price: str, *, interval: int = 60, minute: int = 0) -> Bar:
    at = datetime(2026, 11, 25, 12, minute, tzinfo=timezone.utc)
    return Bar("finnhub", "AAPL", interval, at, *(Decimal(price),) * 4)


def test_a_state_change_on_a_heartbeat_bar_is_one_event():
    persisted = []
    publisher = _watch(persisted)
    runner = StrategyRunner(publisher, registry=_Registry(_sma()), heartbeat_bars=3)
    for minute, price in enumerate(("1", "2", "3", "1")):
        runner.on_bar(_bar(price, minute=minute))

    assert [event.bar_index for event in persisted] == [2, 3]
    assert persisted[0].state is StrategyState.LONG
    assert persisted[0].state_changed is True
    assert persisted[1].state is StrategyState.FLAT
    assert persisted[1].previous_state is StrategyState.LONG


def test_stale_data_publishes_wait_without_moving_the_position():
    persisted = []
    publisher = _watch(persisted)
    worker = _Worker()
    config = _sma()
    runner = StrategyRunner(publisher, worker, _Registry(config))
    for minute, price in enumerate(("1", "2", "3")):
        runner.on_bar(
            _bar(price, minute=minute),
            execution_price=Decimal(price),
            execution_timestamp=datetime(2026, 11, 25, 12, minute, tzinfo=timezone.utc),
        )

    assert [event.state for event in persisted] == [StrategyState.LONG]
    assert len(worker.calls) == 1
    assert runner.instance(config).machine.state is StrategyState.LONG

    last = datetime(2026, 11, 25, 12, 2, tzinfo=timezone.utc)
    now = last + timedelta(seconds=121)
    runner.mark_stale(now, 120, {("finnhub", "AAPL"): last})
    runner.mark_stale(now, 120, {("finnhub", "AAPL"): last})

    assert persisted[-1].state is StrategyState.WAIT
    assert persisted[-1].previous_state is StrategyState.LONG
    assert persisted[-1].reason == STALE_DATA
    assert persisted[-1].state_changed is True
    assert persisted[-1].timestamp == now
    assert len(persisted) == 2
    assert len(worker.calls) == 1
    assert runner.is_stale("finnhub", "AAPL")
    assert runner.instance(config).machine.state is StrategyState.LONG

    assert runner.begin_quote("finnhub", "AAPL") is True
    quoted_at = datetime(2026, 11, 25, 12, 5, 10, tzinfo=timezone.utc)
    runner.restore_open_intervals("finnhub", "AAPL", set(), quoted_at)

    assert persisted[-1].previous_state is StrategyState.WAIT
    assert persisted[-1].state is StrategyState.LONG
    assert persisted[-1].reason != STALE_DATA
    assert len(worker.calls) == 1
    assert runner.is_stale("finnhub", "AAPL") is False
    assert runner.instance(config).machine.state is StrategyState.LONG


def test_historical_bars_warm_strategy_without_signal_or_execution(monkeypatch):
    monkeypatch.setitem(
        StrategyRunner.on_historical_bar.__globals__,
        "schedule_audit",
        lambda *args, **kwargs: None,
    )
    persisted = []
    publisher = _watch(persisted)
    worker = _Worker()
    config = _sma()
    runner = StrategyRunner(publisher, worker, _Registry(config))

    for minute, price in enumerate(("1", "2", "3")):
        assert runner.on_historical_bar(config, _bar(price, minute=minute)) is True

    strategy = runner.instance(config)
    assert strategy.bars_processed == 3
    assert strategy.machine.state is StrategyState.LONG
    assert persisted == []
    assert worker.calls == []


def test_missing_data_waits_for_threshold_and_publishes_once():
    persisted = []
    publisher = _watch(persisted)
    config = _sma()
    runner = StrategyRunner(publisher, registry=_Registry(config))
    started = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)

    runner.mark_stale(started, 120, {}, missing_after_seconds=240)
    runner.mark_stale(
        started + timedelta(seconds=240),
        120,
        {},
        missing_after_seconds=240,
    )
    assert persisted == []

    detected = started + timedelta(seconds=241)
    runner.mark_stale(detected, 120, {}, missing_after_seconds=240)
    runner.mark_stale(detected, 120, {}, missing_after_seconds=240)

    assert len(persisted) == 1
    assert persisted[0].reason == MISSING_DATA
    assert persisted[0].state is StrategyState.WAIT
    assert persisted[0].state_changed is False
    assert persisted[0].timestamp == detected
    assert runner.suppression_reason("finnhub", "AAPL") == MISSING_DATA
    assert runner.instance(config).machine.state is StrategyState.WAIT


def test_stale_escalates_to_missing_then_recovers_without_trading():
    persisted = []
    publisher = _watch(persisted)
    worker = _Worker()
    config = _sma()
    runner = StrategyRunner(publisher, worker, _Registry(config))
    for minute, price in enumerate(("1", "2", "3")):
        runner.on_bar(
            _bar(price, minute=minute),
            execution_price=Decimal(price),
            execution_timestamp=datetime(2026, 11, 25, 12, minute, tzinfo=timezone.utc),
        )

    last = datetime(2026, 11, 25, 12, 2, tzinfo=timezone.utc)
    runner.mark_stale(
        last + timedelta(seconds=121),
        120,
        {("finnhub", "AAPL"): last},
        missing_after_seconds=240,
    )
    runner.mark_stale(
        last + timedelta(seconds=241),
        120,
        {("finnhub", "AAPL"): last},
        missing_after_seconds=240,
    )

    assert [event.reason for event in persisted[-2:]] == [STALE_DATA, MISSING_DATA]
    assert len(worker.calls) == 1
    assert runner.instance(config).machine.state is StrategyState.LONG

    assert runner.begin_quote("finnhub", "AAPL") is True
    quoted_at = last + timedelta(seconds=242)
    runner.restore_open_intervals("finnhub", "AAPL", set(), quoted_at)
    assert persisted[-1].reason not in {STALE_DATA, MISSING_DATA}
    assert persisted[-1].state is StrategyState.LONG
    assert runner.suppression_reason("finnhub", "AAPL") is None
    assert len(worker.calls) == 1


def test_missing_notifies_each_active_strategy_without_duplicates():
    persisted = []
    publisher = _watch(persisted)
    first = _sma()
    second = first.model_copy(
        update={"strategy_id": UUID("26b50db7-d300-4d05-a9bc-3e405a38bcf2")}
    )

    class Registry:
        def list(self):
            return [first, second]

    runner = StrategyRunner(publisher, registry=Registry())
    started = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
    runner.mark_stale(started, 120, {}, missing_after_seconds=240)
    runner.mark_stale(
        started + timedelta(seconds=241),
        120,
        {},
        missing_after_seconds=240,
    )
    runner.mark_stale(
        started + timedelta(seconds=242),
        120,
        {},
        missing_after_seconds=240,
    )

    assert {event.strategy_id for event in persisted} == {
        str(first.strategy_id),
        str(second.strategy_id),
    }
    assert {event.reason for event in persisted} == {MISSING_DATA}
    assert len(persisted) == 2


def test_the_bar_that_ends_a_stale_gap_can_change_the_position():
    persisted = []
    publisher = _watch(persisted)
    worker = _Worker()
    config = _sma()
    runner = StrategyRunner(publisher, worker, _Registry(config))
    for minute, price in enumerate(("1", "2", "3")):
        runner.on_bar(
            _bar(price, minute=minute),
            execution_price=Decimal(price),
            execution_timestamp=datetime(2026, 11, 25, 12, minute, tzinfo=timezone.utc),
        )
    runner.mark_stale(
        datetime(2026, 11, 25, 12, 5, tzinfo=timezone.utc),
        120,
        {("finnhub", "AAPL"): datetime(2026, 11, 25, 12, 2, tzinfo=timezone.utc)},
    )
    assert runner.begin_quote("finnhub", "AAPL") is True
    runner.on_bar(
        _bar("1", minute=6),
        execution_price=Decimal("1"),
        execution_timestamp=datetime(2026, 11, 25, 12, 6, tzinfo=timezone.utc),
        resume_from_stale=True,
    )

    assert persisted[-1].previous_state is StrategyState.LONG
    assert persisted[-1].state is StrategyState.FLAT
    assert len([event for event in persisted if event.reason == STALE_DATA]) == 1
    assert worker.calls[-1][0].state is StrategyState.FLAT
    assert worker.calls[-1][1] == Decimal("1")


def test_tick_signal_executes_on_the_next_quote():
    worker = _Worker()
    publisher = SignalPublisher(sse_queue_max=4)
    runner = StrategyRunner(publisher, worker, _Registry(_sma(0)))
    opened = None
    for index, price in enumerate(("1", "2", "3", "4")):
        at = datetime(2026, 11, 25, 12, 0, index, tzinfo=timezone.utc)
        runner.on_bar(
            Bar("finnhub", "AAPL", 0, at, *(Decimal(price),) * 4),
            execution_price=Decimal(price),
            execution_timestamp=at,
        )
        if index == 2:
            opened = price
            assert worker.calls == []

    assert opened == "3"
    assert len(worker.calls) == 1
    event, price, _timestamp = worker.calls[0]
    assert event.state is StrategyState.LONG
    assert event.price == 3
    assert price == Decimal("4")


def _drive_to_long(runner: StrategyRunner, *, tick: bool = False) -> None:
    interval = 0 if tick else 60
    for index, price in enumerate(("1", "2", "3", "4") if tick else ("1", "2", "3")):
        at = datetime(2026, 11, 25, 12, 0, index, tzinfo=timezone.utc)
        runner.on_bar(
            Bar("finnhub", "AAPL", interval, at, *(Decimal(price),) * 4),
            execution_price=Decimal(price),
            execution_timestamp=at,
        )


def test_live_order_waits_until_the_signal_insert_succeeds():
    saved = []
    delivered = []
    publisher = _watch(delivered)
    worker = _Worker()

    def submit(record) -> bool:
        saved.append(record)
        return True

    runner = StrategyRunner(
        publisher,
        worker,
        _Registry(_sma()),
        submit_signal=submit,
    )
    _drive_to_long(runner)

    assert delivered == []
    assert worker.calls == []
    assert len(saved) == 1
    runner.release_saved_signal(saved[0], False)
    assert delivered == []
    assert worker.calls == []

    runner.release_saved_signal(saved[0], True)
    assert delivered[0].state is StrategyState.LONG
    assert len(worker.calls) == 1
    assert worker.calls[0][1] == Decimal("3")


def test_a_dropped_signal_is_not_delivered_or_executed():
    delivered = []
    publisher = _watch(delivered)
    worker = _Worker()
    runner = StrategyRunner(
        publisher,
        worker,
        _Registry(_sma()),
        submit_signal=lambda _record: False,
    )
    _drive_to_long(runner)

    assert delivered == []
    assert worker.calls == []


def test_tick_price_does_not_execute_before_insert():
    saved = []
    publisher = SignalPublisher(sse_queue_max=4)
    worker = _Worker()

    def submit(record) -> bool:
        saved.append(record)
        return True

    runner = StrategyRunner(
        publisher,
        worker,
        _Registry(_sma(0)),
        submit_signal=submit,
    )
    _drive_to_long(runner, tick=True)

    assert worker.calls == []
    opened = [record for record in saved if record.event.state is StrategyState.LONG]
    assert opened
    assert opened[0].execution_price is None
    runner.release_saved_signal(opened[0], True)

    assert len(worker.calls) == 1
    assert worker.calls[0][0].state is StrategyState.LONG
    assert worker.calls[0][1] == Decimal("4")


def test_paper_logs_only_after_the_signal_is_saved(caplog):
    from execution.worker import LiveConfig, LiveExecutionWorker

    saved = []
    publisher = SignalPublisher(sse_queue_max=4)
    execution = LiveExecutionWorker(
        LiveConfig(
            trade_action_url="http://trade-action/trade-actions",
            blotter_url="http://blotter/trades",
            queue_max=4,
            close_attempts=1,
            close_retry_seconds=0,
            request_timeout_seconds=1,
        )
    )
    config = _sma().model_copy(update={"execution_mode": ExecutionMode.PAPER})

    def submit(record) -> bool:
        saved.append(record)
        return True

    runner = StrategyRunner(publisher, execution, _Registry(config), submit_signal=submit)
    with caplog.at_level(logging.INFO):
        _drive_to_long(runner)
        assert "outcome=logged" not in caplog.text
        assert execution._queue.empty()
        runner.release_saved_signal(saved[-1], True)

    assert "execution_mode=PAPER" in caplog.text
    assert "outcome=logged" in caplog.text
    assert execution._queue.empty()
    assert execution.enqueued_count == 0
