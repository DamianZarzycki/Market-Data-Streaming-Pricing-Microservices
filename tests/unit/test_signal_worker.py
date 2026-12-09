import asyncio
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from market_data.bars.bar_builder import Bar
from persistence.worker import PersistenceWorker
from api.schemas import SignalUpdateEvent
from domain.state_machine import StrategyState


def _event(index: int = 0) -> SignalUpdateEvent:
    return SignalUpdateEvent(
        strategy_id="sma_cross:finnhub:AAPL:60s",
        strategy_type="sma_cross",
        provider="finnhub",
        symbol="AAPL",
        interval="60s",
        bar_index=index,
        timestamp=datetime(2026, 11, 25, tzinfo=timezone.utc),
        previous_state=StrategyState.WAIT,
        state=StrategyState.FLAT,
        state_changed=True,
        price=100,
    )


class Repository:
    def __init__(self, *, slow: bool = False, fail_indexes: set[int] | None = None):
        self.slow = slow
        self.fail_indexes = fail_indexes or set()
        self.bars = []
        self.signals = []

    async def save_bar(self, record):
        if self.slow:
            await asyncio.sleep(0.05)
        self.bars.append(record)

    async def save_signal(self, record):
        if self.slow:
            await asyncio.sleep(0.05)
        if record.event.bar_index in self.fail_indexes:
            raise RuntimeError("database down")
        self.signals.append(record)


def test_enqueue_is_immediate_with_a_slow_repository():
    worker = PersistenceWorker(Repository(slow=True), queue_max=2)
    started = time.perf_counter()
    assert worker.enqueue_signal(_event()) is True
    assert time.perf_counter() - started < 0.001


def test_worker_drains_tasks_before_sentinel():
    async def run():
        repository = Repository()
        worker = PersistenceWorker(repository, queue_max=4)
        worker.enqueue_signal(_event(0))
        worker.enqueue_bar(
            Bar(
                "finnhub",
                "AAPL",
                60,
                datetime(2026, 11, 25, tzinfo=timezone.utc),
                *(Decimal("100"),) * 4,
            )
        )
        task = asyncio.create_task(worker.run())
        await worker.stop()
        await task
        assert len(repository.signals) == 1
        assert len(repository.bars) == 1
        assert worker.persisted_count == 2

    asyncio.run(run())


def test_full_queue_drops_and_errors_do_not_stop_next_task():
    worker = PersistenceWorker(Repository(), queue_max=1)
    assert worker.enqueue_signal(_event(0)) is True
    assert worker.enqueue_signal(_event(1)) is False
    assert worker.dropped_count == 1

    async def run():
        repository = Repository(fail_indexes={0})
        resilient = PersistenceWorker(repository, queue_max=3, retry_delay=0)
        resilient.enqueue_signal(_event(0))
        resilient.enqueue_signal(_event(1))
        task = asyncio.create_task(resilient.run())
        await resilient.stop()
        await task
        assert resilient.error_count == 1
        assert [item.event.bar_index for item in repository.signals] == [1]

    asyncio.run(run())


class _ResultRepository:
    def __init__(self, result):
        self.result = result
        self.signals = []

    async def save_signal(self, record):
        if self.result == "boom":
            raise RuntimeError("database down")
        self.signals.append(record)
        return self.result


def _run_signal(worker):
    async def run():
        task = asyncio.create_task(worker.run())
        await worker.stop()
        await task

    asyncio.run(run())


def test_release_is_called_only_after_the_insert_result():
    released = []
    worker = PersistenceWorker(
        _ResultRepository(True),
        queue_max=4,
        on_signal_saved=lambda record, inserted: released.append((record.event.bar_index, inserted)),
    )
    assert worker.enqueue_signal(_event(0)) is True
    _run_signal(worker)
    assert released == [(0, True)]

    released.clear()
    conflicted = PersistenceWorker(
        _ResultRepository(False),
        queue_max=4,
        on_signal_saved=lambda record, inserted: released.append(inserted),
    )
    conflicted.enqueue_signal(_event(1))
    _run_signal(conflicted)
    assert released == [False]

    released.clear()
    failed = PersistenceWorker(
        _ResultRepository("boom"),
        queue_max=4,
        retry_delay=0,
        on_signal_saved=lambda record, inserted: released.append(inserted),
    )
    failed.enqueue_signal(_event(2))
    _run_signal(failed)
    assert released == [False]
    assert failed.error_count == 1


def test_a_full_persistence_queue_does_not_release_the_signal():
    released = []
    worker = PersistenceWorker(
        _ResultRepository(True),
        queue_max=1,
        on_signal_saved=lambda record, inserted: released.append(inserted),
    )
    assert worker.enqueue_signal(_event(0)) is True
    assert worker.enqueue_signal(_event(1)) is False
    assert released == []
