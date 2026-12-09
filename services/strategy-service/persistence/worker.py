"""Bounded async queue that persists bars and signals without blocking producers."""

import asyncio
import logging
import time
from collections.abc import Callable

from market_data.bars.bar_builder import Bar
from persistence.records import BarRecord, SignalRecord
from persistence.repositories import StrategyRepository
from api.schemas import SignalUpdateEvent
from shared.trading_shared.enums import EventType, Severity
from observability.audit import schedule_audit, strategy_context_from, strategy_message

PersistTask = BarRecord | SignalRecord


class PersistenceWorker:
    """Non-blocking producer API with one async database consumer."""

    def __init__(
        self,
        repository: StrategyRepository,
        *,
        queue_max: int,
        backlog_threshold: int | None = None,
        retry_delay: float = 0.1,
        on_signal_saved: Callable[[SignalRecord, bool], None] | None = None,
    ) -> None:
        """Create the bounded persistence queue and backlog audit thresholds."""
        self._repository = repository
        self.on_signal_saved = on_signal_saved
        self._queue: asyncio.Queue[PersistTask | None] = asyncio.Queue(maxsize=queue_max)
        self._queue_max = queue_max
        self._backlog_threshold = (
            max(1, int(queue_max * 0.8))
            if backlog_threshold is None
            else backlog_threshold
        )
        self._retry_delay = retry_delay
        self._last_full_log = 0.0
        self._last_backlog_log = 0.0
        self.enqueued_count = 0
        self.persisted_count = 0
        self.dropped_count = 0
        self.error_count = 0

    @property
    def queue_depth(self) -> int:
        """Return the current number of tasks waiting in the persistence queue."""
        return self._queue.qsize()

    def enqueue_bar(self, bar: Bar) -> bool:
        """Queue a closed bar for persistence and return whether it was accepted."""
        return self._enqueue(BarRecord.from_bar(bar))

    def enqueue_signal(self, signal: SignalUpdateEvent | SignalRecord) -> bool:
        """Queue a signal for persistence and return whether it was accepted."""
        record = signal if isinstance(signal, SignalRecord) else SignalRecord(signal)
        return self._enqueue(record)

    def _enqueue(self, task: PersistTask) -> bool:
        """Put a task on the queue or drop it and audit when the queue is full."""
        try:
            self._queue.put_nowait(task)
        except asyncio.QueueFull:
            self.dropped_count += 1
            now = time.monotonic()
            if now - self._last_full_log >= 5:
                self._last_full_log = now
                logging.warning(
                    "Strategy persistence queue full depth=%s dropped=%s",
                    self.queue_depth,
                    self.dropped_count,
                )
            self._audit_backlog(task, queue_full=True)
            return False
        self.enqueued_count += 1
        self._audit_backlog(task, queue_full=False)
        return True

    def _audit_backlog(self, task: PersistTask, *, queue_full: bool) -> None:
        """Rate-limit a warning audit when the queue is full or above the backlog threshold."""
        depth = self.queue_depth
        if not queue_full and depth <= self._backlog_threshold:
            return
        now = time.monotonic()
        if now - self._last_backlog_log < 5:
            return
        self._last_backlog_log = now
        payload = {
            "depth": depth,
            "threshold": self._backlog_threshold,
            "queue_max": self._queue_max,
            "queue_full": queue_full,
        }
        entity_id = ""
        if isinstance(task, SignalRecord):
            payload.update(strategy_context_from(task.event))
            entity_id = task.event.strategy_id
        else:
            payload.update(
                {
                    "provider": task.provider,
                    "symbol": task.symbol,
                    "interval": f"{task.interval_seconds}s",
                }
            )
        schedule_audit(
            EventType.PERSISTENCE_QUEUE_BACKLOG,
            Severity.WARNING,
            strategy_message("Strategy persistence queue backlog", payload),
            entity_id=entity_id,
            payload=payload,
        )

    async def run(self) -> None:
        """Consume persistence tasks until a stop sentinel is received."""
        while True:
            task = await self._queue.get()
            try:
                if task is None:
                    return
                await self._persist_with_retry(task)
            finally:
                self._queue.task_done()

    async def stop(self) -> None:
        """Enqueue a stop sentinel so the consumer loop can exit."""
        await self._queue.put(None)

    async def _persist_with_retry(self, task: PersistTask) -> None:
        """Persist a bar or signal once, retrying a single time on failure."""
        inserted = False
        saved = False
        for attempt in range(2):
            try:
                if isinstance(task, BarRecord):
                    await self._repository.save_bar(task)
                    self.persisted_count += 1
                    return
                inserted = await self._repository.save_signal(task)
                self.persisted_count += 1
                saved = True
                break
            except asyncio.CancelledError:
                raise
            except Exception:
                if attempt == 0:
                    await asyncio.sleep(self._retry_delay)
                    continue
                self.error_count += 1
                logging.exception("Failed to persist strategy task after retry")
                if isinstance(task, SignalRecord):
                    self._notify_signal(task, False)
                return
        if saved and isinstance(task, SignalRecord):
            self._notify_signal(task, inserted is True)

    def _notify_signal(self, record: SignalRecord, inserted: bool) -> None:
        """Tell the runner whether this signal row was inserted."""
        callback = self.on_signal_saved
        if callback is None:
            return
        callback(record, inserted)

    def health_view(self) -> dict[str, int]:
        """Return queue depth and persistence counters for health checks."""
        return {
            "persistence_queue_depth": self.queue_depth,
            "persistence_enqueued": self.enqueued_count,
            "persistence_persisted": self.persisted_count,
            "persistence_dropped": self.dropped_count,
            "persistence_errors": self.error_count,
        }
