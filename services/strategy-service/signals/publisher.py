"""In-process publisher that fans confirmed signal updates out to SSE subscribers."""

import asyncio
import logging
import threading
import uuid
from dataclasses import dataclass

from api.schemas import SignalUpdateEvent


@dataclass(frozen=True, slots=True)
class Subscriber:
    """One SSE consumer identified by a short id and a bounded event queue."""

    id: str
    queue: asyncio.Queue[SignalUpdateEvent | None]


class SignalPublisher:
    """Fan out events without allowing slow consumers to block bar processing."""

    def __init__(self, *, sse_queue_max: int) -> None:
        """Configure the per-subscriber queue size for live signal frames."""
        self._sse_queue_max = sse_queue_max
        self._subscribers: set[Subscriber] = set()
        self._latest: dict[str, SignalUpdateEvent] = {}
        self._lock = threading.Lock()
        self.sse_dropped = 0

    def subscribe(self) -> Subscriber:
        """Register a new SSE subscriber and return its queue handle."""
        subscriber = Subscriber(
            id=str(uuid.uuid4())[:8],
            queue=asyncio.Queue(maxsize=self._sse_queue_max),
        )
        with self._lock:
            self._subscribers.add(subscriber)
        return subscriber

    def unsubscribe(self, subscriber: Subscriber) -> None:
        """Remove a subscriber so it no longer receives published events."""
        with self._lock:
            self._subscribers.discard(subscriber)

    def subscriber_count(self) -> int:
        """Return how many SSE subscribers are currently registered."""
        with self._lock:
            return len(self._subscribers)

    def deliver(self, event: SignalUpdateEvent) -> None:
        """Store the latest event and offer it to current SSE subscribers."""
        with self._lock:
            self._latest[event.strategy_id] = event
            subscribers = tuple(self._subscribers)
        for subscriber in subscribers:
            self._offer_sse(subscriber, event)

    def latest(
        self,
        *,
        strategy_id: str | None = None,
        symbol: str | None = None,
    ) -> list[SignalUpdateEvent]:
        """Return the latest cached events, optionally filtered by strategy or symbol."""
        with self._lock:
            events = tuple(self._latest.values())
        return [
            event
            for event in events
            if (strategy_id is None or event.strategy_id == strategy_id)
            and (symbol is None or event.symbol.upper() == symbol.upper())
        ]

    def forget(self, strategy_id: str) -> None:
        """Drop the cached latest event for a strategy that was removed."""
        with self._lock:
            self._latest.pop(str(strategy_id), None)

    def _offer_sse(self, subscriber: Subscriber, event: SignalUpdateEvent) -> None:
        """Offer an event to one subscriber, dropping the oldest frame if the queue is full."""
        try:
            subscriber.queue.put_nowait(event)
            return
        except asyncio.QueueFull:
            self.sse_dropped += 1
            logging.warning("Slow signal subscriber id=%s; dropping oldest frame", subscriber.id)
        try:
            subscriber.queue.get_nowait()
        except asyncio.QueueEmpty:
            pass
        try:
            subscriber.queue.put_nowait(event)
        except asyncio.QueueFull:
            logging.warning("Signal subscriber queue remained full id=%s", subscriber.id)

    async def iter_events(self, subscriber: Subscriber):
        """Yield SSE frames for a subscriber until closed, including heartbeat comments."""
        try:
            while True:
                try:
                    event = await asyncio.wait_for(subscriber.queue.get(), timeout=15)
                except TimeoutError:
                    yield ": heartbeat\n\n"
                    continue
                if event is None:
                    break
                payload = event.model_dump_json()
                yield f"event: signal_update\ndata: {payload}\n\n"
        finally:
            self.unsubscribe(subscriber)

    def close(self) -> None:
        """Signal every subscriber to stop by enqueueing a None sentinel."""
        with self._lock:
            subscribers = tuple(self._subscribers)
        for subscriber in subscribers:
            try:
                subscriber.queue.put_nowait(None)
            except asyncio.QueueFull:
                try:
                    subscriber.queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                subscriber.queue.put_nowait(None)
