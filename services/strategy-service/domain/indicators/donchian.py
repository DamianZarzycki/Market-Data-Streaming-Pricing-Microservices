"""Donchian channel of prior highs and lows over a fixed close window."""

from collections import deque
from dataclasses import dataclass

from domain.indicators.period import require_period


@dataclass(frozen=True, slots=True)
class Channel:
    """Band taken from closes that are already in the past."""

    upper: float
    lower: float


class _Extreme:
    """Front of the deque is the extreme of the prices that are still inside the window."""

    def __init__(self, *, keep_high: bool) -> None:
        """Track either running highs or lows inside the sliding window."""
        self._keep_high = keep_high
        self._queue: deque[tuple[int, float]] = deque()

    def expire(self, oldest: int) -> None:
        """Drop queued prices whose index falls outside the active window."""
        while self._queue and self._queue[0][0] < oldest:
            self._queue.popleft()

    def front(self) -> float:
        """Return the current extreme price at the front of the deque."""
        return self._queue[0][1]

    def push(self, index: int, price: float) -> None:
        """Insert a price while removing dominated candidates from the back."""
        while self._queue and self._is_replaced_by(price):
            self._queue.pop()
        self._queue.append((index, price))

    def _is_replaced_by(self, price: float) -> bool:
        """Return whether the newest price dominates the candidate at the back."""
        previous = self._queue[-1][1]
        if self._keep_high:
            return previous <= price
        return previous >= price


class Donchian:
    """Upper and lower band of the previous `window` closes. The current close is excluded."""

    def __init__(self, window: int) -> None:
        """Validate the window and create high/low extreme trackers."""
        self.window = require_period(window, minimum=1, name="window")
        self.warmup = self.window + 1
        self._upper = _Extreme(keep_high=True)
        self._lower = _Extreme(keep_high=False)
        self._count = 0

    def update(self, price: float) -> Channel | None:
        """Return the prior-window channel, then remember the current close."""
        band = self._band_so_far()
        self._remember(price)
        return band

    def _band_so_far(self) -> Channel | None:
        """Build the channel from prices already in the window, if enough exist."""
        if self._count < self.window:
            return None
        oldest = self._count - self.window
        self._upper.expire(oldest)
        self._lower.expire(oldest)
        return Channel(self._upper.front(), self._lower.front())

    def _remember(self, price: float) -> None:
        """Push the current close into both extreme trackers and advance the index."""
        self._upper.push(self._count, price)
        self._lower.push(self._count, price)
        self._count += 1
