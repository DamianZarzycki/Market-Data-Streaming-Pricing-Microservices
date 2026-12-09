"""Rolling mean and sample standard deviation over a fixed close window."""

from collections import deque

from domain.indicators.period import require_period

RESYNC_EVERY = 5_000
STD_RESYNC_EVERY = 500


class _Ring:
    """The last `window` closes and the sums an update needs in constant time."""

    def __init__(self, window: int) -> None:
        """Allocate an empty ring that retains at most `window` closes."""
        self.window = window
        self.values: deque[float] = deque()
        self.total = 0.0
        self.sumsq = 0.0
        self.updates = 0

    def push(self, price: float) -> None:
        """Append a close, drop the oldest when full, and periodically resync sums."""
        if len(self.values) == self.window:
            self._drop_oldest()
        self._add(price)
        self.updates += 1
        if self.updates % RESYNC_EVERY == 0:
            self._resync()

    def _drop_oldest(self) -> None:
        """Remove the oldest close and subtract it from the running sums."""
        oldest = self.values.popleft()
        self.total -= oldest
        self.sumsq -= oldest * oldest

    def _add(self, price: float) -> None:
        """Append a close and add it to the running sums."""
        self.values.append(price)
        self.total += price
        self.sumsq += price * price

    def _resync(self) -> None:
        """Recompute totals from values to correct floating-point drift."""
        self.total = sum(self.values)
        self.sumsq = sum(value * value for value in self.values)

    @property
    def full(self) -> bool:
        """Return whether the ring holds a complete window of closes."""
        return len(self.values) == self.window


class RollingMean:
    """Mean of the last `window` closes. Ready from t = window - 1."""

    def __init__(self, window: int) -> None:
        """Validate the window and create the backing ring buffer."""
        self.window = require_period(window, minimum=1, name="window")
        self.warmup = self.window
        self._ring = _Ring(self.window)

    def update(self, price: float) -> float | None:
        """Push one close and return the mean once the window is full."""
        self._ring.push(price)
        if not self._ring.full:
            return None
        return self._ring.total / self.window


class RollingStd:
    """Sample standard deviation, ddof = 1. Ready from t = window - 1.

    Maintains a Welford mean/M2 over the sliding window in O(1). Periodic
    recomputation from the window corrects floating-point drift.
    """

    def __init__(self, window: int) -> None:
        """Validate the window and create the backing values buffer."""
        self.window = require_period(window, minimum=2, name="window")
        self.warmup = self.window
        self._values: deque[float] = deque()
        self._mean = 0.0
        self._m2 = 0.0
        self._updates = 0

    def update(self, price: float) -> float | None:
        """Push one close and return the sample std once the window is full."""
        if len(self._values) == self.window:
            oldest = self._values[0]
            self._remove(oldest)
            self._values.popleft()
        self._include(price)
        self._values.append(price)
        self._updates += 1
        if self._updates % STD_RESYNC_EVERY == 0 or self._m2 < 0.0:
            self._resync()
        if len(self._values) < self.window:
            return None
        return (self._m2 / (self.window - 1)) ** 0.5

    def _include(self, price: float) -> None:
        """Fold a new close into the Welford mean and M2."""
        count = len(self._values) + 1
        delta = price - self._mean
        self._mean += delta / count
        self._m2 += delta * (price - self._mean)

    def _remove(self, price: float) -> None:
        """Drop the oldest close from the Welford mean and M2."""
        count = len(self._values)
        if count <= 1:
            self._mean = 0.0
            self._m2 = 0.0
            return
        delta = price - self._mean
        self._mean = (self._mean * count - price) / (count - 1)
        self._m2 -= delta * (price - self._mean)

    def _resync(self) -> None:
        """Recompute mean and M2 from the window to correct drift."""
        count = len(self._values)
        if count == 0:
            self._mean = 0.0
            self._m2 = 0.0
            return
        self._mean = sum(self._values) / count
        self._m2 = sum((value - self._mean) ** 2 for value in self._values)
