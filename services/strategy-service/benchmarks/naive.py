"""Naive O(window) indicator updates used only as a baseline in benchmarks."""

from __future__ import annotations

from collections import deque


class NaiveMean:
    """Recompute the window mean from scratch on every update."""

    def __init__(self, window: int) -> None:
        self.window = window
        self.warmup = window
        self._values: deque[float] = deque(maxlen=window)

    def update(self, price: float) -> float | None:
        self._values.append(price)
        if len(self._values) < self.window:
            return None
        return sum(self._values) / self.window


class NaiveStd:
    """Recompute sample standard deviation from scratch on every update."""

    def __init__(self, window: int) -> None:
        self.window = window
        self.warmup = window
        self._values: deque[float] = deque(maxlen=window)

    def update(self, price: float) -> float | None:
        self._values.append(price)
        if len(self._values) < self.window:
            return None
        mean = sum(self._values) / self.window
        variance = sum((value - mean) ** 2 for value in self._values) / (self.window - 1)
        return variance**0.5


class NaiveEma:
    """EMA with the same seed/warmup rules, kept for API parity in the baseline column."""

    def __init__(self, span: int) -> None:
        self.span = span
        self.warmup = span
        self._alpha = 2.0 / (span + 1)
        self._ema: float | None = None
        self._t = -1

    def update(self, price: float) -> float | None:
        self._t += 1
        if self._ema is None:
            self._ema = price
        else:
            self._ema = self._ema + self._alpha * (price - self._ema)
        if self._t < self.span - 1:
            return None
        return self._ema


class NaiveRsi:
    """Wilder RSI recomputed from a full gain/loss window on every update."""

    def __init__(self, period: int = 14) -> None:
        self.period = period
        self.warmup = period + 1
        self._prices: deque[float] = deque()

    def update(self, price: float) -> float | None:
        self._prices.append(price)
        if len(self._prices) <= self.period:
            return None
        while len(self._prices) > self.period + 1:
            self._prices.popleft()
        gains = 0.0
        losses = 0.0
        previous = self._prices[0]
        for current in list(self._prices)[1:]:
            delta = current - previous
            if delta > 0.0:
                gains += delta
            else:
                losses -= delta
            previous = current
        avg_gain = gains / self.period
        avg_loss = losses / self.period
        if avg_loss == 0.0 and avg_gain > 0.0:
            return 100.0
        if avg_loss == 0.0 and avg_gain == 0.0:
            return 50.0
        return 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)


class NaiveDonchian:
    """Prior-window max/min recomputed with Python max/min on every update."""

    def __init__(self, window: int) -> None:
        self.window = window
        self.warmup = window + 1
        self._values: deque[float] = deque()

    def update(self, price: float) -> tuple[float, float] | None:
        band: tuple[float, float] | None = None
        if len(self._values) >= self.window:
            window = list(self._values)[-self.window :]
            band = (max(window), min(window))
        self._values.append(price)
        if len(self._values) > self.window:
            # Keep only what the next update needs.
            while len(self._values) > self.window:
                self._values.popleft()
        return band
