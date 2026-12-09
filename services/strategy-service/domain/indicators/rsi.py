"""Wilder relative strength index over a close series."""

from domain.indicators.period import require_period


class Rsi:
    """Wilder RSI, alpha = 1 / n. The first change seeds the averages. Ready from t = n."""

    def __init__(self, period: int = 14) -> None:
        """Validate the period and initialize gain/loss smoothing state."""
        self.period = require_period(period, minimum=1, name="period")
        self.warmup = self.period + 1
        self._alpha = 1.0 / period
        self._previous: float | None = None
        self._avg_gain: float | None = None
        self._avg_loss: float | None = None
        self._t = -1

    def update(self, price: float) -> float | None:
        """Fold one close into Wilder averages and return RSI once ready."""
        self._t += 1
        if self._previous is None:
            self._previous = price
            return None
        gain, loss = self._gain_and_loss(price - self._previous)
        self._previous = price
        avg_gain = self._smooth(self._avg_gain, gain, self._alpha)
        avg_loss = self._smooth(self._avg_loss, loss, self._alpha)
        self._avg_gain = avg_gain
        self._avg_loss = avg_loss
        if self._t < self.period:
            return None
        return self._reading(avg_gain, avg_loss)


    @staticmethod
    def _gain_and_loss(delta: float) -> tuple[float, float]:
        """Split a close-to-close change into non-negative gain and loss components."""
        if delta > 0.0:
            return delta, 0.0
        if delta < 0.0:
            return 0.0, -delta
        return 0.0, 0.0


    @staticmethod
    def _smooth(previous: float | None, sample: float, alpha: float) -> float:
        """Seed or exponentially smooth one gain or loss sample."""
        if previous is None:
            return sample
        return previous + alpha * (sample - previous)

    @staticmethod
    def _reading(avg_gain: float, avg_loss: float) -> float:
        """Convert smoothed average gain and loss into an RSI value."""
        if avg_loss == 0.0 and avg_gain > 0.0:
            return 100.0
        if avg_loss == 0.0 and avg_gain == 0.0:
            return 50.0
        return 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
