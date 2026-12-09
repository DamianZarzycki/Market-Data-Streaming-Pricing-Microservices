"""Exponential moving average over a close series."""

from domain.indicators.period import require_period


class Ema:
    """Exponential mean, adjust=False. The first close is the seed. Ready from t = span - 1."""

    def __init__(self, span: int) -> None:
        """Validate the span and initialize the EMA seed state."""
        self.span = require_period(span, minimum=1, name="span")
        self.warmup = self.span
        self._alpha = 2.0 / (span + 1)
        self._ema: float | None = None
        self._t = -1

    def update(self, price: float) -> float | None:
        """Fold one close into the EMA and return it once warmup is complete."""
        self._t += 1
        self._ema = _next_ema(self._ema, price, self._alpha)
        if self._t < self.span - 1:
            return None
        return self._ema


def _next_ema(previous: float | None, price: float, alpha: float) -> float:
    """Return the seeded price or the recursively smoothed EMA value."""
    if previous is None:
        return price
    return previous + alpha * (price - previous)
