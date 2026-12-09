"""Named indicator collection that updates together on each close."""

from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from domain.indicators.donchian import Channel

ReadingValue = float | Channel | None


class Indicator(Protocol):
    """Streaming indicator that consumes closes and reports a reading after warmup."""

    warmup: int

    def update(self, price: float) -> ReadingValue:
        """One close in, the current value out. None means the warmup is not finished."""


@dataclass(frozen=True, slots=True)
class EngineReading:
    """One close applied to every registered indicator."""

    values: dict[str, ReadingValue]
    ready: bool


class IndicatorEngine:
    """Named indicators for one close series. Warm-up and the live stream share this object."""

    def __init__(self) -> None:
        """Create an empty named indicator map."""
        self._indicators: dict[str, Indicator] = {}

    def add(self, name: str, indicator: Indicator) -> None:
        """Register an indicator under a non-empty name for later updates."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("indicator name must be a non-empty string")
        self._indicators[name] = indicator

    @property
    def warmup(self) -> int:
        """Return the longest warmup among registered indicators."""
        return max((indicator.warmup for indicator in self._indicators.values()), default=0)

    def update(self, price: float | Decimal) -> EngineReading:
        """Push one close through every indicator and report readiness."""
        close = float(price)
        values = {name: indicator.update(close) for name, indicator in self._indicators.items()}
        ready = bool(values) and all(value is not None for value in values.values())
        return EngineReading(values, ready)
