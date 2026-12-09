"""In-process rolling-window metrics for quotes, bars, updates, and signal latency."""

import threading
from collections import deque
from collections.abc import Iterable, Sequence

from shared.trading_shared.env import env_int

WINDOW = env_int("STRATEGY_METRICS_WINDOW", 10000, minimum=1)


def _percentile(ordered: Sequence[float], pct: int) -> float:
    """Interpolate the given percentile from a non-empty ascending sample sequence."""
    if not ordered:
        raise ValueError("percentile requires at least one sample")
    if not 0 <= pct <= 100:
        raise ValueError(f"percentile must be between 0 and 100, got {pct}")
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100) * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def _summary(samples: Sequence[float]) -> dict[str, int | float | None]:
    """Summarize latency samples as count plus p50, p95, p99, and max in milliseconds."""
    if not samples:
        return {
            "count": 0,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
        }
    ordered = sorted(samples)
    return {
        "count": len(ordered),
        "p50_ms": round(_percentile(ordered, 50), 3),
        "p95_ms": round(_percentile(ordered, 95), 3),
        "p99_ms": round(_percentile(ordered, 99), 3),
        "max_ms": round(ordered[-1], 3),
    }


class _StrategyWindow:
    """Per-strategy rolling samples for update duration, latency, and signal counts."""

    def __init__(self, maxlen: int) -> None:
        """Allocate bounded deques for one strategy's rolling metrics window."""
        self.update_ms: deque[float] = deque(maxlen=maxlen)
        self.latency_ms: deque[float] = deque(maxlen=maxlen)
        self.signals_published = 0

    def clear(self) -> None:
        """Reset sample deques and the published-signal counter for this strategy."""
        self.update_ms.clear()
        self.latency_ms.clear()
        self.signals_published = 0


class StrategyMetrics:
    """Thread-safe process metrics for the strategy service and individual strategies."""

    def __init__(self, window: int = WINDOW) -> None:
        """Create rolling windows and counters for the given sample capacity."""
        if window < 1:
            raise ValueError(f"window must be >= 1, got {window}")
        self.window = window
        self._lock = threading.Lock()
        self._update_ms: deque[float] = deque(maxlen=window)
        self._latency_ms: deque[float] = deque(maxlen=window)
        self._strategies: dict[str, _StrategyWindow] = {}
        self.quotes_processed = 0
        self.bars_closed = 0
        self.signals_published = 0

    def record_quote(self) -> None:
        """Increment the accepted-quote counter."""
        with self._lock:
            self.quotes_processed += 1

    def record_bar(self) -> None:
        """Increment the closed-bar counter."""
        with self._lock:
            self.bars_closed += 1

    def open_strategy(self, strategy_id: str) -> None:
        """Ensure a rolling window exists for the given strategy id."""
        with self._lock:
            self._strategies.setdefault(str(strategy_id), _StrategyWindow(self.window))

    def close_strategy(self, strategy_id: str) -> None:
        """Remove the rolling window for a strategy that is no longer active."""
        with self._lock:
            self._strategies.pop(str(strategy_id), None)

    def replace_strategies(self, strategy_ids: Iterable[str]) -> None:
        """Rebuild the strategy window map to match the provided active ids."""
        ids = {str(strategy_id) for strategy_id in strategy_ids}
        with self._lock:
            self._strategies = {
                strategy_id: self._strategies.get(strategy_id)
                or _StrategyWindow(self.window)
                for strategy_id in ids
            }

    def record_strategy_update(
        self,
        seconds: float,
        strategy_id: str | None = None,
    ) -> None:
        """Record how long one strategy update took, in milliseconds."""
        milliseconds = max(0.0, seconds * 1000)
        with self._lock:
            self._update_ms.append(milliseconds)
            strategy = self._strategies.get(str(strategy_id))
            if strategy is not None:
                strategy.update_ms.append(milliseconds)

    def record_signal(
        self,
        latency_seconds: float | None,
        strategy_id: str | None = None,
    ) -> None:
        """Count a published signal and optionally record quote-to-signal latency."""
        with self._lock:
            self.signals_published += 1
            strategy = self._strategies.get(str(strategy_id))
            if strategy is not None:
                strategy.signals_published += 1
            if latency_seconds is not None:
                milliseconds = max(0.0, latency_seconds * 1000)
                self._latency_ms.append(milliseconds)
                if strategy is not None:
                    strategy.latency_ms.append(milliseconds)

    def snapshot(self) -> dict:
        """Return service-level counters and percentile summaries for the current window."""
        with self._lock:
            quotes_processed = self.quotes_processed
            bars_closed = self.bars_closed
            signals_published = self.signals_published
            update_ms = tuple(self._update_ms)
            latency_ms = tuple(self._latency_ms)
        return {
            "service": "strategy-service",
            "window": self.window,
            "quotes_processed": quotes_processed,
            "bars_closed": bars_closed,
            "signals_published": signals_published,
            "strategy_update": _summary(update_ms),
            "quote_to_signal": _summary(latency_ms),
        }

    def snapshot_strategy(self, strategy_id: str) -> dict | None:
        """Return per-strategy metrics, or None when that strategy has no window."""
        strategy_key = str(strategy_id)
        with self._lock:
            strategy = self._strategies.get(strategy_key)
            if strategy is None:
                return None
            signals_published = strategy.signals_published
            update_ms = tuple(strategy.update_ms)
            latency_ms = tuple(strategy.latency_ms)
        return {
            "strategy_id": strategy_key,
            "window": self.window,
            "signals_published": signals_published,
            "strategy_update": _summary(update_ms),
            "quote_to_signal": _summary(latency_ms),
        }

    def reset(self) -> None:
        """Clear all service and per-strategy counters and sample windows."""
        with self._lock:
            self.quotes_processed = 0
            self.bars_closed = 0
            self.signals_published = 0
            self._update_ms.clear()
            self._latency_ms.clear()
            for strategy in self._strategies.values():
                strategy.clear()


metrics = StrategyMetrics()
