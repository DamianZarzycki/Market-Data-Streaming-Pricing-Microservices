"""Benchmark replay latency, long-run advance cost, memory, and cProfile hot spots."""

from __future__ import annotations

import cProfile
import gc
import pstats
import statistics
import time
import tracemalloc
from dataclasses import asdict, dataclass
from io import StringIO
from pathlib import Path

import domain.strategies  # noqa: F401
from benchmarks.harness import percentile
from domain.indicators.donchian import Donchian
from domain.indicators.ema import Ema
from domain.indicators.engine import IndicatorEngine
from domain.indicators.rolling import RollingMean, RollingStd
from domain.indicators.rsi import Rsi
from domain.strategies.base import BaseStrategy
from orchestration.replay import run_replay

SERVICE_ROOT = Path(__file__).resolve().parents[1]

TARGET_REPLAY_P95_MS = 50.0
TARGET_MILLION_SECONDS = 10.0
TARGET_INDICATOR_BYTES = 32 * 1024
STRATEGY_MEMORY_GROWTH = 10

DEFAULT_REPLAY_PRICES = 10_000
DEFAULT_REPLAY_REPEATS = 30
DEFAULT_MILLION_BARS = 1_000_000
DEFAULT_MEMORY_CHECKPOINT = 1_000


@dataclass(frozen=True, slots=True)
class ReplayLatencyResult:
    """Replay CPU cost for a fixed close series."""

    prices: int
    repeats: int
    min_ms: float
    median_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float
    target_p95_ms: float
    passed: bool

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class MillionAdvanceResult:
    """Wall time for one million strategy advances."""

    strategy_type: str
    bars: int
    repeats: int
    min_seconds: float
    median_seconds: float
    target_seconds: float
    passed: bool

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class MemoryResult:
    """tracemalloc snapshots for indicators and a full strategy."""

    indicator_bytes_after_1k: int
    indicator_bytes_after_1m: int
    indicator_target_bytes: int
    indicator_passed: bool
    strategy_type: str
    strategy_bytes_after_1k: int
    strategy_bytes_after_1m: int
    strategy_growth_limit: int
    strategy_passed: bool

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ProfileHotspot:
    """One cProfile row ranked by tottime."""

    function: str
    tottime: float
    cumtime: float
    ncalls: str

    def as_dict(self) -> dict:
        return asdict(self)


def _price(index: int) -> float:
    return 100.0 + (index % 11)


def _prices(count: int) -> list[float]:
    return [_price(index) for index in range(count)]


def run_replay_latency(
    *,
    prices: int = DEFAULT_REPLAY_PRICES,
    repeats: int = DEFAULT_REPLAY_REPEATS,
) -> ReplayLatencyResult:
    """Time `run_replay` after one untimed pass and report min, median, and percentiles."""
    series = _prices(prices)

    def once() -> None:
        strategy = BaseStrategy.create("sma_cross", {})
        run_replay(strategy, series)

    once()
    samples_ms: list[float] = []
    for _ in range(repeats):
        started = time.perf_counter_ns()
        once()
        samples_ms.append((time.perf_counter_ns() - started) / 1e6)
    p50 = percentile(samples_ms, 50)
    p95 = percentile(samples_ms, 95)
    p99 = percentile(samples_ms, 99)
    return ReplayLatencyResult(
        prices=prices,
        repeats=repeats,
        min_ms=round(min(samples_ms), 3),
        median_ms=round(statistics.median(samples_ms), 3),
        p50_ms=round(p50, 3),
        p95_ms=round(p95, 3),
        p99_ms=round(p99, 3),
        max_ms=round(max(samples_ms), 3),
        target_p95_ms=TARGET_REPLAY_P95_MS,
        passed=p95 <= TARGET_REPLAY_P95_MS,
    )


def _profile_hotspots(profiler: cProfile.Profile, *, limit: int) -> list[ProfileHotspot]:
    """Return the top `limit` functions from a finished profiler by tottime."""
    stream = StringIO()
    stats = pstats.Stats(profiler, stream=stream)
    stats.sort_stats("tottime")
    rows: list[ProfileHotspot] = []
    for (filename, line, name), (cc, nc, tt, ct, _callers) in stats.stats.items():
        path = Path(filename)
        try:
            display = path.resolve().relative_to(SERVICE_ROOT).as_posix()
        except ValueError:
            display = path.name
        label = f"{display}:{line}:{name}"
        rows.append(
            ProfileHotspot(
                function=label,
                tottime=round(tt, 6),
                cumtime=round(ct, 6),
                ncalls=str(nc) if nc == cc else f"{nc}/{cc}",
            )
        )
    rows.sort(key=lambda row: row.tottime, reverse=True)
    return rows[:limit]


def run_million_advance(
    *,
    bars: int = DEFAULT_MILLION_BARS,
    strategy_type: str = "sma_cross",
    repeats: int = 5,
) -> MillionAdvanceResult:
    """Time `repeats` full advances after one untimed pass. Pass on the median."""
    if repeats < 1:
        raise ValueError(f"repeats must be >= 1, got {repeats}")

    def once() -> None:
        strategy = BaseStrategy.create(strategy_type, {})
        for index in range(bars):
            strategy.advance(_price(index))

    once()
    samples: list[float] = []
    for _ in range(repeats):
        started = time.perf_counter_ns()
        once()
        samples.append((time.perf_counter_ns() - started) / 1e9)
    median_seconds = statistics.median(samples)
    return MillionAdvanceResult(
        strategy_type=strategy_type,
        bars=bars,
        repeats=repeats,
        min_seconds=round(min(samples), 6),
        median_seconds=round(median_seconds, 6),
        target_seconds=TARGET_MILLION_SECONDS,
        passed=median_seconds <= TARGET_MILLION_SECONDS,
    )


def _indicator_live_bytes() -> int:
    snapshot = tracemalloc.take_snapshot()
    return sum(
        trace.size
        for trace in snapshot.traces
        if any("indicators" in frame.filename for frame in trace.traceback)
    )


def _domain_live_bytes() -> int:
    gc.collect()
    snapshot = tracemalloc.take_snapshot()
    return sum(
        trace.size
        for trace in snapshot.traces
        if any("strategy-service/domain" in frame.filename for frame in trace.traceback)
    )


def run_memory(
    *,
    checkpoint: int = DEFAULT_MEMORY_CHECKPOINT,
    bars: int = DEFAULT_MILLION_BARS,
    strategy_type: str = "sma_cross",
) -> MemoryResult:
    """Measure indicator and strategy memory after 1k and 1M closes."""
    engine = IndicatorEngine()
    engine.add("sma", RollingMean(20))
    engine.add("std", RollingStd(20))
    engine.add("ema", Ema(12))
    engine.add("rsi", Rsi(14))
    engine.add("donchian", Donchian(20))

    tracemalloc.start()
    try:
        for index in range(checkpoint):
            engine.update(_price(index))
        indicator_1k = _indicator_live_bytes()
        for index in range(checkpoint, bars):
            engine.update(_price(index))
        indicator_1m = _indicator_live_bytes()
    finally:
        tracemalloc.stop()

    strategy = BaseStrategy.create(strategy_type, {})
    tracemalloc.start()
    try:
        for index in range(checkpoint):
            strategy.advance(_price(index))
        strategy_1k = _domain_live_bytes()
        for index in range(checkpoint, bars):
            strategy.advance(_price(index))
        strategy_1m = _domain_live_bytes()
    finally:
        tracemalloc.stop()

    indicator_passed = (
        indicator_1k <= TARGET_INDICATOR_BYTES and indicator_1m <= TARGET_INDICATOR_BYTES
    )
    strategy_passed = strategy_1k > 0 and strategy_1m <= strategy_1k * STRATEGY_MEMORY_GROWTH
    return MemoryResult(
        indicator_bytes_after_1k=indicator_1k,
        indicator_bytes_after_1m=indicator_1m,
        indicator_target_bytes=TARGET_INDICATOR_BYTES,
        indicator_passed=indicator_passed,
        strategy_type=strategy_type,
        strategy_bytes_after_1k=strategy_1k,
        strategy_bytes_after_1m=strategy_1m,
        strategy_growth_limit=STRATEGY_MEMORY_GROWTH,
        strategy_passed=strategy_passed,
    )


def run_profile(
    *,
    bars: int = 100_000,
    strategy_type: str = "sma_cross",
) -> list[ProfileHotspot]:
    """Profile one strategy advance loop and return the top three functions by tottime."""
    strategy = BaseStrategy.create(strategy_type, {})
    profiler = cProfile.Profile()
    profiler.enable()
    for index in range(bars):
        strategy.advance(_price(index))
    profiler.disable()
    return _profile_hotspots(profiler, limit=3)


def replay_suite_passed(
    replay: ReplayLatencyResult,
    million: MillionAdvanceResult,
    memory: MemoryResult,
) -> bool:
    """Return True when replay, million-advance, and memory targets are met."""
    return replay.passed and million.passed and memory.indicator_passed and memory.strategy_passed


if __name__ == "__main__":
    replay = run_replay_latency()
    million = run_million_advance()
    memory = run_memory()
    hotspots = run_profile()
    print(replay)
    print(million)
    print(memory)
    for hotspot in hotspots:
        print(hotspot)
    raise SystemExit(0 if replay_suite_passed(replay, million, memory) else 1)
