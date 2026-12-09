"""Benchmark single-strategy latency and multi-strategy throughput."""

from __future__ import annotations

import statistics
from dataclasses import asdict, dataclass

import domain.strategies  # noqa: F401
from benchmarks.harness import measure_each_us, run_timed, summarize_us
from domain.strategies.base import BaseStrategy

TARGET_P50_US = 5.0
TARGET_P99_US = 50.0
TARGET_THROUGHPUT = 50_000.0
SLOW_UPDATE_US = 100.0

DEFAULT_LATENCY_CALLS = 100_000
DEFAULT_THROUGHPUT_BARS = 100_000
DEFAULT_WARMUP = 1_000

STRATEGY_CASES: list[tuple[str, dict]] = [
    ("sma_cross", {}),
    ("ema_cross", {}),
    ("rsi_reversion", {}),
    ("donchian_breakout", {}),
    ("bollinger_reversion", {}),
]


@dataclass(frozen=True, slots=True)
class StrategyLatencyResult:
    """Per-advance latency percentiles for one strategy type."""

    strategy_type: str
    calls: int
    p50_us: float
    p95_us: float
    p99_us: float
    max_us: float
    slow_updates: int
    target_p50_us: float
    target_p99_us: float
    passed: bool

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class MultiStrategyResult:
    """Throughput when five strategies share one close stream."""

    strategies: int
    bars: int
    min_bars_per_second: float
    median_bars_per_second: float
    target_bars_per_second: float
    passed: bool

    def as_dict(self) -> dict:
        return asdict(self)


def _price(index: int) -> float:
    return 100.0 + (index % 11)


def run_strategy_latency(
    *,
    calls: int = DEFAULT_LATENCY_CALLS,
    warmup: int = DEFAULT_WARMUP,
) -> list[StrategyLatencyResult]:
    """Measure each strategy's per-advance latency with GC enabled."""
    results: list[StrategyLatencyResult] = []
    for strategy_type, params in STRATEGY_CASES:
        strategy = BaseStrategy.create(strategy_type, params)
        cursor = {"i": 0}

        def work(target=strategy, state=cursor) -> None:
            target.advance(_price(state["i"]))
            state["i"] += 1

        samples = measure_each_us(work, calls=calls, warmup_calls=warmup)
        summary = summarize_us(samples)
        passed = summary["p50_us"] <= TARGET_P50_US and summary["p99_us"] <= TARGET_P99_US
        results.append(
            StrategyLatencyResult(
                strategy_type=strategy_type,
                calls=calls,
                p50_us=summary["p50_us"],
                p95_us=summary["p95_us"],
                p99_us=summary["p99_us"],
                max_us=summary["max_us"],
                slow_updates=sum(sample >= SLOW_UPDATE_US for sample in samples),
                target_p50_us=TARGET_P50_US,
                target_p99_us=TARGET_P99_US,
                passed=passed,
            )
        )
    return results


def run_multi_strategy_throughput(
    *,
    bars: int = DEFAULT_THROUGHPUT_BARS,
    warmup: int = DEFAULT_WARMUP,
    repeats: int = 3,
) -> MultiStrategyResult:
    """Advance five strategies on one close series and report min and median bars/s."""
    strategies = [
        BaseStrategy.create(strategy_type, params)
        for strategy_type, params in STRATEGY_CASES
    ]
    for index in range(warmup):
        price = _price(index)
        for strategy in strategies:
            strategy.advance(price)

    cursor = {"i": warmup}

    def work() -> None:
        for offset in range(bars):
            price = _price(cursor["i"] + offset)
            for strategy in strategies:
                strategy.advance(price)
        cursor["i"] += bars

    runs = run_timed(work, calls=bars, repeats=repeats, warmup_calls=0, disable_gc=False)
    samples = [run.seconds for run in runs]
    min_seconds = min(samples)
    median_seconds = statistics.median(samples)

    def bars_per_second(seconds: float) -> float:
        return bars / seconds if seconds > 0 else float("inf")

    min_rate = bars_per_second(min_seconds)
    median_rate = bars_per_second(median_seconds)
    return MultiStrategyResult(
        strategies=len(strategies),
        bars=bars,
        min_bars_per_second=round(min_rate, 1),
        median_bars_per_second=round(median_rate, 1),
        target_bars_per_second=TARGET_THROUGHPUT,
        passed=median_rate >= TARGET_THROUGHPUT,
    )


def strategies_passed(
    latency: list[StrategyLatencyResult],
    multi: MultiStrategyResult,
) -> bool:
    """Return True when single-strategy and multi-strategy targets are met."""
    return all(row.passed for row in latency) and multi.passed


if __name__ == "__main__":
    latency = run_strategy_latency()
    multi = run_multi_strategy_throughput()
    for row in latency:
        print(row)
    print(multi)
    raise SystemExit(0 if strategies_passed(latency, multi) else 1)
