"""Benchmark incremental indicators against naive O(window) baselines."""

from __future__ import annotations

import statistics
from collections.abc import Callable
from dataclasses import asdict, dataclass

from benchmarks.harness import run_timed
from benchmarks.naive import NaiveDonchian, NaiveEma, NaiveMean, NaiveRsi, NaiveStd
from domain.indicators.donchian import Donchian
from domain.indicators.ema import Ema
from domain.indicators.rolling import RollingMean, RollingStd
from domain.indicators.rsi import Rsi

TARGET_MEDIAN_US = 2.0
DEFAULT_CALLS = 200_000
DEFAULT_REPEATS = 5
DEFAULT_WARMUP = 1_000

SMA_WINDOW = 20
STD_WINDOW = 20
EMA_SPAN = 12
RSI_PERIOD = 14
DONCHIAN_WINDOW = 20


@dataclass(frozen=True, slots=True)
class IndicatorResult:
    """One indicator configuration measured with and without GC."""

    name: str
    kind: str
    gc_disabled_min_us: float
    gc_disabled_median_us: float
    gc_enabled_min_us: float
    gc_enabled_median_us: float
    target_median_us: float
    passed: bool

    def as_dict(self) -> dict:
        return asdict(self)


def _price(index: int) -> float:
    return 100.0 + (index % 11)


def _timed_updates(
    factory: Callable[[], object],
    *,
    calls: int,
    repeats: int,
    warmup: int,
    disable_gc: bool,
) -> tuple[float, float]:
    """Warm one indicator, then time `calls` updates for each of `repeats` runs."""
    per_call: list[float] = []
    for _ in range(repeats):
        indicator = factory()
        for index in range(warmup):
            indicator.update(_price(index))
        start = warmup

        def work(target=indicator, base=start) -> None:
            update = target.update
            for offset in range(calls):
                update(_price(base + offset))

        runs = run_timed(
            work,
            calls=calls,
            repeats=1,
            warmup_calls=0,
            disable_gc=disable_gc,
        )
        per_call.append(runs[0].per_call_us)
    return min(per_call), statistics.median(per_call)


def _measure(
    name: str,
    factory: Callable[[], object],
    *,
    calls: int,
    repeats: int,
    warmup: int,
) -> IndicatorResult:
    disabled_min, disabled_median = _timed_updates(
        factory,
        calls=calls,
        repeats=repeats,
        warmup=warmup,
        disable_gc=True,
    )
    enabled_min, enabled_median = _timed_updates(
        factory,
        calls=calls,
        repeats=repeats,
        warmup=warmup,
        disable_gc=False,
    )
    incremental = name.endswith("_inc")
    return IndicatorResult(
        name=name,
        kind="incremental" if incremental else "naive",
        gc_disabled_min_us=round(disabled_min, 3),
        gc_disabled_median_us=round(disabled_median, 3),
        gc_enabled_min_us=round(enabled_min, 3),
        gc_enabled_median_us=round(enabled_median, 3),
        target_median_us=TARGET_MEDIAN_US,
        passed=(enabled_median <= TARGET_MEDIAN_US) if incremental else True,
    )


def run_indicator_benchmarks(
    *,
    calls: int = DEFAULT_CALLS,
    repeats: int = DEFAULT_REPEATS,
    warmup: int = DEFAULT_WARMUP,
) -> list[IndicatorResult]:
    """Measure each incremental indicator and its naive counterpart."""
    cases: list[tuple[str, Callable[[], object]]] = [
        ("sma_inc", lambda: RollingMean(SMA_WINDOW)),
        ("sma_naive", lambda: NaiveMean(SMA_WINDOW)),
        ("std_inc", lambda: RollingStd(STD_WINDOW)),
        ("std_naive", lambda: NaiveStd(STD_WINDOW)),
        ("ema_inc", lambda: Ema(EMA_SPAN)),
        ("ema_naive", lambda: NaiveEma(EMA_SPAN)),
        ("rsi_inc", lambda: Rsi(RSI_PERIOD)),
        ("rsi_naive", lambda: NaiveRsi(RSI_PERIOD)),
        ("donchian_inc", lambda: Donchian(DONCHIAN_WINDOW)),
        ("donchian_naive", lambda: NaiveDonchian(DONCHIAN_WINDOW)),
    ]
    return [
        _measure(name, factory, calls=calls, repeats=repeats, warmup=warmup)
        for name, factory in cases
    ]


def indicators_passed(results: list[IndicatorResult]) -> bool:
    """Return True when every incremental indicator meets the median target."""
    return all(result.passed for result in results if result.kind == "incremental")


if __name__ == "__main__":
    rows = run_indicator_benchmarks()
    for row in rows:
        print(row)
    raise SystemExit(0 if indicators_passed(rows) else 1)
