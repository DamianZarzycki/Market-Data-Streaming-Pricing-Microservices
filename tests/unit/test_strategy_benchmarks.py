"""Smoke checks for the strategy-service benchmark harness."""

import sys
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from benchmarks.bench_indicators import run_indicator_benchmarks
from benchmarks.harness import percentile, summarize_us


def test_percentile_matches_interpolated_rank():
    samples = [10.0, 20.0, 30.0, 40.0, 50.0]
    assert percentile(samples, 0) == 10.0
    assert percentile(samples, 100) == 50.0
    assert percentile(samples, 50) == 30.0
    assert percentile([7.0], 95) == 7.0


def test_summarize_us_returns_expected_keys():
    summary = summarize_us([1.0, 2.0, 3.0, 4.0])
    assert set(summary) == {"p50_us", "p95_us", "p99_us", "max_us"}
    assert summary["max_us"] == 4.0


def test_indicator_benchmark_shape_on_small_sample():
    results = run_indicator_benchmarks(calls=300, repeats=2, warmup=20)
    by_name = {row.name: row for row in results}
    assert set(by_name) >= {
        "sma_inc",
        "sma_naive",
        "std_inc",
        "std_naive",
        "ema_inc",
        "rsi_inc",
        "donchian_inc",
    }
    for name, row in by_name.items():
        assert row.gc_enabled_median_us > 0, name
        assert row.gc_disabled_median_us > 0, name
        if row.kind == "incremental":
            assert name.endswith("_inc")
        else:
            assert name.endswith("_naive")
            assert row.passed is True
