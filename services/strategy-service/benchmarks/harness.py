"""Shared timing helpers, percentiles, GC control, and machine description."""

from __future__ import annotations

import gc
import os
import platform
import statistics
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone


def percentile(samples: Sequence[float], pct: int) -> float:
    """Interpolate a percentile from a non-empty sample sequence (same as StrategyMetrics)."""
    if not samples:
        raise ValueError("percentile requires at least one sample")
    if not 0 <= pct <= 100:
        raise ValueError(f"percentile must be between 0 and 100, got {pct}")
    ordered = sorted(samples)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100) * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def summarize_us(samples_us: Sequence[float]) -> dict[str, float]:
    """Return p50 / p95 / p99 / max for a sequence of microsecond samples."""
    return {
        "p50_us": round(percentile(samples_us, 50), 3),
        "p95_us": round(percentile(samples_us, 95), 3),
        "p99_us": round(percentile(samples_us, 99), 3),
        "max_us": round(max(samples_us), 3),
    }


@dataclass(frozen=True, slots=True)
class TimedRun:
    """One timed repetition of a workload."""

    seconds: float
    per_call_us: float


def run_timed(
    work: Callable[[], None],
    *,
    calls: int,
    repeats: int = 5,
    warmup_calls: int = 0,
    disable_gc: bool = False,
) -> list[TimedRun]:
    """Time `work` `repeats` times; each call to `work` covers `calls` updates."""
    if calls < 1:
        raise ValueError(f"calls must be >= 1, got {calls}")
    if repeats < 1:
        raise ValueError(f"repeats must be >= 1, got {repeats}")

    for _ in range(warmup_calls):
        work()

    was_enabled = gc.isenabled()
    if disable_gc:
        gc.disable()
    else:
        gc.enable()
    try:
        results: list[TimedRun] = []
        for _ in range(repeats):
            gc.collect()
            started = time.perf_counter_ns()
            work()
            elapsed = (time.perf_counter_ns() - started) / 1e9
            results.append(
                TimedRun(
                    seconds=elapsed,
                    per_call_us=(elapsed / calls) * 1e6,
                )
            )
        return results
    finally:
        if was_enabled:
            gc.enable()
        else:
            gc.disable()


def min_and_median_us(runs: Sequence[TimedRun]) -> tuple[float, float]:
    """Return min and median per-call microseconds across timed runs."""
    values = [run.per_call_us for run in runs]
    return min(values), statistics.median(values)


def measure_each_us(
    work: Callable[[], None],
    *,
    calls: int,
    warmup_calls: int = 0,
) -> list[float]:
    """Return per-call microseconds for `calls` invocations with GC left enabled."""
    for _ in range(warmup_calls):
        work()
    samples: list[float] = []
    for _ in range(calls):
        started = time.perf_counter_ns()
        work()
        samples.append((time.perf_counter_ns() - started) / 1_000.0)
    return samples


def _sysctl(name: str) -> str | None:
    """Read one macOS sysctl value, or return None when unavailable."""
    try:
        completed = subprocess.run(
            ["sysctl", "-n", name],
            check=False,
            capture_output=True,
            text=True,
            timeout=2,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if completed.returncode != 0:
        return None
    value = completed.stdout.strip()
    return value or None


def machine_info() -> dict[str, str]:
    """Collect CPU, RAM, OS, Python, and UTC timestamp for the report header."""
    info: dict[str, str] = {
        "os": f"{platform.system()} {platform.release()}",
        "machine": platform.machine(),
        "python": sys.version.split()[0],
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    }
    cpu = (
        _sysctl("machdep.cpu.brand_string")
        or platform.processor()
        or platform.machine()
        or "unknown"
    )
    info["cpu"] = cpu
    mem_bytes = _sysctl("hw.memsize")
    if mem_bytes and mem_bytes.isdigit():
        info["ram_gib"] = f"{int(mem_bytes) / (1024**3):.1f}"
    else:
        # Linux fallback when /proc is readable.
        try:
            with open("/proc/meminfo", encoding="utf-8") as handle:
                for line in handle:
                    if line.startswith("MemTotal:"):
                        kib = int(line.split()[1])
                        info["ram_gib"] = f"{kib / (1024**2):.1f}"
                        break
                else:
                    info["ram_gib"] = "unknown"
        except OSError:
            info["ram_gib"] = "unknown"
    info["hostname"] = platform.node() or "unknown"
    info["cwd"] = os.getcwd()
    return info
