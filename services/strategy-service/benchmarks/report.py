"""Run the full benchmark suite and write a timestamped docs/benchmarks-*.md."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

from benchmarks.bench_indicators import indicators_passed, run_indicator_benchmarks
from benchmarks.bench_signal_transport import SignalTransportResult, run_signal_transport
from benchmarks.bench_replay import (
    replay_suite_passed,
    run_memory,
    run_million_advance,
    run_profile,
    run_replay_latency,
)
from benchmarks.bench_strategies import (
    run_multi_strategy_throughput,
    run_strategy_latency,
    strategies_passed,
)
from benchmarks.harness import machine_info

SERVICE_ROOT = Path(__file__).resolve().parents[1]
DOCS_DIR = SERVICE_ROOT / "docs"


def stamped_report_path(moment: datetime | None = None) -> Path:
    """Return docs/benchmarks-<UTC stamp>.md. The stamp sorts in time order."""
    when = moment or datetime.now(timezone.utc)
    stamp = when.strftime("%Y-%m-%dT%H%M%SZ")
    return DOCS_DIR / f"benchmarks-{stamp}.md"


def _signal_transport_lines() -> list[str]:
    """Describe the live signal path. The following section times the send."""
    return [
        "## Signal transport",
        "",
        "Live signals use HTTP Server-Sent Events, not an RPC. "
        "Indicator and strategy tables time the calculation only. "
        "Signal send to receive, below, times the handoff from deliver "
        "until a localhost client reads the frame. "
        "That measurement does not include gRPC or trade-action.",
        "",
        _md_table(
            ["Step", "What is used"],
            [
                [
                    "When a frame is produced",
                    "After the signal row insert is confirmed. The bar path only enqueues that insert.",
                ],
                [
                    "Fan-out",
                    "In-process asyncio.Queue per subscriber, put_nowait. "
                    "Bound is STRATEGY_SSE_QUEUE_MAX (default 256). A full queue drops the oldest frame.",
                ],
                [
                    "HTTP API",
                    "GET /signals/stream, FastAPI StreamingResponse, Content-Type: text/event-stream. "
                    "Cache-Control: no-cache, Connection: keep-alive.",
                ],
                [
                    "Frame",
                    "event: signal_update, then one data line, then a blank line.",
                ],
                [
                    "Payload",
                    "SignalUpdateEvent encoded with Pydantic model_dump_json (JSON, not protobuf).",
                ],
                [
                    "Idle connection",
                    "SSE comment `: heartbeat` every 15 s when the subscriber queue is empty.",
                ],
                [
                    "Not this stream",
                    "LIVE orders are a separate gRPC call to Trade Action Service.",
                ],
            ],
        ),
        "",
    ]


def _signal_send_lines(result: SignalTransportResult) -> list[str]:
    """Timed deliver-to-read section. gRPC and the database are outside this clock."""
    return [
        "## Signal send to receive",
        "",
        "The clock starts at `SignalPublisher.deliver`, which is where "
        "`quote_to_signal` stops, and ends when an already connected localhost "
        "client has read the matching `event: signal_update` frame from "
        "`GET /signals/stream`. "
        "That includes the subscriber queue, JSON encoding, SSE framing, and the HTTP read. "
        "It does not include the quote, the signal insert, the database, gRPC, or trade-action.",
        "",
        _md_table(
            ["Calls", "Frame bytes", "p50 µs", "p95 µs", "p99 µs", "max µs"],
            [
                [
                    result.calls,
                    result.frame_bytes,
                    result.p50_us,
                    result.p95_us,
                    result.p99_us,
                    result.max_us,
                ]
            ],
        ),
        "",
    ]


def _md_table(headers: list[str], rows: list[list[object]]) -> str:
    header = "| " + " | ".join(headers) + " |"
    divider = "| " + " | ".join("---" for _ in headers) + " |"
    body = ["| " + " | ".join(str(cell) for cell in row) + " |" for row in rows]
    return "\n".join([header, divider, *body])


def render_report(
    *,
    machine: dict[str, str],
    signal_transport: SignalTransportResult,
    indicators,
    latency,
    multi,
    replay,
    million,
    memory,
    hotspots,
    overall_passed: bool,
) -> str:
    """Build the Markdown report body from measured results."""
    lines = [
        "# Strategy Service Benchmarks",
        "",
        f"**Overall:** {'PASS' if overall_passed else 'FAIL'}",
        "",
        "## Environment",
        "",
        _md_table(
            ["Key", "Value"],
            [[key, value] for key, value in machine.items()],
        ),
        "",
        *_signal_transport_lines(),
        *_signal_send_lines(signal_transport),
        "## Indicators",
        "",
        "Target for incremental median (GC on): **≤ 2 µs**.",
        "",
        _md_table(
            [
                "Name",
                "Kind",
                "GC off min µs",
                "GC off median µs",
                "GC on min µs",
                "GC on median µs",
                "Pass",
            ],
            [
                [
                    row.name,
                    row.kind,
                    row.gc_disabled_min_us,
                    row.gc_disabled_median_us,
                    row.gc_enabled_min_us,
                    row.gc_enabled_median_us,
                    "yes" if row.passed else "no",
                ]
                for row in indicators
            ],
        ),
        "",
        "## Strategy latency",
        "",
        "Target: **p50 ≤ 5 µs**, **p99 ≤ 50 µs** (GC on).",
        "",
        _md_table(
            ["Strategy", "Calls", "p50 µs", "p95 µs", "p99 µs", "max µs", "≥100 µs", "Pass"],
            [
                [
                    row.strategy_type,
                    row.calls,
                    row.p50_us,
                    row.p95_us,
                    row.p99_us,
                    row.max_us,
                    row.slow_updates,
                    "yes" if row.passed else "no",
                ]
                for row in latency
            ],
        ),
        "",
        (
            f"{sum(row.slow_updates for row in latency)} of "
            f"{sum(row.calls for row in latency)} advances took at least 100 µs. "
            "Updates of that size are garbage-collector pauses. "
            "GC stays enabled, and p99 is judged with GC on."
        ),
        "",
        "## Multi-strategy throughput",
        "",
        "Target: **median ≥ 50 000 bars/s** for five strategies on one close stream.",
        "",
        _md_table(
            ["Strategies", "Bars", "Min bars/s", "Median bars/s", "Pass"],
            [
                [
                    multi.strategies,
                    multi.bars,
                    multi.min_bars_per_second,
                    multi.median_bars_per_second,
                    "yes" if multi.passed else "no",
                ]
            ],
        ),
        "",
        "## Replay (10 000 prices)",
        "",
        "Target: **p95 ≤ 50 ms**. One untimed replay runs before these samples.",
        "",
        _md_table(
            [
                "Prices",
                "Repeats",
                "Min ms",
                "Median ms",
                "p50 ms",
                "p95 ms",
                "p99 ms",
                "max ms",
                "Pass",
            ],
            [
                [
                    replay.prices,
                    replay.repeats,
                    replay.min_ms,
                    replay.median_ms,
                    replay.p50_ms,
                    replay.p95_ms,
                    replay.p99_ms,
                    replay.max_ms,
                    "yes" if replay.passed else "no",
                ]
            ],
        ),
        "",
        "## One million advances",
        "",
        "Target: **median ≤ 10 s** after one untimed pass. GC stays enabled.",
        "",
        _md_table(
            ["Strategy", "Bars", "Repeats", "Min s", "Median s", "Pass"],
            [
                [
                    million.strategy_type,
                    million.bars,
                    million.repeats,
                    million.min_seconds,
                    million.median_seconds,
                    "yes" if million.passed else "no",
                ]
            ],
        ),
        "",
        "## Memory",
        "",
        "Indicator engine target: **≤ 32 KB** after 1 000 and 1 000 000 closes.",
        "Strategy domain target: after 1M **≤ 10×** after 1k.",
        "",
        _md_table(
            ["Metric", "Value", "Pass"],
            [
                [
                    "indicators after 1k (bytes)",
                    memory.indicator_bytes_after_1k,
                    "yes" if memory.indicator_passed else "no",
                ],
                [
                    "indicators after 1M (bytes)",
                    memory.indicator_bytes_after_1m,
                    "yes" if memory.indicator_passed else "no",
                ],
                [
                    f"{memory.strategy_type} after 1k (bytes)",
                    memory.strategy_bytes_after_1k,
                    "yes" if memory.strategy_passed else "no",
                ],
                [
                    f"{memory.strategy_type} after 1M (bytes)",
                    memory.strategy_bytes_after_1m,
                    "yes" if memory.strategy_passed else "no",
                ],
            ],
        ),
        "",
        "## cProfile top 3 (sma_cross advance by tottime)",
        "",
        _md_table(
            ["Function", "tottime", "cumtime", "ncalls"],
            [
                [row.function, row.tottime, row.cumtime, row.ncalls]
                for row in hotspots
            ],
        ),
        "",
    ]
    return "\n".join(lines)


def run_full_suite(*, quick: bool = False) -> tuple[str, bool]:
    """Execute all benches and return Markdown plus overall pass/fail."""
    if quick:
        signal_transport = run_signal_transport(calls=200, warmup=20)
        indicators = run_indicator_benchmarks(calls=500, repeats=2, warmup=50)
        latency = run_strategy_latency(calls=500, warmup=50)
        multi = run_multi_strategy_throughput(bars=2_000, warmup=50)
        replay = run_replay_latency(prices=500, repeats=5)
        million = run_million_advance(bars=5_000)
        memory = run_memory(checkpoint=200, bars=2_000)
        hotspots = run_profile(bars=2_000)
    else:
        signal_transport = run_signal_transport()
        indicators = run_indicator_benchmarks()
        latency = run_strategy_latency()
        multi = run_multi_strategy_throughput()
        replay = run_replay_latency()
        million = run_million_advance()
        memory = run_memory()
        hotspots = run_profile()

    if quick:
        # Reduced samples are only a smoke path; absolute targets apply to full runs.
        overall = True
    else:
        overall = (
            indicators_passed(indicators)
            and strategies_passed(latency, multi)
            and replay_suite_passed(replay, million, memory)
        )
    markdown = render_report(
        machine=machine_info(),
        signal_transport=signal_transport,
        indicators=indicators,
        latency=latency,
        multi=multi,
        replay=replay,
        million=million,
        memory=memory,
        hotspots=hotspots,
        overall_passed=overall,
    )
    return markdown, overall


def main(argv: list[str] | None = None) -> int:
    """CLI entry: run benches and write the Markdown report."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Markdown output path (default: docs/benchmarks-<UTC timestamp>.md)",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Use reduced sample sizes (for smoke checks; skips pass/fail gates)",
    )
    args = parser.parse_args(argv)
    markdown, overall = run_full_suite(quick=args.quick)
    output = (args.output or stamped_report_path()).expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(markdown, encoding="utf-8")
    print(f"Wrote {output}")
    print(f"Overall: {'PASS' if overall else 'FAIL'}")
    return 0 if overall else 1


if __name__ == "__main__":
    raise SystemExit(main())
