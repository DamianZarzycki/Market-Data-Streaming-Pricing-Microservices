# Strategy Service Benchmarks

**Overall:** FAIL

## Environment

| Key | Value |
| --- | --- |
| os | Darwin 25.5.0 |
| machine | arm64 |
| python | 3.14.4 |
| timestamp_utc | 2026-12-02 21:57:47 UTC |
| cpu | arm |
| ram_gib | unknown |
| hostname | MacBook-Air-Damian.local |
| cwd | /Users/damianzarzycki/Desktop/AI & FINANCE/trading-infra/backend/services/strategy-service |

## Signal transport

Live signals use HTTP Server-Sent Events, not an RPC. The tables below time indicator and strategy updates only. They do not time this send path, so they are not a gRPC comparison.

| Step | What is used |
| --- | --- |
| When a frame is produced | After the signal row insert is confirmed. The bar path only enqueues that insert. |
| Fan-out | In-process asyncio.Queue per subscriber, put_nowait. Bound is STRATEGY_SSE_QUEUE_MAX (default 256). A full queue drops the oldest frame. |
| HTTP API | GET /signals/stream, FastAPI StreamingResponse, Content-Type: text/event-stream. Cache-Control: no-cache, Connection: keep-alive. |
| Frame | event: signal_update, then one data line, then a blank line. |
| Payload | SignalUpdateEvent encoded with Pydantic model_dump_json (JSON, not protobuf). |
| Idle connection | SSE comment `: heartbeat` every 15 s when the subscriber queue is empty. |
| Not this stream | LIVE orders are a separate HTTP call to Trade Action Service. |

## Indicators

Target for incremental median (GC on): **≤ 2 µs**.

| Name | Kind | GC off min µs | GC off median µs | GC on min µs | GC on median µs | Pass |
| --- | --- | --- | --- | --- | --- | --- |
| sma_inc | incremental | 0.396 | 0.435 | 0.46 | 0.462 | yes |
| sma_naive | naive | 0.335 | 0.338 | 0.335 | 0.338 | yes |
| std_inc | incremental | 0.647 | 0.673 | 0.647 | 0.663 | yes |
| std_naive | naive | 2.494 | 2.591 | 2.482 | 2.493 | yes |
| ema_inc | incremental | 0.193 | 0.198 | 0.192 | 0.193 | yes |
| ema_naive | naive | 0.178 | 0.179 | 0.177 | 0.183 | yes |
| rsi_inc | incremental | 0.469 | 0.474 | 0.467 | 0.48 | yes |
| rsi_naive | naive | 1.229 | 1.251 | 1.223 | 1.295 | yes |
| donchian_inc | incremental | 1.232 | 1.305 | 1.28 | 1.62 | yes |
| donchian_naive | naive | 1.029 | 1.034 | 1.027 | 1.038 | yes |

## Strategy latency

Target: **p50 ≤ 5 µs**, **p99 ≤ 50 µs** (GC on).

| Strategy | Calls | p50 µs | p95 µs | p99 µs | max µs | ≥100 µs | Pass |
| --- | --- | --- | --- | --- | --- | --- | --- |
| sma_cross | 100000 | 3.875 | 4.084 | 8.583 | 96.833 | 0 | yes |
| ema_cross | 100000 | 3.208 | 3.459 | 3.584 | 122.333 | 1 | yes |
| rsi_reversion | 100000 | 3.292 | 3.542 | 3.667 | 100.916 | 2 | yes |
| donchian_breakout | 100000 | 4.167 | 5.542 | 5.875 | 117.0 | 2 | yes |
| bollinger_reversion | 100000 | 4.083 | 4.416 | 4.583 | 150.291 | 5 | yes |

10 of 500000 advances took at least 100 µs. Updates of that size are garbage-collector pauses. GC stays enabled, and p99 is judged with GC on.

## Multi-strategy throughput

Target: **median ≥ 50 000 bars/s** for five strategies on one close stream.

| Strategies | Bars | Min bars/s | Median bars/s | Pass |
| --- | --- | --- | --- | --- |
| 5 | 100000 | 51256.1 | 50296.3 | yes |

## Replay (10 000 prices)

Target: **p95 ≤ 50 ms**. One untimed replay runs before these samples.

| Prices | Repeats | Min ms | Median ms | p50 ms | p95 ms | p99 ms | max ms | Pass |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10000 | 30 | 36.242 | 40.641 | 40.641 | 82.964 | 134.855 | 150.915 | no |

## One million advances

Target: **median ≤ 10 s** after one untimed pass. GC stays enabled.

| Strategy | Bars | Repeats | Min s | Median s | Pass |
| --- | --- | --- | --- | --- | --- |
| sma_cross | 1000000 | 5 | 3.826357 | 4.087139 | yes |

## Memory

Indicator engine target: **≤ 32 KB** after 1 000 and 1 000 000 closes.
Strategy domain target: after 1M **≤ 10×** after 1k.

| Metric | Value | Pass |
| --- | --- | --- |
| indicators after 1k (bytes) | 1056 | yes |
| indicators after 1M (bytes) | 1056 | yes |
| sma_cross after 1k (bytes) | 1184 | yes |
| sma_cross after 1M (bytes) | 1240 | yes |

## cProfile top 3 (sma_cross advance by tottime)

| Function | tottime | cumtime | ncalls |
| --- | --- | --- | --- |
| domain/indicators/engine.py:47:update | 0.209782 | 0.743852 | 100000 |
| domain/strategies/base.py:95:advance | 0.158124 | 1.321956 | 100000 |
| domain/indicators/rolling.py:22:push | 0.122316 | 0.299827 | 200000 |
