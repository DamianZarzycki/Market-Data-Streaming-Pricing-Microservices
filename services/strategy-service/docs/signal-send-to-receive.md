# Signal send to receive

This is the HTTP signal stream, not gRPC and not trade-action. It answers how long one signal takes to leave `SignalPublisher.deliver` and arrive on an already open `GET /signals/stream`.

The numbers are produced by `run_benchmarks.sh` and land in `docs/benchmarks-<UTC>.md` under **Signal send to receive**. The latest run on this machine (2026-12-09 22:18:28 UTC, Apple M2):

| Calls | Frame bytes | p50 µs | p95 µs | p99 µs | max µs |
| --- | --- | --- | --- | --- | --- |
| 5000 | 485 | 117.917 | 134.21 | 146.545 | 524.417 |

## What is tracked

One live-shaped `SignalUpdateEvent` (SMA cross, AAPL, FLAT to LONG, a few indicator values). Each sample copies it with a new `signal_id`. The publisher queue bound is 256, the same default as `STRATEGY_SSE_QUEUE_MAX`.

The service under test is the real stream route in `api/routes/signals.py`: `SignalPublisher.subscribe`, then `iter_events`, which writes

```text
event: signal_update
data: <SignalUpdateEvent as JSON>

```

A localhost uvicorn server and one `httpx2` client are started before the samples. The client is already connected, so the TCP handshake and the HTTP response headers are not in the number.

## How the clock runs

`benchmarks/bench_signal_transport.py` calls `measure_each_us` in `benchmarks/harness.py`. Garbage collection stays on. There are 200 untimed warmup calls, then 5 000 timed calls. `--quick` uses 20 warmup calls and 200 timed calls.

For each call:

1. The clock starts.
2. `SignalPublisher.deliver` puts the event on the subscriber queue. This is the same handoff where `quote_to_signal` stops.
3. The stream encodes the event with `model_dump_json` and yields the SSE frame.
4. The client reads bytes until that `signal_id` has arrived and the frame's trailing blank line has been consumed.
5. The clock stops.

Frame bytes are the size of the first frame that was actually read, including the `event:` line and the blank line. A UUID is fixed width, so later frames are the same size.

## What is not in the number

| Left out | Why |
| --- | --- |
| Quote arrival and strategy calculation | Those are the indicator and strategy tables. |
| `quote_to_signal` | That metric ends at `deliver`. This one starts there. |
| Signal insert and Postgres | No database is opened. |
| Connection setup | The client is connected before the first timed call. |
| Idle SSE heartbeat | The queue is not left empty for 15 seconds. |
| gRPC and trade-action | A LIVE order is a later call. This stream does not make it. |

## Comparing it with a normal HTTP call

This is already HTTP. It is not a normal request that opens, sends one body, and closes. It is one long `GET` that then carries many frames. A comparison is only meaningful when the other HTTP call is timed the same way.

Match these rules on the normal HTTP side:

- Use a client that is already connected. Do not include DNS, TCP, or TLS.
- Start the clock at the moment the server is told to send, not when the client begins the request.
- Stop the clock when the client has the full body, not when the server has finished writing.
- Keep garbage collection on, and discard a warmup run.
- Report payload bytes next to the time. This frame is 485 bytes. A smaller or larger body is a different comparison.
- Use localhost if this number is the baseline. A call across the machine will add network time this bench does not have.

Do not compare this p50 with `quote_to_signal` or with strategy `advance`. Those clocks stop before the frame is written. Do not compare it with a gRPC trade-action submit. That call is a different payload and happens after this stream.
