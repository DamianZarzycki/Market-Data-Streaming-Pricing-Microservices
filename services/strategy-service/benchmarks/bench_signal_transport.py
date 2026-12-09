"""Time a signal from SignalPublisher.deliver until a localhost SSE client reads it.

The clock does not include the quote, the database insert, gRPC, or trade-action.
"""

from __future__ import annotations

import asyncio
import importlib.util
import socket
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import httpx2
import uvicorn
from fastapi import FastAPI

from api.schemas import SignalUpdateEvent
from benchmarks.harness import measure_each_us, summarize_us
from domain.state_machine import StrategyState
from signals.publisher import SignalPublisher

DEFAULT_CALLS = 5_000
DEFAULT_WARMUP = 200
_QUEUE_MAX = 256
_READ_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True, slots=True)
class SignalTransportResult:
    """Send-to-receive latency for one warm SSE subscriber."""

    calls: int
    frame_bytes: int
    p50_us: float
    p95_us: float
    p99_us: float
    max_us: float


class _FrameReader:
    """Pull SSE frames from an open response until a signal id has been consumed."""

    def __init__(self, response: httpx2.Response) -> None:
        self._chunks = response.aiter_text().__aiter__()
        self._buffer = ""
        self.frame_bytes: int | None = None

    async def read_until(self, signal_id: str) -> None:
        token = str(signal_id)
        while True:
            start = self._buffer.find(token)
            if start != -1:
                end = self._buffer.find("\n\n", start)
                if end != -1:
                    frame = self._buffer[: end + 2]
                    if self.frame_bytes is None:
                        self.frame_bytes = len(frame.encode())
                    self._buffer = self._buffer[end + 2 :]
                    return
            self._buffer += await asyncio.wait_for(
                self._chunks.__anext__(),
                timeout=_READ_TIMEOUT_SECONDS,
            )


def _template() -> SignalUpdateEvent:
    """One live-shaped signal. Each sample copies it with a new signal id."""
    return SignalUpdateEvent(
        bar_index=1,
        previous_state=StrategyState.FLAT,
        state=StrategyState.LONG,
        state_changed=True,
        price=101.25,
        indicators={"fast": 100.0, "slow": 99.0},
        strategy_id="sma_cross:finnhub:AAPL:60s",
        strategy_type="sma_cross",
        symbol="AAPL",
        interval="60s",
        provider="finnhub",
        timestamp=datetime(2026, 11, 25, tzinfo=timezone.utc),
        metadata={
            "execution_mode": "PAPER",
            "book_id": "book-1",
            "quantity": "2",
        },
    )


def _register_signals():
    """Load the stream route without importing the rest of the route package.

    `api.routes` imports the quote client at package import, which this bench
    does not need. The handler is still the one in api/routes/signals.py.
    """
    path = Path(__file__).resolve().parents[1] / "api" / "routes" / "signals.py"
    spec = importlib.util.spec_from_file_location("strategy_signal_routes", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.register


def _app(publisher: SignalPublisher) -> FastAPI:
    app = FastAPI()
    app.state.signal_publisher = publisher
    _register_signals()(app)
    return app


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def _open(publisher: SignalPublisher, port: int):
    config = uvicorn.Config(
        _app(publisher),
        host="127.0.0.1",
        port=port,
        log_level="error",
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.install_signal_handlers = lambda: None
    task = asyncio.create_task(server.serve())
    while not server.started:
        if task.done():
            task.result()
            raise RuntimeError("SSE benchmark server stopped before it started")
        await asyncio.sleep(0.01)
    client = httpx2.AsyncClient(timeout=None)
    request = client.build_request("GET", f"http://127.0.0.1:{port}/signals/stream")
    response = await asyncio.wait_for(
        client.send(request, stream=True),
        timeout=10,
    )
    if response.status_code != 200:
        raise RuntimeError(f"SSE stream returned HTTP {response.status_code}")
    return server, task, client, response, _FrameReader(response)


async def _close(server, task, client, response) -> None:
    await response.aclose()
    await client.aclose()
    server.should_exit = True
    await task


def run_signal_transport(
    *,
    calls: int = DEFAULT_CALLS,
    warmup: int = DEFAULT_WARMUP,
) -> SignalTransportResult:
    """Time deliver-to-read on one already connected localhost SSE client."""
    publisher = SignalPublisher(sse_queue_max=_QUEUE_MAX)
    template = _template()
    loop = asyncio.new_event_loop()
    try:
        server, task, client, response, reader = loop.run_until_complete(
            _open(publisher, _free_port())
        )

        def work() -> None:
            event = template.model_copy(update={"signal_id": uuid4()})
            publisher.deliver(event)
            loop.run_until_complete(reader.read_until(str(event.signal_id)))

        try:
            samples = measure_each_us(work, calls=calls, warmup_calls=warmup)
        finally:
            loop.run_until_complete(_close(server, task, client, response))
    finally:
        loop.close()

    if reader.frame_bytes is None:
        raise RuntimeError("SSE benchmark read no frame")
    summary = summarize_us(samples)
    return SignalTransportResult(
        calls=calls,
        frame_bytes=reader.frame_bytes,
        p50_us=summary["p50_us"],
        p95_us=summary["p95_us"],
        p99_us=summary["p99_us"],
        max_us=summary["max_us"],
    )
