import asyncio
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from service_loader import load_service, silence_audit


def _quote(**overrides):
    payload = {
        "provider": "FINNHUB",
        "symbol": "AAPL",
        "last": 1.5,
        "bid": None,
        "ask": None,
        "provider_timestamp": "2026-11-18T12:00:00Z",
    }
    payload.update(overrides)
    return payload


@pytest.fixture(scope="module")
def strategy():
    app = load_service("strategy-service")
    client = sys.modules["market_data.stream_client"].client
    return {
        "app": app,
        "client": client,
        "base_delay": client.base_reconnect_delay,
        "interval": client.bars.interval_seconds,
        "run": client.run,
        "builder": sys.modules["market_data.bars.bar_builder"].BarBuilder,
        "reasons": sys.modules["market_data.bars.bar_builder"].RejectReason,
    }


@pytest.fixture(autouse=True)
def _reset(strategy):
    client = strategy["client"]
    sys.modules["observability.metrics"].metrics.reset()
    silence_audit(client.audit_logger)
    client.connection_status = "DISCONNECTED"
    client.accepted = 0
    client.bars = strategy["builder"](strategy["interval"])
    client._additional_bars = {}
    client.http_client = None
    client.on_closed_bar = None
    client.on_quote_accepted = None
    client.on_quote_finished = None
    client.base_reconnect_delay = strategy["base_delay"]
    client.run = strategy["run"]
    yield


def test_parse_quote_line_reads_data_frames_only(strategy):
    parse = sys.modules["market_data.stream_client"].parse_quote_line
    assert parse('data: {"symbol": "AAPL", "last": 1}') == {"symbol": "AAPL", "last": 1}
    assert parse("data: not-json") is None
    assert parse("data:") is None
    assert parse("data: [1, 2]") is None
    assert parse(": connected") is None
    assert parse("event: quote") is None
    assert parse("") is None


def test_record_quote_accepts_a_candle_and_counts_rejections(strategy):
    client = strategy["client"]
    record = client.record_quote
    reasons = strategy["reasons"]

    assert record(_quote()).reason is None
    assert record(_quote(provider="finnhub", symbol="aapl")).reason == reasons.DUPLICATE
    assert record(_quote(provider_timestamp="2026-11-18T12:00:01Z")).reason is None
    assert record(_quote(last=0, bid=10, ask=12, provider_timestamp="2026-11-18T12:00:02Z")).reason == (
        reasons.BAD_PRICE
    )
    assert record(
        _quote(last=None, bid=10, ask=12, provider_timestamp="2026-11-18T12:00:02Z")
    ).reason is None

    for last in (None, "", "nope", False):
        assert record(_quote(last=last, provider_timestamp="2026-11-18T12:00:03Z")).reason == (
            reasons.NO_PRICE
        )
    assert record(_quote(last=2, provider_timestamp="2026-11-18T12:00:03Z")).reason is None

    assert record(_quote(provider_timestamp=None)).reason == reasons.BAD_TIMESTAMP
    assert record(_quote(provider_timestamp="t1", last=3)).reason == reasons.BAD_TIMESTAMP
    assert record(_quote(provider_timestamp="2026-11-18T11:59:59Z")).reason == reasons.LATE

    assert client.accepted == 4
    assert client.bars.rejected_quotes == 9


def test_history_replay_seeds_the_builder_used_by_the_stream(strategy):
    client = strategy["client"]
    history = [
        _quote(last=30, provider_timestamp="2026-11-18T12:02:00Z"),
        _quote(last=10, provider_timestamp="2026-11-18T12:00:10Z"),
        _quote(last=99, provider_timestamp="2026-11-18T12:00:10Z"),
        _quote(last=20, provider_timestamp="2026-11-18T12:01:10Z"),
    ]

    bars = client.replay_history(60, "finnhub", "AAPL", history)

    assert [str(bar.close) for bar in bars] == ["10", "20"]
    assert client.bars.rejected_quotes == 1
    results = client.record_quote_for_intervals(
        _quote(last=40, provider_timestamp="2026-11-18T12:03:00Z")
    )
    closed = next(result.bar for result in results if result.bar is not None)
    assert str(closed.close) == "30"
    assert closed.bucket_start.isoformat() == "2026-11-18T12:02:00+00:00"


def test_history_replay_does_not_rewind_an_already_live_builder(strategy):
    client = strategy["client"]
    client.record_quote_for_intervals(
        _quote(last=50, provider_timestamp="2026-11-18T12:05:10Z")
    )

    bars = client.replay_history(
        60,
        "finnhub",
        "AAPL",
        [
            _quote(last=10, provider_timestamp="2026-11-18T12:00:10Z"),
            _quote(last=20, provider_timestamp="2026-11-18T12:01:10Z"),
            _quote(last=30, provider_timestamp="2026-11-18T12:02:10Z"),
        ],
    )

    assert [str(bar.close) for bar in bars] == ["10", "20"]
    assert client.record_quote(
        _quote(last=51, provider_timestamp="2026-11-18T12:05:30Z")
    ).bar is None
    closed = client.record_quote(
        _quote(last=60, provider_timestamp="2026-11-18T12:06:00Z")
    ).bar
    assert str(closed.close) == "51"


class _Lines:
    def __init__(self, lines):
        self._lines = lines

    def raise_for_status(self):
        return None

    async def aiter_lines(self):
        for line in self._lines:
            yield line

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _Hang:
    def raise_for_status(self):
        return None

    async def aiter_lines(self):
        await asyncio.Event().wait()
        yield ""

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


def test_iter_quotes_marks_disconnected_then_connected(strategy):
    client = strategy["client"]
    calls = {"n": 0}

    class Fake:
        def stream(self, method, url):
            assert url.endswith("/market-data/stream")
            calls["n"] += 1
            if calls["n"] == 1:
                raise OSError("down")
            return _Lines(
                [
                    ": connected",
                    'data: {"provider": "FINNHUB", "symbol": "AAPL", "last": 1, "provider_timestamp": "t1"}',
                    "event: quote",
                    "data: not-json",
                ]
            )

    client.http_client = Fake()

    async def fail():
        async for _quote in client.iter_quotes():
            pass

    with pytest.raises(OSError):
        asyncio.run(fail())
    assert client.connection_status == "DISCONNECTED"

    async def read():
        return [quote async for quote in client.iter_quotes()]

    quotes = asyncio.run(read())
    assert quotes == [
        {"provider": "FINNHUB", "symbol": "AAPL", "last": 1, "provider_timestamp": "t1"}
    ]
    assert client.connection_status == "CONNECTED"


def test_stream_worker_reconnects_and_counts_the_quote(strategy):
    client = strategy["client"]
    client.base_reconnect_delay = 0
    calls = {"n": 0}

    class Fake:
        def stream(self, method, url):
            calls["n"] += 1
            if calls["n"] == 1:
                raise OSError("down")
            if calls["n"] == 2:
                return _Lines(
                    [
                        'data: {"provider": "FINNHUB", "symbol": "AAPL", "last": 1, "provider_timestamp": "2026-11-18T12:00:00Z"}',
                    ]
                )
            return _Hang()

    client.http_client = Fake()

    async def run():
        task = asyncio.create_task(client.run())
        for _ in range(20):
            if client.accepted:
                break
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    assert calls["n"] >= 2
    assert client.accepted == 1
    assert client.connection_status == "DISCONNECTED"


def test_stream_worker_passes_a_closed_bar_to_the_runner(strategy):
    client = strategy["client"]
    client.base_reconnect_delay = 0
    client.bars = strategy["builder"](0)
    closed = []
    client.on_closed_bar = lambda bar, price, timestamp, received_at, resume_from_stale: closed.append(
        (bar, price, timestamp)
    )
    calls = {"n": 0}

    class Fake:
        def stream(self, method, url):
            calls["n"] += 1
            if calls["n"] == 1:
                return _Lines(
                    [
                        'data: {"provider": "FINNHUB", "symbol": "AAPL", "last": 1, '
                        '"provider_timestamp": "2026-11-18T12:00:00Z"}'
                    ]
                )
            return _Hang()

    client.http_client = Fake()

    async def run():
        task = asyncio.create_task(client.run())
        for _ in range(20):
            if closed:
                break
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    try:
        asyncio.run(run())
    finally:
        client.on_closed_bar = None

    assert len(closed) == 1
    assert closed[0][0].symbol == "AAPL"
    assert str(closed[0][1]) == "1"


@contextmanager
def _http(strategy) -> Iterator[TestClient]:
    app = strategy["app"]
    client = strategy["client"]

    async def _idle():
        await asyncio.Event().wait()

    client.run = _idle
    with TestClient(app.app) as http:
        yield http


def test_health_reports_counters(strategy):
    client = strategy["client"]
    client.connection_status = "CONNECTED"
    client.accepted = 4
    client.bars.rejected_quotes = 3

    with _http(strategy) as http:
        response = http.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "service": "strategy-service",
        "status": "UP",
        "market_data_connection": "CONNECTED",
        "accepted": 4,
        "rejected_quotes": 3,
        "persistence_queue_depth": 0,
        "persistence_enqueued": 0,
        "persistence_persisted": 0,
        "persistence_dropped": 0,
        "persistence_errors": 0,
        "execution_queue_depth": 0,
        "execution_enqueued": 0,
        "execution_dropped": 0,
        "execution_errors": 0,
    }


def test_signal_stream_returns_sse_frame_and_unregisters(strategy):
    with _http(strategy) as http:
        publisher = strategy["app"].app.state.signal_publisher
        original = publisher.iter_events

        async def one_frame(subscriber):
            try:
                yield 'event: signal_update\ndata: {"event_type":"signal_update"}\n\n'
            finally:
                publisher.unsubscribe(subscriber)

        publisher.iter_events = one_frame
        try:
            response = http.get("/signals/stream")
        finally:
            publisher.iter_events = original

        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        assert response.headers["cache-control"] == "no-cache"
        assert response.content.startswith(b"event: signal_update")
        assert publisher.subscriber_count() == 0


def test_create_strategy_owns_execution_configuration(strategy):
    with _http(strategy) as http:
        registry = strategy["app"].app.state.strategy_registry
        schemas = sys.modules["api.schemas"]
        captured = {}

        async def create(item):
            captured["item"] = item
            return schemas.StrategyResponse(
                **item.model_dump(),
                strategy_id="16b50db7-d300-4d05-a9bc-3e405a38bcf1",
                status="ACTIVE",
            )

        original = registry.create
        registry.create = create
        try:
            response = http.post(
                "/strategies",
                json={
                    "type": "sma_crossover",
                    "symbol": "AAPL",
                    "asset_class": "EQUITY",
                    "market_data_provider": "FINNHUB",
                    "params": {"fast": 20, "slow": 50},
                    "bar_interval_seconds": 60,
                    "book_id": "d997fd8f-6600-4b6a-9c70-12f652ab783c",
                    "quantity": 10,
                    "execution_mode": "PAPER",
                },
            )
        finally:
            registry.create = original

    assert response.status_code == 201
    assert response.json()["book_id"] == "d997fd8f-6600-4b6a-9c70-12f652ab783c"
    assert captured["item"].execution_mode.value == "PAPER"


def test_stateless_replay_uses_the_strategy_engine(strategy):
    with _http(strategy) as http:
        response = http.post(
            "/replay",
            json={
                "type": "sma_cross",
                "params": {"fast_window": 2, "slow_window": 3},
                "prices": [1, 2, 3, 2],
            },
        )

    assert response.status_code == 200
    body = response.json()
    assert body["warmup_bars"] == 3
    assert [step["bar_index"] for step in body["steps"]] == [0, 1, 2, 3]
    assert [step["state"] for step in body["steps"]] == ["WAIT", "WAIT", "LONG", "LONG"]


def test_strategy_read_state_and_latest_signal_endpoints(strategy):
    schemas = sys.modules["api.schemas"]
    config = schemas.StrategyResponse(
        strategy_id="16b50db7-d300-4d05-a9bc-3e405a38bcf1",
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=60,
    )
    with _http(strategy) as http:
        registry = strategy["app"].app.state.strategy_registry
        original_list, original_get = registry.list, registry.get
        registry.list = lambda: [config]
        registry.get = lambda strategy_id: config
        try:
            listed = http.get("/strategies")
            fetched = http.get(f"/strategies/{config.strategy_id}")
            state = http.get(f"/strategies/{config.strategy_id}/state")
        finally:
            registry.list, registry.get = original_list, original_get

        event = schemas.SignalUpdateEvent(
            strategy_id=str(config.strategy_id),
            strategy_type=config.type,
            symbol=config.symbol,
            interval="60s",
            bar_index=0,
            timestamp=datetime(2026, 11, 25, tzinfo=timezone.utc),
            previous_state="WAIT",
            state="WAIT",
            state_changed=False,
            price=100,
        )
        publisher = strategy["app"].app.state.signal_publisher
        publisher._latest[event.strategy_id] = event
        latest = http.get("/signals/latest", params={"symbol": "aapl"})

    assert listed.status_code == 200
    assert len(listed.json()["strategies"]) == 1
    assert fetched.status_code == 200
    assert state.status_code == 200
    assert state.json()["warmup_remaining"] == 3
    assert latest.status_code == 200
    assert latest.json()["signals"][0]["strategy_id"] == str(config.strategy_id)


def test_strategy_state_reports_missing_data_overlay(strategy):
    schemas = sys.modules["api.schemas"]
    config = schemas.StrategyResponse(
        strategy_id="16b50db7-d300-4d05-a9bc-3e405a38bcf1",
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=60,
    )

    with _http(strategy) as http:
        registry = strategy["app"].app.state.strategy_registry
        runner = strategy["app"].app.state.strategy_runner
        original_get = registry.get
        original_reason = runner.suppression_reason
        registry.get = lambda _strategy_id: config
        runner.suppression_reason = lambda _provider, _symbol: schemas.MISSING_DATA
        try:
            response = http.get(f"/strategies/{config.strategy_id}/state")
        finally:
            registry.get = original_get
            runner.suppression_reason = original_reason

    assert response.status_code == 200
    assert response.json()["state"] == "WAIT"
    assert response.json()["reason"] == schemas.MISSING_DATA


def test_missing_threshold_falls_back_above_stale(strategy, monkeypatch):
    monkeypatch.setenv("STRATEGY_STALE_AFTER_SECONDS", "120")
    monkeypatch.setenv("STRATEGY_MISSING_AFTER_SECONDS", "60")

    stale_after, missing_after = strategy["app"]._data_quality_thresholds()

    assert stale_after == 120
    assert missing_after == 240


def test_update_and_soft_delete_strategy_endpoints(strategy):
    schemas = sys.modules["api.schemas"]
    config = schemas.StrategyResponse(
        strategy_id="16b50db7-d300-4d05-a9bc-3e405a38bcf1",
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=60,
    )
    paused = config.model_copy(update={"status": schemas.StrategyStatus.PAUSED})
    deleted = config.model_copy(update={"status": schemas.StrategyStatus.DELETED})

    with _http(strategy) as http:
        registry = strategy["app"].app.state.strategy_registry
        original_get, original_update, original_delete = (
            registry.get,
            registry.update,
            registry.delete,
        )
        registry.get = lambda strategy_id: config

        async def update(strategy_id, item):
            return paused, False

        async def delete(strategy_id):
            return deleted

        registry.update = update
        registry.delete = delete
        try:
            update_response = http.put(
                f"/strategies/{config.strategy_id}",
                json={"status": "PAUSED"},
            )
            delete_response = http.delete(f"/strategies/{config.strategy_id}")
        finally:
            registry.get = original_get
            registry.update = original_update
            registry.delete = original_delete

    assert update_response.status_code == 200
    assert update_response.json()["status"] == "PAUSED"
    assert delete_response.status_code == 200
    assert delete_response.json()["status"] == "DELETED"
