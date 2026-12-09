import asyncio
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from service_loader import load_service, silence_audit


@pytest.fixture(scope="module")
def strategy_metrics():
    app = load_service("strategy-service")
    return {
        "app": app,
        "client": sys.modules["market_data.stream_client"].client,
        "metrics_module": sys.modules["observability.metrics"],
        "runner_module": sys.modules["orchestration.runner"],
        "publisher_module": sys.modules["signals.publisher"],
        "bar_module": sys.modules["market_data.bars.bar_builder"],
    }


def test_percentile_summary_handles_empty_single_and_known_samples(strategy_metrics):
    module = strategy_metrics["metrics_module"]

    assert module._summary([]) == {
        "count": 0,
        "p50_ms": None,
        "p95_ms": None,
        "p99_ms": None,
        "max_ms": None,
    }
    assert module._summary([12.3456]) == {
        "count": 1,
        "p50_ms": 12.346,
        "p95_ms": 12.346,
        "p99_ms": 12.346,
        "max_ms": 12.346,
    }
    assert module._summary([0, 10, 20, 30, 40]) == {
        "count": 5,
        "p50_ms": 20.0,
        "p95_ms": 38.0,
        "p99_ms": 39.6,
        "max_ms": 40,
    }


def test_metrics_window_keeps_latest_samples(strategy_metrics):
    instance = strategy_metrics["metrics_module"].StrategyMetrics(window=2)

    for milliseconds in (1, 2, 3):
        instance.record_strategy_update(milliseconds / 1000)
        instance.record_signal(milliseconds / 1000)

    snapshot = instance.snapshot()
    assert snapshot["signals_published"] == 3
    assert snapshot["strategy_update"]["count"] == 2
    assert snapshot["strategy_update"]["p50_ms"] == 2.5
    assert snapshot["quote_to_signal"]["count"] == 2
    assert snapshot["quote_to_signal"]["max_ms"] == 3.0


def test_per_strategy_windows_are_independent_and_follow_lifecycle(strategy_metrics):
    instance = strategy_metrics["metrics_module"].StrategyMetrics(window=2)
    instance.open_strategy("strategy-a")
    instance.open_strategy("strategy-b")

    instance.record_strategy_update(0.001, "strategy-a")
    instance.record_signal(0.002, "strategy-a")
    instance.record_strategy_update(0.010, "strategy-b")
    instance.record_signal(0.020, "strategy-b")

    first = instance.snapshot_strategy("strategy-a")
    second = instance.snapshot_strategy("strategy-b")
    assert first["strategy_update"]["max_ms"] == 1.0
    assert first["quote_to_signal"]["max_ms"] == 2.0
    assert first["signals_published"] == 1
    assert second["strategy_update"]["max_ms"] == 10.0
    assert second["quote_to_signal"]["max_ms"] == 20.0
    assert second["signals_published"] == 1

    instance.close_strategy("strategy-a")
    instance.record_signal(0.003, "strategy-a")
    assert instance.snapshot_strategy("strategy-a") is None
    assert instance.snapshot()["signals_published"] == 3

    instance.replace_strategies(["strategy-b", "strategy-c"])
    assert instance.snapshot_strategy("strategy-b") == second
    empty = instance.snapshot_strategy("strategy-c")
    assert empty["signals_published"] == 0
    assert empty["strategy_update"]["count"] == 0
    assert empty["quote_to_signal"]["count"] == 0


def test_runner_records_update_and_quote_to_signal_samples(strategy_metrics):
    metrics = strategy_metrics["metrics_module"].metrics
    metrics.reset()
    persisted = []
    publisher = strategy_metrics["publisher_module"].SignalPublisher(sse_queue_max=10)
    deliver = publisher.deliver

    def spy(event) -> None:
        persisted.append(event)
        deliver(event)

    publisher.deliver = spy
    runner = strategy_metrics["runner_module"].StrategyRunner(publisher)
    bar = strategy_metrics["bar_module"].Bar(
        "finnhub",
        "AAPL",
        60,
        datetime(2026, 11, 25, 12, tzinfo=timezone.utc),
        *(Decimal("100"),) * 4,
    )

    runner.on_bar(bar, received_at=time.perf_counter() - 0.01)

    quiet = metrics.snapshot()
    assert persisted == []
    assert quiet["signals_published"] == 0
    assert quiet["strategy_update"]["count"] == 5
    assert quiet["quote_to_signal"]["count"] == 0

    metrics.reset()
    persisted.clear()
    heartbeat = strategy_metrics["runner_module"].StrategyRunner(
        publisher,
        heartbeat_bars=1,
    )
    heartbeat.on_bar(bar, received_at=time.perf_counter() - 0.01)

    snapshot = metrics.snapshot()
    assert len(persisted) == 5
    assert all(event.state_changed is False for event in persisted)
    assert snapshot["signals_published"] == 5
    assert snapshot["strategy_update"]["count"] == 5
    assert snapshot["quote_to_signal"]["count"] == 5
    assert snapshot["quote_to_signal"]["p50_ms"] >= 10


def test_metrics_endpoint_returns_snapshot(strategy_metrics):
    metrics = strategy_metrics["metrics_module"].metrics
    metrics.reset()
    metrics.record_quote()
    metrics.record_bar()
    metrics.record_strategy_update(0.002)
    metrics.record_signal(0.004)
    client = strategy_metrics["client"]
    silence_audit(client.audit_logger)

    async def _idle():
        await asyncio.Event().wait()

    original_run = client.run
    client.run = _idle
    try:
        with TestClient(strategy_metrics["app"].app) as http:
            response = http.get("/metrics")
    finally:
        client.run = original_run

    assert response.status_code == 200
    assert response.json() == {
        "service": "strategy-service",
        "window": metrics.window,
        "quotes_processed": 1,
        "bars_closed": 1,
        "signals_published": 1,
        "strategy_update": {
            "count": 1,
            "p50_ms": 2.0,
            "p95_ms": 2.0,
            "p99_ms": 2.0,
            "max_ms": 2.0,
        },
        "quote_to_signal": {
            "count": 1,
            "p50_ms": 4.0,
            "p95_ms": 4.0,
            "p99_ms": 4.0,
            "max_ms": 4.0,
        },
    }


def test_strategy_metrics_endpoint_returns_selected_strategy(strategy_metrics):
    strategy_id = "3f2a9c1e-7b4d-4e8a-9c21-5d6e7f8a9b01"
    metrics = strategy_metrics["metrics_module"].metrics
    metrics.open_strategy(strategy_id)
    metrics.record_strategy_update(0.003, strategy_id)
    metrics.record_signal(0.005, strategy_id)
    client = strategy_metrics["client"]
    silence_audit(client.audit_logger)

    async def _idle():
        await asyncio.Event().wait()

    original_run = client.run
    client.run = _idle
    try:
        with TestClient(strategy_metrics["app"].app) as http:
            original_registry = http.app.state.strategy_registry
            http.app.state.strategy_registry = SimpleNamespace(get=lambda _: object())
            try:
                response = http.get(f"/strategies/{strategy_id}/metrics")
            finally:
                http.app.state.strategy_registry = original_registry
    finally:
        client.run = original_run
        metrics.close_strategy(strategy_id)

    assert response.status_code == 200
    assert response.json() == {
        "strategy_id": strategy_id,
        "window": metrics.window,
        "signals_published": 1,
        "strategy_update": {
            "count": 1,
            "p50_ms": 3.0,
            "p95_ms": 3.0,
            "p99_ms": 3.0,
            "max_ms": 3.0,
        },
        "quote_to_signal": {
            "count": 1,
            "p50_ms": 5.0,
            "p95_ms": 5.0,
            "p99_ms": 5.0,
            "max_ms": 5.0,
        },
    }
