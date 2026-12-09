"""FastAPI entrypoint that wires strategy workers, stream client, and HTTP routes."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import uvicorn
from fastapi import FastAPI

from shared.trading_shared.db import dispose_async_engine
from shared.trading_shared.enums import EventType
from shared.trading_shared.env import env_int
from shared.trading_shared.http_errors import install_error_handlers
from shared.trading_shared.logging_config import configure_logging

import domain.strategies  # noqa: F401  # registers the five strategy types
from execution.worker import LiveConfig, LiveExecutionWorker
from persistence.repositories import StrategyRepository
from persistence.worker import PersistenceWorker
from orchestration.runner import StrategyRunner
from api.routes import register_routes
from signals.publisher import SignalPublisher
from orchestration.registry import StrategyRegistry
from market_data.stream_client import client
from orchestration.warmup import HistoryWarmup

configure_logging("strategy-service")


def _data_quality_thresholds() -> tuple[int, int]:
    """Read stale and missing data timeouts from the environment."""
    stale_after = env_int("STRATEGY_STALE_AFTER_SECONDS", 120, minimum=1)
    missing_after = env_int(
        "STRATEGY_MISSING_AFTER_SECONDS",
        stale_after * 2,
        minimum=stale_after + 1,
    )
    return stale_after, missing_after


# Async: awaits audit inserts, worker cancellation, AsyncClient.aclose, and engine dispose.
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start background workers on startup and shut them down cleanly on exit."""
    repository = StrategyRepository()
    persistence_queue_max = env_int("STRATEGY_PERSIST_QUEUE_MAX", 1024, minimum=1)
    persistence = PersistenceWorker(
        repository,
        queue_max=persistence_queue_max,
        backlog_threshold=env_int(
            "STRATEGY_PERSIST_BACKLOG_THRESHOLD",
            max(1, int(persistence_queue_max * 0.8)),
            minimum=1,
        ),
    )
    execution = LiveExecutionWorker(LiveConfig.from_env())
    execution.open_http()
    registry = StrategyRegistry(client.add_interval)
    await registry.load()
    publisher = SignalPublisher(
        sse_queue_max=env_int("STRATEGY_SSE_QUEUE_MAX", 256, minimum=1),
    )
    stale_after, missing_after = _data_quality_thresholds()
    runner = StrategyRunner(
        publisher,
        execution,
        registry,
        heartbeat_bars=env_int("STRATEGY_SIGNAL_HEARTBEAT_BARS", 0, minimum=0),
        submit_signal=persistence.enqueue_signal,
    )
    persistence.on_signal_saved = runner.release_saved_signal
    history_warmup = HistoryWarmup(
        client,
        runner,
        persistence,
        max_quotes=env_int("STRATEGY_WARMUP_MAX_QUOTES", 10_000, minimum=1),
    )
    app.state.signal_publisher = publisher
    app.state.strategy_runner = runner
    app.state.persistence_worker = persistence
    app.state.execution_worker = execution
    app.state.strategy_registry = registry
    app.state.strategy_repository = repository
    app.state.history_warmup = history_warmup

    def process_bar(bar, execution_price, execution_timestamp, received_at, resume_from_stale=False) -> None:
        """Persist a closed bar and advance every strategy that listens to it."""
        persistence.enqueue_bar(bar)
        runner.on_bar(
            bar,
            execution_price,
            execution_timestamp,
            received_at,
            resume_from_stale,
        )

    async def watch_staleness() -> None:
        """Periodically mark series stale or missing when quotes stop arriving."""
        while True:
            await asyncio.sleep(1)
            try:
                runner.mark_stale(
                    datetime.now(timezone.utc),
                    stale_after,
                    client.quote_times(),
                    missing_after_seconds=missing_after,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception("Strategy staleness check failed")

    client.on_quote_accepted = runner.begin_quote
    client.on_quote_finished = runner.restore_open_intervals
    client.on_closed_bar = process_bar
    client.strategy_snapshot = registry.list
    persistence_task = asyncio.create_task(persistence.run(), name="strategy-persistence")
    await history_warmup.warm_all(registry.list())
    await execution.report_warmup_mismatches(registry.list(), runner.holds_live_position)
    client.open_http()
    await client.audit_logger.ainfo(
        EventType.WORKER_STARTED,
        "Strategy stream client started",
        entity_type="Service",
        correlation_id="",
    )
    task = asyncio.create_task(client.run(), name="strategy-stream")
    stale_task = asyncio.create_task(watch_staleness(), name="strategy-staleness")
    execution_task = asyncio.create_task(execution.run(), name="strategy-execution")
    try:
        yield
    finally:
        client.on_closed_bar = None
        client.on_quote_accepted = None
        client.on_quote_finished = None
        client.strategy_snapshot = None
        stale_task.cancel()
        task.cancel()
        publisher.close()
        for background in (stale_task, task):
            try:
                await background
            except asyncio.CancelledError:
                pass
        await persistence.stop()
        await execution.stop()
        await persistence_task
        await execution_task
        await client.audit_logger.ainfo(
            EventType.WORKER_STOPPED,
            "Strategy stream client stopped",
            entity_type="Service",
            correlation_id="",
        )
        await client.close_http()
        await execution.close_http()
        await dispose_async_engine()


app = FastAPI(lifespan=lifespan)
install_error_handlers(app)
register_routes(app)


if __name__ == "__main__":
    logging.info("Starting Strategy Service...")
    uvicorn.run(
        "app:app",
        host="0.0.0.0",
        port=int(os.environ.get("STRATEGY_PORT", "8009")),
        workers=1,
    )
