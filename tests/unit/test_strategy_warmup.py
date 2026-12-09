import asyncio
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import domain.strategies  # noqa: F401
from orchestration.runner import StrategyRunner
from api.schemas import ExecutionMode, StrategyResponse, StrategyStatus
from signals.publisher import SignalPublisher
from market_data.stream_client import StreamClient
from orchestration.warmup import HistoryWarmup

AT = datetime(2026, 11, 26, 12, tzinfo=timezone.utc)


class _Worker:
    def __init__(self) -> None:
        self.calls = []

    def enqueue(self, event, price, timestamp) -> bool:
        self.calls.append((event, price, timestamp))
        return True


class _Persistence:
    def __init__(self) -> None:
        self.bars = []

    def enqueue_bar(self, bar) -> bool:
        self.bars.append(bar)
        return True


def _config(interval: int = 60) -> StrategyResponse:
    return StrategyResponse(
        strategy_id=UUID("3f72b5db-bc34-4ae3-aae4-221ff42eed26"),
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=interval,
        execution_mode=ExecutionMode.PAPER,
        status=StrategyStatus.ACTIVE,
    )


def _row(minute: int, price: str):
    return SimpleNamespace(
        provider="FINNHUB",
        symbol="AAPL",
        bid=None,
        ask=None,
        last=Decimal(price),
        provider_timestamp=AT.replace(minute=minute),
    )


def test_history_warmup_builds_live_bars_without_signal_or_execution(monkeypatch):
    captured = {}
    rows = [_row(2, "3"), _row(0, "1"), _row(1, "2"), _row(1, "99"), _row(3, "4")]

    class Quotes:
        async def list_recent_async(self, provider, symbol, *, since, limit):
            captured.update(
                provider=provider,
                symbol=symbol,
                since=since,
                limit=limit,
            )
            return rows

    class Manager:
        provider_quotes = Quotes()

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

    monkeypatch.setitem(
        StrategyRunner.on_historical_bar.__globals__,
        "schedule_audit",
        lambda *args, **kwargs: None,
    )
    persisted = []
    publisher = SignalPublisher(sse_queue_max=4)
    deliver = publisher.deliver

    def spy(event) -> None:
        persisted.append(event)
        deliver(event)

    publisher.deliver = spy
    worker = _Worker()
    runner = StrategyRunner(publisher, worker)
    persistence = _Persistence()
    client = StreamClient()
    warmup = HistoryWarmup(
        client,
        runner,
        persistence,
        max_quotes=100,
        session_manager_factory=Manager,
    )
    config = _config()

    asyncio.run(warmup.warm_config(config))

    assert captured["provider"] == "finnhub"
    assert captured["symbol"] == "AAPL"
    assert captured["since"] is not None
    assert captured["limit"] == 100
    assert [str(bar.close) for bar in persistence.bars] == ["1", "2", "3"]
    assert runner.instance(config).bars_processed == 3
    assert client.bars.rejected_quotes == 1
    assert persisted == []
    assert worker.calls == []

    closed = client.record_quote(
        {
            "provider": "FINNHUB",
            "symbol": "AAPL",
            "last": 5,
            "provider_timestamp": AT.replace(minute=4),
        }
    ).bar
    assert str(closed.close) == "4"
