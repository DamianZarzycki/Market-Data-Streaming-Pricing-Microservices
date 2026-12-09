import asyncio
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from sqlalchemy.dialects import postgresql

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from persistence.records import BarRecord, SignalRecord
from persistence import repositories
from persistence.repositories import StrategyRepository
from api.schemas import SignalUpdateEvent
from domain.state_machine import StrategyState
from shared.trading_shared.repositories import StrategyBarRepository, StrategySignalRepository


def _bind(manager):
    manager.strategy_bars = StrategyBarRepository(manager)
    manager.strategy_signals = StrategySignalRepository(manager)


class Result:
    def __init__(self, value):
        self.value = value

    def scalar_one_or_none(self):
        return self.value


def test_repository_uses_idempotent_inserts_and_audits_new_signal(monkeypatch):
    seen = {"sql": [], "commits": 0, "audits": 0}
    results = iter(["bar-id", "signal-id", None])

    class Manager:
        def __init__(self):
            self.session = object()
            _bind(self)

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def execute(self, statement):
            seen["sql"].append(str(statement.compile(dialect=postgresql.dialect())))
            return Result(next(results))

        async def commit(self):
            seen["commits"] += 1

    def append_audit(*args, **kwargs):
        seen["audits"] += 1

    monkeypatch.setattr(repositories, "append_audit", append_audit)
    repository = StrategyRepository(Manager)
    at = datetime(2026, 11, 25, tzinfo=timezone.utc)
    event = SignalUpdateEvent(
        strategy_id="sma_cross:finnhub:AAPL:60s",
        strategy_type="sma_cross",
        provider="finnhub",
        symbol="AAPL",
        interval="60s",
        bar_index=0,
        timestamp=at,
        previous_state=StrategyState.WAIT,
        state=StrategyState.FLAT,
        state_changed=True,
        price=100,
    )
    bar = BarRecord(
        "finnhub",
        "AAPL",
        60,
        at,
        *(Decimal("100"),) * 4,
    )

    async def run():
        assert await repository.save_bar(bar) is True
        assert await repository.save_signal(SignalRecord(event)) is True
        assert await repository.save_signal(SignalRecord(event)) is False

    asyncio.run(run())
    assert all("ON CONFLICT" in statement for statement in seen["sql"])
    assert seen["audits"] == 1
    assert seen["commits"] == 3
    assert "uq_strategy_signals_strategy_bar_time" in seen["sql"][1]


def test_list_signals_applies_filters_order_and_limit():
    at = datetime(2026, 11, 25, tzinfo=timezone.utc)

    class Rows:
        def scalars(self):
            return self

        def all(self):
            return [
                type(
                    "Row",
                    (),
                    {
                        "signal_id": "16b50db7-d300-4d05-a9bc-3e405a38bcf1",
                        "strategy_id": "strategy-1",
                        "strategy_type": "sma_cross",
                        "provider": "finnhub",
                        "symbol": "AAPL",
                        "interval": "60s",
                        "bar_index": 3,
                        "bar_time": at,
                        "previous_state": "FLAT",
                        "state": "LONG",
                        "state_changed": True,
                        "price": Decimal("101.5"),
                        "indicators": {"fast": 101.0},
                        "metadata_": {},
                    },
                )()
            ]

    seen = {}

    class Manager:
        def __init__(self):
            self.session = object()
            _bind(self)

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def execute(self, statement):
            seen["sql"] = str(statement.compile(dialect=postgresql.dialect()))
            return Rows()

    async def run():
        repository = StrategyRepository(Manager)
        events = await repository.list_signals(
            strategy_id="strategy-1",
            symbol="aapl",
            limit=7,
        )
        assert len(events) == 1
        assert events[0].state is StrategyState.LONG

    asyncio.run(run())
    assert "strategy_signals.strategy_id" in seen["sql"]
    assert "strategy_signals.symbol" in seen["sql"]
    assert "ORDER BY strategy_signals.bar_time DESC" in seen["sql"]
    assert "LIMIT" in seen["sql"]


def test_list_bars_filters_limits_and_returns_chronological_order():
    older = datetime(2026, 11, 25, 10, tzinfo=timezone.utc)
    newer = datetime(2026, 11, 25, 11, tzinfo=timezone.utc)

    class Rows:
        def scalars(self):
            return self

        def all(self):
            return [
                type(
                    "Row",
                    (),
                    {
                        "bucket_start": newer,
                        "open": Decimal("102"),
                        "high": Decimal("104"),
                        "low": Decimal("101"),
                        "close": Decimal("103"),
                    },
                )(),
                type(
                    "Row",
                    (),
                    {
                        "bucket_start": older,
                        "open": Decimal("100"),
                        "high": Decimal("103"),
                        "low": Decimal("99"),
                        "close": Decimal("102"),
                    },
                )(),
            ]

    seen = {}

    class Manager:
        async def __aenter__(self):
            _bind(self)
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def execute(self, statement):
            compiled = statement.compile(dialect=postgresql.dialect())
            seen["sql"] = str(compiled)
            seen["params"] = compiled.params
            return Rows()

    async def run():
        bars = await StrategyRepository(Manager).list_bars(
            provider="Finnhub",
            symbol="aapl",
            interval_seconds=60,
            limit=2,
        )
        assert [bar.bucket_start for bar in bars] == [older, newer]
        assert bars[0].open == 100
        assert bars[1].close == 103

    asyncio.run(run())
    assert "strategy_bars.provider" in seen["sql"]
    assert "strategy_bars.symbol" in seen["sql"]
    assert "strategy_bars.interval_seconds" in seen["sql"]
    assert "ORDER BY strategy_bars.bucket_start DESC" in seen["sql"]
    assert "LIMIT" in seen["sql"]
    assert "finnhub" in seen["params"].values()
    assert "AAPL" in seen["params"].values()
    assert 60 in seen["params"].values()
    assert 2 in seen["params"].values()
