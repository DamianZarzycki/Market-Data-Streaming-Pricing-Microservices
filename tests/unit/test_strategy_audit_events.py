import asyncio
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import domain.strategies  # noqa: F401
from market_data.bars.bar_builder import Bar
from execution.worker import LiveConfig, LiveExecutionWorker
from persistence.records import BarRecord, SignalRecord
from persistence.repositories import StrategyRepository
from persistence.worker import PersistenceWorker
from orchestration.runner import StrategyRunner
from api.schemas import (
    MISSING_DATA,
    STALE_DATA,
    ExecutionMode,
    SignalUpdateEvent,
    StrategyCreate,
    StrategyResponse,
    StrategyStatus,
)
from shared.trading_shared.enums import EventType, Severity
from shared.trading_shared.models import AuditLog, StrategyConfiguration
from shared.trading_shared.repositories import StrategyBarRepository, StrategySignalRepository
from signals.publisher import SignalPublisher
from domain.state_machine import StrategyState
from orchestration.registry import StrategyRegistry

AT = datetime(2026, 11, 26, 12, tzinfo=timezone.utc)


class _ScalarResult:
    def __init__(self, value):
        self.value = value

    def scalar_one_or_none(self):
        return self.value


class _RegistryStore:
    def __init__(self):
        self.row = None
        self.audits = []


class _RegistryManager:
    def __init__(self, store):
        self.store = store
        self.session = self

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    def add(self, value):
        if isinstance(value, StrategyConfiguration):
            self.store.row = value
        elif isinstance(value, AuditLog):
            self.store.audits.append(value)

    async def execute(self, _statement):
        return _ScalarResult(self.store.row)

    async def commit(self):
        return None


def _config(**updates):
    base = StrategyResponse(
        strategy_id="16b50db7-d300-4d05-a9bc-3e405a38bcf1",
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=60,
        execution_mode=ExecutionMode.LIVE,
        book_id="22222222-2222-2222-2222-222222222222",
        quantity=Decimal("1"),
    )
    return base.model_copy(update=updates)


def _event(
    previous=StrategyState.FLAT,
    state=StrategyState.LONG,
    *,
    reason=None,
    changed=True,
):
    return SignalUpdateEvent(
        strategy_id=str(_config().strategy_id),
        strategy_type="sma_cross",
        provider="finnhub",
        symbol="AAPL",
        interval="60s",
        bar_index=3,
        timestamp=AT,
        previous_state=previous,
        state=state,
        state_changed=changed,
        reason=reason,
        price=101,
        metadata={
            "execution_mode": "LIVE",
            "book_id": "22222222-2222-2222-2222-222222222222",
            "asset_class": "EQUITY",
            "currency": "USD",
            "quantity": "1",
        },
    )


def test_strategy_lifecycle_uses_specific_events_and_identity():
    store = _RegistryStore()
    registry = StrategyRegistry(session_manager_factory=lambda: _RegistryManager(store))
    request = StrategyCreate(
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
    )

    async def run():
        created = await registry.create(request)
        await registry.update(
            str(created.strategy_id),
            type("Update", (), {"params": None, "status": StrategyStatus.PAUSED})(),
        )
        await registry.update(
            str(created.strategy_id),
            type(
                "Update",
                (),
                {
                    "params": {"fast_window": 3, "slow_window": 4},
                    "status": StrategyStatus.ACTIVE,
                },
            )(),
        )
        await registry.delete(str(created.strategy_id))

    asyncio.run(run())
    assert [audit.event_type for audit in store.audits] == [
        EventType.STRATEGY_CREATED.value,
        EventType.STRATEGY_PAUSED.value,
        EventType.STRATEGY_UPDATED.value,
        EventType.STRATEGY_RESUMED.value,
        EventType.STRATEGY_DELETED.value,
    ]
    assert all(audit.entity_id == str(store.row.strategy_id) for audit in store.audits)
    assert all(audit.payload["symbol"] == "AAPL" for audit in store.audits)


def test_signal_audits_changed_and_suppressed_but_not_heartbeat(monkeypatch):
    calls = []

    class Manager:
        def __init__(self):
            self.session = object()
            self.strategy_bars = StrategyBarRepository(self)
            self.strategy_signals = StrategySignalRepository(self)

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def execute(self, _statement):
            return _ScalarResult("inserted")

        async def commit(self):
            return None

    monkeypatch.setitem(
        StrategyRepository.save_signal.__globals__,
        "append_audit",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )
    repository = StrategyRepository(Manager)

    async def run():
        await repository.save_signal(SignalRecord(_event()))
        await repository.save_signal(
            SignalRecord(_event(reason=STALE_DATA, state=StrategyState.WAIT))
        )
        await repository.save_signal(
            SignalRecord(_event(reason=MISSING_DATA, state=StrategyState.WAIT))
        )
        await repository.save_signal(
            SignalRecord(_event(state=StrategyState.FLAT, changed=False))
        )

    asyncio.run(run())
    assert [call[0][1] for call in calls] == [
        EventType.SIGNAL_STATE_CHANGED,
        EventType.SIGNAL_SUPPRESSED,
        EventType.SIGNAL_SUPPRESSED,
    ]
    assert calls[1][1]["severity"] is Severity.WARNING
    assert calls[2][1]["severity"] is Severity.WARNING
    assert calls[2][1]["payload"]["reason"] == MISSING_DATA
    assert calls[0][1]["entity_id"] == str(_config().strategy_id)


def test_warmup_completed_once_with_candle_count_and_source(monkeypatch):
    calls = []
    monkeypatch.setitem(
        StrategyRunner.on_bar.__globals__,
        "schedule_audit",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )
    config = _config(execution_mode=ExecutionMode.PAPER, book_id=None, quantity=None)
    registry = StrategyRegistry()
    registry._configs = {str(config.strategy_id): config}
    runner = StrategyRunner(
        SignalPublisher(sse_queue_max=2),
        registry=registry,
    )
    for index, price in enumerate(("1", "2", "3", "4")):
        runner.on_bar(
            Bar(
                "finnhub",
                "AAPL",
                60,
                AT.replace(minute=index),
                *(Decimal(price),) * 4,
            )
        )

    assert len(calls) == 1
    assert calls[0][0][0] is EventType.WARMUP_COMPLETED
    assert calls[0][1]["payload"]["candles"] == 3
    assert calls[0][1]["payload"]["source"] == "finnhub"


def test_rejected_quote_is_one_warning_with_strategy_ids(monkeypatch):
    import market_data.stream_client as stream_client

    calls = []
    monkeypatch.setattr(
        stream_client,
        "schedule_audit",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )
    client = stream_client.StreamClient()
    client.bars = stream_client.BarBuilder(0)
    client.strategy_snapshot = lambda: [_config()]
    client._dispatch_quote(
        {
            "provider": "finnhub",
            "symbol": "AAPL",
            "last": 0,
            "provider_timestamp": AT.isoformat(),
        },
        0,
    )

    assert len(calls) == 1
    assert calls[0][0][:2] == (EventType.QUOTE_REJECTED, Severity.WARNING)
    assert calls[0][1]["payload"]["reason"] == "bad_price"
    assert calls[0][1]["payload"]["strategy_ids"] == [str(_config().strategy_id)]


def test_stream_distinguishes_first_connection_from_reconnection():
    import market_data.stream_client as stream_client

    calls = []

    class Audit:
        async def ainfo(self, *args, **kwargs):
            calls.append((args, kwargs))

    class Response:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        def raise_for_status(self):
            return None

        async def aiter_lines(self):
            if False:
                yield ""

    class Http:
        def stream(self, _method, _url):
            return Response()

    client = stream_client.StreamClient()
    client.http_client = Http()
    client.audit_logger = Audit()
    client.strategy_snapshot = lambda: [_config()]

    async def run():
        for _ in range(2):
            async for _quote in client.iter_quotes():
                pass

    asyncio.run(run())
    assert [call[0][0] for call in calls] == [
        EventType.STREAM_CONNECTED,
        EventType.STREAM_RECONNECTED,
    ]
    assert all(call[1]["entity_id"] == str(_config().strategy_id) for call in calls)


def test_live_actions_and_backlog_emit_audits(monkeypatch):
    execution_calls = []
    monkeypatch.setitem(
        LiveExecutionWorker._audit_action.__globals__,
        "schedule_audit",
        lambda *args, **kwargs: execution_calls.append((args, kwargs)),
    )
    live = LiveExecutionWorker(
        LiveConfig("http://trade/actions", "http://blotter/trades", 1, 1, 0, 1)
    )
    assert live.enqueue(_event(), Decimal("101"), AT)
    assert not live.enqueue(_event(), Decimal("102"), AT)
    assert execution_calls[0][0][:2] == (
        EventType.TRADE_ACTION_FAILED,
        Severity.ERROR,
    )
    assert execution_calls[0][1]["payload"]["reason"] == "execution_queue_full"

    backlog_calls = []
    monkeypatch.setitem(
        PersistenceWorker._audit_backlog.__globals__,
        "schedule_audit",
        lambda *args, **kwargs: backlog_calls.append((args, kwargs)),
    )
    persistence = PersistenceWorker(object(), queue_max=2, backlog_threshold=1)
    record = BarRecord("finnhub", "AAPL", 60, AT, *(Decimal("1"),) * 4)
    assert persistence._enqueue(record)
    assert persistence._enqueue(record)
    assert len(backlog_calls) == 1
    assert backlog_calls[0][0][:2] == (
        EventType.PERSISTENCE_QUEUE_BACKLOG,
        Severity.WARNING,
    )
    assert backlog_calls[0][1]["payload"]["depth"] == 2


def test_live_http_success_and_failure_are_audited(monkeypatch):
    calls = []
    monkeypatch.setitem(
        LiveExecutionWorker._audit_action.__globals__,
        "schedule_audit",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )

    class Response:
        def __init__(self, *, fail=False):
            self.fail = fail

        def raise_for_status(self):
            if self.fail:
                raise RuntimeError("trade action rejected")

        def json(self):
            return {"trades": []}

    class Http:
        def __init__(self, *, fail=False):
            self.fail = fail

        async def get(self, *_args, **_kwargs):
            return Response()

        async def post(self, *_args, **_kwargs):
            return Response(fail=self.fail)

    async def exercise(fail):
        worker = LiveExecutionWorker(
            LiveConfig("http://trade/actions", "http://blotter/trades", 2, 1, 0, 1)
        )
        worker._http = Http(fail=fail)
        worker.enqueue(_event(), Decimal("101"), AT)
        task = asyncio.create_task(worker.run())
        await worker.stop()
        await task

    asyncio.run(exercise(False))
    asyncio.run(exercise(True))
    assert [call[0][0] for call in calls] == [
        EventType.TRADE_ACTION_SENT,
        EventType.TRADE_ACTION_FAILED,
    ]
    assert calls[0][1]["correlation_id"]
    assert "trade action rejected" in calls[1][1]["payload"]["reason"]
