import asyncio
import logging
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from execution.worker import LiveConfig, LiveExecutionWorker
from api.schemas import (
    MISSING_DATA,
    STALE_DATA,
    ExecutionMode,
    SignalUpdateEvent,
    StrategyCreate,
    StrategyResponse,
)
from shared.trading_shared.enums import EventType
from domain.state_machine import StrategyState

AT = datetime(2026, 11, 25, tzinfo=timezone.utc)
STRATEGY_ID = "sma_cross:finnhub:AAPL:60s"


def _config(attempts: int = 2) -> LiveConfig:
    return LiveConfig(
        trade_action_url="http://trade-action/trade-actions",
        blotter_url="http://blotter/trades",
        queue_max=4,
        close_attempts=attempts,
        close_retry_seconds=0,
        request_timeout_seconds=1,
    )


def _event(
    previous: StrategyState,
    state: StrategyState,
    index: int = 0,
    *,
    live: bool | None = True,
):
    metadata = {
        "book_id": "book-1",
        "asset_class": "EQUITY",
        "currency": "USD",
        "quantity": "2",
    }
    if live is not None:
        metadata["execution_mode"] = "LIVE" if live else "PAPER"
    return SignalUpdateEvent(
        strategy_id=STRATEGY_ID,
        strategy_type="sma_cross",
        provider="finnhub",
        symbol="AAPL",
        interval="60s",
        bar_index=index,
        timestamp=AT,
        previous_state=previous,
        state=state,
        state_changed=previous is not state,
        price=100,
        metadata=metadata,
    )


class Response:
    def __init__(self, body=None, *, fail=False):
        self.body = body or {}
        self.fail = fail

    def raise_for_status(self):
        if self.fail:
            raise RuntimeError("HTTP 500")

    def json(self):
        return self.body


class Http:
    def __init__(self, get_responses=None, *, post_fail=False):
        self.get_responses = list(get_responses or [])
        self.post_fail = post_fail
        self.posts = []
        self.gets = []

    async def post(self, url, json):
        self.posts.append((url, json))
        return Response(fail=self.post_fail)

    async def get(self, url, params):
        self.gets.append((url, params))
        return self.get_responses.pop(0)


def test_paper_mode_logs_actions_without_queuing_http_work(caplog):
    worker = LiveExecutionWorker(_config())
    http = Http()
    worker._http = http
    with caplog.at_level(logging.INFO):
        assert worker.enqueue(
            _event(StrategyState.FLAT, StrategyState.LONG, live=False),
            Decimal("101"),
            AT,
        ) is False
        assert worker.enqueue(
            _event(StrategyState.LONG, StrategyState.FLAT, live=False),
            Decimal("99"),
            AT,
        ) is False

    assert worker.enqueued_count == 0
    assert worker._queue.empty()
    assert http.posts == []
    assert http.gets == []
    assert "execution_mode=PAPER action=OPEN_TRADE outcome=logged" in caplog.text
    assert "execution_mode=PAPER action=CLOSE_TRADE outcome=logged" in caplog.text
    assert f"strategy_id={STRATEGY_ID}" in caplog.text
    assert "symbol=AAPL" in caplog.text
    assert "provider=finnhub" in caplog.text
    assert "book_id=book-1" in caplog.text
    assert "quantity=2" in caplog.text
    assert "execution_price=101" in caplog.text
    assert f"execution_timestamp={AT.isoformat()}" in caplog.text


def test_missing_execution_mode_defaults_to_paper(caplog):
    worker = LiveExecutionWorker(_config())
    with caplog.at_level(logging.INFO):
        queued = worker.enqueue(
            _event(StrategyState.FLAT, StrategyState.LONG, live=None),
            Decimal("101"),
            AT,
        )

    assert queued is False
    assert worker._queue.empty()
    assert "execution_mode=PAPER action=OPEN_TRADE outcome=logged" in caplog.text


def test_strategy_execution_mode_defaults_to_paper():
    request = StrategyCreate(
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
    )

    assert request.execution_mode is ExecutionMode.PAPER


def test_live_open_uses_signal_id_and_first_quote_price(caplog):
    async def run():
        worker = LiveExecutionWorker(_config())
        http = Http([Response({"trades": []})])
        worker._http = http
        event = _event(StrategyState.FLAT, StrategyState.LONG)
        assert worker.enqueue(event, Decimal("101.25"), AT) is True
        task = asyncio.create_task(worker.run())
        await worker.stop()
        await task
        payload = http.posts[0][1]
        assert payload["action_type"] == "OPEN_TRADE"
        assert payload["client_request_id"] == str(event.signal_id)
        assert payload["trade_price"] == "101.25"
        assert payload["source"] == "STRATEGY_SERVICE"

    with caplog.at_level(logging.INFO):
        asyncio.run(run())

    assert "execution_mode=LIVE action=OPEN_TRADE outcome=sent" in caplog.text
    assert f"strategy_id={STRATEGY_ID}" in caplog.text


def test_warmup_long_without_trade_opens_one():
    async def run():
        worker = LiveExecutionWorker(_config())
        http = Http([Response({"trades": []})])
        worker._http = http
        event = _event(StrategyState.WAIT, StrategyState.LONG)
        worker.enqueue(event, Decimal("101"), AT)
        task = asyncio.create_task(worker.run())
        await worker.stop()
        await task
        assert http.posts[0][1]["action_type"] == "OPEN_TRADE"
        assert http.posts[0][1]["trade_price"] == "101"
        assert worker._open_request_ids[STRATEGY_ID] == str(event.signal_id)

    asyncio.run(run())


def test_warmup_long_adopts_an_existing_strategy_trade():
    async def run():
        worker = LiveExecutionWorker(_config())
        worker._http = Http(
            [Response({"trades": [{"client_request_id": "already-open", "trade_id": "t1"}]})]
        )
        worker.enqueue(_event(StrategyState.WAIT, StrategyState.LONG), Decimal("101"), AT)
        task = asyncio.create_task(worker.run())
        await worker.stop()
        await task
        assert worker._http.posts == []
        assert worker._open_request_ids[STRATEGY_ID] == "already-open"

    asyncio.run(run())


def test_stale_overlay_is_not_a_trade():
    worker = LiveExecutionWorker(_config())
    event = _event(StrategyState.LONG, StrategyState.WAIT).model_copy(
        update={"reason": STALE_DATA}
    )
    assert worker.enqueue(event, Decimal("101"), AT) is False
    assert worker.enqueued_count == 0


def test_missing_overlay_is_not_a_trade():
    worker = LiveExecutionWorker(_config())
    event = _event(StrategyState.LONG, StrategyState.WAIT).model_copy(
        update={"reason": MISSING_DATA}
    )
    assert worker.enqueue(event, Decimal("101"), AT) is False
    assert worker.enqueued_count == 0


def _live_strategy() -> StrategyResponse:
    return StrategyResponse(
        strategy_id=UUID("16b50db7-d300-4d05-a9bc-3e405a38bcf1"),
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        book_id=UUID("d997fd8f-6600-4b6a-9c70-12f652ab783c"),
        quantity=Decimal("2"),
        execution_mode=ExecutionMode.LIVE,
    )


def test_warmup_long_without_trade_audits_mismatch_and_does_not_open(monkeypatch):
    calls = []
    monkeypatch.setattr(
        "execution.worker.schedule_audit",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )

    async def run():
        worker = LiveExecutionWorker(_config())
        worker._http = Http([Response({"trades": []})])
        await worker.report_warmup_mismatches([_live_strategy()], lambda _config: True)
        assert worker._http.posts == []

    asyncio.run(run())
    assert calls[0][0][0] is EventType.POSITION_MISMATCH
    assert calls[0][1]["payload"]["reason"] == "missing_open_trade"


def test_warmup_long_with_a_trade_does_not_open_or_audit(monkeypatch):
    calls = []
    monkeypatch.setattr(
        "execution.worker.schedule_audit",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )

    async def run():
        worker = LiveExecutionWorker(_config())
        worker._http = Http(
            [Response({"trades": [{"trade_id": "t1", "client_request_id": "open"}]})]
        )
        await worker.report_warmup_mismatches([_live_strategy()], lambda _config: True)
        assert worker._http.posts == []

    asyncio.run(run())
    assert calls == []


def test_paper_logs_an_open_that_leaves_warmup(caplog):
    worker = LiveExecutionWorker(_config())
    with caplog.at_level(logging.INFO):
        assert worker.enqueue(
            _event(StrategyState.WAIT, StrategyState.LONG, live=False),
            Decimal("101"),
            AT,
        ) is False
    assert "execution_mode=PAPER action=OPEN_TRADE outcome=logged" in caplog.text


def test_close_retries_blotter_and_http_failure_does_not_stop_worker(caplog):
    async def run():
        worker = LiveExecutionWorker(_config())
        http = Http(
            [
                Response({"trades": []}),
                Response({"trades": [{"trade_id": "trade-1"}]}),
            ]
        )
        worker._http = http
        opened = _event(StrategyState.FLAT, StrategyState.LONG, 0)
        closed = _event(StrategyState.LONG, StrategyState.FLAT, 1)
        worker.enqueue(opened, Decimal("101"), AT)
        worker.enqueue(closed, Decimal("99"), AT)
        task = asyncio.create_task(worker.run())
        await worker.stop()
        await task
        assert len(http.gets) == 2
        assert http.posts[-1][1]["action_type"] == "CLOSE_TRADE"
        assert http.posts[-1][1]["trade_id"] == "trade-1"

        failing = LiveExecutionWorker(_config())
        failing._http = Http([Response({"trades": []})], post_fail=True)
        failing.enqueue(opened, Decimal("101"), AT)
        failing_task = asyncio.create_task(failing.run())
        await failing.stop()
        await failing_task
        assert failing.error_count == 1

    with caplog.at_level(logging.INFO):
        asyncio.run(run())

    assert "execution_mode=LIVE action=CLOSE_TRADE outcome=sent" in caplog.text
    assert "trade_id=trade-1" in caplog.text
    assert "execution_mode=LIVE strategy execution failed" in caplog.text
