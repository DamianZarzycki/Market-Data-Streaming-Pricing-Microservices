import asyncio
import os
import sys
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import grpc
from fastapi.testclient import TestClient

BACKEND = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(BACKEND))

from service_loader import load_service
from shared.trading_shared.grpc import trade_action_pb2
from shared.trading_shared.grpc.convert import dict_to_trade_action


def _open(client_request_id="req-1", **extra):
    body = {"action_type": "OPEN_TRADE", "client_request_id": client_request_id}
    body.update(extra)
    return body


class _Quotes:
    def __init__(self, quote):
        self.quote = quote
        self.calls = 0

    async def get_latest_freshness_async(self, provider, symbol):
        self.calls += 1
        return self.quote


class _DB:
    def __init__(self, quotes):
        self.provider_quotes = quotes

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _Abort(Exception):
    def __init__(self, code, details, trailing_metadata):
        super().__init__(details)
        self.code = code
        self.details = details
        self.trailing_metadata = trailing_metadata


class _Context:
    async def abort(self, code, details="", trailing_metadata=None):
        raise _Abort(code, details, trailing_metadata)


@contextmanager
def _client():
    os.environ["TRADE_ACTION_GRPC_PORT"] = "0"
    app_module = load_service("trade-action-service")
    worker_mod = sys.modules["worker"]
    metrics_mod = sys.modules["metrics"]
    submit_mod = sys.modules["actions.submit"]
    sys.modules["actions.provider_mode"].set_use_provider_data(False)
    worker_mod.trade_queue = asyncio.Queue(maxsize=metrics_mod.QUEUE_MAXSIZE)

    async def _park():
        try:
            await asyncio.Event().wait()
        finally:
            metrics_mod.set_worker_running(False)

    stack = ExitStack()
    try:
        stack.enter_context(patch.object(worker_mod, "trade_action_worker", _park))
        stack.enter_context(patch.object(app_module.AuditLogger, "info"))
        stack.enter_context(patch.object(app_module.AuditLogger, "warning"))
        stack.enter_context(patch.object(app_module.AuditLogger, "error"))
        stack.enter_context(patch.object(app_module.AuditLogger, "ainfo", new_callable=AsyncMock))
        audit = stack.enter_context(patch.object(submit_mod, "_audit", AsyncMock()))
        client = stack.enter_context(
            TestClient(app_module.app, raise_server_exceptions=False)
        )
        yield client, worker_mod, metrics_mod, audit
    finally:
        stack.close()


def _quote(**overrides):
    now = datetime.now(timezone.utc)
    fields = {
        "asset_class": "EQUITY",
        "received_at": now,
        "provider_timestamp": now,
    }
    fields.update(overrides)
    return SimpleNamespace(**fields)


async def _invoke(method, message):
    servicer = sys.modules["rpc"].TradeActionServicer()
    try:
        response = await getattr(servicer, method)(message, _Context())
    except _Abort as exc:
        return None, exc
    return response, None


def _submit(body):
    return asyncio.run(_invoke("SubmitTradeAction", dict_to_trade_action(body)))


def _submit_batch(messages):
    batch = trade_action_pb2.TradeActionBatch(actions=messages)
    return asyncio.run(_invoke("SubmitTradeActionBatch", batch))


def _submit_with_quote(quote, body):
    quotes = _Quotes(quote)
    staleness = sys.modules["actions.staleness"]
    with patch.object(staleness, "AsyncDBSessionManager", return_value=_DB(quotes)):
        result = _submit(body)
    return result, quotes


def test_health_is_up_while_the_worker_runs():
    with _client() as (client, _, metrics_mod, _):
        health = client.get("/health")
        status = client.get("/status")
        missing = client.post("/trade-actions", json=_open())
        missing_batch = client.post("/trade-actions/batch", json=[_open()])
    assert health.status_code == 200, health.text
    assert health.json() == {"service": "trade-action-service", "status": "UP"}
    assert status.json()["worker_running"] is True
    assert status.json()["service"] == "trade-action-service"
    assert missing.status_code == 404, missing.text
    assert missing_batch.status_code == 404, missing_batch.text
    assert metrics_mod.is_worker_running() is False


def test_health_reports_down_when_the_worker_flag_is_clear():
    with _client() as (client, _, metrics_mod, _):
        metrics_mod.set_worker_running(False)
        health = client.get("/health")
    assert health.status_code == 200, health.text
    assert health.json()["status"] == "DOWN"


def test_open_is_accepted_before_the_row_exists_and_keeps_extra_fields():
    with _client() as (client, worker_mod, _, audit):
        accepted, error = _submit(_open(strike=100, book_id="book-1", symbol="AAPL"))
        status = client.get("/status")
        queued = worker_mod.trade_queue.get_nowait()
    assert error is None
    assert accepted.message == "Trade action accepted for processing"
    assert accepted.client_request_id == "req-1"
    assert queued["strike"] == "100"
    assert queued["book_id"] == "book-1"
    assert "_enqueued_at" in queued
    assert status.json()["queue"]["depth"] == 1
    audit.assert_not_awaited()


def test_close_is_accepted_before_the_trade_is_loaded():
    with _client() as (_, worker_mod, _, _):
        accepted, error = _submit(
            {"action_type": "CLOSE_TRADE", "client_request_id": "close-1"}
        )
    assert error is None
    assert accepted.client_request_id == "close-1"
    assert worker_mod.trade_queue.get_nowait()["action_type"] == "CLOSE_TRADE"


def test_missing_client_request_id_is_invalid_argument_and_audited():
    with _client() as (_, worker_mod, _, audit):
        accepted, error = _submit({"action_type": "OPEN_TRADE"})
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert error.details == "Missing client_request_id"
    assert worker_mod.trade_queue.empty()
    audit.assert_awaited_once()


def test_empty_action_is_invalid_argument_without_an_audit():
    with _client() as (_, _, _, audit):
        accepted, error = _submit({})
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert error.details == "Missing payload data"
    audit.assert_not_awaited()


def test_full_queue_is_unavailable_without_accepted_so_far():
    with _client() as (_, worker_mod, _, audit):
        worker_mod.trade_queue = asyncio.Queue(maxsize=1)
        worker_mod.trade_queue.put_nowait({"already": True})
        accepted, error = _submit(_open())
    assert accepted is None
    assert error.code == grpc.StatusCode.UNAVAILABLE
    assert error.details == "System overloaded, please try again later"
    assert error.trailing_metadata is None
    audit.assert_awaited_once()


def test_provider_mode_requires_a_real_boolean():
    with _client() as (client, _, _, _):
        enabled = client.put("/provider-mode", json={"use_provider_data": True, "ignored": 1})
        text = client.put("/provider-mode", json={"use_provider_data": "true"})
        missing = client.put("/provider-mode", json={})
        number = client.put("/provider-mode", json={"use_provider_data": 1})
        disabled = client.put("/provider-mode", json={"use_provider_data": False})
    assert enabled.status_code == 200, enabled.text
    assert enabled.json() == {"use_provider_data": True}
    assert text.status_code == 400, text.text
    assert text.json() == {"error": "use_provider_data must be a boolean"}
    assert missing.status_code == 400, missing.text
    assert missing.json() == {"error": "use_provider_data is required"}
    assert number.status_code == 400, number.text
    assert number.json() == {"error": "use_provider_data must be a boolean"}
    assert disabled.status_code == 200, disabled.text
    assert disabled.json() == {"use_provider_data": False}


def test_provider_mode_open_requires_the_quote_fields():
    with _client() as (client, worker_mod, _, audit):
        client.put("/provider-mode", json={"use_provider_data": True})
        accepted, error = _submit(_open(symbol="AAPL"))
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert error.details == "Missing market_data_provider"
    assert worker_mod.trade_queue.empty()
    audit.assert_awaited_once()


def test_stale_quote_is_rejected_with_its_detail():
    with _client() as (_, worker_mod, _, audit):
        quote = _quote(received_at=datetime.now(timezone.utc) - timedelta(seconds=500))
        (accepted, error), _ = _submit_with_quote(
            quote,
            _open(symbol="AAPL", market_data_provider="ALPHA"),
        )
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert "old" in error.details
    assert worker_mod.trade_queue.empty()
    audit.assert_awaited_once()


def test_fresh_quote_is_accepted():
    with _client() as (_, worker_mod, _, _):
        (accepted, error), _ = _submit_with_quote(
            _quote(),
            _open(symbol="AAPL", market_data_provider="ALPHA"),
        )
    assert error is None
    assert accepted.client_request_id == "req-1"
    assert worker_mod.trade_queue.get_nowait()["market_data_provider"] == "ALPHA"


def test_null_provider_timestamp_is_invalid_argument_not_internal():
    with _client() as (_, _, _, _):
        (accepted, error), _ = _submit_with_quote(
            _quote(provider_timestamp=None),
            _open(symbol="AAPL", market_data_provider="ALPHA"),
        )
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert "no timestamp" in error.details


def test_null_received_at_is_invalid_argument():
    with _client() as (_, _, _, _):
        (accepted, error), _ = _submit_with_quote(
            _quote(received_at=None),
            _open(symbol="AAPL", market_data_provider="ALPHA"),
        )
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert "received_at" in error.details


def test_missing_quote_is_invalid_argument():
    with _client() as (_, _, _, _):
        (accepted, error), quotes = _submit_with_quote(
            None,
            _open(symbol="AAPL", market_data_provider="ALPHA"),
        )
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert "No quote on file" in error.details
    assert quotes.calls == 1


def test_provider_without_a_symbol_does_not_read_a_quote():
    with _client() as (_, _, _, _):
        (accepted, error), quotes = _submit_with_quote(
            _quote(),
            _open(market_data_provider="ALPHA"),
        )
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert error.details == "No provider or symbol specified"
    assert quotes.calls == 0


def test_batch_keeps_accepted_items_when_one_item_is_bad():
    with _client() as (_, worker_mod, _, audit):
        accepted, error = _submit_batch(
            [
                dict_to_trade_action(_open("ok-1")),
                dict_to_trade_action({"action_type": "OPEN_TRADE"}),
                dict_to_trade_action(_open("ok-2")),
            ]
        )
    assert error is None
    assert accepted.accepted_count == 2
    assert accepted.message == "Batch processed"
    assert list(accepted.errors) == ["Item 1: Missing client_request_id"]
    assert worker_mod.trade_queue.qsize() == 2
    assert audit.await_count == 1


def test_batch_non_object_is_still_reported_by_submit():
    with _client() as (_, worker_mod, _, audit):
        async def run():
            return await sys.modules["actions.submit"].submit_trade_action_batch(
                [_open("ok-1"), {"action_type": "OPEN_TRADE"}, "nope", _open("ok-2")]
            )

        accepted = asyncio.run(run())
    assert accepted.accepted_count == 2
    assert accepted.errors == [
        "Item 1: Missing client_request_id",
        "Item 2: payload must be an object",
    ]
    assert worker_mod.trade_queue.qsize() == 2
    assert audit.await_count == 2


def test_batch_of_only_invalid_items_is_still_accepted():
    with _client() as (_, worker_mod, _, _):
        accepted, error = _submit_batch(
            [trade_action_pb2.TradeAction(), trade_action_pb2.TradeAction()]
        )
    assert error is None
    assert accepted.accepted_count == 0
    assert len(accepted.errors) == 2
    assert worker_mod.trade_queue.empty()


def test_batch_stops_on_a_full_queue_and_reports_what_was_queued():
    with _client() as (_, worker_mod, _, audit):
        worker_mod.trade_queue = asyncio.Queue(maxsize=1)
        accepted, error = _submit_batch(
            [
                dict_to_trade_action(_open("first")),
                dict_to_trade_action(_open("second")),
            ]
        )
        queued = worker_mod.trade_queue.get_nowait()
    assert accepted is None
    assert error.code == grpc.StatusCode.UNAVAILABLE
    assert error.details == "System overloaded, queue is full"
    assert error.trailing_metadata == (("accepted_so_far", "1"),)
    assert queued["client_request_id"] == "first"
    audit.assert_awaited_once()


def test_batch_over_100_is_invalid_argument_before_anything_is_queued():
    with _client() as (_, worker_mod, _, audit):
        accepted, error = _submit_batch(
            [dict_to_trade_action(_open(f"id-{index}")) for index in range(101)]
        )
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert error.details == "Batch exceeds the maximum of 100 trade actions"
    assert worker_mod.trade_queue.empty()
    audit.assert_not_awaited()


def test_empty_batch_is_invalid_argument():
    with _client() as (_, _, _, _):
        accepted, error = _submit_batch([])
    assert accepted is None
    assert error.code == grpc.StatusCode.INVALID_ARGUMENT
    assert error.details == "Payload must be a non-empty list of trade actions"


def test_invalid_provider_mode_json_is_400():
    with _client() as (client, _, _, _):
        invalid = client.put(
            "/provider-mode",
            content=b"{",
            headers={"content-type": "application/json"},
        )
    assert invalid.status_code == 400, invalid.text
    assert invalid.json() == {"error": "Invalid JSON format"}


def test_request_body_over_the_cap_is_413():
    from shared.trading_shared.http_errors import MAX_BODY_BYTES

    with _client() as (client, _, _, _):
        response = client.put(
            "/provider-mode",
            content=b"x" * (MAX_BODY_BYTES + 1),
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 413, response.text
    assert response.json() == {"error": "Request body is too large"}


def test_image_runs_one_worker_on_8080_and_publishes_grpc():
    text = (BACKEND / "services" / "trade-action-service" / "Dockerfile").read_text()
    compose = (BACKEND / "docker-compose.yml").read_text()
    assert '--workers", "1"' in text
    assert "8080" in text
    assert "8081:8081" in compose
