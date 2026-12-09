"""Async worker that turns strategy state changes into LIVE or PAPER trade actions."""

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

import grpc
import httpx2

from api.schemas import SUPPRESSED_DATA_REASONS, ExecutionMode, SignalUpdateEvent
from shared.trading_shared.enums import (
    ActionType,
    EventType,
    Severity,
    TradeSide,
    TradeSource,
    TradeStatus,
)
from shared.trading_shared.env import env, env_float, env_int, env_str
from shared.trading_shared.grpc import trade_action_pb2_grpc
from shared.trading_shared.grpc.convert import dict_to_trade_action
from domain.state_machine import StrategyState
from observability.audit import schedule_audit, strategy_context_from, strategy_message


@dataclass(frozen=True, slots=True)
class LiveConfig:
    """Targets and limits used by the LIVE execution worker."""

    trade_action_target: str
    blotter_url: str
    queue_max: int
    close_attempts: int
    close_retry_seconds: float
    request_timeout_seconds: float

    @classmethod
    def from_env(cls) -> "LiveConfig":
        """Build LiveConfig from process environment variables."""
        return cls(
            trade_action_target=env_str(
                "TRADE_ACTION_GRPC_TARGET",
                "trade-action-service:8081",
            ),
            blotter_url=f"{env('BLOTTER_SERVICE_URL').rstrip('/')}/trades",
            queue_max=env_int("STRATEGY_EXECUTION_QUEUE_MAX", 256, minimum=1),
            close_attempts=env_int("STRATEGY_CLOSE_ATTEMPTS", 5, minimum=1),
            close_retry_seconds=env_float(
                "STRATEGY_CLOSE_RETRY_SECONDS", 0.5, minimum=0
            ),
            request_timeout_seconds=env_float(
                "STRATEGY_EXECUTION_TIMEOUT_SECONDS", 5.0, minimum=0.1
            ),
        )


@dataclass(frozen=True, slots=True)
class ExecutionTask:
    """One queued LIVE signal with the price and time used for execution."""

    event: SignalUpdateEvent
    execution_price: Decimal
    execution_timestamp: datetime


class LiveExecutionWorker:
    """Execute LIVE signals and log PAPER actions without blocking calculation."""

    def __init__(self, config: LiveConfig) -> None:
        """Create the bounded execution queue and request-id tracking maps."""
        self.config = config
        self._queue: asyncio.Queue[ExecutionTask | None] = asyncio.Queue(
            maxsize=config.queue_max
        )
        self._http: httpx2.AsyncClient | None = None
        self._channel: grpc.aio.Channel | None = None
        self._trade_actions = None
        self._open_request_ids: dict[str, str] = {}
        self.enqueued_count = 0
        self.dropped_count = 0
        self.error_count = 0

    def open_http(self) -> None:
        """Open the blotter HTTP client and the trade-action gRPC channel."""
        self._http = httpx2.AsyncClient(timeout=self.config.request_timeout_seconds)
        self._channel = grpc.aio.insecure_channel(self.config.trade_action_target)
        self._trade_actions = trade_action_pb2_grpc.TradeActionServiceStub(self._channel)

    async def close_http(self) -> None:
        """Close the blotter HTTP client and the trade-action gRPC channel."""
        http = self._http
        channel = self._channel
        self._http = None
        self._channel = None
        self._trade_actions = None
        if http is not None:
            await http.aclose()
        if channel is not None:
            await channel.close()

    def enqueue(
        self,
        event: SignalUpdateEvent,
        execution_price: Decimal,
        execution_timestamp: datetime,
    ) -> bool:
        """Log PAPER actions or enqueue a LIVE task; return True only when queued."""
        if not event.state_changed or event.reason in SUPPRESSED_DATA_REASONS:
            return False
        execution_mode = event.metadata.get(
            "execution_mode",
            ExecutionMode.PAPER.value,
        )
        if execution_mode == ExecutionMode.PAPER.value:
            action_type = _action_type(event)
            if action_type is not None:
                self._log_action(
                    event,
                    execution_price,
                    execution_timestamp,
                    action_type,
                    outcome="logged",
                )
            return False
        if execution_mode != ExecutionMode.LIVE.value:
            return False
        task = ExecutionTask(event, execution_price, execution_timestamp)
        try:
            self._queue.put_nowait(task)
        except asyncio.QueueFull:
            self.dropped_count += 1
            logging.warning(
                "Strategy execution queue full strategy_id=%s signal_id=%s",
                event.strategy_id,
                event.signal_id,
            )
            self._audit_action(
                EventType.TRADE_ACTION_FAILED,
                Severity.ERROR,
                event,
                execution_price,
                execution_timestamp,
                reason="execution_queue_full",
                action_type=_action_type(event),
            )
            return False
        self.enqueued_count += 1
        return True

    async def run(self) -> None:
        """Consume execution tasks until a stop sentinel is received."""
        while True:
            task = await self._queue.get()
            try:
                if task is None:
                    return
                await self._execute(task)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.error_count += 1
                self._audit_action(
                    EventType.TRADE_ACTION_FAILED,
                    Severity.ERROR,
                    task.event,
                    task.execution_price,
                    task.execution_timestamp,
                    reason=f"execution_error: {exc}",
                    action_type=_action_type(task.event),
                )
                logging.exception(
                    "execution_mode=LIVE strategy execution failed signal_id=%s",
                    task.event.signal_id if task is not None else "",
                )
            finally:
                self._queue.task_done()

    async def stop(self) -> None:
        """Enqueue a stop sentinel so the consumer loop can exit."""
        await self._queue.put(None)

    async def _execute(self, task: ExecutionTask) -> None:
        """Open or close a LIVE trade based on the signal state transition."""
        previous = task.event.previous_state
        current = task.event.state
        if current is StrategyState.LONG and previous in {
            StrategyState.WAIT,
            StrategyState.FLAT,
        }:
            await self._open_or_adopt(task)
        elif previous is StrategyState.LONG and current is StrategyState.FLAT:
            await self._close_trade(task)

    async def _open_or_adopt(self, task: ExecutionTask) -> None:
        """Adopt an existing active trade when present, otherwise open a new one."""
        trade = await self._find_trade(
            book_id=task.event.metadata.get("book_id"),
            symbol=task.event.symbol,
            status=TradeStatus.ACTIVE.value,
            source=TradeSource.STRATEGY_SERVICE.value,
        )
        if trade is not None and trade.get("client_request_id"):
            self._open_request_ids[task.event.strategy_id] = str(trade["client_request_id"])
            return
        await self._open_trade(task)

    async def _open_trade(self, task: ExecutionTask) -> None:
        """Submit an OPEN_TRADE action and remember the client request id."""
        event = task.event
        payload = {
            "action_type": ActionType.OPEN_TRADE.value,
            "client_request_id": str(event.signal_id),
            "book_id": event.metadata.get("book_id"),
            "asset_class": event.metadata.get("asset_class"),
            "symbol": event.symbol,
            "side": TradeSide.BUY.value,
            "quantity": event.metadata.get("quantity"),
            "trade_price": str(task.execution_price),
            "currency": event.metadata.get("currency"),
            "market_data_provider": event.provider,
            "reference_price": str(task.execution_price),
            "reference_price_timestamp": task.execution_timestamp.isoformat(),
            "source": TradeSource.STRATEGY_SERVICE.value,
        }
        await self._submit_action(payload)
        self._open_request_ids[event.strategy_id] = str(event.signal_id)
        self._log_action(
            event,
            task.execution_price,
            task.execution_timestamp,
            ActionType.OPEN_TRADE,
            outcome="sent",
        )
        self._audit_action(
            EventType.TRADE_ACTION_SENT,
            Severity.INFO,
            event,
            task.execution_price,
            task.execution_timestamp,
            action_type=ActionType.OPEN_TRADE,
        )

    async def _close_trade(self, task: ExecutionTask) -> None:
        """Resolve the opening trade and submit a CLOSE_TRADE action when possible."""
        open_request_id = self._open_request_ids.get(task.event.strategy_id)
        if open_request_id is None:
            logging.error(
                "Cannot close LIVE strategy without opening request strategy_id=%s",
                task.event.strategy_id,
            )
            self._audit_action(
                EventType.TRADE_ACTION_FAILED,
                Severity.ERROR,
                task.event,
                task.execution_price,
                task.execution_timestamp,
                reason="missing_open_request",
                action_type=ActionType.CLOSE_TRADE,
            )
            return
        trade = None
        for attempt in range(self.config.close_attempts):
            trade = await self._find_trade(client_request_id=open_request_id, first_only=True)
            if trade is not None:
                break
            if attempt + 1 < self.config.close_attempts:
                await asyncio.sleep(self.config.close_retry_seconds)
        if trade is None or not trade.get("trade_id"):
            logging.error(
                "Opening trade not visible after retries strategy_id=%s client_request_id=%s",
                task.event.strategy_id,
                open_request_id,
            )
            self._audit_action(
                EventType.TRADE_ACTION_FAILED,
                Severity.ERROR,
                task.event,
                task.execution_price,
                task.execution_timestamp,
                reason="opening_trade_not_visible",
                action_type=ActionType.CLOSE_TRADE,
            )
            return
        payload = {
            "action_type": ActionType.CLOSE_TRADE.value,
            "client_request_id": str(task.event.signal_id),
            "trade_id": trade["trade_id"],
            "symbol": task.event.symbol,
            "market_data_provider": task.event.provider,
        }
        await self._submit_action(payload)
        self._log_action(
            task.event,
            task.execution_price,
            task.execution_timestamp,
            ActionType.CLOSE_TRADE,
            outcome="sent",
            trade_id=str(trade["trade_id"]),
        )
        self._audit_action(
            EventType.TRADE_ACTION_SENT,
            Severity.INFO,
            task.event,
            task.execution_price,
            task.execution_timestamp,
            action_type=ActionType.CLOSE_TRADE,
            trade_id=str(trade["trade_id"]),
        )
        self._open_request_ids.pop(task.event.strategy_id, None)

    def _audit_action(
        self,
        event_type: EventType,
        severity: Severity,
        event: SignalUpdateEvent,
        execution_price: Decimal,
        execution_timestamp: datetime,
        *,
        action_type: ActionType | None,
        reason: str | None = None,
        trade_id: str | None = None,
    ) -> None:
        """Schedule an audit event for a sent or failed LIVE trade action."""
        payload = strategy_context_from(
            event,
            action_type=action_type.value if action_type is not None else None,
            reason=reason,
            trade_id=trade_id,
            execution_price=str(execution_price),
            execution_timestamp=execution_timestamp.isoformat(),
        )
        action = (
            "LIVE trade action sent"
            if event_type is EventType.TRADE_ACTION_SENT
            else "LIVE trade action failed"
        )
        schedule_audit(
            event_type,
            severity,
            strategy_message(action, payload),
            entity_id=event.strategy_id,
            correlation_id=event.signal_id,
            payload=payload,
        )

    def _log_action(
        self,
        event: SignalUpdateEvent,
        execution_price: Decimal,
        execution_timestamp: datetime,
        action_type: ActionType,
        *,
        outcome: str,
        trade_id: str | None = None,
    ) -> None:
        """Emit a structured info log for a PAPER or LIVE trade action outcome."""
        execution_mode = event.metadata.get(
            "execution_mode",
            ExecutionMode.PAPER.value,
        )
        logging.info(
            "execution_mode=%s action=%s outcome=%s strategy_id=%s signal_id=%s "
            "symbol=%s provider=%s book_id=%s quantity=%s execution_price=%s "
            "execution_timestamp=%s trade_id=%s",
            execution_mode,
            action_type.value,
            outcome,
            event.strategy_id,
            event.signal_id,
            event.symbol,
            event.provider,
            event.metadata.get("book_id"),
            event.metadata.get("quantity"),
            execution_price,
            execution_timestamp.isoformat(),
            trade_id,
        )

    async def _submit_action(self, payload: dict) -> None:
        """Send one trade action over gRPC. A failed status raises."""
        if self._trade_actions is None:
            raise RuntimeError("LIVE execution gRPC client is not open")
        await self._trade_actions.SubmitTradeAction(
            dict_to_trade_action(payload),
            timeout=self.config.request_timeout_seconds,
        )

    async def _find_trade(self, **params):
        """Query the blotter for the first matching trade, or return None."""
        if self._http is None:
            raise RuntimeError("LIVE execution HTTP client is not open")
        clean = {key: value for key, value in params.items() if value is not None}
        clean.setdefault("first_only", True)
        response = await self._http.get(self.config.blotter_url, params=clean)
        response.raise_for_status()
        trades = response.json().get("trades", [])
        return trades[0] if trades else None

    async def report_warmup_mismatches(self, configs, holds_long) -> None:
        """Audit LIVE strategies left LONG by warmup when no strategy trade is open."""
        for config in configs:
            try:
                if not holds_long(config):
                    continue
            except Exception:
                logging.exception(
                    "Could not read warmup position strategy_id=%s",
                    getattr(config, "strategy_id", ""),
                )
                continue
            try:
                trade = await self._find_trade(
                    book_id=str(config.book_id) if config.book_id else None,
                    symbol=config.symbol,
                    status=TradeStatus.ACTIVE.value,
                    source=TradeSource.STRATEGY_SERVICE.value,
                )
            except Exception as exc:
                self._audit_mismatch(config, reason=f"blotter_unavailable: {exc}")
                continue
            if trade is None:
                self._audit_mismatch(config, reason="missing_open_trade")

    def _audit_mismatch(self, config, *, reason: str) -> None:
        """Record a position mismatch without opening a trade."""
        payload = strategy_context_from(
            config,
            reason=reason,
            state=StrategyState.LONG.value,
        )
        schedule_audit(
            EventType.POSITION_MISMATCH,
            Severity.ERROR if reason != "missing_open_trade" else Severity.WARNING,
            strategy_message("LIVE position has no open trade", payload),
            entity_id=config.strategy_id,
            payload=payload,
        )

    def health_view(self) -> dict[str, int]:
        """Return queue depth and execution counters for health checks."""
        return {
            "execution_queue_depth": self._queue.qsize(),
            "execution_enqueued": self.enqueued_count,
            "execution_dropped": self.dropped_count,
            "execution_errors": self.error_count,
        }


def _action_type(event: SignalUpdateEvent) -> ActionType | None:
    """Map a state transition to OPEN_TRADE or CLOSE_TRADE, or None when suppressed."""
    if event.reason in SUPPRESSED_DATA_REASONS:
        return None
    if event.state is StrategyState.LONG and event.previous_state in {
        StrategyState.WAIT,
        StrategyState.FLAT,
    }:
        return ActionType.OPEN_TRADE
    if event.previous_state is StrategyState.LONG and event.state is StrategyState.FLAT:
        return ActionType.CLOSE_TRADE
    return None
