"""Advances live strategy instances on bars, publishes signals, and queues execution."""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal

from market_data.bars.bar_builder import Bar
from execution.worker import LiveExecutionWorker
from observability.metrics import metrics
from persistence.records import SignalRecord
from api.schemas import (
    MISSING_DATA,
    STALE_DATA,
    ExecutionMode,
    SignalUpdateEvent,
    StrategyResponse,
    StrategyStatus,
)
from signals.publisher import SignalPublisher
from shared.trading_shared.enums import EventType, Severity
from domain.state_machine import StrategyState
from observability.audit import schedule_audit, strategy_context, strategy_message
from orchestration.registry import StrategyNotFoundError, StrategyRegistry
from domain.strategies.base import BaseStrategy, StrategyStep, registered_types

Pair = tuple[str, str]


@dataclass(slots=True)
class _DataSuppression:
    """Tracks a STALE or MISSING overlay and which strategies already saw WAIT."""

    reason: str
    notified: set[str] = field(default_factory=set)


@dataclass(slots=True)
class _PendingExecution:
    """One LIVE or PAPER order waiting for a saved signal and, for ticks, a price."""

    event: SignalUpdateEvent
    execution_price: Decimal | None = None
    execution_timestamp: datetime | None = None
    inserted: bool = False


class StrategyRunner:
    """Run an independent instance of every strategy for each market series."""

    def __init__(
        self,
        publisher: SignalPublisher,
        execution_worker: LiveExecutionWorker | None = None,
        registry: StrategyRegistry | None = None,
        *,
        heartbeat_bars: int = 0,
        submit_signal: Callable[[SignalRecord], bool] | None = None,
    ) -> None:
        """Wire publisher, optional execution, registry, and per-series runtime state."""
        self._publisher = publisher
        self._execution_worker = execution_worker
        self._registry = registry
        self._heartbeat_bars = heartbeat_bars
        self._submit_signal = submit_signal
        self._strategies: dict[str, BaseStrategy] = {}
        self._pending: dict[str, _PendingExecution] = {}
        self._suppressions: dict[Pair, _DataSuppression] = {}
        self._first_quote_wait_started: dict[Pair, datetime] = {}

    def instance(self, config: StrategyResponse) -> BaseStrategy:
        """Return the cached strategy instance for the config, creating it if needed."""
        strategy_id = str(config.strategy_id)
        strategy = self._strategies.get(strategy_id)
        if strategy is None:
            strategy = BaseStrategy.create(config.type, config.params)
            self._strategies[strategy_id] = strategy
        return strategy

    def discard(self, strategy_id: str) -> None:
        """Drop a strategy instance and clear its deferred or suppression bookkeeping."""
        strategy_id = str(strategy_id)
        self._strategies.pop(strategy_id, None)
        self._pending.pop(strategy_id, None)
        for suppression in self._suppressions.values():
            suppression.notified.discard(strategy_id)

    def holds_live_position(self, config: StrategyResponse) -> bool:
        """Return whether a live-mode strategy currently reports a LONG position."""
        strategy = self._strategies.get(str(config.strategy_id))
        return (
            config.execution_mode is ExecutionMode.LIVE
            and strategy is not None
            and strategy.machine.state.value == "LONG"
        )

    def is_stale(self, provider: str, symbol: str) -> bool:
        """Return whether the provider/symbol pair is under a data suppression overlay."""
        return _pair(provider, symbol) in self._suppressions

    def suppression_reason(self, provider: str, symbol: str) -> str | None:
        """Return the active suppression reason for the pair, or None if none."""
        suppression = self._suppressions.get(_pair(provider, symbol))
        return None if suppression is None else suppression.reason

    def begin_quote(self, provider: str, symbol: str) -> bool:
        """Clear a STALE or MISSING overlay when a quote for the pair is accepted."""
        pair = _pair(provider, symbol)
        self._first_quote_wait_started.pop(pair, None)
        if pair not in self._suppressions:
            return False
        self._drop_deferred(pair)
        self._suppressions.pop(pair, None)
        return True

    def mark_stale(
        self,
        now: datetime,
        stale_after_seconds: float,
        quote_times: dict[Pair, datetime],
        missing_after_seconds: float | None = None,
    ) -> None:
        """Publish WAIT when data becomes STALE or remains MISSING."""
        if self._registry is None:
            return
        if missing_after_seconds is None:
            missing_after_seconds = stale_after_seconds * 2
        grouped: dict[Pair, list[StrategyResponse]] = {}
        for config in self._registry.list():
            if config.status is not StrategyStatus.ACTIVE:
                continue
            grouped.setdefault(
                _pair(config.market_data_provider, config.symbol),
                [],
            ).append(config)
        active_pairs = set(grouped)
        for tracked in set(self._first_quote_wait_started) - active_pairs:
            self._first_quote_wait_started.pop(tracked, None)
        for tracked in set(self._suppressions) - active_pairs:
            self._suppressions.pop(tracked, None)
        for pair, configs in grouped.items():
            active_ids = {str(config.strategy_id) for config in configs}
            current = self._suppressions.get(pair)
            if current is not None:
                current.notified.intersection_update(active_ids)
            last = quote_times.get(pair)
            if last is None:
                wait_started = self._first_quote_wait_started.setdefault(pair, now)
                age = (now - wait_started).total_seconds()
                reason = MISSING_DATA if age > missing_after_seconds else None
            else:
                self._first_quote_wait_started.pop(pair, None)
                age = (now - last).total_seconds()
                if age > missing_after_seconds:
                    reason = MISSING_DATA
                elif age > stale_after_seconds:
                    reason = STALE_DATA
                else:
                    reason = None
            if reason is None:
                continue
            if current is None or current.reason != reason:
                logging.warning(
                    "Strategy data suppressed reason=%s provider=%s symbol=%s age_seconds=%s",
                    reason,
                    pair[0],
                    pair[1],
                    age,
                )
                current = _DataSuppression(reason)
                self._suppressions[pair] = current
                self._drop_deferred(pair)
            self._publish_suppressed(pair, configs, now, current)

    def restore_open_intervals(
        self,
        provider: str,
        symbol: str,
        closed_intervals: set[int],
        quoted_at: datetime,
    ) -> None:
        """Republish the position for intervals this quote did not close."""
        if self._registry is None:
            return
        pair = _pair(provider, symbol)
        for config in self._registry.list():
            if config.status is not StrategyStatus.ACTIVE:
                continue
            if _pair(config.market_data_provider, config.symbol) != pair:
                continue
            if config.bar_interval_seconds in closed_intervals:
                continue
            self._publish_position(config, quoted_at)

    def on_historical_bar(self, config: StrategyResponse, bar: Bar) -> bool:
        """Warm one active or paused strategy without publishing a signal or an order."""
        if config.status not in (StrategyStatus.ACTIVE, StrategyStatus.PAUSED):
            return False
        if (
            config.market_data_provider.lower() != bar.provider.lower()
            or config.symbol.upper() != bar.symbol.upper()
            or config.bar_interval_seconds != bar.interval_seconds
        ):
            return False
        strategy = self.instance(config)
        warming_up = (
            strategy.last_step is None
            or strategy.last_step.transition.reason == "warming_up"
        )
        update_started_at = time.perf_counter()
        step = strategy.advance(float(bar.close))
        metrics.record_strategy_update(
            time.perf_counter() - update_started_at,
            str(config.strategy_id),
        )
        if warming_up and step.transition.reason != "warming_up":
            self._audit_warmup_completed(
                str(config.strategy_id),
                config.type,
                bar,
                strategy,
                _execution_metadata(config),
            )
        return True

    def on_bar(
        self,
        bar: Bar,
        execution_price: Decimal | None = None,
        execution_timestamp: datetime | None = None,
        received_at: float | None = None,
        resume_from_stale: bool = False,
    ) -> None:
        """Advance matching strategies on a bar. Only active ones publish or trade."""
        tick = bar.interval_seconds == 0
        if tick and not resume_from_stale:
            self._flush_deferred(bar, execution_price, execution_timestamp)
        definitions = self._definitions(bar)
        for strategy_id, strategy_type, params, metadata, config in definitions:
            strategy = self._strategy_for(strategy_id, strategy_type, params, config)
            warming_up = (
                strategy.last_step is None
                or strategy.last_step.transition.reason == "warming_up"
            )
            update_started_at = time.perf_counter()
            step = strategy.advance(float(bar.close))
            metrics.record_strategy_update(
                time.perf_counter() - update_started_at,
                strategy_id,
            )
            transition = step.transition
            if warming_up and transition.reason != "warming_up":
                self._audit_warmup_completed(
                    strategy_id,
                    strategy_type,
                    bar,
                    strategy,
                    metadata,
                )
            if config is not None and config.status is StrategyStatus.PAUSED:
                self._pending.pop(strategy_id, None)
                continue
            position_changed = transition.changed
            if resume_from_stale and not position_changed:
                event = self._event(
                    strategy_id,
                    strategy_type,
                    bar.provider,
                    bar.symbol,
                    bar.interval_seconds,
                    step,
                    StrategyState.WAIT,
                    transition.current_state,
                    transition.current_state is not StrategyState.WAIT,
                    transition.reason,
                    bar.bucket_start,
                    metadata,
                )
                self._queue_signal(event, received_at)
                continue
            if not position_changed and not self._heartbeat_due(step.bar_index):
                continue
            event = self._event(
                strategy_id,
                strategy_type,
                bar.provider,
                bar.symbol,
                bar.interval_seconds,
                step,
                transition.previous_state,
                transition.current_state,
                position_changed,
                transition.reason,
                bar.bucket_start,
                metadata,
            )
            self._queue_signal(
                event,
                received_at,
                execution_price=None if tick or not position_changed else execution_price,
                execution_timestamp=None if tick or not position_changed else execution_timestamp,
                defer_execution=position_changed and tick,
            )

    @staticmethod
    def _audit_warmup_completed(
        strategy_id: str,
        strategy_type: str,
        bar: Bar,
        strategy: BaseStrategy,
        metadata: dict,
    ) -> None:
        """Record a warmup-completed audit event for the strategy that just became ready."""
        payload = strategy_context(
            strategy_id=strategy_id,
            strategy_type=strategy_type,
            symbol=bar.symbol,
            provider=bar.provider,
            interval=f"{bar.interval_seconds}s",
            execution_mode=metadata.get("execution_mode"),
            candles=strategy.bars_processed,
            source=bar.provider,
        )
        schedule_audit(
            EventType.WARMUP_COMPLETED,
            Severity.INFO,
            strategy_message("Strategy warmup completed", payload),
            entity_id=strategy_id,
            payload=payload,
        )

    def _definitions(self, bar: Bar):
        """Yield strategy definitions that should advance on this bar."""
        interval = f"{bar.interval_seconds}s"
        if self._registry is None:
            return [
                (
                    f"{strategy_type}:{bar.provider}:{bar.symbol}:{interval}",
                    strategy_type,
                    {},
                    {},
                    None,
                )
                for strategy_type in registered_types()
            ]
        return [
            (
                str(config.strategy_id),
                config.type,
                config.params,
                _execution_metadata(config),
                config,
            )
            for config in self._registry.matching(bar)
        ]

    def _strategy_for(
        self,
        strategy_id: str,
        strategy_type: str,
        params: dict,
        config: StrategyResponse | None,
    ) -> BaseStrategy:
        """Resolve or create the strategy instance for a bar definition."""
        if config is None:
            strategy = self._strategies.get(strategy_id)
            if strategy is None:
                strategy = BaseStrategy.create(strategy_type, params)
                self._strategies[strategy_id] = strategy
            return strategy
        return self.instance(config)

    def _publish_suppressed(
        self,
        pair: Pair,
        configs: list[StrategyResponse],
        detected_at: datetime,
        suppression: _DataSuppression,
    ) -> None:
        """Publish a one-time WAIT signal for strategies newly under suppression."""
        for config in configs:
            strategy_id = str(config.strategy_id)
            if strategy_id in suppression.notified:
                continue
            strategy = self.instance(config)
            position = strategy.machine.state
            step = strategy.last_step
            event = SignalUpdateEvent(
                strategy_id=strategy_id,
                strategy_type=config.type,
                provider=pair[0],
                symbol=pair[1],
                interval=f"{config.bar_interval_seconds}s",
                bar_index=0 if step is None else step.bar_index,
                timestamp=detected_at,
                previous_state=position,
                state=StrategyState.WAIT,
                state_changed=position is not StrategyState.WAIT,
                reason=suppression.reason,
                price=0.0 if step is None else step.price,
                indicators={} if step is None else step.indicators,
                metadata=_execution_metadata(config),
            )
            self._queue_signal(event, None)
            suppression.notified.add(strategy_id)

    def _publish_position(self, config: StrategyResponse, quoted_at: datetime) -> None:
        """Republish the strategy's current position as a signal update."""
        strategy = self.instance(config)
        position = strategy.machine.state
        step = strategy.last_step
        reason = None if step is None else step.transition.reason
        if position is StrategyState.WAIT and reason is None:
            reason = "warming_up"
        event = SignalUpdateEvent(
            strategy_id=str(config.strategy_id),
            strategy_type=config.type,
            provider=config.market_data_provider.lower(),
            symbol=config.symbol.upper(),
            interval=f"{config.bar_interval_seconds}s",
            bar_index=0 if step is None else step.bar_index,
            timestamp=quoted_at,
            previous_state=StrategyState.WAIT,
            state=position,
            state_changed=position is not StrategyState.WAIT,
            reason=reason,
            price=0.0 if step is None else step.price,
            indicators={} if step is None else step.indicators,
            metadata=_execution_metadata(config),
        )
        self._queue_signal(event, None)

    def _heartbeat_due(self, bar_index: int) -> bool:
        """Return whether a non-transition heartbeat should publish on this bar."""
        return self._heartbeat_bars > 0 and (bar_index + 1) % self._heartbeat_bars == 0

    def _event(
        self,
        strategy_id: str,
        strategy_type: str,
        provider: str,
        symbol: str,
        interval_seconds: int,
        step: StrategyStep,
        previous: StrategyState,
        current: StrategyState,
        changed: bool,
        reason: str | None,
        timestamp: datetime,
        metadata: dict,
    ) -> SignalUpdateEvent:
        """Build a signal update event from a strategy step and transition."""
        return SignalUpdateEvent(
            strategy_id=strategy_id,
            strategy_type=strategy_type,
            provider=provider,
            symbol=symbol,
            interval=f"{interval_seconds}s",
            bar_index=step.bar_index,
            timestamp=timestamp,
            previous_state=previous,
            state=current,
            state_changed=changed,
            reason=reason,
            price=step.price,
            indicators=step.indicators,
            metadata=metadata,
        )

    def _queue_signal(
        self,
        event: SignalUpdateEvent,
        received_at: float | None,
        *,
        execution_price: Decimal | None = None,
        execution_timestamp: datetime | None = None,
        defer_execution: bool = False,
    ) -> None:
        """Queue a signal for insert. Tick orders wait for the next priced quote."""
        if defer_execution and self._execution_worker is not None:
            self._pending[event.strategy_id] = _PendingExecution(event)
            execution_price = None
            execution_timestamp = None
        elif (
            execution_price is None
            or execution_timestamp is None
        ):
            execution_price = None
            execution_timestamp = None
        record = SignalRecord(
            event,
            execution_price=execution_price,
            execution_timestamp=execution_timestamp,
            received_at=received_at,
        )
        if self._submit(record) or not defer_execution:
            return
        pending = self._pending.get(event.strategy_id)
        if pending is not None and pending.event.signal_id == event.signal_id:
            self._pending.pop(event.strategy_id, None)

    def _submit(self, record: SignalRecord) -> bool:
        """Hand a signal to persistence, or release it immediately when unwired."""
        if self._submit_signal is None:
            self.release_saved_signal(record, True)
            return True
        return bool(self._submit_signal(record))

    def release_saved_signal(self, record: SignalRecord, inserted: bool) -> None:
        """Deliver a saved signal and enqueue its order once insert is confirmed."""
        event = record.event
        pending = self._pending.get(event.strategy_id)
        matches = pending is not None and pending.event.signal_id == event.signal_id
        if not inserted:
            if matches:
                self._pending.pop(event.strategy_id, None)
            return
        self._publisher.deliver(event)
        metrics.record_signal(
            None if record.received_at is None else time.perf_counter() - record.received_at,
            event.strategy_id,
        )
        if (
            self._execution_worker is not None
            and record.execution_price is not None
            and record.execution_timestamp is not None
            and self._publishes(event.strategy_id)
        ):
            self._execution_worker.enqueue(
                event,
                record.execution_price,
                record.execution_timestamp,
            )
        if not matches:
            return
        if not self._publishes(event.strategy_id):
            self._pending.pop(event.strategy_id, None)
            return
        pending.inserted = True
        self._enqueue_if_ready(event.strategy_id)

    def _flush_deferred(
        self,
        bar: Bar,
        execution_price: Decimal | None,
        execution_timestamp: datetime | None,
    ) -> None:
        """Attach the next tick price to deferred orders and send those already saved."""
        if execution_price is None or execution_timestamp is None:
            return
        interval = f"{bar.interval_seconds}s"
        ready = [
            strategy_id
            for strategy_id, pending in self._pending.items()
            if pending.event.provider == bar.provider
            and pending.event.symbol == bar.symbol
            and pending.event.interval == interval
        ]
        for strategy_id in ready:
            if not self._publishes(strategy_id):
                self._pending.pop(strategy_id, None)
                continue
            pending = self._pending[strategy_id]
            pending.execution_price = execution_price
            pending.execution_timestamp = execution_timestamp
            self._enqueue_if_ready(strategy_id)

    def _publishes(self, strategy_id: str) -> bool:
        """Return whether this strategy may publish signals and send orders."""
        if self._registry is None:
            return True
        try:
            config = self._registry.get(strategy_id)
        except StrategyNotFoundError:
            return False
        return config.status is StrategyStatus.ACTIVE

    def _enqueue_if_ready(self, strategy_id: str) -> None:
        """Send one deferred tick order after both the insert and the next price exist."""
        pending = self._pending.get(strategy_id)
        if pending is None:
            return
        if not self._publishes(strategy_id):
            self._pending.pop(strategy_id, None)
            return
        if (
            not pending.inserted
            or pending.execution_price is None
            or pending.execution_timestamp is None
            or self._execution_worker is None
        ):
            return
        self._pending.pop(strategy_id, None)
        self._execution_worker.enqueue(
            pending.event,
            pending.execution_price,
            pending.execution_timestamp,
        )

    def _drop_deferred(self, pair: Pair) -> None:
        """Discard deferred execution events for a suppressed provider/symbol pair."""
        ready = [
            strategy_id
            for strategy_id, pending in self._pending.items()
            if (pending.event.provider or "").lower() == pair[0]
            and pending.event.symbol.upper() == pair[1]
        ]
        for strategy_id in ready:
            self._pending.pop(strategy_id, None)


def _pair(provider: str, symbol: str) -> Pair:
    """Normalize provider and symbol into a suppression and lookup key."""
    return (provider.lower(), symbol.upper())


def _execution_metadata(config: StrategyResponse) -> dict:
    """Build the execution metadata payload attached to published signals."""
    return {
        "asset_class": config.asset_class,
        "currency": config.currency,
        "book_id": str(config.book_id) if config.book_id else None,
        "quantity": str(config.quantity) if config.quantity else None,
        "execution_mode": config.execution_mode.value,
    }
