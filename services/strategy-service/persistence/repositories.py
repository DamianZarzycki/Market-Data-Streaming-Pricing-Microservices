"""Async repository methods that insert and list strategy bars and signals."""

import logging
from collections.abc import Callable
from decimal import Decimal

from persistence.records import BarRecord, SignalRecord
from api.schemas import SUPPRESSED_DATA_REASONS, Bar, SignalUpdateEvent
from shared.trading_shared.audit import append_audit
from shared.trading_shared.db import AsyncDBSessionManager
from shared.trading_shared.enums import EntityType, EventType, Severity
from observability.audit import strategy_context_from, strategy_message


class StrategyRepository:
    """Own short async transactions for idempotent strategy persistence."""

    def __init__(
        self,
        session_manager_factory: Callable[[], AsyncDBSessionManager] = AsyncDBSessionManager,
    ) -> None:
        """Store the session-manager factory used for each short transaction."""
        self._session_manager_factory = session_manager_factory

    async def save_bar(self, record: BarRecord) -> bool:
        """Insert one bar record and return whether a new row was written."""
        async with self._session_manager_factory() as db:
            inserted = await db.strategy_bars.insert(
                provider=record.provider,
                symbol=record.symbol,
                interval_seconds=record.interval_seconds,
                bucket_start=record.bucket_start,
                open=record.open,
                high=record.high,
                low=record.low,
                close=record.close,
            )
            await db.commit()
        return inserted

    async def list_bars(
        self,
        *,
        provider: str,
        symbol: str,
        interval_seconds: int,
        limit: int = 200,
    ) -> list[Bar]:
        """Return recent bars for a pair in chronological order."""
        async with self._session_manager_factory() as db:
            rows = await db.strategy_bars.list_recent(
                provider=provider.lower(),
                symbol=symbol.upper(),
                interval_seconds=interval_seconds,
                limit=limit,
            )
        return [
            Bar(
                bucket_start=row.bucket_start,
                open=float(row.open),
                high=float(row.high),
                low=float(row.low),
                close=float(row.close),
            )
            for row in reversed(rows)
        ]

    async def save_signal(self, record: SignalRecord) -> bool:
        """Insert one signal and append an audit row when the state changed or was suppressed."""
        event = record.event
        metadata = dict(event.metadata)
        if event.reason is not None:
            metadata["reason"] = event.reason
        values = {
            "signal_id": event.signal_id,
            "strategy_id": event.strategy_id,
            "strategy_type": event.strategy_type,
            "provider": event.provider,
            "symbol": event.symbol,
            "interval": event.interval,
            "bar_index": event.bar_index,
            "bar_time": event.timestamp,
            "previous_state": event.previous_state.value,
            "state": event.state.value,
            "state_changed": event.state_changed,
            "price": Decimal(str(event.price)),
            "indicators": event.indicators,
            "metadata_": metadata,
        }
        async with self._session_manager_factory() as db:
            inserted = await db.strategy_signals.insert(values)
            suppressed = event.reason in SUPPRESSED_DATA_REASONS
            if inserted and (event.state_changed or suppressed):
                event_type = (
                    EventType.SIGNAL_SUPPRESSED
                    if suppressed
                    else EventType.SIGNAL_STATE_CHANGED
                )
                severity = Severity.WARNING if suppressed else Severity.INFO
                action = "Strategy signal suppressed" if suppressed else "Strategy signal state changed"
                payload = strategy_context_from(
                    event,
                    previous_state=event.previous_state.value,
                    state=event.state.value,
                    reason=event.reason,
                    signal=event.model_dump(mode="json"),
                )
                append_audit(
                    db.session,
                    event_type,
                    strategy_message(action, payload),
                    service_name="strategy-service",
                    severity=severity,
                    entity_type=EntityType.STRATEGY.value,
                    entity_id=event.strategy_id,
                    correlation_id=str(event.signal_id),
                    payload=payload,
                )
                logging.log(
                    logging.WARNING if suppressed else logging.INFO,
                    strategy_message(action, payload),
                )
            await db.commit()
        return inserted

    async def list_signals(
        self,
        *,
        strategy_id: str | None = None,
        symbol: str | None = None,
        limit: int = 50,
    ) -> list[SignalUpdateEvent]:
        """Return recent signal events, optionally filtered by strategy or symbol."""
        async with self._session_manager_factory() as db:
            rows = await db.strategy_signals.list_recent(
                strategy_id=strategy_id,
                symbol=None if symbol is None else symbol.upper(),
                limit=limit,
            )
        events = []
        for row in rows:
            metadata = dict(row.metadata_ or {})
            reason = metadata.pop("reason", None)
            events.append(
                SignalUpdateEvent(
                    signal_id=row.signal_id,
                    strategy_id=row.strategy_id,
                    strategy_type=row.strategy_type,
                    provider=row.provider,
                    symbol=row.symbol,
                    interval=row.interval,
                    bar_index=row.bar_index,
                    timestamp=row.bar_time,
                    previous_state=row.previous_state,
                    state=row.state,
                    state_changed=row.state_changed,
                    price=float(row.price),
                    indicators=row.indicators,
                    reason=reason,
                    metadata=metadata,
                )
            )
        return events
