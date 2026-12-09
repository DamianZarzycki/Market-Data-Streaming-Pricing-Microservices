"""Helpers that format strategy audit messages and schedule async audit writes."""

import asyncio
import logging
from collections.abc import Mapping
from typing import Any

from shared.trading_shared.audit import AuditLogger
from shared.trading_shared.enums import EntityType, EventType, Severity


audit_logger = AuditLogger("strategy-service")


def strategy_message(action: str, payload: Mapping[str, Any]) -> str:
    """Build a one-line audit message with the common strategy identity fields."""
    return (
        f"{action} strategy_id={payload.get('strategy_id')} "
        f"strategy_type={payload.get('strategy_type')} symbol={payload.get('symbol')} "
        f"provider={payload.get('provider')} interval={payload.get('interval')} "
        f"execution_mode={payload.get('execution_mode')}"
    )


def strategy_context(
    *,
    strategy_id: object,
    strategy_type: object = None,
    symbol: object = None,
    provider: object = None,
    interval: object = None,
    execution_mode: object = None,
    **extra: Any,
) -> dict[str, Any]:
    """Build a strategy audit payload, dropping keys whose values are None."""
    payload = {
        "strategy_id": str(strategy_id),
        "strategy_type": _value(strategy_type),
        "symbol": _value(symbol),
        "provider": _value(provider),
        "interval": _value(interval),
        "execution_mode": _value(execution_mode),
    }
    payload.update(extra)
    return {key: value for key, value in payload.items() if value is not None}


def strategy_context_from(source: object, **extra: Any) -> dict[str, Any]:
    """Extract a strategy audit payload from a config, event, or similar object."""
    metadata = getattr(source, "metadata", None)
    if not isinstance(metadata, Mapping):
        metadata = {}
    interval = getattr(source, "interval", None)
    if interval is None:
        seconds = getattr(source, "bar_interval_seconds", None)
        interval = f"{seconds}s" if seconds is not None else None
    return strategy_context(
        strategy_id=getattr(source, "strategy_id"),
        strategy_type=getattr(source, "strategy_type", getattr(source, "type", None)),
        symbol=getattr(source, "symbol", None),
        provider=getattr(
            source,
            "provider",
            getattr(source, "market_data_provider", None),
        ),
        interval=interval,
        execution_mode=metadata.get(
            "execution_mode",
            getattr(source, "execution_mode", None),
        ),
        **extra,
    )


def schedule_audit(
    event_type: EventType,
    severity: Severity,
    message: str,
    *,
    entity_id: object = "",
    correlation_id: object = "",
    payload: dict[str, Any] | None = None,
) -> asyncio.Task[None] | None:
    """Log immediately and schedule an async audit write when an event loop is running."""
    fields = payload or {}
    logging.log(
        _log_level(severity),
        "%s event_type=%s strategy_id=%s symbol=%s provider=%s payload=%s",
        message,
        event_type.value,
        fields.get("strategy_id", entity_id),
        fields.get("symbol"),
        fields.get("provider"),
        fields,
    )
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        logging.warning("Skipped async audit without a running event loop event_type=%s", event_type.value)
        return None
    task = loop.create_task(
        audit_logger.awrite(
            event_type,
            severity,
            message,
            entity_type=EntityType.STRATEGY.value if entity_id else "",
            entity_id=str(entity_id) if entity_id else "",
            correlation_id=str(correlation_id) if correlation_id else "",
            payload=fields,
        ),
        name=f"audit-{event_type.value.lower()}",
    )
    task.add_done_callback(_report_failure)
    return task


def _value(value: object) -> object:
    """Return an enum's .value when present, otherwise the original object."""
    return getattr(value, "value", value)


def _log_level(severity: Severity) -> int:
    """Map an audit Severity to the matching standard logging level."""
    return {
        Severity.INFO: logging.INFO,
        Severity.WARNING: logging.WARNING,
        Severity.ERROR: logging.ERROR,
    }[severity]


def _report_failure(task: asyncio.Task[None]) -> None:
    """Log an error when a background audit task finishes with an exception."""
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logging.error(
            "Strategy audit task failed",
            exc_info=(type(error), error, error.__traceback__),
        )
