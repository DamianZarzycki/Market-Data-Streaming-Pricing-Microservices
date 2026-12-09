"""Persistent strategy configuration registry with a lock-protected runtime index."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from uuid import uuid4

from sqlalchemy import select

from market_data.bars.bar_builder import Bar
from observability.metrics import metrics
from api.schemas import (
    StrategyCreate,
    StrategyResponse,
    StrategyStatus,
    StrategyUpdate,
)
from shared.trading_shared.audit import append_audit
from shared.trading_shared.db import AsyncDBSessionManager
from shared.trading_shared.enums import EntityType, EventType
from shared.trading_shared.models import Book, StrategyConfiguration
from observability.audit import strategy_context_from, strategy_message
from domain.strategies.base import BaseStrategy

_TYPE_ALIASES = {
    "sma_crossover": "sma_cross",
    "ema_crossover": "ema_cross",
}


class UnknownBookError(ValueError):
    """Raised when a create request references a book that does not exist."""

    pass


class StrategyNotFoundError(LookupError):
    """Raised when a strategy id is missing from the runtime index or database."""

    pass


def _normalize_param_aliases(strategy_type: str, params: dict) -> dict:
    """Rewrite short parameter aliases into the canonical strategy param names."""
    params = dict(params)
    if strategy_type == "sma_cross":
        if "fast" in params:
            params["fast_window"] = params.pop("fast")
        if "slow" in params:
            params["slow_window"] = params.pop("slow")
    elif strategy_type == "ema_cross":
        if "fast" in params:
            params["fast_span"] = params.pop("fast")
        if "slow" in params:
            params["slow_span"] = params.pop("slow")
    return params


def normalize_definition(strategy_type: str, params: dict) -> tuple[str, dict]:
    """Resolve type aliases and validate params by constructing the strategy once."""
    strategy_type = _TYPE_ALIASES.get(strategy_type, strategy_type)
    params = _normalize_param_aliases(strategy_type, params)
    strategy = BaseStrategy.create(strategy_type, params)
    return strategy_type, strategy.params.model_dump()


def normalize_updated_params(config: StrategyResponse, params: dict) -> dict:
    """Merge a partial params update into the existing config and re-validate."""
    merged = {
        **config.params,
        **_normalize_param_aliases(config.type, params),
    }
    return normalize_definition(config.type, merged)[1]


def _normalized_request(request: StrategyCreate) -> StrategyCreate:
    """Return a create request with normalized type, symbol, provider, and params."""
    strategy_type, params = normalize_definition(request.type, request.params)
    return request.model_copy(
        update={
            "type": strategy_type,
            "symbol": request.symbol.upper(),
            "market_data_provider": request.market_data_provider.lower(),
            "asset_class": request.asset_class.upper(),
            "currency": request.currency.upper(),
            "params": params,
        }
    )


def _response(row: StrategyConfiguration) -> StrategyResponse:
    """Map a persisted strategy configuration row into the API response model."""
    return StrategyResponse.model_validate(
        {
            "strategy_id": row.strategy_id,
            "type": row.strategy_type,
            "symbol": row.symbol,
            "asset_class": row.asset_class,
            "market_data_provider": row.market_data_provider,
            "currency": row.currency,
            "params": row.params,
            "bar_interval_seconds": row.bar_interval_seconds,
            "book_id": row.book_id,
            "quantity": row.quantity,
            "execution_mode": row.execution_mode,
            "status": row.status,
        }
    )


class StrategyRegistry:
    """Persistent strategy definitions with a lock-protected runtime index."""

    def __init__(
        self,
        on_interval: Callable[[int], None] | None = None,
        session_manager_factory: Callable[[], AsyncDBSessionManager] = AsyncDBSessionManager,
    ) -> None:
        """Store the interval callback and session factory used for persistence."""
        self._lock = threading.Lock()
        self._configs: dict[str, StrategyResponse] = {}
        self._on_interval = on_interval
        self._session_manager_factory = session_manager_factory

    async def load(self) -> None:
        """Load non-deleted strategies from the database into the runtime index."""
        try:
            async with self._session_manager_factory() as db:
                result = await db.execute(
                    select(StrategyConfiguration)
                    .where(StrategyConfiguration.status != StrategyStatus.DELETED.value)
                    .order_by(StrategyConfiguration.created_at)
                )
                configs = [_response(row) for row in result.scalars().all()]
        except Exception:
            logging.exception("Failed to load strategy configurations")
            return
        with self._lock:
            self._configs = {str(config.strategy_id): config for config in configs}
        metrics.replace_strategies(str(config.strategy_id) for config in configs)
        if self._on_interval is not None:
            for config in configs:
                self._on_interval(config.bar_interval_seconds)

    async def create(self, request: StrategyCreate) -> StrategyResponse:
        """Persist a new active strategy and add it to the runtime index."""
        normalized = _normalized_request(request)
        strategy_id = uuid4()
        async with self._session_manager_factory() as db:
            if normalized.book_id is not None:
                result = await db.execute(
                    select(Book.book_id).where(Book.book_id == normalized.book_id).limit(1)
                )
                if result.scalar_one_or_none() is None:
                    raise UnknownBookError(f"Unknown book_id: {normalized.book_id}")
            row = StrategyConfiguration(
                strategy_id=strategy_id,
                strategy_type=normalized.type,
                symbol=normalized.symbol,
                asset_class=normalized.asset_class,
                market_data_provider=normalized.market_data_provider,
                currency=normalized.currency,
                params=normalized.params,
                bar_interval_seconds=normalized.bar_interval_seconds,
                book_id=normalized.book_id,
                quantity=normalized.quantity,
                execution_mode=normalized.execution_mode.value,
                status=StrategyStatus.ACTIVE.value,
            )
            db.session.add(row)
            created = _response(row)
            payload = strategy_context_from(
                created,
                after=created.model_dump(mode="json"),
            )
            append_audit(
                db.session,
                EventType.STRATEGY_CREATED,
                strategy_message("Strategy created", payload),
                service_name="strategy-service",
                entity_type=EntityType.STRATEGY.value,
                entity_id=str(strategy_id),
                payload=payload,
            )
            logging.info(strategy_message("Strategy created", payload))
            await db.commit()
        config = _response(row)
        with self._lock:
            self._configs[str(strategy_id)] = config
        metrics.open_strategy(str(strategy_id))
        if self._on_interval is not None:
            self._on_interval(config.bar_interval_seconds)
        return config

    def list(self) -> list[StrategyResponse]:
        """Return a snapshot of every strategy currently in the runtime index."""
        with self._lock:
            return list(self._configs.values())

    def get(self, strategy_id: str) -> StrategyResponse:
        """Return one strategy by id, or raise if it is not in the index."""
        with self._lock:
            config = self._configs.get(str(strategy_id))
        if config is None:
            raise StrategyNotFoundError(f"Unknown strategy_id: {strategy_id}")
        return config

    async def update(
        self,
        strategy_id: str,
        update: StrategyUpdate,
    ) -> tuple[StrategyResponse, bool]:
        """Persist param or status changes and refresh the runtime index entry."""
        current = self.get(strategy_id)
        params_changed = False
        params = current.params
        if update.params is not None:
            params = normalize_updated_params(current, update.params)
            params_changed = params != current.params
        next_status = update.status or current.status
        async with self._session_manager_factory() as db:
            result = await db.execute(
                select(StrategyConfiguration)
                .where(StrategyConfiguration.strategy_id == current.strategy_id)
                .limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                raise StrategyNotFoundError(f"Unknown strategy_id: {strategy_id}")
            before = current.model_dump(mode="json")
            row.params = params
            row.status = next_status.value
            updated = _response(row)
            after = updated.model_dump(mode="json")
            payload = strategy_context_from(updated, before=before, after=after)
            if params_changed:
                append_audit(
                    db.session,
                    EventType.STRATEGY_UPDATED,
                    strategy_message("Strategy updated", payload),
                    service_name="strategy-service",
                    entity_type=EntityType.STRATEGY.value,
                    entity_id=str(current.strategy_id),
                    payload=payload,
                )
                logging.info(strategy_message("Strategy updated", payload))
            if current.status is not updated.status:
                event_type = (
                    EventType.STRATEGY_PAUSED
                    if updated.status is StrategyStatus.PAUSED
                    else EventType.STRATEGY_RESUMED
                )
                action = (
                    "Strategy paused"
                    if event_type is EventType.STRATEGY_PAUSED
                    else "Strategy resumed"
                )
                append_audit(
                    db.session,
                    event_type,
                    strategy_message(action, payload),
                    service_name="strategy-service",
                    entity_type=EntityType.STRATEGY.value,
                    entity_id=str(current.strategy_id),
                    payload=payload,
                )
                logging.info(strategy_message(action, payload))
            await db.commit()
        with self._lock:
            self._configs[str(current.strategy_id)] = updated
        return updated, params_changed

    async def delete(self, strategy_id: str) -> StrategyResponse:
        """Soft-delete a strategy in the database and remove it from the runtime index."""
        current = self.get(strategy_id)
        async with self._session_manager_factory() as db:
            result = await db.execute(
                select(StrategyConfiguration)
                .where(StrategyConfiguration.strategy_id == current.strategy_id)
                .limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                raise StrategyNotFoundError(f"Unknown strategy_id: {strategy_id}")
            row.status = StrategyStatus.DELETED.value
            deleted = _response(row)
            payload = strategy_context_from(
                deleted,
                before=current.model_dump(mode="json"),
                after=deleted.model_dump(mode="json"),
            )
            append_audit(
                db.session,
                EventType.STRATEGY_DELETED,
                strategy_message("Strategy deleted", payload),
                service_name="strategy-service",
                entity_type=EntityType.STRATEGY.value,
                entity_id=str(current.strategy_id),
                payload=payload,
            )
            logging.info(strategy_message("Strategy deleted", payload))
            await db.commit()
        with self._lock:
            self._configs.pop(str(current.strategy_id), None)
        metrics.close_strategy(str(current.strategy_id))
        return deleted

    def matching(self, bar: Bar) -> list[StrategyResponse]:
        """Return active or paused strategies for this provider, symbol, and interval.

        Paused strategies still need the bar so their indicators stay current.
        Callers that publish signals or orders must check status themselves.
        """
        with self._lock:
            configs = tuple(self._configs.values())
        return [
            config
            for config in configs
            if config.status in (StrategyStatus.ACTIVE, StrategyStatus.PAUSED)
            and config.market_data_provider.lower() == bar.provider.lower()
            and config.symbol.upper() == bar.symbol.upper()
            and config.bar_interval_seconds == bar.interval_seconds
        ]
