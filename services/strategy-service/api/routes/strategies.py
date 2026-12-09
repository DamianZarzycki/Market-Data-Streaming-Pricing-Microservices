"""HTTP routes for creating, updating, and inspecting strategy definitions."""

from uuid import UUID

from fastapi import FastAPI, Request, status
from pydantic import ValidationError

from observability.metrics import metrics
from api.schemas import (
    StrategyCreate,
    StrategyListResponse,
    StrategyMetricsResponse,
    StrategyResponse,
    StrategyStatus,
    StrategyStateResponse,
    StrategyUpdate,
)
from shared.trading_shared.http_errors import ApiError
from domain.state_machine import StrategyState
from orchestration.registry import (
    StrategyNotFoundError,
    UnknownBookError,
    normalize_updated_params,
)


def register(app: FastAPI) -> None:
    """Register strategy CRUD, metrics, and runtime-state endpoints."""

    @app.get(
        "/strategies",
        response_model=StrategyListResponse,
        status_code=status.HTTP_200_OK,
    )
    def list_strategies(request: Request) -> StrategyListResponse:
        """Return every non-deleted strategy definition in the registry."""
        return StrategyListResponse(
            strategies=request.app.state.strategy_registry.list()
        )

    @app.post(
        "/strategies",
        response_model=StrategyResponse,
        status_code=status.HTTP_201_CREATED,
    )
    async def create_strategy(
        item: StrategyCreate,
        request: Request,
    ) -> StrategyResponse:
        """Create a strategy, then warm its history before returning it."""
        registry = request.app.state.strategy_registry
        try:
            created = await registry.create(item)
        except UnknownBookError as exc:
            raise ApiError(status.HTTP_404_NOT_FOUND, str(exc)) from exc
        except (ValidationError, ValueError) as exc:
            raise ApiError(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
        await request.app.state.history_warmup.warm_config(created)
        return created

    @app.get(
        "/strategies/{strategy_id}",
        response_model=StrategyResponse,
        status_code=status.HTTP_200_OK,
    )
    def get_strategy(strategy_id: UUID, request: Request) -> StrategyResponse:
        """Return one stored strategy definition by id."""
        try:
            return request.app.state.strategy_registry.get(str(strategy_id))
        except StrategyNotFoundError as exc:
            raise ApiError(status.HTTP_404_NOT_FOUND, str(exc)) from exc

    @app.put(
        "/strategies/{strategy_id}",
        response_model=StrategyResponse,
        status_code=status.HTTP_200_OK,
    )
    async def update_strategy(
        strategy_id: UUID,
        item: StrategyUpdate,
        request: Request,
    ) -> StrategyResponse:
        """Update status or params, discarding live state when params change."""
        registry = request.app.state.strategy_registry
        runner = request.app.state.strategy_runner
        try:
            current = registry.get(str(strategy_id))
            params_changed = False
            if item.params is not None:
                params_changed = (
                    normalize_updated_params(current, item.params) != current.params
                )
            if params_changed and runner.holds_live_position(current):
                raise ApiError(
                    status.HTTP_409_CONFLICT,
                    "Cannot change parameters while a LIVE strategy is LONG",
                )
            updated, params_changed = await registry.update(str(strategy_id), item)
        except StrategyNotFoundError as exc:
            raise ApiError(status.HTTP_404_NOT_FOUND, str(exc)) from exc
        except (ValidationError, ValueError) as exc:
            raise ApiError(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
        if params_changed:
            runner.discard(str(strategy_id))
        if updated.status is StrategyStatus.ACTIVE:
            await request.app.state.history_warmup.warm_config(updated)
        return updated

#TODO status also needs to be checkd, active ones should not be deleted
    @app.delete(
        "/strategies/{strategy_id}",
        response_model=StrategyResponse,
        status_code=status.HTTP_200_OK,
    )
    async def delete_strategy(
        strategy_id: UUID,
        request: Request,
    ) -> StrategyResponse:
        """Soft-delete a strategy and drop its runner and publisher state."""
        registry = request.app.state.strategy_registry
        runner = request.app.state.strategy_runner
        try:
            current = registry.get(str(strategy_id))
            if runner.holds_live_position(current):
                raise ApiError(
                    status.HTTP_409_CONFLICT,
                    "Cannot delete a LIVE strategy while it is LONG",
                )
            deleted = await registry.delete(str(strategy_id))
        except StrategyNotFoundError as exc:
            raise ApiError(status.HTTP_404_NOT_FOUND, str(exc)) from exc
        runner.discard(str(strategy_id))
        request.app.state.signal_publisher.forget(str(strategy_id))
        return deleted

    @app.get(
        "/strategies/{strategy_id}/metrics",
        response_model=StrategyMetricsResponse,
        status_code=status.HTTP_200_OK,
    )
    def strategy_metrics(
        strategy_id: UUID,
        request: Request,
    ) -> StrategyMetricsResponse:
        """Return latency and signal metrics for one strategy."""
        strategy_key = str(strategy_id)
        try:
            request.app.state.strategy_registry.get(strategy_key)
        except StrategyNotFoundError as exc:
            raise ApiError(status.HTTP_404_NOT_FOUND, str(exc)) from exc
        snapshot = metrics.snapshot_strategy(strategy_key)
        if snapshot is None:
            metrics.open_strategy(strategy_key)
            snapshot = metrics.snapshot_strategy(strategy_key)
        assert snapshot is not None
        return StrategyMetricsResponse.model_validate(snapshot)

    @app.get(
        "/strategies/{strategy_id}/state",
        response_model=StrategyStateResponse,
        status_code=status.HTTP_200_OK,
    )
    async def strategy_state(
        strategy_id: UUID,
        request: Request,
    ) -> StrategyStateResponse:
        """Return the live position state and indicators for one strategy."""
        try:
            config = request.app.state.strategy_registry.get(str(strategy_id))
        except StrategyNotFoundError as exc:
            raise ApiError(status.HTTP_404_NOT_FOUND, str(exc)) from exc
        runner = request.app.state.strategy_runner
        strategy = runner.instance(config)
        last = strategy.last_step
        suppression_reason = runner.suppression_reason(
            config.market_data_provider,
            config.symbol,
        )
        if suppression_reason is not None:
            state = StrategyState.WAIT
            reason = suppression_reason
        else:
            state = (
                last.transition.current_state
                if last is not None
                else StrategyState.WAIT
            )
            reason = last.transition.reason if last is not None else "warming_up"
        return StrategyStateResponse(
            strategy_id=config.strategy_id,
            type=config.type,
            status=config.status,
            state=state,
            reason=reason,
            bars_processed=strategy.bars_processed,
            warmup_bars=strategy.warmup_bars,
            warmup_remaining=max(
                0,
                strategy.warmup_bars - strategy.bars_processed,
            ),
            indicators=last.indicators if last is not None else {},
        )
