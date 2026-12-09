"""HTTP routes for replaying strategies over a close series."""

from uuid import UUID

from fastapi import FastAPI, Request, status
from pydantic import ValidationError

from orchestration.replay import run_replay
from api.schemas import ReplayPrices, ReplayRequest, ReplayResponse, ReplayStep
from shared.trading_shared.env import env_int
from shared.trading_shared.http_errors import ApiError
from domain.strategies.base import BaseStrategy, StrategyStep
from orchestration.registry import StrategyNotFoundError, normalize_definition

MAX_PRICES = env_int("STRATEGY_REPLAY_MAX_PRICES", 10_000, minimum=1)


def _to_replay_step(step: StrategyStep) -> ReplayStep:
    """Copy one trusted domain step into the HTTP replay payload."""
    transition = step.transition
    return ReplayStep.model_construct(
        bar_index=step.bar_index,
        previous_state=transition.previous_state,
        state=transition.current_state,
        state_changed=transition.changed,
        reason=transition.reason,
        price=step.price,
        indicators=step.indicators,
    )


def to_replay_steps(steps: list[StrategyStep]) -> list[ReplayStep]:
    """Map a domain replay into ReplayStep models without revalidating engine output."""
    return [_to_replay_step(step) for step in steps]


def _check_size(prices: list[float]) -> None:
    """Reject a replay series that exceeds the configured price limit."""
    if len(prices) > MAX_PRICES:
        raise ApiError(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            f"prices cannot contain more than {MAX_PRICES} items",
        )


def register(app: FastAPI) -> None:
    """Register stored-strategy and ad-hoc replay endpoints."""

    @app.post(
        "/strategies/{strategy_id}/replay",
        response_model=ReplayResponse,
        status_code=status.HTTP_200_OK,
    )
    def replay_strategy(
        strategy_id: UUID,
        item: ReplayPrices,
        request: Request,
    ) -> ReplayResponse:
        """Replay a stored strategy over the given close series."""
        _check_size(item.prices)
        try:
            config = request.app.state.strategy_registry.get(str(strategy_id))
        except StrategyNotFoundError as exc:
            raise ApiError(status.HTTP_404_NOT_FOUND, str(exc)) from exc
        strategy = BaseStrategy.create(config.type, config.params)
        return ReplayResponse(
            strategy_id=config.strategy_id,
            type=config.type,
            params=config.params,
            warmup_bars=strategy.warmup_bars,
            steps=to_replay_steps(run_replay(strategy, item.prices)),
        )

    @app.post(
        "/replay",
        response_model=ReplayResponse,
        status_code=status.HTTP_200_OK,
    )
    def replay_definition(item: ReplayRequest) -> ReplayResponse:
        """Replay an ad-hoc strategy type and params over the given closes."""
        _check_size(item.prices)
        try:
            strategy_type, params = normalize_definition(item.type, item.params)
        except (ValidationError, ValueError) as exc:
            raise ApiError(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
        strategy = BaseStrategy.create(strategy_type, params)
        return ReplayResponse(
            type=strategy_type,
            params=params,
            warmup_bars=strategy.warmup_bars,
            steps=to_replay_steps(run_replay(strategy, item.prices)),
        )
