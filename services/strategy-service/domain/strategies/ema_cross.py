"""EMA crossover strategy that goes long while the fast average leads the slow."""

from typing import cast

from domain.indicators.ema import Ema
from domain.indicators.engine import IndicatorEngine
from api.schemas import EmaParams
from domain.strategies.base import CrossoverStrategy


class EmaCross(CrossoverStrategy):
    """Go long while the fast EMA is above the slow EMA."""

    strategy_type = "ema_cross"
    description = "Go long while the fast EMA is above the slow EMA."
    params_model = EmaParams

    def bind(self, engine: IndicatorEngine) -> None:
        """Register fast and slow EMAs from the strategy params."""
        params = cast(EmaParams, self.params)
        engine.add("fast", Ema(params.fast_span))
        engine.add("slow", Ema(params.slow_span))
