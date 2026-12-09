"""SMA crossover strategy that goes long while the fast average leads the slow."""

from typing import cast

from domain.indicators.engine import IndicatorEngine
from domain.indicators.rolling import RollingMean
from api.schemas import SmaParams
from domain.strategies.base import CrossoverStrategy


class SmaCross(CrossoverStrategy):
    """Go long while the fast SMA is above the slow SMA."""

    strategy_type = "sma_cross"
    description = "Go long while the fast SMA is above the slow SMA."
    params_model = SmaParams

    def bind(self, engine: IndicatorEngine) -> None:
        """Register fast and slow rolling means from the strategy params."""
        params = cast(SmaParams, self.params)
        engine.add("fast", RollingMean(params.fast_window))
        engine.add("slow", RollingMean(params.slow_window))
