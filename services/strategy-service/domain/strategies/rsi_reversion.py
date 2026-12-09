"""RSI mean-reversion strategy that buys oversold and exits overbought."""

from typing import cast

from domain.indicators.engine import EngineReading, IndicatorEngine
from domain.indicators.rsi import Rsi
from api.schemas import RsiParams
from domain.strategies.base import BaseStrategy


class RsiReversion(BaseStrategy):
    """Go long below oversold RSI and flat above overbought RSI."""

    strategy_type = "rsi_reversion"
    description = "Go long when RSI falls below oversold and flat when it rises above overbought."
    params_model = RsiParams

    def bind(self, engine: IndicatorEngine) -> None:
        """Register the RSI indicator from the strategy params."""
        params = cast(RsiParams, self.params)
        engine.add("rsi", Rsi(params.period))

    def signal(self, close: float, reading: EngineReading) -> tuple[bool, bool]:
        """Enter below oversold and exit above overbought."""
        rsi = cast(float, reading.values["rsi"])
        params = cast(RsiParams, self.params)
        return rsi < params.oversold, rsi > params.overbought
