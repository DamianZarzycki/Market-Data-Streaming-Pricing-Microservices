"""Bollinger mean-reversion strategy that buys below the lower band."""

from typing import cast

from domain.indicators.engine import EngineReading, IndicatorEngine
from domain.indicators.rolling import RollingMean, RollingStd
from api.schemas import BollingerParams
from domain.strategies.base import BaseStrategy


class BollingerReversion(BaseStrategy):
    """Go long below the lower band and flat above the midline."""

    strategy_type = "bollinger_reversion"
    description = "Go long on a close below the lower band and flat on a close above the midline."
    params_model = BollingerParams

    def bind(self, engine: IndicatorEngine) -> None:
        """Register mid and standard-deviation indicators from the strategy params."""
        params = cast(BollingerParams, self.params)
        engine.add("mid", RollingMean(params.window))
        engine.add("std", RollingStd(params.window))

    def signal(self, close: float, reading: EngineReading) -> tuple[bool, bool]:
        """Enter below the lower band and exit above the midline."""
        mid = cast(float, reading.values["mid"])
        std = cast(float, reading.values["std"])
        lower = mid - cast(BollingerParams, self.params).k * std
        return close < lower, close > mid
