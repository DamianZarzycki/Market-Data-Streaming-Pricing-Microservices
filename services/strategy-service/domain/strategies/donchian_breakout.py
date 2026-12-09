"""Donchian breakout strategy that goes long above the prior channel."""

from typing import cast

from domain.indicators.donchian import Channel, Donchian
from domain.indicators.engine import EngineReading, IndicatorEngine
from api.schemas import DonchianParams
from domain.strategies.base import BaseStrategy


class DonchianBreakout(BaseStrategy):
    """Go long above the prior channel and flat below it."""

    strategy_type = "donchian_breakout"
    description = "Go long on a close above the prior channel and flat on a close below it."
    params_model = DonchianParams

    def bind(self, engine: IndicatorEngine) -> None:
        """Register the Donchian channel indicator from the strategy params."""
        params = cast(DonchianParams, self.params)
        engine.add("channel", Donchian(params.window))

    def signal(self, close: float, reading: EngineReading) -> tuple[bool, bool]:
        """Enter above the prior upper band and exit below the prior lower band."""
        channel = cast(Channel, reading.values["channel"])
        return close > channel.upper, close < channel.lower
