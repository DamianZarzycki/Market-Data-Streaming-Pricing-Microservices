"""Deterministic price replay that advances a strategy and records each step."""

from collections.abc import Iterable

from domain.strategies.base import BaseStrategy, StrategyStep


def run_replay(strategy: BaseStrategy, prices: Iterable[float]) -> list[StrategyStep]:
    """Advance the strategy through each price and return the domain steps."""
    return [strategy.advance(price) for price in prices]
