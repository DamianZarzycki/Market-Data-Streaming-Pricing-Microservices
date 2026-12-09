"""Shared strategy base classes, registry helpers, and per-bar step records."""

import inspect
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import ClassVar

from pydantic import BaseModel

from domain.indicators.donchian import Channel
from domain.indicators.engine import EngineReading, IndicatorEngine
from domain.state_machine import PositionStateMachine, StateTransition, StrategyState

WAIT = StrategyState.WAIT.value
FLAT = StrategyState.FLAT.value
LONG = StrategyState.LONG.value

_REGISTRY: dict[str, type["BaseStrategy"]] = {}


@dataclass(frozen=True, slots=True)
class StrategyStep:
    """One bar advance: index, transition, close, and flattened indicator values."""

    bar_index: int
    transition: StateTransition
    price: float
    indicators: dict[str, float]


class BaseStrategy(ABC):
    """Shared position machine. A subclass supplies indicators and the entry rule."""

    strategy_type: ClassVar[str]
    description: ClassVar[str]
    params_model: ClassVar[type[BaseModel]]

    def __init_subclass__(cls, **kwargs: object) -> None:
        """Register concrete subclasses by strategy_type when the class is defined."""
        super().__init_subclass__(**kwargs)
        if inspect.isabstract(cls):
            return
        strategy_type = cls.strategy_type
        if strategy_type in _REGISTRY:
            raise ValueError(f"Strategy type {strategy_type!r} is already registered")
        _REGISTRY[strategy_type] = cls

    def __init__(self, params: BaseModel) -> None:
        """Bind indicators, create the position machine, and reset bar counters."""
        self.params = params
        self._machine = PositionStateMachine()
        self._engine = IndicatorEngine()
        self.bind(self._engine)
        self._bars_processed = 0
        self._last_step: StrategyStep | None = None

    @classmethod
    def create(cls, strategy_type: str, params: dict | None = None) -> "BaseStrategy":
        """Build one strategy. Invalid params raise ValidationError."""
        try:
            strategy_cls = _REGISTRY[strategy_type]
        except KeyError as exc:
            raise ValueError(f"Unknown strategy type: {strategy_type}") from exc
        model = strategy_cls.params_model.model_validate(params or {})
        return strategy_cls(model)

    @abstractmethod
    def bind(self, engine: IndicatorEngine) -> None:
        """Register the indicators this strategy reads."""

    @abstractmethod
    def signal(self, close: float, reading: EngineReading) -> tuple[bool, bool]:
        """Return enter, then exit. The caller already knows the indicators are ready."""

    @property
    def machine(self) -> PositionStateMachine:
        """Return the long-only position state machine for this strategy."""
        return self._machine

    @property
    def warmup_bars(self) -> int:
        """Return how many bars the bound indicators need before becoming ready."""
        return self._engine.warmup

    @property
    def bars_processed(self) -> int:
        """Return how many closes have been advanced through this strategy."""
        return self._bars_processed

    @property
    def last_step(self) -> StrategyStep | None:
        """Return the most recent StrategyStep, or None before the first advance."""
        return self._last_step

    def advance(self, price: float) -> StrategyStep:
        """Update indicators, apply entry/exit/hold rules, and store the resulting step."""
        bar_index = self._bars_processed
        self._bars_processed += 1
        reading = self._engine.update(price)
        if not reading.ready:
            transition = self._machine.mark_warming_up()
        else:
            enter, exit_ = self.signal(float(price), reading)
            if enter:
                transition = self._machine.enter_long(ready=True, reason="entry")
            elif exit_:
                transition = self._machine.exit_to_flat(ready=True, reason="exit")
            else:
                transition = self._machine.hold(ready=True, reason="hold")
        step = StrategyStep(
            bar_index,
            transition,
            float(price),
            _indicator_values(reading),
        )
        self._last_step = step
        return step

    def on_close(self, price: float) -> str:
        """Advance on a close and return the resulting state as a string value."""
        return self.advance(price).transition.current_state.value


class CrossoverStrategy(BaseStrategy):
    """Long while the fast average is above the slow one. A subclass binds both."""

    def signal(self, close: float, reading: EngineReading) -> tuple[bool, bool]:
        """Enter when fast is above slow; otherwise exit."""
        fast = float(reading.values["fast"])
        slow = float(reading.values["slow"])
        is_long = fast > slow
        return is_long, not is_long


def registered_types() -> list[str]:
    """Return the sorted list of registered concrete strategy type names."""
    return sorted(_REGISTRY)


def strategy_class(strategy_type: str) -> type[BaseStrategy]:
    """Look up the concrete strategy class registered under a type name."""
    return _REGISTRY[strategy_type]


# TODO there is probably better way to do this
def _indicator_values(reading: EngineReading) -> dict[str, float]:
    """Flatten engine readings into a plain float map, expanding channel bands."""
    values: dict[str, float] = {}
    for name, value in reading.values.items():
        if isinstance(value, Channel):
            values[f"{name}_upper"] = value.upper
            values[f"{name}_lower"] = value.lower
        elif value is not None:
            values[name] = float(value)
    return values


# TODO there is probably better way to do this
def catalog_entries() -> list[dict]:
    """Build API catalog rows describing each registered strategy and its params schema."""
    entries = []
    for strategy_type in registered_types():
        strategy = _REGISTRY[strategy_type]
        entries.append(
            {
                "type": strategy.strategy_type,
                "description": strategy.description,
                "parameters": strategy.params_model.model_json_schema(),
            }
        )
    return entries
