"""Pydantic request and response models for the strategy-service HTTP API."""

from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from math import isfinite
from typing import Any, ClassVar, Literal, Self
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from domain.state_machine import StrategyState

STALE_DATA = "STALE_DATA"
MISSING_DATA = "MISSING"
SUPPRESSED_DATA_REASONS = frozenset({STALE_DATA, MISSING_DATA})


class CatalogStrategy(BaseModel):
    """One strategy type listed in the catalog with its parameter schema."""

    type: str
    description: str
    parameters: dict[str, Any]


class CatalogResponse(BaseModel):
    """Payload returned by GET /catalog."""

    strategies: list[CatalogStrategy]


class HealthResponse(BaseModel):
    """Liveness view of stream, persistence, and execution workers."""

    service: str
    status: str
    market_data_connection: str
    accepted: int
    rejected_quotes: int
    persistence_queue_depth: int = 0
    persistence_enqueued: int = 0
    persistence_persisted: int = 0
    persistence_dropped: int = 0
    persistence_errors: int = 0
    execution_queue_depth: int = 0
    execution_enqueued: int = 0
    execution_dropped: int = 0
    execution_errors: int = 0


class PercentileSummary(BaseModel):
    """Latency percentiles for one measured window."""

    count: int
    p50_ms: float | None = None
    p95_ms: float | None = None
    p99_ms: float | None = None
    max_ms: float | None = None


class MetricsResponse(BaseModel):
    """Service-wide throughput and latency snapshot."""

    service: str
    window: int
    quotes_processed: int
    bars_closed: int
    signals_published: int
    strategy_update: PercentileSummary
    quote_to_signal: PercentileSummary


class StrategyMetricsResponse(BaseModel):
    """Per-strategy throughput and latency snapshot."""

    strategy_id: UUID
    window: int
    signals_published: int
    strategy_update: PercentileSummary
    quote_to_signal: PercentileSummary


class StateStep(BaseModel):
    """One bar's state transition and indicator snapshot."""

    bar_index: int
    previous_state: StrategyState
    state: StrategyState
    state_changed: bool
    price: float
    indicators: dict[str, float] = Field(default_factory=dict)


class SignalUpdateEvent(StateStep):
    """SSE and history payload for a published strategy signal."""

    model_config = ConfigDict(frozen=True)

    event_type: Literal["signal_update"] = "signal_update"
    signal_id: UUID = Field(default_factory=uuid4)
    strategy_id: str
    strategy_type: str
    symbol: str
    interval: str
    provider: str | None = None
    timestamp: datetime
    reason: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class ExecutionMode(StrEnum):
    """Whether signals are paper-logged or sent to live execution."""

    PAPER = "PAPER"
    LIVE = "LIVE"


class StrategyStatus(StrEnum):
    """Lifecycle status of a stored strategy definition."""

    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    DELETED = "DELETED"


class StrategyCreate(BaseModel):
    """Body for creating a new strategy definition."""

    model_config = ConfigDict(str_strip_whitespace=True)

    type: str
    symbol: str
    asset_class: str
    market_data_provider: str
    currency: str = "USD"
    params: dict[str, Any] = Field(default_factory=dict)
    bar_interval_seconds: int = Field(default=60, ge=0)
    book_id: UUID | None = None
    quantity: Decimal | None = Field(default=None, gt=0)
    execution_mode: ExecutionMode = ExecutionMode.PAPER

    @model_validator(mode="after")
    def live_has_execution_terms(self) -> Self:
        """Require book and quantity when execution mode is LIVE."""
        if self.execution_mode is ExecutionMode.LIVE:
            if self.book_id is None:
                raise ValueError("book_id is required in LIVE mode")
            if self.quantity is None:
                raise ValueError("quantity is required in LIVE mode")
        return self


class StrategyResponse(StrategyCreate):
    """Stored strategy definition returned to API clients."""

    strategy_id: UUID
    status: StrategyStatus = StrategyStatus.ACTIVE


class StrategyListResponse(BaseModel):
    """Payload returned by GET /strategies."""

    strategies: list[StrategyResponse]


class StrategyUpdate(BaseModel):
    """Partial update of status and/or parameters for one strategy."""

    model_config = ConfigDict(extra="forbid")

    status: Literal[StrategyStatus.ACTIVE, StrategyStatus.PAUSED] | None = None
    params: dict[str, Any] | None = None

    @model_validator(mode="after")
    def has_change(self) -> Self:
        """Reject an empty update that changes neither status nor params."""
        if self.status is None and self.params is None:
            raise ValueError("At least one of status or params is required")
        return self


class StrategyStateResponse(BaseModel):
    """Live runtime state of one strategy instance."""

    strategy_id: UUID
    type: str
    status: StrategyStatus
    state: StrategyState
    reason: str | None = None
    bars_processed: int
    warmup_bars: int
    warmup_remaining: int
    indicators: dict[str, float] = Field(default_factory=dict)


class ReplayStep(StateStep):
    """One replay bar including the transition reason."""

    reason: str | None = None


class ReplayPrices(BaseModel):
    """Close series used to drive a replay."""

    prices: list[float] = Field(min_length=1)

    @field_validator("prices")
    @classmethod
    def valid_prices(cls, prices: list[float]) -> list[float]:
        """Reject non-finite or non-positive closes."""
        if any(not isfinite(price) or price <= 0 for price in prices):
            raise ValueError("prices must be finite and greater than zero")
        return prices


class ReplayRequest(ReplayPrices):
    """Ad-hoc replay of a strategy type and params without a stored id."""

    type: str
    params: dict[str, Any] = Field(default_factory=dict)


class ReplayResponse(BaseModel):
    """Full step trace produced by a price replay."""

    strategy_id: UUID | None = None
    type: str
    params: dict[str, Any]
    warmup_bars: int
    steps: list[ReplayStep]


class SignalFilter(BaseModel):
    """Optional strategy and symbol filters for signal endpoints."""

    strategy_id: str | None = None
    symbol: str | None = None

    @field_validator("symbol")
    @classmethod
    def uppercase_symbol(cls, value: str | None) -> str | None:
        """Normalize a symbol filter to uppercase."""
        return value.upper() if value is not None else None


class SignalListQuery(SignalFilter):
    """Query parameters for listing persisted signals."""

    limit: int = Field(default=50, ge=1, le=500)


class SignalListResponse(BaseModel):
    """Payload returned by signal list endpoints."""

    signals: list[SignalUpdateEvent]


class Bar(BaseModel):
    """One OHLC candle bucket."""

    bucket_start: datetime
    open: float
    high: float
    low: float
    close: float


class BarListResponse(BaseModel):
    """Payload returned by GET /bars."""

    bars: list[Bar]


class OrderedFastSlowParams(BaseModel):
    """Shared rule that the fast window must be shorter than the slow one."""

    fast_field: ClassVar[str]
    slow_field: ClassVar[str]

    @model_validator(mode="after")
    def fast_is_shorter(self) -> Self:
        """Reject params where the fast period is not shorter than the slow period."""
        if getattr(self, self.fast_field) >= getattr(self, self.slow_field):
            raise ValueError(f"{self.fast_field} must be < {self.slow_field}")
        return self


class SmaParams(OrderedFastSlowParams):
    """Parameter schema for the SMA crossover strategy."""

    fast_field = "fast_window"
    slow_field = "slow_window"

    fast_window: int = Field(default=10, ge=1)
    slow_window: int = Field(default=30, ge=1)


class EmaParams(OrderedFastSlowParams):
    """Parameter schema for the EMA crossover strategy."""

    fast_field = "fast_span"
    slow_field = "slow_span"

    fast_span: int = Field(default=12, ge=1)
    slow_span: int = Field(default=26, ge=1)


class RsiParams(BaseModel):
    """Parameter schema for the RSI mean-reversion strategy."""

    period: int = Field(default=14, ge=1)
    oversold: float = Field(default=30, gt=0, lt=100)
    overbought: float = Field(default=70, gt=0, lt=100)

    @model_validator(mode="after")
    def oversold_is_below_overbought(self) -> Self:
        """Reject RSI thresholds where oversold is not below overbought."""
        if self.oversold >= self.overbought:
            raise ValueError("oversold must be < overbought")
        return self


class DonchianParams(BaseModel):
    """Parameter schema for the Donchian breakout strategy."""

    window: int = Field(default=20, ge=1)


class BollingerParams(BaseModel):
    """Parameter schema for the Bollinger band reversion strategy."""

    window: int = Field(default=20, ge=2)
    k: float = Field(default=2.0, gt=0)
