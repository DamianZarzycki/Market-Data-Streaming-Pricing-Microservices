"""Immutable persistence records for closed bars and signal update events."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from market_data.bars.bar_builder import Bar
from api.schemas import SignalUpdateEvent


@dataclass(frozen=True, slots=True)
class BarRecord:
    """One closed candle ready to insert into strategy_bars."""

    provider: str
    symbol: str
    interval_seconds: int
    bucket_start: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal

    @classmethod
    def from_bar(cls, bar: Bar) -> "BarRecord":
        """Copy OHLC fields from a live Bar into a persistence record."""
        return cls(
            provider=bar.provider,
            symbol=bar.symbol,
            interval_seconds=bar.interval_seconds,
            bucket_start=bar.bucket_start,
            open=bar.open,
            high=bar.high,
            low=bar.low,
            close=bar.close,
        )


@dataclass(frozen=True, slots=True)
class SignalRecord:
    """One signal queued for insert, plus the execution terms known at that moment."""

    event: SignalUpdateEvent
    execution_price: Decimal | None = None
    execution_timestamp: datetime | None = None
    received_at: float | None = None
