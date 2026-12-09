"""Build OHLC candles from quotes, including rejection reasons and historical replay."""

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import StrEnum

from shared.trading_shared.money import to_decimal

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_UNSORTED = datetime.min.replace(tzinfo=timezone.utc)


class RejectReason(StrEnum):
    """Why a quote never entered a candle."""

    MISSING_IDENTITY = "missing_identity"
    BAD_TIMESTAMP = "bad_timestamp"
    NO_PRICE = "no_price"
    BAD_PRICE = "bad_price"
    DUPLICATE = "duplicate"
    LATE = "late"


@dataclass(frozen=True, slots=True)
class Bar:
    """One closed candle. The close is the last price inside the bucket."""

    provider: str
    symbol: str
    interval_seconds: int
    bucket_start: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal


@dataclass(frozen=True, slots=True)
class FeedResult:
    """Accepted quotes have no reason. A closed candle is set only when one finishes."""

    bar: Bar | None = None
    execution_price: Decimal | None = None
    execution_timestamp: datetime | None = None
    reason: RejectReason | None = None


@dataclass(slots=True)
class _Series:
    """Open candle for one provider and symbol. Absent OHLC means no bucket is open."""

    last_timestamp: datetime | None = None
    bucket_start: datetime | None = None
    open: Decimal | None = None
    high: Decimal | None = None
    low: Decimal | None = None
    close: Decimal | None = None


def pair_key(quote: dict) -> tuple[str, str] | None:
    """Normalized provider and symbol. A blank or non-string identity cannot form a series."""
    provider = quote.get("provider")
    symbol = quote.get("symbol")
    if not isinstance(provider, str) or not provider.strip():
        return None
    if not isinstance(symbol, str) or not symbol.strip():
        return None
    return (provider.strip().lower(), symbol.strip().upper())


def quote_timestamp(quote: dict) -> datetime | None:
    """provider_timestamp as timezone-aware UTC. Unparseable values are None."""
    raw = quote.get("provider_timestamp")
    if isinstance(raw, datetime):
        parsed = raw
    elif isinstance(raw, str) and raw.strip():
        try:
            parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def candle_price(quote: dict) -> Decimal | None:
    """last when it parses, otherwise the mid. None means no usable price, not zero."""
    last = to_decimal(quote.get("last"))
    if last is not None:
        return last
    bid = to_decimal(quote.get("bid"))
    ask = to_decimal(quote.get("ask"))
    if bid is None or ask is None:
        return None
    return (bid + ask) / 2


def tradable(price: Decimal | None) -> bool:
    """A candle price has to be a positive number. NaN is not positive."""
    if price is None or price.is_nan():
        return False
    return price > 0


def bucket_start(timestamp: datetime, interval_seconds: int) -> datetime:
    """Start of the interval that contains timestamp. Tick mode keeps the quote time."""
    if interval_seconds == 0:
        return timestamp
    delta = timestamp - EPOCH
    elapsed = delta.days * 86400 + delta.seconds
    start = elapsed - (elapsed % interval_seconds)
    return EPOCH + timedelta(seconds=start)


class BarBuilder:
    """Build candles for every provider and symbol. One instance serves warmup and the stream.

    Not thread-safe. The stream client holds its lock around on_quote and health reads.
    """

    def __init__(self, interval_seconds: int) -> None:
        """Create a builder for the given interval; zero means one candle per tick."""
        if interval_seconds < 0:
            raise ValueError(f"interval_seconds must be >= 0, got {interval_seconds}")
        self.interval_seconds = interval_seconds
        self.rejected_quotes = 0
        self._series: dict[tuple[str, str], _Series] = {}

    def on_quote(self, quote: dict) -> FeedResult:
        """Accept one quote into its candle, or reject it without raising."""
        key = pair_key(quote)
        if key is None:
            return self._reject(RejectReason.MISSING_IDENTITY, quote)
        timestamp = quote_timestamp(quote)
        if timestamp is None:
            return self._reject(RejectReason.BAD_TIMESTAMP, quote)
        price = candle_price(quote)
        if price is None:
            return self._reject(RejectReason.NO_PRICE, quote)
        if not tradable(price):
            return self._reject(RejectReason.BAD_PRICE, quote)

        series = self._series.setdefault(key, _Series())
        if series.last_timestamp is not None:
            if timestamp == series.last_timestamp:
                return self._reject(RejectReason.DUPLICATE, quote)
            if timestamp < series.last_timestamp:
                return self._reject(RejectReason.LATE, quote)
        return self._apply(series, key[0], key[1], timestamp, price)

    def replay(self, quotes: Iterable[dict]) -> list[Bar]:
        """Sort history and feed on_quote. The last open candle stays on this builder."""
        closed: list[Bar] = []
        ordered = sorted(quotes, key=lambda quote: quote_timestamp(quote) or _UNSORTED)
        for quote in ordered:
            result = self.on_quote(quote)
            if result.bar is not None:
                closed.append(result.bar)
        return closed

    def quote_times(self) -> dict[tuple[str, str], datetime]:
        """Provider time of the last accepted quote for every pair this builder has seen."""
        return {
            key: series.last_timestamp
            for key, series in self._series.items()
            if series.last_timestamp is not None
        }

    def last_accepted_at(self, provider: str, symbol: str) -> datetime | None:
        """Last accepted provider time for the pair. Staleness reads quote_times."""
        if not isinstance(provider, str) or not isinstance(symbol, str):
            return None
        series = self._series.get((provider.strip().lower(), symbol.strip().upper()))
        if series is None:
            return None
        return series.last_timestamp

    def _reject(self, reason: RejectReason, quote: dict) -> FeedResult:
        """Count and log a rejected quote, then return a FeedResult with that reason."""
        self.rejected_quotes += 1
        logging.warning(
            "Rejected quote reason=%s provider=%s symbol=%s provider_timestamp=%s",
            reason.value,
            quote.get("provider"),
            quote.get("symbol"),
            quote.get("provider_timestamp"),
        )
        return FeedResult(reason=reason)

    def _apply(
        self,
        series: _Series,
        provider: str,
        symbol: str,
        timestamp: datetime,
        price: Decimal,
    ) -> FeedResult:
        """Update the open series with an accepted price and close a candle when needed."""
        series.last_timestamp = timestamp
        if self.interval_seconds == 0:
            return FeedResult(
                bar=_bar(provider, symbol, 0, timestamp, price, price, price, price),
                execution_price=price,
                execution_timestamp=timestamp,
            )

        start = bucket_start(timestamp, self.interval_seconds)
        if (
            series.bucket_start is None
            or series.open is None
            or series.high is None
            or series.low is None
            or series.close is None
        ):
            _open(series, start, price)
            return FeedResult()
        if start == series.bucket_start:
            series.high = max(series.high, price)
            series.low = min(series.low, price)
            series.close = price
            return FeedResult()

        closed = _bar(
            provider,
            symbol,
            self.interval_seconds,
            series.bucket_start,
            series.open,
            series.high,
            series.low,
            series.close,
        )
        skipped = start > series.bucket_start + timedelta(seconds=self.interval_seconds)
        if skipped:
            logging.warning(
                "Quote gap provider=%s symbol=%s previous_bucket=%s next_bucket=%s",
                provider,
                symbol,
                series.bucket_start.isoformat(),
                start.isoformat(),
            )
        _open(series, start, price)
        return FeedResult(
            bar=closed,
            execution_price=price,
            execution_timestamp=timestamp,
        )


def _open(series: _Series, start: datetime, price: Decimal) -> None:
    """Start a new open candle on the series at the given bucket and price."""
    series.bucket_start = start
    series.open = price
    series.high = price
    series.low = price
    series.close = price


def _bar(
    provider: str,
    symbol: str,
    interval_seconds: int,
    bucket_start: datetime,
    open_price: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
) -> Bar:
    """Construct a frozen Bar from OHLC fields for one provider and symbol."""
    return Bar(
        provider=provider,
        symbol=symbol,
        interval_seconds=interval_seconds,
        bucket_start=bucket_start,
        open=open_price,
        high=high,
        low=low,
        close=close,
    )
