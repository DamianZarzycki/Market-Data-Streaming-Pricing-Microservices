import logging
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from market_data.bars.bar_builder import Bar, BarBuilder, RejectReason

AT = datetime(2026, 11, 18, 12, 0, tzinfo=timezone.utc)


def _quote(stamp, last=1, **overrides):
    payload = {
        "provider": "FINNHUB",
        "symbol": "AAPL",
        "last": last,
        "bid": None,
        "ask": None,
        "provider_timestamp": stamp,
    }
    payload.update(overrides)
    return payload


def _at(minute, second, last=1, **overrides):
    stamp = f"2026-11-18T12:{minute:02d}:{second:02d}Z"
    return _quote(stamp, last, **overrides)


def _closed(builder, quotes):
    bars = []
    for quote in quotes:
        result = builder.on_quote(quote)
        if result.bar is not None:
            bars.append(result.bar)
    return bars


def test_next_bucket_closes_the_prior_candle_without_the_trigger_price():
    builder = BarBuilder(60)
    builder.on_quote(_at(0, 0, 10))
    builder.on_quote(_at(0, 20, 7))
    builder.on_quote(_at(0, 40, 12))

    closed = builder.on_quote(_at(1, 0, 3))

    bar = closed.bar
    assert bar == Bar(
        provider="finnhub",
        symbol="AAPL",
        interval_seconds=60,
        bucket_start=AT,
        open=Decimal("10"),
        high=Decimal("12"),
        low=Decimal("7"),
        close=Decimal("12"),
    )
    assert builder.on_quote(_at(1, 30, 4)).bar is None
    assert builder.on_quote(_at(2, 0, 9)).bar.close == Decimal("4")


def test_boundary_quote_is_the_next_bucket_and_is_not_a_gap(caplog):
    builder = BarBuilder(60)
    builder.on_quote(_at(0, 59, 5))

    with caplog.at_level(logging.WARNING):
        closed = builder.on_quote(_quote("2026-11-18T12:00:59.500000Z", 6))
        assert closed.bar is None
        closed = builder.on_quote(_at(1, 0, 9))

    assert closed.bar.close == Decimal("6")
    assert "Quote gap" not in caplog.text


def test_tick_interval_makes_every_quote_a_candle():
    builder = BarBuilder(0)
    first = builder.on_quote(_at(0, 0, 10))
    second = builder.on_quote(_at(0, 1, 11))

    assert first.bar.open == first.bar.high == first.bar.low == first.bar.close == Decimal("10")
    assert second.bar.close == Decimal("11")
    assert first.bar.bucket_start == AT
    assert builder.on_quote(_at(0, 0, 99)).reason == RejectReason.LATE


def test_empty_last_uses_the_mid_and_a_zero_last_does_not():
    builder = BarBuilder(60)
    opened = builder.on_quote(_at(0, 0, None, bid=10, ask=12))
    assert opened.reason is None
    assert opened.bar is None

    closed = builder.on_quote(_at(1, 0, 1))
    assert closed.bar.close == Decimal("11")

    rejected = builder.on_quote(_at(1, 1, 0, bid=10, ask=12))
    assert rejected.reason == RejectReason.BAD_PRICE
    assert rejected.bar is None


def test_bad_quotes_are_rejected_and_do_not_move_the_clock():
    builder = BarBuilder(60)
    assert builder.on_quote(_at(0, 0, 10)).reason is None

    cases = [
        (_at(0, 1, None), RejectReason.NO_PRICE),
        (_at(0, 1, None, bid=10, ask=None), RejectReason.NO_PRICE),
        (_at(0, 1, float("nan"), bid=10, ask=12), RejectReason.BAD_PRICE),
        (_at(0, 1, "NaN"), RejectReason.BAD_PRICE),
        (_at(0, 1, 0), RejectReason.BAD_PRICE),
        (_at(0, 1, -2), RejectReason.BAD_PRICE),
        (_at(0, 1, None, bid=-4, ask=-2), RejectReason.BAD_PRICE),
        (_quote("not-a-time", 5), RejectReason.BAD_TIMESTAMP),
        (_quote(None, 5), RejectReason.BAD_TIMESTAMP),
        (_at(0, 0, 8), RejectReason.DUPLICATE),
        (_quote("2026-11-18T12:00:00+00:00", 8), RejectReason.DUPLICATE),
        (_quote("2026-11-18T11:59:00Z", 8), RejectReason.LATE),
        (_quote("2026-11-18T12:00:01Z", 8, provider=" "), RejectReason.MISSING_IDENTITY),
        (_quote("2026-11-18T12:00:01Z", 8, symbol=None), RejectReason.MISSING_IDENTITY),
    ]
    for quote, reason in cases:
        result = builder.on_quote(quote)
        assert result.reason == reason
        assert result.bar is None

    assert builder.rejected_quotes == len(cases)
    assert builder.last_accepted_at("finnhub", "aapl") == AT
    assert builder.quote_times() == {("finnhub", "AAPL"): AT}
    assert builder.on_quote(_at(0, 1, 11)).reason is None
    assert builder.last_accepted_at("Finnhub", "aapl") == AT.replace(second=1)
    assert builder.quote_times()[("finnhub", "AAPL")] == AT.replace(second=1)


def test_a_gap_logs_and_does_not_emit_empty_candles(caplog):
    builder = BarBuilder(60)
    builder.on_quote(_at(0, 10, 5))

    with caplog.at_level(logging.WARNING):
        closed = builder.on_quote(_at(3, 10, 9))

    assert closed.bar.bucket_start == AT
    assert closed.bar.close == Decimal("5")
    assert "Quote gap" in caplog.text
    assert "previous_bucket=2026-11-18T12:00:00+00:00" in caplog.text
    assert "next_bucket=2026-11-18T12:03:00+00:00" in caplog.text
    assert builder.on_quote(_at(5, 0, 1)).bar.bucket_start == AT.replace(minute=3)


def test_pairs_do_not_share_a_bucket():
    builder = BarBuilder(60)
    builder.on_quote(_at(0, 0, 10))
    builder.on_quote(_at(0, 0, 20, symbol="MSFT"))

    closed = builder.on_quote(_at(1, 0, 11))
    msft = builder.on_quote(_at(1, 0, 21, symbol="MSFT"))

    assert closed.bar.symbol == "AAPL"
    assert closed.bar.close == Decimal("10")
    assert msft.bar.symbol == "MSFT"
    assert msft.bar.close == Decimal("20")


def test_replay_uses_on_quote_and_leaves_the_last_candle_open():
    history = [
        _at(2, 0, 30),
        _at(0, 10, 10),
        _at(0, 10, 99),
        _at(1, 20, 12),
        _at(0, 40, 8),
    ]
    builder = BarBuilder(60)
    closed = builder.replay(history)

    assert closed == _closed(
        BarBuilder(60),
        [_at(0, 10, 10), _at(0, 40, 8), _at(1, 20, 12), _at(2, 0, 30)],
    )
    assert [bar.close for bar in closed] == [Decimal("8"), Decimal("12")]
    assert closed[0].high == Decimal("10")
    finished = builder.on_quote(_at(3, 0, 40))
    assert finished.bar.close == Decimal("30")
    assert finished.bar.bucket_start == AT.replace(minute=2)


def test_negative_interval_is_a_programmer_error():
    with pytest.raises(ValueError):
        BarBuilder(-1)
