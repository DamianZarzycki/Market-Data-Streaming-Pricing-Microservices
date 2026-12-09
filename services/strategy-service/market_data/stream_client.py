"""SSE quote stream client that feeds bar builders and reconnects on disconnect."""

import asyncio
import json
import logging
import threading
import time
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal

import httpx2

from market_data.bars.bar_builder import (
    Bar,
    BarBuilder,
    FeedResult,
    bucket_start,
    pair_key,
    quote_timestamp,
)
from observability.metrics import metrics
from shared.trading_shared.audit import AuditLogger
from shared.trading_shared.enums import ConnectionStatus, EntityType, EventType, ServiceStatus, Severity
from shared.trading_shared.env import env, env_float, env_int
from observability.audit import schedule_audit, strategy_context_from, strategy_message


def parse_quote_line(line: str):
    """Parse one SSE data line into a quote dict, or return None when invalid."""
    decoded = line.strip()
    if not decoded.startswith("data:"):
        return None
    json_string = decoded[5:].strip()
    if not json_string:
        return None
    try:
        payload = json.loads(json_string)
    except json.JSONDecodeError:
        logging.warning("Received invalid data format.")
        return None
    if not isinstance(payload, dict):
        return None
    return payload


class StreamClient:
    """One subscription to the integration quote stream."""

    def __init__(self) -> None:
        """Configure reconnect settings, bar builders, and stream callbacks."""
        self.audit_logger = AuditLogger("strategy-service")
        self._lock = threading.Lock()
        self.connection_status = ConnectionStatus.DISCONNECTED.value
        self.accepted = 0
        self.bars = BarBuilder(env_int("STRATEGY_BAR_INTERVAL_SECONDS", 60, minimum=0))
        self._additional_bars: dict[int, BarBuilder] = {}
        self.base_reconnect_delay = env_int("STRATEGY_BASE_RECONNECT_DELAY_SECONDS", 1, minimum=0)
        self.max_reconnect_delay = env_int("STRATEGY_MAX_RECONNECT_DELAY_SECONDS", 30)
        self.connect_timeout_seconds = env_float(
            "STRATEGY_STREAM_CONNECT_TIMEOUT_SECONDS", 5.0, minimum=0.1
        )
        self.stream_url = f"{env('MARKET_DATA_INTEGRATION_URL').rstrip('/')}/market-data/stream"
        self.http_client: httpx2.AsyncClient | None = None
        self._connected_once = False
        self.strategy_snapshot: Callable[[], list[object]] | None = None
        self.on_closed_bar: (
            Callable[[Bar, Decimal | None, datetime | None, float, bool], None] | None
        ) = None
        self.on_quote_accepted: Callable[[str, str], bool] | None = None
        self.on_quote_finished: (
            Callable[[str, str, set[int], datetime], None] | None
        ) = None

    def open_http(self) -> None:
        """Build the shared client. The first request is the await, not this call."""
        # read=None: a quiet poll must not look like a dropped stream.
        self._connected_once = False
        self.http_client = httpx2.AsyncClient(
            timeout=httpx2.Timeout(self.connect_timeout_seconds, read=None)
        )

    # Async: awaits AsyncClient.aclose.
    async def close_http(self) -> None:
        """Close the shared HTTP client if one is open."""
        http = self.http_client
        self.http_client = None
        if http is not None:
            await http.aclose()

    def health_view(self):
        """Return connection status and quote acceptance counters for health checks."""
        with self._lock:
            return {
                "service": "strategy-service",
                "status": ServiceStatus.UP.value,
                "market_data_connection": self.connection_status,
                "accepted": self.accepted,
                "rejected_quotes": self.bars.rejected_quotes,
            }

    def _set_status(self, status: str) -> None:
        """Update the market-data connection status under the client lock."""
        with self._lock:
            self.connection_status = status

    def record_quote(self, quote: dict) -> FeedResult:
        """Feed one parsed quote to the bar builder. Rejection is counted on the builder."""
        with self._lock:
            result = self.bars.on_quote(quote)
            if result.reason is None:
                self.accepted += 1
        return result

    def add_interval(self, interval_seconds: int) -> None:
        """Register an additional bar interval builder when it differs from the default."""
        with self._lock:
            if interval_seconds != self.bars.interval_seconds:
                self._additional_bars.setdefault(
                    interval_seconds,
                    BarBuilder(interval_seconds),
                )

    def replay_history(
        self,
        interval_seconds: int,
        provider: str,
        symbol: str,
        quotes: list[dict],
    ) -> list[Bar]:
        """Build historical bars without rewinding an already-live series."""
        with self._lock:
            builder = (
                self.bars
                if interval_seconds == self.bars.interval_seconds
                else self._additional_bars.setdefault(
                    interval_seconds,
                    BarBuilder(interval_seconds),
                )
            )
            last_live = builder.last_accepted_at(provider, symbol)
            if last_live is None:
                return builder.replay(quotes)

            historical = BarBuilder(interval_seconds)
            bars = historical.replay(quotes)
            cutoff = (
                last_live
                if interval_seconds == 0
                else bucket_start(last_live, interval_seconds)
            )
            return [bar for bar in bars if bar.bucket_start < cutoff]

    def quote_times(self) -> dict[tuple[str, str], datetime]:
        """Return the last accepted quote time for every provider and symbol pair."""
        with self._lock:
            return self.bars.quote_times()

    def record_quote_for_intervals(self, quote: dict) -> list[FeedResult]:
        """Feed one quote through the default and additional interval builders."""
        with self._lock:
            builders = (self.bars, *self._additional_bars.values())
            results = [builder.on_quote(quote) for builder in builders]
            if results and results[0].reason is None:
                self.accepted += 1
        return results

    # Async generator: awaits AsyncClient.stream and aiter_lines on the integration SSE body.
    async def iter_quotes(self):
        """Yield parsed quotes from the integration SSE body until the stream ends."""
        if self.http_client is None:
            self._set_status(ConnectionStatus.DISCONNECTED.value)
            raise RuntimeError("HTTP client is not open")

        self._set_status(ConnectionStatus.RECONNECTING.value)
        logging.info("Attempting to connect to the stream...")
        try:
            async with self.http_client.stream("GET", self.stream_url) as response:
                response.raise_for_status()
                self._set_status(ConnectionStatus.CONNECTED.value)
                event_type = (
                    EventType.STREAM_RECONNECTED
                    if self._connected_once
                    else EventType.STREAM_CONNECTED
                )
                self._connected_once = True
                connection_payload = self._connection_payload()
                logging.info(
                    "Connected to stream event_type=%s strategy_ids=%s stream_url=%s",
                    event_type.value,
                    connection_payload["strategy_ids"],
                    self.stream_url,
                )
                await self.audit_logger.ainfo(
                    event_type,
                    "Reconnected to market-data-service-integration stream"
                    if event_type is EventType.STREAM_RECONNECTED
                    else "Connected to market-data-service-integration stream",
                    entity_type=self._single_strategy_entity_type(connection_payload),
                    entity_id=self._single_strategy_id(connection_payload),
                    payload=connection_payload,
                )
                async for line in response.aiter_lines():
                    quote = parse_quote_line(line)
                    if quote is None:
                        continue
                    yield quote
        except asyncio.CancelledError:
            self._set_status(ConnectionStatus.DISCONNECTED.value)
            raise
        except Exception:
            self._set_status(ConnectionStatus.DISCONNECTED.value)
            raise

    def _dispatch_quote(self, quote: dict, received_at: float) -> None:
        """Accept a quote into bars, audit rejections, and invoke closed-bar callbacks."""
        key = pair_key(quote)
        results = self.record_quote_for_intervals(quote)
        rejected = [
            {
                "reason": result.reason.value,
                "interval_seconds": builder.interval_seconds,
            }
            for builder, result in zip(
                (self.bars, *self._additional_bars.values()),
                results,
                strict=True,
            )
            if result.reason is not None
        ]
        if rejected:
            self._audit_rejected_quote(quote, rejected)
        accepted = key is not None and any(result.reason is None for result in results)
        was_stale = False
        if accepted and self.on_quote_accepted is not None:
            was_stale = bool(self.on_quote_accepted(key[0], key[1]))
        closed_intervals: set[int] = set()
        for result in results:
            if result.bar is None:
                continue
            metrics.record_bar()
            closed_intervals.add(result.bar.interval_seconds)
            callback = self.on_closed_bar
            if callback is None:
                continue
            try:
                callback(
                    result.bar,
                    result.execution_price,
                    result.execution_timestamp,
                    received_at,
                    was_stale,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception(
                    "Failed to process closed bar provider=%s symbol=%s",
                    result.bar.provider,
                    result.bar.symbol,
                )
        if key is None or not was_stale or self.on_quote_finished is None:
            return
        quoted_at = quote_timestamp(quote)
        if quoted_at is None:
            return
        self.on_quote_finished(key[0], key[1], closed_intervals, quoted_at)

    # Async: awaits the disconnect audit and asyncio.sleep before the next attempt.
    async def _reconnect_after(self, delay: int, message: str) -> int:
        """Audit a disconnect, sleep for the backoff delay, and return the next delay."""
        payload = self._connection_payload()
        logging.error(
            "%s event_type=%s strategy_ids=%s stream_url=%s",
            message,
            EventType.STREAM_DISCONNECTED.value,
            payload["strategy_ids"],
            self.stream_url,
        )
        await self.audit_logger.aerror(
            EventType.STREAM_DISCONNECTED,
            message,
            entity_type=self._single_strategy_entity_type(payload),
            entity_id=self._single_strategy_id(payload),
            payload=payload,
        )
        logging.info("Attempting to reconnect...")
        await asyncio.sleep(delay)
        return min(delay * 2, self.max_reconnect_delay)

    # Async task: awaits the quote SSE body and asyncio.sleep between reconnects.
    async def run(self):
        """Subscribe to the quote stream forever, reconnecting with exponential backoff."""
        delay = self.base_reconnect_delay
        logging.info("Subscribing to %s", self.stream_url)
        while True:
            try:
                async for quote in self.iter_quotes():
                    received_at = time.perf_counter()
                    metrics.record_quote()
                    delay = self.base_reconnect_delay
                    self._dispatch_quote(quote, received_at)
                self._set_status(ConnectionStatus.DISCONNECTED.value)
                delay = await self._reconnect_after(delay, "Quote stream closed")
            except asyncio.CancelledError:
                self._set_status(ConnectionStatus.DISCONNECTED.value)
                raise
            except Exception as exc:
                self._set_status(ConnectionStatus.DISCONNECTED.value)
                delay = await self._reconnect_after(
                    delay,
                    f"Lost connection to market-data-service-integration: {exc}",
                )

    def _strategy_contexts(self) -> list[dict]:
        """Build audit context dicts from the optional strategy snapshot callback."""
        if self.strategy_snapshot is None:
            return []
        return [strategy_context_from(config) for config in self.strategy_snapshot()]

    def _connection_payload(self) -> dict:
        """Assemble stream URL and strategy context for connection audit events."""
        strategies = self._strategy_contexts()
        return {
            "stream_url": self.stream_url,
            "strategy_ids": [item["strategy_id"] for item in strategies],
            "strategies": strategies,
        }

    def _audit_rejected_quote(self, quote: dict, rejected: list[dict]) -> None:
        """Schedule a warning audit for a quote rejected by one or more bar builders."""
        provider = quote.get("provider")
        symbol = quote.get("symbol")
        strategies = [
            item
            for item in self._strategy_contexts()
            if str(item.get("provider", "")).lower() == str(provider or "").lower()
            and str(item.get("symbol", "")).upper() == str(symbol or "").upper()
        ]
        reason = rejected[0]["reason"]
        payload = {
            "reason": reason,
            "rejections": rejected,
            "provider": provider,
            "symbol": symbol,
            "provider_timestamp": quote.get("provider_timestamp"),
            "strategy_ids": [item["strategy_id"] for item in strategies],
            "strategies": strategies,
        }
        entity_id = strategies[0]["strategy_id"] if len(strategies) == 1 else ""
        schedule_audit(
            EventType.QUOTE_REJECTED,
            Severity.WARNING,
            strategy_message("Quote rejected", payload),
            entity_id=entity_id,
            payload=payload,
        )

    @staticmethod
    def _single_strategy_id(payload: dict) -> str:
        """Return the sole strategy id from a connection payload, or an empty string."""
        strategy_ids = payload["strategy_ids"]
        return strategy_ids[0] if len(strategy_ids) == 1 else ""

    @staticmethod
    def _single_strategy_entity_type(payload: dict) -> str:
        """Return STRATEGY entity type only when the payload names exactly one strategy."""
        return EntityType.STRATEGY.value if len(payload["strategy_ids"]) == 1 else ""


client = StreamClient()
