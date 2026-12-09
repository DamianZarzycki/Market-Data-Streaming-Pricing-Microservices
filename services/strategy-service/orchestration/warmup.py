"""Seeds bar builders and cold strategies from persisted provider quote history."""

import asyncio
import logging
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone

from persistence.worker import PersistenceWorker
from orchestration.runner import StrategyRunner
from api.schemas import StrategyResponse, StrategyStatus
from shared.trading_shared.db import AsyncDBSessionManager
from market_data.stream_client import StreamClient

Pair = tuple[str, str]


class HistoryWarmup:
    """Seed live bar builders and cold strategies from persisted provider quotes."""

    def __init__(
        self,
        client: StreamClient,
        runner: StrategyRunner,
        persistence: PersistenceWorker,
        *,
        max_quotes: int,
        session_manager_factory=AsyncDBSessionManager,
    ) -> None:
        """Store clients and limits used to replay quote history into strategies."""
        self._client = client
        self._runner = runner
        self._persistence = persistence
        self._max_quotes = max_quotes
        self._session_manager_factory = session_manager_factory
        self._lock = asyncio.Lock()

    async def warm_all(self, configs: Iterable[StrategyResponse]) -> None:
        """Warm every active strategy that has not yet processed any bars."""
        async with self._lock:
            grouped: dict[Pair, list[StrategyResponse]] = defaultdict(list)
            for config in configs:
                try:
                    needs_warmup = self._needs_warmup(config)
                except Exception:
                    logging.exception(
                        "Could not initialize strategy for history warmup strategy_id=%s",
                        config.strategy_id,
                    )
                    continue
                if not needs_warmup:
                    continue
                grouped[
                    (
                        config.market_data_provider.lower(),
                        config.symbol.upper(),
                    )
                ].append(config)
            for pair, pair_configs in grouped.items():
                try:
                    await self._warm_pair(pair, pair_configs)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logging.exception(
                        "Strategy history warmup failed provider=%s symbol=%s",
                        pair[0],
                        pair[1],
                    )

    async def warm_config(self, config: StrategyResponse) -> None:
        """Warm a single strategy configuration if it still needs history."""
        await self.warm_all([config])

    def _needs_warmup(self, config: StrategyResponse) -> bool:
        """Return whether an active or paused strategy has processed no bars yet."""
        return (
            config.status in (StrategyStatus.ACTIVE, StrategyStatus.PAUSED)
            and self._runner.instance(config).bars_processed == 0
        )

    async def _warm_pair(
        self,
        pair: Pair,
        configs: list[StrategyResponse],
    ) -> None:
        """Replay stored quotes for one provider/symbol into bars and strategies."""
        since = self._history_start(configs)
        limit = self._history_limit(configs)
        async with self._session_manager_factory() as db:
            rows = await db.provider_quotes.list_recent_async(
                pair[0],
                pair[1],
                since=since,
                limit=limit,
            )
        if not rows:
            logging.info(
                "No quote history for strategy warmup provider=%s symbol=%s",
                pair[0],
                pair[1],
            )
            return

        quotes = [
            {
                "provider": row.provider,
                "symbol": row.symbol,
                "bid": row.bid,
                "ask": row.ask,
                "last": row.last,
                "provider_timestamp": row.provider_timestamp,
            }
            for row in rows
        ]
        bars_by_interval = {}
        intervals = {
            self._client.bars.interval_seconds,
            *(config.bar_interval_seconds for config in configs),
        }
        for interval in intervals:
            bars = self._client.replay_history(
                interval,
                pair[0],
                pair[1],
                quotes,
            )
            bars_by_interval[interval] = sorted(
                bars,
                key=lambda bar: bar.bucket_start,
            )
            for bar in bars_by_interval[interval]:
                self._persistence.enqueue_bar(bar)

        for config in configs:
            for bar in bars_by_interval[config.bar_interval_seconds]:
                self._runner.on_historical_bar(config, bar)

        logging.info(
            "Strategy warmup replayed provider=%s symbol=%s quotes=%s strategies=%s",
            pair[0],
            pair[1],
            len(quotes),
            len(configs),
        )

    def _history_start(
        self,
        configs: Iterable[StrategyResponse],
    ) -> datetime | None:
        """Earliest UTC timestamp needed to cover warmup bars for the configs."""
        now = datetime.now(timezone.utc)
        starts = []
        for config in configs:
            if config.bar_interval_seconds <= 0:
                continue
            warmup_bars = self._runner.instance(config).warmup_bars
            starts.append(
                now
                - timedelta(
                    seconds=(warmup_bars + 1) * config.bar_interval_seconds,
                )
            )
        return min(starts) if starts else None

    def _history_limit(self, configs: Iterable[StrategyResponse]) -> int:
        """Cap how many recent quotes to load for the given configurations."""
        configs = tuple(configs)
        if any(config.bar_interval_seconds > 0 for config in configs):
            return self._max_quotes
        required = max(
            (self._runner.instance(config).warmup_bars for config in configs),
            default=1,
        )
        return min(self._max_quotes, max(1, required))
