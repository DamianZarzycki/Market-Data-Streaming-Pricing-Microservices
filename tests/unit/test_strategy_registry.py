import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import domain.strategies  # noqa: F401
from market_data.bars.bar_builder import Bar
from api.schemas import StrategyCreate, StrategyResponse, StrategyStatus
from orchestration.registry import StrategyRegistry, _normalized_request
from domain.strategies.base import BaseStrategy


def test_sample_crossover_request_normalizes_to_catalog_contract():
    request = StrategyCreate.model_validate(
        {
            "type": "sma_crossover",
            "symbol": "aapl",
            "asset_class": "equity",
            "market_data_provider": "FINNHUB",
            "params": {"fast": 20, "slow": 50},
            "bar_interval_seconds": 60,
            "execution_mode": "PAPER",
        }
    )
    normalized = _normalized_request(request)

    assert normalized.type == "sma_cross"
    assert normalized.symbol == "AAPL"
    assert normalized.market_data_provider == "finnhub"
    assert normalized.params == {"fast_window": 20, "slow_window": 50}
    strategy = BaseStrategy.create(normalized.type, normalized.params)
    assert strategy.params.fast_window == 20


def test_matching_skips_paused_strategies():
    registry = StrategyRegistry()
    base = StrategyResponse(
        strategy_id="16b50db7-d300-4d05-a9bc-3e405a38bcf1",
        type="sma_cross",
        symbol="AAPL",
        asset_class="EQUITY",
        market_data_provider="finnhub",
        params={"fast_window": 2, "slow_window": 3},
        bar_interval_seconds=60,
    )
    paused = base.model_copy(update={"status": StrategyStatus.PAUSED})
    registry._configs = {
        str(base.strategy_id): base,
        str(paused.strategy_id) + "-paused": paused,
    }
    bar = Bar(
        "finnhub",
        "AAPL",
        60,
        datetime(2026, 11, 25, tzinfo=timezone.utc),
        *(Decimal("100"),) * 4,
    )

    assert registry.matching(bar) == [base]
