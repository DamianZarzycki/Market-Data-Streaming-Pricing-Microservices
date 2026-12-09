import os
import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

if not os.environ.get("DATABASE_URL"):
    os.environ["DATABASE_URL"] = "sqlite:///:memory:"

os.environ.setdefault("MARKET_DATA_SERVICE_URL", "http://market-data-service:8001")
os.environ.setdefault(
    "MARKET_DATA_INTEGRATION_URL",
    "http://market-data-service-integration:8005",
)
os.environ.setdefault("PRICING_SERVICE_URL", "http://pricing-service:8002")
os.environ.setdefault("BOOKS_SERVICE_URL", "http://books-service:8004")
os.environ.setdefault("TRADE_ACTION_SERVICE_URL", "http://trade-action-service:8080")
os.environ.setdefault(
    "TRADE_GENERATION_SERVICE_URL",
    "http://trade-generation-service:8007",
)
os.environ.setdefault("BLOTTER_SERVICE_URL", "http://blotter-service:8006")

STRATEGIES_ROOT = Path(__file__).resolve().parent


def pytest_collection_modifyitems(items):
    """Mark every test collected from this folder as a strategy test."""
    for item in items:
        path = Path(getattr(item, "path", item.fspath))
        if STRATEGIES_ROOT in path.resolve().parents or path.resolve().parent == STRATEGIES_ROOT:
            item.add_marker(pytest.mark.strategy)


@pytest.fixture
def mute_strategy_audit(monkeypatch):
    """Skip audit scheduling so warm-up / stream replay stays fast and offline."""
    from orchestration.runner import StrategyRunner

    silent = lambda *args, **kwargs: None
    monkeypatch.setitem(StrategyRunner.on_historical_bar.__globals__, "schedule_audit", silent)
    monkeypatch.setitem(StrategyRunner.on_bar.__globals__, "schedule_audit", silent)


@pytest.fixture
def quiet_publisher():
    """Publisher that records nothing; tests read strategy.last_step instead."""

    class _QuietPublisher:
        def deliver(self, event) -> None:
            return None

    return _QuietPublisher()
