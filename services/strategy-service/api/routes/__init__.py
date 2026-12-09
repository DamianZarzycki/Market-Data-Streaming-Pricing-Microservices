"""Route registration for all strategy-service HTTP endpoints."""

from api.routes.bars import register as register_bars
from api.routes.catalog import register as register_catalog
from api.routes.health import register as register_health
from api.routes.metrics import register as register_metrics
from api.routes.replay import register as register_replay
from api.routes.signals import register as register_signals
from api.routes.strategies import register as register_strategies


def register_routes(app) -> None:
    """Attach every route module to the FastAPI application."""
    register_health(app)
    register_metrics(app)
    register_catalog(app)
    register_bars(app)
    register_signals(app)
    register_strategies(app)
    register_replay(app)
