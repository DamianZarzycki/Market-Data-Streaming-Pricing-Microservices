from routes.health import register as register_health
from routes.provider_mode import register as register_provider_mode


def register_routes(app) -> None:
    register_health(app)
    register_provider_mode(app)
