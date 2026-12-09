"""HTTP routes for service health and worker queue stats."""

from fastapi import FastAPI, Request, status

from api.schemas import HealthResponse
from market_data.stream_client import client


def register(app: FastAPI) -> None:
    """Register the health check endpoint."""

    @app.get(
        "/health",
        response_model=HealthResponse,
        status_code=status.HTTP_200_OK,
    )
    def health(request: Request) -> HealthResponse:
        """Return stream, persistence, and execution health counters."""
        persistence = request.app.state.persistence_worker
        execution = request.app.state.execution_worker
        return HealthResponse.model_validate(
            {
                **client.health_view(),
                **persistence.health_view(),
                **execution.health_view(),
            }
        )
