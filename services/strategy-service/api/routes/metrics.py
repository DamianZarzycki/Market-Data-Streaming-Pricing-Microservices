"""HTTP routes for service-wide latency and throughput metrics."""

from fastapi import FastAPI, status

from observability.metrics import metrics
from api.schemas import MetricsResponse


def register(app: FastAPI) -> None:
    """Register the service metrics endpoint."""

    @app.get(
        "/metrics",
        response_model=MetricsResponse,
        status_code=status.HTTP_200_OK,
    )
    def read_metrics() -> MetricsResponse:
        """Return the current in-process metrics snapshot."""
        return MetricsResponse.model_validate(metrics.snapshot())
