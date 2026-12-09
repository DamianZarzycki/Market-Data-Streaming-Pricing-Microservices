"""HTTP routes for the strategy type catalog."""

from fastapi import FastAPI, status

from api.schemas import CatalogResponse
from domain.strategies.base import catalog_entries


def register(app: FastAPI) -> None:
    """Register the strategy catalog endpoint."""

    @app.get(
        "/catalog",
        response_model=CatalogResponse,
        status_code=status.HTTP_200_OK,
    )
    def catalog() -> CatalogResponse:
        """Return every registered strategy type and its parameters."""
        # No non-blocking I/O. The handler reads the in-memory registry.
        return CatalogResponse.model_validate({"strategies": catalog_entries()})
