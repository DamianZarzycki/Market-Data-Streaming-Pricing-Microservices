"""HTTP routes for listing persisted OHLC bars."""

from typing import Annotated

from fastapi import FastAPI, Query, Request, status
from pydantic import BaseModel, Field

from api.schemas import BarListResponse


class BarListQuery(BaseModel):
    """Query parameters for listing bars by provider, symbol, and interval."""

    provider: str
    symbol: str
    interval_seconds: int = Field(gt=0)
    limit: int = Field(default=200, ge=1, le=500)


def register(app: FastAPI) -> None:
    """Register the bar list endpoint."""

    @app.get(
        "/bars",
        response_model=BarListResponse,
        status_code=status.HTTP_200_OK,
    )
    async def list_bars(
        query: Annotated[BarListQuery, Query()],
        request: Request,
    ) -> BarListResponse:
        """Return recent closed bars for the requested series."""
        bars = await request.app.state.strategy_repository.list_bars(
            provider=query.provider,
            symbol=query.symbol,
            interval_seconds=query.interval_seconds,
            limit=query.limit,
        )
        return BarListResponse(bars=bars)
