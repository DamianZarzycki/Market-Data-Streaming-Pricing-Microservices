"""HTTP routes for listing and streaming strategy signals."""

from typing import Annotated

from fastapi import FastAPI, Query, Request, status
from fastapi.responses import StreamingResponse

from api.schemas import SignalFilter, SignalListQuery, SignalListResponse


def register(app: FastAPI) -> None:
    """Register signal list, latest, and SSE stream endpoints."""

    @app.get(
        "/signals",
        response_model=SignalListResponse,
        status_code=status.HTTP_200_OK,
    )
    async def list_signals(
        query: Annotated[SignalListQuery, Query()],
        request: Request,
    ) -> SignalListResponse:
        """Return recent persisted signals matching the query filters."""
        signals = await request.app.state.strategy_repository.list_signals(
            strategy_id=query.strategy_id,
            symbol=query.symbol,
            limit=query.limit,
        )
        return SignalListResponse(signals=signals)

    @app.get(
        "/signals/latest",
        response_model=SignalListResponse,
        status_code=status.HTTP_200_OK,
    )
    def latest_signals(
        query: Annotated[SignalFilter, Query()],
        request: Request,
    ) -> SignalListResponse:
        """Return the latest in-memory signal per matching strategy."""
        return SignalListResponse(
            signals=request.app.state.signal_publisher.latest(
                strategy_id=query.strategy_id,
                symbol=query.symbol,
            )
        )

    @app.get(
        "/signals/stream",
        status_code=status.HTTP_200_OK,
        response_class=StreamingResponse,
    )
    async def signal_stream(request: Request):
        """Subscribe the client to a live SSE stream of signal updates."""
        publisher = request.app.state.signal_publisher
        subscriber = publisher.subscribe()
        return StreamingResponse(
            publisher.iter_events(subscriber),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
            },
        )
