"""gRPC server for trade action submits.

Health, status, and provider mode stay on the HTTP app. This server only
accepts OPEN_TRADE and CLOSE_TRADE, then calls the existing submit functions.
"""

import logging

import grpc

from actions.submit import (
    MAX_BATCH_SIZE,
    batch_too_long,
    submit_trade_action,
    submit_trade_action_batch,
)
from api.errors import BATCH_SHAPE, MISSING_PAYLOAD, ApiError, QueueFull
from shared.trading_shared.env import env_int
from shared.trading_shared.grpc import trade_action_pb2, trade_action_pb2_grpc
from shared.trading_shared.grpc.convert import trade_action_to_dict


def _status(exc: ApiError) -> grpc.StatusCode:
    if isinstance(exc, QueueFull) or exc.status_code == 503:
        return grpc.StatusCode.UNAVAILABLE
    if 400 <= exc.status_code < 500:
        return grpc.StatusCode.INVALID_ARGUMENT
    return grpc.StatusCode.INTERNAL


async def _reject(context, exc: ApiError) -> None:
    """Map an HTTP-era ApiError onto a gRPC status and stop the handler."""
    metadata = None
    if isinstance(exc, QueueFull) and exc.accepted_so_far is not None:
        metadata = (("accepted_so_far", str(exc.accepted_so_far)),)
    await context.abort(_status(exc), exc.message, trailing_metadata=metadata)
    raise RuntimeError("gRPC abort returned")


class TradeActionServicer(trade_action_pb2_grpc.TradeActionServiceServicer):
    """Unary adapter. Validation and the queue stay in actions.submit."""

    async def SubmitTradeAction(self, request, context):
        item = trade_action_to_dict(request)
        if not item:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, MISSING_PAYLOAD)
            raise RuntimeError("gRPC abort returned")
        try:
            accepted = await submit_trade_action(item)
        except ApiError as exc:
            await _reject(context, exc)
        client_request_id = accepted.client_request_id
        return trade_action_pb2.Accepted(
            message=accepted.message,
            client_request_id="" if client_request_id is None else str(client_request_id),
        )

    async def SubmitTradeActionBatch(self, request, context):
        count = len(request.actions)
        if count == 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, BATCH_SHAPE)
            raise RuntimeError("gRPC abort returned")
        if count > MAX_BATCH_SIZE:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, batch_too_long())
            raise RuntimeError("gRPC abort returned")
        items = [trade_action_to_dict(action) for action in request.actions]
        try:
            accepted = await submit_trade_action_batch(items)
        except ApiError as exc:
            await _reject(context, exc)
        return trade_action_pb2.BatchAccepted(
            message=accepted.message,
            accepted_count=accepted.accepted_count,
            errors=list(accepted.errors),
        )


async def serve():
    """Bind the insecure gRPC server. Port 0 asks the OS for a free port."""
    server = grpc.aio.server()
    trade_action_pb2_grpc.add_TradeActionServiceServicer_to_server(
        TradeActionServicer(),
        server,
    )
    port = env_int("TRADE_ACTION_GRPC_PORT", 8081, minimum=0)
    bound = server.add_insecure_port(f"0.0.0.0:{port}")
    if not bound:
        raise RuntimeError(f"Could not bind trade-action gRPC port {port}")
    await server.start()
    logging.info("Trade action gRPC listening on port %s", bound)
    return server
