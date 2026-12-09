"""Copy set fields between a trade-action dict and the protobuf message.

Unset proto fields are omitted. Money and prices stay decimal strings.
"""

from shared.trading_shared.grpc import trade_action_pb2

_INT_FIELDS = frozenset({"payments_per_year"})


def trade_action_to_dict(message) -> dict:
    """Return only the fields the sender actually set."""
    return {descriptor.name: value for descriptor, value in message.ListFields()}


def dict_to_trade_action(payload: dict) -> trade_action_pb2.TradeAction:
    """Build a TradeAction. Unknown keys and blank values are left unset."""
    if not isinstance(payload, dict):
        raise TypeError("trade action payload must be an object")
    message = trade_action_pb2.TradeAction()
    names = {field.name for field in message.DESCRIPTOR.fields}
    for key, value in payload.items():
        if key not in names or value is None or value == "":
            continue
        if key in _INT_FIELDS:
            setattr(message, key, int(value))
            continue
        setattr(message, key, str(value))
    return message


def accepted_to_dict(message) -> dict:
    return {
        "message": message.message,
        "client_request_id": message.client_request_id,
    }


def batch_accepted_to_dict(message) -> dict:
    return {
        "message": message.message,
        "accepted_count": message.accepted_count,
        "errors": list(message.errors),
    }
