import json
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from shared.trading_shared.money import json_number
from sqlalchemy import inspect as sa_inspect


def serialize(obj):
    """Convert any SQLAlchemy model instance to a JSON-safe dict."""
    if obj is None:
        return None
    return json.loads(_json_ready(_mapping(obj)))


def _json_ready(value) -> str:
    """JSON text for any value. A scalar, a list, and an object all come back as one string."""
    return json.dumps(_string_keys(value), default=_scalar)


def _string_keys(value):
    if isinstance(value, dict):
        return {str(key): _string_keys(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_string_keys(item) for item in value]
    return value


def _scalar(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return json_number(value)
    if isinstance(value, UUID):
        return str(value)
    return str(value)


def _mapping(obj):
    if isinstance(obj, dict):
        return obj
    try:
        inspected = sa_inspect(obj)
    except Exception:
        inspected = None
    if inspected is not None and getattr(inspected, "is_instance", False) is True:
        return {attr.key: getattr(obj, attr.key) for attr in inspected.mapper.column_attrs}
    if hasattr(obj, "__dict__"):
        return {key: val for key, val in vars(obj).items() if not str(key).startswith("_")}
    return obj


def object_snapshot(obj, *, drop=()):
    """One JSON copy of the row being written. Not a second list of changed fields."""
    snapshot = json.loads(_json_ready(_mapping(obj)))
    if isinstance(snapshot, dict):
        for key in drop:
            snapshot.pop(key, None)
    return snapshot
