"""Shared validation for positive integer indicator windows and spans."""


def require_period(value: int, *, minimum: int, name: str) -> int:
    """Reject a bool or a too-small window before any indicator stores it."""
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}, got {value!r}")
    return value
