"""Decimal amounts.

Timeouts and quote age stay float. Black-Scholes, bond discounting, and the
IRS curve receive a float only for the library call; the money that goes in
and the premium or present value that comes out are Decimal. JSON sees a
number only through :func:`json_number`, after the value has been quantized.
"""

from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN

PRICE_Q = Decimal("0.000001")
MONEY_Q = Decimal("0.0001")
METRIC_Q = Decimal("0.00000001")


def to_decimal(value) -> Decimal | None:
    """Parse a price, quantity, or rate. Blank and non-numeric values are None."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return Decimal(text)
        except InvalidOperation:
            return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None


def quantize(value: Decimal, quantum: Decimal = MONEY_Q) -> Decimal:
    """Round half to even, matching the old ``round(float, ndigits)`` calls."""
    return value.quantize(quantum, rounding=ROUND_HALF_EVEN)


def json_number(value: Decimal) -> float:
    """The JSON wire. Call this only after :func:`quantize` when the scale matters."""
    return float(value)


def from_kernel(value, quantum: Decimal = MONEY_Q) -> Decimal:
    """Quantize a float that just came back from a pricing kernel."""
    parsed = to_decimal(value)
    if parsed is None:
        raise ValueError(f"Kernel returned a non-numeric value: {value!r}")
    return quantize(parsed, quantum)
