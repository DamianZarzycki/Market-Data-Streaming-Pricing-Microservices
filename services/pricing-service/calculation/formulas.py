import logging
from datetime import datetime, timezone
from decimal import Decimal

from shared.trading_shared.enums import AssetClass, TradeSide
from shared.trading_shared.money import MONEY_Q, PRICE_Q, from_kernel, quantize, to_decimal
from shared.trading_shared.terms import FuturesTerms, terms_from_metadata


def current_timestamp():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def calculate_bond_pv(bond_yield) -> float:
    """Present Value of one bond unit: face_value=1000, coupon_rate=5%, maturity=5yr.

    Float only for this discounting loop. Callers quantize the price with from_kernel.
    """
    face_value = 1000.0
    coupon_rate = 0.05
    maturity_years = 5
    coupon = face_value * coupon_rate
    parsed_yield = float(to_decimal(bond_yield))
    pv = 0.0
    for year in range(1, maturity_years + 1):
        cash_flow = coupon if year < maturity_years else coupon + face_value
        pv += cash_flow / ((1 + parsed_yield) ** year)
    return pv


def calculate_pnl(side, trade_price, current_price, quantity, multiplier=Decimal(1)) -> Decimal:
    """Unrealized PnL: positive means profit."""
    trade_price = to_decimal(trade_price)
    current_price = to_decimal(current_price)
    quantity = to_decimal(quantity)
    multiplier = to_decimal(multiplier)
    if trade_price is None or current_price is None or quantity is None or multiplier is None:
        raise ValueError("PnL inputs must be numeric")
    if side == TradeSide.BUY.value:
        pnl = (current_price - trade_price) * quantity * multiplier
    elif side == TradeSide.SELL.value:
        pnl = (trade_price - current_price) * quantity * multiplier
    else:
        logging.error("Unknown trade side: %s", side)
        raise ValueError(f"Unknown trade side: {side}")
    return quantize(pnl, MONEY_Q)


def futures_multiplier(trade, tick=None) -> Decimal:
    """Trade metadata wins, then the tick, then 1. Non-futures and non-positive values are 1."""
    if getattr(trade, "asset_class", None) != AssetClass.FUTURES.value:
        return Decimal(1)
    terms = terms_from_metadata(trade.asset_class, trade.metadata_payload)
    candidates = []
    if isinstance(terms, FuturesTerms):
        candidates.append(terms.contract_multiplier)
    if tick is not None:
        candidates.append(tick.get("contract_multiplier"))
    for raw in candidates:
        multiplier = raw if isinstance(raw, Decimal) else to_decimal(raw)
        if multiplier is not None and multiplier > 0:
            return multiplier
    return Decimal(1)


def bond_price(bond_yield) -> Decimal:
    return from_kernel(calculate_bond_pv(bond_yield), PRICE_Q)
