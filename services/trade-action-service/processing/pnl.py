from decimal import Decimal

from shared.trading_shared.enums import AssetClass
from shared.trading_shared.money import MONEY_Q, quantize, to_decimal
from shared.trading_shared.terms import FuturesTerms, terms_from_metadata


def futures_multiplier(asset_class, metadata) -> Decimal:
    """Contract multiplier for a futures close. Every other asset class is 1."""
    if asset_class != AssetClass.FUTURES.value:
        return Decimal(1)
    terms = terms_from_metadata(asset_class, metadata)
    if not isinstance(terms, FuturesTerms) or terms.contract_multiplier <= 0:
        return Decimal(1)
    return terms.contract_multiplier


def realized_pnl(is_long: bool, trade_price, close_price, quantity, multiplier=Decimal(1)) -> Decimal:
    """Realized PnL for a close. Zero is a real result and must be stored as 0."""
    trade_price = to_decimal(trade_price)
    close_price = to_decimal(close_price)
    quantity = to_decimal(quantity)
    multiplier = to_decimal(multiplier)
    if trade_price is None or close_price is None or quantity is None or multiplier is None:
        raise ValueError("PnL inputs must be numeric")
    if is_long:
        pnl = (close_price - trade_price) * quantity * multiplier
    else:
        pnl = (trade_price - close_price) * quantity * multiplier
    return quantize(pnl, MONEY_Q)


def closing_market_value(close_price, quantity, multiplier=Decimal(1)) -> Decimal:
    close_price = to_decimal(close_price)
    quantity = to_decimal(quantity)
    multiplier = to_decimal(multiplier)
    if close_price is None or quantity is None or multiplier is None:
        raise ValueError("Market value inputs must be numeric")
    return quantize(close_price * quantity * multiplier, MONEY_Q)
