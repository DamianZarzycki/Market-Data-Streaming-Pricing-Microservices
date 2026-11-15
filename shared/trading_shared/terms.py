"""Per-instrument contract terms.

The ``metadata`` JSONB column stays a dict of JSON numbers. These objects are
the in-process form. A linear instrument has :class:`SpotTerms` and keeps
price and quantity on the trade row.
"""

from dataclasses import dataclass
from decimal import Decimal

from shared.trading_shared.enums import AssetClass
from shared.trading_shared.money import json_number, to_decimal


@dataclass(frozen=True)
class SpotTerms:
    """Equity, bond, FX, commodity, and benchmark."""


@dataclass(frozen=True)
class OptionTerms:
    strike: Decimal
    volatility: Decimal
    maturity_years: Decimal
    option_right_type: str
    option_type: str
    option_price: Decimal
    spot: Decimal | None = None


@dataclass(frozen=True)
class IrsTerms:
    notional: Decimal
    fixed_rate: Decimal
    maturity_years: Decimal
    direction: str
    payments_per_year: int = 1


@dataclass(frozen=True)
class FuturesTerms:
    contract_multiplier: Decimal
    underlying_symbol: str | None = None


ContractTerms = SpotTerms | OptionTerms | IrsTerms | FuturesTerms


def _payments_per_year(payload: dict) -> int | None:
    if "payments_per_year" not in payload or payload.get("payments_per_year") is None:
        return None
    try:
        return int(payload["payments_per_year"])
    except (TypeError, ValueError):
        return None


def terms_from_metadata(asset_class, metadata) -> ContractTerms:
    """Rebuild terms from a stored metadata dict. Incomplete contracts are :class:`SpotTerms`."""
    payload = metadata if isinstance(metadata, dict) else {}
    if asset_class == AssetClass.OPTION.value:
        strike = to_decimal(payload.get("strike"))
        volatility = to_decimal(payload.get("volatility"))
        maturity = to_decimal(payload.get("maturity_years"))
        right = payload.get("option_right_type")
        option_type = payload.get("option_type")
        option_price = to_decimal(payload.get("option_price"))
        if (
            strike is None
            or volatility is None
            or maturity is None
            or right is None
            or option_type is None
            or option_price is None
        ):
            return SpotTerms()
        return OptionTerms(
            strike=strike,
            volatility=volatility,
            maturity_years=maturity,
            option_right_type=str(right),
            option_type=str(option_type),
            option_price=option_price,
            spot=to_decimal(payload.get("spot")),
        )
    if asset_class == AssetClass.IRS.value:
        notional = to_decimal(payload.get("notional"))
        fixed_rate = to_decimal(payload.get("fixed_rate"))
        maturity = to_decimal(payload.get("maturity_years"))
        direction = payload.get("direction")
        payments = _payments_per_year(payload)
        if (
            notional is None
            or fixed_rate is None
            or maturity is None
            or direction is None
            or payments is None
        ):
            return SpotTerms()
        return IrsTerms(
            notional=notional,
            fixed_rate=fixed_rate,
            maturity_years=maturity,
            direction=str(direction),
            payments_per_year=payments,
        )
    if asset_class == AssetClass.FUTURES.value:
        multiplier = to_decimal(payload.get("contract_multiplier"))
        if multiplier is None:
            return SpotTerms()
        underlying = payload.get("underlying_symbol")
        return FuturesTerms(
            contract_multiplier=multiplier,
            underlying_symbol=None if underlying is None else str(underlying),
        )
    return SpotTerms()


def metadata_from_terms(terms: ContractTerms) -> dict | None:
    """JSON object for the metadata column. None for a linear instrument."""
    if isinstance(terms, SpotTerms):
        return None
    if isinstance(terms, OptionTerms):
        payload = {
            "strike": json_number(terms.strike),
            "volatility": json_number(terms.volatility),
            "maturity_years": json_number(terms.maturity_years),
            "option_right_type": terms.option_right_type,
            "option_type": terms.option_type,
            "option_price": json_number(terms.option_price),
        }
        if terms.spot is not None:
            payload["spot"] = json_number(terms.spot)
        return payload
    if isinstance(terms, IrsTerms):
        return {
            "notional": json_number(terms.notional),
            "fixed_rate": json_number(terms.fixed_rate),
            "maturity_years": json_number(terms.maturity_years),
            "payments_per_year": terms.payments_per_year,
            "direction": terms.direction,
        }
    if isinstance(terms, FuturesTerms):
        payload = {"contract_multiplier": json_number(terms.contract_multiplier)}
        if terms.underlying_symbol is not None:
            payload["underlying_symbol"] = terms.underlying_symbol
        return payload
    return None
