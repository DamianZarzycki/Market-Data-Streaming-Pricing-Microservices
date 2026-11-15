import logging
from decimal import Decimal

from instruments_pricing.option_pricing_service import (
    calculate_european_call_option_price,
    calculate_european_put_option_price,
)

from shared.trading_shared.enums import AssetClass, OptionRightType, TradeSide
from shared.trading_shared.market_data import is_quote_stale
from shared.trading_shared.money import MONEY_Q, PRICE_Q, from_kernel, quantize, to_decimal
from shared.trading_shared.terms import OptionTerms, terms_from_metadata

from calculation.formulas import calculate_pnl, current_timestamp, futures_multiplier
from calculation.pricer import Pricer
from calculation.valuation_feed import valuation_feed


class QuotePricing:
    """Marks a trade from the provider quote it was opened against."""

    def _exit_quote_price(self, side, quote):
        """Price a position could be exited at: bid for a long, ask for a short.

        `last` is only a fallback for providers that don't quote both sides.
        """
        last = quote.get("last")
        bid = quote.get("bid")
        ask = quote.get("ask")
        if side == TradeSide.BUY.value:
            return bid if bid is not None else last
        return ask if ask is not None else last

    def _publish(self, trade, quote, current_price, fair_value, unrealized_pnl) -> dict:
        realized_pnl = Decimal(0)
        total_pnl = quantize(unrealized_pnl + realized_pnl, MONEY_Q)
        market_data_timestamp = quote.get("provider_timestamp") or quote.get("received_at")
        stale, age_seconds = is_quote_stale(trade.asset_class, market_data_timestamp)
        valuation_data = {
            "trade_id": str(trade.trade_id),
            "book_id": str(trade.book_id),
            "asset_class": trade.asset_class,
            "symbol": trade.symbol,
            "side": trade.side,
            "fair_value": fair_value,
            "market_value": fair_value,
            "current_price": current_price,
            "entry_price": quantize(to_decimal(trade.trade_price) or Decimal(0), PRICE_Q),
            "unrealized_pnl": unrealized_pnl,
            "realized_pnl": realized_pnl,
            "total_pnl": total_pnl,
            "currency": trade.trade_currency,
            "valuation_time": current_timestamp(),
            "market_data_provider": quote.get("provider"),
            "market_data_timestamp": market_data_timestamp,
            "is_stale": stale,
            "market_data_age_seconds": round(age_seconds, 3) if age_seconds is not None else None,
        }
        valuation_feed.store_and_publish(trade, valuation_data)
        return valuation_data

    def price(self, trade, market: dict) -> dict | None:
        """Reprice a trade from the provider it was opened with.

        IRS is not handled here — the IRS curve service marks those from the
        yield curve. OPTION uses Black-Scholes on this quote as spot. FUTURES
        multiplies the quote by the contract multiplier stored on the trade.
        """
        if trade.asset_class == AssetClass.OPTION.value:
            return self._price_option(trade, market)
        if trade.asset_class == AssetClass.FUTURES.value:
            return self._price_futures(trade, market)
        return self._price_linear(trade, market)

    def _price_linear(self, trade, quote) -> dict | None:
        quantity = to_decimal(trade.quantity)
        trade_price = to_decimal(trade.trade_price)
        side = trade.side
        quote_price = to_decimal(self._exit_quote_price(side, quote))
        if quantity is None or trade_price is None or quote_price is None:
            logging.warning(
                "Skipping trade %s: provider quote has no usable %s nor last price",
                trade.trade_id,
                "bid" if side == TradeSide.BUY.value else "ask",
            )
            return None

        current_price = quantize(quote_price, PRICE_Q)
        fair_value = quantize(current_price * quantity, MONEY_Q)
        unrealized_pnl = calculate_pnl(side, trade_price, current_price, quantity)
        return self._publish(trade, quote, current_price, fair_value, unrealized_pnl)

    def _option_premium(self, terms: OptionTerms, spot: Decimal):
        option_details = {
            "spot": float(spot),
            "strike": float(terms.strike),
            "volatility": float(terms.volatility),
            "maturity_years": float(terms.maturity_years),
        }
        if terms.option_right_type == OptionRightType.CALL.value:
            return from_kernel(calculate_european_call_option_price(option_details), PRICE_Q)
        if terms.option_right_type == OptionRightType.PUT.value:
            return from_kernel(calculate_european_put_option_price(option_details), PRICE_Q)
        logging.error("Unknown option right type: %s", terms.option_right_type)
        return None

    def _price_option(self, trade, quote) -> dict | None:
        terms = terms_from_metadata(trade.asset_class, trade.metadata_payload)
        spot = to_decimal(self._exit_quote_price(trade.side, quote))
        if not isinstance(terms, OptionTerms) or spot is None:
            logging.warning(
                "Skipping OPTION trade %s: missing inputs "
                "(spot from quote, strike/volatility/maturity/right from metadata)",
                trade.trade_id,
            )
            return None

        quantity = to_decimal(trade.quantity)
        current_price = self._option_premium(terms, spot)
        if quantity is None or current_price is None:
            return None
        fair_value = quantize(current_price * quantity, MONEY_Q)
        unrealized_pnl = calculate_pnl(trade.side, trade.trade_price, current_price, quantity)
        return self._publish(trade, quote, current_price, fair_value, unrealized_pnl)

    def _price_futures(self, trade, quote) -> dict | None:
        quote_price = to_decimal(self._exit_quote_price(trade.side, quote))
        if quote_price is None:
            logging.warning(
                "Skipping FUTURES trade %s: provider quote has no usable price",
                trade.trade_id,
            )
            return None

        multiplier = futures_multiplier(trade)
        quantity = to_decimal(trade.quantity)
        if quantity is None:
            return None
        current_price = quantize(quote_price, PRICE_Q)
        fair_value = quantize(current_price * multiplier * quantity, MONEY_Q)
        unrealized_pnl = calculate_pnl(
            trade.side, trade.trade_price, current_price, quantity, multiplier
        )
        return self._publish(trade, quote, current_price, fair_value, unrealized_pnl)


quote_pricing: Pricer[dict] = QuotePricing()
