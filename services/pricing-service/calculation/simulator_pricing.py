import logging
from decimal import Decimal

from instruments_pricing.option_pricing_service import (
    calculate_european_call_option_price,
    calculate_european_put_option_price,
)

from shared.trading_shared.enums import AssetClass, OptionRightType
from shared.trading_shared.money import MONEY_Q, PRICE_Q, from_kernel, quantize, to_decimal
from shared.trading_shared.terms import OptionTerms, terms_from_metadata

import cache_service
from calculation.formulas import bond_price, calculate_pnl, current_timestamp, futures_multiplier
from calculation.pricer import Pricer
from calculation.valuation_feed import valuation_feed

_PRICED_FROM_TICK = {
    AssetClass.EQUITY.value,
    AssetClass.BOND.value,
    AssetClass.FX.value,
    AssetClass.COMMODITY.value,
    AssetClass.FUTURES.value,
    AssetClass.OPTION.value,
}


class SimulatorPricing:
    """Marks trades from the simulator stream."""

    def _option_premium(self, terms: OptionTerms, spot: Decimal, volatility: Decimal):
        option_details = {
            "spot": float(spot),
            "strike": float(terms.strike),
            "volatility": float(volatility),
            "maturity_years": float(terms.maturity_years),
        }
        if terms.option_right_type == OptionRightType.CALL.value:
            return from_kernel(calculate_european_call_option_price(option_details), PRICE_Q)
        if terms.option_right_type == OptionRightType.PUT.value:
            return from_kernel(calculate_european_put_option_price(option_details), PRICE_Q)
        logging.error("Unknown option right type: %s", terms.option_right_type)
        return None

    def _mark(self, trade, asset_type, current_price, fair_value, multiplier) -> dict | None:
        quantity = to_decimal(trade.quantity)
        trade_price = to_decimal(trade.trade_price)
        if quantity is None or trade_price is None or current_price is None or fair_value is None:
            return None
        current_price = quantize(current_price, PRICE_Q)
        fair_value = quantize(fair_value, MONEY_Q)
        unrealized_pnl = calculate_pnl(trade.side, trade_price, current_price, quantity, multiplier)
        realized_pnl = Decimal(0)
        valuation_data = {
            "trade_id": str(trade.trade_id),
            "book_id": str(trade.book_id),
            "asset_class": asset_type,
            "symbol": trade.symbol,
            "side": trade.side,
            "fair_value": fair_value,
            "market_value": fair_value,
            "current_price": current_price,
            "entry_price": quantize(trade_price, PRICE_Q),
            "unrealized_pnl": unrealized_pnl,
            "realized_pnl": realized_pnl,
            "total_pnl": quantize(unrealized_pnl + realized_pnl, MONEY_Q),
            "currency": trade.trade_currency,
            "valuation_time": current_timestamp(),
        }
        valuation_feed.store_and_publish(trade, valuation_data)
        return valuation_data

    def price(self, trade, market: dict) -> dict | None:
        """Calculate fair value and PnL for a single active trade, then persist and publish."""
        asset_type = market.get("asset_type") or trade.asset_class
        quantity = to_decimal(trade.quantity)
        if quantity is None:
            return None
        multiplier = Decimal(1)

        if asset_type == AssetClass.EQUITY.value:
            bid = to_decimal(market.get("bid"))
            ask = to_decimal(market.get("ask"))
            if bid is None or ask is None:
                return None
            current_price = (bid + ask) / 2
            fair_value = current_price * quantity

        elif asset_type == AssetClass.BOND.value:
            bond_yield = market.get("yield")
            if bond_yield is None:
                return None
            current_price = bond_price(bond_yield)
            fair_value = current_price * quantity

        elif asset_type == AssetClass.FX.value:
            spot = to_decimal(market.get("spot"))
            if spot is None:
                return None
            domestic_rate = to_decimal(market.get("domestic_rate"))
            foreign_rate = to_decimal(market.get("foreign_rate"))
            if domestic_rate is None or foreign_rate is None:
                current_price = spot
            else:
                tenor_years = to_decimal(market.get("tenor_years")) or Decimal(1)
                current_price = spot * (1 + domestic_rate * tenor_years) / (1 + foreign_rate * tenor_years)
            fair_value = current_price * quantity

        elif asset_type == AssetClass.COMMODITY.value:
            spot = to_decimal(market.get("spot") if market.get("spot") is not None else market.get("price"))
            if spot is None:
                return None
            current_price = spot
            fair_value = current_price * quantity

        elif asset_type == AssetClass.FUTURES.value:
            futures_price = to_decimal(
                market.get("futures_price") if market.get("futures_price") is not None else market.get("price")
            )
            if futures_price is None:
                return None
            current_price = futures_price
            multiplier = futures_multiplier(trade, market)
            fair_value = current_price * multiplier * quantity

        elif asset_type == AssetClass.OPTION.value:
            spot = to_decimal(market.get("spot"))
            volatility = to_decimal(market.get("volatility"))
            terms = terms_from_metadata(trade.asset_class, trade.metadata_payload)
            if spot is None or volatility is None or not isinstance(terms, OptionTerms):
                logging.warning(
                    "Skipping OPTION trade %s: missing inputs "
                    "(spot/volatility from tick, strike/maturity/right from metadata)",
                    trade.trade_id,
                )
                return None
            current_price = self._option_premium(terms, spot, volatility)
            if current_price is None:
                return None
            fair_value = current_price * quantity

        else:
            return None

        return self._mark(trade, asset_type, current_price, fair_value, multiplier)

    def price_trade(self, tick, trade, asset_type):
        """Keep the historical call shape. ``price`` is the shared pricer method."""
        market = dict(tick)
        market["asset_type"] = asset_type
        return self.price(trade, market)

    def recalculate(self, tick):
        """Route a spot tick. Curve ticks are priced by update_curve_and_reprice_irs."""
        from books import book_metrics_service

        asset_type = tick.get("asset_type")
        symbol = tick.get("symbol")

        if not asset_type or not symbol:
            return

        # The benchmark index is not a tradable instrument: it only drives the
        # book-level alpha/beta computation, acting as the sampling clock.
        if asset_type == AssetClass.BENCHMARK.value:
            book_metrics_service.on_benchmark_tick(tick)
            return

        # IRS is marked from the yield curve, not from the symbol tick.
        if asset_type == AssetClass.IRS.value or asset_type not in _PRICED_FROM_TICK:
            return

        matching_trades = cache_service.simulator_trades(asset_type, symbol)

        for trade in matching_trades:
            try:
                self.price_trade(tick, trade, asset_type)
            except Exception as exc:
                logging.error("Error pricing trade %s: %s", trade.trade_id, exc)


simulator_pricing: Pricer[dict] = SimulatorPricing()
