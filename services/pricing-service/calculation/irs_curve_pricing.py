import logging
from datetime import datetime
from decimal import Decimal

from instruments_pricing.irs_pricing_service import price_irs

from shared.trading_shared.db import AsyncDBSessionManager
from shared.trading_shared.enums import AssetClass, CurveType, SIMULATED_PROVIDER
from shared.trading_shared.money import MONEY_Q, from_kernel
from shared.trading_shared.terms import IrsTerms, terms_from_metadata

import cache_service
from calculation.formulas import current_timestamp
from calculation.pricer import Pricer
from calculation.valuation_feed import valuation_feed
from calculation.valuation_state import valuation_state


class IrsCurvePricing:
    """Marks IRS trades from persisted yield curves."""

    def price(self, trade, market: dict) -> dict | None:
        params = trade.metadata_payload or {}
        required = ("notional", "fixed_rate", "maturity_years", "payments_per_year", "direction")
        missing = [key for key in required if params.get(key) is None]
        terms = terms_from_metadata(trade.asset_class, params)
        if missing or not isinstance(terms, IrsTerms):
            logging.warning(
                "Skipping IRS trade %s: missing params %s in metadata_payload",
                trade.trade_id,
                missing,
            )
            return None

        result = price_irs(
            curve=market,
            notional=float(terms.notional),
            fixed_rate=float(terms.fixed_rate),
            maturity_years=float(terms.maturity_years),
            payments_per_year=terms.payments_per_year,
            direction=terms.direction,
        )

        pv = from_kernel(result["pv"], MONEY_Q)
        valuation_data = {
            "trade_id": str(trade.trade_id),
            "book_id": str(trade.book_id),
            "asset_class": AssetClass.IRS.value,
            "symbol": trade.symbol,
            "side": trade.side,
            "fair_value": pv,
            "market_value": pv,
            "unrealized_pnl": pv,
            "realized_pnl": Decimal(0),
            "total_pnl": pv,
            "currency": trade.trade_currency,
            "valuation_time": current_timestamp(),
            "market_data_provider": market.get("provider"),
            "market_data_timestamp": market.get("as_of_time"),
            "pricing_details": {
                "fixed_leg_pv": from_kernel(result["fixed_leg_pv"], MONEY_Q),
                "floating_leg_pv": from_kernel(result["floating_leg_pv"], MONEY_Q),
                "receive_leg_pv": from_kernel(result["receive_leg_pv"], MONEY_Q),
                "pay_leg_pv": from_kernel(result["pay_leg_pv"], MONEY_Q),
                "direction": terms.direction,
                "curve_currency": market.get("currency"),
                "curve_provider": market.get("provider"),
                "curve_name": market.get("curve_name"),
                "as_of_time": market.get("as_of_time"),
            },
        }

        valuation_feed.store_and_publish(trade, valuation_data)
        return valuation_data

    def price_trade(self, trade, curve):
        return self.price(trade, curve)

    def _curve_payload_from_row(self, curve_row):
        return {
            "tenors": curve_row.tenors,
            "rates": curve_row.rates,
            "currency": curve_row.currency,
            "provider": curve_row.provider,
            "curve_name": curve_row.curve_name,
            "curve_type": curve_row.curve_type,
            "as_of_time": (
                curve_row.as_of_time.isoformat()
                if isinstance(curve_row.as_of_time, datetime)
                else curve_row.as_of_time
            ),
        }

    def reprice_for_currency(self, currency, curve):
        irs_trades = [
            trade
            for trade in cache_service.all_trades()
            if trade.asset_class == AssetClass.IRS.value and trade.trade_currency == currency
        ]

        if not irs_trades:
            return

        logging.info(
            "%s %s curve (%s): repricing %s IRS trade(s)",
            currency,
            curve.get("curve_type"),
            curve.get("provider"),
            len(irs_trades),
        )
        for trade in irs_trades:
            try:
                self.price(trade, curve)
            except Exception as exc:
                logging.error(f"Error pricing IRS trade {trade.trade_id}: {exc}")

    # Async: awaits MarketDataRepository.get_curve_async (AsyncSession.execute).
    async def update_from_tick(self, tick):
        currency = tick.get("currency")
        curve_type = tick.get("curve_type")
        if not currency or not curve_type:
            logging.warning(f"Ignoring curve tick missing currency/curve_type: {tick}")
            return
        if curve_type != CurveType.YIELD_CURVE.value:
            return
        if valuation_state.has_external_yield_curve(currency):
            return

        async with AsyncDBSessionManager() as db:
            curve_row = await db.market_data.get_curve_async(
                currency,
                curve_type,
                provider=tick.get("provider") or SIMULATED_PROVIDER,
            )
            payload = self._curve_payload_from_row(curve_row) if curve_row is not None else None
            row_currency = curve_row.currency if curve_row is not None else None

        if payload is None:
            logging.warning(
                f"No {currency} {curve_type} curve in MarketDataCurve yet; skipping IRS repricing"
            )
            return

        self.reprice_for_currency(row_currency, payload)

    # Async: awaits MarketDataRepository.get_latest_curves_by_currency_async.
    async def reprice_persisted(self):
        """Mark IRS from the latest non-simulated YIELD_CURVE per currency (FRED/ECB)."""
        async with AsyncDBSessionManager() as db:
            curve_rows = await db.market_data.get_latest_curves_by_currency_async(
                CurveType.YIELD_CURVE.value,
                exclude_providers=[SIMULATED_PROVIDER],
            )
            payloads = [
                (curve_row.currency, self._curve_payload_from_row(curve_row))
                for curve_row in curve_rows
            ]

        valuation_state.set_external_yield_currencies({currency for currency, _payload in payloads})
        for currency, payload in payloads:
            self.reprice_for_currency(currency, payload)


irs_curve_pricing: Pricer[dict] = IrsCurvePricing()
