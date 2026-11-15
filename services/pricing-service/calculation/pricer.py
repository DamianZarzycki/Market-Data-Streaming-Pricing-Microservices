"""One pricing seam. The market object differs; the method does not."""

from typing import Protocol, TypeVar

MarketT = TypeVar("MarketT", contravariant=True)


class Pricer(Protocol[MarketT]):
    def price(self, trade, market: MarketT) -> dict | None:
        """Mark one trade from a quote, a simulator tick, or a yield curve.

        None means the mark was skipped.
        """
