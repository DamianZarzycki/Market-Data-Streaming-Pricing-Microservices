import logging
from datetime import datetime, timezone

from providers.quota_providers._base import BaseProvider, ProviderAPIError
from shared.trading_shared.env import env_str
from shared.trading_shared.money import json_number, to_decimal

api_key: str = env_str("FINNHUB_API_KEY", "")


class FinnhubProvider(BaseProvider):
    key = "finnhub"
    semaphore_limit = 1

    def __init__(self):
        super().__init__(api_key)
        self.url = "https://finnhub.io/api/v1/quote?symbol={symbol}&token={api_key}"

    def provider_error(self, data) -> ProviderAPIError | None:
        if not isinstance(data, dict):
            return ProviderAPIError("invalid Finnhub response")
        if data.get("error"):
            return ProviderAPIError(str(data["error"]))
        return None

    def health(self):
        # easiest/cheapest api call to check if the provider is healthy
        pass

    def get_headers(self):
        return {"X-Finnhub-Token": self.api_key}

    def normalize_data(self, data, symbol) -> dict:
        timestamp = data.get("t")
        provider_timestamp = None
        if timestamp:
            provider_timestamp = datetime.fromtimestamp(
                timestamp, tz=timezone.utc
            ).strftime("%Y-%m-%dT%H:%M:%SZ")

        last = to_decimal(data.get("c"))
        return {
            "provider": "FINNHUB",
            "asset_class": "EQUITY",
            "symbol": symbol,
            "bid": None,
            "ask": None,
            "last": None if last is None else json_number(last),
            "currency": "USD",
            "provider_timestamp": provider_timestamp,
            "received_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "raw_payload": data,
        }

    # Async: awaits AsyncClient.get.
    async def fetch_data(self, symbol: str):
        return await self.get_json(
            self.url.format(symbol=symbol, api_key=self.api_key),
            headers=self.get_headers(),
        )
