import asyncio
import logging
from datetime import datetime, timezone
from shared.trading_shared.audit import AuditLogger
from shared.trading_shared.money import to_decimal
from shared.trading_shared.db import AsyncDBSessionManager
from shared.trading_shared.enums import EntityType, EventType
from shared.trading_shared.models import MarketDataProviderQuote, MarketDataSnapshot
from shared.trading_shared.redact import redact_secrets
from shared.trading_shared.serialization import object_snapshot

db_queue: asyncio.Queue = asyncio.Queue()
audit_logger = AuditLogger("market-data-service-integration")


def _parse_timestamp(value):
    if not value:
        return None
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


# Async task: awaits db_queue.get, then AsyncSession.commit.
async def db_worker():
    logging.info("Provider quote DB worker started")
    while True:
        quote = await db_queue.get()
        provider_name = quote.get("provider")
        symbol = quote.get("symbol")
        try:
            record = MarketDataProviderQuote(
                provider=provider_name,
                asset_class=quote["asset_class"],
                symbol=symbol,
                bid=to_decimal(quote.get("bid")),
                ask=to_decimal(quote.get("ask")),
                last=to_decimal(quote.get("last")),
                currency=quote.get("currency"),
                provider_timestamp=_parse_timestamp(quote.get("provider_timestamp")),
                received_at=_parse_timestamp(quote.get("received_at")) or datetime.now(timezone.utc),
                raw_payload=quote.get("raw_payload") or {},
            )
            snapshot = MarketDataSnapshot(
                snapshot_type="QUOTE",
                snapshot_time=record.received_at,
                provider=provider_name,
                symbol_or_curve_name=symbol,
                normalized_payload={
                    key: value for key, value in quote.items() if key != "raw_payload"
                },
                payload=quote.get("raw_payload") or {},
            )
            async with AsyncDBSessionManager() as db:
                db.provider_quotes.add(record)
                db.market_data_snapshots.add(snapshot)
                await db.commit()
            logging.info("Stored %s quote for %s last=%s", provider_name, symbol, quote.get("last"))
            stored = object_snapshot(record, drop=("raw_payload",))
            await audit_logger.ainfo(
                EventType.DB_CREATE,
                f"Stored {provider_name} quote for {symbol}",
                entity_type=EntityType.MARKET_DATA.value,
                entity_id=stored.get("quote_id") or "",
                payload={"after": stored},
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            error_text = redact_secrets(str(e))
            logging.error(
                "Failed to persist provider quote for %s %s: %s",
                provider_name,
                symbol,
                error_text,
            )
            await audit_logger.aerror(
                EventType.DB_ERROR,
                f"Failed to persist {provider_name} quote for {symbol}: {error_text}",
                entity_type=EntityType.MARKET_DATA.value,
                payload={
                    "error": error_text,
                    "quote": object_snapshot(quote, drop=("raw_payload",)),
                },
            )
        finally:
            db_queue.task_done()
