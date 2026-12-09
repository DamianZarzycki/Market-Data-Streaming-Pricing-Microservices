import asyncio
import json
import logging
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from market_data_simulator import MarketDataSimulator

from shared.trading_shared.audit import AuditLogger
from shared.trading_shared.db import AsyncDBSessionManager
from shared.trading_shared.env import env_float, env_int
from shared.trading_shared.enums import (
    AssetClass,
    CurveType,
    EntityType,
    EventType,
    IRSDirection,
    ServiceStatus,
    SIMULATED_PROVIDER,
    SnapshotType,
)
from shared.trading_shared.models import MarketDataCurve, MarketDataSnapshot, MarketDataSpotPrice
from shared.trading_shared.money import to_decimal

# Each entry is a dict: {id, queue, ip, user_agent, origin, connected_at, messages_sent}
subscribers = []
data_lock = threading.Lock()
audit_logger = AuditLogger("market-data-service")

stats = {"generated_events": 0, "last_event_time": None}
global_event_id = 0
market_tick_data_state: dict[str, dict[str, Any]] = {}

metrics_queue = asyncio.Queue()
db_queue = asyncio.Queue()
health_stats = {
    "service": "market-data-service",
    "status": ServiceStatus.UP.value,
    "generated_events": 0,
    "last_event_time": None,
    "last_symbol": None,
    "last_asset_type": None,
}
batch_size = env_int("MARKET_DATA_PERSIST_BATCH_SIZE", 30)
FULL_SNAPSHOT_INTERVAL_SECONDS = env_float(
    "MARKET_DATA_FULL_SNAPSHOT_SECONDS", 60.0, minimum=1.0
)
_last_full_snapshot_at = 0.0

market_simulator = MarketDataSimulator()


# Async task: awaits metrics_queue.get, which suspends this task and holds no thread.
async def metric_worker():
    global health_stats

    local_events_count = 0
    local_last_time = None
    local_last_symbol = None
    local_last_asset_type = None

    while True:
        try:
            message = await metrics_queue.get()
            if message["type"] == "EVENT_GENERATED":
                logging.info(f"Processing metric: {message['type']} at {message['timestamp']}")
                local_events_count += 1
                local_last_time = message["timestamp"]
                local_last_symbol = message.get("symbol") or local_last_symbol
                local_last_asset_type = message.get("asset_type") or local_last_asset_type

            metrics_queue.task_done()

            health_stats = {
                "service": "market-data-service",
                "status": ServiceStatus.UP.value,
                "generated_events": local_events_count,
                "last_event_time": local_last_time,
                "last_symbol": local_last_symbol,
                "last_asset_type": local_last_asset_type,
                "is_thread_alive": threading.current_thread().is_alive(),
            }

        except Exception as e:
            logging.error(f"Error occurred while processing metric: {e}")


def current_timestamp():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def generate_market_tick():
    """Generuje wyłącznie dane rynkowe (spot + krzywe). Bez parametrów transakcji."""
    global global_event_id

    current_tmsp = current_timestamp()
    global_event_id += 6

    eq_tick = market_simulator.generate_equity_tick()
    bond_yield = market_simulator.generate_bond_tick()
    fx_spot = market_simulator.generate_fx_tick()
    usd_rates = market_simulator.generate_usd_curve_tick()
    eur_rates = market_simulator.generate_eur_curve_tick()
    option_details = market_simulator.generate_option_details()
    irs_details = market_simulator.generate_irs_details()
    benchmark_level = market_simulator.generate_benchmark_tick()

    market_tick_data = {
        "ACME_OPT": {
            "event_id": global_event_id - 7,
            "asset_type": AssetClass.OPTION.value,
            "timestamp": current_tmsp,
            "symbol": "ACME",
            "currency": "USD",
            "spot": option_details["spot"],
            "strike": option_details["strike"],
            "option_right_type": option_details["option_right_type"],
            "maturity_years": option_details["maturity_years"],
            "volatility": option_details["volatility"],
        },
        "IRS": {
            "event_id": global_event_id - 6,
            "asset_type": AssetClass.IRS.value,
            "timestamp": current_tmsp,
            # Tradeable symbol keyed by currency (needed by /symbols + spot persistence).
            "symbol": f"{irs_details['currency']}_IRS",
            "currency": irs_details["currency"],
            "notional": irs_details["notional"],
            "fixed_rate": irs_details["fixed_rate"],
            "maturity_years": irs_details["maturity_years"],
            "payments_per_year": irs_details["payments_per_year"],
            "direction": irs_details["direction"],
            "description": irs_details["description"],
        },
        "MARKET_INDEX": {
            "event_id": global_event_id - 5,
            "asset_type": AssetClass.BENCHMARK.value,
            "timestamp": current_tmsp,
            "symbol": "MARKET_INDEX",
            "currency": "USD",
            "last": benchmark_level,
        },
        "ACME": {
            "event_id": global_event_id - 4,
            "asset_type": AssetClass.EQUITY.value,
            "timestamp": current_tmsp,
            "symbol": "ACME",
            "bid": eq_tick["bid"],
            "ask": eq_tick["ask"],
            "last": eq_tick["last"],
        },
        "GOVT_5Y": {
            "event_id": global_event_id - 3,
            "asset_type": AssetClass.BOND.value,
            "timestamp": current_tmsp,
            "symbol": "GOVT_5Y",
            "yield": bond_yield,
        },
        "EURUSD": {
            "event_id": global_event_id - 2,
            "asset_type": AssetClass.FX.value,
            "symbol": "EURUSD",
            "timestamp": current_tmsp,
            "spot": fx_spot,
        },
        "USD_YIELD_CURVE": {
            "event_id": global_event_id - 1,
            "curve_id": str(uuid.uuid4()),
            "symbol": "USD_YIELD_CURVE",
            "curve_name": "USD_YIELD_CURVE",
            "curve_type": CurveType.YIELD_CURVE.value,
            "currency": "USD",
            "tenors": ["1M", "3M", "1Y", "5Y"],
            "rates": usd_rates,
            "provider": SIMULATED_PROVIDER,
            "timestamp": current_tmsp,
        },
        "EUR_YIELD_CURVE": {
            "event_id": global_event_id,
            "curve_id": str(uuid.uuid4()),
            "symbol": "EUR_YIELD_CURVE",
            "curve_name": "EUR_YIELD_CURVE",
            "curve_type": CurveType.YIELD_CURVE.value,
            "currency": "EUR",
            "tenors": ["1M", "3M", "1Y", "5Y"],
            "rates": eur_rates,
            "provider": SIMULATED_PROVIDER,
            "timestamp": current_tmsp,
        },
    }

    # Prefer a liquid cash instrument for monitoring "last tick" detail.
    representative = market_tick_data.get("ACME") or next(
        (tick for tick in market_tick_data.values() if tick.get("symbol")),
        {},
    )
    metrics_queue.put_nowait(
        {
            "type": "EVENT_GENERATED",
            "timestamp": current_tmsp,
            "symbol": representative.get("symbol"),
            "asset_type": representative.get("asset_type"),
        }
    )
    return market_tick_data


def update_snapshot(market_tick_data):
    global market_tick_data_state

    with data_lock:
        market_tick_data_state = market_tick_data
        stats["generated_events"] += len(market_tick_data)
        stats["last_event_time"] = current_timestamp()
        logging.info(
            f"Generated {len(market_tick_data)} market ticks. Total events: {stats['generated_events']}"
        )


def publish_tick_to_stream(market_tick_data):
    with data_lock:
        try:
            subscriber_ids = [subscriber["id"] for subscriber in subscribers]
        except Exception as e:
            logging.error(f"Error occurred while publishing tick to stream: {e}")
            return
        for instrument_data in market_tick_data.values():
            msg = f"data: {json.dumps(instrument_data)}\n\n"
            for subscriber in subscribers:
                subscriber["queue"].put_nowait(msg)

    logging.info(
        f"Published {len(market_tick_data)} ticks to {len(subscriber_ids)} subscriber(s): {subscriber_ids}"
    )


# Async: awaits AsyncSession.commit so the curve row is durable before the tick is published.
async def persist_curves(market_tick_data):
    """Saves curves before publish — pricing can immediately call get_curve()."""
    as_of_time = datetime.now(timezone.utc)
    curve_records = []
    for _, data in market_tick_data.items():
        if "curve_type" not in data:
            continue
        curve_id_value = data.get("curve_id")
        if isinstance(curve_id_value, str):
            curve_id_value = uuid.UUID(curve_id_value)
        curve_records.append(
            MarketDataCurve(
                curve_id=curve_id_value,
                event_id=data.get("event_id"),
                curve_name=data.get("curve_name"),
                curve_type=data.get("curve_type"),
                currency=data.get("currency"),
                tenors=data.get("tenors"),
                rates=data.get("rates"),
                as_of_time=as_of_time,
                provider=data.get("provider") or SIMULATED_PROVIDER,
                raw_payload=data,
            )
        )

    if not curve_records:
        return

    try:
        async with AsyncDBSessionManager() as db:
            db.market_data.add_all(curve_records)
            await db.commit()
        logging.info(
            f"Flushed {len(curve_records)} curve(s) to MarketDataCurve before stream publish"
        )
    except Exception as e:
        logging.error(f"Failed to flush curves before publish: {e}")
        await audit_logger.aerror(
            EventType.DB_ERROR,
            f"Failed to flush curves before publish: {e}",
            payload={"error": str(e), "curve_count": len(curve_records)},
        )


# Async: awaits AsyncSession.commit for the FULL snapshot row.
async def persist_full_snapshot(market_tick_data):
    """Periodic FULL snapshot of the local market state → MarketDataSnapshots."""
    snapshot = MarketDataSnapshot(
        event_id=global_event_id,
        snapshot_type=SnapshotType.FULL.value,
        snapshot_time=datetime.now(timezone.utc),
        payload=market_tick_data,
    )
    try:
        async with AsyncDBSessionManager() as db:
            db.session.add(snapshot)
            await db.commit()
        logging.info(f"Saved FULL market data snapshot (event_id={global_event_id})")
        await audit_logger.ainfo(
            EventType.SNAPSHOT_GENERATED,
            "FULL market data snapshot persisted",
            payload={"event_id": global_event_id, "instruments": list(market_tick_data.keys())},
        )
    except Exception as e:
        logging.error(f"Failed to persist market data snapshot: {e}")
        await audit_logger.aerror(
            EventType.DB_ERROR,
            f"Failed to persist market data snapshot: {e}",
            payload={"error": str(e)},
        )


async def _maybe_persist_full_snapshot() -> None:
    """Write the in-memory book once per interval. A read of GET /snapshot is not a snapshot."""
    global _last_full_snapshot_at
    now = time.monotonic()
    if now - _last_full_snapshot_at < FULL_SNAPSHOT_INTERVAL_SECONDS:
        return
    with data_lock:
        snapshot = dict(market_tick_data_state)
    _last_full_snapshot_at = now
    await persist_full_snapshot(snapshot)


# Async task: awaits the curve commit and asyncio.sleep. Neither blocks the event loop.
async def market_worker():
    interval_ms = env_int("TICK_INTERVAL_MS", 100)
    sleep_seconds = interval_ms / 1000.0

    while True:
        new_ticks = generate_market_tick()
        update_snapshot(new_ticks)
        await persist_curves(new_ticks)
        publish_tick_to_stream(new_ticks)
        db_queue.put_nowait(new_ticks)
        await _maybe_persist_full_snapshot()
        await asyncio.sleep(sleep_seconds)


def symbols() -> dict[str, list[str]]:
    """Return tradeable symbols grouped by asset class.

    Derived from the live in-memory snapshot — not the historical spot table.
    Querying MarketDataSpotPrice.all() grows without bound and exhausted the
    SQLAlchemy pool (blocking trade-generation OPEN intents).
    """
    with data_lock:
        snapshot = dict(market_tick_data_state)

    grouped_symbols: dict[str, list[str]] = {}
    for tick in snapshot.values():
        asset_class = tick.get("asset_type")
        symbol = tick.get("symbol")
        if not isinstance(asset_class, str) or not isinstance(symbol, str):
            continue
        if not asset_class or not symbol:
            continue
        bucket = grouped_symbols.setdefault(asset_class, [])
        if symbol not in bucket:
            bucket.append(symbol)

    logging.info(f"Grouped symbols by asset class: {grouped_symbols}")
    return grouped_symbols


# Async task: awaits the spot-batch handoff, then AsyncSession.commit.
async def db_worker():
    """Batch only spots. Curves are committed in persist_curves before publish."""
    buffer = []
    logging.info("DB worker started")
    while True:
        try:
            new_ticks = await db_queue.get()
            try:
                for _, data in new_ticks.items():
                    if "curve_type" in data:
                        continue

                    symbol = data.get("symbol")
                    asset_type = data.get("asset_type")
                    if not symbol or not asset_type:
                        logging.warning(
                            "Skipping spot persist: missing symbol/asset_type in tick %s",
                            data.get("event_id"),
                        )
                        continue

                    record = MarketDataSpotPrice(
                        event_id=data.get("event_id"),
                        symbol=symbol,
                        asset_class=asset_type,
                        source="GENERATED",
                        event_time=datetime.now(timezone.utc),
                        raw_payload=data,
                    )

                    if asset_type == AssetClass.EQUITY.value:
                        record.bid = to_decimal(data.get("bid"))
                        record.ask = to_decimal(data.get("ask"))
                        record.last = to_decimal(data.get("last"))
                    elif asset_type == AssetClass.FX.value:
                        record.spot = to_decimal(data.get("spot"))
                    elif asset_type == AssetClass.BOND.value:
                        record.last = to_decimal(data.get("yield"))
                    elif asset_type == AssetClass.OPTION.value:
                        record.spot = to_decimal(data.get("spot"))
                        # volatility siedzi w raw_payload; kolumna spot/last nie ma pola vol
                    elif asset_type == AssetClass.BENCHMARK.value:
                        record.spot = to_decimal(data.get("spot"))
                        record.last = to_decimal(data.get("last"))
                    elif asset_type == AssetClass.IRS.value:
                        # Contract params live in raw_payload; persist fixed_rate as last for visibility.
                        record.last = to_decimal(data.get("fixed_rate"))

                    buffer.append(record)

                if len(buffer) >= batch_size or (db_queue.empty() and len(buffer) > 0):
                    try:
                        batch_count = len(buffer)
                        async with AsyncDBSessionManager() as db:
                            db.market_data.add_all(buffer)
                            await db.commit()
                        logging.info(f"Saved {batch_count} spot market data records to DB")
                        buffer.clear()
                        await audit_logger.ainfo(
                            EventType.DB_CREATE,
                            f"Market data batch saved: {batch_count} records",
                            payload={"record_count": batch_count},
                        )
                    except Exception as e:
                        logging.error(f"Error occurred while saving market data: {e}")
                        await audit_logger.aerror(
                            EventType.DB_ERROR,
                            f"Failed to save market data batch: {e}",
                            payload={"error": str(e), "batch_size": len(buffer)},
                        )
                        buffer.clear()

            except Exception as e:
                logging.error(f"Error occurred while processing market data: {e}")
                buffer.clear()
            finally:
                db_queue.task_done()
        except Exception as e:
            logging.error(f"Error in DB worker: {e}")


def health_view():
    with data_lock:
        subscriber_count = len(subscribers)
    return {**health_stats, "active_subscribers": subscriber_count}


async def snapshot_view() -> dict[str, dict[str, Any]]:
    """In-memory read. The periodic FULL row is what SNAPSHOT_GENERATED records."""
    with data_lock:
        return dict(market_tick_data_state)


def subscribe():
    client_queue = asyncio.Queue()
    subscriber = {"id": str(uuid.uuid4())[:8], "queue": client_queue}
    with data_lock:
        subscribers.append(subscriber)
        subscriber_count = len(subscribers)
    logging.info(
        f"Client {subscriber['id']} connected to stream. "
        f"Active subscribers: {subscriber_count}"
    )
    return subscriber


def unsubscribe(subscriber):
    with data_lock:
        if subscriber in subscribers:
            subscribers.remove(subscriber)
        subscriber_count = len(subscribers)
    logging.info(
        f"Client {subscriber['id']} disconnected from stream. "
        f"Active subscribers: {subscriber_count}"
    )
    return subscriber_count


async def note_subscriber_connected(subscriber) -> None:
    with data_lock:
        subscriber_count = len(subscribers)
    await audit_logger.ainfo(
        EventType.STREAM_CONNECTED,
        f"Client {subscriber['id']} connected to stream",
        entity_type=EntityType.MARKET_DATA.value,
        entity_id=subscriber["id"],
        payload={"active_subscribers": subscriber_count},
    )


async def note_subscriber_disconnected(subscriber, subscriber_count: int) -> None:
    await audit_logger.ainfo(
        EventType.STREAM_DISCONNECTED,
        f"Client {subscriber['id']} disconnected from stream",
        entity_type=EntityType.MARKET_DATA.value,
        entity_id=subscriber["id"],
        payload={"active_subscribers": subscriber_count},
    )


# Async generator: awaits asyncio.Queue.get, which suspends this task and holds no thread.
async def iter_subscriber(subscriber):
    try:
        while True:
            message = await subscriber["queue"].get()
            if message is None:
                break
            yield message
    finally:
        subscriber_count = unsubscribe(subscriber)
        await note_subscriber_disconnected(subscriber, subscriber_count)
