import asyncio
import datetime
import logging
import random
import uuid
from dataclasses import dataclass, replace
from decimal import Decimal

from sqlalchemy import func, select

from shared.trading_shared.http_errors import ApiError
from shared.trading_shared.db import AsyncDBSessionManager
from shared.trading_shared.enums import ActionType, AssetClass, TradeSide, TradeSource, TradeStatus
from shared.trading_shared.models import Trade
from shared.trading_shared.money import MONEY_Q, PRICE_Q, json_number, quantize, to_decimal

from .config import generator_config
from .http import (
    _BOOKS_URL,
    _INTEGRATION_SNAPSHOT_URL,
    _INTEGRATION_SYMBOLS_URL,
    _SNAPSHOT_URL,
    _SYMBOLS_URL,
    fetch_json_once,
    forward_supplied_trade_action,
    send_to_trade_action_service,
)
from .lifecycle import record_generated

_SEND_FAILED = "Failed to send trade intention to trade-action-service"
_BATCH_SEND_FAILED = "Failed to send trade intentions to trade-action-service"


def _wire(value: Decimal | None, quantum: Decimal | None = None):
    if value is None:
        return None
    number = value if quantum is None else quantize(value, quantum)
    return json_number(number)


@dataclass(frozen=True)
class CloseIntention:
    client_request_id: str
    trade_id: str
    close_price: Decimal
    symbol: str | None
    close_reason: str
    action_type: str = ActionType.CLOSE_TRADE.value

    def to_payload(self) -> dict:
        return {
            "action_type": self.action_type,
            "client_request_id": self.client_request_id,
            "trade_id": self.trade_id,
            "close_price": _wire(self.close_price, MONEY_Q),
            "symbol": self.symbol,
            "close_reason": self.close_reason,
        }


@dataclass(frozen=True)
class OpenIntention:
    client_request_id: str
    book_id: object
    asset_class: str | None
    symbol: str | None
    side: str
    quantity: Decimal
    trade_price: Decimal
    currency: str
    action_type: str = ActionType.OPEN_TRADE.value
    market_data_provider: str | None = None
    reference_price: Decimal | None = None
    reference_price_timestamp: str | None = None
    source: str | None = None
    contract_multiplier: Decimal | None = None
    underlying_symbol: str | None = None
    notional: Decimal | None = None
    fixed_rate: Decimal | None = None
    maturity_years: Decimal | None = None
    payments_per_year: int | None = None
    direction: str | None = None
    spot: Decimal | None = None
    strike: Decimal | None = None
    volatility: Decimal | None = None
    option_right_type: str | None = None
    option_type: str | None = None
    option_price: Decimal | None = None

    def to_payload(self) -> dict:
        payload = {
            "action_type": self.action_type,
            "client_request_id": self.client_request_id,
            "book_id": self.book_id,
            "asset_class": self.asset_class,
            "symbol": self.symbol,
            "side": self.side,
            "quantity": _wire(self.quantity),
            "trade_price": _wire(self.trade_price, MONEY_Q),
            "currency": self.currency,
        }
        optional = {
            "market_data_provider": self.market_data_provider,
            "reference_price": _wire(self.reference_price, PRICE_Q),
            "reference_price_timestamp": self.reference_price_timestamp,
            "source": self.source,
            "contract_multiplier": _wire(self.contract_multiplier),
            "underlying_symbol": self.underlying_symbol,
            "notional": _wire(self.notional),
            "fixed_rate": _wire(self.fixed_rate),
            "maturity_years": _wire(self.maturity_years),
            "payments_per_year": self.payments_per_year,
            "direction": self.direction,
            "spot": _wire(self.spot),
            "strike": _wire(self.strike),
            "volatility": _wire(self.volatility),
            "option_right_type": self.option_right_type,
            "option_type": self.option_type,
            "option_price": _wire(self.option_price),
        }
        for key, value in optional.items():
            if value is not None:
                payload[key] = value
        return payload


Intention = OpenIntention | CloseIntention


def generate_open_or_close_trade():
    return random.choices(
        [ActionType.OPEN_TRADE.value, ActionType.CLOSE_TRADE.value],
        weights=[
            generator_config["open_weight_pct"],
            generator_config["close_weight_pct"],
        ],
    )[0]


def _close_source():
    if generator_config.get("use_provider_data"):
        return TradeSource.TRADING_TICKET.value
    return None


async def generate_and_send_to_trade_action_service_batch(count=None, *, wake_on_stop: bool = False):
    """Build up to `count` intentions, then one batch POST after the DB session is closed.

    Callers hold the generation lock. Close candidates come from one SQL read,
    so the same trade is not chosen twice. Rolls that cannot be closed become
    opens, and the books/symbols/snapshot fetch runs once for those opens.
    """
    if count is None:
        count = generator_config["batch_size"]

    actions = [generate_open_or_close_trade() for _ in range(count)]
    close_slots = sum(action == ActionType.CLOSE_TRADE.value for action in actions)
    closes = await _select_closes(close_slots, _close_source()) if close_slots else []
    intentions: list[Intention] = [_close_intention(row) for row in closes]

    open_slots = count - len(closes)
    if open_slots:
        open_context = await _fetch_open_market_context()
        if open_context is not None:
            for _ in range(open_slots):
                intention = _open_intention_from_context(*open_context)
                if intention:
                    intentions.append(intention)

    if not intentions:
        logging.info("Couldn't generate any intentions for batch.")
        return None

    payloads = [item.to_payload() for item in intentions]
    if not await send_to_trade_action_service(payloads, wake_on_stop=wake_on_stop):
        raise ApiError(502, _BATCH_SEND_FAILED, intentions=payloads)

    record_generated(len(payloads))
    return payloads


async def generate_and_send_to_trade_action_service(payload=None, *, wake_on_stop: bool = False):
    """Send one intention. Callers hold the generation lock.

    The counter moves only after trade-action accepts the POST. A failed send
    raises 502 and keeps the original `client_request_id` on the error.
    """
    if payload is not None:
        if not isinstance(payload, dict) or not payload:
            raise ValueError("Payload must be a JSON object")
        result = await forward_supplied_trade_action(payload)
        record_generated(1)
        logging.info(
            "[Trade Generation] Forwarded supplied intention %s.",
            payload.get("client_request_id"),
        )
        return result if result is not None else payload

    intention = await generate_random_intention()
    if not intention:
        logging.info("No intention generated.")
        return None

    payload = intention.to_payload()
    if not await send_to_trade_action_service(payload, wake_on_stop=wake_on_stop):
        raise ApiError(502, _SEND_FAILED, intention=payload)

    record_generated(1)
    logging.info("[Trade Generation] Generated %s.", intention)
    return payload


def generate_request_id():
    return f"req-{datetime.datetime.now().strftime('%Y%m%d')}-{uuid.uuid4()}"


IRS_OPEN_FIELDS = (
    "notional",
    "fixed_rate",
    "maturity_years",
    "payments_per_year",
    "direction",
)
IRS_REQUIRED_FIELDS = ("notional", "fixed_rate", "maturity_years", "direction")
OPTION_OPEN_FIELDS = (
    "spot",
    "strike",
    "volatility",
    "maturity_years",
    "option_right_type",
    "option_type",
    "option_price",
)


def _tick_for_symbol(snapshot, symbol, asset_class):
    if not isinstance(snapshot, dict):
        return None
    for tick in snapshot.values():
        if not isinstance(tick, dict):
            continue
        if tick.get("symbol") == symbol and tick.get("asset_type") == asset_class:
            return tick
    return None


def _decimal_fields(tick, fields):
    copied = {}
    for key in fields:
        raw = tick.get(key)
        if raw is None:
            continue
        if key in ("direction", "option_right_type", "option_type"):
            copied[key] = raw
            continue
        if key == "payments_per_year":
            try:
                copied[key] = int(raw)
            except (TypeError, ValueError):
                continue
            continue
        parsed = to_decimal(raw)
        if parsed is not None:
            copied[key] = parsed
    return copied


def _enrich_open_intention(intention: OpenIntention, asset_class, tick) -> OpenIntention:
    """Copy contract params from the live market-data tick onto an OPEN intent.

    IRS/OPTION pricing reads these from trade.metadata_payload — a generic
    equity-style OPEN (qty + random price) leaves them empty and gets skipped.
    """
    if not tick:
        return intention
    if asset_class == AssetClass.IRS.value:
        updates = _decimal_fields(tick, IRS_OPEN_FIELDS)
        if tick.get("currency"):
            updates["currency"] = tick["currency"]
        updates["trade_price"] = Decimal(0)
        return replace(intention, **updates)
    if asset_class == AssetClass.OPTION.value:
        updates = _decimal_fields(tick, OPTION_OPEN_FIELDS)
        if tick.get("currency"):
            updates["currency"] = tick["currency"]
        return replace(intention, **updates)
    return intention


async def generate_random_intention():
    action = generate_open_or_close_trade()
    logging.info("Generated action: %s == %s", action, ActionType.CLOSE_TRADE.value)

    if action == ActionType.CLOSE_TRADE.value:
        # Provider mode only unwinds trades the ticket opened. Simulator
        # mode still picks any active trade.
        closes = await _select_closes(1, _close_source())
        if closes:
            return _close_intention(closes[0])
        logging.info("No active trades found. Defaulting to opening a new trade.")
        action = ActionType.OPEN_TRADE.value

    if action == ActionType.OPEN_TRADE.value:
        return await _open_intention_from_http()

    return None


async def _select_closes(limit, source):
    """One short read of `limit` distinct active trades. The session is closed
    before the caller builds payloads or calls trade-action.

    `ORDER BY random()` scans the active set in Postgres and returns only
    `limit` rows, so older trades stay eligible and Python never holds the book.
    """
    if limit < 1:
        return []
    logging.info("Checking for active trades to close (source=%s)...", source or "any")
    statement = select(Trade.trade_id, Trade.trade_price, Trade.symbol).where(
        Trade.status == TradeStatus.ACTIVE.value
    )
    if source:
        statement = statement.where(Trade.source == source)
    statement = statement.order_by(func.random()).limit(limit)
    async with AsyncDBSessionManager() as db:
        result = await db.session.execute(statement)
        selected = [
            (row.trade_id, row.trade_price, row.symbol) for row in result.all()
        ]
    if selected:
        logging.info("Selected %s active trade(s) to close.", len(selected))
    return selected


def _close_intention(row) -> CloseIntention:
    trade_id, trade_price, symbol = row
    base = to_decimal(trade_price) or Decimal(0)
    factor = Decimal(str(random.uniform(0.98, 1.02)))
    intention = CloseIntention(
        client_request_id=generate_request_id(),
        trade_id=str(trade_id),
        close_price=quantize(base * factor, MONEY_Q),
        symbol=symbol,
        close_reason="RANDOM_TRADE_OUT",
    )
    logging.info("Success! Generated %s", intention)
    return intention


async def _fetch_open_market_context():
    """Fetch books, symbols, and snapshot together. Returns a tuple or None."""
    use_provider = bool(generator_config.get("use_provider_data"))
    symbols_url = _INTEGRATION_SYMBOLS_URL if use_provider else _SYMBOLS_URL
    snapshot_url = _INTEGRATION_SNAPSHOT_URL if use_provider else _SNAPSHOT_URL
    source_name = (
        "market-data-service-integration" if use_provider else "market-data-service"
    )
    logging.info(
        "ASKING BOOKS-SERVICE for available books and %s for symbols...",
        source_name,
    )
    try:
        books_response, symbols_response, snapshot = await asyncio.gather(
            fetch_json_once(_BOOKS_URL),
            fetch_json_once(symbols_url),
            fetch_json_once(snapshot_url),
        )
    except Exception as e:
        logging.error("Failed to fetch OPEN market context: %s", e, exc_info=True)
        return None

    books_data = books_response.get("books", []) if books_response else []
    symbols_data = symbols_response if symbols_response else {}
    if use_provider:
        snapshot = snapshot.get("snapshot") if isinstance(snapshot, dict) else []
        if not isinstance(snapshot, list):
            snapshot = []
    logging.info(
        f"Fetched {len(books_data)} books and {len(symbols_data)} asset classes."
    )
    return books_data, symbols_data, snapshot, use_provider


async def _open_intention_from_http():
    context = await _fetch_open_market_context()
    if context is None:
        return None
    return _open_intention_from_context(*context)


def _quote_price(quote) -> Decimal | None:
    """Last traded price, or bid/ask when the provider did not send last."""
    last = to_decimal(quote.get("last"))
    if last is not None:
        return last
    bid = to_decimal(quote.get("bid"))
    ask = to_decimal(quote.get("ask"))
    if bid is not None and ask is not None:
        return (bid + ask) / 2
    if bid is not None:
        return bid
    if ask is not None:
        return ask
    return None


def _reference_timestamp(quote):
    raw = quote.get("provider_timestamp") or quote.get("received_at")
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    else:
        parsed = parsed.astimezone(datetime.timezone.utc)
    return parsed.strftime("%Y-%m-%dT%H:%M:%SZ")


def _open_from_provider_quote(book, book_asset_class, lookup_class, symbols_data, quotes):
    """OPEN priced off a persisted integration quote.

    OPTION and IRS quotes do not carry strike, volatility, or swap terms, so
    those books are skipped the same way a missing simulator tick is.
    """
    if lookup_class in (AssetClass.OPTION.value, AssetClass.IRS.value):
        logging.error(
            "Operation aborted: provider mode has no contract params for %s.",
            lookup_class,
        )
        return None

    available_symbols = symbols_data.get(lookup_class, [])
    if not available_symbols and lookup_class != book_asset_class:
        available_symbols = symbols_data.get(book_asset_class, [])
    if not available_symbols:
        logging.error(
            f"Operation aborted: Market Data has no symbols for asset class {book_asset_class}."
        )
        return None

    symbol_set = {str(symbol).upper() for symbol in available_symbols}
    matching = [
        quote
        for quote in quotes
        if isinstance(quote, dict)
        and str(quote.get("asset_class") or "").upper() == lookup_class
        and str(quote.get("symbol") or "").upper() in symbol_set
    ]
    if not matching:
        logging.error(
            "Operation aborted: no provider quote for asset class %s.",
            lookup_class,
        )
        return None

    quote = random.choice(matching)
    price = _quote_price(quote)
    timestamp = _reference_timestamp(quote)
    provider = quote.get("provider")
    if price is None or price <= 0 or not timestamp or not provider:
        logging.error(
            "Operation aborted: provider quote for %s is missing price, provider, or timestamp.",
            quote.get("symbol"),
        )
        return None

    side = random.choice([TradeSide.BUY.value, TradeSide.SELL.value])
    multiplier = None
    underlying = None
    if lookup_class == AssetClass.FUTURES.value:
        raw = quote.get("raw_payload") if isinstance(quote.get("raw_payload"), dict) else {}
        multiplier = to_decimal(raw.get("contract_multiplier"))
        if multiplier is None or multiplier <= 0:
            logging.error(
                "Operation aborted: futures quote %s has no contract_multiplier.",
                quote.get("symbol"),
            )
            return None
        underlying = raw.get("underlying_symbol")

    intention = OpenIntention(
        client_request_id=generate_request_id(),
        book_id=book.get("book_id"),
        asset_class=book_asset_class,
        symbol=quote.get("symbol"),
        side=side,
        quantity=Decimal(
            random.randint(generator_config["qty_min"], generator_config["qty_max"])
        ),
        trade_price=quantize(price, MONEY_Q),
        currency=quote.get("currency") or "USD",
        market_data_provider=provider,
        reference_price=quantize(price, PRICE_Q),
        reference_price_timestamp=timestamp,
        source="GENERATED",
        contract_multiplier=multiplier,
        underlying_symbol=underlying,
    )
    logging.info("Success! Generated %s", intention)
    return intention


def _open_intention_from_context(books_data, symbols_data, snapshot, use_provider=False):
    if not books_data:
        logging.error(
            "Operation aborted: API returned 0 books. Ensure books are created!"
        )
        return None

    book = random.choice(books_data)
    book_asset_class = book.get("expected_asset_class")
    logging.info(
        f"Fetched book {book.get('book_id')} with asset class {book_asset_class}."
    )

    # Books may use legacy/alias names (e.g. EUROPEAN_OPTION) while
    # market-data catalogs under AssetClass enum values (OPTION).
    _ASSET_CLASS_ALIASES = {
        "EUROPEAN_OPTION": AssetClass.OPTION.value,
        "EUROPEAN_OPTIONS": AssetClass.OPTION.value,
    }
    lookup_class = _ASSET_CLASS_ALIASES.get(
        book_asset_class, book_asset_class
    )
    if use_provider:
        return _open_from_provider_quote(
            book,
            book_asset_class,
            lookup_class,
            symbols_data,
            snapshot if isinstance(snapshot, list) else [],
        )

    available_symbols = symbols_data.get(lookup_class, [])
    if not available_symbols and lookup_class != book_asset_class:
        available_symbols = symbols_data.get(book_asset_class, [])

    if not available_symbols:
        logging.error(
            f"Operation aborted: Market Data has no symbols for asset class {book_asset_class}."
        )
        return None

    symbol = random.choice(available_symbols)
    logging.info(f"Generated symbol: {symbol}")

    sampled = Decimal(
        str(random.uniform(generator_config["price_min"], generator_config["price_max"]))
    )
    intention = OpenIntention(
        client_request_id=generate_request_id(),
        book_id=book.get("book_id"),
        asset_class=book_asset_class,
        symbol=symbol,
        side=random.choice([TradeSide.BUY.value, TradeSide.SELL.value]),
        quantity=Decimal(
            random.randint(generator_config["qty_min"], generator_config["qty_max"])
        ),
        trade_price=quantize(sampled, MONEY_Q),
        currency="USD",
    )
    tick = _tick_for_symbol(snapshot, symbol, lookup_class)
    intention = _enrich_open_intention(intention, lookup_class, tick)
    if lookup_class == AssetClass.IRS.value:
        missing = [key for key in IRS_REQUIRED_FIELDS if getattr(intention, key) is None]
        if missing:
            logging.error(
                f"Operation aborted: IRS tick missing {missing} for {symbol}."
            )
            return None
    logging.info("Success! Generated %s", intention)
    return intention
