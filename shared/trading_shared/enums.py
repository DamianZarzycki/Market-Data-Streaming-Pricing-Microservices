from enum import StrEnum

class TradeSide(StrEnum):
    BUY = "BUY"
    SELL = "SELL"

class TradeStatus(StrEnum):
    ACTIVE = "ACTIVE"
    CLOSED = "CLOSED"
    CANCELLED = "CANCELLED"

class ActionType(StrEnum):
    OPEN_TRADE = "OPEN_TRADE"
    CLOSE_TRADE = "CLOSE_TRADE"

class TradeSource(StrEnum):
    GENERATED = "GENERATED"
    TRADING_TICKET = "TRADING_TICKET"

class CurveType(StrEnum):
    YIELD_CURVE = "YIELD_CURVE"
    FX_FORWARD_CURVE = "FX_FORWARD_CURVE"
    DISCOUNT_CURVE = "DISCOUNT_CURVE"


# Written by market-data-service onto simulated yield curves so pricing can
# prefer a real FRED/ECB row over the generator when both exist.
SIMULATED_PROVIDER = "SIMULATED"

class SnapshotType(StrEnum):
    FULL = "FULL"
    SPOT = "SPOT"
    CURVE = "CURVE"

class EventType(StrEnum):
    DB_CREATE = "DB_CREATE"
    DB_UPDATE = "DB_UPDATE"
    DB_DELETE = "DB_DELETE"
    DB_CLOSE = "DB_CLOSE"
    DB_REJECT = "DB_REJECT"
    DB_ERROR = "DB_ERROR"
    STREAM_CONNECTED = "STREAM_CONNECTED"
    STREAM_DISCONNECTED = "STREAM_DISCONNECTED"
    STREAM_RECONNECTED = "STREAM_RECONNECTED"
    SNAPSHOT_GENERATED = "SNAPSHOT_GENERATED"
    WORKER_STARTED = "WORKER_STARTED"
    WORKER_STOPPED = "WORKER_STOPPED"
    FETCH_SUCCESS = "FETCH_SUCCESS"
    FETCH_ERROR = "FETCH_ERROR"

class EntityType(StrEnum):
    TRADE = "TRADE"
    BOOK = "BOOK"
    VALUATION = "VALUATION"
    MARKET_DATA = "MARKET_DATA"

class Severity(StrEnum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"

class AssetClass(StrEnum):
    EQUITY = "EQUITY"
    BOND = "BOND"
    FX = "FX"
    OPTION = "OPTION"
    IRS = "IRS"
    FUTURES = "FUTURES"
    COMMODITY = "COMMODITY"
    BENCHMARK = "BENCHMARK"

class IRSDirection(StrEnum):
    PAY_FIXED_RECEIVE_FLOAT = "PAY_FIXED_RECEIVE_FLOAT"
    RECEIVE_FIXED_PAY_FLOAT = "RECEIVE_FIXED_PAY_FLOAT"

class OptionType(StrEnum):
    EUROPEAN = "EUROPEAN"

class OptionRightType(StrEnum):
    CALL = "CALL"
    PUT = "PUT"

class ServiceStatus(StrEnum):
    UP = "UP"
    DOWN = "DOWN"

class ConnectionStatus(StrEnum):
    CONNECTED = "CONNECTED"
    DISCONNECTED = "DISCONNECTED"
    RECONNECTING = "RECONNECTING"
