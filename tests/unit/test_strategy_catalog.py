import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import domain.strategies as strategies
from api.schemas import CatalogResponse
from domain.strategies.base import FLAT, LONG, WAIT, BaseStrategy, catalog_entries, registered_types
from domain.strategies.bollinger_reversion import BollingerParams
from domain.strategies.donchian_breakout import DonchianParams
from domain.strategies.ema_cross import EmaParams
from domain.strategies.rsi_reversion import RsiParams
from domain.strategies.sma_cross import SmaParams

EXPECTED = {
    "bollinger_reversion",
    "donchian_breakout",
    "ema_cross",
    "rsi_reversion",
    "sma_cross",
}


def test_registry_contains_exactly_the_five_strategies():
    assert set(registered_types()) == EXPECTED
    assert strategies.SmaCross.strategy_type == "sma_cross"


def test_the_base_class_itself_is_not_registered_or_constructable():
    with pytest.raises(TypeError):
        BaseStrategy(SmaParams())


def test_a_repeated_strategy_type_is_rejected():
    with pytest.raises(ValueError, match="already registered"):

        class Again(BaseStrategy):
            strategy_type = "sma_cross"
            description = "duplicate"
            params_model = SmaParams

            def bind(self, engine) -> None:
                return None

            def signal(self, close, reading) -> tuple[bool, bool]:
                return False, False


def test_valid_params_build_a_strategy_and_bad_params_do_not():
    strategy = BaseStrategy.create("sma_cross", {"fast_window": 2, "slow_window": 3})
    assert strategy.strategy_type == "sma_cross"

    with pytest.raises(ValidationError):
        BaseStrategy.create("sma_cross", {"fast_window": 0})
    with pytest.raises(ValidationError):
        BaseStrategy.create("sma_cross", {"fast_window": "nope"})
    with pytest.raises(ValidationError):
        BaseStrategy.create("sma_cross", {"fast_window": 20, "slow_window": 10})
    with pytest.raises(ValidationError):
        BaseStrategy.create("ema_cross", {"fast_span": 26, "slow_span": 12})
    with pytest.raises(ValidationError):
        BaseStrategy.create("rsi_reversion", {"oversold": 80, "overbought": 30})
    with pytest.raises(ValidationError):
        BaseStrategy.create("donchian_breakout", {"window": 0})
    with pytest.raises(ValidationError):
        BaseStrategy.create("bollinger_reversion", {"window": 1, "k": 0})
    with pytest.raises(ValueError, match="Unknown strategy type"):
        BaseStrategy.create("missing", {})


def test_on_close_waits_until_the_slow_average_is_ready():
    strategy = BaseStrategy.create("sma_cross", {"fast_window": 2, "slow_window": 3})
    assert strategy.on_close(1) == WAIT
    assert strategy.machine.state.value == WAIT
    assert strategy.on_close(2) == WAIT
    assert strategy.on_close(3) == LONG


def test_crossover_follows_the_current_candle_and_breakout_holds():
    sma = BaseStrategy.create("sma_cross", {"fast_window": 2, "slow_window": 3})
    assert [sma.on_close(price) for price in (5, 5, 5)] == [WAIT, WAIT, FLAT]
    rising = BaseStrategy.create("sma_cross", {"fast_window": 2, "slow_window": 3})
    assert [rising.on_close(price) for price in (1, 2, 3, 2, 1)] == [
        WAIT,
        WAIT,
        LONG,
        LONG,
        FLAT,
    ]

    donchian = BaseStrategy.create("donchian_breakout", {"window": 2})
    assert [donchian.on_close(price) for price in (1, 2, 4, 3, 1)] == [
        WAIT,
        WAIT,
        LONG,
        LONG,
        FLAT,
    ]


def test_catalog_lists_five_json_schemas():
    body = CatalogResponse.model_validate({"strategies": catalog_entries()}).model_dump()
    assert [item["type"] for item in body["strategies"]] == sorted(EXPECTED)
    schemas = {item["type"]: item["parameters"] for item in body["strategies"]}
    assert set(schemas["sma_cross"]["properties"]) == set(SmaParams.model_fields)
    assert set(schemas["ema_cross"]["properties"]) == set(EmaParams.model_fields)
    assert set(schemas["rsi_reversion"]["properties"]) == set(RsiParams.model_fields)
    assert set(schemas["donchian_breakout"]["properties"]) == set(DonchianParams.model_fields)
    assert set(schemas["bollinger_reversion"]["properties"]) == set(BollingerParams.model_fields)
    assert schemas["sma_cross"]["properties"]["fast_window"]["default"] == 10


@pytest.mark.parametrize(
    ("strategy_type", "params", "warmup"),
    [
        ("sma_cross", {"fast_window": 2, "slow_window": 3}, 3),
        ("ema_cross", {"fast_span": 2, "slow_span": 3}, 3),
        ("rsi_reversion", {"period": 2}, 3),
        ("donchian_breakout", {"window": 2}, 3),
        ("bollinger_reversion", {"window": 2}, 2),
    ],
)
def test_warmup_and_bar_indexes_are_reported(strategy_type, params, warmup):
    strategy = BaseStrategy.create(strategy_type, params)
    assert strategy.warmup_bars == warmup
    steps = [strategy.advance(100 + index) for index in range(warmup)]
    assert [step.bar_index for step in steps] == list(range(warmup))
    assert all(step.transition.current_state.value == WAIT for step in steps[:-1])
    assert steps[-1].transition.current_state.value != WAIT
    assert strategy.bars_processed == warmup
    assert strategy.last_step is steps[-1]
