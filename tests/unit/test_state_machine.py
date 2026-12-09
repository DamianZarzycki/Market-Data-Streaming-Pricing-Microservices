import sys
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[2]
SERVICE = BACKEND / "services" / "strategy-service"
for entry in (str(BACKEND), str(SERVICE)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from domain.state_machine import PositionStateMachine, StrategyState


def test_warmup_and_ready_transitions():
    machine = PositionStateMachine()

    warmup = machine.mark_warming_up()
    assert warmup.current_state is StrategyState.WAIT
    assert warmup.changed is False

    ready = machine.hold(ready=True, reason="hold")
    assert ready.previous_state is StrategyState.WAIT
    assert ready.current_state is StrategyState.FLAT
    assert ready.changed is True

    entered = machine.enter_long(ready=True, reason="entry")
    assert entered.current_state is StrategyState.LONG
    assert machine.exit_to_flat(ready=True, reason="exit").current_state is StrategyState.FLAT
    assert machine.enter_long(ready=True).current_state is StrategyState.LONG
    assert machine.change_count == 4


def test_ready_strategy_can_enter_long_directly_from_wait():
    machine = PositionStateMachine()
    transition = machine.enter_long(ready=True, reason="entry")
    assert transition.previous_state is StrategyState.WAIT
    assert transition.current_state is StrategyState.LONG


def test_holds_and_rejected_transitions_do_not_change_state():
    machine = PositionStateMachine()
    machine.hold(ready=True)

    held = machine.hold(ready=True, reason="hold")
    assert held.changed is False
    assert held.current_state is StrategyState.FLAT

    not_ready = machine.enter_long(ready=False)
    assert not_ready.changed is False
    assert not_ready.reason == "not_ready"

    illegal = machine.step(StrategyState.WAIT)
    assert illegal.changed is False
    assert illegal.current_state is StrategyState.FLAT
    assert illegal.reason == "illegal_transition"
    assert machine.change_count == 1


def test_explicit_warmup_reset_returns_long_to_wait():
    machine = PositionStateMachine()
    machine.enter_long(ready=True)
    reset = machine.mark_warming_up()
    assert reset.previous_state is StrategyState.LONG
    assert reset.current_state is StrategyState.WAIT
    assert reset.changed is True
