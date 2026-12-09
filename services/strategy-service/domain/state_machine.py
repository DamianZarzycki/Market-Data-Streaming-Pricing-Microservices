"""Long-only position states and the transitions a strategy may take between them."""

from dataclasses import dataclass
from enum import StrEnum


class StrategyState(StrEnum):
    """Discrete long-only position a strategy may report."""

    WAIT = "WAIT"
    FLAT = "FLAT"
    LONG = "LONG"


@dataclass(frozen=True, slots=True)
class StateTransition:
    """Immutable record of one step from a previous state to a current state."""

    previous_state: StrategyState
    current_state: StrategyState
    changed: bool
    reason: str | None = None


class PositionStateMachine:
    """Track one long-only strategy without depending on transport or indicators."""

    def __init__(self) -> None:
        """Start in WAIT with no recorded position changes."""
        self._state = StrategyState.WAIT
        self._change_count = 0

    @property
    def state(self) -> StrategyState:
        """Return the machine's current position state."""
        return self._state

    @property
    def change_count(self) -> int:
        """Return how many times the position state has actually changed."""
        return self._change_count

    def step(
        self,
        target_state: StrategyState,
        reason: str | None = None,
    ) -> StateTransition:
        """Move to an allowed target state, or stay put on an illegal transition."""
        allowed = {
            StrategyState.WAIT: {StrategyState.WAIT, StrategyState.FLAT, StrategyState.LONG},
            StrategyState.FLAT: {StrategyState.FLAT, StrategyState.LONG},
            StrategyState.LONG: {StrategyState.LONG, StrategyState.FLAT},
        }
        if target_state not in allowed[self._state]:
            return self._transition(self._state, "illegal_transition")
        return self._transition(target_state, reason)

    def mark_warming_up(self) -> StateTransition:
        """Keep the machine in WAIT while indicators are still warming up."""
        return self._transition(StrategyState.WAIT, "warming_up")

    def enter_long(
        self,
        *,
        ready: bool,
        reason: str | None = None,
    ) -> StateTransition:
        """Enter LONG when ready, otherwise leave the state unchanged."""
        if not ready:
            return self._transition(self._state, "not_ready")
        return self.step(StrategyState.LONG, reason)

    def exit_to_flat(
        self,
        *,
        ready: bool,
        reason: str | None = None,
    ) -> StateTransition:
        """Exit to FLAT when ready, otherwise leave the state unchanged."""
        if not ready:
            return self._transition(self._state, "not_ready")
        return self.step(StrategyState.FLAT, reason)

    def hold(
        self,
        *,
        ready: bool,
        reason: str | None = None,
    ) -> StateTransition:
        """Hold the current position, or leave WAIT for FLAT once indicators are ready."""
        if not ready:
            return self.mark_warming_up()
        target = StrategyState.FLAT if self._state is StrategyState.WAIT else self._state
        return self.step(target, reason)

    def _transition(
        self,
        target_state: StrategyState,
        reason: str | None,
    ) -> StateTransition:
        """Apply a state change when needed and return the resulting transition."""
        previous = self._state
        changed = previous is not target_state
        if changed:
            self._state = target_state
            self._change_count += 1
        return StateTransition(previous, self._state, changed, reason)
