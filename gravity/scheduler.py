"""Pure, clock-injectable gravity scheduler.

The scheduler decides, per intent, whether the latest value of a topic is
worth sending *now*.  It performs no I/O and never reads the wall clock
unless the caller lets it: pass ``now`` explicitly (or inject a ``clock``
callable at construction) and every decision is deterministic, which is
what the tests and the benchmark rely on.

Semantics (binding contract):

- ``change_pct = |value - last| / max(|last|, 1e-9) * 100``; the first
  send for an intent is always reason ``"initial"``.
- Gravity score ``= priority * max(change_pct / min_change_pct,
  age / max_staleness_s)`` where ``age`` is seconds since the last send.
  When ``min_change_pct == 0`` the change term is ``inf`` if the value
  changed at all, else ``0`` (zero means "any change matters").
- An update is *due* when ``change_pct >= min_change_pct`` (any change at
  all when ``min_change_pct == 0``) **or** ``age >= max_staleness_s``.
- A due update is *sent* only if the rate budget allows it: at least
  ``60 / max_rate_per_min`` seconds must have passed since the last send.
- If due but budget-blocked, the intent is marked pending (coalescing):
  intermediate values are dropped and, once the budget opens, the latest
  value is sent once with reason ``"budget"`` if it was delayed past its
  due time.  If the value drifts back inside the budget before the
  window opens, the pending mark clears -- sending would be waste.
- Reason is ``"change"`` when the change threshold triggered the send and
  ``"staleness"`` when the staleness deadline did.  If both hold at the
  same evaluation the deadline is reported (``"staleness"``), since the
  deadline has a known hit time while the change may have happened at
  any point since the last send.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Mapping, Optional, Tuple, Union

from .intent import Intent

__all__ = ["Decision", "SendDecision", "Scheduler", "GravityScheduler"]

_EPS = 1e-9

Reason = str  # "initial" | "change" | "staleness" | "budget"


@dataclass(frozen=True)
class Decision:
    """Outcome of evaluating one intent against one value."""

    intent_id: str
    topic: str
    value: float
    should_send: bool
    reason: Optional[Reason]
    gravity_score: float
    change_pct: float
    age_s: float
    due: bool
    budget_blocked: bool
    now: float

    @property
    def send(self) -> bool:
        """Alias for :attr:`should_send`."""
        return self.should_send

    @property
    def score(self) -> float:
        """Alias for :attr:`gravity_score`."""
        return self.gravity_score

    @property
    def age(self) -> float:
        """Alias for :attr:`age_s`."""
        return self.age_s


# Friendlier alias; same class.
SendDecision = Decision


@dataclass
class _State:
    intent: Intent
    last_value: Optional[float] = None
    last_sent_at: Optional[float] = None
    pending_since: Optional[float] = None
    pending_reason: Optional[Reason] = None


def _validate_value(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"value must be a number, got {value!r}")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"value must be finite, got {value!r}")
    return number


class Scheduler:
    """Tracks last-sent state per intent and decides when to send.

    ``clock`` is a zero-argument callable returning seconds (any epoch);
    it is only consulted when ``evaluate``/``peek`` are called without an
    explicit ``now``.  Defaults to :func:`time.monotonic`.

    One scheduler instance is one namespace of intent ids -- the server
    keeps one per connection so identical ids on different connections
    never collide.
    """

    def __init__(self, clock: Optional[Callable[[], float]] = None) -> None:
        self._clock = clock if clock is not None else time.monotonic
        self._states: Dict[str, _State] = {}

    # -- registration ---------------------------------------------------

    def register(self, intent: Intent) -> Intent:
        """Register (or re-declare) an intent, resetting its send state.

        Re-registering an existing id starts fresh: the next send is
        ``"initial"`` again.
        """
        if not isinstance(intent, Intent):
            raise ValueError(f"intent must be an Intent, got {intent!r}")
        self._states[intent.intent_id] = _State(intent=intent)
        return intent

    # ``declare`` reads better at protocol call sites.
    declare = register

    def withdraw(self, intent_id: str) -> bool:
        """Forget an intent.  Returns True if it was registered."""
        return self._states.pop(intent_id, None) is not None

    remove = withdraw

    def get(self, intent_id: str) -> Optional[Intent]:
        state = self._states.get(intent_id)
        return state.intent if state is not None else None

    def intents(self) -> List[Intent]:
        return [state.intent for state in self._states.values()]

    def __contains__(self, intent_id: object) -> bool:
        return intent_id in self._states

    def __len__(self) -> int:
        return len(self._states)

    # -- pure helpers -----------------------------------------------------

    @staticmethod
    def change_pct(value: float, last: float) -> float:
        """Percentage change of ``value`` relative to ``last``."""
        return abs(value - last) / max(abs(last), 1e-9) * 100.0

    @staticmethod
    def gravity_score(
        intent: Intent, change_pct: float, age_s: float, changed: bool
    ) -> float:
        if intent.min_change_pct == 0:
            change_term = math.inf if changed else 0.0
        else:
            change_term = change_pct / intent.min_change_pct
        age_term = age_s / intent.max_staleness_s
        return intent.priority * max(change_term, age_term)

    # -- evaluation -------------------------------------------------------

    def _resolve(self, intent: Union[Intent, str]) -> _State:
        if isinstance(intent, Intent):
            state = self._states.get(intent.intent_id)
            if state is None:
                state = _State(intent=intent)
                self._states[intent.intent_id] = state
            elif state.intent != intent:
                # Same id, new budgets: adopt them, keep send history.
                # (Explicit register()/declare() is the resetting path.)
                state.intent = intent
            return state
        state = self._states.get(intent)  # type: ignore[arg-type]
        if state is None:
            raise KeyError(f"unknown intent_id: {intent!r}")
        return state

    def _decide(self, state: _State, value: float, now: float) -> Decision:
        intent = state.intent

        if state.last_sent_at is None or state.last_value is None:
            # First send is always "initial"; no budget has been spent.
            return Decision(
                intent_id=intent.intent_id,
                topic=intent.topic,
                value=value,
                should_send=True,
                reason="initial",
                gravity_score=math.inf,
                change_pct=math.inf,
                age_s=math.inf,
                due=True,
                budget_blocked=False,
                now=now,
            )

        age = now - state.last_sent_at
        changed = value != state.last_value
        pct = self.change_pct(value, state.last_value)
        score = self.gravity_score(intent, pct, age, changed)

        if intent.min_change_pct == 0:
            due_change = changed
        else:
            due_change = pct >= intent.min_change_pct
        due_staleness = age >= intent.max_staleness_s
        due = due_change or due_staleness

        budget_allows = age >= intent.min_interval_s - _EPS
        budget_blocked = due and not budget_allows

        reason: Optional[Reason] = None
        should_send = False
        if due and budget_allows:
            should_send = True
            if (
                state.pending_since is not None
                and now > state.pending_since + _EPS
            ):
                # It became due earlier and waited for the budget window.
                reason = "budget"
            elif due_staleness:
                reason = "staleness"
            else:
                reason = "change"

        return Decision(
            intent_id=intent.intent_id,
            topic=intent.topic,
            value=value,
            should_send=should_send,
            reason=reason,
            gravity_score=score,
            change_pct=pct,
            age_s=age,
            due=due,
            budget_blocked=budget_blocked,
            now=now,
        )

    def peek(
        self,
        intent: Union[Intent, str],
        value: float,
        now: Optional[float] = None,
    ) -> Decision:
        """Decide without mutating state (no send/pending recorded)."""
        state = self._resolve(intent)
        moment = self._clock() if now is None else float(now)
        return self._decide(state, _validate_value(value), moment)

    def evaluate(
        self,
        intent: Union[Intent, str],
        value: float,
        now: Optional[float] = None,
    ) -> Decision:
        """Decide and record the outcome.

        If the decision is to send, the value/time become the new
        last-sent baseline.  If due but budget-blocked, the intent is
        marked pending from the first blocked evaluation (coalescing);
        if it stops being due, the pending mark clears.
        """
        state = self._resolve(intent)
        moment = self._clock() if now is None else float(now)
        number = _validate_value(value)
        decision = self._decide(state, number, moment)

        if decision.should_send:
            state.last_value = number
            state.last_sent_at = moment
            state.pending_since = None
            state.pending_reason = None
        elif decision.budget_blocked:
            if state.pending_since is None:
                state.pending_since = moment
                # Remember what made it due first (informational; a
                # delayed send reports "budget" per the contract).
                age = moment - (state.last_sent_at or moment)
                state.pending_reason = (
                    "staleness" if age >= state.intent.max_staleness_s else "change"
                )
        elif not decision.due:
            state.pending_since = None
            state.pending_reason = None
        return decision

    def evaluate_all(
        self,
        values: Mapping[str, float],
        now: Optional[float] = None,
    ) -> List[Tuple[Intent, Decision]]:
        """Evaluate every registered intent whose topic has a value.

        Returns ``(intent, decision)`` pairs in registration order,
        including non-send decisions so callers can inspect scores.
        """
        moment = self._clock() if now is None else float(now)
        results: List[Tuple[Intent, Decision]] = []
        for state in list(self._states.values()):
            if state.intent.topic in values:
                decision = self.evaluate(
                    state.intent, values[state.intent.topic], now=moment
                )
                results.append((state.intent, decision))
        return results

    def record_send(
        self, intent_id: str, value: float, now: Optional[float] = None
    ) -> None:
        """Manually set the last-sent baseline (e.g. after an out-of-band
        send).  Raises :class:`KeyError` for an unknown intent."""
        state = self._states.get(intent_id)
        if state is None:
            raise KeyError(f"unknown intent_id: {intent_id!r}")
        state.last_value = _validate_value(value)
        state.last_sent_at = self._clock() if now is None else float(now)
        state.pending_since = None
        state.pending_reason = None

    def pending_since(self, intent_id: str) -> Optional[float]:
        """When the intent first became due-but-blocked, if it is."""
        state = self._states.get(intent_id)
        return state.pending_since if state is not None else None

    def last_sent(self, intent_id: str) -> Optional[Tuple[float, float]]:
        """``(value, sent_at)`` of the last send, or None if never sent."""
        state = self._states.get(intent_id)
        if state is None or state.last_sent_at is None or state.last_value is None:
            return None
        return (state.last_value, state.last_sent_at)


# Descriptive alias; same class.
GravityScheduler = Scheduler
