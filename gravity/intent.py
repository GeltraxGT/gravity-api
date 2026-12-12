"""Intent model for the Gravity API.

An intent is a client's declaration of what it cares about and how fresh
that data needs to be.  Instead of polling, the client states a topic plus
a freshness budget (rate cap, minimum meaningful change, maximum
staleness) and the server only sends an update when the budget says the
update is worth it.

Stdlib only, Python 3.10 compatible.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Mapping

__all__ = ["Intent"]


def _validate_label(name: str, value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string, got {value!r}")
    return value


def _validate_number(name: str, value: Any) -> float:
    # bool is a subclass of int; True/False are never valid budgets.
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number, got {value!r}")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite, got {value!r}")
    return number


@dataclass(frozen=True)
class Intent:
    """A single declared interest in a numeric topic.

    Fields mirror the wire protocol exactly:

    - ``intent_id``: client-chosen identifier, unique per connection.
    - ``topic``: name of the numeric topic being watched.
    - ``max_rate_per_min``: hard cap on updates per minute (> 0).  The
      scheduler enforces a minimum interval of ``60 / max_rate_per_min``
      seconds between sends.
    - ``min_change_pct``: minimum percentage change from the last sent
      value that is worth an update (>= 0).  Zero means *any* change.
    - ``max_staleness_s``: longest the client will go without an update,
      in seconds (> 0); hitting it forces a send even if nothing changed.
    - ``priority``: weight in the gravity score (> 0, default 1).

    Instances are immutable and hashable; invalid budgets raise
    :class:`ValueError` at construction time.
    """

    intent_id: str
    topic: str
    max_rate_per_min: float
    min_change_pct: float
    max_staleness_s: float
    priority: float = 1.0

    def __post_init__(self) -> None:
        _validate_label("intent_id", self.intent_id)
        _validate_label("topic", self.topic)

        rate = _validate_number("max_rate_per_min", self.max_rate_per_min)
        if rate <= 0:
            raise ValueError(
                f"max_rate_per_min must be > 0, got {self.max_rate_per_min!r}"
            )
        object.__setattr__(self, "max_rate_per_min", rate)

        min_change = _validate_number("min_change_pct", self.min_change_pct)
        if min_change < 0:
            raise ValueError(
                f"min_change_pct must be >= 0, got {self.min_change_pct!r}"
            )
        object.__setattr__(self, "min_change_pct", min_change)

        staleness = _validate_number("max_staleness_s", self.max_staleness_s)
        if staleness <= 0:
            raise ValueError(
                f"max_staleness_s must be > 0, got {self.max_staleness_s!r}"
            )
        object.__setattr__(self, "max_staleness_s", staleness)

        priority = _validate_number("priority", self.priority)
        if priority <= 0:
            raise ValueError(f"priority must be > 0, got {self.priority!r}")
        object.__setattr__(self, "priority", priority)

    @property
    def min_interval_s(self) -> float:
        """Minimum seconds between sends implied by the rate budget."""
        return 60.0 / self.max_rate_per_min

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "Intent":
        """Build an intent from a decoded wire ``declare`` message.

        Unknown keys are ignored (forward compatibility); missing required
        keys and invalid values raise :class:`ValueError`.
        """
        if not isinstance(data, Mapping):
            raise ValueError(f"intent must be an object, got {data!r}")
        required = (
            "intent_id",
            "topic",
            "max_rate_per_min",
            "min_change_pct",
            "max_staleness_s",
        )
        missing = [key for key in required if key not in data]
        if missing:
            raise ValueError(f"declare missing field(s): {', '.join(missing)}")
        return cls(
            intent_id=data["intent_id"],
            topic=data["topic"],
            max_rate_per_min=data["max_rate_per_min"],
            min_change_pct=data["min_change_pct"],
            max_staleness_s=data["max_staleness_s"],
            priority=data.get("priority", 1.0),
        )

    def to_dict(self) -> dict:
        """Serialise to the wire ``declare`` shape (without ``type``)."""
        return {
            "intent_id": self.intent_id,
            "topic": self.topic,
            "max_rate_per_min": self.max_rate_per_min,
            "min_change_pct": self.min_change_pct,
            "max_staleness_s": self.max_staleness_s,
            "priority": self.priority,
        }
