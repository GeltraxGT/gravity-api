"""Deterministic benchmark: polling vs naive push vs gravity intents.

Simulated time, seeded workloads, no wall clock and no network, so two
runs with the same seed produce byte-identical ``results.json``.

Workloads (one numeric topic, ticking every ``tick_s`` for ``duration_s``):

- ``random-walk``: Gaussian steps every tick.
- ``bursty``: long quiet stretches (value barely moves) punctuated by
  bursts of rapid oscillation -- the case where naive push drowns the
  client in updates nobody needs.
- ``step``: piecewise-constant value jumping every ~60 s.

Strategies compared on each workload:

- polling at several fixed intervals (request + response per poll),
- naive push: server sends on every change,
- gravity intents at several freshness budgets, simulated with a
  faithful inline implementation of the CONTRACT.md scheduler
  semantics (this module is self-contained; it does not depend on
  slice A's ``gravity.scheduler``).

Metrics per strategy: wire ``messages`` and ``bytes`` (actual
newline-delimited JSON sizes; polling counts its request too, gravity
counts its one ``declare``), ``updates`` delivered, and the client's
value error vs the true value sampled every tick after any delivery
(mean/max, absolute and percent).

Run: ``python3 -m bench.benchmark`` or ``python3 bench/benchmark.py``
(optional ``--seed``, ``--duration``, ``--out``).
"""

from __future__ import annotations

import argparse
import json
import math
import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

DEFAULT_SEED = 20261212
DEFAULT_DURATION_S = 300.0
DEFAULT_TICK_S = 0.1
TOPIC = "bench.topic"

POLL_INTERVALS_S = (1.0, 5.0, 10.0, 30.0)
# (name, max_rate_per_min, min_change_pct, max_staleness_s)
GRAVITY_BUDGETS = (
    ("gravity-tight", 60.0, 0.1, 5.0),
    ("gravity-balanced", 12.0, 0.5, 15.0),
    ("gravity-frugal", 4.0, 1.0, 30.0),
    ("gravity-minimal", 1.0, 2.0, 60.0),
)

Series = List[Tuple[float, float]]  # (t, true value)


# --------------------------------------------------------------------------
# Workloads
# --------------------------------------------------------------------------

def _ticks(duration_s: float, tick_s: float) -> List[float]:
    n = int(round(duration_s / tick_s))
    return [round(i * tick_s, 10) for i in range(n + 1)]


def random_walk(seed: int, duration_s: float, tick_s: float) -> Series:
    rng = random.Random(seed)
    value = 100.0
    series = []
    for t in _ticks(duration_s, tick_s):
        series.append((t, value))
        value += rng.gauss(0.0, 0.08)
    return series


def bursty(seed: int, duration_s: float, tick_s: float) -> Series:
    rng = random.Random(seed)
    value = 100.0
    series = []
    for t in _ticks(duration_s, tick_s):
        # 12 s burst every 60 s; quiet (near-constant) in between.
        in_burst = (t % 60.0) < 12.0
        series.append((t, value))
        if in_burst:
            value += rng.gauss(0.0, 0.35) + 0.25 * math.sin(t * 6.0)
        else:
            value += rng.gauss(0.0, 0.002)
    return series


def step(seed: int, duration_s: float, tick_s: float) -> Series:
    rng = random.Random(seed)
    value = 100.0
    next_jump = 45.0
    series = []
    for t in _ticks(duration_s, tick_s):
        if t >= next_jump:
            value += rng.choice([-1.0, 1.0]) * rng.uniform(5.0, 15.0)
            next_jump = t + rng.uniform(40.0, 70.0)
        series.append((t, value))
    return series


WORKLOADS = {
    "random-walk": random_walk,
    "bursty": bursty,
    "step": step,
}


# --------------------------------------------------------------------------
# Wire-size accounting (real newline-delimited JSON, as on the wire)
# --------------------------------------------------------------------------

def _wire_bytes(message: dict) -> int:
    return len(json.dumps(message, separators=(",", ":")).encode("utf-8")) + 1


def _update_bytes(intent_id: str, value: float, ts: float, reason: str) -> int:
    return _wire_bytes({
        "type": "update", "intent_id": intent_id, "topic": TOPIC,
        "value": round(value, 6), "ts": ts, "reason": reason,
    })


# --------------------------------------------------------------------------
# Strategies
# --------------------------------------------------------------------------

@dataclass
class Result:
    name: str
    kind: str  # "polling" | "push" | "gravity"
    params: Dict[str, float]
    messages: int = 0
    bytes: int = 0
    updates: int = 0
    mean_abs_error: float = 0.0
    max_abs_error: float = 0.0
    mean_pct_error: float = 0.0
    max_pct_error: float = 0.0
    update_times: List[float] = field(default_factory=list)
    reasons: Dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "kind": self.kind,
            "params": self.params,
            "messages": self.messages,
            "bytes": self.bytes,
            "updates": self.updates,
            "mean_abs_error": round(self.mean_abs_error, 6),
            "max_abs_error": round(self.max_abs_error, 6),
            "mean_pct_error": round(self.mean_pct_error, 6),
            "max_pct_error": round(self.max_pct_error, 6),
            "reasons": dict(sorted(self.reasons.items())),
        }


class _Scorer:
    """Tracks the client's known value and samples error every tick."""

    def __init__(self, result: Result) -> None:
        self.result = result
        self.known = None
        self._abs_sum = 0.0
        self._pct_sum = 0.0
        self._samples = 0

    def deliver(self, t: float, value: float, reason: str, nbytes: int,
                extra_messages: int = 0, extra_bytes: int = 0) -> None:
        r = self.result
        r.updates += 1
        r.messages += 1 + extra_messages
        r.bytes += nbytes + extra_bytes
        r.update_times.append(t)
        r.reasons[reason] = r.reasons.get(reason, 0) + 1
        self.known = value

    def sample(self, true_value: float) -> None:
        # Every strategy delivers at t=0, so `known` is always set here.
        err = abs(self.known - true_value)
        pct = err / max(abs(true_value), 1e-9) * 100.0
        self._abs_sum += err
        self._pct_sum += pct
        self._samples += 1
        self.result.max_abs_error = max(self.result.max_abs_error, err)
        self.result.max_pct_error = max(self.result.max_pct_error, pct)

    def finish(self) -> Result:
        if self._samples:
            self.result.mean_abs_error = self._abs_sum / self._samples
            self.result.mean_pct_error = self._pct_sum / self._samples
        return self.result


def simulate_polling(series: Series, interval_s: float) -> Result:
    result = Result(f"poll-{interval_s:g}s", "polling",
                    {"interval_s": interval_s})
    scorer = _Scorer(result)
    request_bytes = _wire_bytes({"type": "poll", "topic": TOPIC})
    next_poll = 0.0
    for t, value in series:
        if t >= next_poll - 1e-9:
            scorer.deliver(t, value, "poll",
                           _update_bytes("poll", value, t, "poll"),
                           extra_messages=1, extra_bytes=request_bytes)
            next_poll = t + interval_s
        scorer.sample(value)
    return scorer.finish()


def simulate_naive_push(series: Series) -> Result:
    result = Result("naive-push", "push", {})
    scorer = _Scorer(result)
    # One subscribe/declare message up front, like a gravity intent.
    result.messages += 1
    result.bytes += _wire_bytes({"type": "declare", "intent_id": "push",
                                 "topic": TOPIC})
    last = None
    for t, value in series:
        if last is None or value != last:
            reason = "initial" if last is None else "change"
            scorer.deliver(t, value, reason,
                           _update_bytes("push", value, t, reason))
            last = value
        scorer.sample(value)
    return scorer.finish()


def simulate_gravity(series: Series, name: str, max_rate_per_min: float,
                     min_change_pct: float, max_staleness_s: float,
                     priority: float = 1.0) -> Result:
    """Faithful inline simulation of the CONTRACT.md scheduler semantics."""
    result = Result(name, "gravity", {
        "max_rate_per_min": max_rate_per_min,
        "min_change_pct": min_change_pct,
        "max_staleness_s": max_staleness_s,
        "priority": priority,
    })
    scorer = _Scorer(result)
    result.messages += 1
    result.bytes += _wire_bytes({
        "type": "declare", "intent_id": name, "topic": TOPIC,
        "max_rate_per_min": max_rate_per_min,
        "min_change_pct": min_change_pct,
        "max_staleness_s": max_staleness_s,
        "priority": priority,
    })
    min_interval = 60.0 / max_rate_per_min
    last_value = None
    last_sent_t = None
    due_since = None  # when the intent first became due but budget-blocked

    for t, value in series:
        if last_value is None:
            scorer.deliver(t, value, "initial",
                           _update_bytes(name, value, t, "initial"))
            last_value, last_sent_t = value, t
        else:
            change_pct = abs(value - last_value) / max(abs(last_value), 1e-9) * 100.0
            age = t - last_sent_t
            change_due = change_pct >= min_change_pct - 1e-12
            stale_due = age >= max_staleness_s - 1e-9
            if change_due or stale_due:
                if t - last_sent_t >= min_interval - 1e-9:
                    if due_since is not None and due_since < t:
                        reason = "budget"  # coalesced, delayed past due time
                    elif change_due and stale_due:
                        # Whichever threshold is exceeded by more (relative).
                        change_ratio = (math.inf if min_change_pct == 0
                                        else change_pct / min_change_pct)
                        reason = ("change" if change_ratio >= age / max_staleness_s
                                  else "staleness")
                    elif change_due:
                        reason = "change"
                    else:
                        reason = "staleness"
                    scorer.deliver(t, value, reason,
                                   _update_bytes(name, value, t, reason))
                    last_value, last_sent_t = value, t
                    due_since = None
                elif due_since is None:
                    due_since = t  # budget-blocked; coalesce latest value
            else:
                due_since = None  # no longer due; nothing pending
        scorer.sample(value)
    return scorer.finish()


# --------------------------------------------------------------------------
# Runner
# --------------------------------------------------------------------------

def run_benchmark(seed: int = DEFAULT_SEED,
                  duration_s: float = DEFAULT_DURATION_S,
                  tick_s: float = DEFAULT_TICK_S) -> dict:
    workloads: Dict[str, dict] = {}
    for index, (name, generator) in enumerate(WORKLOADS.items()):
        series = generator(seed + index, duration_s, tick_s)
        results = [simulate_polling(series, iv) for iv in POLL_INTERVALS_S]
        results.append(simulate_naive_push(series))
        results.extend(
            simulate_gravity(series, *budget) for budget in GRAVITY_BUDGETS
        )
        workloads[name] = {"strategies": [r.to_dict() for r in results]}
    return {
        "seed": seed,
        "duration_s": duration_s,
        "tick_s": tick_s,
        "topic": TOPIC,
        "notes": (
            "messages/bytes count total wire traffic (polling includes its "
            "request, push/gravity include one declare); error is the "
            "client's known value vs true value sampled every tick."
        ),
        "workloads": workloads,
    }


def format_table(report: dict) -> str:
    lines = [
        f"Gravity benchmark  seed={report['seed']}  "
        f"duration={report['duration_s']:g}s  tick={report['tick_s']:g}s",
    ]
    header = (f"{'strategy':<18} {'messages':>9} {'bytes':>9} {'updates':>8} "
              f"{'mean_err':>9} {'max_err':>9} {'mean_%':>8} {'max_%':>8}")
    for workload, data in report["workloads"].items():
        lines.append("")
        lines.append(f"[{workload}]")
        lines.append(header)
        lines.append("-" * len(header))
        for s in data["strategies"]:
            lines.append(
                f"{s['name']:<18} {s['messages']:>9} {s['bytes']:>9} "
                f"{s['updates']:>8} {s['mean_abs_error']:>9.4f} "
                f"{s['max_abs_error']:>9.4f} {s['mean_pct_error']:>8.4f} "
                f"{s['max_pct_error']:>8.4f}"
            )
    return "\n".join(lines)


def main(argv: Sequence[str] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--duration", type=float, default=DEFAULT_DURATION_S)
    parser.add_argument("--tick", type=float, default=DEFAULT_TICK_S)
    parser.add_argument(
        "--out", type=Path,
        default=Path(__file__).resolve().parent / "results.json",
        help="where to write results JSON (default: bench/results.json)",
    )
    args = parser.parse_args(argv)
    report = run_benchmark(args.seed, args.duration, args.tick)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n",
                        encoding="utf-8")
    print(format_table(report))
    print(f"\nWrote {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
