"""Benchmark tests: determinism, message savings, error bounds."""

import json
import tempfile
import unittest
from pathlib import Path

from bench import benchmark as bench


def strategies(report, workload):
    return {s["name"]: s for s in report["workloads"][workload]["strategies"]}


class BenchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = bench.run_benchmark()

    def test_deterministic_same_seed(self):
        again = bench.run_benchmark()
        self.assertEqual(self.report, again)
        # Byte-identical JSON, as written to results.json.
        self.assertEqual(
            json.dumps(self.report, indent=2, sort_keys=True),
            json.dumps(again, indent=2, sort_keys=True),
        )

    def test_different_seed_differs(self):
        other = bench.run_benchmark(seed=bench.DEFAULT_SEED + 1)
        self.assertNotEqual(
            strategies(self.report, "random-walk")["gravity-balanced"],
            strategies(other, "random-walk")["gravity-balanced"],
        )

    def test_main_writes_results_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "results.json"
            self.assertEqual(bench.main(["--out", str(out)]), 0)
            written = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(written, self.report)

    def test_all_workloads_and_strategies_present(self):
        self.assertEqual(set(self.report["workloads"]),
                         {"random-walk", "bursty", "step"})
        for workload in self.report["workloads"].values():
            kinds = [s["kind"] for s in workload["strategies"]]
            self.assertEqual(kinds.count("polling"), len(bench.POLL_INTERVALS_S))
            self.assertEqual(kinds.count("push"), 1)
            self.assertEqual(kinds.count("gravity"), len(bench.GRAVITY_BUDGETS))

    def test_gravity_sends_fewer_messages_than_naive_push_on_bursty(self):
        bursty = strategies(self.report, "bursty")
        naive = bursty["naive-push"]
        for name, _, _, _ in bench.GRAVITY_BUDGETS:
            gravity = bursty[name]
            self.assertLess(gravity["messages"], naive["messages"], name)
            self.assertLess(gravity["bytes"], naive["bytes"], name)
            # Not a marginal win: even the tightest budget cuts >90%.
            self.assertLess(gravity["messages"], naive["messages"] // 10, name)

    def test_gravity_error_bounds_on_bursty(self):
        bursty = strategies(self.report, "bursty")
        # Tighter budget => smaller mean error, monotonically.
        means = [bursty[name]["mean_abs_error"]
                 for name, _, _, _ in bench.GRAVITY_BUDGETS]
        self.assertEqual(means, sorted(means))
        # The tight intent (0.1% change / 5 s staleness / 60 per min)
        # keeps mean error well under half a percent of the ~100 value.
        self.assertLess(bursty["gravity-tight"]["mean_pct_error"], 0.5)
        self.assertLess(bursty["gravity-tight"]["max_pct_error"], 5.0)
        # Naive push is exact by construction (it sends every change).
        self.assertEqual(bursty["naive-push"]["max_abs_error"], 0.0)

    def test_staleness_deadline_respected_when_budget_allows(self):
        # gravity-tight: max_staleness 5 s, min interval 1 s, so no gap
        # between updates may exceed the staleness deadline (+ one tick).
        for index, (name, generator) in enumerate(bench.WORKLOADS.items()):
            series = generator(bench.DEFAULT_SEED + index,
                               bench.DEFAULT_DURATION_S, bench.DEFAULT_TICK_S)
            result = bench.simulate_gravity(series, *bench.GRAVITY_BUDGETS[0])
            gaps = [b - a for a, b in zip(result.update_times,
                                          result.update_times[1:])]
            self.assertLessEqual(max(gaps), 5.0 + bench.DEFAULT_TICK_S, name)
            self.assertEqual(result.reasons.get("initial"), 1)

    def test_rate_budget_never_exceeded(self):
        # No two gravity updates closer than 60/max_rate_per_min seconds.
        for index, (name, generator) in enumerate(bench.WORKLOADS.items()):
            series = generator(bench.DEFAULT_SEED + index,
                               bench.DEFAULT_DURATION_S, bench.DEFAULT_TICK_S)
            for budget in bench.GRAVITY_BUDGETS:
                result = bench.simulate_gravity(series, *budget)
                min_interval = 60.0 / budget[1]
                gaps = [b - a for a, b in zip(result.update_times,
                                              result.update_times[1:])]
                self.assertTrue(
                    all(g >= min_interval - 1e-9 for g in gaps),
                    f"{name}/{budget[0]} violated its rate budget",
                )

    def test_step_workload_gravity_catches_jumps(self):
        # Balanced budget: 5 s min interval, jumps >=40 s apart, so every
        # jump is delivered on the tick it happens -> zero value error,
        # unlike 30 s polling which sits on a stale value after a jump.
        step = strategies(self.report, "step")
        self.assertEqual(step["gravity-balanced"]["max_abs_error"], 0.0)
        self.assertGreater(step["poll-30s"]["max_abs_error"], 5.0)
        self.assertLess(step["gravity-balanced"]["messages"],
                        step["poll-1s"]["messages"])

    def test_polling_message_counts_match_intervals(self):
        walk = strategies(self.report, "random-walk")
        # 300 s at 1 s intervals: 301 polls x (request + response).
        self.assertEqual(walk["poll-1s"]["updates"], 301)
        self.assertEqual(walk["poll-1s"]["messages"], 602)
        self.assertEqual(walk["poll-30s"]["updates"], 11)


if __name__ == "__main__":
    unittest.main()
