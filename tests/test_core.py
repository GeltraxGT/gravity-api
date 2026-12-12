"""Deterministic tests for Intent validation and the pure Scheduler.

All scheduler tests drive time explicitly (``now=...`` or an injected
fake clock); nothing here sleeps or reads the wall clock.
"""

import math
import unittest

from gravity import GravityScheduler, Intent, Scheduler
from gravity.intent import Intent as IntentDirect
from gravity.scheduler import Decision


def make_intent(**overrides):
    fields = dict(
        intent_id="i1",
        topic="temp",
        max_rate_per_min=60.0,  # min interval: 1s
        min_change_pct=5.0,
        max_staleness_s=30.0,
        priority=1.0,
    )
    fields.update(overrides)
    return Intent(**fields)


class IntentValidationTests(unittest.TestCase):
    def test_valid_intent_coerces_numbers_to_float(self):
        intent = make_intent(max_rate_per_min=60, priority=2)
        self.assertEqual(intent.max_rate_per_min, 60.0)
        self.assertIsInstance(intent.max_rate_per_min, float)
        self.assertEqual(intent.priority, 2.0)
        self.assertEqual(intent.min_interval_s, 1.0)

    def test_priority_defaults_to_one(self):
        intent = Intent("i", "t", 10, 1, 10)
        self.assertEqual(intent.priority, 1.0)

    def test_min_change_pct_zero_is_allowed(self):
        self.assertEqual(make_intent(min_change_pct=0).min_change_pct, 0.0)

    def test_invalid_budgets_raise_value_error(self):
        bad = [
            dict(max_rate_per_min=0),
            dict(max_rate_per_min=-1),
            dict(min_change_pct=-0.1),
            dict(max_staleness_s=0),
            dict(max_staleness_s=-5),
            dict(priority=0),
            dict(priority=-2),
            dict(max_rate_per_min=math.inf),
            dict(max_staleness_s=math.nan),
            dict(min_change_pct="5"),
            dict(priority=True),
            dict(max_rate_per_min=None),
        ]
        for overrides in bad:
            with self.subTest(overrides=overrides):
                with self.assertRaises(ValueError):
                    make_intent(**overrides)

    def test_invalid_labels_raise_value_error(self):
        for overrides in (
            dict(intent_id=""),
            dict(intent_id="   "),
            dict(intent_id=7),
            dict(topic=""),
            dict(topic=None),
        ):
            with self.subTest(overrides=overrides):
                with self.assertRaises(ValueError):
                    make_intent(**overrides)

    def test_intent_is_immutable(self):
        intent = make_intent()
        with self.assertRaises(Exception):
            intent.topic = "other"  # frozen dataclass

    def test_from_dict_round_trip_and_defaults(self):
        wire = {
            "type": "declare",
            "intent_id": "a",
            "topic": "price",
            "max_rate_per_min": 120,
            "min_change_pct": 0.5,
            "max_staleness_s": 10,
            "unknown_future_field": True,
        }
        intent = Intent.from_dict(wire)
        self.assertEqual(intent.priority, 1.0)
        self.assertEqual(Intent.from_dict(intent.to_dict()), intent)

    def test_from_dict_missing_field_raises(self):
        with self.assertRaises(ValueError):
            Intent.from_dict({"intent_id": "a", "topic": "t"})

    def test_package_exports(self):
        self.assertIs(Intent, IntentDirect)
        self.assertIs(GravityScheduler, Scheduler)


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        self.scheduler = Scheduler()
        self.intent = make_intent()
        self.scheduler.register(self.intent)

    def test_first_send_is_always_initial(self):
        decision = self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        self.assertTrue(decision.should_send)
        self.assertEqual(decision.reason, "initial")
        self.assertEqual(decision.value, 100.0)
        self.assertEqual(self.scheduler.last_sent("i1"), (100.0, 0.0))

    def test_small_change_within_budget_is_not_sent(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        # +2% < 5% threshold, age 10s < 30s staleness: not due.
        decision = self.scheduler.evaluate(self.intent, 102.0, now=10.0)
        self.assertFalse(decision.should_send)
        self.assertFalse(decision.due)
        self.assertIsNone(decision.reason)
        self.assertAlmostEqual(decision.change_pct, 2.0)

    def test_change_threshold_sends_with_change_reason(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        decision = self.scheduler.evaluate(self.intent, 106.0, now=2.0)
        self.assertTrue(decision.should_send)
        self.assertEqual(decision.reason, "change")

    def test_exactly_at_change_threshold_sends(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        decision = self.scheduler.evaluate(self.intent, 105.0, now=2.0)
        self.assertTrue(decision.should_send)
        self.assertEqual(decision.reason, "change")

    def test_staleness_deadline_sends_even_if_unchanged(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        decision = self.scheduler.evaluate(self.intent, 100.0, now=30.0)
        self.assertTrue(decision.should_send)
        self.assertEqual(decision.reason, "staleness")

    def test_before_staleness_deadline_no_send(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        decision = self.scheduler.evaluate(self.intent, 100.0, now=29.9)
        self.assertFalse(decision.should_send)

    def test_change_pct_uses_last_sent_not_last_seen(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        # Each step is +3% vs previous seen value but cumulative vs the
        # last *sent* value crosses 5% at 106.
        self.assertFalse(self.scheduler.evaluate(self.intent, 103.0, now=2.0).should_send)
        decision = self.scheduler.evaluate(self.intent, 106.0, now=4.0)
        self.assertTrue(decision.should_send)
        self.assertAlmostEqual(decision.change_pct, 6.0)

    def test_change_pct_near_zero_last_value(self):
        self.assertAlmostEqual(Scheduler.change_pct(1e-9, 0.0), 100.0)
        self.assertEqual(Scheduler.change_pct(0.0, 0.0), 0.0)

    def test_negative_values_use_absolute_change(self):
        self.scheduler.evaluate(self.intent, -100.0, now=0.0)
        decision = self.scheduler.evaluate(self.intent, -90.0, now=2.0)
        self.assertTrue(decision.should_send)
        self.assertAlmostEqual(decision.change_pct, 10.0)

    def test_rate_budget_blocks_and_coalesces_to_latest(self):
        # max_rate 60/min -> min interval 1s.
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        blocked = self.scheduler.evaluate(self.intent, 120.0, now=0.2)
        self.assertFalse(blocked.should_send)
        self.assertTrue(blocked.due)
        self.assertTrue(blocked.budget_blocked)
        self.assertEqual(self.scheduler.pending_since("i1"), 0.2)

        # More movement while blocked: still one pending slot, latest wins.
        still = self.scheduler.evaluate(self.intent, 130.0, now=0.6)
        self.assertFalse(still.should_send)
        self.assertEqual(self.scheduler.pending_since("i1"), 0.2)

        sent = self.scheduler.evaluate(self.intent, 131.0, now=1.0)
        self.assertTrue(sent.should_send)
        self.assertEqual(sent.value, 131.0)
        self.assertEqual(sent.reason, "budget")
        self.assertIsNone(self.scheduler.pending_since("i1"))
        self.assertEqual(self.scheduler.last_sent("i1"), (131.0, 1.0))

    def test_budget_opens_exactly_at_min_interval(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        self.assertFalse(self.scheduler.evaluate(self.intent, 120.0, now=0.999).should_send)
        self.assertTrue(self.scheduler.evaluate(self.intent, 120.0, now=1.0).should_send)

    def test_due_exactly_when_budget_open_is_not_budget_reason(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        decision = self.scheduler.evaluate(self.intent, 120.0, now=1.0)
        self.assertEqual(decision.reason, "change")

    def test_pending_clears_if_value_drifts_back(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        self.scheduler.evaluate(self.intent, 120.0, now=0.2)  # blocked
        back = self.scheduler.evaluate(self.intent, 101.0, now=0.5)
        self.assertFalse(back.due)
        self.assertIsNone(self.scheduler.pending_since("i1"))
        # Budget opens but nothing is due any more: no wasteful send.
        decision = self.scheduler.evaluate(self.intent, 101.0, now=1.0)
        self.assertFalse(decision.should_send)

    def test_staleness_blocked_by_budget_reports_budget(self):
        intent = make_intent(
            intent_id="slow", max_rate_per_min=6.0, max_staleness_s=5.0
        )  # min interval 10s > staleness 5s
        self.scheduler.register(intent)
        self.scheduler.evaluate(intent, 50.0, now=0.0)
        blocked = self.scheduler.evaluate(intent, 50.0, now=5.0)
        self.assertTrue(blocked.budget_blocked)
        sent = self.scheduler.evaluate(intent, 50.0, now=10.0)
        self.assertTrue(sent.should_send)
        self.assertEqual(sent.reason, "budget")

    def test_min_change_zero_means_any_change(self):
        intent = make_intent(intent_id="any", min_change_pct=0.0)
        self.scheduler.register(intent)
        self.scheduler.evaluate(intent, 100.0, now=0.0)
        unchanged = self.scheduler.evaluate(intent, 100.0, now=2.0)
        self.assertFalse(unchanged.should_send)
        self.assertEqual(unchanged.gravity_score, 2.0 / 30.0)
        changed = self.scheduler.evaluate(intent, 100.001, now=3.0)
        self.assertTrue(changed.should_send)
        self.assertEqual(changed.reason, "change")
        self.assertTrue(math.isinf(changed.gravity_score))

    def test_gravity_score_formula_and_priority(self):
        intent = make_intent(priority=2.0)
        scheduler = Scheduler()
        scheduler.register(intent)
        scheduler.evaluate(intent, 100.0, now=0.0)
        # change 10% / 5% = 2; age 15/30 = 0.5; score = 2 * max = 4.
        decision = scheduler.peek(intent, 110.0, now=15.0)
        self.assertAlmostEqual(decision.gravity_score, 4.0)
        # Age term dominates when the value barely moved.
        decision = scheduler.peek(intent, 101.0, now=24.0)
        self.assertAlmostEqual(decision.gravity_score, 2.0 * 0.8)

    def test_peek_does_not_mutate_state(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        peeked = self.scheduler.peek(self.intent, 200.0, now=0.2)
        self.assertTrue(peeked.budget_blocked)
        self.assertIsNone(self.scheduler.pending_since("i1"))
        self.assertEqual(self.scheduler.last_sent("i1"), (100.0, 0.0))
        # A real evaluate at the same instant still sees the block.
        self.assertTrue(
            self.scheduler.evaluate(self.intent, 200.0, now=0.2).budget_blocked
        )

    def test_injected_clock_is_used_without_now(self):
        clock = [1000.0]
        scheduler = Scheduler(clock=lambda: clock[0])
        scheduler.register(self.intent)
        self.assertEqual(
            scheduler.evaluate(self.intent, 100.0).reason, "initial"
        )
        clock[0] += 31.0
        decision = scheduler.evaluate(self.intent, 100.0)
        self.assertEqual(decision.reason, "staleness")

    def test_evaluate_by_id_and_unknown_id(self):
        self.scheduler.evaluate("i1", 100.0, now=0.0)
        with self.assertRaises(KeyError):
            self.scheduler.evaluate("nope", 1.0, now=0.0)

    def test_evaluate_auto_registers_intent_object(self):
        scheduler = Scheduler()
        decision = scheduler.evaluate(self.intent, 42.0, now=0.0)
        self.assertEqual(decision.reason, "initial")
        self.assertIn("i1", scheduler)

    def test_redeclare_resets_to_initial(self):
        self.scheduler.evaluate(self.intent, 100.0, now=0.0)
        self.scheduler.register(make_intent(min_change_pct=50.0))
        decision = self.scheduler.evaluate("i1", 100.0, now=0.1)
        self.assertEqual(decision.reason, "initial")

    def test_withdraw_forgets_intent(self):
        self.assertTrue(self.scheduler.withdraw("i1"))
        self.assertFalse(self.scheduler.withdraw("i1"))
        self.assertEqual(len(self.scheduler), 0)

    def test_evaluate_all_only_topics_with_values(self):
        other = make_intent(intent_id="i2", topic="humidity")
        self.scheduler.register(other)
        results = self.scheduler.evaluate_all({"temp": 100.0}, now=0.0)
        self.assertEqual([i.intent_id for i, _ in results], ["i1"])
        self.assertIsInstance(results[0][1], Decision)
        self.assertTrue(results[0][1].should_send)

    def test_invalid_value_rejected(self):
        for bad in ("100", None, True, math.inf, math.nan):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    self.scheduler.evaluate(self.intent, bad, now=0.0)

    def test_record_send_sets_baseline(self):
        self.scheduler.record_send("i1", 100.0, now=0.0)
        decision = self.scheduler.evaluate(self.intent, 102.0, now=2.0)
        self.assertFalse(decision.should_send)
        with self.assertRaises(KeyError):
            self.scheduler.record_send("nope", 1.0, now=0.0)


if __name__ == "__main__":
    unittest.main()
