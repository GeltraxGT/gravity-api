"""Contract tests for Slice C: SPEC.md + static web demo.

Stdlib only. These tests pin the deliverables named in CONTRACT.md:
files exist, no external resources, required element ids/labels, and
the required SPEC sections.
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "SPEC.md"
WEB = ROOT / "web"
INDEX = WEB / "index.html"
CSS = WEB / "gravity.css"
JS = WEB / "gravity.js"
ROOT_INDEX = ROOT / "index.html"

EXTERNAL_URL = re.compile(r"(?:https?:)?//[^\s\"'<>)]+", re.IGNORECASE)


def read(path):
    return path.read_text(encoding="utf-8")


class TestFilesExist(unittest.TestCase):
    def test_spec_exists(self):
        self.assertTrue(SPEC.is_file(), "SPEC.md missing")

    def test_web_files_exist(self):
        for path in (INDEX, CSS, JS):
            self.assertTrue(path.is_file(), f"{path.relative_to(ROOT)} missing")
            self.assertGreater(path.stat().st_size, 0, f"{path} is empty")

    def test_root_redirect_exists_and_points_to_web(self):
        self.assertTrue(ROOT_INDEX.is_file(), "root index.html missing")
        self.assertIn("web/", read(ROOT_INDEX))


class TestNoExternalResources(unittest.TestCase):
    def test_no_external_urls_in_web(self):
        for path in (INDEX, CSS, JS):
            text = read(path)
            self.assertIsNone(
                EXTERNAL_URL.search(text),
                f"external URL found in {path.relative_to(ROOT)}",
            )

    def test_no_external_resource_tags(self):
        html = read(INDEX)
        # Only local relative assets may be referenced.
        for attr in re.findall(r'(?:src|href)\s*=\s*"([^"]+)"', html):
            self.assertFalse(
                attr.startswith(("http:", "https:", "//")) or (attr.startswith("data:") and attr != "data:,"),
                f"non-local resource reference: {attr}",
            )
        self.assertIn('href="gravity.css"', html)
        self.assertIn('src="gravity.js"', html)

    def test_no_css_imports_or_remote_fonts(self):
        css = read(CSS)
        self.assertNotIn("@import", css)
        self.assertNotIn("url(", css)


class TestDemoContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.html = read(INDEX)
        cls.css = read(CSS)
        cls.js = read(JS)

    def test_required_element_ids(self):
        required_ids = [
            "simulation-label",
            "loading",
            "stage-wrap",
            "stage",
            "max-rate",
            "min-change",
            "max-staleness",
            "max-rate-value",
            "min-change-value",
            "max-staleness-value",
            "pause-button",
            "reset-button",
            "burst-button",
            "elapsed",
            "counters",
            "count-gravity",
            "count-polling",
            "count-push",
            "count-initial",
            "count-change",
            "count-staleness",
            "count-budget",
            "topic-list",
        ]
        for element_id in required_ids:
            self.assertIn(f'id="{element_id}"', self.html,
                          f"missing element id: {element_id}")

    def test_budget_sliders_labelled(self):
        for control, field in [
            ("max-rate", "max_rate_per_min"),
            ("min-change", "min_change_pct"),
            ("max-staleness", "max_staleness_s"),
        ]:
            self.assertIn(f'<label for="{control}">', self.html)
            self.assertIn(field, self.html)
            self.assertRegex(
                self.html,
                rf'<input type="range" id="{control}"',
            )

    def test_honest_simulation_label(self):
        self.assertIn("Simulation", self.html)
        self.assertIn("not connected to a live Gravity server", self.html)
        self.assertIn("SIMULATION", self.js)

    def test_loading_state_present_and_cleared_by_js(self):
        self.assertIn('id="loading"', self.html)
        self.assertIn("Loading simulation", self.html)
        self.assertIn("loading.hidden", self.js)

    def test_counters_compare_three_strategies(self):
        for label in ("Gravity", "Polling", "Naive push"):
            self.assertIn(label, self.html)
        for counter in ("counts.gravity", "counts.polling", "counts.push"):
            self.assertIn(counter, self.js)

    def test_scheduler_semantics_in_js(self):
        # Gravity score, thresholds, rate budget, coalescing, reasons.
        for token in (
            "minChangePct",
            "maxStalenessS",
            "maxRatePerMin",
            "60 / budget.maxRatePerMin",
            "dueSince",
            '"initial"',
            '"change"',
            '"staleness"',
            '"budget"',
        ):
            self.assertIn(token, self.js, f"missing scheduler token: {token}")

    def test_orbits_reflect_budget(self):
        self.assertIn("orbitRadius", self.js)
        self.assertIn("orbitSpeed", self.js)
        self.assertIn("tightnessScore", self.js)

    def test_accessibility_hooks(self):
        # Canvas is focusable with an accessible name; pause is a toggle
        # button; keyboard handling exists; reduced motion honoured.
        self.assertIn('tabindex="0"', self.html)
        self.assertIn("aria-label", self.html)
        self.assertIn('aria-pressed', self.html)
        self.assertIn("keydown", self.js)
        self.assertIn("prefers-reduced-motion", self.js)
        self.assertIn("prefers-reduced-motion", self.css)
        self.assertIn(":focus-visible", self.css)


class TestSpecContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spec = read(SPEC)

    def test_not_an_ietf_document(self):
        self.assertIn("not an IETF document", self.spec)

    def test_required_sections(self):
        sections = [
            "Abstract",
            "Terminology",
            "Intent Model",
            "Wire Format",
            "Scheduler Algorithm",
            "Security Considerations",
            "Honest Limits",
            "Future Work",
        ]
        for section in sections:
            self.assertRegex(
                self.spec,
                rf"(?m)^##\s+.*{re.escape(section)}",
                f"missing SPEC section: {section}",
            )

    def test_wire_format_messages_documented(self):
        for message in ('"declare"', '"withdraw"', '"ping"',
                        '"declared"', '"update"', '"pong"', '"error"'):
            self.assertIn(message, self.spec)

    def test_intent_fields_documented(self):
        for field in ("intent_id", "topic", "max_rate_per_min",
                      "min_change_pct", "max_staleness_s", "priority"):
            self.assertIn(field, self.spec)

    def test_scheduler_algorithm_documented(self):
        for token in ("gravity score", "change_pct", "coalesc",
                      "60 / max_rate_per_min", "`initial`", "`change`",
                      "`staleness`", "`budget`"):
            self.assertIn(token, self.spec.lower(),
                          f"missing scheduler detail: {token}")

    def test_honest_limits_named(self):
        lowered = self.spec.lower()
        for limit in ("single server", "numeric", "no auth", "no tls",
                      "toy workloads", "simulation"):
            self.assertIn(limit, lowered, f"honest limit not stated: {limit}")


if __name__ == "__main__":
    unittest.main()
