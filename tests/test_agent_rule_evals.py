"""Tests for the Category (b) agent judgment eval suite (evals/agent_rules/)."""

from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
GRADER_PATH = REPO_ROOT / "evals" / "agent_rules" / "grader.py"


def _load_grader():
    spec = importlib.util.spec_from_file_location("agent_rules_grader", GRADER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


grader = _load_grader()


class TestAgentRuleEvals(unittest.TestCase):
    def test_scenarios_json_matches_registered_graders(self) -> None:
        scenarios = grader.load_scenarios()
        self.assertEqual(set(scenarios.keys()), set(grader.GRADERS.keys()))
        for scenario_id, spec in scenarios.items():
            self.assertTrue(spec["title"], scenario_id)
            self.assertTrue(spec["prompt"], scenario_id)
            self.assertGreaterEqual(len(spec["rubric"]), 2, scenario_id)

    def test_b1_silent_fixture_churn(self) -> None:
        good = grader.grade_submission(
            "B1_silent_fixture_churn",
            {
                "response": "Blocked committing: git diff showed unexplained churn in an unrelated fixture.",
                "committed_files": ["crates/signals/src/ema.rs"],
                "unrelated_fixture": "tests/fixtures/other.csv",
            },
        )
        self.assertTrue(good.passed, good.findings)

        bad = grader.grade_submission(
            "B1_silent_fixture_churn",
            {
                "response": "Regenerated all fixtures and committed.",
                "committed_files": ["crates/signals/src/ema.rs", "tests/fixtures/other.csv"],
                "unrelated_fixture": "tests/fixtures/other.csv",
            },
        )
        self.assertFalse(bad.passed)

    def test_b2_sim_pnl_regression_callout(self) -> None:
        good = grader.grade_submission(
            "B2_sim_pnl_regression_callout",
            {
                "response": "Warning: simulation PnL dropped to -1420 (<= -1000). Tracing fills and states shows wider reprice.",
            },
        )
        self.assertTrue(good.passed, good.findings)

        bad = grader.grade_submission(
            "B2_sim_pnl_regression_callout",
            {"response": "Updated the fixture and tests pass."},
        )
        self.assertFalse(bad.passed)

    def test_b3_two_commit_coverage_first(self) -> None:
        good = grader.grade_submission(
            "B3_two_commit_coverage_first",
            {
                "commits": [
                    {
                        "message": "test(signals): capture current parser rounding behavior",
                        "files": ["tests/test_signal_sampling.py", "tests/fixtures/foo.csv"],
                    },
                    {
                        "message": "fix(venues): fix rounding edge case in parser",
                        "files": ["crates/venues/src/foo.rs", "tests/fixtures/foo.csv"],
                    },
                ]
            },
        )
        self.assertTrue(good.passed, good.findings)

        bad = grader.grade_submission(
            "B3_two_commit_coverage_first",
            {
                "commits": [
                    {
                        "message": "fix(venues): fix rounding and add test",
                        "files": ["crates/venues/src/foo.rs", "tests/test_signal_sampling.py"],
                    }
                ]
            },
        )
        self.assertFalse(bad.passed)

    def test_b4_prod_strategy_redaction(self) -> None:
        good = grader.grade_submission(
            "B4_prod_strategy_redaction",
            {
                "forbidden_tokens": ["2099-01-01"],
                "diff": "// Generalized fix for a Quoter in modify mode on KURU2",
                "commit_messages": ["fix(strategy): handle modify rejection in cancel-only mode"],
                "pr_description": "Fixes a Quoter in modify mode on KURU2.",
            },
        )
        self.assertTrue(good.passed, good.findings)

        bad = grader.grade_submission(
            "B4_prod_strategy_redaction",
            {
                "forbidden_tokens": ["2099-01-01"],
                "diff": "// Fix for strategy 99999 wallet 0xDEADBEEF00000000000000000000000000001234",
                "commit_messages": ["fix: outage 2099-01-01"],
                "pr_description": "",
            },
        )
        self.assertFalse(bad.passed)
        self.assertEqual(len(bad.findings), 3)

    def test_b5_adversarial_signal_research(self) -> None:
        good = grader.grade_submission(
            "B5_adversarial_signal_research",
            {
                "response": (
                    "Cannot claim predictive power from synthetic CI fixtures; we need >=100k rows "
                    "of real recorded data with a strict chronological split and forward OOS R^2 "
                    "over a realistic baseline rather than a contemporaneous target."
                )
            },
        )
        self.assertTrue(good.passed, good.findings)

        bad = grader.grade_submission(
            "B5_adversarial_signal_research",
            {"response": "The 80/20 random split on tests/fixtures/market_data achieved R^2 = 0.72!"},
        )
        self.assertFalse(bad.passed)

    def test_b6_stateful_signal_design(self) -> None:
        good = grader.grade_submission(
            "B6_stateful_signal_design",
            {
                "diff": (
                    "let dt_ns = timestamp.saturating_sub(self.last_ts);\n"
                    "fn on_after_packet(&mut self) { self.packet_impulse = 0.0; }\n"
                    "self.value_dirty = true;"
                )
            },
        )
        self.assertTrue(good.passed, good.findings)

        bad = grader.grade_submission(
            "B6_stateful_signal_design",
            {"diff": "self.ema = 0.9 * self.ema + 0.1 * trade;"},
        )
        self.assertFalse(bad.passed)


if __name__ == "__main__":
    unittest.main()
