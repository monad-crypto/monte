"""Break harness: the published 2026-10-19 scoreboard has no finding."""

from __future__ import annotations

import unittest

from monte.composer.gate import RouteClass
from monte.composer.harness import findings as harness_findings
from monte.composer.scoreboard import AUDITS, README_CASES, case_class, findings


class BreakHarnessTests(unittest.TestCase):
    def test_ledger_records_no_finding(self) -> None:
        self.assertEqual(findings(), ())
        self.assertEqual(harness_findings(), ())
        self.assertGreaterEqual(len(AUDITS), 20)
        for row in AUDITS:
            self.assertIsNot(row.recorded, RouteClass.FINDING)
            self.assertTrue(row.source_path.startswith("composer-runs/2026-10-19/"))

    def test_readme_numbers_classify_as_recorded(self) -> None:
        for case in README_CASES:
            self.assertEqual(case_class(case), case.expected)
            self.assertIsNot(case.expected, RouteClass.FINDING)
