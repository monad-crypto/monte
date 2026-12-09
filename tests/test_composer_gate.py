"""The audit gate: when a recorded run is a finding."""

from __future__ import annotations

import unittest

from monte.composer.gate import Accounting, Bar, RouteClass, classify

_ALL = frozenset(Bar)


class GateTests(unittest.TestCase):
    def test_caller_loss_that_matches_vault_fees_is_not_a_finding(self) -> None:
        result = classify(_ALL, Accounting(caller_delta=-17339, vault_deltas=(17339,)))
        self.assertEqual(result, RouteClass.CONSERVED_NEGATIVE)

    def test_authority_rejection_is_gated(self) -> None:
        result = classify(_ALL, Accounting(caller_delta=0, vault_deltas=(0,), persisted=False))
        self.assertEqual(result, RouteClass.GATED)

    def test_outsider_gain_taken_from_a_vault_is_a_finding(self) -> None:
        result = classify(_ALL, Accounting(caller_delta=10, vault_deltas=(-10,)))
        self.assertEqual(result, RouteClass.FINDING)

    def test_spread_with_conserved_vaults_is_not_a_finding(self) -> None:
        result = classify(_ALL, Accounting(caller_delta=40875, vault_deltas=(0,)))
        self.assertEqual(result, RouteClass.CONSERVED_NEGATIVE)

    def test_a_quote_without_the_atomic_bar_is_incomplete(self) -> None:
        bars = _ALL - {Bar.ATOMIC}
        result = classify(bars, Accounting(caller_delta=10, vault_deltas=(-10,)))
        self.assertEqual(result, RouteClass.INCOMPLETE)

    def test_missing_accounting_is_incomplete(self) -> None:
        self.assertEqual(classify(_ALL, None), RouteClass.INCOMPLETE)
