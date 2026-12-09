"""Composer error and simulation classification."""

from __future__ import annotations

import unittest

from monte.composer.verdict import parse_composer_error, summarize_simulation, verdict_label, verdict_tone


class VerdictTests(unittest.TestCase):
    def test_stale_blockhash_must_be_rebuilt(self) -> None:
        failure = parse_composer_error(500, '{"error":"Blockhash not found"}')
        self.assertTrue(failure.stale)
        self.assertTrue(failure.rebuild)
        self.assertEqual(failure.message, "Blockhash not found")

    def test_missing_field_is_named(self) -> None:
        raw = 'Failed to deserialize the JSON body into the target type: missing field `payer` at line 1 column 2'
        failure = parse_composer_error(400, raw)
        self.assertEqual(failure.missing_field, "payer")
        self.assertFalse(failure.stale)

    def test_verdict_tones(self) -> None:
        self.assertEqual(verdict_tone("simulated"), "good")
        self.assertEqual(verdict_tone("simulation-failed"), "bad")
        self.assertEqual(verdict_tone("unbuildable"), "muted")
        self.assertEqual(verdict_tone("partial"), "warn")
        self.assertEqual(verdict_label("gave-up"), "Gave up")
        self.assertEqual(verdict_label(None), "unknown")

    def test_successful_simulation_and_program_error(self) -> None:
        clean = summarize_simulation({"value": {"err": None, "logs": ["ok"], "unitsConsumed": 12, "fee": 5000}})
        assert clean is not None
        self.assertTrue(clean.ok)
        self.assertEqual(clean.units_consumed, 12)
        self.assertEqual(clean.fee, 5000)
        failed = summarize_simulation(
            {
                "value": {"err": {"InstructionError": [0, "Custom"]}},
                "error": {"name": "InvalidWithdrawRequestAuthority", "instructionIndex": 0},
            }
        )
        assert failed is not None
        self.assertFalse(failed.ok)
        self.assertEqual(failed.error_name, "InvalidWithdrawRequestAuthority")
        self.assertEqual(failed.instruction_index, 0)

    def test_non_object_is_absent(self) -> None:
        self.assertIsNone(summarize_simulation(None))
        self.assertIsNone(summarize_simulation("nope"))
