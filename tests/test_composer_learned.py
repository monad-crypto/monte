"""Learned-interface coverage and the deploy-slot pin."""

from __future__ import annotations

import unittest

from monte.composer.learned import (
    LearnedAccount,
    LearnedInstruction,
    ReceiptShape,
    covers,
    interface_kind_of,
    learned_requirements,
    name_is_hint,
    proves_current_binary,
    selector_is_unnamed,
)


class LearnedInterfaceTests(unittest.TestCase):
    def test_requirements_split_fixed_pda_and_supplied_accounts(self) -> None:
        instruction = LearnedInstruction(
            name="ix_00",
            accounts=(
                LearnedAccount(name="program", address="11111111111111111111111111111111"),
                LearnedAccount(name="state", pda=True),
                LearnedAccount(name="payer", signer=True, writable=True),
            ),
        )
        requirements = learned_requirements(instruction)
        self.assertEqual(requirements.auto_filled, ("program",))
        self.assertEqual(requirements.derived, ("state",))
        self.assertEqual(requirements.must_provide[0].name, "payer")
        self.assertTrue(requirements.must_provide[0].signer)

    def test_learned_name_is_a_hint_and_ix_prefix_is_unnamed(self) -> None:
        named = LearnedInstruction(name="swap", name_source="other-program")
        unnamed = LearnedInstruction(name="ix_00")
        self.assertTrue(name_is_hint(named))
        self.assertTrue(name_is_hint(unnamed))
        self.assertFalse(selector_is_unnamed(named))
        self.assertTrue(selector_is_unnamed(unnamed))

    def test_receipt_with_a_different_account_count_is_not_covered(self) -> None:
        # Public FlashX example: learned ix_00 has 44 accounts and 22 arg
        # bytes; the receipt hook-swap has 34 accounts. The schema is not
        # confirmed.
        learned = LearnedInstruction(
            name="ix_00",
            accounts=tuple(LearnedAccount(name=f"account_{index}") for index in range(44)),
            discriminator=(0,),
            arg_len=22,
        )
        receipt = ReceiptShape(discriminator=(0,), account_count=34, arg_len=22, slot=456_867_177)
        self.assertFalse(covers(learned, receipt))
        matched = ReceiptShape(discriminator=(0,), account_count=44, arg_len=22, slot=receipt.slot)
        self.assertTrue(covers(learned, matched))

    def test_receipt_older_than_the_last_deploy_is_historical(self) -> None:
        self.assertFalse(proves_current_binary(456_867_177, 458_174_909))
        self.assertTrue(proves_current_binary(458_174_909, 458_174_909))

    def test_interface_kind_follows_the_frontier_source(self) -> None:
        self.assertEqual(interface_kind_of("composer"), "learned")
        self.assertEqual(interface_kind_of("anchor-published"), "published")
        self.assertEqual(interface_kind_of(None, "ready"), "learned")
        self.assertEqual(interface_kind_of(None, None), "published")
