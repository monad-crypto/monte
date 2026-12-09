"""IDL field models ported from the Composer client."""

from __future__ import annotations

import unittest

from monte.composer.idl import (
    ComposerInputError,
    coerce_args,
    describe_type,
    loose_json,
    normalize_value,
    type_label,
)


class IdlModelTests(unittest.TestCase):
    def test_type_label_rewrites_public_key_and_wrappers(self) -> None:
        self.assertEqual(type_label("publicKey"), "pubkey")
        self.assertEqual(type_label({"option": "u64"}), "Option<u64>")
        self.assertEqual(type_label({"vec": "publicKey"}), "Vec<pubkey>")
        self.assertEqual(type_label({"array": ["u8", 32]}), "[u8; 32]")
        self.assertEqual(type_label({"defined": {"name": "Side"}}), "Side")

    def test_describe_integer_and_struct(self) -> None:
        integer = describe_type("u64")
        self.assertEqual((integer.kind, integer.signed, integer.bits), ("int", False, 64))
        idl = {
            "types": [
                {
                    "name": "Order",
                    "type": {
                        "kind": "struct",
                        "fields": [
                            {"name": "limit", "type": "u64"},
                            {"name": "owner", "type": "publicKey"},
                        ],
                    },
                }
            ]
        }
        model = describe_type({"defined": "Order"}, idl)
        self.assertEqual(model.kind, "struct")
        self.assertEqual([name for name, _child in model.fields], ["limit", "owner"])

    def test_wide_integer_stays_a_decimal_string(self) -> None:
        model = describe_type("u64")
        self.assertEqual(normalize_value(model, "18446744073709551615"), "18446744073709551615")
        narrow = describe_type("u32")
        self.assertEqual(normalize_value(narrow, "7"), 7)

    def test_integer_bounds_and_pubkey_shape(self) -> None:
        model = describe_type("u8")
        with self.assertRaises(ComposerInputError):
            normalize_value(model, "256")
        pubkey = describe_type("publicKey")
        self.assertEqual(
            normalize_value(pubkey, "11111111111111111111111111111111"),
            "11111111111111111111111111111111",
        )
        with self.assertRaises(ComposerInputError):
            normalize_value(pubkey, "not-a-key")

    def test_bytes_accept_hex(self) -> None:
        model = describe_type("bytes")
        self.assertEqual(normalize_value(model, "0x00ff"), [0, 255])

    def test_enum_variant_name(self) -> None:
        idl = {
            "types": [
                {
                    "name": "Side",
                    "type": {"kind": "enum", "variants": [{"name": "Bid"}, {"name": "Ask"}]},
                }
            ]
        }
        model = describe_type({"defined": "Side"}, idl)
        self.assertEqual(normalize_value(model, "ask"), "Ask")

    def test_coerce_reports_per_field_errors(self) -> None:
        value, errors = coerce_args([{"name": "amount", "type": "u8"}], {"amount": "nope"})
        self.assertEqual(value, {})
        self.assertIn("whole number", errors["amount"])

    def test_loose_json_keeps_oversized_integers_as_text(self) -> None:
        self.assertEqual(loose_json("9007199254740993"), "9007199254740993")
        self.assertEqual(loose_json("3"), 3)
        self.assertEqual(loose_json("plain"), "plain")
