"""RPC version ceiling for Composer reads."""

from __future__ import annotations

import unittest

from monte.composer.rpc import support_v1


class RpcCeilingTests(unittest.TestCase):
    def test_raises_a_zero_ceiling_and_leaves_the_original_alone(self) -> None:
        request = {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "getTransaction",
            "params": ["signature", {"encoding": "json", "maxSupportedTransactionVersion": 0}],
        }
        patched = support_v1(request)
        self.assertEqual(patched["params"][1]["maxSupportedTransactionVersion"], 1)
        self.assertEqual(patched["params"][1]["encoding"], "json")
        self.assertEqual(request["params"][1]["maxSupportedTransactionVersion"], 0)

    def test_keeps_a_higher_ceiling_and_ignores_other_methods(self) -> None:
        future = {
            "method": "getBlock",
            "params": ["slot", {"maxSupportedTransactionVersion": 2}],
        }
        self.assertEqual(support_v1(future)["params"][1]["maxSupportedTransactionVersion"], 2)
        send = {"method": "sendTransaction", "params": ["unchanged"]}
        self.assertIs(support_v1(send), send)

    def test_batches_are_mapped(self) -> None:
        batch = [
            {"method": "getTransaction", "params": ["a", {"maxSupportedTransactionVersion": 0}]},
            {"method": "getBalance", "params": ["b"]},
        ]
        patched = support_v1(batch)
        self.assertEqual(patched[0]["params"][1]["maxSupportedTransactionVersion"], 1)
        self.assertEqual(patched[1], batch[1])
