import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

spec = importlib.util.spec_from_file_location('alpha_bridge', Path(__file__).parents[1] / 'apps/topic90-alpha/bridge.py')
bridge = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bridge)
T = bridge.timestamp_ns('2026-12-11T20:42:00Z')


def inputs():
    event = dict(topicId='90', nonce='100', labelNames=['btc', 'eth'], combinedValue='["0.001","-0.002"]')
    nonce = dict(chain_id=bridge.NETWORK, height='100', time='2026-12-11T20:42:18Z')
    pub = dict(block_id=dict(hash='A' * 64), block=dict(header=dict(chain_id=bridge.NETWORK, height='106', time='2026-12-11T20:42:51Z')))
    mapping = {'BTC': dict(dataset_id=1), 'ETH': dict(dataset_id=2)}
    # Deliberately reversed groups: identity must use dataset IDs, never zip position.
    groups = [dict(dataset_id=i, rows=[dict(timestamp='2026-12-11T20:41:00Z', created_at='2026-12-11T20:41:58Z', values=dict(close=p))]) for i, p in [(2, 200), (1, 100)]]
    return event, 106, T + 60 * 10**9, nonce, pub, mapping, groups, T + 61 * 10**9, ['BTC', 'ETH']


class Topic90BridgeTests(unittest.TestCase):
    def test_control_wire_preserves_small_forecasts_without_exponents(self):
        value = dict(snapshot=dict(assets={'BTC': dict(total_log_return=-1.234567890123456e-7,
                                                      anchor_price=46581.0, off_reason=None)}),
                     received_ns=1797027207382852446, strategy_id='literal1e-05')
        wire = bridge.control_payload(value)
        self.assertEqual(json.loads(wire), value)
        self.assertIn(b'-0.0000001234567890123456', wire)
        self.assertIn(b'"literal1e-05"', wire)
        with self.assertRaises(ValueError):
            bridge.control_payload(dict(value=float('nan')))

    def test_poll_header_requires_current_chain_time(self):
        head = dict(chain_id=bridge.NETWORK, height='100', time='2026-12-11T20:42:00Z')
        self.assertTrue(bridge.fresh_header(head, T + 14_999_999_999))
        self.assertFalse(bridge.fresh_header(head, T + 15_000_000_000))
        self.assertFalse(bridge.fresh_header(head, T - 1))
        self.assertFalse(bridge.fresh_header(dict(head, chain_id='wrong'), T))

    def test_nanosecond_timestamp_preserves_chain_precision(self):
        self.assertEqual(bridge.timestamp_ns("2026-12-11T20:42:00.123456789Z"),T+123456789)

    def test_contract_rejects_probability_or_changed_horizon(self):
        topic=dict(metadata='3 minute Log-Return Predictions (Hyperliquid assets)',allowNegative=True,outputArity='TOPIC_OUTPUT_ARITY_MULTI')
        bridge.validate_contract(topic)
        for change in [dict(requireUnity=True),dict(allowNegative=False),dict(metadata='1 hour price')]:
            with self.assertRaises(ValueError):
                bridge.validate_contract(dict(topic,**change))

    def test_strict_labels_signed_units_and_asset_isolation(self):
        event = inputs()[0]
        self.assertEqual(bridge.labels(event), dict(btc=.001, eth=-.002))
        event['combinedValue'] = '["NaN","-0.002"]'
        self.assertEqual(bridge.labels(event), dict(eth=-.002))
        event['labelNames'] = ['btc', 'btc']
        with self.assertRaises(ValueError):
            bridge.labels(event)
        event['labelNames'] = ['btc']
        with self.assertRaises(ValueError):
            bridge.labels(event)

    def test_anchor_identity_exact_opening_and_receipt_asof(self):
        args = inputs()
        result = bridge.snapshot(*args)
        self.assertEqual(result['assets']['HYPERLIQUID.BTCUSDCP']['anchor_price'], 100)
        self.assertEqual(result['assets']['HYPERLIQUID.ETHUSDCP']['anchor_price'], 200)
        self.assertEqual(result['expires_ns'], T + 180 * 10**9)
        args[6][1]['rows'][0]['timestamp'] = '2026-12-11T20:42:00Z'  # Current partial is not the anchor.
        changed = bridge.snapshot(*args)
        self.assertIsNone(changed['assets']['HYPERLIQUID.BTCUSDCP']['anchor_price'])
        self.assertEqual(result['assets']['HYPERLIQUID.BTCUSDCP']['anchor_price'], 100)  # Saved receipt is immutable.
        self.assertEqual(changed['assets']['HYPERLIQUID.ETHUSDCP']['anchor_price'], 200)

    def test_future_or_expired_publication_reject_and_future_anchor_isolated(self):
        args = list(inputs())
        args[2] = T + 50 * 10**9  # Before publication proof.
        with self.assertRaises(ValueError):
            bridge.snapshot(*args)
        args = list(inputs())
        args[7] = T + 180 * 10**9
        with self.assertRaises(ValueError):
            bridge.snapshot(*args)
        args = list(inputs())
        args[6][1]['rows'][0]['created_at'] = '2026-12-11T20:44:00Z'
        result = bridge.snapshot(*args)
        self.assertIsNone(result['assets']['HYPERLIQUID.BTCUSDCP']['anchor_price'])
        self.assertEqual(result['assets']['HYPERLIQUID.ETHUSDCP']['anchor_price'], 200)

    def test_registry_requires_native_identity_freshness_and_unique_ids(self):
        row = dict(values=dict(coin='LIT', symbol='lit', candle_dataset_name='hl_lit_1min', candle_dataset_id=1196912,
                               market_group='perp', status='consumable', updated_at='2026-12-11T20:42:00Z'))
        self.assertEqual(bridge.registry(dict(results=[row]), ['LIT'], T)['LIT']['dataset_id'], 1196912)
        self.assertEqual(bridge.registry(dict(results=[row]), ['LIT'], T + 6 * bridge.MINUTE), {})
        row['values']['candle_dataset_name'] = 'litentry_1min'
        self.assertEqual(bridge.registry(dict(results=[row]), ['LIT'], T), {})
        row['values']['candle_dataset_name'] = 'hl_lit_1min'
        with self.assertRaises(ValueError):
            bridge.registry(dict(results=[row, row]), ['LIT'], T)

    def test_audit_rotation_keeps_all_receipts_and_stops_at_total_guard(self):
        with TemporaryDirectory() as directory:
            audit = bridge.Audit(directory, segment_bytes=35, max_segments=2, free_floor=0)
            audit.write(dict(value='one'))
            audit.write(dict(value='two'))
            audit.write(dict(value='three'))
            with self.assertRaises(OSError):
                audit.write(dict(value='four-four'))
            rows = [json.loads(line) for p in sorted(Path(directory).glob('receipts-*.jsonl')) for line in p.read_text().splitlines()]
            self.assertEqual([r['value'] for r in rows], ['one', 'two', 'three'])


if __name__ == '__main__':
    unittest.main()
