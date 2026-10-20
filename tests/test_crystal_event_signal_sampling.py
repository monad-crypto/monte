"""Real MON/USDC data from the busy ten minutes ending 2026-09-27 05:50:00 UTC."""
import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from algo_trading.signal_sampling import SignalSampling, SignalSamplingSpec
from tests.test_crystal_signal_sampling import sampling_spec

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / 'tests/fixtures'
STEM = 'crystal_monusdc_2026-09-27_054000_055000'
QUOTE_FIELDS = ('best_bid_price_0', 'best_bid_quantity_0', 'best_ask_quantity_0', 'best_ask_price_0')


class CrystalEventSamplingTests(unittest.TestCase):
    def test_order_mutations_and_trades(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / 'samples.csv'
            base = sampling_spec(output)
            spec = SignalSamplingSpec(
                signals=base.signals, output_signals=base.output_signals,
                samplers=base.samplers, output_path=str(output), output_format='csv',
                start_ts='2026-09-27T05:40:00 GMT',
                end_ts='2026-09-27T05:50:00 GMT',
            )
            SignalSampling.run(
                spec,
                binary_path=os.environ.get('CRYSTAL_TEST_SIGNAL_SAMPLING_BINARY'),
                env={
                    'MARKET_DATA_ROOT': FIXTURES / 'market_data',
                    'CRYSTAL_MARKET_DATA_CONFIG': (
                        ROOT / 'crates/market_data/config/crystal-market-data.json'
                    ),
                },
            )
            self.assertEqual(output.read_text(), (FIXTURES / f'{STEM}.csv').read_text())

    def test_book_and_trade_invariants(self):
        with (FIXTURES / f'{STEM}.csv').open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)
        # The window holds 1,954 placements, 1,951 cancels, and 51 fills in
        # 48 transactions; fills sharing a timestamp form one trade sample.
        trades = [row for row in rows if float(row['trade_signed_quantity']) != 0]
        self.assertEqual(len(trades), 47)
        self.assertEqual(sum(float(row['trade_signed_quantity']) > 0 for row in trades), 16)
        quotes = [tuple(row[name] for name in QUOTE_FIELDS) for row in rows]
        # Seeded from the snapshot before init_ts, so the book is never empty or crossed.
        self.assertTrue(all(all(quote) for quote in quotes))
        self.assertTrue(all(float(bid) < float(ask) for bid, _, _, ask in quotes))
        bbo_changes = sum(a[0::3] != b[0::3] for a, b in zip(quotes, quotes[1:]))
        self.assertEqual(bbo_changes, 177)


if __name__ == '__main__':
    unittest.main()
