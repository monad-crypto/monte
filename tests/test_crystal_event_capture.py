"""Block-end oracle captured before adding Crystal event reconstruction."""
import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from algo_trading.capture import Capturer, DataCaptureSpec
from tests.test_crystal_data_capture import capture_spec

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / 'tests/fixtures'


class CrystalEventCaptureTests(unittest.TestCase):
    def test_order_mutations_and_trades(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / 'capture.csv'
            base = capture_spec(output)
            spec = DataCaptureSpec(
                signals=base.signals, capture_signals=base.capture_signals,
                samplers=base.samplers, output_path=str(output), output_format='csv',
                start_ts='2026-09-20T00:00:00 GMT',
                end_ts='2026-09-20T00:03:30 GMT',
            )
            Capturer.capture_data(
                spec,
                binary_path=os.environ.get('CRYSTAL_TEST_SIGNAL_DUMP_BINARY'),
                env={
                    'MARKET_DATA_ROOT': FIXTURES / 'market_data',
                    'CRYSTAL_MARKET_DATA_CONFIG': (
                        ROOT / 'crates/market_data/config/crystal-market-data.json.example'
                    ),
                },
            )
            self.assertEqual(output.read_text(), (FIXTURES / 'crystal_event_book.csv').read_text())
            with output.open() as handle:
                rows = list(csv.DictReader(handle))
            self.assertGreaterEqual(len(rows), 200)
            self.assertEqual(sum(float(r['trade_signed_quantity']) != 0 for r in rows), 5)
            self.assertTrue(any(not r['best_bid_price_0'] and not r['best_ask_price_0'] for r in rows))


if __name__ == '__main__':
    unittest.main()
