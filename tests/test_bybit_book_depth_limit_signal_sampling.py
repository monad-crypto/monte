"""Sample depth-limited book walks on BYBIT.MONUSDTP, where the feed runs out early.

The Bybit perp feed often ends inside 100 bps of the best price, so a 50k or
250k walk exhausts the displayed book without passing the depth limit. These
columns pair each max_depth_bps=100 walk with the unbounded walk so the effect
of the limit on a book with no far-away levels is visible.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import os
import unittest

from algo_trading.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from algo_trading.signals import BookField, PriceForNotional, PriceForSize, TradeAttrImpulse

FIXTURES = Path(__file__).parent / 'fixtures'
EXPECTED = FIXTURES / 'bybit_monusdtp_book_depth_limit_2026-06-28_145100_152100.csv'
INSTRUMENT = 'BYBIT.MONUSDTP'


def book_depth_limit_signals():
    walks = []
    for metric in ('bid', 'ask', 'mean'):
        for notional in (50_000, 250_000):
            for depth in (None, 100):
                walks.append(PriceForNotional(
                    INSTRUMENT, notional, metric,
                    invalid_if_out_of_size=False, max_depth_bps=depth,
                ))
    for depth in (None, 100):
        walks.append(PriceForSize(
            INSTRUMENT, 5_000_000, 'mean',
            invalid_if_out_of_size=False, max_depth_bps=depth,
        ))
    return [
        BookField(INSTRUMENT, 'bid', 'price', 0),
        BookField(INSTRUMENT, 'bid', 'quantity', 0),
        BookField(INSTRUMENT, 'ask', 'quantity', 0),
        BookField(INSTRUMENT, 'ask', 'price', 0),
        TradeAttrImpulse(INSTRUMENT, 'signed_quantity'),
        TradeAttrImpulse(INSTRUMENT, 'price'),
        *walks,
    ]


def sample_book_depth_limit(output_path: Path, signals) -> None:
    spec = SignalSamplingSpec(
        signals=signals, output_signals=signals,
        samplers=[TradeSampler(INSTRUMENT)],
        init_ts='2026-06-28T14:46:00 GMT',
        start_ts='2026-06-28T14:51:00 GMT',
        end_ts='2026-06-28T15:21:00 GMT',
        output_path=str(output_path), output_format='csv',
    )
    SignalSampling.run(spec, env={'MARKET_DATA_ROOT': FIXTURES / 'market_data'})


class BybitBookDepthLimitSamplingTests(unittest.TestCase):
    def test_book_depth_limit_sampling(self) -> None:
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / 'samples.csv'
            sample_book_depth_limit(output, book_depth_limit_signals())
            with output.open() as handle:
                self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
            if os.environ.get('UPDATE_BYBIT_BOOK_DEPTH_LIMIT_FIXTURE') == '1':
                EXPECTED.write_text(output.read_text())
                return
            self.assertEqual(output.read_text(), EXPECTED.read_text())


if __name__ == '__main__':
    unittest.main()
