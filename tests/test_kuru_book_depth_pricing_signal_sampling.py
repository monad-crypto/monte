"""Sample Kuru XAUt0 book pricing while a 2-cent bid sits behind thin real depth.

On 2026-09-16 around 13:16 UTC the KURU1.XAUT0USDC bid side held about $1,000
of real depth near $4,359 plus a 5 oz bid at $0.02. Book walks that run past
the real depth price the remainder at $0.02, which collapses the bid-side
average price and halves the mean. The max_depth_bps variants ignore that bid.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import os
import unittest

from algo_trading.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec, TradeSampler
from algo_trading.signals import BookField, PriceForNotional, PriceForSize, TradeAttrImpulse

FIXTURES = Path(__file__).parent / 'fixtures'
EXPECTED = FIXTURES / 'kuru_xaut0usdc_book_depth_pricing_2026-09-16_131630_132430.csv'
INSTRUMENT = 'KURU1.XAUT0USDC'


def book_depth_signals():
    return [
        BookField(INSTRUMENT, 'bid', 'price', 0),
        BookField(INSTRUMENT, 'bid', 'quantity', 0),
        BookField(INSTRUMENT, 'ask', 'quantity', 0),
        BookField(INSTRUMENT, 'ask', 'price', 0),
        TradeAttrImpulse(INSTRUMENT, 'signed_quantity'),
        TradeAttrImpulse(INSTRUMENT, 'price'),
        *[
            BookField(INSTRUMENT, 'bid', field, level)
            for level in (1, 2, 3)
            for field in ('price', 'quantity')
        ],
        PriceForNotional(INSTRUMENT, 250, 'bid', invalid_if_out_of_size=False),
        PriceForNotional(INSTRUMENT, 1000, 'bid', invalid_if_out_of_size=False),
        PriceForNotional(INSTRUMENT, 1000, 'bid'),
        PriceForNotional(INSTRUMENT, 1000, 'mean', invalid_if_out_of_size=False),
        PriceForSize(INSTRUMENT, 0.1, 'bid', invalid_if_out_of_size=False),
        PriceForSize(INSTRUMENT, 0.3, 'bid', invalid_if_out_of_size=False),
        PriceForSize(INSTRUMENT, 0.3, 'bid'),
        PriceForSize(INSTRUMENT, 0.3, 'mean', invalid_if_out_of_size=False),
        # max_depth_bps ignores the far bid: ~5 bps of spread plus 20 bps of depth.
        PriceForNotional(INSTRUMENT, 1000, 'bid', invalid_if_out_of_size=False, max_depth_bps=25),
        PriceForNotional(INSTRUMENT, 1000, 'bid', max_depth_bps=25),
        PriceForNotional(INSTRUMENT, 1000, 'mean', invalid_if_out_of_size=False, max_depth_bps=25),
        PriceForSize(INSTRUMENT, 0.3, 'bid', invalid_if_out_of_size=False, max_depth_bps=25),
        PriceForSize(INSTRUMENT, 0.3, 'bid', max_depth_bps=25),
        PriceForSize(INSTRUMENT, 0.3, 'mean', invalid_if_out_of_size=False, max_depth_bps=25),
    ]


def sample_book_depth_pricing(output_path: Path, signals) -> None:
    spec = SignalSamplingSpec(
        signals=signals, output_signals=signals,
        samplers=[BookSampler(INSTRUMENT), TradeSampler(INSTRUMENT)],
        init_ts='2026-09-16T13:16:10 GMT',
        start_ts='2026-09-16T13:16:30 GMT',
        end_ts='2026-09-16T13:24:30 GMT',
        output_path=str(output_path), output_format='csv',
    )
    SignalSampling.run(spec, env={'MARKET_DATA_ROOT': FIXTURES / 'market_data'})


class KuruBookDepthPricingSamplingTests(unittest.TestCase):
    def test_book_depth_pricing_sampling(self) -> None:
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / 'samples.csv'
            sample_book_depth_pricing(output, book_depth_signals())
            with output.open() as handle:
                self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
            if os.environ.get('UPDATE_KURU_BOOK_DEPTH_FIXTURE') == '1':
                EXPECTED.write_text(output.read_text())
            self.assertEqual(output.read_text(), EXPECTED.read_text())


if __name__ == '__main__':
    unittest.main()
