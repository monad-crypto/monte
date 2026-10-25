"""Sample BookSampler's any-book-update mode where a trade changes the book.

On Binance a trade cleans the level it prints at, and that change reaches the
feed as a synthetic book cycle after the trade. This fixture samples every book
update, at the end of the packet and within it, so whether such a cycle counts
shows here. The order-keyed case, a trade that proves resting orders stale, is
covered by a unit test in crates/signal_sampling: no fixture window holds one
in a packet without a book update of its own.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import os
import unittest

from algo_trading.signal_sampling import (
    BookSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from algo_trading.signals import BookField, TradeAttrImpulse

FIXTURES = Path(__file__).parent / 'fixtures'
UPDATE_ENV = 'UPDATE_BOOK_SAMPLER_ANY_UPDATE_FIXTURES'

# (fixture stem, instrument, init, start, end)
CASES = [
    (
        'binance_perp_monusdt_any_book_update_2026-06-28_150000_150200',
        'BINANCE.MONUSDTP',
        '2026-06-28T14:45:00 GMT', '2026-06-28T15:00:00 GMT', '2026-06-28T15:02:00 GMT',
    ),
]


def sample_any_book_update(output_path: Path, instrument, init_ts, start_ts, end_ts) -> None:
    signals = [
        BookField(instrument, 'bid', 'price', 0),
        BookField(instrument, 'bid', 'quantity', 0),
        BookField(instrument, 'ask', 'quantity', 0),
        BookField(instrument, 'ask', 'price', 0),
        TradeAttrImpulse(instrument, 'signed_quantity'),
        TradeAttrImpulse(instrument, 'price'),
    ]
    spec = SignalSamplingSpec(
        signals=signals, output_signals=signals,
        samplers=[
            BookSampler(instrument),
            BookSampler(instrument, intra_packet=True),
            TradeSampler(instrument, intra_packet=True),
        ],
        init_ts=init_ts, start_ts=start_ts, end_ts=end_ts,
        output_path=str(output_path), output_format='csv',
    )
    SignalSampling.run(spec, env={'MARKET_DATA_ROOT': FIXTURES / 'market_data'})


class BookSamplerAnyUpdateSamplingTests(unittest.TestCase):
    def test_any_book_update_sampling(self) -> None:
        for stem, instrument, init_ts, start_ts, end_ts in CASES:
            with self.subTest(instrument=instrument), TemporaryDirectory() as tmpdir:
                output = Path(tmpdir) / 'samples.csv'
                sample_any_book_update(output, instrument, init_ts, start_ts, end_ts)
                with output.open() as handle:
                    self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
                expected = FIXTURES / f'{stem}.csv'
                if os.environ.get(UPDATE_ENV) == '1':
                    expected.write_text(output.read_text())
                    continue
                self.assertEqual(output.read_text(), expected.read_text())


if __name__ == '__main__':
    unittest.main()
