"""Sample the level books the centralized-exchange replay parsers build.

Binance, Bybit, OKX, Coinbase, Lighter and Kraken archive absolute level changes, and
replay passes them on as the live stream does, for the feed to build the book
from. These fixtures pin that book below the top level, the BBO changes
BookSampler's quantity mode samples on, including those a trade makes by
cleaning the book, and the trade side (Coinbase archives the maker side), so a
change to how these venues replay shows here.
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
from algo_trading.signals import BookField, PriceForNotional, TradeAttrImpulse

FIXTURES = Path(__file__).parent / 'fixtures'
UPDATE_ENV = 'UPDATE_LEVEL_BOOK_FIXTURES'

# (fixture stem, instrument, init, start, end, market data config)
CASES = [
    (
        'binance_perp_monusdt_level_book_2026-06-28_150000_150200',
        'BINANCE.MONUSDTP',
        '2026-06-28T14:45:00 GMT', '2026-06-28T15:00:00 GMT', '2026-06-28T15:02:00 GMT',
        None,
    ),
    # The diff-depth recorder: level changes against a REST snapshot, and an
    # image of the book every minute. With no warmup, replay seeds from the
    # snapshot taken when the recording started, 12:58:28.
    (
        'binance_perp_monusdt_diff_depth_level_book_2026-10-28_125900_130145',
        'BINANCE.MONUSDTP',
        '2026-10-28T12:59:00 GMT', '2026-10-28T12:59:00 GMT', '2026-10-28T13:01:45 GMT',
        None,
    ),
    (
        'bybit_perp_monusdt_level_book_2026-06-28_150000_150600',
        'BYBIT.MONUSDTP',
        '2026-06-28T14:45:00 GMT', '2026-06-28T15:00:00 GMT', '2026-06-28T15:06:00 GMT',
        None,
    ),
    # The recorder merging depths 1, 50, 200 and 1000: level changes to the
    # merged book, and an image of it every minute. With no warmup, replay
    # seeds from the 00:16:00 image.
    (
        'bybit_perp_btcusdt_merged_level_book_2026-10-29_001645_001745',
        'BYBIT.BTCUSDTP',
        '2026-10-29T00:16:45 GMT', '2026-10-29T00:16:45 GMT', '2026-10-29T00:17:45 GMT',
        None,
    ),
    (
        'okx_perp_monusdt_level_book_2026-06-04_183000_183100',
        'OKX.MONUSDTP',
        '2026-06-04T18:00:00 GMT', '2026-06-04T18:30:00 GMT', '2026-06-04T18:31:00 GMT',
        None,
    ),
    (
        'coinbase_monusd_level_book_2026-06-28_150000_150500',
        'COINBASE.MONUSD',
        '2026-06-28T14:45:00 GMT', '2026-06-28T15:00:00 GMT', '2026-06-28T15:05:00 GMT',
        None,
    ),
    # The recorder verifies every book message against Kraken's checksum and
    # images its book every minute. With no warmup, replay seeds from the
    # snapshot Kraken sent on subscribe, 05:29:04. The recorder restarted
    # from 05:53:56 to 05:54:02, and the snapshot it subscribed to then
    # replaces the book.
    (
        'kraken_usdcusd_level_book_2026-11-11_053000_060000',
        'KRAKEN.USDCUSD',
        '2026-11-11T05:30:00 GMT', '2026-11-11T05:30:00 GMT', '2026-11-11T06:00:00 GMT',
        None,
    ),
    # The same recorder on a book that rests at the subscribed 1000 levels a
    # side, where about a third of Kraken's messages bring in a level without
    # naming the one it displaced and the recorder archives that removal
    # itself. 200 times the message rate of USDC/USD.
    (
        'kraken_btcusd_level_book_2026-11-11_130700_130900',
        'KRAKEN.BTCUSD',
        '2026-11-11T13:07:00 GMT', '2026-11-11T13:07:00 GMT', '2026-11-11T13:09:00 GMT',
        None,
    ),
    (
        'lighter_mon_level_book_2026-06-23_143615_143809',
        'LIGHTER.MONUSDCP',
        '2026-06-23T14:36:09 GMT', '2026-06-23T14:36:15 GMT', '2026-06-23T14:38:09 GMT',
        'crates/market_data/config/lighter-market-data.json',
    ),
]


def level_book_signals(instrument: str):
    return [
        BookField(instrument, 'bid', 'price', 0),
        BookField(instrument, 'bid', 'quantity', 0),
        BookField(instrument, 'ask', 'quantity', 0),
        BookField(instrument, 'ask', 'price', 0),
        TradeAttrImpulse(instrument, 'signed_quantity'),
        TradeAttrImpulse(instrument, 'price'),
        BookField(instrument, 'bid', 'price', 1),
        BookField(instrument, 'bid', 'quantity', 1),
        BookField(instrument, 'ask', 'quantity', 1),
        BookField(instrument, 'ask', 'price', 1),
        BookField(instrument, 'bid', 'price', 4),
        BookField(instrument, 'bid', 'quantity', 4),
        BookField(instrument, 'ask', 'quantity', 4),
        BookField(instrument, 'ask', 'price', 4),
        PriceForNotional(instrument, 10_000, 'mean', invalid_if_out_of_size=False),
    ]


def sample_level_book(output_path: Path, instrument, init_ts, start_ts, end_ts, config) -> None:
    signals = level_book_signals(instrument)
    spec = SignalSamplingSpec(
        signals=signals, output_signals=signals,
        samplers=[
            # Samples every BBO price or quantity change the feed shows.
            BookSampler(instrument, bbo_quantity_only=True),
            TradeSampler(instrument),
        ],
        init_ts=init_ts, start_ts=start_ts, end_ts=end_ts,
        output_path=str(output_path), output_format='csv',
    )
    env = {'MARKET_DATA_ROOT': FIXTURES / 'market_data'}
    if config is not None:
        env['MARKET_DATA_CONFIG'] = config
    SignalSampling.run(spec, env=env)


class LevelBookSamplingTests(unittest.TestCase):
    def test_level_book_sampling(self) -> None:
        for stem, instrument, init_ts, start_ts, end_ts, config in CASES:
            with self.subTest(instrument=instrument), TemporaryDirectory() as tmpdir:
                output = Path(tmpdir) / 'samples.csv'
                sample_level_book(output, instrument, init_ts, start_ts, end_ts, config)
                with output.open() as handle:
                    self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
                expected = FIXTURES / f'{stem}.csv'
                if os.environ.get(UPDATE_ENV) == '1':
                    expected.write_text(output.read_text())
                    continue
                self.assertEqual(output.read_text(), expected.read_text())


if __name__ == '__main__':
    unittest.main()
