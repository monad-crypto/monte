"""Sample relative-price fit signals pricing KURU1.MONUSDC against BYBIT.MONUSDTP.

Both legs walk $10,000 of book. Around 15:00 UTC on 2026-06-28 the Kuru MON
book often holds less than that within 25 bps of the best price, so the traded
leg's walk reaches past 25 bps while the Bybit leg's does not. The default
max_depth_bps=25 prices that depth at the limit; the max_depth_bps=None
variants walk the whole book.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import os
import unittest

from algo_trading.fit_signals import (
    AutoRatioRelativePriceFitSignal,
    StaticRatioRelativePriceFitSignal,
)
from algo_trading.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from algo_trading.signals import BookField, PriceForNotional, TradeAttrImpulse

FIXTURES = Path(__file__).parent / 'fixtures'
EXPECTED = FIXTURES / 'kuru_monusdc_relative_price_2026-06-28_145100_152100.csv'
INSTRUMENT = 'KURU1.MONUSDC'
REF_INSTRUMENT = 'BYBIT.MONUSDTP'
NOTIONAL = 10_000


def relative_price_signals():
    return [
        BookField(INSTRUMENT, 'bid', 'price', 0),
        BookField(INSTRUMENT, 'bid', 'quantity', 0),
        BookField(INSTRUMENT, 'ask', 'quantity', 0),
        BookField(INSTRUMENT, 'ask', 'price', 0),
        TradeAttrImpulse(INSTRUMENT, 'signed_quantity'),
        TradeAttrImpulse(INSTRUMENT, 'price'),
        PriceForNotional(INSTRUMENT, NOTIONAL, 'mean', invalid_if_out_of_size=False),
        PriceForNotional(REF_INSTRUMENT, NOTIONAL, 'mean', invalid_if_out_of_size=False),
        StaticRatioRelativePriceFitSignal(
            INSTRUMENT, REF_INSTRUMENT, NOTIONAL, NOTIONAL, 20,
        ).get_signal(),
        AutoRatioRelativePriceFitSignal(
            INSTRUMENT, REF_INSTRUMENT, NOTIONAL, NOTIONAL, 20,
        ).get_signal(),
        PriceForNotional(
            INSTRUMENT, NOTIONAL, 'mean', invalid_if_out_of_size=False, max_depth_bps=25,
        ),
        StaticRatioRelativePriceFitSignal(
            INSTRUMENT, REF_INSTRUMENT, NOTIONAL, NOTIONAL, 20, max_depth_bps=None,
        ).get_signal(),
        AutoRatioRelativePriceFitSignal(
            INSTRUMENT, REF_INSTRUMENT, NOTIONAL, NOTIONAL, 20, max_depth_bps=None,
        ).get_signal(),
    ]


def sample_relative_price(output_path: Path, signals) -> None:
    spec = SignalSamplingSpec(
        signals=signals, output_signals=signals,
        samplers=[TradeSampler(INSTRUMENT), TradeSampler(REF_INSTRUMENT)],
        init_ts='2026-06-28T14:46:00 GMT',
        start_ts='2026-06-28T14:51:00 GMT',
        end_ts='2026-06-28T15:21:00 GMT',
        output_path=str(output_path), output_format='csv',
    )
    SignalSampling.run(spec, env={'MARKET_DATA_ROOT': FIXTURES / 'market_data'})


class RelativePriceSamplingTests(unittest.TestCase):
    def test_relative_price_sampling(self) -> None:
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / 'samples.csv'
            sample_relative_price(output, relative_price_signals())
            with output.open() as handle:
                self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
            if os.environ.get('UPDATE_RELATIVE_PRICE_FIXTURE') == '1':
                EXPECTED.write_text(output.read_text())
                return
            self.assertEqual(output.read_text(), EXPECTED.read_text())


if __name__ == '__main__':
    unittest.main()
