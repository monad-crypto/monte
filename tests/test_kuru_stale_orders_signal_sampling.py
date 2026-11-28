"""Sample a real Kuru stale bid before and after crossing market evidence."""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import unittest

from algo_trading.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec, TradeSampler
from algo_trading.signals import BookField, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

FIXTURES = Path(__file__).parent / 'fixtures'
EXPECTED = FIXTURES / 'kuru_monusdc_stale_bid_2026-08-06_132000_132900.csv'


def sample_stale_bid(output_path: Path) -> None:
    instrument = 'KURU1.MONUSDC'
    fields = [
        BookField(instrument, 'bid', 'price', 0),
        BookField(instrument, 'bid', 'quantity', 0),
        BookField(instrument, 'ask', 'quantity', 0),
        BookField(instrument, 'ask', 'price', 0),
        TradeAttrImpulse(instrument, 'signed_quantity'),
        TradeAttrImpulse(instrument, 'price'),
    ]
    spec = SignalSamplingSpec(
        signals=fields, output_signals=fields,
        samplers=[BookSampler(instrument), TradeSampler(instrument)],
        init_ts='2026-08-06T13:16:00 GMT',
        start_ts='2026-08-06T13:20:00 GMT',
        end_ts='2026-08-06T13:29:00 GMT',
        output_path=str(output_path), output_format='csv',
    )
    SignalSampling.run(spec, env={'MARKET_DATA_ROOT': FIXTURES / 'market_data'})


class KuruStaleOrdersSamplingTests(unittest.TestCase):
    def test_stale_bid_sampling(self) -> None:
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / 'samples.csv'
            sample_stale_bid(output)
            with output.open() as handle:
                self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
            assert_matches_fixture(self, output.read_text(), EXPECTED)
