"""Pin native update time against the prior composition on recorded market packets."""
from decimal import Decimal
import csv
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from monte.signal_sampling import ClockSampler, SignalSampling, SignalSamplingSpec
from monte.signals import BookField, Expression, Hold, MarketDataCounter, MarketDataTimestamp, Now, PreviousPacket
from tests.signal_sampling_fixture import assert_matches_fixture

ROOT=Path(__file__).resolve().parents[1]
INSTRUMENT='BINANCE.MONUSDTP'

class MarketDataTimestampSamplingTests(unittest.TestCase):
    def test_native_time_matches_legacy_composition_and_holds_on_clocks(self):
        stamp=MarketDataTimestamp(INSTRUMENT)
        counter=MarketDataCounter(INSTRUMENT,'packets')
        legacy=Hold(Now(),Expression('s0>s1',[counter,PreviousPacket(counter)]))
        bid=BookField(INSTRUMENT,'bid','price',0);ask=BookField(INSTRUMENT,'ask','price',0)
        with TemporaryDirectory() as directory:
            output=Path(directory)/'samples.csv'
            signals=[stamp,legacy,bid,ask]
            spec=SignalSamplingSpec(signals=signals,output_signals=signals,
                samplers=[ClockSampler(interval_ms=1000)],
                init_ts='2026-06-23T09:00:00 GMT',start_ts='2026-06-23T09:00:00 GMT',
                end_ts='2026-06-23T09:05:00 GMT',output_path=str(output),output_format='csv')
            SignalSampling.run(spec,env={'MARKET_DATA_ROOT':ROOT/'tests/fixtures/market_data'})
            text=output.read_text();rows=list(csv.DictReader(io.StringIO(text)))
            self.assertGreaterEqual(len(rows),200)
            observed=[]
            for row in rows:
                value=Decimal(row[stamp.id]);old=row[legacy.id]
                if old:self.assertEqual(value,Decimal(old))
                self.assertLessEqual(value,int(row['timestamp']))
                observed.append(value)
            self.assertEqual(observed,sorted(observed))
            assert_matches_fixture(self,text,ROOT/'tests/fixtures/market_data_timestamp_2026-06-23.csv',min_rows=200)
