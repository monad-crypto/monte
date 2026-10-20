"""Recorded public-feed contract; no network required."""
import json
from pathlib import Path
import subprocess
import unittest

REPO = Path(__file__).resolve().parents[1]
FIXTURE = Path(__file__).parent / 'fixtures' / 'hellotrade' / 'messages.jsonl'


def build_binaries():
    subprocess.run(['cargo', 'build', '-q', '-p', 'algo-mm-market-data-archive',
                    '--bin', 'hellotrade_market_data_writer', '-p', 'algo-mm-signal-sampling',
                    '--bin', 'signal_sampling'],
                   cwd=REPO, check=True)


class HelloTradeWireCaptureTests(unittest.TestCase):
    def test_recorded_book_and_trade_contract(self):
        rows = [json.loads(line) for line in FIXTURE.read_text().splitlines()]
        self.assertGreaterEqual(len(rows), 200)
        times = [int(row['received_ns']) for row in rows]
        self.assertEqual(times, sorted(times))
        books = []
        trades = []
        for row in rows:
            message = row['message']
            if message['type'] != 'marketData':
                continue
            data = message['data']
            if message['channel'] == 'orderbook':
                books.append(data)
                self.assertIn('timeStamp', data)
                for side in ('bids', 'asks'):
                    for level in data[side]:
                        self.assertGreater(float(level['price']), 0)
                        self.assertGreaterEqual(float(level['quantity']), 0)
            elif message['channel'] == 'trades':
                trades.append(data)
                self.assertIn('timestamp', data)
                self.assertIn('price', data)
                self.assertIn('quantity', data)
        self.assertGreaterEqual(len(books), 200)
        self.assertTrue(any(float(t['quantity']) > 0 for t in trades))
        self.assertTrue(any(float(t['quantity']) == 0 for t in trades))
        self.assertIn('BTC', {b['symbol'] for b in books})
        self.assertIn('NVDA', {b['symbol'] for b in books})


def sample_recorded_data(data_root, output_dir, diagnostics=None):
    import csv
    from algo_trading.signal_sampling import BookSampler, TradeSampler, SignalSampling, SignalSamplingSpec
    from algo_trading.signals import BookField, TradeAttrImpulse
    repo = REPO
    rows = []
    columns = ['timestamp', 'BP', 'BQ', 'AQ', 'AP', 'trade_signed_quantity', 'trade_price', 'book', 'trade']
    for market in json.loads((repo/'crates/market_data/config/hellotrade-market-data.json').read_text())['markets']:
        raw = market['raw_symbol']
        instrument = 'HELLOTRADE.' + market['symbol']
        files = list((data_root/'hellotrade/events'/raw).rglob('*_*.avro'))
        start = min(int(p.stem.split('_')[0]) for p in files)
        end = max(int(p.stem.split('_')[1]) for p in files)
        signals = [BookField(instrument, side, field, 0) for side,field in
                   [('bid','price'),('bid','quantity'),('ask','quantity'),('ask','price')]]
        signals += [TradeAttrImpulse(instrument,'signed_quantity'),TradeAttrImpulse(instrument,'price')]
        book, trade = BookSampler(instrument, intra_packet=True), TradeSampler(instrument, intra_packet=True)
        output = output_dir / f'{raw}.csv'
        spec = SignalSamplingSpec(signals=signals,output_signals=signals,samplers=[book,trade],
                               start_ts=start,end_ts=end,output_path=str(output),output_format='csv')
        result = SignalSampling.run(spec,binary_path=repo/'target/debug/signal_sampling',
                              env={'MARKET_DATA_ROOT':str(data_root),
                                   'MARKET_DATA_CONFIG':str(repo/'crates/market_data/config/hellotrade-market-data.json')})
        if diagnostics is not None:
            diagnostics.append(result.stderr)
        for row in csv.DictReader(output.read_text().splitlines()):
            keys=['timestamp','best_bid_price_0','best_bid_quantity_0','best_ask_quantity_0','best_ask_price_0',
                  'trade_signed_quantity','trade_price',book.id,trade.id]
            rows.append({'instrument':instrument,**dict(zip(columns,[row[k] for k in keys]))})
    rows.sort(key=lambda r:(int(r['timestamp']),r['instrument']))
    return rows


class HelloTradeSamplingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build_binaries()

    def test_wire_to_avro_to_signal_sampling(self):
        import csv
        import io
        import os
        from tempfile import TemporaryDirectory
        repo = REPO
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/'.env').write_text('')
            env={k:os.environ[k] for k in ('PATH','HOME') if k in os.environ}
            env.update(HELLOTRADE_INPUT_JSONL=str(FIXTURE.resolve()),MARKET_DATA_ROOT=str(root/'data'),
                       HELLOTRADE_MARKET_DATA_CONFIG=str(repo/'crates/market_data/config/hellotrade-market-data.json'),
                       AVRO_CODEC='null',SEGMENT_SECONDS='900',MARKET_DATA_SEGMENT_SPOOL='none')
            subprocess.run([str(repo/'target/debug/hellotrade_market_data_writer')],cwd=root,env=env,check=True,capture_output=True,text=True)
            rows=sample_recorded_data(root/'data',root)
        self.assertGreaterEqual(len(rows),200)
        self.assertTrue(any(float(r['trade_signed_quantity'])>0 for r in rows))
        self.assertTrue(any(float(r['trade_signed_quantity'])<0 for r in rows))
        output=io.StringIO();writer=csv.DictWriter(output,fieldnames=list(rows[0]),lineterminator="\n");writer.writeheader();writer.writerows(rows)
        expected=FIXTURE.parent/'signals.csv'
        if os.environ.get('UPDATE_HELLOTRADE_FIXTURE')=='1': expected.write_text(output.getvalue())
        self.assertEqual(output.getvalue().splitlines(),expected.read_text().splitlines())

    def test_archived_cancellations_preserve_observed_capture(self):
        import copy
        import os
        from tempfile import TemporaryDirectory

        # Add synthetic cancellations after positive prints in the recorded
        # capture, including initial history and live trades across symbols.
        messages = []
        corrections = 0
        for line in FIXTURE.read_text().splitlines():
            row = json.loads(line)
            messages.append(row)
            message = row['message']
            if (message.get('channel') == 'trades'
                    and float(message.get('data', {}).get('quantity', '0')) > 0):
                correction = copy.deepcopy(row)
                correction['received_ns'] = str(int(row['received_ns']) + 1)
                correction['message']['data']['quantity'] = '-' + message['data']['quantity']
                messages.append(correction)
                corrections += 1
        self.assertGreater(corrections, 1)
        times = [int(row['received_ns']) for row in messages]
        self.assertEqual(times, sorted(times))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            wire = root / 'with-cancellations.jsonl'
            wire.write_text(''.join(json.dumps(row) + '\n' for row in messages))
            (root / '.env').write_text('')
            env = {k: os.environ[k] for k in ('PATH', 'HOME') if k in os.environ}
            env.update(
                HELLOTRADE_INPUT_JSONL=str(wire),
                MARKET_DATA_ROOT=str(root / 'data'),
                HELLOTRADE_MARKET_DATA_CONFIG=str(REPO / 'crates/market_data/config/hellotrade-market-data.json'),
                AVRO_CODEC='null', SEGMENT_SECONDS='900',
                MARKET_DATA_SEGMENT_SPOOL='none',
            )
            writer = subprocess.run(
                [str(REPO / 'target/debug/hellotrade_market_data_writer')],
                cwd=root, env=env, check=True, capture_output=True, text=True,
            )
            self.assertIn('trade cancellation', writer.stderr)
            diagnostics = []
            rows = sample_recorded_data(root / 'data', root, diagnostics)
            self.assertTrue(any('trade cancellation(s)' in log for log in diagnostics))
            self.assertTrue(any('original trades remain in replay' in log for log in diagnostics))
        import csv
        self.assertGreaterEqual(len(rows), 200)
        if os.environ.get('UPDATE_HELLOTRADE_FIXTURE') != '1':
            expected = list(csv.DictReader((FIXTURE.parent / 'signals.csv').read_text().splitlines()))
            self.assertEqual(rows, expected)

    def test_canonical_catalog_mapping(self):
        from algo_trading.market_data.catalog import MarketConfigIndex,classify_partition,UnresolvedMarketError
        repo=REPO
        index=MarketConfigIndex.from_paths([repo/'crates/market_data/config/hellotrade-market-data.json'])
        for symbol in ['BTC','ETH','SOL','QQQ','SPY','NVDA','TSLA','EWY','AMZN','XAU','XAG']:
            key,stream=classify_partition(('hellotrade','events',symbol),index)
            self.assertEqual(key.instrument_id,'HELLOTRADE.'+symbol+'USDCP')
            self.assertEqual(stream,'events')
        with self.assertRaises(UnresolvedMarketError):
            classify_partition(('hellotrade','events','BTC'),MarketConfigIndex())


if __name__ == '__main__':
    unittest.main()
