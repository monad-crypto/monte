"""Capture before/after the ABI upgrade, with expiry, renewal and queue changes."""
import csv
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from algo_trading.capture import Capturer, ClockSampler, DataCaptureSpec, TradeSampler
from algo_trading.signals import BookField, TradeAttrImpulse
from tests.perpl_rpc_fixture import FIRST_BLOCK, LAST_OFFSET, START, rpc_server

REPO = Path(__file__).resolve().parents[1]
FIXTURE = REPO / 'tests/fixtures/perpl_book'


def build_binaries():
    subprocess.run(['cargo', 'build', '-q', '-p', 'algo-mm-market-data-backfill',
                    '--bin', 'perpl_backfill', '-p', 'algo-mm-signal-dump', '--bin', 'signal_dump'],
                   cwd=REPO, check=True)


def write_fixture(root, span=241, end_offset=LAST_OFFSET):
    (root / ".env").write_text("")  # Stop dotenv from searching parent directories.
    with rpc_server() as url:
        # Do not inherit deployment credentials, publishers, or .env settings.
        env = {k: os.environ[k] for k in ('PATH', 'HOME') if k in os.environ}
        env.update(RPC_URL=url, RPC_WEBSOCKET_URL='ws://127.0.0.1:1',
                   PERPL_MARKET_DATA_CONFIG=str(REPO/'crates/market_data/config/perpl-market-data.json'),
                   MARKET_DATA_ROOT=str(root/'market_data'), START_BLOCK=str(FIRST_BLOCK),
                   END_BLOCK=str(FIRST_BLOCK+end_offset),
                   BATCH_BLOCKS=str(span), AVRO_CODEC='null',
                   MARKET_DATA_SEGMENT_SPOOL='none')
        subprocess.run([str(REPO/'target/debug/perpl_backfill')], cwd=root, env=env,
                       check=True, capture_output=True, text=True)


def capture_fixture(root):
    instrument = 'PERPL.MONAUSDP'
    signals = [BookField(instrument, side, field, 0)
               for side, field in [('bid','price'), ('bid','quantity'),
                                   ('ask','quantity'), ('ask','price')]]
    signals += [TradeAttrImpulse(instrument,'signed_quantity'), TradeAttrImpulse(instrument,'price')]
    out = root/'capture.csv'
    spec = DataCaptureSpec(signals=signals, capture_signals=signals,
                           samplers=[ClockSampler(500), TradeSampler(instrument, intra_packet=True)],
                           start_ts=(START+1)*10**9, end_ts=(START+240)*10**9,
                           output_path=str(out), output_format='csv')
    Capturer.capture_data(spec, binary_path=REPO/'target/debug/signal_dump',
                          env={'MARKET_DATA_ROOT':str(root/'market_data')})
    return out.read_text()


class PerplBookCaptureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build_binaries()

    def test_upgrade_and_expiry_capture(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_fixture(root)
            capture = capture_fixture(root)
            self.assertGreaterEqual(len(list(csv.DictReader(capture.splitlines()))),200)
            expected = FIXTURE/'book.csv'
            # Explicit regeneration only; normal runs never rewrite baselines.
            if os.environ.get('REGENERATE_PERPL_CAPTURE') == '1':
                expected.parent.mkdir(parents=True, exist_ok=True)
                expected.write_text(capture)
            self.assertEqual(capture.splitlines(), expected.read_text().splitlines())

    def test_request_size_does_not_change_capture(self):
        # Capture must not depend on how many blocks each eth_getLogs covers.
        # A bounded backfill neither reads nor writes a checkpoint, so there is
        # no resume to exercise here; the engine's own tests cover follow-mode
        # restarts, and expired-order metadata surviving a checkpoint is
        # covered by the Perpl regression tests.
        captures = []
        for span in (241, 17):
            with self.subTest(span=span), TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_fixture(root, span=span)
                captures.append(capture_fixture(root).splitlines())
        self.assertEqual(captures[0], captures[1])

    def test_expected_book_transitions_and_trades(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_fixture(root)
            rows = list(csv.DictReader(capture_fixture(root).splitlines()))
        # Independent protocol expectations, checked at every captured sample.
        # time, bid price, bid quantity, ask quantity, ask price
        transitions = [
            (0,99,100,100,101), (30,95,350,100,101), (40,99,80,100,101),
            (50,99,70,100,101), (75,99,70,100,110), (85,99,70,60,102),
            (100,96,100,60,102), (105,96,100,100,110), (121,98,120,100,110),
            (122,98,120,90,103), (125,98,130,90,103), (130,98,130,70,103),
            (140,98,130,30,102), (145,98,130,70,103), (155,96,100,70,103),
            (170,96,100,60,103),
        ]
        trades = []
        for row in rows:
            time = (int(row['timestamp'])-START*10**9)/10**9
            expected = next(t[1:] for t in reversed(transitions) if t[0] <= time)
            actual = tuple(float(row[k]) for k in ('best_bid_price_0','best_bid_quantity_0','best_ask_quantity_0','best_ask_price_0'))
            self.assertEqual(actual,expected, f'at second {time}')
            if float(row['trade_signed_quantity']):
                trades.append((time,float(row['trade_signed_quantity']),float(row['trade_price'])))
        self.assertEqual(trades,[(50,-10,99),(130,20,103),(145,5,102),(170,10,103)])


if __name__ == '__main__':
    unittest.main()
