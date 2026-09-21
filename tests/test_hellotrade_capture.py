"""Recorded public-feed contract; no network required."""
import json
from pathlib import Path
import unittest

FIXTURE = Path(__file__).parent / 'fixtures' / 'hellotrade' / 'messages.jsonl'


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


if __name__ == '__main__':
    unittest.main()
