"""Sample, at each OKX MON/USDT trade, how long ago COINBASE.MONUSD last traded.

`Hold(Now(), TradeAttrImpulse(COINBASE.MONUSD, price))` latches `now_ns` on
each Coinbase trade, so `Now() - Hold(...)` is the age of the last Coinbase
trade, in seconds. Replay stamps both venues' packets with the recorder's
receive time, and both were recorded on one host, so the age reads one clock.

The window, 2026-10-29 20:44-20:46 UTC, is a MON burst: about 1,900 OKX spot
trades against 118 on Coinbase. The OKX recorder restarted at 20:43:40, so its
book is seeded from that subscribe snapshot. The Coinbase data, cut from
20:43:00, holds no snapshot; only its trades are read. Set
``REGENERATE_SIGNAL_SAMPLING_FIXTURES=1`` to rewrite the CSV.
"""
import csv
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from algo_trading.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from algo_trading.signals import BookField, Expression, Hold, Now, TradeAttrImpulse

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "okx_monusdt_coinbase_trade_age_2026-10-29_204400_204600"
INSTRUMENT = "OKX.MONUSDT"
REF_INSTRUMENT = "COINBASE.MONUSD"


def last_ref_trade_ns():
    return Hold(Now(), TradeAttrImpulse(REF_INSTRUMENT, "price"))


def sampling_spec(output_path):
    fields = [
        BookField(INSTRUMENT, "bid", "price", 0),
        BookField(INSTRUMENT, "bid", "quantity", 0),
        BookField(INSTRUMENT, "ask", "quantity", 0),
        BookField(INSTRUMENT, "ask", "price", 0),
        TradeAttrImpulse(INSTRUMENT, "signed_quantity"),
        TradeAttrImpulse(INSTRUMENT, "price"),
        Now(),
        last_ref_trade_ns(),
        Expression("(s0 - s1) / 1000000000", [Now(), last_ref_trade_ns()]),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[TradeSampler(instrument=INSTRUMENT)],
        start_ts="2026-10-29T20:44:00 GMT",
        end_ts="2026-10-29T20:46:00 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


class CoinbaseTradeAgeSignalSamplingTests(unittest.TestCase):
    def test_coinbase_trade_age_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("KURU2_TEST_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            expected = FIXTURES / f"{STEM}.csv"
            if os.environ.get("REGENERATE_SIGNAL_SAMPLING_FIXTURES") == "1":
                expected.write_text(output.read_text())
            self.assertEqual(output.read_text(), expected.read_text())

    def test_age_is_now_minus_last_coinbase_trade(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)

        def column(prefix):
            return next(name for name in rows[0] if name.startswith(prefix))

        now, last_trade, age = column("Now"), column("Hold"), column("Expression")
        for row in rows:
            self.assertEqual(row[now], row["timestamp"])
            self.assertLessEqual(int(row[last_trade]), int(row[now]))
            self.assertTrue(math.isclose(
                float(row[age]),
                (int(row[now]) - int(row[last_trade])) / 1_000_000_000,
                abs_tol=1e-6,
            ))
        # The held time moves only forward, and does move: Coinbase trades
        # land between OKX trades.
        held = [int(row[last_trade]) for row in rows]
        self.assertEqual(held, sorted(held))
        self.assertGreater(len(set(held)), 50)
