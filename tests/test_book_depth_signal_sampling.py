"""Sample `BookDepth` and `DepthImbalanceFitSignal` on real Binance MON/USDT perp data.

One tick of 0.00001 on a $0.02 instrument is about 5 bps, so the depths are
10, 25, and 50 bps: roughly two, five, and ten ticks from each side's best
price. Rows come from every trade, and from every packet where the 10 bps
imbalance has moved by at least 0.3 since the last such row; wider depths
move much less. The top-of-book imbalance is alongside for comparison.
"""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from algo_trading.fit_signals import DepthImbalanceFitSignal, TopOfBookImbalanceFitSignal
from algo_trading.signal_sampling import (
    EOPSignalSampler, SignalSampling, SignalSamplingSpec, TradeSampler,
)
from algo_trading.signals import BookDepth, BookField, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "binance_perp_monusdt_book_depth_2026-06-23_090000_090500"
INSTRUMENT = "BINANCE.MONUSDTP"
DEPTHS_BPS = (10, 25, 50)

BID = BookField(INSTRUMENT, "bid", "price", 0)
BID_QUANTITY = BookField(INSTRUMENT, "bid", "quantity", 0)
ASK_QUANTITY = BookField(INSTRUMENT, "ask", "quantity", 0)
ASK = BookField(INSTRUMENT, "ask", "price", 0)
DEPTH = {
    (side, bps): BookDepth(INSTRUMENT, side, bps)
    for bps in DEPTHS_BPS
    for side in ("bid", "ask")
}
BID_NOTIONAL_25 = BookDepth(INSTRUMENT, "bid", 25, "notional")
IMBALANCE = {
    bps: DepthImbalanceFitSignal(INSTRUMENT, bps).get_signal() for bps in DEPTHS_BPS
}
TOP_IMBALANCE = TopOfBookImbalanceFitSignal(INSTRUMENT).get_signal()


def sampling_spec(output_path):
    fields = [
        BID,
        BID_QUANTITY,
        ASK_QUANTITY,
        ASK,
        TradeAttrImpulse(INSTRUMENT, "signed_quantity"),
        TradeAttrImpulse(INSTRUMENT, "price"),
        *DEPTH.values(),
        BID_NOTIONAL_25,
        TOP_IMBALANCE,
        *IMBALANCE.values(),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            TradeSampler(instrument=INSTRUMENT),
            EOPSignalSampler(IMBALANCE[10], 0.3, "relative"),
        ],
        start_ts="2026-06-23T09:00:00 GMT",
        end_ts="2026-06-23T09:05:00 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


class BookDepthSignalSamplingTests(unittest.TestCase):
    def test_book_depth_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            assert_matches_fixture(self, output.read_text(), FIXTURES / f"{STEM}.csv")

    def test_fixture_values_match_their_definitions(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)
        columns = {
            BID.id: "best_bid_price_0",
            BID_QUANTITY.id: "best_bid_quantity_0",
            ASK_QUANTITY.id: "best_ask_quantity_0",
            ASK.id: "best_ask_price_0",
        }

        def number(row, signal):
            column = columns.get(signal.id, signal.id)
            value = row[column]
            self.assertNotIn(value, ("", "nan"), f"{column} at {row['timestamp']}")
            return float(value)

        deeper_than_top = set()
        for row in rows:
            top = {"bid": number(row, BID_QUANTITY), "ask": number(row, ASK_QUANTITY)}
            for side in ("bid", "ask"):
                depths = [number(row, DEPTH[(side, bps)]) for bps in DEPTHS_BPS]
                # Every depth includes the best level, and a wider limit
                # never counts less.
                self.assertLessEqual(top[side], depths[0])
                self.assertEqual(depths, sorted(depths))
                if depths[-1] > top[side]:
                    deeper_than_top.add(side)
            for bps in DEPTHS_BPS:
                bid = number(row, DEPTH[("bid", bps)])
                ask = number(row, DEPTH[("ask", bps)])
                self.assertAlmostEqual(
                    number(row, IMBALANCE[bps]), (bid - ask) / (bid + ask), places=5
                )
            # Notional depth is quantity times prices between the limit and
            # the best bid.
            bid_price = number(row, BID)
            bid_25 = number(row, DEPTH[("bid", 25)])
            notional = number(row, BID_NOTIONAL_25)
            self.assertLessEqual(notional, bid_25 * bid_price + 1e-3)
            self.assertGreaterEqual(notional, bid_25 * bid_price * (1 - 0.0025) - 1e-3)
        # The wider depths see past the best level on both sides.
        self.assertEqual(deeper_than_top, {"bid", "ask"})


if __name__ == "__main__":
    unittest.main()
