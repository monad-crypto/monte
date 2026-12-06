"""Gate (gate.io) spot and USDT perpetual signal sampling tests on recorded data."""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from algo_trading.signal_sampling import (
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from algo_trading.signals import BookField, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURES_DIR = REPO / "tests" / "fixtures"

SPOT_START_NS = 1796598479035496917
SPOT_END_NS = 1796598544646882653
PERP_START_NS = 1796598479855135089
PERP_END_NS = 1796598545484269590


def _sample_instrument(
    instrument: str, start_ns: int, end_ns: int, output_path: Path
) -> str:
    signals = [
        BookField(instrument, "bid", "price", 0),
        BookField(instrument, "bid", "quantity", 0),
        BookField(instrument, "ask", "quantity", 0),
        BookField(instrument, "ask", "price", 0),
        TradeAttrImpulse(instrument, "signed_quantity"),
        TradeAttrImpulse(instrument, "price"),
    ]
    sampler = TradeSampler(instrument)
    spec = SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=[sampler],
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=str(output_path),
        output_format="csv",
    )
    SignalSampling.run(
        spec,
        env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
    )
    return output_path.read_text(encoding="utf-8")


class GateSignalSamplingTests(unittest.TestCase):

    def _assert_invariants_and_fixture(
        self,
        instrument: str,
        start_ns: int,
        end_ns: int,
        fixture_name: str,
    ) -> None:
        with TemporaryDirectory() as tmp:
            out1 = Path(tmp) / "run1.csv"
            out2 = Path(tmp) / "run2.csv"
            csv1 = _sample_instrument(instrument, start_ns, end_ns, out1)
            csv2 = _sample_instrument(instrument, start_ns, end_ns, out2)

        # Replay must be byte-for-byte deterministic.
        self.assertEqual(csv1, csv2)

        rows = list(csv.DictReader(csv1.splitlines()))
        self.assertGreaterEqual(len(rows), 200, f"{instrument} needs >= 200 rows")

        has_buy = False
        has_sell = False
        for row in rows:
            bp = float(row["best_bid_price_0"])
            bq = float(row["best_bid_quantity_0"])
            aq = float(row["best_ask_quantity_0"])
            ap = float(row["best_ask_price_0"])
            sq = float(row["trade_signed_quantity"])
            tp = float(row["trade_price"])
            self.assertGreater(bp, 0.0)
            self.assertGreater(ap, bp, f"{instrument} crossed/locked at {row['timestamp']}")
            self.assertGreater(bq, 0.0)
            self.assertGreater(aq, 0.0)
            self.assertGreater(tp, 0.0)
            self.assertNotEqual(sq, 0.0)
            if sq > 0.0:
                has_buy = True
            else:
                has_sell = True
        self.assertTrue(has_buy, f"{instrument} missing buy trades")
        self.assertTrue(has_sell, f"{instrument} missing sell trades")

        assert_matches_fixture(self, csv1, FIXTURES_DIR / fixture_name)

    def test_gate_spot_btcusdt_signal_sampling(self) -> None:
        self._assert_invariants_and_fixture(
            "GATE.BTCUSDT",
            SPOT_START_NS,
            SPOT_END_NS,
            "gate_spot_btcusdt_2026-12-06.csv",
        )

    def test_gate_perp_btcusdtp_signal_sampling(self) -> None:
        self._assert_invariants_and_fixture(
            "GATE.BTCUSDTP",
            PERP_START_NS,
            PERP_END_NS,
            "gate_perp_btcusdtp_2026-12-06.csv",
        )


if __name__ == "__main__":
    unittest.main()
