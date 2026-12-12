"""Travix perpetual market data signal sampling and catalog tests on live-recorded staging data."""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_data.catalog import classify_partition
from monte.signal_sampling import (
    BookSampler,
    SignalSampling,
    SignalSamplingSpec,
)
from monte.signals import BookField
from tests.signal_sampling_fixture import assert_matches_fixture

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURES_DIR = REPO / "tests" / "fixtures"

BTC_START_NS = 1797029825060922517
BTC_END_NS = 1797029845535211461
MON_START_NS = 1797029825060922517
MON_END_NS = 1797029845533755508


def _sample_instrument(
    instrument: str, start_ns: int, end_ns: int, output_path: Path
) -> str:
    signals = [
        BookField(instrument, "bid", "price", 0),
        BookField(instrument, "bid", "quantity", 0),
        BookField(instrument, "ask", "quantity", 0),
        BookField(instrument, "ask", "price", 0),
    ]
    sampler = BookSampler(instrument)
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


class TravixSignalSamplingTests(unittest.TestCase):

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
        self.assertGreater(len(rows), 5, f"{instrument} expected multiple book updates")

        for row in rows:
            bp = float(row["best_bid_price_0"])
            bq = float(row["best_bid_quantity_0"])
            aq = float(row["best_ask_quantity_0"])
            ap = float(row["best_ask_price_0"])
            self.assertGreater(bp, 0.0)
            self.assertGreater(ap, bp, f"{instrument} crossed/locked at {row['timestamp']}")
            self.assertGreater(bq, 0.0)
            self.assertGreater(aq, 0.0)

        assert_matches_fixture(self, csv1, FIXTURES_DIR / fixture_name)

    def test_travix_btcusdcp_signal_sampling(self) -> None:
        self._assert_invariants_and_fixture(
            "TRAVIX.BTCUSDCP",
            BTC_START_NS,
            BTC_END_NS,
            "travix_btcusdcp_2026-12-11.csv",
        )

    def test_travix_monusdcp_signal_sampling(self) -> None:
        self._assert_invariants_and_fixture(
            "TRAVIX.MONUSDCP",
            MON_START_NS,
            MON_END_NS,
            "travix_monusdcp_2026-12-11.csv",
        )

    def test_travix_catalog_classify_partition(self) -> None:
        seg = (
            MARKET_DATA_ROOT
            / "travix"
            / "events"
            / "MONUSDCP"
            / "2026"
            / "12"
            / "11"
            / f"{MON_START_NS}_{MON_END_NS}.avro"
        )
        classified = classify_partition(
            ("travix", "events", "MONUSDCP"),
            segment_path=seg,
        )
        self.assertIsNotNone(classified)
        partition, stream = classified
        self.assertEqual(partition.exchange, "TRAVIX")
        self.assertEqual(partition.instrument, "MONUSDCP")
        self.assertEqual(partition.instrument_id, "TRAVIX.MONUSDCP")
        self.assertEqual(stream, "events")


if __name__ == "__main__":
    unittest.main()
