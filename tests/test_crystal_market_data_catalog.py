from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from algo_trading.market_data.catalog import UnresolvedMarketError, classify_partition

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "market_data"
MONUSDC_ADDRESS = "0x39fae95717cfd4bda22317f1c124660a166b6bec"


def first_segment(market_dir: Path) -> Path:
    return sorted(market_dir.rglob("*.avro"))[0]


class CrystalMarketDataCatalogTests(unittest.TestCase):
    def test_order_by_order_market_directories_resolve_from_their_sidecars(self) -> None:
        for stream in ("incremental", "snapshot"):
            with self.subTest(stream=stream):
                segment = first_segment(FIXTURES / "crystal" / stream / MONUSDC_ADDRESS)
                result = classify_partition(("crystal", stream, MONUSDC_ADDRESS), segment_path=segment)
                self.assertIsNotNone(result)
                key, source_stream = result
                self.assertEqual(key.instrument_id, "CRYSTAL.MONUSDC")
                self.assertEqual(key.channel, "default")
                self.assertEqual(source_stream, stream)

    def test_a_market_directory_without_header_or_sidecar_is_unresolved(self) -> None:
        with TemporaryDirectory() as tmp:
            segment = Path(tmp) / "crystal/incremental/0x01/2026/09/20/100_200.avro"
            segment.parent.mkdir(parents=True)
            segment.write_bytes(b"closed")
            with self.assertRaisesRegex(
                UnresolvedMarketError, "unresolved CRYSTAL market directory crystal/incremental/0x01"
            ):
                classify_partition(("crystal", "incremental", "0x01"), segment_path=segment)

    def test_legacy_or_incomplete_paths_are_rejected(self) -> None:
        for prefix in (("crystal",), ("crystal", "MONUSDC"), ("crystal", "events", MONUSDC_ADDRESS)):
            with self.subTest(prefix=prefix):
                self.assertIsNone(classify_partition(prefix))


class DatabentoMarketDataCatalogTests(unittest.TestCase):
    def test_databento_events_market_directory(self) -> None:
        segment = first_segment(FIXTURES / "databento" / "events" / "SPY")
        result = classify_partition(("databento", "events", "SPY"), segment_path=segment)
        self.assertIsNotNone(result)
        key, stream = result
        self.assertEqual(key.instrument_id, "DATABENTO.SPY")
        self.assertEqual(key.channel, "default")
        self.assertEqual(stream, "events")
