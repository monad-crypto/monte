import unittest

from algo_trading.market_data.catalog import (
    MarketConfigIndex,
    UnresolvedMarketError,
    _catalog_config_paths,
    classify_partition,
)

MONUSDC_ADDRESS = "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc"


def default_config_index() -> MarketConfigIndex:
    return MarketConfigIndex.from_paths(_catalog_config_paths([], include_default_configs=True))


class CrystalMarketDataCatalogTests(unittest.TestCase):
    def setUp(self) -> None:
        self.index = default_config_index()

    def test_order_by_order_partitions_resolve_market_address(self) -> None:
        for stream in ("incremental", "snapshot"):
            for address in (MONUSDC_ADDRESS, MONUSDC_ADDRESS.lower()):
                with self.subTest(stream=stream, address=address):
                    result = classify_partition(("crystal", stream, address), self.index)
                    self.assertIsNotNone(result)
                    key, source_stream = result
                    self.assertEqual(key.instrument_id, "CRYSTAL.MONUSDC")
                    self.assertEqual(key.channel, "default")
                    self.assertEqual(source_stream, stream)

    def test_unconfigured_market_address_is_unresolved(self) -> None:
        with self.assertRaisesRegex(UnresolvedMarketError, "unresolved CRYSTAL market 0x01"):
            classify_partition(("crystal", "incremental", "0x01"), self.index)

    def test_legacy_or_incomplete_partitions_are_rejected(self) -> None:
        for prefix in (("crystal",), ("crystal", "MONUSDC"), ("crystal", "events", MONUSDC_ADDRESS)):
            with self.subTest(prefix=prefix):
                self.assertIsNone(classify_partition(prefix, self.index))


class DatabentoMarketDataCatalogTests(unittest.TestCase):
    def test_databento_events_partition(self) -> None:
        result = classify_partition(("databento", "events", "SPY"), default_config_index())
        self.assertIsNotNone(result)
        key, stream = result
        self.assertEqual(key.instrument_id, "DATABENTO.SPY")
        self.assertEqual(key.channel, "default")
        self.assertEqual(stream, "events")
