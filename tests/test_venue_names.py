import unittest

from algo_trading.market_data.venue_names import canonical_instrument_id, persisted_venue
from algo_trading.signal_sampling.historical_dispatch import split_instrument


class VenueNamesTests(unittest.TestCase):
    def test_old_kuru_ids_read_as_kuru1(self) -> None:
        self.assertEqual(canonical_instrument_id("KURU.MONUSDC"), "KURU1.MONUSDC")
        for unchanged in ["KURU1.MONUSDC", "KURU2.MONUSDC", "COINBASE.MONUSD", "KURU"]:
            self.assertEqual(canonical_instrument_id(unchanged), unchanged)

    def test_persisted_paths_keep_the_old_venue_name(self) -> None:
        self.assertEqual(persisted_venue("KURU1"), "KURU")
        self.assertEqual(persisted_venue("KURU2"), "KURU2")
        self.assertEqual(split_instrument("KURU1.MONUSDC"), ("KURU", "MONUSDC"))
        self.assertEqual(split_instrument("KURU.MONUSDC"), ("KURU", "MONUSDC"))


if __name__ == "__main__":
    unittest.main()
