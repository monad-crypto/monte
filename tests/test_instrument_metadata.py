"""Keep the metadata catalog complete as venue configs gain instruments."""
import json
from pathlib import Path
import unittest

CONFIG = Path(__file__).resolve().parents[1] / 'crates/market_data/config'


class InstrumentMetadataTests(unittest.TestCase):
    def test_every_configured_instrument_has_initial_metadata(self):
        metadata = json.loads((CONFIG / 'instrument-metadata.json').read_text())
        self.assertEqual(metadata['schema_version'], 1)
        expected = set()
        for path in CONFIG.glob('*-market-data.json*'):
            exchange = path.name.split('-')[0].upper()
            for market in json.loads(path.read_text())['markets']:
                symbol = market.get('symbol')
                if exchange == 'OKX':
                    symbol = market['inst_id'].replace('-SWAP', '').replace('-', '')
                    if market['category'] == 'swap':
                        symbol += 'P'
                elif exchange in ('BINANCE', 'BYBIT'):
                    if market['category'] != 'spot':
                        symbol += 'P'
                elif exchange == 'LIGHTER':
                    if market['market_type'] == 'perp':
                        symbol += 'USDCP'
                elif exchange == 'KURU':
                    symbol = symbol.replace('/', '').upper()
                instrument = f'{exchange}.{symbol}'
                expected.add(instrument)
                with self.subTest(instrument=instrument):
                    self.assertGreater(
                        metadata['instruments'][instrument]['quantity_multiplier'], 0)
        # Delisted instruments may remain in the catalog for historical replay.
        self.assertTrue(expected <= metadata['instruments'].keys())
