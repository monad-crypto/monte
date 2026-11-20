import csv
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from algo_trading.market_data.legacy_market import render_sidecar, sidecar_payload
from algo_trading.market_data.metadata_db import ingest_segment_spool, write_local_segments_csv, write_manifest_segments_csv


def write_sidecar(market_dir: Path, instrument: str, market: dict) -> None:
    market_dir.mkdir(parents=True, exist_ok=True)
    (market_dir / 'legacy-market.json').write_text(render_sidecar(sidecar_payload(
        venue=market_dir.parts[-3], instrument=instrument, market=market, venue_config={})))


class KuruImportIdentityTests(unittest.TestCase):
    def test_missing_mapping_stays_pending_then_retries_with_a_sidecar(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, spool = root / 'data', root / 'spool'
            spool.mkdir()
            paths = ['kuru/incremental/0xabc/2026/09/20/100_200.avro',
                     'binance/spot/events/MONUSDT/2026/09/20/100_200.avro']
            write_sidecar(data / 'binance/spot/events/MONUSDT', 'BINANCE.MONUSDT',
                          {'category': 'spot', 'symbol': 'MONUSDT'})
            for n, name in enumerate(paths):
                path = data / name
                path.parent.mkdir(parents=True)
                path.write_bytes(b'closed')
                (spool / f'{n}.json').write_text(json.dumps({'local_path': str(path)}))
            rows = []
            def runner(argv, **kwargs):
                script = Path(argv[-1]).read_text()
                # The generated upsert script references the temporary CSV.
                import re
                csv_path = re.search(r"FROM '([^']+)'", script).group(1)
                with open(csv_path) as handle:
                    rows.extend(csv.DictReader(handle))
                return subprocess.CompletedProcess(argv, 0, '', '')
            options = dict(market_data_root=data, spool_root=spool,
                           database_url='postgresql://user:pass@example/db',
                           runner=runner)
            with self.assertLogs('algo_trading.market_data.metadata_db', level='ERROR') as logs:
                result = ingest_segment_spool(**options)
            self.assertEqual(result.segment_rows, 1)
            self.assertTrue((spool / '0.json').exists())
            self.assertFalse((spool / '1.json').exists())
            self.assertIn('0xabc', logs.output[0])
            self.assertIn('legacy-market.json', logs.output[0])
            self.assertEqual(rows[0]['instrument_id'], 'BINANCE.MONUSDT')
            write_sidecar(data / 'kuru/incremental/0xabc', 'KURU.MONUSDC',
                          {'address': '0xAbC', 'symbol': 'MON/USDC'})
            result = ingest_segment_spool(**options)
            self.assertEqual(result.segment_rows, 1)
            self.assertFalse((spool / '0.json').exists())
            self.assertEqual(rows[-1]['instrument_id'], 'KURU.MONUSDC')
            self.assertEqual(rows[-1]['venue_symbol'], 'MONUSDC')
            self.assertEqual(rows[-1]['object_key'], 'market-data/v1/' + paths[0])

    def test_bulk_import_rejects_unknown_address(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / 'kuru/snapshot/0xunknown/2026/09/20/100_200.avro'
            path.parent.mkdir(parents=True)
            path.write_bytes(b'closed')
            with self.assertRaisesRegex(ValueError, 'unresolved KURU market directory kuru/snapshot/0xunknown'):
                write_local_segments_csv(market_data_root=root, output_path=root / 'out.csv')

    def test_manifest_import_resolves_legacy_address_label(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            address = '0x065c9d28e428a0db40191a54d33d5b7c71a9c394'
            (root / 'manifest.json').write_text(json.dumps({
                'exchange': 'KURU', 'instrument_id': 'KURU.' + address,
                'instrument': address, 'date': '2026-09-20',
                'segments': [{'closed': True, 'start_ns': 100, 'end_ns': 200,
                              'path': f'kuru/incremental/{address}/2026/09/20/100_200.avro'}],
            }))
            # The segment is not local; its market directory's sidecar is.
            write_sidecar(root / 'kuru/incremental' / address, 'KURU.MONUSDC',
                          {'address': address, 'symbol': 'MON/USDC'})
            write_manifest_segments_csv(catalog_root=root, market_data_root=root, output_path=root / 'out.csv')
            with (root / 'out.csv').open() as handle:
                row = next(csv.DictReader(handle))
            self.assertEqual(row['instrument_id'], 'KURU.MONUSDC')
            self.assertEqual(row['venue_symbol'], 'MONUSDC')
