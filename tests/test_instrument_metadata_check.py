from __future__ import annotations

from contextlib import redirect_stdout, redirect_stderr
from decimal import Decimal
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from algo_trading.market_data import instrument_metadata_check as checker
from algo_trading.market_data import _metadata_check_sources as sources
from algo_trading.market_data import _metadata_check_other_sources as other
from algo_trading.market_data._metadata_check_common import CheckError, Client, Observation


class FakeClient:
    timeout = 1

    def __init__(self, response):
        self.response = response
        self.cache = {}
        self.calls = []

    def json(self, url, body=None):
        self.calls.append((url, body))
        return self.response


class MetadataCheckTests(unittest.TestCase):
    def test_real_catalog_covers_all_configured_markets(self):
        markets = checker.configured_markets(checker.CONFIG)
        expected = checker.catalog_multipliers(checker.CONFIG / 'instrument-metadata.json')
        self.assertEqual(len(markets), 108)
        self.assertTrue({m.instrument for m in markets} <= expected.keys())
        self.assertEqual(expected['OKX.XAUUSDTP'], Decimal('0.001'))
        self.assertTrue({m.exchange for m in markets} <= checker.FETCHERS.keys())

    def test_catalog_rejects_duplicate_and_unsupported_keys(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'metadata.json'
            path.write_text('{"schema_version":1,"schema_version":1,"instruments":{}}')
            with self.assertRaisesRegex(CheckError, 'duplicate'):
                checker.catalog_multipliers(path)
            path.write_text(json.dumps({'schema_version': 1, 'instruments': {
                'OKX.XAUUSDTP': {'quantity_multiplier': 1, '2000-01-01': {}}}}))
            with self.assertRaisesRegex(CheckError, 'unsupported metadata fields'):
                checker.catalog_multipliers(path)

    def test_invalid_metadata_fails(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'metadata.json'
            for value in [0, -1, True, 'NaN', 'Infinity', None]:
                path.write_text(json.dumps({'schema_version': 1, 'instruments': {
                    'OKX.XAUUSDTP': {'quantity_multiplier': value}}}))
                with self.subTest(value=value), self.assertRaises(CheckError):
                    checker.catalog_multipliers(path)

    def test_okx_contract_value_and_guardrails(self):
        row = {'instId': 'XAU-USDT-SWAP', 'instType': 'SWAP', 'ctType': 'linear',
               'ctVal': '0.001', 'ctMult': '1', 'ctValCcy': 'XAU', 'settleCcy': 'USDT'}
        market = {'category': 'swap', 'inst_id': row['instId']}
        client = FakeClient({'code': '0', 'data': [row]})
        self.assertEqual(sources.okx(client, market, {}).multiplier, Decimal('0.001'))
        for field, value in [('ctType', 'inverse'), ('ctMult', '2'), ('ctValCcy', 'USD'), ('settleCcy', 'BTC')]:
            with self.subTest(field=field), self.assertRaises(CheckError):
                sources.okx(FakeClient({'code': '0', 'data': [{**row, field: value}]}), market, {})
        for payload in [{'code': '500', 'data': []}, {'code': '0', 'data': []}, {'code': '0', 'data': [row, row]}]:
            with self.assertRaises(CheckError):
                sources.okx(FakeClient(payload), market, {})

    def test_lighter_id_and_multiplier_change(self):
        market = {'market_index': 92, 'symbol': 'XAU', 'market_type': 'perp'}
        row = {'market_id': 92, 'symbol': 'XAU', 'market_type': 'perp', 'multiplier': '0.01'}
        self.assertEqual(sources.lighter(FakeClient({'code': 200, 'order_book_details': [row]}), market, {}).multiplier, Decimal('0.01'))
        with self.assertRaises(CheckError):
            sources.lighter(FakeClient({'code': 200, 'order_book_details': [{**row, 'symbol': 'BTC'}]}), market, {})

    def test_bybit_uses_exact_symbol_not_truncated_bulk_listing(self):
        row = {'symbol': 'BTCUSDT', 'baseCoin': 'BTC', 'quoteCoin': 'USDT',
               'contractType': 'LinearPerpetual', 'settleCoin': 'USDT', 'lotSizeFilter': {'qtyStep': '0.001'}}
        client = FakeClient({'retCode': 0, 'result': {'category': 'linear', 'list': [row]}})
        self.assertEqual(sources.bybit(client, {'symbol': 'BTCUSDT', 'category': 'linear'}, {}).multiplier, 1)
        self.assertIn('symbol=BTCUSDT', client.calls[0][0])

    def test_binance_preserves_base_unit_convention(self):
        row = {'symbol': 'BTCUSDT', 'baseAsset': 'BTC', 'quoteAsset': 'USDT',
               'marginAsset': 'USDT', 'contractType': 'PERPETUAL', 'quantityPrecision': 3}
        market = {'symbol': 'BTCUSDT', 'category': 'perp'}
        self.assertEqual(sources.binance(FakeClient({'symbols': [row]}), market, {}).multiplier, 1)
        with self.assertRaises(CheckError):
            sources.binance(FakeClient({'symbols': [{**row, 'contractSize': '0.01'}]}), market, {})

    def test_kraken_checks_the_precisions_its_checksum_depends_on(self):
        row = {'altname': 'USDCUSD', 'wsname': 'USDC/USD', 'lot': 'unit',
               'pair_decimals': 4, 'lot_decimals': 8}
        market = {'pair': 'USDC/USD', 'symbol': 'USDCUSD', 'price_precision': 4, 'qty_precision': 8}
        payload = {'error': [], 'result': {'USDCUSD': row}}
        self.assertEqual(sources.kraken(FakeClient(payload), market, {}).multiplier, 1)
        for changed in ({'pair_decimals': 5}, {'lot_decimals': 6}, {'lot': 'lot'}):
            with self.subTest(changed=changed), self.assertRaises(CheckError):
                sources.kraken(FakeClient({'error': [], 'result': {'USDCUSD': {**row, **changed}}}), market, {})
        with self.assertRaises(CheckError):
            sources.kraken(FakeClient({'error': ['EGeneral:Internal error'], 'result': {}}), market, {})

    def test_kraken_resolves_the_rest_spelling_of_bitcoin(self):
        # Kraken's websocket v2 subscribes to BTC/USD; AssetPairs still calls
        # the same pair XBT/USD, so matching on the config pair finds nothing.
        row = {'altname': 'XBTUSD', 'wsname': 'XBT/USD', 'lot': 'unit',
               'pair_decimals': 1, 'lot_decimals': 8}
        market = {'pair': 'BTC/USD', 'symbol': 'BTCUSD', 'price_precision': 1, 'qty_precision': 8}
        payload = {'error': [], 'result': {'XXBTZUSD': row}}
        self.assertEqual(sources.kraken_wsname('BTC/USD'), 'XBT/USD')
        self.assertEqual(sources.kraken_wsname('ETH/USD'), 'ETH/USD')
        self.assertEqual(sources.kraken(FakeClient(payload), market, {}).multiplier, 1)
        with self.assertRaises(CheckError):
            sources.kraken(FakeClient(payload), {**market, 'price_precision': 2}, {})

    def test_hyperliquid_builder_dex_and_spot_identity(self):
        client = FakeClient({'universe': [{'name': 'xyz:GOLD', 'szDecimals': 4}]})
        self.assertEqual(sources.hyperliquid(client, {'coin': 'xyz:GOLD', 'symbol': 'GOLDUSDCP'}, {}).multiplier, 1)
        self.assertEqual(client.calls[0][1], {'type': 'meta', 'dex': 'xyz'})
        client = FakeClient({'universe': [{'name': '@107', 'tokens': [1, 0]}],
                             'tokens': [{'index': 0, 'name': 'USDC'}, {'index': 1, 'name': 'HYPE'}]})
        self.assertEqual(sources.hyperliquid(client, {'coin': '@107', 'symbol': 'HYPEUSDC'}, {}).multiplier, 1)

    def test_perpl_checks_wire_decimals_not_just_market_name(self):
        market = {'id': 1, 'symbol': 'BTCAUSDP', 'size_decimals': 5, 'price_decimals': 1}
        row = {'perpetual_id': 1, 'instance_id': 1, 'size_units': 'BTC', 'config': {'size_decimals': 5, 'price_decimals': 1}}
        client = FakeClient({'chain': {'chain_id': 143}, 'instances': [{'id': 1, 'address': '0xabc'}], 'markets': [row]})
        config = {'chain_id': 143, 'instance_address': '0xabc'}
        self.assertEqual(sources.perpl(client, market, config).multiplier, 1)
        row['config']['size_decimals'] = 6
        with self.assertRaisesRegex(CheckError, 'size_decimals changed'):
            sources.perpl(client, market, config)

    def test_hello_checks_quote_and_does_not_treat_precision_as_multiplier(self):
        client = FakeClient(None)
        market = {'raw_symbol': 'XAU', 'symbol': 'XAUUSDCP'}
        with patch.object(other, 'hello_instruments', return_value=[{'symbol': 'XAU', 'quoteCurrency': 'USDC', 'quantityPrecision': 8}]):
            self.assertEqual(other.hellotrade(client, market, {'markets': [market]}).multiplier, 1)

    def test_http_success_and_errors_are_cached(self):
        client = Client()
        with patch('algo_trading.market_data._metadata_check_common.urlopen', return_value=io.BytesIO(b'{"value":0.001}')) as opened:
            self.assertEqual(client.json('https://example.test')['value'], Decimal('0.001'))
            client.json('https://example.test')
            self.assertEqual(opened.call_count, 1)
        with patch('algo_trading.market_data._metadata_check_common.urlopen', side_effect=HTTPError('https://example.test/secret', 403, '', {}, None)) as opened:
            for _ in range(2):
                with self.assertRaisesRegex(CheckError, 'HTTP 403'):
                    client.json('https://example.test/secret')
            self.assertEqual(opened.call_count, 1)

    def test_failure_does_not_hide_other_changes_or_pass_unknown_venues(self):
        markets = [checker.Market(f'{e}.BTC', e, {}, {}) for e in ('A', 'B', 'UNKNOWN')]
        def fail(*args):
            raise CheckError('network unavailable')
        result = checker.run_checks(markets, {m.instrument: Decimal(1) for m in markets},
            fetchers={'A': fail, 'B': lambda *args: Observation(Decimal('0.01'), 'API')})
        self.assertEqual([r.status for r in result], ['ERROR', 'CHANGED', 'ERROR'])

    def test_fixed_checks_are_visible_and_can_be_rejected(self):
        market = checker.Market('KURU.MONUSDC', 'KURU', {}, {})
        expected = Decimal(1)
        self.assertEqual(checker.check_market(market, expected, Client(), other.fixed_units).status, 'FIXED')
        self.assertEqual(checker.check_market(market, expected, Client(), other.fixed_units, True).status, 'ERROR')
        self.assertEqual(checker.check_market(market, None, Client(), other.fixed_units).status, 'ERROR')

    def test_cli_is_read_only_and_errors_on_changes(self):
        catalog = checker.CONFIG / 'instrument-metadata.json'
        before = catalog.read_bytes()
        output = io.StringIO()
        with patch.object(checker, 'run_checks', return_value=[checker.Result('OKX.XAUUSDTP', 'CHANGED', 'quantity_multiplier catalog=0.001 observed=0.01')]), redirect_stdout(output):
            code = checker.main(['--exchanges', 'OKX'])
        self.assertEqual(code, 1)
        self.assertIn('CHANGED OKX.XAUUSDTP', output.getvalue())
        self.assertEqual(catalog.read_bytes(), before)
        with redirect_stderr(io.StringIO()):
            self.assertEqual(checker.main(['--exchanges', 'NO_SUCH_VENUE']), 1)

    def test_drake_token_decimals_are_not_contract_or_wire_multipliers(self):
        class RpcClient(FakeClient):
            def json(self, url, body=None):
                if body['method'] == 'eth_chainId':
                    return {'result': '0x8f'}
                words = [0] * 16
                words[7], words[8] = 18, 6
                return {'result': '0x' + ''.join(format(w, '064x') for w in words)}
        observation = other.drake(RpcClient(None),
            {'id': 2, 'size_scale': '10000', 'price_scale': '1000000'},
            {'chain_id': 143, 'contracts': {'platform_manager': '0xabc'}})
        self.assertEqual(observation.multiplier, 1)
        self.assertIn('not token decimals', observation.basis)

    def test_cli_success_and_api_failure_exit_codes(self):
        for status, expected in [('OK', 0), ('ERROR', 1)]:
            with self.subTest(status=status), patch.object(checker, 'run_checks', return_value=[checker.Result('OKX.XAUUSDTP', status, 'test')]), redirect_stdout(io.StringIO()):
                self.assertEqual(checker.main(['--exchanges', 'OKX']), expected)

    def test_malformed_response_is_an_error_not_a_skipped_venue(self):
        market = checker.Market('OKX.XAUUSDTP', 'OKX', {'category': 'swap', 'inst_id': 'XAU-USDT-SWAP'}, {})
        for response in [{'code': '0', 'data': ['invalid']}, {'code': '0'}, []]:
            result = checker.check_market(market, Decimal('0.001'), FakeClient(response), sources.okx)
            self.assertEqual(result.status, 'ERROR')
