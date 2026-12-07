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


XAU_SWAP = {'instId': 'XAU-USDT-SWAP', 'instType': 'SWAP', 'ctType': 'linear',
            'ctVal': '0.001', 'ctMult': '1', 'ctValCcy': 'XAU', 'settleCcy': 'USDT'}


class MetadataCheckTests(unittest.TestCase):
    def test_real_catalog_has_only_entries_a_venue_can_check(self):
        expected = checker.catalog_multipliers(checker.CATALOG)
        self.assertEqual(expected['GATE.BTCUSDTP'], Decimal('0.0001'))
        self.assertEqual(expected['GATE.ETHUSDTP'], Decimal('0.01'))
        self.assertEqual(expected['OKX.XAUUSDTP'], Decimal('0.001'))
        self.assertTrue({i.partition('.')[0] for i in expected} <= sources.FETCHERS.keys())
        # Gate and OKX spot size in the base, so have no entries.
        self.assertFalse([i for i in expected if i.startswith('GATE.') and not i.endswith('P')])
        self.assertFalse([i for i in expected if i.startswith('OKX.') and not i.endswith('P')])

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
            path.write_text(json.dumps({'schema_version': 1, 'instruments': {
                'XAUUSDTP': {'quantity_multiplier': 1}}}))
            with self.assertRaisesRegex(CheckError, 'invalid metadata instrument'):
                checker.catalog_multipliers(path)

    def test_invalid_metadata_fails(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'metadata.json'
            for value in [0, -1, True, 'NaN', 'Infinity', None]:
                path.write_text(json.dumps({'schema_version': 1, 'instruments': {
                    'OKX.XAUUSDTP': {'quantity_multiplier': value}}}))
                with self.subTest(value=value), self.assertRaises(CheckError):
                    checker.catalog_multipliers(path)

    def test_okx_finds_the_swap_by_the_naming_rule(self):
        other = {**XAU_SWAP, 'instId': 'XAUT-USDT-SWAP', 'ctValCcy': 'XAUT', 'ctVal': '1'}
        client = FakeClient({'code': '0', 'data': [other, XAU_SWAP]})
        self.assertEqual(sources.okx(client, 'XAUUSDTP').multiplier, Decimal('0.001'))
        self.assertIn('instType=SWAP', client.calls[0][0])
        with self.assertRaisesRegex(CheckError, 'not a swap'):
            sources.okx(client, 'XAUUSDT')

    def test_okx_guardrails(self):
        for field, value in [('ctType', 'inverse'), ('ctMult', '2'), ('ctValCcy', 'USD'), ('settleCcy', 'BTC'),
                             ('instId', 'XAU-USDT-250627')]:
            with self.subTest(field=field), self.assertRaises(CheckError):
                sources.okx(FakeClient({'code': '0', 'data': [{**XAU_SWAP, field: value}]}), 'XAUUSDTP')
        for payload in [{'code': '500', 'data': []}, {'code': '0', 'data': []},
                        {'code': '0', 'data': [XAU_SWAP, XAU_SWAP]}]:
            with self.subTest(payload=payload), self.assertRaises(CheckError):
                sources.okx(FakeClient(payload), 'XAUUSDTP')

    def test_gate_finds_perp_and_enforces_guardrails(self):
        btc = {'name': 'BTC_USDT', 'type': 'direct', 'quanto_multiplier': '0.0001'}
        eth = {'name': 'ETH_USDT', 'type': 'direct', 'quanto_multiplier': '0.01'}
        client = FakeClient([eth, btc])
        self.assertEqual(sources.gate(client, 'BTCUSDTP').multiplier, Decimal('0.0001'))
        self.assertIn('/futures/usdt/contracts', client.calls[0][0])
        with self.assertRaisesRegex(CheckError, 'not a perpetual'):
            sources.gate(client, 'BTCUSDT')
        with self.assertRaisesRegex(CheckError, 'not a USDT-settled perpetual'):
            sources.gate(client, 'BTCUSDCP')
        with self.assertRaises(CheckError):
            sources.gate(FakeClient([{**btc, 'type': 'inverse'}]), 'BTCUSDTP')
        for payload in [[], [btc, btc], {'bad': 'shape'}]:
            with self.subTest(payload=payload), self.assertRaises(CheckError):
                sources.gate(FakeClient(payload), 'BTCUSDTP')
        # The naming rule takes uppercase letters and digits, so an all-digit
        # base is a valid name, and a lowercase one is not.
        four = {'name': '4_USDT', 'type': 'direct', 'quanto_multiplier': '100'}
        self.assertEqual(sources.gate(FakeClient([four]), '4USDTP').multiplier, Decimal('100'))
        with self.assertRaisesRegex(CheckError, 'invalid base symbol'):
            sources.gate(FakeClient([btc]), 'btcUSDTP')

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
        expected = {f'{venue}.BTC': Decimal(1) for venue in ('A', 'B', 'UNKNOWN')}
        def fail(*args):
            raise CheckError('network unavailable')
        result = checker.run_checks(expected,
            fetchers={'A': fail, 'B': lambda *args: Observation(Decimal('0.01'), 'API')})
        self.assertEqual([r.status for r in result], ['ERROR', 'CHANGED', 'ERROR'])

    def test_fixed_checks_are_visible_and_can_be_rejected(self):
        expected = Decimal(1)
        def fixed(*args):
            return Observation(expected, 'FIXED: no contract-size API to check')
        self.assertEqual(checker.check_entry('X.BTCUSDP', expected, Client(), fixed).status, 'FIXED')
        self.assertEqual(checker.check_entry('X.BTCUSDP', expected, Client(), fixed, True).status, 'ERROR')

    def test_cli_is_read_only_and_errors_on_changes(self):
        before = checker.CATALOG.read_bytes()
        output = io.StringIO()
        with patch.object(checker, 'run_checks', return_value=[checker.Result('OKX.XAUUSDTP', 'CHANGED', 'quantity_multiplier catalog=0.001 observed=0.01')]), redirect_stdout(output):
            code = checker.main(['--exchanges', 'OKX'])
        self.assertEqual(code, 1)
        self.assertIn('CHANGED OKX.XAUUSDTP', output.getvalue())
        self.assertEqual(checker.CATALOG.read_bytes(), before)
        with redirect_stderr(io.StringIO()):
            self.assertEqual(checker.main(['--exchanges', 'NO_SUCH_VENUE']), 1)

    def test_cli_checks_only_the_selected_venues_entries(self):
        with patch.object(checker, 'run_checks', return_value=[]) as run, redirect_stdout(io.StringIO()):
            self.assertEqual(checker.main(['--exchanges', 'okx']), 0)
        checked = run.call_args.args[0]
        self.assertTrue(checked and all(i.startswith('OKX.') for i in checked))

    def test_cli_success_and_api_failure_exit_codes(self):
        for status, expected in [('OK', 0), ('ERROR', 1)]:
            with self.subTest(status=status), patch.object(checker, 'run_checks', return_value=[checker.Result('OKX.XAUUSDTP', status, 'test')]), redirect_stdout(io.StringIO()):
                self.assertEqual(checker.main(['--exchanges', 'OKX']), expected)

    def test_malformed_response_is_an_error_not_a_skipped_venue(self):
        for response in [{'code': '0', 'data': ['invalid']}, {'code': '0'}, []]:
            result = checker.check_entry('OKX.XAUUSDTP', Decimal('0.001'), FakeClient(response), sources.okx)
            self.assertEqual(result.status, 'ERROR')


if __name__ == '__main__':
    unittest.main()
