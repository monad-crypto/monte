"""WebSocket and on-chain metadata checks, plus explicit fixed-unit conventions."""
from __future__ import annotations

from decimal import Decimal
import json
import os
import time

from ._metadata_check_common import CheckError, Client, Observation, equal, number, require, unique

ONE = Decimal(1)


def hello_instruments(timeout: float, wanted: set[str]) -> list[dict]:
    try:
        from websocket import create_connection
    except ImportError as exc:
        raise CheckError('HelloTrade requires websocket-client: python3 -m pip install websocket-client') from exc
    deadline = time.monotonic() + timeout
    rows = []
    connection = create_connection('wss://marketdata.app.hello.trade/ws', timeout=timeout)
    try:
        connection.send(json.dumps({'type': 'subscribe', 'channel': 'instruments'}))
        while time.monotonic() < deadline:
            connection.settimeout(max(0.01, deadline - time.monotonic()))
            raw = connection.recv()
            require(bool(raw), 'HelloTrade closed connection before instrument snapshot completed')
            message = json.loads(raw)
            require(message.get('type') != 'error', 'HelloTrade subscription error')
            if message.get('type') != 'marketData' or message.get('channel') != 'instruments':
                continue
            row = message['data']
            if not row.get('symbol'):
                break  # End of initial instrument snapshot.
            rows.append(row)
            if wanted <= {r['symbol'] for r in rows}:
                return rows
        require(wanted <= {r['symbol'] for r in rows}, 'HelloTrade instrument snapshot incomplete')
        return rows
    finally:
        connection.close()


def hellotrade(client: Client, market: dict, config: dict) -> Observation:
    key = ('hello-instruments',)
    if key not in client.cache:
        try:
            client.cache[key] = hello_instruments(client.timeout, {m['raw_symbol'] for m in config['markets']})
        except Exception as exc:
            client.cache[key] = CheckError(f'HelloTrade instruments unavailable: {exc}')
    rows = client.cache[key]
    if isinstance(rows, Exception):
        raise rows
    row = unique(rows, 'symbol', market['raw_symbol'])
    equal(row['symbol'] + row['quoteCurrency'] + 'P', market['symbol'], 'underlying/quote identity')
    require(isinstance(row['quantityPrecision'], int) and row['quantityPrecision'] >= 0,
            'invalid quantityPrecision')
    require(not any(k in row for k in ('contractSize', 'contractMultiplier', 'multiplier')),
            'new explicit HelloTrade contract sizing field; unit convention needs review')
    return Observation(ONE, 'WebSocket instrument identity; HelloTrade underlying-size convention')


def drake(client: Client, market: dict, config: dict) -> Observation:
    rpc = os.environ.get('DRAKE_HTTP_RPC_URL') or os.environ.get('MONAD_HTTP_RPC_URL', 'https://rpc.monad.xyz')
    chain = client.json(rpc, {'jsonrpc': '2.0', 'id': 1, 'method': 'eth_chainId', 'params': []})
    equal(int(chain['result'], 16), config['chain_id'], 'chain_id')
    market_id = market['id']
    require(isinstance(market_id, int) and 0 <= market_id <= 65535, 'invalid Drake market id')
    payload = client.json(rpc, {'jsonrpc': '2.0', 'id': 1, 'method': 'eth_call', 'params': [
        {'to': config['contracts']['platform_manager'], 'data': '0xc05ac17c' + format(market_id, '064x')}, 'latest']})
    require('error' not in payload, 'Drake instrument() RPC returned an error')
    result = payload['result']
    require(result.startswith('0x') and len(result[2:]) % 64 == 0 and len(result[2:]) >= 16 * 64,
            'invalid Drake instrument() ABI response')
    words = [int(result[i:i + 64], 16) for i in range(2, len(result), 64)]
    # These are token decimals / price precision, NOT the order lot size.
    # The adapter deliberately uses explicit wire scales for configured markets;
    # comparing 10**-base_decimals with size_scale would produce false drift.
    require(any(words), 'Drake instrument() returned an empty instrument')
    require(0 <= words[7] <= 36 and 0 <= words[8] <= 36, 'invalid Drake instrument decimals')
    for kind in ('size', 'price'):
        if f'{kind}_scale' in market:
            number(market[f'{kind}_scale'])
        elif f'{kind}_scale_numerator' in market:
            number(market[f'{kind}_scale_numerator'])
            number(market[f'{kind}_scale_denominator'])
        else:
            raise CheckError(f'explicit {kind} scale required for the Drake adapter convention')
    return Observation(ONE, 'on-chain instrument exists; Drake decoded-underlying convention (not token decimals)')


def fixed_units(client: Client, market: dict, config: dict) -> Observation:
    # These are spot protocols or cash equities, not exchange-sized contracts.
    # Their adapter already decodes token precision / share sizes. There is no
    # additional contract multiplier API to query. Report this explicitly.
    return Observation(ONE, 'FIXED: decoded spot-token/share units; no contract-multiplier API check')
