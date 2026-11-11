"""Venue metadata sources. Decimal precision/qty steps are never contract multipliers."""
from __future__ import annotations

from decimal import Decimal
from urllib.parse import urlencode

from ._metadata_check_common import Client, Observation, equal, number, require, unique

ONE = Decimal(1)


def okx(client: Client, market: dict, config: dict) -> Observation:
    category = {'spot': 'SPOT', 'swap': 'SWAP'}[market['category']]
    payload = client.json('https://www.okx.com/api/v5/public/instruments?' + urlencode({'instType': category}))
    equal(payload['code'], '0', 'OKX response code')
    row = unique(payload['data'], 'instId', market['inst_id'])
    equal(row['instType'], category, 'instType')
    base, quote = market['inst_id'].split('-')[:2]
    if category == 'SPOT':
        equal(row['baseCcy'], base, 'baseCcy')
        equal(row['quoteCcy'], quote, 'quoteCcy')
        return Observation(ONE, 'API spot identity; quantity is base units')
    equal(row['ctType'], 'linear', 'ctType (inverse conversion unsupported)')
    equal(row['ctValCcy'], base, 'ctValCcy')
    equal(row['settleCcy'], quote, 'settleCcy')
    # OKX documents notional = sz * ctVal * price. ctMult is a separate
    # contract attribute, not an additional factor in that documented formula.
    equal(number(row['ctMult']), ONE, 'ctMult (non-unit multiplier requires review)')
    return Observation(number(row['ctVal']), 'API ctVal in underlying units')


def lighter(client: Client, market: dict, config: dict) -> Observation:
    payload = client.json('https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails')
    equal(payload['code'], 200, 'Lighter response code')
    rows = payload['order_book_details'] + payload.get('spot_order_book_details', [])
    row = unique(rows, 'market_id', market['market_index'])
    equal(row['symbol'], market['symbol'], 'symbol')
    equal(row['market_type'], market['market_type'], 'market_type')
    return Observation(number(row['multiplier']), 'API multiplier')


def binance(client: Client, market: dict, config: dict) -> Observation:
    spot = market['category'] == 'spot'
    require(spot or market['category'] == 'perp', 'unsupported Binance category')
    url = ('https://api.binance.com/api/v3/exchangeInfo' if spot else
           'https://fapi.binance.com/fapi/v1/exchangeInfo')
    row = unique(client.json(url)['symbols'], 'symbol', market['symbol'])
    equal(row['baseAsset'] + row['quoteAsset'], market['symbol'], 'base/quote identity')
    if not spot:
        equal(row['contractType'], 'PERPETUAL', 'contractType')
        equal(row['marginAsset'], row['quoteAsset'], 'linear margin asset')
    require(not any(k in row for k in ('contractSize', 'contractMultiplier', 'multiplier')),
            'new explicit Binance contract sizing field; unit convention needs review')
    return Observation(ONE, 'API product identity; Binance base-quantity convention')


def bybit(client: Client, market: dict, config: dict) -> Observation:
    category = market['category']
    require(category in ('spot', 'linear'), 'unsupported Bybit category')
    # Query exact symbols, avoiding the pagination limit on bulk linear listings.
    payload = client.json('https://api.bybit.com/v5/market/instruments-info?' +
                          urlencode({'category': category, 'symbol': market['symbol']}))
    equal(payload['retCode'], 0, 'Bybit response code')
    equal(payload['result']['category'], category, 'category')
    row = unique(payload['result']['list'], 'symbol', market['symbol'])
    equal(row['baseCoin'] + row['quoteCoin'], market['symbol'], 'base/quote identity')
    if category == 'linear':
        equal(row['contractType'], 'LinearPerpetual', 'contractType')
        equal(row['settleCoin'], row['quoteCoin'], 'settleCoin')
    require(not any(k in row for k in ('contractSize', 'contractMultiplier', 'multiplier')),
            'new explicit Bybit contract sizing field; unit convention needs review')
    return Observation(ONE, 'API product identity; Bybit base-quantity convention')


def hyperliquid(client: Client, market: dict, config: dict) -> Observation:
    url = 'https://api.hyperliquid.xyz/info'
    coin = market['coin']
    if coin.startswith('@'):
        payload = client.json(url, {'type': 'spotMeta'})
        row = unique(payload['universe'], 'name', coin)
        tokens = [unique(payload['tokens'], 'index', index)['name'] for index in row['tokens']]
        equal(''.join(tokens), market['symbol'], 'spot token identity')
    else:
        body = {'type': 'meta'}
        if ':' in coin:
            body['dex'] = coin.split(':', 1)[0]
        row = unique(client.json(url, body)['universe'], 'name', coin)
        equal(coin.split(':')[-1] + 'USDCP', market['symbol'], 'perp identity')
        require(isinstance(row['szDecimals'], int) and row['szDecimals'] >= 0, 'invalid szDecimals')
    require(not any(k in row for k in ('contractSize', 'contractMultiplier', 'multiplier')),
            'new explicit Hyperliquid contract sizing field; unit convention needs review')
    return Observation(ONE, 'API product identity; Hyperliquid coin-size convention')


def coinbase(client: Client, market: dict, config: dict) -> Observation:
    row = unique(client.json('https://api.exchange.coinbase.com/products'), 'id', market['product_id'])
    equal(row['base_currency'] + row['quote_currency'], market['symbol'], 'base/quote identity')
    return Observation(ONE, 'API spot identity; quantity is base units')


# Kraken's websocket v2 uses the common ticker, while REST AssetPairs still
# reports Kraken's own spelling in `wsname`: the v2 BTC/USD is XBT/USD there.
KRAKEN_REST_BASE = {'BTC': 'XBT'}


def kraken_wsname(pair: str) -> str:
    base, _, quote = str(pair).partition('/')
    return f'{KRAKEN_REST_BASE.get(base, base)}/{quote}'


def kraken(client: Client, market: dict, config: dict) -> Observation:
    payload = client.json('https://api.kraken.com/0/public/AssetPairs')
    require(isinstance(payload, dict) and payload.get('error') == [] and isinstance(payload.get('result'), dict),
            f'Kraken AssetPairs failed: {payload.get("error") if isinstance(payload, dict) else payload!r}')
    row = unique(list(payload['result'].values()), 'wsname', kraken_wsname(market['pair']))
    equal(row.get('lot'), 'unit', 'lot unit')
    # The recorder verifies Kraken's book checksum at these precisions, so a
    # change fails every book message rather than just mis-scaling one.
    equal(row.get('pair_decimals'), market['price_precision'], 'price precision (pair_decimals)')
    equal(row.get('lot_decimals'), market['qty_precision'], 'quantity precision (lot_decimals)')
    return Observation(ONE, 'API spot identity; quantity is base units')


def perpl(client: Client, market: dict, config: dict) -> Observation:
    payload = client.json('https://app.perpl.xyz/api/v1/pub/context')
    equal(payload['chain']['chain_id'], config['chain_id'], 'chain_id')
    instance = unique(payload['instances'], 'address', config['instance_address'].lower())
    rows = [r for r in payload['markets'] if r['instance_id'] == instance['id']]
    row = unique(rows, 'perpetual_id', market['id'])
    base = market['symbol'].removesuffix('V1').removesuffix('AUSDP')
    equal(row['size_units'], base, 'size_units')
    # Static wire-decoding settings must also agree; otherwise the post-decoding
    # multiplier alone cannot guarantee correct quantities or prices.
    for key in ('size_decimals', 'price_decimals'):
        equal(row['config'][key], market[key], key)
    return Observation(ONE, 'API size_units and wire decimals')
