"""Venue sources for the instrument metadata checker, one per venue whose
instruments can size in contracts (``CONTRACT_SIZED_VENUES`` in
``crates/market_data/src/instrument_metadata.rs``)."""
from __future__ import annotations

from decimal import Decimal
from urllib.parse import urlencode

from ._metadata_check_common import Client, Observation, equal, number, require

ONE = Decimal(1)


def okx(client: Client, symbol: str) -> Observation:
    """An OKX swap's contract value. The naming rule in
    ``crates/venues/src/okx.rs`` names ``XAU-USDT-SWAP`` ``XAUUSDTP``: its
    ``ctValCcy``, its ``settleCcy``, and ``P``."""
    require(symbol.endswith('P'), f'OKX {symbol} is not a swap; spot sizes in the base and needs no entry')
    payload = client.json('https://www.okx.com/api/v5/public/instruments?' + urlencode({'instType': 'SWAP'}))
    equal(payload['code'], '0', 'OKX response code')
    rows = payload['data']
    require(isinstance(rows, list) and all(isinstance(row, dict) for row in rows),
            'API instrument list must be an array of objects')
    named = [row for row in rows if f"{row.get('ctValCcy')}{row.get('settleCcy')}P" == symbol
             and row.get('instId') == f"{row.get('ctValCcy')}-{row.get('settleCcy')}-SWAP"]
    require(len(named) == 1, f'expected one OKX swap named {symbol}; found {len(named)}')
    row = named[0]
    equal(row.get('instType'), 'SWAP', 'instType')
    equal(row['ctType'], 'linear', 'ctType (inverse conversion unsupported)')
    # OKX documents notional = sz * ctVal * price. ctMult is a separate
    # contract attribute, not an additional factor in that documented formula.
    equal(number(row['ctMult']), ONE, 'ctMult (non-unit multiplier requires review)')
    return Observation(number(row['ctVal']), f"API ctVal of {row['instId']} in underlying units")


def drake(client: Client, symbol: str) -> Observation:
    # Drake publishes no API or verified ABI stating its order size units: the
    # recorder decodes sizes by a fixed scale (SIZE_SCALE in
    # crates/venues/src/drake.rs), and the entry is the reviewed statement
    # that the decoded size is in the asset. Report that explicitly.
    return Observation(ONE, 'FIXED: Drake decoded-asset convention; no contract-size API to check')


FETCHERS = {'OKX': okx, 'DRAKE': drake}
