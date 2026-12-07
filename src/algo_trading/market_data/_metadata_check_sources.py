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


def gate(client: Client, symbol: str) -> Observation:
    """A Gate USDT perpetual's contract value (``quanto_multiplier``). The
    naming rule in ``crates/venues/src/gate.rs`` names ``BTC_USDT``
    ``BTCUSDTP``: base, quote, and ``P``."""
    require(symbol.endswith('P'), f'Gate {symbol} is not a perpetual; spot sizes in the base and needs no entry')
    require(symbol.endswith('USDTP'), f'Gate {symbol} is not a USDT-settled perpetual')
    base = symbol[:-5]
    # As ``is_symbol`` in ``crates/venues/src/market_rest.rs``: uppercase ASCII
    # letters and digits, so an all-digit base such as ``4`` is valid.
    require(bool(base) and all(c.isascii() and (c.isupper() or c.isdigit()) for c in base),
            f'Gate {symbol} has invalid base symbol {base!r}')
    contract = f'{base}_USDT'
    rows = client.json('https://api.gateio.ws/api/v4/futures/usdt/contracts')
    require(isinstance(rows, list) and all(isinstance(row, dict) for row in rows),
            'API contract list must be an array of objects')
    named = [row for row in rows if row.get('name') == contract]
    require(len(named) == 1, f'expected one Gate USDT perpetual named {contract}; found {len(named)}')
    row = named[0]
    equal(row.get('type'), 'direct', 'type (inverse conversion unsupported)')
    return Observation(
        number(row['quanto_multiplier']),
        f"API quanto_multiplier of {row['name']} in underlying units",
    )


FETCHERS = {'GATE': gate, 'OKX': okx}
