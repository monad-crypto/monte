"""Check current quantity metadata against APIs without modifying the catalog."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sys
from typing import Callable

from ._metadata_check_common import CheckError, Client, Observation, number, require
from . import _metadata_check_sources as sources
from . import _metadata_check_other_sources as other

CONFIG = Path(__file__).resolve().parents[3] / 'crates/market_data/config'
FETCHERS = {
    'OKX': sources.okx, 'LIGHTER': sources.lighter, 'BINANCE': sources.binance,
    'BYBIT': sources.bybit, 'HYPERLIQUID': sources.hyperliquid, 'COINBASE': sources.coinbase,
    'PERPL': sources.perpl, 'HELLOTRADE': other.hellotrade, 'DRAKE': other.drake,
    'KURU': other.fixed_units, 'CRYSTAL': other.fixed_units, 'DATABENTO': other.fixed_units,
}


@dataclass(frozen=True)
class Market:
    instrument: str
    exchange: str
    settings: dict
    config: dict


@dataclass(frozen=True)
class Result:
    instrument: str
    status: str
    detail: str


def instrument_id(exchange: str, market: dict) -> str:
    symbol = market.get('symbol')
    if exchange == 'OKX':
        require(market['category'] in ('spot', 'swap'), 'unsupported OKX category')
        symbol = market['inst_id'].removesuffix('-SWAP').replace('-', '')
        if market['category'] == 'swap':
            symbol += 'P'
    elif exchange in ('BINANCE', 'BYBIT'):
        if market['category'] != 'spot':
            symbol += 'P'
    elif exchange == 'LIGHTER':
        require(market['market_type'] in ('spot', 'perp'), 'unsupported Lighter market_type')
        if market['market_type'] == 'perp':
            symbol += 'USDCP'
    elif exchange == 'KURU':
        symbol = symbol.replace('/', '').upper()
    require(isinstance(symbol, str) and bool(symbol), 'missing canonical symbol')
    return f'{exchange}.{symbol}'


def read_json(path: Path) -> dict:
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, f'duplicate JSON key {key!r} in {path.name}')
            result[key] = value
        return result
    return json.loads(path.read_text(), parse_float=Decimal, object_pairs_hook=unique_pairs)


def configured_markets(config_dir: Path, exchanges: set[str] | None = None) -> list[Market]:
    paths = sorted(config_dir.glob('*-market-data.json'))
    # Crystal's checked-in example is part of the initial catalog, but prefer
    # an actual config when an operator supplies one.
    example = config_dir / 'crystal-market-data.json.example'
    if example.exists() and not (config_dir / 'crystal-market-data.json').exists():
        paths.append(example)
    markets = []
    seen = set()
    for path in paths:
        exchange = path.name.split('-')[0].upper()
        if exchanges is not None and exchange not in exchanges:
            continue
        config = read_json(path)
        for settings in config['markets']:
            instrument = instrument_id(exchange, settings)
            require(instrument not in seen, f'duplicate configured instrument {instrument}')
            seen.add(instrument)
            markets.append(Market(instrument, exchange, settings, config))
    if exchanges:
        missing = exchanges - {market.exchange for market in markets}
        require(not missing, f'no configured markets for {", ".join(sorted(missing))}')
    require(bool(markets), 'no configured instruments found')
    return sorted(markets, key=lambda market: market.instrument)


def catalog_multipliers(path: Path) -> dict[str, Decimal]:
    catalog = read_json(path)
    require(set(catalog) == {'schema_version', 'instruments'}, 'invalid metadata top-level fields')
    require(type(catalog['schema_version']) is int and catalog['schema_version'] == 1,
            'unsupported metadata schema_version')
    multipliers = {}
    for instrument, metadata in catalog['instruments'].items():
        require(isinstance(metadata, dict) and set(metadata) == {'quantity_multiplier'},
                f'unsupported metadata fields: {instrument}')
        multipliers[instrument] = number(metadata['quantity_multiplier'])
    return multipliers


def check_market(market: Market, expected: Decimal | None, client: Client,
                 fetcher: Callable | None, require_api: bool = False) -> Result:
    try:
        require(expected is not None, 'missing instrument metadata')
        require(fetcher is not None, f'no checker implemented for exchange {market.exchange}')
        if market.exchange == 'DATABENTO':
            require(market.config['dataset'] == 'EQUS.MINI', 'fixed share-unit check only supports EQUS.MINI cash equities')
        observation: Observation = fetcher(client, market.settings, market.config)
        actual = number(observation.multiplier)
        if actual != expected:
            return Result(market.instrument, 'CHANGED',
                          f'quantity_multiplier catalog={expected} observed={actual}; {observation.basis}')
        fixed = observation.basis.startswith('FIXED:')
        require(not (require_api and fixed), 'no API check available for fixed spot/share-unit convention')
        return Result(market.instrument, 'FIXED' if fixed else 'OK', f'quantity_multiplier={actual}; {observation.basis}')
    except (CheckError, LookupError, ValueError, TypeError, OSError, AttributeError) as exc:
        return Result(market.instrument, 'ERROR', str(exc))


def run_checks(markets: list[Market], expected: dict, timeout: float = 20,
               fetchers: dict | None = None, client_factory: Callable = Client,
               require_api: bool = False) -> list[Result]:
    fetchers = FETCHERS if fetchers is None else fetchers
    groups: dict[str, list[Market]] = {}
    for market in markets:
        groups.setdefault(market.exchange, []).append(market)

    def check_group(item):
        exchange, group = item
        client = client_factory(timeout)
        return [check_market(m, expected.get(m.instrument), client, fetchers.get(exchange), require_api) for m in group]

    with ThreadPoolExecutor(max_workers=min(6, len(groups))) as pool:
        results = [result for group in pool.map(check_group, groups.items()) for result in group]
    return sorted(results, key=lambda result: result.instrument)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config-dir', type=Path, default=CONFIG)
    parser.add_argument('--metadata', type=Path, help='defaults to CONFIG_DIR/instrument-metadata.json')
    parser.add_argument('--exchanges', nargs='+', help='optional explicit subset, e.g. OKX LIGHTER')
    parser.add_argument('--timeout', type=float, default=20, help='seconds per HTTP request / HelloTrade snapshot')
    parser.add_argument('--require-api', action='store_true', help='also fail fixed-unit checks that have no API')
    args = parser.parse_args(argv)
    try:
        require(0 < args.timeout <= 120, '--timeout must be in (0, 120]')
        today = datetime.now(timezone.utc).date()
        markets = configured_markets(args.config_dir, None if args.exchanges is None else {e.upper() for e in args.exchanges})
        expected = catalog_multipliers(args.metadata or args.config_dir / 'instrument-metadata.json')
        results = run_checks(markets, expected, timeout=args.timeout, require_api=args.require_api)
    except (CheckError, OSError, ValueError, TypeError, LookupError, AttributeError) as exc:
        print(f'ERROR: {exc}', file=sys.stderr)
        return 1
    print(f'Instrument metadata check for {today} UTC; {len(markets)} configured instruments; read-only')
    for result in results:
        print(f'{result.status} {result.instrument}: {result.detail}')
    counts = {status: sum(r.status == status for r in results) for status in ('OK', 'FIXED', 'CHANGED', 'ERROR')}
    print(', '.join(f'{count} {status}' for status, count in counts.items()))
    return int(bool(counts['CHANGED'] or counts['ERROR']))


if __name__ == '__main__':
    raise SystemExit(main())
