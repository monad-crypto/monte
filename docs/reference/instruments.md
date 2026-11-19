# Instruments

The canonical instrument IDs, and the instruments configured per venue. A
lookup.

## Canonical IDs

- Instrument IDs are `VENUE.SYMBOL`, taken from the venue configuration.
  Never use venue display names or legacy aliases.
- Perpetual symbols usually end in `P`: `BINANCE.BTCUSDT` is spot,
  `BINANCE.BTCUSDTP` is perpetual. The suffix is part of the symbol.

## Configured instruments

From the checked-in venue configurations, including the Crystal example
configuration. Being listed does not prove live recording, data availability,
or current venue listing status. KURU (the first protocol) is retired:
nothing trades or records it, and its instruments exist only in archived data.

| Venue | Instruments |
| --- | --- |
| BINANCE | `BINANCE.BTCUSDT`, `BINANCE.BTCUSDTP`, `BINANCE.ETHUSDT`, `BINANCE.ETHUSDTP`, `BINANCE.HYPEUSDTP`, `BINANCE.MONUSDTP`, `BINANCE.SOLUSDT`, `BINANCE.SOLUSDTP`, `BINANCE.USDCUSDT`, `BINANCE.XAUTUSDT`, `BINANCE.XAUTUSDTP` |
| BYBIT | `BYBIT.BTCUSDT`, `BYBIT.BTCUSDTP`, `BYBIT.ETHUSDT`, `BYBIT.ETHUSDTP`, `BYBIT.HYPEUSDT`, `BYBIT.HYPEUSDTP`, `BYBIT.MONUSDT`, `BYBIT.MONUSDTP`, `BYBIT.SOLUSDT`, `BYBIT.SOLUSDTP`, `BYBIT.XAUTUSDT`, `BYBIT.XAUTUSDTP` |
| COINBASE | `COINBASE.BTCUSD`, `COINBASE.ETHUSD`, `COINBASE.HYPEUSD`, `COINBASE.MONUSD`, `COINBASE.SOLUSD`, `COINBASE.USDTUSD` |
| CRYSTAL | `CRYSTAL.MONUSDC` |
| DATABENTO | `DATABENTO.ANT`, `DATABENTO.EWY`, `DATABENTO.NVDA`, `DATABENTO.QQQ`, `DATABENTO.SGOV`, `DATABENTO.SMH`, `DATABENTO.SPY`, `DATABENTO.TSLA` |
| DRAKE | `DRAKE.BTCAUSDP`, `DRAKE.ETHAUSDP`, `DRAKE.MONAUSDP`, `DRAKE.SOLAUSDP` |
| HELLOTRADE | `HELLOTRADE.AMZNUSDCP`, `HELLOTRADE.BTCUSDCP`, `HELLOTRADE.ETHUSDCP`, `HELLOTRADE.EWYUSDCP`, `HELLOTRADE.NVDAUSDCP`, `HELLOTRADE.QQQUSDCP`, `HELLOTRADE.SOLUSDCP`, `HELLOTRADE.SPYUSDCP`, `HELLOTRADE.TSLAUSDCP`, `HELLOTRADE.XAGUSDCP`, `HELLOTRADE.XAUUSDCP` |
| HYPERLIQUID | `HYPERLIQUID.ANTUSDCP`, `HYPERLIQUID.BTCUSDCP`, `HYPERLIQUID.ETHUSDCP`, `HYPERLIQUID.GOLDUSDCP`, `HYPERLIQUID.HYPEUSDC`, `HYPERLIQUID.HYPEUSDCP`, `HYPERLIQUID.MONUSDCP`, `HYPERLIQUID.SOLUSDCP` |
| KRAKEN | `KRAKEN.BTCUSD`, `KRAKEN.ETHUSD`, `KRAKEN.USDCUSD` |
| KURU | `KURU.AUSDUSDC`, `KURU.CBBTCUSDC`, `KURU.MONUSDC`, `KURU.WETHUSDC`, `KURU.XAUT0USDC` |
| KURU2 | `KURU2.ANTXUSDC`, `KURU2.CBBTCUSDC`, `KURU2.EWYXUSDC`, `KURU2.MONUSDC`, `KURU2.NVDAXUSDC`, `KURU2.QQQXUSDC`, `KURU2.SPYXUSDC`, `KURU2.TSLAXUSDC`, `KURU2.WETHUSDC`, `KURU2.XAUT0USDC` |
| LIGHTER | `LIGHTER.BTCUSDCP`, `LIGHTER.ETHUSDCP`, `LIGHTER.MONUSDCP`, `LIGHTER.SOLUSDCP`, `LIGHTER.XAUUSDCP` |
| OKX | `OKX.BTCUSDT`, `OKX.BTCUSDTP`, `OKX.ETHUSDT`, `OKX.ETHUSDTP`, `OKX.HYPEUSDT`, `OKX.HYPEUSDTP`, `OKX.MONUSDT`, `OKX.MONUSDTP`, `OKX.SOLUSDT`, `OKX.SOLUSDTP`, `OKX.XAUTUSDT`, `OKX.XAUUSDTP` |
| PERPL | `PERPL.BTCAUSDP`, `PERPL.ETHAUSDP`, `PERPL.HYPEAUSDP`, `PERPL.LITAUSDP`, `PERPL.MONAUSDP`, `PERPL.NEARAUSDP`, `PERPL.PUMPAUSDP`, `PERPL.SOLAUSDP`, `PERPL.SOLAUSDPV1`, `PERPL.UNIAUSDP`, `PERPL.VVVAUSDP`, `PERPL.ZECAUSDP` |

## Refresh the list

Run this from the repository root after changing venue configurations:

```sh
PYTHONPATH=src python3 - <<'PYTHON'
from algo_trading.market_data.instrument_metadata_check import CONFIG, configured_markets
for market in configured_markets(CONFIG):
    print(market.instrument)
PYTHON
```

Add quantity metadata for each new instrument ID, and keep metadata for
delisted instruments so old archives remain readable; see
[Instrument metadata](instrument-metadata.md).
