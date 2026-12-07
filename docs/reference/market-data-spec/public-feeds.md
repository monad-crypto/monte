# Public Websocket Feeds

How the Hyperliquid, Coinbase, Kraken, and Upbit recorders lay out their
segments. Read the [spec overview](README.md) first for the replay contract
and clocks. How replay normalizes each venue's rows is on its page:
[Hyperliquid](../../venues/market-data/hyperliquid.md),
[Coinbase](../../venues/market-data/coinbase.md),
[Kraken](../../venues/market-data/kraken.md), and
[Upbit](../../venues/market-data/upbit.md).

## Shared Layout

All four write one event stream as Avro OCF files:

```text
data/
  <venue>/
    events/
      <market>/            hyperliquid: <coin>; coinbase: <product_id>;
        YYYY/                kraken: <pair with - for />, e.g. USDC-USD;
          MM/                upbit: <market>, e.g. KRW-BTC
            DD/
              <segment_start_ns>.avro
              <segment_start_ns>_<segment_end_ns>.avro
```

- **The first segment** of a run starts at the recording start.
- **Later segments** cut over at even `SEGMENT_SECONDS` boundaries (default
  900) from the Unix epoch, such as `:00`, `:15`, `:30`, without closing the
  websocket. So the first file after a start can be shorter than the interval.
- **Naming:** a file is created as `<segment_start_ns>.avro` and renamed to
  `<segment_start_ns>_<segment_end_ns>.avro` when closed, ending at the window
  boundary or, for a run's last file, at the recorder's stop. See
  [File names and discovery](README.md#file-names-and-discovery).

| Venue | Schema |
| --- | --- |
| Hyperliquid | [hyperliquid_market_event.avsc](../../../crates/market_data/schemas/hyperliquid_market_event.avsc) |
| Coinbase | [coinbase_market_event.avsc](../../../crates/market_data/schemas/coinbase_market_event.avsc) |
| Kraken | [kraken_market_event.avsc](../../../crates/market_data/schemas/kraken_market_event.avsc) |
| Upbit | [upbit_market_event.avsc](../../../crates/market_data/schemas/upbit_market_event.avsc) |
