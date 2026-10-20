# Crate Layout

This workspace is organized around dependency direction: small domain crates at
the bottom, exchange/data integrations at the edge, reusable processing in the
middle, and runtime assembly at the top.

## Contents

- [Dependency Shape](#dependency-shape)
- [Target Boundaries](#target-boundaries)
- [Domain Crates](#domain-crates)
  - [`core`](#core)
  - [`config`](#config)
  - [`feed`](#feed)
  - [`valuation`](#valuation)
  - [`engine`](#engine)
  - [`actors`](#actors)
  - [`execution`](#execution)
  - [`post_trade`](#post_trade)
- [Orchestration Crates](#orchestration-crates)
  - [`strategy`](#strategy)
  - [`simulator`](#simulator)
  - [`runtime`](#runtime)
- [Integration Crates](#integration-crates)
  - [`venues`](#venues)
  - [`market_data`](#market_data)
  - [`market_data_archive`](#market_data_archive)
  - [`market_data_backfill`](#market_data_backfill)
  - [`market_data_viewer`](#market_data_viewer)
  - [`signal_sampling`](#signal_sampling)
- [Boundary Rules](#boundary-rules)

## Dependency Shape

```text
core, config, feed
  -> valuation, engine, actors, execution, post_trade
  -> strategy, simulator
  -> venues, market_data
  -> market_data_archive, market_data_backfill, signal_sampling
  -> runtime
```

Crates should generally depend "down" this stack. Lower-level crates should stay
free of live venue APIs, process wiring, file formats, and binary concerns.

## Target Boundaries

These are the boundaries this workspace should move toward as it grows:

- `market_data` contains venue parsers, persisted schemas, replay readers,
  and live envelope publication and consumption.
- `market_data_archive` contains live archive writer binaries that subscribe to
  exchange feeds and persist raw market data.
- `market_data_backfill` contains bounded historical backfill and market-data
  file maintenance binaries.
- `signal_sampling` contains sampling and lookahead logic for turning market-data
  packets plus signals into research rows.
- `engine` owns normalized market-data packets, subscriptions, callbacks, and
  the venue-neutral event loop shared by historical replay, signal sampling,
  simulation, and live trading.
- `actors` and `strategy` contain trading behavior: actor definitions, strategy
  logic, risk gates, PnL, and drawdown controls.
- `simulator` contains venue-agnostic exchange simulation for backtests. It
  consumes normalized market-data/order-book updates and emits normalized
  execution events without synthesizing market data.
- `runtime` turns config into running processes. It should assemble the engine,
  data source, strategy, venue adapter, and sinks, but should not own domain
  logic.

## Domain Crates

### `core`

Shared identifiers and primitive trading types: instruments, strategies, sides,
order types, timestamps, book events, and trade events. This crate should stay
small and dependency-light.

### `config`

JSON-facing configuration types and validation. Runtime configuration is exposed
as `RuntimeConfig`; venue settings are typed as `VenueConfig` variants:
`Kuru` and `Kuru2` (both `KuruVenueConfig`) and `Crystal`
(`CrystalVenueConfig`).

### `feed`

Normalized live book/feed state. It owns local book levels, order-level book
state, book updates, trade updates, and blockchain attributes attached to feed
events.

### `valuation`

Signal runtime and signal implementations. Despite the crate name, this is the
home for computed market signals, signal dependency management, signal
registries, and signal profiling. A future rename to `signals` would better
match what this crate now does.

### `engine`

Central market-data packet processing. It defines normalized market-data
updates/packets, owns feed and signal callback dispatch, applies packet updates
to feed state, and exposes signal snapshots/notifications to consumers such as
strategy runtime, replay tools, or `signal_sampling`.

It also owns `VenueEventLoop`, the shared venue-neutral event loop used by
Signal sampling, historical simulation, and live runtime. The loop orders packets
against scheduled `TimeClock` ticks and caller-defined timer clocks, while
mode-specific handlers own sampling, strategy, execution, or logging behavior.

### `actors`

Strategy actors that turn signal context and book context into order intents.
Current actors include passive quoting and IOC aggression.

### `execution`

Venue-agnostic order management. It defines submit/cancel requests, normalized
order events, the `ExecutionVenue` trait, and the order manager that tracks
open and completed orders.

### `post_trade`

Post-trade record models and sinks. It records strategy decisions, submitted
actions, fills, BBO context, signal snapshots, and JSONL output.

## Orchestration Crates

### `strategy`

The strategy engine and runner. This crate wires valuation, actors, execution,
market-data updates, risk gates, order events, and post-trade records into the
venue-agnostic strategy loop. The generic market-data packet/callback engine
lives in `engine`; this crate owns strategy-specific state, PnL/drawdown
controls, actor execution, and order-flow orchestration.

### `simulator`

Order-book exchange simulation for historical and backtest execution. It
implements the gateway-facing exchange model, consumes normalized market-data
packets/updates, models fixed submit/cancel latency in market-data time, tracks
queue position behind real book orders, and emits normalized order events for
accepted, canceled, rejected, and filled simulated orders. It should not create
synthetic market-data updates. See [`simulator/README.md`](simulator/README.md)
for the queue-position and fill-matching rules.

Historical replay can also run multiple Strategy cases over one shared
market-data reader and one shared Signal engine. Each case keeps independent
strategy/order state and an independent simulator liquidity copy, so parameter
grids avoid duplicate parsing and Signal evaluation without coupling fills
across cases.

### `runtime`

Live/runtime assembly. It turns `RuntimeConfig` into a configured strategy
runner, venue adapter, feed, and post-trade sink. The operator-facing binary
currently lives here as `algo_mm_bot`. Runtime should wire venue adapters,
strategy runners, post-trade sinks, and `engine::VenueEventLoop`; it should not
own packet ordering rules itself.

## Integration Crates

### `venues`

Live venue adapters. Venue modules translate between external exchange APIs and
the workspace's normalized execution/feed traits and types. Kuru lives at
`venues::kuru`, and KURU2 order entry at `venues::kuru::v2`, which reuses Kuru's
transport. `venues::kuru2::packed` is the KURU2 packed-event codec, shared with
the KURU2 market data writer. Crystal lives at `venues::crystal`.
The bot JSON selects one of them through `venue.type`.
Other live adapters should use modules in this crate.

### `market_data`

Exchange-specific persisted market-data tooling. This crate owns parsers,
Avro schemas and files, replay readers, and replay inspection tooling. It should
remain the reusable library layer for market-data formats rather than the home
for operator-facing archive/backfill binaries.

### `market_data_archive`

Live market-data archive entrypoints. This crate owns binaries such as
`coinbase_market_data_writer`, `hyperliquid_market_data_writer`, and the other
websocket/feed subscribers that run continuously and persist raw exchange data
through `market_data`.

### `market_data_backfill`

Historical market-data backfill and repair entrypoints. This crate owns bounded
backfill binaries such as `kuru_historical_market_data_writer` and
`perpl_backfill`, plus maintenance tools such as `finalize_market_data_files`.
The exchange parsers and Avro helpers still live in `market_data`.

### `market_data_viewer`

Live browser viewer and strategy controls.
It reads NATS envelopes and maintains its own engine book state.

### `signal_sampling`

Research row generation over historical market data. This crate owns sampler and
lookahead evaluation and the `signal_sampling` binary. It reads packets through
`market_data::replay` and the shared `engine::VenueEventLoop`, then evaluates
signals through the current market-data engine. The sampling/lookahead policy
lives here.

## Boundary Rules

- Keep `core`, `feed`, and `execution` venue-agnostic.
- Put normalized packet processing and signal callback dispatch in `engine`.
- Put packet/clock event-loop ordering in `engine::VenueEventLoop`.
- Put live exchange protocol adapters in `venues`.
- Put persisted market-data formats and replay readers in `market_data`.
- Put continuously running market-data capture binaries in
  `market_data_archive`.
- Put bounded historical backfills and market-data file maintenance binaries in
  `market_data_backfill`.
- Put signal sampling and lookahead logic in `signal_sampling`.
- Put strategy decision logic in `actors` and `strategy`, not in `runtime`.
- Put exchange simulation and queue-position models in `simulator`, not in
  `venues`, `strategy`, or `runtime`.
- Put process assembly, config-to-runtime wiring, and operator binaries in
  `runtime`.
- Avoid adding new top-level venue-specific crates; add venue modules under
  `venues` or `market_data` depending on whether the code is for trading or data
  capture/replay.
