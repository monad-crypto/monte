# Algo Trading

This repo contains tools for building algorithmic trading strategies.

Signals and production infrastructure are written in Rust. Research workflows
are driven from Python, which builds configs, launches Rust binaries, and reads
the resulting datasets.

## Start Here

A reading path for someone new. Each step names the pages that matter; the
sections below index everything else.

1. **Get it running.** [Quickstart](quickstart.md) sets up a server, records
   data, fits a model, and runs a strategy. Skim the [Glossary](glossary.md)
   once: terms like segment, feed, and valuation have exact meanings here.
2. **See the whole system.** [System Overview](architecture/overview.md) for
   the processes and packet path, then [Quant Workflow](quant-workflow.md) for
   the research loop.
3. **Learn the concepts, bottom up.** [Market Data](concepts/market-data.md),
   [Signals](concepts/signals.md), [Strategies](concepts/strategies/README.md),
   and [Actors](concepts/actors/README.md). The rest of [Concepts](#concepts) goes
   deeper on each layer.
4. **Run the research loop.** [Sample Signals](core-workflow/signal-sampling.md),
   [Fit a Model](core-workflow/fitting-a-model.md), and
   [Build a Strategy and Simulate](core-workflow/build-a-strategy.md). The
   same loop runs end to end in
   [examples/build_strategy.ipynb](../examples/build_strategy.ipynb).
5. **Go live.** [Running Live Strategies](operations/live-strategies.md) in
   shadow mode first, then [Live Venues](operations/live-venues/README.md) for your
   venue, watched in [LiveViewer](core-workflow/live-viewer.md).
6. **Before your first PR.** Read [AGENTS.md](../AGENTS.md) and
   [Testing](core-workflow/testing.md): fixtures are the behavior spec, and
   reviewers read their diffs.

Adding a venue or changing a recorder or parser? Read
[Market Data Internals](#market-data-internals) after step 3.

## Concepts

How the system works, layer by layer from market data up to orders.

- **Market data**
  - [Market Data](concepts/market-data.md): what each venue sends, which
    clock a packet runs on, the corrections applied to a book, and when a
    feed is invalid.
  - How recorders, parsers, and feeds work underneath:
    [Market Data Internals](#market-data-internals).
- **Signals**
  - [Signals](concepts/signals.md): values, validity, impulses, and
    dependencies.
    - [Signal Callbacks](concepts/signal-callbacks.md): which callback a
      Signal implements, and when each runs.
  - How the Engine orders callbacks and builds configs:
    [Engine Internals](#engine-internals).
- **Strategies and orders**
  - [Strategies](concepts/strategies/README.md): position, PnL monitor, the
    strategy state machine, and how orders flow.
    - [Strategy Config](concepts/strategies/config.md): every key, feed
      settings, and a two-instrument example.
  - [Actors](concepts/actors/README.md): how `Quoter` and `Aggressor` price
    and size orders.
  - How the order manager and simulator work underneath:
    [Strategy Internals](#strategy-internals).

## Research

- Signals:
  [Write a New Signal](core-workflow/writing-a-new-signal.md),
  [Use the Signal Library](core-workflow/signal-library.md),
  [Sample Signals](core-workflow/signal-sampling.md),
  [Use Signal Viewer](core-workflow/signal-viewer.md)
- Models and strategies:
  [Fit a Model](core-workflow/fitting-a-model.md),
  [Build a Strategy and Simulate](core-workflow/build-a-strategy.md),
  [Conduct Post-Trade Analysis](core-workflow/post-trade-analysis.md)
- Tools:
  [Run Feed Replay](core-workflow/feed-replay.md),
  [Profile](core-workflow/profiling.md)

## Core Principles

- Modularity: keep components small, explicit, and easy to compose.
- Minimize differences between research and production.
- Minimize codepath differences between venues. Venue differences live mainly
  in the venue parsers and the exchange simulator; Signals can still be
  venue-specific when needed.
- Rust defines runtime components; Python configures them.
- Python config objects are immutable, with deterministic hashes derived from
  their parameters.
- Prefer many simple Signals that compose. Write a new Signal when complex
  stateful behavior is needed.

## Production

- Architecture:
  - [Prod Strategy Architecture](architecture/prod-strategy-architecture.md):
    the live strategy process, including
    [order submission](architecture/prod-strategy-architecture.md#order-submission-and-order-events)
    and [risk and shutdown](architecture/prod-strategy-architecture.md#risk-and-shutdown-behavior).
  - [Live Deployment Design](architecture/live-deployment-design.md): services,
    the live stream, and its envelope.
  - [Segment Index](architecture/segment-index.md): how finalized segments
    are registered, uploaded, and exported.
- Running it:
  - [Deployment](operations/deployment.md)
  - [Running Live Strategies](operations/live-strategies.md)
  - [Live Venues](operations/live-venues/README.md): per-venue setup, funding,
    and startup checks.
    - [Kuru Relay Order Entry](architecture/kuru-relay.md): how KURU2 orders
      are signed and sent through Kuru Relay.
  - [Use LiveViewer](core-workflow/live-viewer.md): live ladders, strategy
    status, and operator controls.
  - [Tracking Production Strategies](operations/strategy-repo.md)
- Market data operations:
  - [Live Recording Setup](operations/recorder-setup/README.md): recorder
    environment, per-venue settings, supervision, and repair.
  - [Data Dashboard](operations/dashboard.md)
  - [Market Stats](operations/market-stats.md)
  - [Data Backfill](operations/data-backfill/README.md)

## Reference

- [Glossary](glossary.md)
- [CLI Commands](reference/cli-commands.md)
- [Config Schema](reference/config-schema.md)
- [Signal Types](reference/signal-types.md): every Signal type's parameters
  and behavior.
- [Instruments](reference/instruments.md)
- [Instrument Metadata](reference/instrument-metadata.md)
- [Testing](core-workflow/testing.md): the suites, which fixtures pin which
  behavior, and how to regenerate and review them.

## Market Data Internals

For adding a venue or changing a recorder, venue parser, or feed. Strategy
and signal work does not need these.

- [Recording](architecture/recording.md): how recorders write segments and
  the live stream, and the contract every recorder keeps.
- [Market Data Feeds](architecture/market-data-feeds.md): how a feed is
  seeded, maintained, and recovered.
- [Feed Validity](architecture/feed-validity.md): every way a feed becomes
  invalid, how it recovers, where it shows, and the gaps it misses.
- [Timestamps](concepts/timestamps.md): why replay runs on receive time,
  on-chain restamping, rows without a receive time, and feed age.
- [Market Update Types](architecture/market-update-types.md): packets,
  updates, and the per-venue mapping.
- [Market Data Correctness](architecture/market-data-correctness.md): the
  invariants every venue parser and recorder must hold.
- [Venue Book Messages](architecture/venue-book-messages.md): each venue's
  channels, book messages, message rates, and how deep its book reaches.
- [Market Data Storage And Replay Spec](reference/market-data-spec/README.md): wire
  formats, segment schemas, and the on-chain recording engine.
  - [Binance Streams](reference/binance-streams.md): every field on the
    Binance streams and which the recorder keeps.

## Engine Internals

For implementing a Signal or changing the Engine. The
[System Overview](architecture/overview.md#packet-lifecycle-in-brief) and
[Signals](concepts/signals.md#python-construction) have the summaries a
newcomer needs.

- [Packet Lifecycle](architecture/packet-lifecycle.md): exact callback order
  within a packet and clock event.
- [Object Configuration](architecture/object-configuration.md): how Python
  configs become Rust objects, and what happens at startup.

## Strategy Internals

For debugging order or simulation behavior, or changing the order manager or
simulator. A strategy author needs only the summaries in
[Strategies](concepts/strategies/README.md#orders) and
[Build a Strategy](core-workflow/build-a-strategy.md#what-the-simulator-models).

- [Order Management](concepts/order-management.md): every order state and
  transition, one cancel in flight, modifies, and the reject policy.
- [Execution And Simulator Semantics](concepts/execution-and-simulator-semantics.md):
  the simulation loop, simulator time, latency parameters, and how each
  request is answered.
  - [Simulator Fill Model](concepts/simulator-fill-model/README.md): queue
    position, passive fills, and the level-venue queue estimate.

## Analysis

Measurements behind a past design choice. Read one when revisiting that choice;
the docs above state the resulting rules.

- [Handling Leading Trades](analysis/leading-trades.md): timing evidence for
  which venues apply trades to the book before the venue's book update.
