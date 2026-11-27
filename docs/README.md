# Algo Trading

This repo contains tools for building algorithmic trading strategies.

Signals and production infrastructure are written in Rust. Research workflows
are driven from Python, which builds configs, launches Rust binaries, and reads
the resulting datasets.

Research and production share one code path: a signal or strategy behaves the
same in signal sampling, simulation, and live trading. Venue differences live
mainly in the venue parsers and the exchange simulator. The full design
principles are in the
[System Overview](architecture/overview.md#design-principles).

## Start Here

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
   venue, watched in [LiveViewer](core-workflow/live-viewer/README.md).
6. **Before your first PR.** Read [AGENTS.md](../AGENTS.md) and
   [Testing](core-workflow/testing.md): fixtures are the behavior spec, and
   reviewers read their diffs.

Adding a venue or changing a recorder or parser? Read
[Market Data Internals](#market-data-internals) after step 3.

## Concepts

- **Market data**
  - [Market Data](concepts/market-data.md): what each venue sends, which
    clock a packet runs on, the corrections applied to a book, and when a
    feed is invalid.
    - [Instruments](reference/instruments.md): canonical instrument IDs and
      where to find which instruments exist.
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
  [Signal Types](reference/signal-types.md) (every type's parameters),
  [Sample Signals](core-workflow/signal-sampling.md),
  [Use Signal Viewer](core-workflow/signal-viewer.md)
- Models and strategies:
  [Fit a Model](core-workflow/fitting-a-model.md),
  [Build a Strategy and Simulate](core-workflow/build-a-strategy.md),
  [Conduct Post-Trade Analysis](core-workflow/post-trade-analysis.md)
- Tools:
  [Run Feed Replay](core-workflow/feed-replay.md),
  [Profile](core-workflow/profiling.md)

## Production

In the order you set it up: a host, then recording, then live trading. How
each piece works underneath is in the internals sections below.

- **Set up a host**
  - [Deployment](operations/deployment.md): the services config, what a
    minimal host needs, and the host helper.
    - [NATS Server](operations/nats-server.md): production's settings,
      restarting safely, and delivery latency.
  - [Users And Permissions](operations/users-and-permissions.md): the service
    user, operator access, file modes, and the strategy unit.
- **Record market data**
  - [Live Recording Setup](operations/recorder-setup/README.md): recorder
    environment, per-venue settings, supervision, and repair.
  - [Data Backfill](operations/data-backfill/README.md): record a past range,
    build fixtures, and repair history.
  - [Data Dashboard](operations/dashboard.md): coverage and hourly stats.
    - [Market Stats](operations/market-stats.md): the hourly stats job behind
      it.
- **Trade live**
  - [Running Live Strategies](operations/live-strategies.md): shadow mode,
    live mode, and pre-trade checks.
  - [Live Venues](operations/live-venues/README.md): per-venue setup, funding,
    and startup checks.
  - [Use LiveViewer](core-workflow/live-viewer/README.md): live ladders,
    strategy status, and operator controls.
    - [LiveViewer Development](core-workflow/live-viewer/development.md): the
      `/events` stream, UI development against live data, and the design
      system.
  - [Tracking Production Strategies](operations/strategy-repo.md): keeping a
    versioned record of what runs in prod.

## Working In The Repo

For anyone writing code or configs, whatever the topic.

- [AGENTS.md](../AGENTS.md): the rules for every change: commit format,
  terminology, tests, and per-area checklists.
- [Glossary](glossary.md): the canonical terms and the names they replace.
- [CLI Commands](reference/cli-commands.md): common repo commands, by task.
- [Config Schema](reference/config-schema.md): every field of the JSON
  configs Python writes and Rust reads.
- [Testing](core-workflow/testing.md): the suites, which fixtures pin which
  behavior, and how to regenerate and review them.

## Market Data Internals

Reference materials for adding a venue or changing a recorder, venue parser,
or feed, in the order data flows. Adding a venue: start with Recording and the
Market Data Correctness checklist.

- **From venue to segment**
  - [Recording](architecture/recording.md): how recorders write segments and
    the live stream, and the contract every recorder keeps.
  - [Venue Book Messages](architecture/venue-book-messages.md): each venue's
    channels, book messages, message rates, and how deep its book reaches.
    - [Binance Streams](reference/binance-streams.md): every field on the
      Binance streams and which the recorder keeps.
  - [Market Definitions](architecture/market-definitions.md): how a recorder
    names a market, and the definition each segment carries.
  - [Instrument Metadata](reference/instrument-metadata.md): per-instrument
    quantity multipliers, and how to check and change them.
  - [Market Data Storage And Replay Spec](reference/market-data-spec/README.md):
    wire formats, segment schemas, and the on-chain recording engine.
- **Storing and distributing segments**
  - [Segment Index](architecture/segment-index.md): how finalized segments are
    registered, uploaded, and exported.
  - [Live Deployment Design](architecture/live-deployment-design.md): the
    production services, live stream transport and envelope, segment
    lifecycle, and host layout.
- **From segment to packet**
  - [Market Update Types](architecture/market-update-types.md): packets,
    updates, and the per-venue mapping.
  - [Timestamps](concepts/timestamps.md): why replay runs on receive time,
    on-chain restamping, rows without a receive time, and feed age.
  - [Market Data Correctness](architecture/market-data-correctness.md): the
    invariants every venue parser and recorder must hold.
- **From packet to feed**
  - [Market Data Feeds](architecture/market-data-feeds.md): how a feed is
    seeded, maintained, and recovered.
  - [Feed Validity](architecture/feed-validity.md): every way a feed becomes
    invalid, how it recovers, where it shows, and the gaps it misses.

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

For debugging order, simulation, or live strategy behavior, or changing the
order manager, simulator, or live process. A strategy author needs only the
summaries in [Strategies](concepts/strategies/README.md#orders) and
[Build a Strategy](core-workflow/build-a-strategy.md#what-the-simulator-models).

- [Order Management](concepts/order-management.md): every order state and
  transition, one cancel in flight, modifies, and the reject policy.
- [Execution And Simulator Semantics](concepts/execution-and-simulator-semantics.md):
  the simulation loop, simulator time, latency parameters, and how each
  request is answered.
  - [Simulator Fill Model](concepts/simulator-fill-model/README.md): queue
    position, passive fills, and the level-venue queue estimate.
- [Prod Strategy Architecture](architecture/prod-strategy-architecture.md):
  the live strategy process: startup, threads, order submission, risk, and
  shutdown.
  - [Kuru Relay Order Entry](architecture/kuru-relay.md): how KURU2 orders
    are signed and sent through Kuru Relay.

## Analysis

Measurements behind past design choices:

- [Handling Leading Trades](analysis/leading-trades.md): timing evidence for
  which venues apply trades to the book before the venue's book update.
