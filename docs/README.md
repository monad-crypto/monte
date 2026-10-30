# Algo Trading

This repo contains tools for building algorithmic trading strategies.

Signals and production infrastructure are written in Rust. Research workflows
are driven from Python, which builds configs, launches Rust binaries, and reads
the resulting datasets.

## Introduction

Start with [the quickstart guide](quickstart.md): set up a server, record data,
check coverage, fit a model, and build a production strategy.

For the Python research workflow, see
[examples/build_strategy.ipynb](../examples/build_strategy.ipynb).

Read [Execution Flow](concepts/execution-flow.md) next. It is the shortest path
to understanding how the pieces fit together.

### Core Principles

- Modularity: keep components small, explicit, and easy to compose.
- Minimize differences between research and production.
- Minimize codepath differences between venues. Venue differences should live
  primarily in the venue parsers and the exchange simulator; Signals can still
  be written for venue-specific behavior when needed.
- Use Rust to define runtime components, and Python to configure and mutate
  them.
- Python config objects are immutable, with deterministic hashes that are a
  function of their parameters.
- Prefer many simple Signals that compose into complex behavior. Write a new
  Signal when complex stateful behavior is needed.

## Market Data

The layer below Signals and Actors: how exchange data is normalized, how a
consumer builds a book from it, and how instruments are identified.

- [Market Data](concepts/market-data.md)
- [Market Updates And Packets](concepts/market-updates-and-packets.md)
- [Timestamps](concepts/timestamps.md): which clock a packet runs on, for
  on-chain and off-chain venues in replay and live.
- [Market Data Feeds](architecture/market-data-feeds.md): how a feed is seeded,
  maintained, and recovered.
- [Feed Validity](architecture/feed-validity.md): every way a feed becomes
  invalid and stops a strategy quoting.
- [Market Update Types](architecture/market-update-types.md)
- [Instruments](reference/instruments.md)
- [Instrument Metadata](reference/instrument-metadata.md)
- [Binance Streams](reference/binance-streams.md): every field on the Binance
  streams and which the recorder keeps.

## Order Entry

How a strategy's orders reach a venue and how the venue's answers come back:
order state, modifies, rejects, and how each venue and the simulator send
orders.

- [Order Management](concepts/order-management.md): order IDs, order states,
  modifies, and reject handling.
- [Execution And Simulator Semantics](concepts/execution-and-simulator-semantics.md):
  how the simulator answers orders and models latency.
- [Order Submission And Order Events](architecture/prod-strategy-architecture.md#8-order-submission-and-order-events):
  how live Kuru orders are sent, batched, and answered.
- [Risk And Shutdown Behavior](architecture/prod-strategy-architecture.md#9-risk-and-shutdown-behavior):
  live submit-reject and cancel-reject policies.

## Objects

The runtime components a strategy is built from, and the callbacks that drive
them.

- [Callback Structure](concepts/callback-structure.md)
- [Packet Lifecycle](architecture/packet-lifecycle.md)
- [Signals](concepts/signals.md)
- [Actors](concepts/actors.md)
- [Strategies](concepts/strategies/README.md)
  - [Position Model And Objective](concepts/strategies/position_model.md)
  - [PnL Monitor](concepts/strategies/pnl_monitor.md)
  - [Two-Instrument Strategy Example](concepts/strategies/two_instrument_strategy.md)
- [Object Configuration](architecture/object-configuration.md)

## Core Workflow

- [Write a New Signal](core-workflow/writing-a-new-signal.md)
- [Use the Signal Library](core-workflow/signal-library.md)
- [Sample Signals](core-workflow/signal-sampling.md)
- [Use Signal Viewer](core-workflow/signal-viewer.md)
- [Use Market Data Viewer](core-workflow/market-data-viewer.md)
- [Fit a Model](core-workflow/fitting-a-model.md)
- [Build a Strategy and Simulate](core-workflow/build-a-strategy.md)
- [Conduct Post-Trade Analysis](core-workflow/post-trade-analysis.md)
- [Summary: Quant Workflow](quant-workflow.md)

## Architecture

- [System Layout](architecture/system-layout.md)
- [Rust Architecture](architecture/rust-architecture.md)
- [Prod Strategy Architecture](architecture/prod-strategy-architecture.md)
- [Replay vs Live](concepts/replay-vs-live.md): where replay and live share the
  event loop and where they differ.
- [Live Deployment Design](architecture/live-deployment-design.md)
- [ADR 0001: Market Data Metadata Catalog](architecture/decisions/0001-market-data-metadata-catalog.md)

## Operations

- [Deployment](operations/deployment.md)
- [Running Live Strategies](operations/live-strategies.md)
- [Tracking Production Strategies](operations/strategy-repo.md)
- [Data Dashboard](operations/dashboard.md)
- [Market Data Correctness](core-workflow/market-data-correctness.md)
- [Market Stats](core-workflow/market-stats.md)
- [Data Backfill](operations/data-backfill.md)

## Reference

- [Glossary](glossary.md): canonical terms and the names they replace.
- [Config Schema](reference/config-schema.md)
- [CLI Commands](reference/cli-commands.md)

## Tools

- [Profiling](core-workflow/profiling.md)
- [Feed Replay](core-workflow/feed-replay.md): inspect normalized updates in the terminal.
