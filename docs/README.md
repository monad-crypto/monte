# Algo Trading

This repo contains tools for building algorithmic trading strategies.

Signals and production infrastructure are written in Rust. Research workflows
are driven from Python, which builds configs, launches Rust binaries, and reads
the resulting datasets.

## Quickstart

Start with [the quickstart guide](quickstart.md): set up a server, capture data,
check coverage, fit a model, and build a production strategy.

For the Python research workflow, see
[examples/build_strategy.ipynb](../examples/build_strategy.ipynb).

## Core Principles

- Modularity: keep components small, explicit, and easy to compose.
- Minimize differences between research and production.
- Minimize codepath differences between exchanges. Exchange differences should
  live primarily at the parser and simulator level; Signals can still be written
  for exchange-specific behavior when needed.
- Use Rust to define runtime components, and Python to configure and mutate
  them.
- Python config objects are immutable, with deterministic hashes that are a
  function of their parameters.
- Prefer many simple Signals that compose into complex behavior. Write a new
  Signal when complex stateful behavior is needed.

## Core Concepts

- [Execution Flow](concepts/execution-flow.md)
- [Market Data](concepts/market-data.md)
- [Market Updates And Packets](concepts/market-updates-and-packets.md)
- [Callback Structure](concepts/callback-structure.md)
- [Signals](concepts/signals.md)
- [Actors](concepts/actors.md)
- [Strategies](concepts/strategies/README.md)
- [Execution And Simulator Semantics](concepts/execution-and-simulator-semantics.md)
- [Replay vs Live](concepts/replay-vs-live.md)

## Core Workflow

- [Write a New Signal](core-workflow/writing-a-new-signal.md)
- [Use the Signal Library](core-workflow/signal-library.md)
- [Capture Data with SignalDump](core-workflow/signal-dump.md)
- [Use Signal Viewer](core-workflow/signal-viewer.md)
- [Use Market Data Viewer](core-workflow/market-data-viewer.md)
- [Fit a Model](core-workflow/fitting-a-model.md)
- [Build a Strategy and Simulate](core-workflow/build-a-strategy.md)
- [Conduct Post-Trade Analysis](core-workflow/post-trade-analysis.md)
- [Summary: Quant Workflow](quant-workflow.md)

## Architecture Detail

- [Packet Lifecycle](architecture/packet-lifecycle.md)
- [Market Update Types](architecture/market-update-types.md)
- [Object Configuration](architecture/object-configuration.md)
- [System Layout](architecture/system-layout.md)
- [Rust Architecture](architecture/rust-architecture.md)
- [Prod Strategy Architecture](architecture/prod-strategy-architecture.md)
- [ADR 0001: Market Data Metadata Catalog](architecture/decisions/0001-market-data-metadata-catalog.md)
- [ADR 0002: Live Book Validity And Recovery](architecture/decisions/0002-live-book-validity.md)

## Infrastructure

- [Live Deployment Design](architecture/live-deployment-design.md)

## Config

- [Config Schema](reference/config-schema.md)
- [Instruments](reference/instruments.md)
- [Instrument Metadata](reference/instrument-metadata.md)

## Operations

- [Market Data Capture Dashboard](operations/dashboard.md)
- [Market Stats](core-workflow/market-stats.md)
- [Market Data Correctness](core-workflow/market-data-correctness.md)
- [Data Backfill](operations/data-backfill.md)
- [Deployment](operations/deployment.md)
- [Running Live Strategies](operations/live-strategies.md)

## Tools

- [CLI Commands](reference/cli-commands.md)
- [Profiling](core-workflow/profiling.md)
- [Feed Replay](core-workflow/feed-replay.md): inspect normalized updates in the terminal.
