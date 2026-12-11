<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/monte-logo-white.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/monte-logo-black.svg">
  <img alt="monte" src="docs/assets/monte-logo-black.svg" width="220">
</picture>

An open-source Rust and Python framework for recording market data, researching microstructure signals, running queue-accurate simulations, and operating live algorithmic market-making strategies across centralized exchanges and on-chain order books.

**One code path from tick replay to live trading:** signal sampling, strategy simulation, shadow live, and live execution all run the same Rust packet loop, `MarketDataEngine`, `SignalGraph`, and `StrategyEngine`. Python builds deterministic JSON configurations, runs research and model fitting, and analyzes post-trade results.

**[Documentation](https://monte.trade)** · **[Trading Primer (New to Quant?)](docs/trading-primer.md)** · **[Interactive Signal Viewer Demo](https://monte.trade/demo/signal-viewer/)** · **[5-Minute Local Quickstart](#1-run-the-5-minute-local-quickstart-no-server-db-or-api-keys)** · **[Telegram](https://t.me/monte_users)**

![LiveViewer showing ladder-aligned live price charts, resting order lifetimes, fill arrows, and multi-venue order-book ladders across Hyperliquid, Lighter, KURU2, Binance, Bybit, Coinbase, and OKX](docs/assets/live-viewer.jpg)
*LiveViewer monitoring a quoting strategy alongside real-time order-book ladders across on-chain and centralized venues (see also the [interactive Signal Viewer demo](https://monte.trade/demo/signal-viewer/)).*

---

## Why This Stack

- **Research-to-production parity:** Signals, actors, risk controls, and order state machines run identically in replay, simulation, shadow mode, and live execution.
- **Hybrid CEX + on-chain CLOB + AMM coverage:** Record and normalize centralized exchanges, perp DEXs, EVM order-by-order CLOBs, and Uniswap v3/v4 pools into one unified feed and signal graph.
- **Microstructure-accurate simulator:** Order-by-order queue tracking for L3 venues, empirically measured level-venue queue models (`book_lead_ns`) for L2 venues, configurable feed/order latencies, and `exclude_own_orders` microprice markouts.
- **Full vertical workflow:** Market-data recorders, Avro segment archival, NATS live streaming, Postgres segment catalog, Data Dashboard, LiveViewer (real-time order ladders and operator controls), and post-trade analysis.
- **Deterministic & AI-agent friendly:** Behavior is pinned by replay fixtures (`tests/fixtures/`), and the repo includes structured engineering rules ([AGENTS.md](AGENTS.md)) and reusable agent skills (`skills/`).

---

## Architecture

```mermaid
flowchart TD
    LiveEx[Live venue streams] --> Recording[Recorder]
    HistEx[Historical APIs / chain logs] --> Backfill[Backfill]
    Recording --> Files[(Avro Segments)]
    Recording --> NATS[(Core NATS live stream)]
    Backfill --> Files

    Files --> Reader[Historical Replay]
    NATS --> Consumer[Live Consumer]
    Reader --> Loop[VenueEventLoop]
    Consumer --> Loop

    Loop --> Engine[MarketDataEngine: Feeds + SignalGraph]
    Engine --> Strategy[StrategyEngine: Actors, Risk, OrderManager]
    Engine --> Sampling[SignalSamplingProcess]

    Strategy --> Venue[ExecutionVenue]
    Venue --> Sim[Exchange Simulator]
    Venue --> Live[Live Venue Adapter]
    Sampling --> CSV[(Sample Table / Signal Viewer)]
```

See [System Overview](docs/architecture/overview.md) for the full packet lifecycle and process layout.

---

## Supported Venues

| Venue | Market Data | Order Entry | Chain | Type | Granularity |
| :--- | :---: | :---: | :--- | :--- | :--- |
| **Kuru (KURU2)** | [✓](docs/venues/market-data/kuru2.md) | [✓](docs/venues/order-entry/kuru2.md) | Monad | Spot | Order by order |
| **HelloTrade** | [✓](docs/venues/market-data/hellotrade.md) | [✓](docs/venues/order-entry/hellotrade.md) | Monad | Perpetual | Levels |
| **Crystal** | [✓](docs/venues/market-data/crystal.md) | [✓](docs/venues/order-entry/crystal.md) | Monad | Spot | Order by order |
| **Uniswap v3 (UNIV3)** | [✓](docs/venues/market-data/univ3.md) | | Monad | Spot (AMM) | Levels (from pool) |
| **Uniswap v4 (UNIV4)** | [✓](docs/venues/market-data/univ4.md) | | Monad | Spot (AMM) | Levels (from pool) |
| **Hyperliquid** | [✓](docs/venues/market-data/hyperliquid.md) | [✓](docs/venues/order-entry/hyperliquid.md) | Hyperliquid | Perpetual | Levels |
| **Lighter** | [✓](docs/venues/market-data/lighter.md) | [✓](docs/venues/order-entry/lighter.md) | Lighter | Perpetual | Levels |
| **Binance** | [✓](docs/venues/market-data/binance.md) | [✓](docs/venues/order-entry/binance.md) | Off-chain | Spot, perpetual | Levels |
| **Bitget** | [✓](docs/venues/market-data/bitget.md) | | Off-chain | Spot, perpetual | Levels |
| **Bybit** | [✓](docs/venues/market-data/bybit.md) | [✓](docs/venues/order-entry/bybit.md) | Off-chain | Spot, perpetual | Levels |
| **Crypto.com (CDC)** | [✓](docs/venues/market-data/cdc.md) | | Off-chain | Spot, perpetual | Levels |
| **Coinbase** | [✓](docs/venues/market-data/coinbase.md) | [✓](docs/venues/order-entry/coinbase.md) | Off-chain | Spot | Levels |
| **Gate** | [✓](docs/venues/market-data/gate.md) | | Off-chain | Spot, perpetual | Levels |
| **Kraken** | [✓](docs/venues/market-data/kraken.md) | [✓](docs/venues/order-entry/kraken.md) | Off-chain | Spot | Levels |
| **OKX** | [✓](docs/venues/market-data/okx.md) | [✓](docs/venues/order-entry/okx.md) | Off-chain | Spot, perpetual | Levels |
| **Upbit** | [✓](docs/venues/market-data/upbit.md) | | Off-chain | Spot | Levels |
| **NASDAQ** | [✓](docs/venues/market-data/nasdaq.md) (Databento) | | Off-chain | US equities | Top of book, levels, order by order |
| **NYSE** | [✓](docs/venues/market-data/nyse.md) (Databento) | | Off-chain | US equities | Levels, order by order |
| **NYSE Arca** | [✓](docs/venues/market-data/arca.md) (Databento) | | Off-chain | US equities | Levels, order by order |
| **Cboe BZX (BATS)** | [✓](docs/venues/market-data/bats.md) (Databento) | | Off-chain | US equities | Levels, order by order |
| **Cboe EDGX** | [✓](docs/venues/market-data/edgx.md) (Databento) | | Off-chain | US equities | Levels, order by order |
| **IEX** | [✓](docs/venues/market-data/iex.md) (Databento) | | Off-chain | US equities | Top of book |
| **Databento blended markets** (`EQUS.MINI`) | [✓](docs/venues/market-data/databento.md) | | Off-chain | US equities | Top of book |

---

## Quick Start

### Prerequisites

- **Rust:** `1.95+` (see [Cargo.toml](Cargo.toml))
- **Python:** `3.10+` (`3.12` recommended for research notebooks)
- **Node.js:** optional, for [Data Dashboard](data-dashboard/README.md) and [LiveViewer](apps/live-viewer)

### 1. Run the 5-Minute Local Quickstart (No Server, DB, or API Keys)

```sh
git clone https://github.com/monad-xyz/monte.git
cd monte

python3 examples/local_quickstart.py
```

This runs the entire research-to-simulation loop locally on the repository's bundled 30-minute multi-venue Avro fixtures (`COINBASE`, `BINANCE`, `BYBIT`, and `KURU2`) with zero external Python dependencies:

1. **Signal sampling** (`signal_sampling` Rust binary) over the 15-minute training window.
2. **Valuation fitting** (zero-intercept NNLS predicting 2-second `KURU2.MONUSDC` moves from multi-venue CEX order-book signals).
3. **Out-of-sample simulation** (`strategy_simulation` Rust binary) over the held-out 15-minute window quoting `KURU2.MONUSDC`, comparing a simple midpoint baseline against the fitted multi-venue valuation.
4. **Artifact export** of production-compatible `valuation.json` and `strategy.json`.

### 2. Optional: Install Python Notebook Libraries & Run Tests

The core Python package under `src/` uses only the standard library (`PYTHONPATH=src`). For Jupyter notebooks and the full fitting helpers, install the research libraries in a virtualenv:

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install pandas numpy scipy matplotlib jupyter
```

Run the Rust workspace tests and Python replay/simulation fixture tests:

```sh
cargo test --workspace
PYTHONPATH=src python3 -m unittest discover -s tests
```

> **Tip:** For research runs over large real datasets, set `MONTE_CARGO_PROFILE=release` so the Python wrappers build and run release binaries (5–7× faster, identical output). Leave it unset for test runs.

### 3. Run the Live Stack Locally (Docker Compose)

Spin up NATS, five live MON recorders (`COINBASE.MONUSD`, `HYPERLIQUID.MONUSDCP`, `KRAKEN.MONUSD`, `KURU2.MONUSDC`, `LIGHTER.MONUSDCP`), and **LiveViewer** on your laptop with one command (no API keys or cloud server required):

```sh
docker compose -f docker/docker-compose.yml up --build
# Open http://127.0.0.1:8787 to watch all five MON order-book ladders live
```

Finalized 15-minute Avro segments are written to `./.docker-data/market_data` and can be replayed directly with `MARKET_DATA_ROOT=./.docker-data/market_data`. See [docker/README.md](docker/README.md) for details—this Docker setup is an optional local testing sandbox; production hosts run native `systemd` services.

### 4. Try the Interactive Signal Viewer Demo

Step through a real Rust `signal_sampling` + `strategy_simulation` trace in your browser (multi-venue order books, fitted valuation signal tree, and simulated submits, cancels, and fills — no backend or API keys required):

```sh
python3 -m http.server 8000 --directory demo
# Open http://localhost:8000/
```

To regenerate the demo from the Rust binary and fixtures, run `python3 scripts/build_demo.py`.

### 5. End-to-End Production Recording, Modeling & Live Trading

Follow the [Production Setup Guide](docs/operations/production-setup.md) to deploy recorders, inspect coverage in the Data Dashboard, sample signals, fit a valuation model ([examples/build_strategy.ipynb](examples/build_strategy.ipynb)), simulate, and run a strategy in shadow mode and live mode watched in LiveViewer.

---

## Repository Layout

| Path | Description |
| :--- | :--- |
| `crates/` | Rust workspace: market data, feeds, signals, engine, actors, strategy, simulator, execution, venues, recorders, `signal_sampling`, `live_viewer`, and `runtime`. See [crates/README.md](crates/README.md). |
| `src/monte/` | Python package for declarative signal/strategy configs, replay orchestration, model fitting, and deployment helpers. |
| `apps/docs/` | VitePress documentation and hosted Signal Viewer demo site ([monte.trade](https://monte.trade)). |
| `apps/live-viewer/` | Real-time browser UI for order-book ladders, strategy status, and operator controls. |
| `data-dashboard/` | Web dashboard for market-data segment coverage and hourly market statistics. |
| `docs/` | Comprehensive documentation covering concepts, architecture, venues, workflows, and operations. Start at [docs/README.md](docs/README.md). |
| `examples/` | End-to-end Jupyter notebooks and local sampling/profiling scripts. |
| `demo/` | Static interactive Signal Viewer replay generated from real Rust `signal_sampling` + `strategy_simulation` outputs. |
| `control-repo-example/` | Template control repository for host deployment and production strategy tracking. |
| `skills/` | Reusable AI coding agent skills for adding market-data sources and building fair-value models. |
| `tests/` | Python integration, signal sampling, and strategy simulation fixture tests. |

---

## Documentation

- **[Documentation Index](docs/README.md)** — full map of concepts, workflows, internals, and venue guides
- **[Quickstart](docs/quickstart.md)** — 5-minute local quickstart and first-strategy walkthrough
- **[Production Setup](docs/operations/production-setup.md)** — cloud recorders, Postgres, Data Dashboard, and live trading
- **[Glossary](docs/glossary.md)** — canonical terminology (segments, feeds, signals, valuations, markouts)
- **[System Overview](docs/architecture/overview.md)** — design principles, processes, and packet flow
- **[Quant Workflow](docs/quant-workflow.md)** — signal sampling, fitting, simulation, and post-trade analysis

---

## Community, Contributing & Security

- **User Discussion:** Join the [Telegram group](https://t.me/monte_users) for questions and user discussion.
- **Contributing:** Please read [CONTRIBUTING.md](CONTRIBUTING.md) and [AGENTS.md](AGENTS.md) before opening a pull request.
- **Security:** This software can sign transactions and submit live orders. Please review [SECURITY.md](SECURITY.md) before running live strategies and for reporting vulnerabilities.

---

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

---

## Disclaimer

This software is experimental and provided for research and educational purposes. It has not been audited and may contain bugs, security vulnerabilities, or errors that could result in loss of funds. Use it at your own risk, and do not use it with assets you cannot afford to lose.

The software is provided “as is,” without warranty of any kind, as set out in the [LICENSE](LICENSE). Monad Foundation and the contributors do not operate, monitor, or control any deployment of this software, and are not responsible for how it is used or for any trading outcomes, including losses.

Nothing in this repository is investment, financial, trading, legal, or tax advice, or a recommendation to buy, sell, or trade any asset. Any strategies, parameters, or examples included are illustrative only and are not represented as profitable or suitable for live trading.

You are solely responsible for your use of this software and for complying with all laws and regulations that apply to you, including those governing market manipulation, spoofing, wash trading, algorithmic trading, licensing or registration, and sanctions. Inclusion of any venue, protocol, or integration does not imply endorsement of, or affiliation with, that venue or protocol.

### Experimental Market Making V1 (live paper only)

`monte_bot --paper-live` consumes the existing public NATS feeds and uses Monte's
native order-book queue simulator in place of a real execution venue. It starts
flat with one shared virtual BTC/ETH/SOL Hyperliquid portfolio. It does not load
secrets or construct real order clients. This mode is experimental: queue
positions are estimates, and funding, liquidation and market impact are absent.

Generate explicit configuration from a JSON list of canonical public feed IDs
(USD/USDT/USDC only, matching assets, at least three venues per asset):

```sh
PYTHONPATH=src .venv/bin/python examples/market_making_v1.py feeds.json paper-run
MONTE_PAPER_SETTINGS=paper-run/paper.json cargo run --release --bin monte_bot -- \
  --paper-live --config paper-run/runtime.json --strategy paper-run/strategy.json \
  --output-dir paper-run --initial-strategy-mode normal --nats-url nats://127.0.0.1:4222
.venv/bin/python apps/portfolio-viewer/server.py --live-paper --run paper-run
```

The read-only portfolio portal defaults to `http://127.0.0.1:8788`, with
`/api/state`, `/api/parameters` and `/api/health`. Its native price/order grid uses
the existing LiveViewer on port8787. Forward both ports when using SSH. Parameters
are displayed, not interactive controls. Portfolio charts default to the full
current session, including rotated telemetry segments, with bounded min/max
rendering, labeled gaps, Toronto date/time axes and timestamp tooltips. The
portal's native grid uses `paper_history=1&window=all` to bootstrap sampled
historical native microprice/fair value and recorded order lifetimes/fills from
`/api/market-history`; refreshing does not restart the simulated strategy.
Historical prices are sampled, not recovered tick data. Review generated fee, grid, latency,
virtual budget and range assumptions before use; they are not optimized values.

An optional Topic90 alpha overlay can be configured under `portfolio_policy.alpha`:
`{"version":1,"enabled":true,"gain":0.1,"max_bps":1.0,"base_fraction":0.25}`.
It subtracts the realized log move from the original forecast, shrinks the residual,
and caps the fair-price shift by both one basis point and a quarter of the causal
pre-inventory discretionary base distance. It applies the shift once; inventory
pressure, midpoint minimums and risk/PnL marks stay unchanged. These are experimental
settings, not fitted returns or confidence probabilities.

The optional bridge uses public Allora testnet publication events and authenticated
Atlas native Hyperliquid completed-minute anchors. It does not create a wallet or
submit on-chain transactions. Install `.[alpha]` in the project virtual environment.
With no control subject it only observes and records bounded receipts:

```sh
.venv/bin/python apps/topic90-alpha/bridge.py --manifest paper-run/manifest.json \
  --output paper-run/alpha-receipts --key-file /path/to/authorized-local.env
```

For native paper delivery, also pass its exact `--control-subject` and `--strategy-id`;
only loopback NATS is supported for this bridge. It matches registry dataset IDs and
exact candle openings, rejects future/expired/reordered rounds, and records the
publication, local receipt and anchor receipt. Missing anchors or a stale source
produce zero alpha. A renewed source-health lease lasts15 seconds; forecasts expire
at their original three-minute endpoint, with no age fade. Receipts rotate16MiB
segments with a1GiB preserved-total limit and20GiB-free floor; reaching either stops
ingestion rather than deleting audits. Source failure falls back to baseline quoting.
The dashboard separates reference/effective fair values, alpha diagnostics and
version history. New executable code requires a deliberate session transition;
versioned alpha controls supported by that executable preserve inventory.

The optional portfolio policy reserves all pending order exposure, including
cancel races, and adds stronger signed net-exposure pressure plus weaker local
position pressure to passive quote bands. References use equal-venue median
after causal recent-basis adjustment, freshness and outlier filtering; basis is
not exact FX conversion. Native actions/responses CSV, strategy logs, markouts
and one-second portfolio telemetry provide the audit trail. Quote/fill timestamps
use local receive time for simulated execution, while source packet timestamps
remain in the native audit. Invalid feeds pause quoting. Transport failure stops
safely; automatic reconnect preserving queue state is not implemented. Paper
delivery backlog instead cancels orders and invalidates feeds, discards untrusted
envelopes, waits one full freshness window of stable delivery, then reseeds only
from fresh full snapshots. Positions/cash remain continuous. Discarded intervals
are explicit simulation coverage gaps: possible fills during those intervals
are not estimated. Recovery does not relax the freshness or portfolio limits. Restart
creates a new flat session: preserve the old run and choose a new output folder.
Telemetry rotates into64MiB segments without deleting audit data, with a hard
maximum of16 segments per session (1GiB). Also set a local disk/output guard for a
long-running session. No profitability or fill-probability claim is made.
