# Build A Strategy

## Contents

- [Intro](#intro)
- [Configure Actors and Strategy](#configure-actors-and-strategy)
- [Simulation Behavior](#simulation-behavior)
  - [Simulation Inputs](#simulation-inputs)
  - [Runtime Path](#runtime-path)
  - [Outputs](#outputs)
- [Run A Strategy Simulation](#run-a-strategy-simulation)
- [Validation](#validation)

## Intro

The strategy workflow is:

1. produce fair value from signals.
2. choose actor parameters.
3. replay or simulate.
4. run live with the same signal graph.

A strategy config contains:

- signals
- actors
- starting position and risk parameters
- PnL monitor parameters

Signals define fair value. Actors consume fair value.

## Configure Actors and Strategy

```python
from algo_trading.fit_signals import SpreadFilteredMidpointFitSignal
from algo_trading.signals import LinearCombination, Midpoint, PriceForSize
from algo_trading.strategy import Quoter, Strategy

instrument = "KURU.MONUSDC"

fair_value = LinearCombination(
    weights=[0.8, 0.2],
    signals=[
        PriceForSize("COINBASE.MONUSD", target_qty=10_000),
        Midpoint("OKX.MONUSDT"),
    ],
)

quoter = Quoter(
    valuation=fair_value,
    instrument=instrument,
    quantity=1_000,
    max_position=100_000,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)

pnl_mark_signal = SpreadFilteredMidpointFitSignal(
    instrument,
    max_relative_spread=0.01,
).get_signal()

strategy = Strategy(
    actors=[quoter],
    starting_position=0,
    pnl_mark_signal=pnl_mark_signal,
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_500,
        "pnl_mark_resume_delay_seconds": 10,
    },
)
```

`Strategy` automatically includes the Signals referenced by Actor valuations and
infers required feeds from Actors and Signals.

## Simulation Behavior

Simulation runs a Strategy over historical market-data files and routes the
Strategy's orders into the Rust exchange simulator. It is the main bridge
between fitted research Signals and live deployment.

Python `StrategySimulation` writes the simulation config and invokes the Rust
`strategy_simulation` binary from `algo-mm-runtime`.

Use `StrategySimulationBatch` when several Strategies should be replayed over
the same time window. Batch replay reads historical market data once, evaluates
the union of all requested Signals once, and fans the resulting signal context
out to each Strategy. Each Strategy owns its own order manager and simulator
copy, so one case removing simulated liquidity does not affect another case.

### Simulation Inputs

A simulation spec includes:

- the generated Strategy config.
- historical feed instruments.
- the simulation time window.
- the executable instrument.
- tick sizes and simulator timing parameters for submits, cancels, and fill
  notifications.
- output paths for action, response, and state CSVs.

The PnL mark signal comes from the Strategy config (`pnl_mark_signal`), not the
simulation spec.

### Runtime Path

The simulation runner reads historical market-data files, sends replay packets
through the shared `VenueEventLoop`, applies each packet or clock callback to
the same `MarketDataEngine` path used by signal sampling and live strategy code, and
lets the Strategy generate orders from updated Signals and Actors.

If `init_ns` is earlier than `start_ns`, replay packets and clock callbacks before
`start_ns` warm up Feed and Signal state without sending orders. Once the run
reaches `start_ns`, the same packet/clock ordering drives simulated trading.

Orders are applied to `algo-mm-simulator`, which emits normalized accepts,
rejects, cancels, and fills. The Strategy consumes those order events just as it
would consume events from a live venue. See
[Execution And Simulator Semantics](../concepts/execution-and-simulator-semantics.md)
for the order lifecycle, simulator latency parameters, fill timing, and
response CSV semantics.

For batch simulation, the replay path is still one `VenueEventLoop` and one
shared `MarketDataEngine`; only strategy/order state and simulated liquidity are
per case.

### Outputs

Simulation writes:

- `actions.csv`: strategy submits, cancels, modifies, and IOC submits with the decision
  context.
- `responses.csv`: simulated order acceptances, rejections, cancel
  acceptances and rejections, expiries, and fills.
- `states.csv`: strategy mode, PnL, drawdown, and PnL mark state.
- summary JSON containing aggregate counts, PnL, and per-instrument positions.

See [`crates/simulator/README.md`](../../crates/simulator/README.md) for lower
level simulator queue and fill assumptions.

## Run A Strategy Simulation

Use `StrategySimulation` when you want Python to construct a strategy, invoke
the Rust historical simulator, and return the action/fill outputs:

```python
import csv
from pathlib import Path

from algo_trading.signals import Midpoint
from algo_trading.strategy import (
    Quoter,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
)

repo = Path.cwd()
valuation = Midpoint("COINBASE.MONUSD")

quoter = Quoter(
    valuation=valuation,
    instrument="KURU.MONUSDC",
    quantity=1_000,
    max_position=3_000,
    baseline_edge_bps=0.5,
    prop_skew_entry=0,
    prop_skew_exit=0,
    prop_maintain=0,
)

strategy = Strategy(
    actors=[quoter],
    pnl_mark_signal=valuation,
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_000,
    },
    max_short_position=10_000,
)

output = SimulationOutput(
    actions_csv=repo / "target/simulation/actions.csv",
    responses_csv=repo / "target/simulation/responses.csv",
)

simulation = StrategySimulation(
    strategy=strategy,
    market_data_root=repo / "tests/fixtures/market_data",
    start_ns=1782694800000000000,
    end_ns=1782694860000000000,
    output=output,
    simulator=SimulatorConfig(
        "KURU.MONUSDC",
        submit_latency_to_md_ms=400,
        cancel_latency_to_md_ms=400,
    ),
    instruments=["KURU.MONUSDC", "COINBASE.MONUSD"],
    tick_sizes={"KURU.MONUSDC": 0.000001},
)

result = simulation.run(repo)
actions = list(csv.DictReader(result.actions_csv.open()))
responses = list(csv.DictReader(result.responses_csv.open()))

print(result.summary)
print(actions[:3])
print(responses[:3])
```

`simulation.run(...)` writes a JSON config next to the requested outputs and
runs the `strategy_simulation` binary from `algo-mm-runtime`. The returned
`SimulationResult` contains:

- `summary`: parsed JSON with top-level `pnl`, `closed_usd`, and
  `instr_stats`.
- `actions_csv`: path to the strategy action records. These include
  `position_instr`, the strategy's instrument position at the action timestamp.
- `responses_csv`: path to order response records, including acceptances,
  rejections, cancel responses, expiries, and fills.

Use the returned paths with `csv.DictReader`, pandas, DuckDB, or any other CSV
reader when the caller wants rows in memory rather than files on disk.

To compare several parameterizations over the same replay, build named
simulation cases:

```python
from algo_trading.strategy import SimulationCase, StrategySimulationBatch

cases = []
for edge_bps in [1, 2, 4, 8]:
    strategy = Strategy(
        actors=[
            Quoter(
                valuation=valuation,
                instrument="KURU.MONUSDC",
                quantity=1_000,
                max_position=3_000,
                baseline_edge_bps=edge_bps,
                prop_skew_entry=0,
                prop_skew_exit=0,
                prop_maintain=0,
            )
        ],
        pnl_mark_signal=valuation,
        pnl_monitor_params={
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1_000,
        },
    )
    name = f"edge_{edge_bps}bps"
    cases.append(
        SimulationCase(
            name=name,
            strategy=strategy,
            output=SimulationOutput(
                actions_csv=repo / "target/sim_batch" / name / "actions.csv",
                responses_csv=repo / "target/sim_batch" / name / "responses.csv",
            ),
        )
    )

batch = StrategySimulationBatch(
    cases=cases,
    market_data_root=repo / "tests/fixtures/market_data",
    start_ns=1782694800000000000,
    end_ns=1782694860000000000,
    simulator=SimulatorConfig("KURU.MONUSDC"),
    instruments=["KURU.MONUSDC", "COINBASE.MONUSD"],
    tick_sizes={"KURU.MONUSDC": 0.000001},
)

batch_result = batch.run(repo)
print(batch_result.summary["strategies"])
```

## Validation

The simulator records zero fees.
Include fees and gas costs in a separate cost analysis when evaluating results.

Before live trading:

- simulate on an out-of-sample period from fitting.
- review valuation outliers and the percentage of time the valuation is invalid;
  repeated issues often point to underlying signal behavior that should be
  understood before promotion.
- inspect action and response records for bad fills, unexpected cancels, and
  periods where the strategy was active with stale or invalid fair value.
- use interesting fills as starting points for investigation in
  [Signal Viewer](signal-viewer.md).
- compare performance across liquidity regimes using
  [Market Stats](market-stats.md).

See [Actors](../concepts/actors.md) and
[Strategies](../concepts/strategies/README.md).
