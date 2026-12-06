# Your First Custom Experiment (Local)

You just ran [Quickstart](../quickstart.md) (`examples/local_quickstart.py`).
Before setting up a cloud server or Postgres database, you can use the repo's
bundled 30-minute multi-venue fixtures (`tests/fixtures/market_data`) as a fast
local sandbox to write your own Signal, sweep strategy parameters, and inspect
fills.

## What You'll Build

A 60-line Python script (stdlib only) that:
1. Builds a custom cross-venue fair-value `Signal` using `Microprice` and
   `PriceForSize`.
2. Runs **four `Quoter` parameterizations in a single pass** with
   `StrategySimulationBatch`, sweeping `baseline_edge_bps` (`2`, `4`, `6`, `8`
   bps) with inventory skew enabled.
3. Prints a comparison table and saves `fills.csv` and `actions.csv` for
   inspection.

## 1. Run the experiment script

The full script is checked in at [`examples/first_experiment.py`](../../examples/first_experiment.py). Run it from the repo root:

```sh
python3 examples/first_experiment.py
```

Here is the core of what it does (copy and modify it for your own experiments):

```python
from pathlib import Path

from algo_trading.signals import LinearCombination, Microprice, Midpoint, PriceForSize
from algo_trading.strategy import (
    Quoter,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulationBatch,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO_ROOT / "tests" / "fixtures" / "market_data"
OUT_DIR = Path("/tmp/my_first_experiment")

# Held-out 15-minute test window from the bundled fixtures (with 1-min warmup)
INIT_NS = 1_796_396_340_000_000_000
START_NS = 1_796_396_400_000_000_000
END_NS = 1_796_397_299_000_000_000

TRADED = "KURU2.MONUSDC"
REFS = ["COINBASE.MONUSD", "BINANCE.MONUSDTP", "BYBIT.MONUSDTP", "BYBIT.MONUSDT"]

# 1. Build a custom valuation Signal (compose building blocks in Python; Rust runs it)
fair_value = LinearCombination(
    weights=[0.5, 0.3, 0.2],
    signals=[
        Microprice("COINBASE.MONUSD"),
        PriceForSize("BINANCE.MONUSDTP", target_qty=25_000),
        Midpoint("BYBIT.MONUSDTP"),
    ],
)
pnl_mark = Midpoint(TRADED)

# 2. Sweep baseline_edge_bps in a single replay pass
cases = []
case_names = []
for edge_bps in (2.0, 4.0, 6.0, 8.0):
    name = f"edge_{int(edge_bps)}bps"
    case_names.append(name)
    strategy = Strategy(
        actors=[
            Quoter(
                instrument=TRADED,
                valuation=fair_value,
                quantity=10_000,
                baseline_edge_bps=edge_bps,
                price_change_mode="cancel_and_submit",
                prop_maintain=0.2,
                prop_skew_entry=0.3,   # widen the side that grows inventory
                prop_skew_exit=0.15,   # tighten the side that shrinks inventory
                iterations_widen=5,
                iterations_max=10,
            )
        ],
        pnl_mark_signal=pnl_mark,
        pnl_monitor_params={"drawdown_reduce": 4000, "drawdown_shutdown": 5000},
    )
    cases.append(
        SimulationCase(
            name=name,
            strategy=strategy,
            output=SimulationOutput(OUT_DIR / name, csvs=("fills", "actions")),
        )
    )

batch = StrategySimulationBatch(
    cases=cases,
    market_data_root=MARKET_DATA_ROOT,
    init_ns=INIT_NS,
    start_ns=START_NS,
    end_ns=END_NS,
    simulator=SimulatorConfig(
        instrument=TRADED,
        submit_latency_to_md_ms=400,
        cancel_latency_to_md_ms=400,
    ),
    instruments=[*REFS, TRADED],
    tick_sizes={TRADED: 0.000001},
)

result = batch.run(REPO_ROOT)

print(f"{'Case':<12s} {'PnL ($)':>10s} {'Fills':>7s} {'Pass Vol':>12s} {'End Pos':>10s}")
print("-" * 55)
for name in case_names:
    summary = result.summary["strategies"][name]
    stats = summary["instr_stats"][TRADED]
    print(
        f"{name:<12s} {summary['pnl']:>10.2f} {stats['num_fills']:>7d} "
        f"{stats['pass_volume']:>12,.0f} {stats['ending_position']:>10,.0f}"
    )
```

> **Tip:** Prefix with `ALGO_MM_CARGO_PROFILE=release` when running larger
> datasets (5–7× faster, identical output).

## 2. Inspect the outputs

Each case writes its own directory under `/tmp/my_first_experiment/<case>/`:

- `fills.csv` — every fill with timestamp, side, price, quantity, fee, and
  resulting position.
- `actions.csv` — every order submit/cancel decision and the fair-value signal
  that produced it.
- `result.json` — summary PnL, volumes, and order counts.

To evaluate whether your fills were profitable *after* the fill (markout
analysis) and see which files answer which debugging questions, see
[Post-Trade Analysis](post-trade-analysis.md).

## 3. Ideas to try next

- **Compare Signals:** swap `Microprice` for `SpreadFilteredMidpointFitSignal`
  or add a `TradeFlowImbalance` term from the [Signal Library](signal-library.md).
- **Try an `Aggressor`:** add an [Aggressor](../concepts/actors/aggressor.md)
  alongside `Quoter` inside `Strategy(actors=[...])` so the strategy takes
  liquidity when the book crosses far enough through `fair_value`.
- **Fit weights instead of guessing them:** use `examples/build_strategy.ipynb`
  and [Fitting A Model](fitting-a-model.md) to sample features and fit optimal
  weights on the first 15 minutes, then test on the second 15 minutes.
- **Scale up to real recorded data:** set up a cloud host with
  [Production Setup](../operations/production-setup.md).
