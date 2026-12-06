"""First custom local experiment on the bundled multi-venue fixtures.

Builds a custom cross-venue fair-value Signal (Microprice + PriceForSize + Midpoint)
and sweeps `baseline_edge_bps` (2, 4, 6, 8 bps) with inventory skew in a single
`StrategySimulationBatch` pass over the 15-minute bundled test window.

Usage:
    python3 examples/first_experiment.py
    python3 examples/first_experiment.py --out /tmp/my_first_experiment
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
import tempfile

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from algo_trading.signals import LinearCombination, Microprice, Midpoint, PriceForSize
from algo_trading.strategy import (
    Quoter,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulationBatch,
)

MARKET_DATA_ROOT = REPO_ROOT / "tests" / "fixtures" / "market_data"

# Held-out 15-minute test window from the bundled fixtures (with 1-min warmup)
INIT_NS = 1_796_396_340_000_000_000
START_NS = 1_796_396_400_000_000_000
END_NS = 1_796_397_299_000_000_000

TRADED = "KURU2.MONUSDC"
REFS = ["COINBASE.MONUSD", "BINANCE.MONUSDTP", "BYBIT.MONUSDTP", "BYBIT.MONUSDT"]
EDGES_BPS = (2.0, 4.0, 6.0, 8.0)


def run_experiment(out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Build a custom valuation Signal (composed in Python; executed in Rust)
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
    for edge_bps in EDGES_BPS:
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
                output=SimulationOutput(out_dir / name, csvs=("fills", "actions")),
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

    print(f"Outputs written to: {out_dir}\n")
    header = f"{'Case':<12s} {'PnL ($)':>10s} {'Fills':>7s} {'Pass Vol':>12s} {'End Pos':>10s}"
    print(header)
    print("-" * len(header))
    for name in case_names:
        summary = result.summary["strategies"][name]
        stats = summary["instr_stats"][TRADED]
        print(
            f"{name:<12s} "
            f"{summary['pnl']:>10.2f} "
            f"{stats['num_fills']:>7d} "
            f"{stats['pass_volume']:>12,.0f} "
            f"{stats['ending_position']:>10,.0f}"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="First custom local strategy experiment.")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(tempfile.gettempdir()) / "my_first_experiment",
        help="Output directory for simulation CSVs and summaries.",
    )
    args = parser.parse_args(argv)
    run_experiment(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
