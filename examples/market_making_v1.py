"""Build experimental live-paper configs from an explicit public feed inventory.

Usage: PYTHONPATH=src .venv/bin/python examples/market_making_v1.py feeds.json run-dir
feeds.json is a JSON list of canonical instrument IDs. At least three eligible
venues per asset are required. No credentials or real order clients are used by
monte_bot --paper-live. Review venue grids, fees and all assumptions before use.
"""
import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import time

from monte.signals import Microprice
from monte.strategy import Quoter, Strategy
from monte.strategy.references import basis_adjusted_reference, compile_references


def build(feeds, directory):
    instruments = [f"HYPERLIQUID.{asset}USDCP" for asset in ("BTC", "ETH", "SOL")]
    policy = dict(gross_budget_usd=10000, net_limit_usd=2000, asset_limit_usd=5000,
                  lookback_seconds=60, horizon_seconds=5, range_multiplier=.25,
                  target_ticks=5, min_ticks=2, band_half_ticks=2,
                  net_pressure_ticks=10, asset_pressure_ticks=2,
                  maker_fee_bps=1.5, max_feed_age_seconds=2)
    signals, valuations, diagnostics, counts = {}, {}, {}, {}
    feeds = sorted(set(feeds))
    for asset, instrument in zip(("BTC", "ETH", "SOL"), instruments):
        venues = defaultdict(list)
        for feed in feeds:
            venue, symbol = feed.split(".", 1)
            if symbol.startswith(asset):
                venues[venue].append(feed)
        if instrument not in feeds or len(venues) < 3:
            raise ValueError(f"{asset} requires its Hyperliquid feed and at least three reference venues")
        reference = basis_adjusted_reference(instrument, dict(venues))
        configs, ids = compile_references({"fair_value": reference.fair_value, **reference.diagnostics})
        signals.update((s["id"], s) for s in configs)
        valuations[instrument] = ids.pop("fair_value")
        diagnostics[instrument] = ids
        counts[asset] = len(venues)
    policy["reference_diagnostics"] = diagnostics
    actors = [Quoter(instrument=i, valuation=valuations[i], quantity=1,
                     iterations_widen=1000000, iterations_max=1000000,
                     baseline_edge_bps=1, prop_skew_entry=0, prop_skew_exit=0,
                     prop_maintain=.4, prop_improve=.4, post_only=True,
                     price_change_mode="cancel_then_submit") for i in instruments]
    strategy = Strategy(actors=actors, feeds=[{"instrument": i} for i in feeds],
                        pnl_monitor_params={"drawdown_reduce": 100, "drawdown_shutdown": 200},
                        pnl_mark_signal={i: Microprice(i, exclude_own_orders=True) for i in instruments},
                        portfolio_policy=policy).to_dict()
    signals.update((s["id"], s) for s in strategy["signals"])
    strategy["signals"] = list(signals.values())
    runtime = dict(strategy_id="MarketMakingV1:paper", venues=[dict(
        type="Hyperliquid", instrument=i, tick_size=tick, native_id=asset,
        leverage=1, private_key_env=f"PAPER_UNUSED_{asset}")
        for i, asset, tick in zip(instruments, ("BTC", "ETH", "SOL"), (1, .1, .001))],
        max_feed_silence_seconds={i: 2 for i in instruments})
    paper = dict(size_steps=dict(zip(instruments, (.00001, .0001, .01))),
                 submit_latency_ms=100, cancel_latency_ms=100,
                 fill_notification_latency_ms=50, maker_fee_bps=1.5, taker_fee_bps=4.5)
    parameters = {k: v for k, v in policy.items() if k != "reference_diagnostics"}
    parameters.update(reference_feeds=len(feeds), reference_venues=counts,
                      basis_seconds=60, reference_freshness_seconds=2, reference_outlier_bps=50,
                      min_reference_venues=3, reference_clamp_bps=20,
                      reference_aggregation="equal-venue basis-adjusted median",
                      **{k: v for k, v in paper.items() if k != "size_steps"})
    manifest = dict(run_id=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
                    start_ns=time.time_ns(), execution_mode="live paper", parameters=parameters,
                    assumptions="Experimental virtual $10,000 budget, $100 lots; native queue simulation with real incoming feeds. No real orders.",
                    limitations="Level queues are estimates; no funding, liquidation or market impact. Basis is not exact FX. New process starts flat; preserve old audit files. Parameters are read-only.")
    directory.mkdir(parents=True, exist_ok=False)
    for name, value in (("strategy", strategy), ("runtime", runtime), ("paper", paper), ("manifest", manifest)):
        (directory / f"{name}.json").write_text(json.dumps(value, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("feeds", type=Path)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    build(json.loads(args.feeds.read_text()), args.directory)
