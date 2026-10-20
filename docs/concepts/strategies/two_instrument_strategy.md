# Two-Instrument Strategy Example

This example configures one Quoter for each instrument.
Both actors use the same reference price and global position projector.
Use two simulator configurations to test both executable instruments.
This example can only be simulated: the live bot trades one execution venue
per strategy process (Kuru, KURU2, or Crystal), and Perpl is not one of them.

```python
from algo_trading.signals import Midpoint
from algo_trading.strategy import LinearProjector, Quoter, Strategy

KURU_INSTRUMENT = "KURU.MONUSDC"
PERPL_INSTRUMENT = "PERPL.MONAUSDP"
FIT_INSTRUMENT = "COINBASE.MONUSD"

fair_value = Midpoint(FIT_INSTRUMENT)

global_position_projector = LinearProjector(
    instruments=[KURU_INSTRUMENT, PERPL_INSTRUMENT],
    weights=[1, 1],
)

common_quoter_params = {
    "valuation": fair_value,
    "quantity": 1_000,
    "max_position": 100_000,
    "max_global_position": 10_000,
    "prop_skew_global_entry": 0.2,
    "prop_skew_global_exit": 0.1,
    "global_position_projector": global_position_projector,
    "prop_skew_entry": 0.1,
    "prop_skew_exit": 0,
    "prop_maintain": 0.1,
    "price_change_mode": "cancel_and_submit",
}

kuru_quoter = Quoter(
    instrument=KURU_INSTRUMENT,
    baseline_edge_bps=3,
    global_position_projector_output_index=0,
    **common_quoter_params,
)

perpl_quoter = Quoter(
    instrument=PERPL_INSTRUMENT,
    baseline_edge_bps=5,
    global_position_projector_output_index=1,
    **common_quoter_params,
)

strategy = Strategy(
    actors=[kuru_quoter, perpl_quoter],
    pnl_valuation={
        KURU_INSTRUMENT: fair_value,
        PERPL_INSTRUMENT: fair_value,
    },
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_000,
        "pnl_valuation_resume_delay_seconds": 0,
    },
    max_short_position=200_000,
)

strategy_json = strategy.to_dict()
```
