# Object Configuration

Signals, actors, strategies, and signal sampling jobs use JSON object graphs.
Python builds immutable configuration objects.
It derives IDs from their parameters and serializes their dependencies.
Rust validates the JSON and constructs runtime components.

## Object Shape

Each configured object is represented as a JSON object with:

- `id`: a deterministic object key, when the object may be referenced elsewhere.
- `type`: the object family Rust should instantiate.
- family-specific parameters.

For example, generated Signal JSON includes deterministic Signal IDs:

```json
{
  "signals": [
    {
      "id": "PriceForSize:...",
      "type": "PriceForSize",
      "instrument": "COINBASE.MONUSD",
      "target_qty": 1000,
      "metric": "mean"
    }
  ]
}
```

Each object type defines its parameters.
Rust validates the JSON independently of Python.

## Object References

Objects can refer to other objects by key instead of embedding the full child
object inline. This keeps the JSON graph explicit, lets shared dependencies be
defined once, and gives Rust a stable dependency graph to instantiate and
topologically sort.

In generated Strategy JSON, an actor's valuation Signal can reference dependency
Signal IDs rather than inline nested Signal definitions:

```json
{
  "id": "LinearCombination:...",
  "type": "LinearCombination",
  "weights": [0.8, 0.2],
  "signals": [
    "PriceForSize:...",
    "Midpoint:..."
  ]
}
```

Referenced objects must be present in the corresponding top-level object list,
such as the Strategy's generated `signals` list. Rust should reject missing
references, duplicate IDs, and dependency cycles.

## Python Construction

The Python library prepares JSON for signal sampling jobs and Strategies. Python
objects should be immutable, and deterministic hashes or IDs should be a
function of their parameters. Constructing the same object with the same
parameters should produce the same key.

Example signal sampling construction:

```python
from algo_trading.signal_sampling import BookSampler, TradeSampler, SignalSamplingSpec, SignalSampling
from algo_trading.signals import PriceForSize

sizes = [1000, 5000, 10000]
pfss = [PriceForSize(instrument='COINBASE.MONUSD', target_qty=x) for x in sizes]

samplers = [
    BookSampler("COINBASE.MONUSD", bbo_price_only=True),
    TradeSampler("COINBASE.MONUSD", min_quantity=1000),
]

dc = SignalSamplingSpec(
    signals=pfss,
    output_signals=pfss,
    samplers=samplers,
    init_ts="2026-06-29T01:00:00Z",
    start_ts="2026-06-29T01:00:10Z",
    end_ts="2026-06-29T01:01:00Z",
    output_path="target/samples/depth.csv",
)
process = SignalSampling.run(dc)  # invokes the Rust binary
print(process.returncode)
# Read target/samples/depth.csv to load the output values.
```

`init_ts` is the first requested replay timestamp. `start_ts` is the first
timestamp eligible for CSV output, so signal sampling can warm feeds and Signals
before writing rows.

Signal sampling specs may also include `lookaheads`. A lookahead creates one pending
future snapshot each time a sampler fires, then fills an extra output column for
the original row when its condition is satisfied. Supported conditions are:
fixed elapsed time (`TimeLookahead`), instrument-scoped event clocks
(`TradeCountLookahead`, `BBOPriceChangeLookahead`, and
`BBOQuantityChangeLookahead`), cumulative trade volume (`VolumeLookahead`), and
a monotonic signal threshold (`SignalLookahead`). If the condition is not met
before the sampling ends, or the snapshotted signal is invalid, the output cell
is blank.

Example Strategy construction:

```python
from algo_trading.strategy import Quoter, Aggressor, Strategy
from algo_trading.signals import PriceForSize, Midpoint, LinearCombination

instr = 'KURU.MONUSDC'

weights = [0.8, 0.2]
signals = [PriceForSize(instrument='COINBASE.MONUSD', target_qty=10000), Midpoint(instrument='OKX.MONUSDT')]
fair_value = LinearCombination(weights=weights, signals=signals)

quoter = Quoter(
    valuation=fair_value,
    instrument=instr,
    quantity=1000,
    max_position=100_000,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)
aggressor = Aggressor(
    valuation=fair_value,
    instrument=instr,
    quantity=1000,
    max_position=100_000,
    baseline_edge_bps=1,
    prop_skew_entry=0.3,
    prop_skew_exit=0.15,
)

strategy = Strategy(
    actors=[quoter, aggressor],
    starting_position=0,
    max_short_position=500_000,
    pnl_monitor_params={'drawdown_reduce': 500, 'drawdown_shutdown': 1500},
)
json_str = strategy.to_json()  # this can be run with the binary
```

## Runtime Boundary

Strategies and production infrastructure are written in Rust. Research
workflows are driven from Python, which builds configs, launches Rust binaries,
and reads the resulting outputs. The JSON boundary is the contract between
those layers.
