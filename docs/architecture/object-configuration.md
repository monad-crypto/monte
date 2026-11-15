# Object Configuration

How signals, actors, strategies, and signal sampling specs are described as
JSON object graphs. For anyone writing configs from Python or reading them in
Rust.

- Python builds immutable config objects, derives each object's ID from its
  parameters, and serializes the object and its dependencies to JSON.
- Rust validates the JSON independently of Python and constructs the runtime
  components. Strategies and production infrastructure are Rust; research
  workflows are driven from Python, which builds configs, launches the Rust
  binaries, and reads their outputs. The JSON is the contract between them.
- Field-level schema: [Config schema](../reference/config-schema.md).

## Object Shape

Each configured object is a JSON object with:

- `id`: a deterministic key, when other objects may reference it.
- `type`: the object family Rust should instantiate.
- Family-specific parameters, defined per type.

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

## Object References

Objects refer to other objects by ID instead of embedding them inline. This
keeps the graph explicit, defines shared dependencies once, and gives Rust a
stable dependency graph to instantiate and sort topologically.

For example, an actor's valuation in generated strategy JSON lists its
dependency signal IDs:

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

- Referenced objects must be in the matching top-level list, such as the
  strategy's generated `signals` list.
- Rust should reject missing references, duplicate IDs, and dependency cycles.

## Python Construction

- Python objects should be immutable.
- IDs should be deterministic functions of the parameters: the same object
  with the same parameters gets the same key.

### Signal sampling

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

- `init_ts`: the first requested replay timestamp.
- `start_ts`: the first timestamp eligible for CSV output, so signal sampling
  can warm Feeds and signals before writing rows.
- `lookaheads` (optional): each time a sampler fires, a lookahead creates one
  pending future snapshot and fills an extra output column for that row when
  its condition is met. The cell is blank if the condition is not met before
  sampling ends, or the snapshotted signal is invalid. Conditions:
  - fixed elapsed time: `TimeLookahead`;
  - instrument-scoped event clocks: `TradeCountLookahead`,
    `BBOPriceChangeLookahead`, `BBOQuantityChangeLookahead`;
  - cumulative trade volume: `VolumeLookahead`;
  - a monotonic signal threshold: `SignalLookahead`.

### Strategy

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
    iterations_widen=50,
    iterations_max=100,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)
aggressor = Aggressor(
    valuation=fair_value,
    instrument=instr,
    quantity=1000,
    iterations_max=100,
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
