# Object Configuration

How signals, actors, strategies, and signal sampling specs are described as
JSON object graphs. For anyone writing configs from Python or reading them in
Rust.

- Python builds immutable config objects, derives each object's ID
  deterministically from its parameters, and serializes the object and its
  dependencies to JSON.
- Rust validates the JSON independently and constructs the runtime
  components.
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

Objects refer to other objects by ID instead of embedding them inline, so
shared dependencies are defined once and Rust can sort the graph
topologically. An actor's valuation in generated strategy JSON:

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
- Rust rejects missing references, duplicate IDs, and dependency cycles.

## Python Construction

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

- `init_ts` starts replay; rows are written only from `start_ts`, so Feeds and
  signals warm up first.
- Samplers, lookaheads, and output columns:
  [Signal Sampling](../core-workflow/signal-sampling.md).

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
