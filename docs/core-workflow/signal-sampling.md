# Signal Sampling

How to replay historical market data through a signal graph and write sampled
Signal values to CSV, for fitting datasets and signal sampling tests.

## Contents

- [Overview](#overview)
- [Samplers](#samplers)
- [Lookaheads](#lookaheads)
- [Packet Timing](#packet-timing)
- [Signal Sampling Specs](#signal-sampling-specs)
- [Output](#output)
- [Example](#example)

## Overview

- Each output row is one sampling point; columns are Signals, sampler
  indicators, and optional lookaheads.
- A run is configured by `output_signals` (values to write), `samplers`
  (conditions that select rows), `lookaheads` (future observations for
  labels), and a warmup start, sampling start, and sampling end. During
  warmup, Signals receive data but no rows are written.
- It uses the same `VenueEventLoop` as strategy simulation and live trading.

## Samplers

Exported from `algo_trading.signal_sampling`; implemented in
[`src/algo_trading/signal_sampling/samplers.py`](../../src/algo_trading/signal_sampling/samplers.py).

- `BookSampler`: book updates for one instrument. Matches every book update,
  best price changes only, or best price/quantity changes. A trade that
  changes the book (cleaning a level or proving resting orders stale) counts
  as a book update in its packet. A multi-level book batch from an aggregate
  venue is one update, not one per level.
- `TradeSampler`: trades for one instrument, optionally filtered by minimum
  quantity.
- `ClockSampler`: fires at absolute `interval_ms` boundaries strictly after
  the sampling start and before the sampling end, even when no packet arrives.
- `EOPSignalSampler`: checks a Signal at packet end. Input and threshold must
  both be valid numeric Signals.
  - Absolute mode fires when `abs(input) >= threshold`.
  - Relative mode first samples a valid input, then fires when
    `abs(input - last_sampled_input) >= threshold` (a numeric difference, not
    a percentage).
- `ImpulseSampler`: fires during market-data update processing when its
  `input_signal` emits a value or validity notification, typically an impulse
  such as `TradeAttrImpulse`.

`BookSampler` and `TradeSampler` coalesce matching updates into one row at
packet end by default; `intra_packet=True` writes one row per matching update.

## Lookaheads

A lookahead attaches a future observation of a Signal to each sampled row:
each time a sampler fires, every lookahead starts an instance that waits for
its condition, then writes the Signal's value into that row. Use them only as
fitting targets, never as live model inputs.

Exported from `algo_trading.signal_sampling`; implemented in
[`src/algo_trading/signal_sampling/lookaheads.py`](../../src/algo_trading/signal_sampling/lookaheads.py).

| Lookahead | Records `signal` once |
| --- | --- |
| `TimeLookahead(signal, seconds)` | the timestamp has advanced by `seconds` |
| `TradeCountLookahead(signal, instrument, length)` | `length` future trades for `instrument` have occurred |
| `BBOPriceChangeLookahead(signal, instrument, length)` | `length` future packets changed the feed's best bid or offer price for `instrument`, including by a trade that cleans the book |
| `BBOQuantityChangeLookahead(signal, instrument, length)` | `length` future packets changed the feed's best bid or offer price or quantity for `instrument`, from any update type |
| `VolumeLookahead(signal, instrument, volume)` | cumulative future trade volume for `instrument` reaches `volume` |
| `SignalLookahead(observation_signal, clock_signal, threshold_signal)` | `clock_signal >= initial_clock + threshold`, with initial clock and threshold recorded at sample time; records `observation_signal` |

`SignalLookahead` checks at packet end, before after-packet cleanup, so packet
counters (`MarketDataCounter(..., "packets")`) and pre-reset end-of-packet
clocks such as `Accumulator` can drive it.

## Packet Timing

Phases and impulses: [Signals](../concepts/signals.md#packet-tail-callbacks);
full order: [Packet Lifecycle](../architecture/packet-lifecycle.md#signal-sampling-consumer).

| Sampler | Writes | Sees |
| --- | --- | --- |
| `BookSampler`, `TradeSampler` (default) | At most one row per packet, after pre-reset end-of-packet callbacks, before after-packet cleanup | Packet-final values |
| `BookSampler`, `TradeSampler` with `intra_packet=True` | One row as each matching update is processed | Values after that update |
| `ImpulseSampler` | During market-data update processing, before end-of-packet callbacks | Notifications from book or trade update callbacks |
| `EOPSignalSampler` | Same packet-tail pass as default `BookSampler`/`TradeSampler` | Packet-final impulse values and Signals derived from them, such as `Accumulator` |
| `ClockSampler` | One row per tick | Pre-cleanup values at the tick |

- No rows are written during after-packet cleanup.
- All packets sharing a timestamp run before that timestamp's clock event.
- `TimeClock` is a Signal that pulses `1.0` on its interval (to drive `EMA` or
  `Accumulator`); `ClockSampler` only marks rows. When both fire together, one
  row is written with the sampler column set and the pre-cleanup `TimeClock`
  value.

## Signal Sampling Specs

Build specs with `SignalSamplingSpec` (in
[`src/algo_trading/signal_sampling/sampling.py`](../../src/algo_trading/signal_sampling/sampling.py));
the Rust `signal_sampling` binary consumes its JSON.

- Arguments: `signals`, `output_signals`, `samplers`, `lookaheads`, `init_ts`,
  `start_ts`, `end_ts`, `output_path` or `name`, `output_format`.
- Instruments to replay are inferred from signals, samplers, and lookaheads
  into the JSON `feeds` field; `feeds` is not a constructor argument.

Common context Signals, from `algo_trading.signals`:

- `BookField`: `price` or `quantity` of a bid or ask book level.
- `BlockchainAttr`: block number, transaction index, log index, transaction
  hash.
- `TradeAttrImpulse`: trade `side`, `price`, `quantity`, `signed_quantity`.
- `TradePacketAccumulatorImpulse`: packet-local trade aggregates.
- `MarketDataCounter`: cumulative packet or update counts.

## Output

CSV columns:

- `timestamp`: nanoseconds since Unix epoch.
- one per sampler: `1` when it fired, else `0`.
- one per output Signal: blank when invalid.
- one per lookahead: blank when it does not fire before the sampling end or
  its Signal is invalid.

Rows are written incrementally; unresolved lookaheads can hold back later
rows. Only a successful exit means complete output. See
[Signal sampling memory](profiling.md#signal-sampling-input-memory).

## Example

Samples fixed-notional depth once per second. Set `market_data_root` to the
directory holding historical market data for the window.

```python
from pathlib import Path

from algo_trading.signal_sampling import SignalSampling, ClockSampler, SignalSamplingSpec
from algo_trading.signals import PriceForNotional

instrument = "KURU.MONUSDC"
market_data_root = Path("/data/market_data")
output_path = Path("/tmp/kuru-depth.csv")

bid = PriceForNotional(instrument, 10_000, metric="bid")
ask = PriceForNotional(instrument, 10_000, metric="ask")

spec = SignalSamplingSpec(
    signals=[bid, ask],
    output_signals=[bid, ask],
    samplers=[ClockSampler(1000)],
    init_ts="2026-06-22T01:00:00Z",
    start_ts="2026-06-22T01:00:00Z",
    end_ts="2026-06-22T01:01:00Z",
    output_path=output_path,
    output_format="csv",
)

SignalSampling.run(
    spec,
    env={
        "MARKET_DATA_ROOT": market_data_root,
    },
)

print(f"wrote {output_path}")
```

To run a spec JSON directly:

```sh
cargo run -p algo-mm-signal-sampling --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path /tmp/kuru-depth.csv
```

When a run is slow, use [profiling](profiling.md); to explain a surprising
value, use the [Signal Viewer](signal-viewer.md).
