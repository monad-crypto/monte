# Signal Sampling

Signal sampling writes sampled signal values to CSV.
Each row represents a sampling point.
Columns contain signals, sampler indicators, and optional lookaheads.
Use the output for fitting or analysis.

Choose these inputs:

- `output_signals`: values to write.
- `samplers`: conditions that select rows.
- `lookaheads`: future observations for research labels.
- Time range: warmup start, sampling start, and sampling end.

During warmup, signals receive data without producing sample rows.

## Samplers

Python sampler builders are exported from `algo_trading.signal_sampling`; their
implementations live in
[`src/algo_trading/signal_sampling/samplers.py`](../../src/algo_trading/signal_sampling/samplers.py).

```python
from algo_trading.signal_sampling import (
    BookSampler,
    ClockSampler,
    EOPSignalSampler,
    ImpulseSampler,
    TradeSampler,
)
```

- `BookSampler`: samples book updates for one instrument. It can match every
  book update, best price changes only, or best price/quantity changes. The
  best price and best price/quantity modes read the feed, so a trade that
  cleans the book and moves its best bid or offer counts as a change in that
  trade's packet; matching every book update counts source book updates only.
  By default, matching book updates are coalesced into one row at the end of
  the packet; set `intra_packet=True` to write one row for each matching
  market-data update. On aggregate venues that publish multi-level book
  batches, the batch is one market-data update even when it touches many price
  levels.
- `TradeSampler`: samples trades for one instrument, optionally filtered by
  minimum quantity. By default, matching trades are coalesced into one row at
  the end of the packet; set `intra_packet=True` to write one row for each
  matching trade update.
- `ClockSampler`: fires at absolute `interval_ms` clock boundaries strictly
  after the sampling start and before the sampling end. Signal sampling emits a clock
  row even when no market-data packet arrives at that timestamp. Internally,
  these are timer-clock tokens on the shared `VenueEventLoop`.
- `EOPSignalSampler`: checks a signal at packet end.
  Absolute mode fires when `abs(input) >= threshold`.
  Relative mode first samples a valid input.
  It then fires when `abs(input - last_sampled_input) >= threshold`.
  Relative means a numeric difference, not a percentage change.
  Both input and threshold must be valid numeric signals.
- `ImpulseSampler`: fires during market-data update processing when its
  `input_signal` emits a value or validity notification. It is intended for
  impulse-style signals such as `TradeAttrImpulse`, but it is not restricted to
  impulse signal types.

## Lookaheads

A lookahead attaches future snapshots of a signal to each sampled row.
Every time a sampler fires, signal sampling creates one instance for each configured
lookahead. The instance waits for its condition, then writes the configured
signal's value into that sample row.

Use lookaheads as fitting targets.
Do not include future observations in live model inputs.

Python lookahead builders are exported from `algo_trading.signal_sampling`; their
implementations live in
[`src/algo_trading/signal_sampling/lookaheads.py`](../../src/algo_trading/signal_sampling/lookaheads.py).

```python
from algo_trading.signal_sampling import (
    BBOPriceChangeLookahead,
    BBOQuantityChangeLookahead,
    SignalLookahead,
    TimeLookahead,
    TradeCountLookahead,
    VolumeLookahead,
)
```

- `TimeLookahead(signal, seconds)`: snapshots `signal` after the timestamp has
  advanced by `seconds`.
- `TradeCountLookahead(signal, instrument, length)`: snapshots `signal` after
  `length` future trades for `instrument`.
- `BBOPriceChangeLookahead(signal, instrument, length)`: snapshots `signal`
  after `length` future packets that contain a best bid or offer price change
  for `instrument`, as the feed holds it, including a change made by a trade
  that cleans the book.
- `BBOQuantityChangeLookahead(signal, instrument, length)`: snapshots `signal`
  after `length` future packets that change the price or quantity of the best
  bid or offer for `instrument`, as the feed holds it, whether a book snapshot,
  a level change, an order update, or a trade that cleans the book made the
  change.
- `VolumeLookahead(signal, instrument, volume)`: snapshots `signal` after
  cumulative future trade volume for `instrument` reaches `volume`.
- `SignalLookahead(observation_signal, clock_signal, threshold_signal)`:
  records the initial clock and threshold at sample time, then snapshots
  `observation_signal` once `clock_signal >= initial_clock + threshold`.

`SignalLookahead` checks conditions near the end of each packet before
after-packet impulse cleanup. It also checks again after pre-reset
end-of-packet signal propagation, which lets clocks such as
`MarketDataCounter(..., "packets")` drive lookaheads for non-impulse
observation signals. Clocks advanced during the pre-reset end-of-packet phase,
such as `Accumulator`, can also drive `SignalLookahead`.


## Packet Timing

Signal sampling uses the same `VenueEventLoop` as strategy simulation and live
trading. The loop delivers historical `MarketDataPacket`s and scheduled clock
events to signal sampling's handler; the handler owns sampling, lookahead, and CSV
output behavior.

By default, signal sampling writes at most one `BookSampler` or `TradeSampler` row
for a market-data packet. That row is written after all updates in the packet
have run through the Signal graph, after pre-reset end-of-packet Signal
callbacks, and before after-packet impulse cleanup. If
`BookSampler(intra_packet=True)` or `TradeSampler(intra_packet=True)` is used,
rows are written as each matching update is processed, preserving the older
intra-packet sampling behavior. A multi-level book batch is still processed as
one update, so book samplers do not emit once per changed level.

`ImpulseSampler` runs in the same market-data update phase. It observes signal
notifications produced by book or trade update callbacks and samples before
pre-reset end-of-packet Signal callbacks. It does not fire from pre-reset
end-of-packet callbacks or after-packet impulse cleanup.

`EOPSignalSampler` runs in the same packet-tail sampler pass as default
`BookSampler` and `TradeSampler`: after pre-reset end-of-packet Signals such as
`Accumulator` have updated, but before impulse Signals reset. Use
`EOPSignalSampler` when the sample row must include packet-final impulse
values or Signals derived from those impulse values.

Signal sampling does not write rows during after-packet impulse cleanup. Cleanup
resets impulse Signals for the next packet after signal sampling has already had its
chance to observe the packet-final state.

If a market-data packet and a clock event have the same timestamp, the shared
event loop delivers the packet first and the clock event second. Packets with the
same timestamp are processed together before the clock event at that timestamp,
so clocked signals do not observe a partially applied timestamp.

Signal `TimeClock`s are different from `ClockSampler`s:

- `TimeClock` is a Signal. It pulses to `1.0` on its configured absolute
  interval, can drive downstream Signals such as `EMA` or `Accumulator`, then
  cleans back to `0.0` after packet-tail consumers observe the pulse.
- `ClockSampler` is a sampler. It marks a row as sampled at fixed
  intervals, even if no market-data packet arrived.

When both fire at the same timestamp, signal sampling writes one row with the
`ClockSampler` column set and captures the pre-cleanup `TimeClock` value.

## Signal Sampling Specs

Python `SignalSamplingSpec` is the easiest way to build a spec. It is exported
from `algo_trading.signal_sampling`; the implementation lives in
[`src/algo_trading/signal_sampling/sampling.py`](../../src/algo_trading/signal_sampling/sampling.py).

```python
from algo_trading.signal_sampling import SignalSamplingSpec
```

It takes:

- `signals`
- `output_signals`
- `samplers`
- `lookaheads`
- `init_ts`
- `start_ts`
- `end_ts`
- `output_path` or `name`
- `output_format`

The Python helper infers the instruments to replay from signals, samplers, and
lookaheads, and emits them as the JSON `feeds` field; `feeds` is not a
`SignalSamplingSpec` constructor argument.
The Rust `signal_sampling` binary consumes the JSON specification.

Python signal builders are exported from `algo_trading.signals`; grouped
implementations live under
[`src/algo_trading/signals/`](../../src/algo_trading/signals/).

```python
from algo_trading.signals import (
    BlockchainAttr,
    BookField,
    MarketDataCounter,
    TradeAttrImpulse,
    TradePacketAccumulatorImpulse,
)
```

Common output Signals include:

- `BookField`, which selects `price` or `quantity` from a bid or ask book level.
- `BlockchainAttr`, which exposes on-chain venue metadata such as block
  number, transaction index, log index, and transaction hash.
- `TradeAttrImpulse`, which exposes trade `side`, `price`, `quantity`, and
  `signed_quantity`.
- `TradePacketAccumulatorImpulse`, which aggregates packet-local trade
  attributes before after-packet cleanup.
- `MarketDataCounter`, which exposes cumulative packet or update counts.

## Output

CSV output contains:

- `timestamp` in nanoseconds since Unix epoch.
- one column per sampler, `1` when that sampler fired and `0` otherwise.
- one column per output signal, blank when the signal is invalid.
- one column per lookahead, blank when the lookahead does not fire before the
  sampling end or its snapshotted signal is invalid.

Rows are written incrementally in row order and released from memory once
their lookaheads resolve. Unresolved lookaheads can delay subsequent rows until
the run finishes. A failed run may leave a partial CSV; only a successful exit
indicates complete output. See [Signal sampling memory](profiling.md#signal-sampling-input-memory)
for details.

## Example

This samples fixed-notional depth once per second for one instrument.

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

Set `market_data_root` to the directory containing the historical market-data
files for the requested instrument and time window.

For direct Rust execution, the spec JSON is consumed by:

```sh
cargo run -p algo-mm-signal-sampling --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path /tmp/kuru-depth.csv
```

Useful next steps:

- add `TradeAttrImpulse` signals and a `TradeSampler`.
- add `BookField` signals for BBO fields.
- add `Expression` signals for spread, midpoint, or transformed features.
- run with profiling when a sampling run is unexpectedly slow.
