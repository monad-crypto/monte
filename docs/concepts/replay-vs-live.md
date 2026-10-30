# Replay Vs Live

The system is designed so research and live trading share the same core path:

```text
market-data source
  -> MarketDataPacket
  -> VenueEventLoop
  -> MarketDataEngine
  -> Feed + Signals
  -> terminal consumer
```

The difference between modes is the packet source and terminal consumer. The
packet ordering and clock scheduling rules live in one place:
`algo_mm_engine::VenueEventLoop`.

This page covers how packets and clock events are ordered against each other.
For which clock a packet's timestamp comes from in each mode, and how that
differs between on-chain and off-chain venues, see
[Timestamps](timestamps.md).

## Signal Sampling

Signal sampling reads segments, runs them through `VenueEventLoop`, applies
packets to `MarketDataEngine`, and writes sampled signal rows. It does not run
actors or order logic.

Signal sampling adds sampler timer clocks to the loop for `ClockSampler`s. Signal
`TimeClock`s come from the shared signal config parser, so fixed-time signal
events follow the same ordering rules as strategy simulation.

## Strategy Simulation

Strategy simulation reads segments, runs them through
`VenueEventLoop`, then gives packet and `TimeClock` ticks to `StrategyRunner`.
Order requests route to the exchange simulator instead of a live venue adapter.

Replay can start before the strategy's trading window with `init_ns` (by
default 10 s before `start_ns`). Packets
and clock events before `start_ns` warm up Feed and Signal state without
producing strategy orders.

## Live Trading

The strategy process consumes normalized envelopes from the live stream on Core
NATS. Recorders publish those envelopes when their live stream is enabled.
The consumer converts envelopes into `MarketDataPacket`s.
It passes packets through `VenueEventLoop::process_live_packet` with the time
this process received each one. That one time stands in for the packet's own
timestamp everywhere the strategy reads time: the engine's `now_ns` and
strategy cycles. The first packet starts the clocks.

Live clocks fire on the wall clock, not with packets. Each pass of the loop
waits for a message only until its next timed event is due, and runs a due one
only when no packet is waiting, so packets always go first. A timed event is a
clock tick (through `VenueEventLoop::process_live_clock`), a paused strategy's
PnL-mark resume, or the cycle a released feed hold is owed. Replay runs the
resume at the same deadline. Each runs at the time it fired.

Live mode uses the same `MarketDataEngine`, Signal graph, strategy Actors, and
post-trade recording path as replay. Its terminal consumer routes order
requests to the live execution venue instead of the simulator.

## Shared Event Loop

`VenueEventLoop` is intentionally venue-neutral. It does not know about Kuru,
Perpl, signal sampling, actors, or exchange simulation. It only owns:

- replay packet iteration or live single-packet processing
- absolute `TimeClock` scheduling derived from signal configs
- optional timer clocks identified by opaque tokens
- Packet-before-clock ordering at timestamp `t`.
  Replay groups consecutive packets at `t` before the clock.
  Live processing emits the clock after the current packet at `t`.
  It does not wait for future live packets with that timestamp.

Mode-specific behavior lives in handlers:

- Signal sampling's handler applies packets to `MarketDataEngine`, advances
  lookaheads, and writes sample rows.
- Simulation's handler applies packets to the simulator and strategy runner,
  polls simulated order events, and records actions/responses.
- Live runtime's handler sends packet and clock cycles into `StrategyRunner`
  and routes resulting order requests through the live venue adapter.

## Why This Matters

Avoid creating research-only shortcuts. If a feature is useful in research, make
it a real signal, sampler, actor, or event-loop handler behavior so the live path
can observe the same value and ordering.

See [System Layout](../architecture/system-layout.md) for the process-level
architecture.
