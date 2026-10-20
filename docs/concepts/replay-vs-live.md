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

## Signal Sampling

Signal sampling reads historical files, runs them through `VenueEventLoop`, applies
packets to `MarketDataEngine`, and writes sampled signal rows. It does not run
actors or order logic.

Signal sampling adds sampler timer clocks to the loop for `ClockSampler`s. Signal
`TimeClock`s come from the shared signal config parser, so fixed-time signal
ticks follow the same ordering rules as strategy replay.

## Historical Strategy Replay

Historical strategy replay reads historical files, runs them through
`VenueEventLoop`, then gives packet and `TimeClock` ticks to `StrategyRunner`.
Order requests route to the exchange simulator instead of a live venue adapter.

Replay can start before the strategy's trading window with `init_ns`. Packets
and clock ticks before `start_ns` warm up Feed and Signal state without
producing strategy orders.

## Live Trading

The live bot consumes normalized envelopes from Core NATS.
Capture writers publish those envelopes when live publication is enabled.
The consumer converts envelopes into `MarketDataPacket`s.
It passes packets through `VenueEventLoop::process_live_packet`.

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
