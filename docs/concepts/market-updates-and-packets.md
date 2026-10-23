# Market Updates And Packets

Market data enters the system as packets. A packet contains one or more normalized market updates.
The parser groups updates by a source timestamp or transport boundary.

Market updates are the normalized changes consumed by feeds, Signals, signal sampling,
simulation, and live strategies. Updates are either level-based or order-based,
with additional exchange-specific specialization where the source feed exposes
more detail.

Recorders write venue messages to segments (Avro files).
Replay parsers restore those segments into Rust structs before
signal sampling, strategy simulation, or diagnostics consume them. Each venue has
its own parser in [`crates/market_data`](../../crates/market_data).

Replay and live runtime both pass normalized packets through
`algo_mm_engine::VenueEventLoop`, which orders packets against scheduled signal
`TimeClock`s and caller-defined timer clocks before handing events to the
terminal consumer.

See [Market Update Types](../architecture/market-update-types.md) for
the Rust type hierarchy and [Packet Lifecycle](../architecture/packet-lifecycle.md)
for callback ordering inside one packet.
