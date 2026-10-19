# ADR 0002: Live book validity and recovery

Status: proposed.

Decision date: 2026-10-19.

## Problem

A live consumer rebuilds each order-by-order book from the publisher's
incremental updates. Three gaps let it trade on a book that is wrong, with no
signal that anything is wrong.

**A consumer cannot tell a seeded book from a partial one.** Incremental
updates describe changes. An order resting before the consumer connected is
never described: its add was missed, and its later cancel is a no-op against a
book that never held it. `Feed::has_book_data` returns true on the first delta,
so a consumer that started mid-minute publishes and quotes against a book made
only of orders created since it started. That window lasts until the next
internal snapshot, up to 60 seconds.

**The internal snapshot that should close that window is degraded.**
`live_publish.rs` collapses each level to price and quantity:

```rust
fn live_book_level_from_feed_level(level: &FeedBookLevel) -> LiveBookLevel {
    LiveBookLevel::new(level.price, level.quantity())   // orders dropped
}
```

The consumer then builds `FeedBookLevel::aggregate`, one anonymous order. The
first order-keyed delta at that price discards it (`feed/src/lib.rs:781`).
Measured against the real `BuyBook`: a seeded level of 10.0 becomes 2 after one
add, and 0 after one cancel. Activity concentrates near the touch, so the
seeded depth is destroyed first exactly where it matters. The archive path does
not have this problem; `feed_levels` keeps per-order ids all the way into Avro.

**Nothing detects a lost update.** Core NATS is at-most-once. Envelopes carry
`publisher_sequence` and `publisher_session_id`; both are parsed, stored, and
displayed, and neither is ever compared to the previous value. One dropped
cancel leaves a phantom order in the book permanently and silently. Today the
blind minute snapshot is the only thing that erases it.

Transport reliability alone does not close this. An envelope that fails to
parse is counted and skipped (`algo_mm_bot.rs:522`), which desynchronises the
book over a perfectly reliable wire.

## Terms

| Term | Meaning |
| --- | --- |
| Internal snapshot | Full book published by our own capture engine on the round minute, in band on the market's own subject. Order-by-order venues only. |
| Exchange snapshot | Full book the exchange itself sends, on its own cadence. Binance partial depth, Bybit and OKX on subscribe. |

Both arrive as `BookSnapshot`. They are not interchangeable: the internal one is
our seed and resync point, the exchange one is just how that venue publishes.

## Decision

Make book validity explicit, and recover by re-seeding rather than by hoping.

1. **Internal snapshots carry order ids.** `live_book_level_from_feed_level`
   passes `level.orders` through. Attach them only when every order in the
   level has an id, so a venue with genuinely aggregate levels keeps today's
   behaviour instead of emitting `"order_id": null`, which the consumer's
   `required_string` would reject.
2. **Every feed starts invalid.** A feed becomes valid when it applies a
   snapshot, internal or exchange. `has_book_data` is not the test.
3. **A strategy does not run until all its feeds are valid.** Per-feed validity
   appears in the strategy status payload, so an operator can see which feed is
   holding a start.
4. **Validity is continuous, not a startup gate.** A detected sequence gap or a
   `publisher_session_id` change invalidates the feed. It becomes valid again
   on the next snapshot.
5. **The viewer marks invalid books.** It runs the same engine over every feed,
   so it gets the same flag and renders an unseeded ladder as invalid rather
   than as a thin book.

Keep applying internal snapshots after the first one. They arrive in band on
the same subject through the same sink, so they cannot rewind a book that is
ahead of them:

```text
engine.rs:379   sink.publish(... internal snapshot)
engine.rs:436   sink.publish(... block deltas)
```

Ignoring them is only safe once gap detection exists, and it saves 22 messages
per minute. Detection is what makes that choice available; it is not worth
taking first.

## Why not harden the transport

Measured on the production host, 130 seconds across every `md.>` subject:

| Measure | Value |
| --- | --- |
| Subjects | 84 |
| Messages carrying `publisher_sequence` | 135,115 |
| Sequence gaps | 0 |
| Session changes | 0 |

The tap was a worse consumer than either real one: a Python subscriber on every
feed rather than a strategy's subset. Core NATS over loopback is not dropping
messages at current rates.

That makes JetStream heavy insurance against something that is not happening.
It adds persistence to a path with a measured 301 ms median action-to-event
latency, requires rewriting a hand-rolled Core protocol client, and brings
stream retention and consumer management into the operational surface. It also
would not fix `bad_envelopes` or a consumer-side bug, which are desynchronisation
with no packets lost.

Gap detection is close to free, and the field is already continuous on all 84
subjects, so the check will be quiet until something real breaks it.

Cheaper transport work remains worthwhile: the realistic drop mode is
slow-consumer eviction under burst, which is addressed by subscriber socket
buffers and the server's per-connection `max_pending`. The decision changes if
publisher and consumer stop sharing a host.

## Consequences

A restarting strategy or viewer shows and trades on nothing until seeded,
instead of on a partial book. The seeded depth now survives, so the first
minute after a restart is correct rather than decaying.

A feed that never validates blocks a strategy from starting. That is the
intended behaviour, and it is why per-feed validity has to be visible in status
rather than only in logs.

Gap detection will fire where it never did before. The current rate is zero, so
any alert is real, but a burst that evicts a slow consumer will now invalidate
a feed and pause quoting where it previously carried on with a corrupt book.
That is the point, and it is a behaviour change worth naming before it happens.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| JetStream or another durable transport | Zero measured drops; adds latency and operational surface; does not fix parse failures or consumer bugs. |
| Keep the blind minute resync, add nothing | Silent divergence for up to 60 s, and no signal that it happened. |
| Ignore internal snapshots after the first | Safe only with gap detection, which is the prerequisite, not the alternative. |
| Snapshot on request at connect instead of periodically | Covers seeding, not recovery, without gap detection. Worth revisiting once detection exists. |
| Shorten the internal snapshot interval | Narrows the window; does not make divergence detectable. |

## Sequencing

1. Order ids in internal snapshots. Self-contained, no consumer change needed,
   compatible in both directions: an old consumer already parses the `orders`
   branch, and a new consumer still accepts an aggregate level.
2. Feed validity and the strategy start gate.
3. `publisher_sequence` and `publisher_session_id` gap detection, wired to
   invalidate.
4. Viewer rendering for invalid books.

See [Live deployment design](../live-deployment-design.md) for the transport,
and [Prod strategy architecture](../prod-strategy-architecture.md) for the
strategy startup sequence this gate joins.
