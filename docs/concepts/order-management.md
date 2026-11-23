# Order Management

- **One order manager owns every order a Strategy sends,** the same way in
  live trading, shadow trading, and simulation. Actors send intents; venues
  and the simulator answer with order events in the same shape.
- **Every order has our internal order ID, which venues never see,** and a
  venue order ID from the venue's ack. A modify's new order gets its own
  internal order ID.
- **An order has at most one cancel in flight.** Nothing is queued: until the
  venue answers, no other cancel or modify is sent for that order.
- **A pending submit can be canceled only where the venue cancels by our
  ID** (Crystal, HelloTrade). On Kuru, KURU2, and Perpl an order waits for
  its ack before it can be canceled.
- **A modify is a cancel plus a new order,** sent as one request, and only on
  a venue with a native modify (Crystal, Perpl, the simulator). Startup
  rejects a `modify` Quoter anywhere else.
- **Rejects escalate.** Repeated submit rejects hold back, then block a side,
  then stop the strategy; live, three cancel rejects for one order start a
  graceful shutdown and six stop the process.

Simulator timing and fills:
[Execution And Simulator Semantics](execution-and-simulator-semantics.md).
Live policies: [Prod Strategy Architecture](../architecture/prod-strategy-architecture.md#risk-and-shutdown-behavior).

## Contents

- [Flow](#flow)
- [Order IDs](#order-ids)
- [Order States](#order-states)
- [One Cancel In Flight](#one-cancel-in-flight)
- [Modifies](#modifies)
- [What Actors See](#what-actors-see)
- [Rejects](#rejects)
- [Code](#code)

## Flow

The order manager (`OrderManager`, in `crates/execution`) owns every order a
Strategy sends, in live trading, shadow trading, and simulation alike:

- `OrderIntent`: what an Actor wants (submit, cancel, modify).
- `OrderRequest`: a venue-facing request, built by `OrderManager` from an
  intent that passed the Strategy risk gates.
- `OrderEvent`: the venue's answer (accepted, rejected, cancel accepted or
  rejected, fill, expiry), applied to the order manager's book of orders. Live
  venues and the simulator answer in the same shape.

```text
Actor --OrderIntent--> risk gates --> OrderManager --OrderRequest--> ExecutionVenue
Actor <--ActorOrderEvent-- OrderManager <--OrderEvent-- ExecutionVenue
```

## Order IDs

| Name | Whose ID | Example |
| --- | --- | --- |
| Internal order ID (`internal_order_id`) | Ours, assigned by the order manager. Venues never see it. | `Strategy:s\|Quoter:q\|buy\|2` |
| Venue order ID (`venue_order_id`) | The venue's ID for one of our orders, from its ack. | A Kuru order ID, a Crystal cloid, a Perpl order ID, `sim-3` |
| Order ID (`order_id`) | Any order in market data, ours or anyone's. | A book order in a Kuru update |

Every order has its own internal order ID, including the new order a modify
creates. A venue field named client order ID, such as KURU2's
`bytes32 clientOrderId`, keeps the venue's name; it is not our internal order
ID.

## Order States

| Status | Meaning |
| --- | --- |
| `PendingSubmit` | Sent; the venue has not acknowledged it. |
| `Resting` | On the book. A partial fill leaves it resting with less remaining. |
| `PendingCancel` | A cancel is in flight for a resting order. |
| `PendingSubmitAndCancel` | A cancel was sent before the submit's ack. |
| `PendingFill` | Off the book: its cancel was refused because it already filled (`order already filled`), and that fill has not arrived yet. |
| `Filled`, `Canceled`, `Rejected`, `Expired` | Terminal. |

| From | Event | To |
| --- | --- | --- |
| `PendingSubmit` | Accepted | `Resting` |
| `PendingSubmit` | Rejected | `Rejected` |
| `PendingSubmit` | Cancel sent, if the venue allows it | `PendingSubmitAndCancel` |
| `PendingSubmitAndCancel` | Accepted | `PendingCancel` |
| `PendingSubmitAndCancel` | Rejected | `Rejected` |
| `PendingSubmitAndCancel` | Cancel accepted | `Canceled` |
| `PendingSubmitAndCancel` | Cancel rejected | `PendingSubmit` |
| `Resting` | Cancel or modify sent | `PendingCancel` |
| `PendingCancel` | Cancel accepted | `Canceled` |
| `PendingCancel` | Cancel rejected as `order already filled` | `PendingFill` |
| `PendingCancel` | Cancel rejected for any other reason | `Resting` |
| Any open status | Fill | Same status, or `Filled` if nothing remains. A fill before the ack moves a pending submit to `Resting` and a pending submit-and-cancel to `PendingCancel`. |
| Any open status but `PendingFill` | Expired | `Expired` |
| `Canceled` | Fill | Stays `Canceled`; the fill still counts, up to the quantity the order never filled. |

- A `Canceled`, `Rejected`, or `Expired` order is pruned from the order
  manager two minutes (`PRUNED_ORDER_RETENTION_NS`) after it reached that
  state, in market time, so a long run does not keep every order it placed.
  A fill that arrives for a canceled order later than that no longer
  matches it.
- A later event for a pruned order is ignored. An event for an order the
  manager never created is still an error.
- `Filled` orders are kept.

```mermaid
stateDiagram-v2
    direction LR
    state Open {
        [*] --> PendingSubmit: submit sent
        PendingSubmit --> Resting: accepted, or partial fill
        PendingSubmit --> PendingSubmitAndCancel: cancel sent, if the venue allows it
        PendingSubmitAndCancel --> PendingSubmit: cancel rejected
        PendingSubmitAndCancel --> PendingCancel: accepted, or partial fill
        Resting --> PendingCancel: cancel or modify sent
        PendingCancel --> Resting: cancel rejected
        PendingCancel --> PendingFill: cancel rejected as already filled
    }
    PendingSubmit --> Rejected: rejected
    PendingSubmitAndCancel --> Rejected: rejected
    PendingSubmitAndCancel --> Canceled: cancel accepted
    PendingCancel --> Canceled: cancel accepted
    Canceled --> Canceled: late fill
    Open --> Filled: fill, nothing remains
    Open --> Expired: expired, except from PendingFill
```

A `PendingFill` order cannot be cancelled or modified, so nothing more is sent
for it; its fill, which on KURU2 comes from market data and can lag the
receipt by several seconds, completes it. Only `order already filled` means
the order filled. A cancel refused for any other reason, such as a rate limit,
leaves it resting.

Late answers for an order that has already left the book, such as a cancel
reject after a fill, are still written to
[post-trade responses](../core-workflow/post-trade-analysis.md#response-data),
but they do not change the order, its position, or wake its Actor.

A fill is the exception: it happened, so it counts even when it reaches us
after the order's cancel was acknowledged. The venue filled part of the order,
then the cancel removed the rest. On KURU2 this is common: the cancel's receipt
arrives before the market data carrying a trade one block earlier. The fill
updates the order's filled quantity and the strategy's position, and the order
stays `Canceled`. A fill for more than the order never filled is rejected.

## One Cancel In Flight

An order has at most one cancel in flight: once a cancel or modify is sent, the
order manager sends no other cancel or modify for that order until the venue
answers it. Nothing is queued. When the answer arrives, the Actor decides again
what it wants.

Whether a `PendingSubmit` order can be cancelled depends on how the venue
cancels:

- Kuru, KURU2, and Perpl cancel by venue order ID, which only the ack
  provides. Their Actors see `can_cancel_pending_submit = false`, leave pending
  orders alone, and reconsider once the ack arrives.
- Crystal and HelloTrade adapters give each order its venue ID before sending
  it (the Crystal cloid, the HelloTrade trader order ID), so they cancel by
  internal order ID and can cancel an order before the ack.
- One table, `algo_mm_strategy::cancel_identifier_for_exchange`, holds these
  rules. The live runtime reads it for each venue config, and strategy
  simulation reads it for each simulated instrument
  (`cancel_identifier_for_instrument`). So a simulated Kuru, KURU2 or Perpl
  order waits for its ack before it can be cancelled, and any other simulated
  order can be cancelled before the ack, including the new order of a modify
  still in flight. `RuntimeBuildOptions` without a rule for an instrument
  cancels it by internal order ID, so a harness that builds its own options
  sets the rule with `with_cancel_identifier_for_instrument`.

## Modifies

A modify (`OrderIntent::ModifyLimit`, sent by a Quoter in
`price_change_mode: modify`) is a cancel of the old order plus a submit of a
new order. The order manager sends both as one `ReplaceOrderRequest`:

- The old order, the **parent**, goes to `PendingCancel`.
- The new order gets its own internal order ID, names its parent
  (`parent_internal_order_id`), and goes to `PendingSubmit`.

Only a `Resting` order the venue can cancel can be modified. The order manager
has no modify state: until the venue answers, the parent cannot be cancelled or
modified again, and the new order, like any other `PendingSubmit` order, can be
cancelled only on a venue that allows it. Only the two ends know about
modifies: the Actor asks for one, and the venue decides how to send it.

Modifies need a venue with a native modify: one request that moves the
order or leaves it as it was. `VenueConfig::supports_native_modify` says which
venues have one, and startup rejects a Quoter in `modify` mode on any other.
Sent as a cancel and a separate submit, a modify of an order that has just
filled still rests the new order while the filled one looks resting, so each
requote stacks another order.

| Venue | Sends a replace as |
| --- | --- |
| Simulator | One modify, visible after `modify_latency_to_md_ms`. |
| Crystal | One `replaceOrder` transaction. The new order keeps the parent's cloid and takes it over when the replace executes: fills before then are the parent's, fills after are the new order's. |
| Perpl | One `Change` request. The new order keeps the parent's exchange order ID and takes it over when the change executes, as on Crystal. |
| Kuru, KURU2, HelloTrade | No native modify: rejected at startup. |
| Shadow | Local cancel and submit acknowledgements. |

A venue with a native modify reports the outcome as one event per order
(`Replacement` in `crates/execution/src/replace.rs`):

| Outcome | Parent | New order |
| --- | --- | --- |
| Accepted | `CancelAccepted` | `Accepted` |
| Nothing changed | `CancelRejected` (`atomic cancel/replace batch reverted`) | `Rejected` |
| Parent canceled, new order did not rest | `CancelAccepted` | `Rejected` |
| Parent already left the book | none | `Rejected` (`replaced order already left the book`) |

A failed modify is a submit reject for the new order and a cancel reject for
the parent, which is resting again. The parent is not then cancelled on its
own: the strategy asked to move it, not to remove it, so its Actor decides
again whether to keep or reprice it.

## What Actors See

Each Actor gets its open orders as `RestingOrder`s: internal order ID, side,
price, remaining quantity, status, and `parent_internal_order_id` for the new
order of a modify. Actors see `PendingSubmitAndCancel` and `PendingFill` as
`PendingCancel`.

While a modify is in flight, an Actor sees both orders: the parent in
`PendingCancel` and the new order in `PendingSubmit`. A Quoter treats the new
order as its quote. Short-position limits count the pair once, as the larger of
the two, since at most one ends up resting.

An Actor is woken by the events applied to its orders. A Quoter requotes when an
order is accepted, and in `cancel_then_submit` and `submit_then_cancel` modes
when a cancel is accepted.

## Rejects

| Reject | Effect |
| --- | --- |
| Submit, including the new order of a failed modify | Counts toward the submit-reject policy: the identical submit or modify is held back for 5 s, three on one side in 10 s block that side for 30 s, and six for one Actor and instrument in 10 s stop the strategy. A run of one kind of reject on one side, with no submit on that side accepted since, also stops it (below). |
| New order of a modify whose parent had already left the book | Holds nothing back, but counts toward a run of expected rejects. |
| Cancel | Live only: three for one order start a graceful shutdown, six stop the process. |
| Cancel rolled back with a batch, including a failed modify's parent | Not counted as a cancel reject. |

Every reject carries a `RejectReason`, and each reason one of four kinds.
A run of one kind on one Actor's side, with no submit on that side accepted
since, stops the strategy at that kind's limit. Only an accepted submit
resets the count, so the cooldowns above, which slow a stuck side to a few
attempts a minute, cannot keep it under the limit.

| Kind | Reasons | Stops after |
| --- | --- | --- |
| Local check: refused before anything was sent | `InvalidPrice`, `InvalidSize`, `BelowMinimumValue`, `InvalidOrder` | 3 in a row |
| Expected: what a moving market does to orders | `PostOnlyWouldCross`, `OrderAlreadyFilled`, `OrderNotLive`, `ReplacedOrderGone`, `BatchRolledBack`, `NoFreeSlot` | 50 in a row |
| Unexpected: the venue refused for another reason | `Reverted`, `VenueError` | 25 in a row |
| Unknown outcome: not known to have reached the venue | `NotSent` | 10 in a row |

The limits (`ConsecutiveRejectLimits::live`) follow from what each kind
means. A local check fails the same way every time, so three in a row is
already a stuck loop. Expected and unexpected rejects come in runs during
normal trading, such as crossing post-only quotes or undecoded reverts, so
their limits sit well above those runs while still stopping a side that
never succeeds. A dropped connection resolves within a few attempts.

After a reverted Kuru cancel-and-submit batch, the order whose cancel rolled
back is cancelled on its own, and new limit orders on that side wait until it
has left the book. A failed modify's parent is the exception: it stays resting
for its Actor to decide on.

See [Prod Strategy Architecture](../architecture/prod-strategy-architecture.md#risk-and-shutdown-behavior)
for the live policies and how each venue reports rejects.

## Code

| File | Contents |
| --- | --- |
| `crates/execution/src/manager.rs` | `OrderManager`: intents to requests, events to order state, the Actor view. |
| `crates/execution/src/transitions.rs` | The state transitions above. |
| `crates/execution/src/order.rs` | `LiveOrder`, `OrderStatus`, and which orders can be cancelled or modified. |
| `crates/execution/src/request.rs` | `OrderRequest`, including `ReplaceOrderRequest`. |
| `crates/execution/src/replace.rs` | `Replacement`: a native modify's outcome as events. |
| `crates/execution/src/venue.rs` | `ExecutionVenue`, with the default cancel-then-submit replace. |
| `crates/strategy/src/cancel_recovery.rs` | Standalone cancels after a reverted batch. |
| `crates/strategy/src/submit_reject_policy.rs` | The submit-reject policy. |
