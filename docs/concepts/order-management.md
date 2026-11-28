# Order Management

- **One order manager owns every order a Strategy sends,** the same way in
  live trading, shadow trading, and simulation. Actors send intents; venues
  and the simulator answer with order events in the same shape.
- **Every order has our internal order ID, which venues never see,** and a
  venue order ID from the venue's ack. A modify's new order gets its own
  internal order ID.
- **What each venue supports is one table,** `algo_mm_core::venue_capabilities`:
  cancelling before the ack, modifies, what a refused modify leaves, pipelined
  modifies, and required post-only. Live validation, the order manager, and
  the exchange simulator all read it, so simulation behaves as the venue does.
- **An order has at most one cancel in flight.** Nothing is queued: until the
  venue answers, no other cancel or modify is sent for that order. On
  Hyperliquid a modify's new order can be modified again before the answer.
- **A pending submit can be canceled only where the venue cancels by our
  ID** (Crystal, HelloTrade, Hyperliquid). On Kuru, KURU2, and Perpl an order
  waits for its ack before it can be canceled.
- **A modify is a cancel plus a new order,** sent as one request, and only on
  a venue with a native modify (Crystal, Perpl, Hyperliquid), or on KURU2 for
  a post-only Quoter (one in-place replace). Strategy validation, live and in
  simulation, rejects a `modify` Quoter anywhere else.
- **Rejects escalate.** Every reject has a kind. Repeated submit rejects hold
  back the order, then block a side, then stop the strategy, after a run of
  one kind on a side or a burst of rejects other than expected ones; live,
  three cancel rejects for one order start a graceful shutdown and six stop
  the process.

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
what it wants. The one exception is a venue that pipelines modifies; see
[Pipelined modifies](#pipelined-modifies).

Whether a `PendingSubmit` order can be cancelled depends on how the venue
cancels:

- Kuru, KURU2, and Perpl cancel by venue order ID, which only the ack
  provides. Their Actors see `can_cancel_pending_submit = false`, leave pending
  orders alone, and reconsider once the ack arrives.
- Crystal, HelloTrade, and Hyperliquid name each order by an ID assigned
  before sending it (the Crystal cloid, the HelloTrade trader order ID, the
  Hyperliquid cloid), so they cancel by internal order ID and can cancel an
  order before the ack. HelloTrade and Hyperliquid hold such a cancel until
  the ack, so it cannot reach the exchange before the order.
- The venue capability table (`algo_mm_core::venue_capabilities`,
  `client_order_ids`: whether orders are named by an ID assigned before
  sending) holds these rules, and
  `algo_mm_strategy::cancel_identifier_for_exchange` turns them into a
  `CancelOrderIdentifier`. The live runtime reads it for each venue config, and
  strategy simulation reads it for each simulated instrument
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

Only a `Resting` order the venue can cancel can be modified, except on a venue
that pipelines modifies (below). The order manager has no modify state: until
the venue answers, the parent cannot be cancelled or modified again, and the
new order, like any other `PendingSubmit` order, can be cancelled only on a
venue that allows it. Only the two ends know about modifies: the Actor asks for
one, and the venue decides how to send it.

Modifies need a venue with a native modify: one request that cancels the old
order and rests the new one. The venue capability table says which venues have
one, and strategy validation, in live trading and in simulation alike, rejects
a Quoter in `modify` mode on any other.
Sent as a cancel and a separate submit, a modify of an order that has just
filled still rests the new order while the filled one looks resting, so each
requote stacks another order.

| Venue | Sends a replace as |
| --- | --- |
| Simulator | One modify, visible after `modify_latency_to_md_ms`, answered as the instrument's venue answers (the capability table). |
| Crystal | One `replaceOrder` transaction. The new order keeps the parent's cloid and takes it over when the replace executes: fills before then are the parent's, fills after are the new order's. |
| Perpl | One `Change` request. The new order keeps the parent's exchange order ID and takes it over when the change executes, as on Crystal. |
| KURU2 | Post-only Quoter only: one `replaceBySlotPacked` transaction that cancels the parent and rests the new order in its slot. If the parent already left the book, its cancel is answered as already filled (it waits in `PendingFill` for its fill) and the new order still rests. If the new order would cross, the parent is still cancelled and nothing rests. Not post-only: rejected at startup, since the cancel and submit would go out as separate transactions. |
| Hyperliquid | One `batchModify` by cloid; the new order takes its own cloid and a new `oid`. A post-only new order that would cross is refused after the old order is cancelled. See [Hyperliquid Live](../operations/live-venues/hyperliquid.md#orders). |
| Kuru, HelloTrade | No native modify: rejected by strategy validation, live and in simulation. |
| Shadow | Local cancel and submit acknowledgements. |

A venue with a native modify reports the outcome as one event per order
(`Replacement` in `crates/execution/src/replace.rs`):

| Outcome | Parent | New order |
| --- | --- | --- |
| Accepted | `CancelAccepted` | `Accepted` |
| Nothing changed | `CancelRejected` (`atomic cancel/replace batch reverted`) | `Rejected` |
| Parent canceled, new order did not rest (KURU2 and Hyperliquid, when the new order would cross) | `CancelAccepted` | `Rejected` |
| Parent already left the book | none | `Rejected` (`replaced order already left the book`) |

A failed modify is a submit reject for the new order and a cancel reject for
the parent, which is resting again. The parent is not then cancelled on its
own: the strategy asked to move it, not to remove it, so its Actor decides
again whether to keep or reprice it.

### Pipelined modifies

On a venue whose capability table entry pipelines modifies (Hyperliquid), the
new order of an unanswered modify can be modified again: the venue applies a
modify to whichever order holds the named client order ID when it arrives, so
the chain resolves to the last modify sent. The modified pending order goes to
`PendingSubmitAndCancel`; its own ack moves it to `PendingCancel`, and the next
modify's answer ends it.

- Pipelining needs a venue that takes modifies and names orders by client
  order ID (`client_order_ids`).
- Only a modify's own new order is pipelined. A fresh submit still waits for
  its ack before it can be modified.
- Hyperliquid can apply modifies sent together out of order. Each order has
  its own cloid, so a modify that overtakes the one it names is refused and
  rolls back rather than leaving an older price resting. The simulator applies
  them in the order sent.
- A cancel of the last order in a chain of pending modifies cancels the whole
  chain in the simulator: none of them reaches the book.

## What Actors See

Each Actor gets its open orders as `RestingOrder`s: internal order ID, side,
price, remaining quantity, status, and `parent_internal_order_id` for the new
order of a modify. Actors see `PendingSubmitAndCancel` and `PendingFill` as
`PendingCancel`.

While a modify is in flight, an Actor sees both orders: the parent in
`PendingCancel` and the new order in `PendingSubmit`. A Quoter treats the new
order as its quote. Short-position limits count the pair once, as the larger of
the two, since at most one ends up resting.

`max_short_position` counts every open sell, whatever its status: an order in
`PendingCancel` still counts until the venue confirms the cancel, and an IOC
until its fill, expiry, or reject. See
[Short limit](strategies/README.md#short-limit).

An Actor is woken by the events applied to its orders. A Quoter requotes when an
order is accepted, and in `cancel_then_submit` and `submit_then_cancel` modes
when a cancel is accepted.

## Rejects

Every reject carries a `RejectReason`, and every reason belongs to one of
four kinds:

| Kind | Meaning | Reasons |
| --- | --- | --- |
| Local check | Refused before anything was sent. The same order fails the same way every time. | `InvalidPrice`, `InvalidSize`, `BelowMinimumValue`, `InvalidOrder` |
| Expected | What a moving market does to orders. Routine, though a long run of them means the venue or our view of it is wrong. | `PostOnlyWouldCross`, `OrderAlreadyFilled`, `OrderNotLive`, `ReplacedOrderGone`, `BatchRolledBack`, `NoFreeSlot` |
| Unexpected | The venue refused for another reason. | `Reverted`, `VenueError` |
| Unknown outcome | Not known to have reached the venue. | `NotSent` |

### Submit rejects

A submit reject, including the new order of a failed modify, goes through
four rules at once, in simulation and live:

| Rule | Effect | Counts | Reset by |
| --- | --- | --- | --- |
| Hold the identical order | The same submit or modify is held back for 5 s. | Every submit reject except `ReplacedOrderGone` | Time |
| Block the side | 3 rejects on one Actor's side within 10 s block that side for 30 s. | Every submit reject except `ReplacedOrderGone` | Time |
| Run stop, per kind | Rejects of one kind in a row on one Actor's side stop the strategy: **3 local checks, 50 expected, 25 unexpected, or 10 of unknown outcome.** | Every submit reject, each in its kind's own count | Only a submit accepted on that side |
| Burst stop | 6 rejects for one Actor and instrument within 10 s stop the strategy. | Local check, unexpected, and unknown-outcome rejects. **Not expected ones.** | Time |

How the rules relate:

- **Only the run stop is per kind.** It keeps a separate count for each kind
  on each Actor's side. The hold and the side block treat every kind alike,
  expected ones included: sending the same crossing order again would only
  cross again. The burst stop counts every kind except expected.
- **Kinds do not reset each other.** Two local checks with crosses between
  them still stop the strategy at the third local check. Only an accepted
  submit on that side resets that side's counts.
- **The cooldowns cannot keep a stuck side below the run stop.** The hold and
  the side block slow a side that keeps failing to a few attempts a minute,
  which never reaches the burst stop's 6 in 10 s. The run stop has no
  window, so it is reached however slowly the side retries.
- **Expected rejects stop the strategy only by their run limit of 50.** A fast
  market makes bursts of crossing post-only quotes with nothing wrong, so they
  do not count toward the burst stop.
- **`ReplacedOrderGone`**, the new order of a modify whose parent had already
  left the book, holds nothing back: nothing was wrong with the order. It
  still counts toward the run of expected rejects.
- **A stop sets the mode to `Stopped`.** The strategy cancels its orders and
  sends no new ones; the process keeps running until an operator sets a mode.

The limits (`ConsecutiveRejectLimits::live`) follow from what each kind
means. A local check fails the same way every time, so three in a row is
already a stuck loop. Expected and unexpected rejects come in runs during
normal trading, such as crossing post-only quotes or undecoded reverts, so
their limits sit well above those runs while still stopping a side that
never succeeds. A dropped connection resolves within a few attempts.

### Cancel rejects

Cancel rejects follow a per-order rule, live only, which does not use kinds
apart from two reasons it treats specially:

| Cancel reject | Effect |
| --- | --- |
| Any reason not below | Counts for that order: 3 start a graceful shutdown, 6 stop the process at once. The count clears when the order's cancel is accepted, it expires, or it is rejected. |
| `BatchRolledBack`: rolled back with its batch, including a failed modify's parent | Not counted. The order rests untouched and is cancelled on its own (below). |
| `OrderAlreadyFilled` | Not counted. The order waits in `PendingFill` for its fill; if the fill has not arrived 60 s later, a graceful shutdown. |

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
