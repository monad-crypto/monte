# Signal Types

Every Signal type in the `signals` crate, with its parameters, valid values,
and behavior. Every signal config has an `id` and a `type`; the parameters
below are the additional fields each type uses. How Signals work (validity,
impulses, callbacks) is in [Signals](../concepts/signals.md); how to choose
and compose them is in [Signal Library](../core-workflow/signal-library.md).

Python signal wrappers live in `src/algo_trading/signals`. They compute
deterministic signal ids as:

```text
{SignalType}:{first_16_hex_chars_of_sha256(sorted_json_params)}
```

Nested signal parameters are represented by the nested signal id when computing
the hash and when serializing the Rust config.

## Contents

- [Signal Families](#signal-families)
- [Price-Centered Signals](#price-centered-signals)
  - [Depth limits](#depth-limits)
- [Attribute Signals](#attribute-signals)
- [Counter Signals](#counter-signals)
- [Building Blocks](#building-blocks)
- [Expression Syntax](#expression-syntax)
- [Feed Subscriptions And Dependencies](#feed-subscriptions-and-dependencies)
- [Impulse Signals](#impulse-signals)

## Signal Families

Price and depth Signals:

- `Midpoint`: best bid/ask midpoint.
- `Microprice`: best-level quantity-weighted midpoint, optionally without
  this strategy's own resting orders.
- `PriceForSize`: average fill price for a target base quantity.
- `PriceForNotional`: average fill price for a target quote notional.
- `PriceForRestingQuantity`: depth price based on opposite-side resting quantity.
- `BookField`: price or quantity at a zero-indexed aggregate book level, or
  the ends of the curve range a level drawn from an AMM pool covers.

Trade and metadata Signals:

- `TradeAttrImpulse`: trade `side`, `price`, `quantity`, or
  `signed_quantity`.
- `TradePacketAccumulatorImpulse`: packet-local trade `count`, `quantity`,
  `signed_quantity`, `average_price`, `notional`, `buy_notional`,
  `sell_notional`, `min_price`, or `max_price`.
- `BlockchainAttr`: chain metadata such as block number, transaction index,
  log index, and transaction hash.
- `MarketDataCounter`: cumulative packet or update count.

Composition Signals:

- `Invalid`: always-invalid value.
- `Constant`: fixed numeric value.
- `PreviousPacket`: the prior packet's pre-cleanup value.
- `TimeClock`: pulse on an absolute time grid.
- `Now`: timestamp of the packet or clock event being applied.
- `WeightedEMA`: weighted average on a signal clock.
- `VolumeClockedEMA`: average with volume-based decay.
- `BollingerBand`: exponentially weighted Bollinger bands on a signal clock.
- `Accumulator`: rolling sum that snapshots an input at the pre-reset
  end-of-packet boundary when a snap signal is nonzero.
- `Aggregate`: sum, change, min, max, mean, first, last, or count of an
  input's samples over a run, from an optional start time. With
  `EndSampler`, one row holds a window's statistics.
- `Hold`: stores the latest input value observed when an update signal is
  nonzero, for example last trade price from trade price and quantity impulses.
- `Expression`: arithmetic expression over inputs. Supports numeric literals,
  `s0`, `s1`, ... variables, arithmetic and comparison operators, scalar
  functions such as `min`, `max`, `abs`, `clamp`, `ln`, `sqrt`, `pow`, and
  lazy `if(condition, true_value, false_value)` branching.
- `LinearCombination`: weighted sum.
- `Cond`: branch by condition.
- `EMA`: exponentially weighted moving average updated by a clock signal.

## Price-Centered Signals

| Type | Parameters | Valid values | Behavior |
| --- | --- | --- | --- |
| `Midpoint` | `instrument` | | Subscribes to book updates for `instrument` and emits `(best_bid_price + best_ask_price) / 2`.<br>Invalid if either side is missing or the book is crossed. |
| `Microprice` | `instrument`<br>`exclude_own_orders` | `exclude_own_orders` defaults to `false` | Subscribes to book updates for `instrument` and emits `(best_bid * best_ask_quantity + best_ask * best_bid_quantity) / (best_bid_quantity + best_ask_quantity)`: the midpoint moved toward the side with less resting quantity.<br>With `exclude_own_orders`, this strategy's own resting quantity is taken off each level first and a level left empty is skipped; only this strategy's orders are excluded, not other strategies' on the same account. A live strategy hands the graph its orders the venue's book shows (accepted good-til-cancelled orders, including those with a cancel or modify unanswered) before each market data packet and clock tick; when a packet updates `instrument`'s book, dirty own orders are staged without notifying first so `Microprice` recomputes once against the updated book (matching simulation). Signal sampling and simulation replay recorded books, which never show the strategy's orders, so there both settings give the same value.<br>Invalid if either side is missing (with `exclude_own_orders`, also when the top 16 levels of a side are all ours), a best quantity is not positive, or the book is crossed; a locked book gives the shared price. |
| `PriceForSize` | `instrument`<br>`target_qty`<br>`metric`<br>`invalid_if_out_of_size` | `target_qty` must be positive<br>`metric`: `bid`, `ask`, `mean`<br>`metric` defaults to `mean`<br>`invalid_if_out_of_size` defaults to `true` | Subscribes to book updates for `instrument`.<br>`bid` walks aggregate bid depth and emits the average fill price to sell `target_qty`.<br>`ask` walks aggregate ask depth and emits the average fill price to buy `target_qty`.<br>`mean` emits the average of those two VWAP prices.<br>Invalid when the required side lacks enough displayed quantity and `invalid_if_out_of_size=true`.<br>Otherwise, the outermost available level on each non-empty side is treated as having all remaining size. |
| `PriceForNotional` | `instrument`<br>`target_notional`<br>`metric`<br>`invalid_if_out_of_size` | `target_notional` must be positive<br>`metric`: `bid`, `ask`, `mean`<br>`metric` defaults to `mean`<br>`invalid_if_out_of_size` defaults to `true` | Subscribes to book updates for `instrument`.<br>`bid` walks aggregate bid depth by cumulative `price * quantity` (along the curve, for a level with a curve range) and emits the average fill price for a sale receiving `target_notional`.<br>`ask` walks aggregate ask depth and emits the average fill price for a purchase spending `target_notional`.<br>`mean` emits the average of those two VWAP prices.<br>Invalid when the required side lacks enough displayed notional and `invalid_if_out_of_size=true`.<br>Otherwise, the outermost available level on each non-empty side is treated as having all remaining notional. |
| `PriceForRestingQuantity` | `instrument`<br>`max_depth_bps`<br>`metric`<br>`levels`<br>`max_size` | `max_depth_bps` is required and must be non-negative<br>`metric`: `bid`, `ask`, `mean`<br>`metric` defaults to `mean`<br>`levels` must be positive<br>`levels` defaults to `1`<br>`max_size`, when present, must be positive | Subscribes to book updates for `instrument`.<br>`ask` sums quantity resting on the inside `levels` bids, optionally caps that quantity at `max_size`, then walks ask depth and emits the average fill price to buy that quantity.<br>`bid` does the symmetric calculation from inside asks into bid depth.<br>`mean` emits the average of those two prices.<br>The depth cap is measured from the quantity-weighted average price of the inside `levels` on the resting side. If the opposite-side walk reaches a price beyond `max_depth_bps`, or runs out of displayed levels, remaining quantity is filled at the capped price.<br>Invalid when the resting side has fewer than `levels` levels. |

### Depth limits

A level drawn from an AMM pool (UNIV3, UNIV4) carries the curve range it
covers, and every signal that walks depth (`PriceForSize`,
`PriceForNotional`, `PriceForRestingQuantity`) prices such a level along its
curve: exactly what the pool would charge for that much of it, rather than
all of it at the level's far-edge price.

`PriceForSize` and `PriceForNotional` also accept `max_depth_bps`.
The default is no depth limit.
A supplied limit must be finite and non-negative.
The limit is measured from the best price on the side being consumed.

With `invalid_if_out_of_size=true`, insufficient depth makes the signal invalid.
With `false`, an excluded level causes remaining size to use the limit price.
If the book ends before the limit excludes a level, remaining size uses the last price.
This differs from `PriceForRestingQuantity`, which uses its resting-side reference price.

## Attribute Signals

| Type | Parameters | Valid values | Behavior |
| --- | --- | --- | --- |
| `BookField` | `instrument`<br>`side`<br>`field`<br>`level` | `side`: `bid`, `ask`<br>`field`: `price`, `quantity`, `near_price`, `far_price`<br>`level`: zero-based aggregate book level | Subscribes to book updates for `instrument` and emits the selected aggregate book field.<br>`near_price` and `far_price` are where a taker of the level starts and ends on an AMM pool's curve, before fees; `near_price` at level 0 is the pool's price. Only UNIV3 and UNIV4 levels carry them.<br>Invalid if the requested level is missing, or for `near_price` and `far_price` if it has no curve range. |
| `BlockchainAttr` | `instrument`<br>`attr` | `attr`: `BlockNumber`, `TransactionIndex`, `LogIndex`, `TransactionHash` | Subscribes to book updates for `instrument` and emits the selected blockchain attribute carried by the feed.<br>`TransactionHash` emits text.<br>The other attributes emit integers.<br>Invalid if the feed does not currently have that attribute.<br>`LogIndex` is the index of the log within the block. |
| `TradeAttrImpulse` | `instrument`<br>`attr` | `attr`: `side`, `price`, `quantity`, `signed_quantity` | Subscribes to trade updates for `instrument`.<br>`side` emits `+1` for buys and `-1` for sells.<br>`signed_quantity` emits side sign times trade size.<br>Starts valid at `0.0`.<br>Resets to `0.0` during after-packet cleanup after downstream consumers can observe the trade value. |

`TradePacketAccumulatorImpulse(instrument, attr)` aggregates trades within a packet.
Its `attr` can be `count`, `quantity`, `signed_quantity`, `average_price`,
`notional`, `buy_notional`, `sell_notional`, `min_price`, or `max_price`.
`average_price` is quantity-weighted.
`notional` sums `price * quantity`; `buy_notional` and `sell_notional` sum it
over buys and over sells.
`min_price` and `max_price` are the packet's trade price range. They are
invalid until the packet's first trade and after the packet, since a packet
without a trade has no range; every other attr is `0.0` there.
The signal resets during after-packet cleanup.

## Counter Signals

| Type | Parameters | Valid values | Behavior |
| --- | --- | --- | --- |
| `MarketDataCounter` | `instrument`<br>`mode` | `mode`: `packets`, `updates` | Subscribes to book and trade updates for `instrument` and emits a cumulative integer count.<br>`updates` increments on every subscribed source book callback or trade callback; a multi-level book batch or snapshot counts once.<br>`packets` increments once per market-data packet that contains at least one subscribed source book update or trade callback; this uses after-packet cleanup to reset its per-packet flag.<br>Synthetic book callbacks are ignored.<br>Starts valid at `0`. |

## Building Blocks

| Type | Parameters | Valid values | Behavior |
| --- | --- | --- | --- |
| `Invalid` | none | | Always invalid. |
| `Constant` | `value` | numeric | Always emits `value`.<br>Starts valid.<br>Has no dependencies or feed subscriptions. |
| `TimeClock` | `interval_seconds` | positive numeric | Starts valid at `0.0`.<br>Emits `1.0` on each tick of the runtime's clock with this interval; the graph routes it no other clock's ticks. Every tick also runs the strategy's time-clock cycle, which re-prices Actors only if their valuation changed; see [Clock Ticks](../architecture/packet-lifecycle.md#clock-ticks).<br>Resets to `0.0` during time-clock cleanup.<br>Useful as an EMA clock for fixed-time sampling. |
| `Now` | none | | Emits the graph's `now_ns`, the timestamp of the packet, time-clock event, or signal sampling `ClockSampler` tick being applied, as integer nanoseconds. Live, a packet's is the time the strategy process received it.<br>Updates before the event is applied and holds through the event's tail, so every callback for one packet reads the same value.<br>Starts invalid until the first event.<br>Arithmetic in `Expression` converts it to a float, which rounds a current timestamp to a multiple of 256 ns. |
| `Cond` | `condition`<br>`signal_if_true`<br>`signal_if_false` | parameters are signal ids | Emits `signal_if_true` when `condition != 0.0`, otherwise emits `signal_if_false`.<br>Valid only when `condition` and the selected branch are valid. |
| `Accumulator` | `input_signal`<br>`snap_signal`<br>`reset_signal` | parameters are signal ids<br>`reset_signal` may be omitted or `null` | Maintains a rolling numeric value starting at `0.0`.<br>During the pre-reset end-of-packet phase, a nonzero `reset_signal` resets to `0.0`.<br>Otherwise, a nonzero `snap_signal` adds `input_signal`.<br>Invalid if a required dependency is invalid or non-numeric. |
| `Aggregate` | `input_signal`<br>`mode`<br>`sample_signal`<br>`start_ns` | `input_signal`, `sample_signal` are signal ids<br>`mode`: `sum`, `delta`, `min`, `max`, `mean`, `first`, `last`, `count`<br>`sample_signal` may be omitted or `null`<br>`start_ns`: integer nanoseconds, may be omitted or `null` | Samples `input_signal` during every pre-reset end-of-packet phase, which a time-clock tick also runs, or, with `sample_signal`, each time `sample_signal` turns valid and nonzero, as a `TimeClock` does on each tick.<br>Leaves out samples while `now_ns < start_ns`, so replay's book seeding and warmup before a window do not count, and samples whose input is invalid or not finite.<br>`sum` and `count` add each sample, or one per sample. `delta` adds the input's change since its previous sample, taking it as `0.0` before the first, so over a `MarketDataCounter` it is the window's increase; samples before `start_ns` move its baseline only. These start valid at `0.0`.<br>`min`, `max`, `mean`, `first`, and `last` start invalid and become valid with the first counted sample.<br>Never resets: aggregate a new window with a new run, sampled by `EndSampler`. |
| `Hold` | `input_signal`<br>`update_signal` | parameters are signal ids<br>`update_signal` must be numeric to trigger | Holds the most recent valid `input_signal` value observed when `update_signal` is valid, finite, and nonzero.<br>Starts invalid.<br>Keeps the prior held value when `update_signal` is zero or invalid.<br>Becomes invalid if a triggered update occurs while `input_signal` is invalid. |
| `PreviousPacket` | `input_signal` | parameter is a signal id | Publishes the value that `input_signal` had at the pre-cleanup end of the previous packet.<br>Starts invalid.<br>Captures the input value during every pre-reset end-of-packet phase, then exposes it during after-packet cleanup so current end-of-packet consumers still see the previous packet. |
| `Expression` | `expression`<br>`signals` | `signals` is an ordered list of signal ids | Evaluates `expression` using `s0`, `s1`, ... as variables for the listed signals.<br>Valid only when every referenced signal needed for evaluation is valid. |
| `EMA` | `input`<br>`clock`<br>`length` | parameters are signal ids | Updates only when `clock` is valid and nonzero.<br>Uses `length = max(length, 2.0)` and `alpha = 2.0 / (length + 1.0)`.<br>The first valid clocked input initializes the EMA.<br>Later updates emit `alpha * input + (1.0 - alpha) * previous`. |
| `WeightedEMA` | `input`<br>`weight`<br>`clock`<br>`length` | parameters are signal ids<br>`weight` must be non-negative when sampled | Updates only when `clock` is valid and nonzero.<br>Maintains decayed `input * weight` and decayed `weight` using the same EMA alpha as `EMA`, then emits their ratio.<br>Useful for size-weighted recent trade price, e.g. `input=trade_price`, `weight=trade_quantity`. |
| `VolumeClockedEMA` | `input`<br>`weight`<br>`half_life`<br>`bias_corrected` (optional, default `false`) | `input`, `weight`, `half_life` are signal ids<br>`weight` must be non-negative when sampled<br>`half_life` must be positive when sampled | Updates only when `weight` is valid, finite, and positive.<br>Uses `alpha = 1.0 - 2.0^(-weight / half_life)`, then emits `alpha * input + (1.0 - alpha) * previous`, seeded with the first input.<br>With `bias_corrected`, starts from zero and divides by the same average of a constant 1, so the first input counts only for its own volume instead of all earlier history.<br>`half_life` is measured in the same units as `weight`, so a single large update has the same effect as many same-price smaller updates with the same total volume. |
| `BollingerBand` | `input`<br>`clock`<br>`length`<br>`num_std`<br>`output` | `input`, `clock`, `length`, `num_std` are signal ids<br>`output`: `middle`, `upper`, `lower`, `percent_b`<br>`num_std` must be non-negative when read | Samples `input` exactly when `EMA` with the same `input`, `clock`, and `length` would, with the same alpha, so `middle` equals that `EMA`.<br>Also tracks the exponentially weighted variance: on each sample, `diff = input - previous_mean`, `variance = (1 - alpha) * (variance + alpha * diff^2)`. The first sample sets the variance to `0`, so the band starts narrow and widens over roughly `length` samples.<br>`upper`/`lower` emit `middle ± num_std * sqrt(variance)`; `percent_b` emits `(input - lower) / (upper - lower)` for the last sampled input (`0` at `lower`, `1` at `upper`) and is invalid while the band has zero width.<br>A clocked update with `input` or `length` invalid invalidates the output and restarts from the next valid sample. `middle` ignores `num_std`; an invalid or negative `num_std` invalidates the other outputs.<br>Each `output` is its own Signal with its own state. |
| `LinearCombination` | `weights`<br>`signals` | `weights` and `signals` must have the same length | Emits `sum(weights[i] * signals[i])`.<br>Invalid if any dependency is invalid. |

## Expression Syntax

`Expression` supports:

- variables: `s0`, `s1`, `s2`, ...
- numeric literals
- parentheses
- arithmetic: `+`, `-`, `*`, `/`
- unary negation: `-x`
- unary logical negation: `!x`
- comparisons: `>`, `>=`, `<`, `<=`, `==`, `!=`
- functions:
  - `min(x, ...)`: minimum of one or more values.
  - `max(x, ...)`: maximum of one or more values.
  - `exp(x)`: `e^x`.
  - `abs(x)`: absolute value.
  - `clamp(x, lo, hi)`: `x` bounded to `[lo, hi]`. If `lo > hi` or any
    argument is `NaN`, the result is `NaN`.
  - `ln(x)`: natural logarithm.
  - `sqrt(x)`: square root.
  - `pow(x, y)`: `x^y`.
  - `sign(x)`: `-1.0` for negative values, `0.0` for zero, `1.0` for positive
    values, and `NaN` for `NaN`.
  - `if(condition, true_value, false_value)`: emits `true_value` when
    `condition != 0.0`, otherwise emits `false_value`.

Comparisons emit `1.0` for true and `0.0` for false. Unary `!` emits `1.0`
when its input is `0.0`, otherwise `0.0`.

`if(...)` evaluates only the selected branch after evaluating the condition. An
invalid signal in the unselected branch does not make the expression invalid.

## Feed Subscriptions And Dependencies

Signals that read directly from market data explicitly subscribe to a feed:

- book-update subscribers: `PriceForSize`, `PriceForNotional`,
  `PriceForRestingQuantity`, `Midpoint`, `Microprice`, `BookField`, `BlockchainAttr`,
  `MarketDataCounter`
- trade-update subscribers: `TradeAttrImpulse`,
  `TradePacketAccumulatorImpulse`, `MarketDataCounter`

Book-update subscribers receive both single-level and multi-level book
callbacks; see
[Market-Data Callbacks](../concepts/signal-callbacks.md#market-data-callbacks).

Signals that depend on other signals declare signal dependencies:

- `Cond`
- `Accumulator`
- `Aggregate`
- `Hold`
- `PreviousPacket`
- `Expression`
- `EMA`
- `WeightedEMA`
- `VolumeClockedEMA`
- `BollingerBand`
- `LinearCombination`

How subscriptions and dependencies differ is in
[Dependencies Vs Feed Subscriptions](../concepts/signals.md#dependencies-vs-feed-subscriptions);
the exact callback order is in
[Packet Lifecycle](../architecture/packet-lifecycle.md).

## Impulse Signals

`TradeAttrImpulse` and `TradePacketAccumulatorImpulse` are the current impulse
signals: their value lasts only for the packet that produced it. See
[Impulses](../concepts/signals.md#impulses).
