# Binance Streams

Every field Binance sends on the streams the Binance recorder
(`crates/market_data/src/binance.rs`) subscribes to, and what the recorder
keeps of each. The field lists and observed values come from 150 seconds of
BTCUSDT, ETHUSDT and SOLUSDT on both markets, recorded from Hetzner on
2026-10-26 with the recorder's own endpoints and subscriptions. Binance does
not document the USD-M `@trade` stream, and documents `X` only for options.

Each market subscribes to two streams on one combined connection
(`/stream?streams=...`), which wraps every message as
`{"stream": "<name>", "data": {...}}`:

| Market | Endpoint | Streams |
| --- | --- | --- |
| Spot | `wss://stream.binance.com:9443` | `<symbol>@depth20@100ms`, `<symbol>@trade` |
| USD-M | `wss://fstream.binance.com/public` | `<symbol>@depth20@100ms`, `<symbol>@trade` |

"Archived" below means written to the segment, under the record field named;
the fields are those of
`crates/market_data/schemas/binance_market_event.avsc`. Every record also
archives `receivedTimestampNs`, the recorder's clock when the message
arrived, which replay runs on.

The recorder archives every message it can parse, and every field of one
that the record does not already carry: the three it drops are each
reconstructible from what it keeps. Nothing a venue sends is filtered on the
way in, so a decision about what a message means can be revisited against the
recording. Only the normalizer decides what reaches a consumer, and replay
and the live stream run the same one. A field Binance starts sending that is
not in the tables below is reported once per category and stream, so a new
one surfaces rather than being silently dropped.

## Trades (`@trade`)

One message per fill.

| Field | Spot | USD-M | Meaning | Observed | Recorder |
| --- | --- | --- | --- | --- | --- |
| `e` | yes | yes | Event type | Always `trade` | Dropped: the record's `eventType` says which stream it came from |
| `E` | yes | yes | Event time: when Binance sent the message | `E - T` p50 1 ms, p99 28 ms on spot; p50 0 ms, p99 6 ms on USD-M | Archived as `eventTimestampNs` |
| `T` | yes | yes | Trade time | | Archived as `timestampNs` |
| `s` | yes | yes | Symbol | | Archived as `symbol` |
| `t` | yes | yes | Trade id, consecutive per symbol | | Archived as `sourceSequence` and `tradeId` |
| `p` | yes | yes | Price | `0` on every `X: NA` trade | Archived as `price` |
| `q` | yes | yes | Quantity | `0` on every `X: NA` trade | Archived as `size` |
| `m` | yes | yes | Whether the buyer was the maker | | Archived as `buyerIsMaker`, and as the aggressor `side` (`Sell` when true) |
| `M` | yes | no | Documented as "Ignore" | Always `true` | Archived as `ignore` |
| `X` | no | yes | Trade type | `MARKET` or `NA` | Archived as `tradeType`; a trade whose type is not `MARKET` normalizes to no updates |
| `st` | no | yes | Undocumented | Always `1` | Archived as `st` |

Only an `X: MARKET` trade printed on the order book, so only one reaches a
consumer: `level_events::is_book_trade_type` decides, and replay and the live
stream both run it, so an archived `NA` trade replays as the live stream
carried it. The trade is still archived and still takes a
`publisher_sequence`, and its envelope goes out carrying no updates, so the
feed sees no gap.

`X: NA` trades are about 8 a minute per USD-M symbol. In the sample, every
`NA` trade had a zero price and size and every `MARKET` trade had neither.
Some `NA` trade ids fall between the fills of one taker order, so they look
like real fills whose price and size Binance withholds, rather than noise.
Options document `X` values `ADL` and `INSURANCE_FUND` as well; neither
appeared on USD-M, and neither is an order-book trade, so both normalize to
no updates too.

Recordings from before 2026-10-26 hold the `NA` trades without a `tradeType`
to recognise them by. Replay drops any trade without a positive price and
size (`level_events::is_print`), which in the sample is exactly the `NA`
trades, so they replay as the live stream now carries them. An `ADL` or
`INSURANCE_FUND` trade in one of those recordings, which carries a price and
a size, still replays as a print; there is nothing archived to tell it from a
`MARKET` trade.

## Book (`@depth20@100ms`)

A snapshot of the top 20 levels a side, sent up to every 100 ms. Each message
replays as a whole book (`Snapshot` payload), so no field links one message
to the next.

| Field | Spot | USD-M | Meaning | Observed | Recorder |
| --- | --- | --- | --- | --- | --- |
| `lastUpdateId` | yes | no | Book update id the snapshot reflects | | Archived as `sourceSequence` |
| `bids`, `asks` | yes | no | `[price, quantity]` levels, best first | | Archived as `payload.bids`, `payload.asks` |
| `e` | no | yes | Event type | Always `depthUpdate` | Dropped: the record's `eventType` says which stream it came from |
| `E` | no | yes | Event time | `E - T` p50 2 ms, p99 22 ms | Archived as `eventTimestampNs`, and as `timestampNs` only if `T` is missing |
| `T` | no | yes | Transaction time | | Archived as `timestampNs` |
| `s` | no | yes | Symbol | | Dropped: the recorder takes the symbol from the stream name |
| `ps` | no | yes | Pair | Always equal to `s` | Dropped: it says nothing `s` does not |
| `U` | no | yes | First book update id the snapshot covers | | Archived as `firstUpdateId`, and as `sourceSequence` only if `u` is missing |
| `u` | no | yes | Last book update id the snapshot covers | | Archived as `sourceSequence` |
| `pu` | no | yes | The previous message's `u` | Equal to the previous `u` in all 4,272 messages checked | Archived as `previousFinalUpdateId` |
| `b`, `a` | no | yes | `[price, quantity]` levels, best first | | Archived as `payload.bids`, `payload.asks` |
| `st` | no | yes | Undocumented | Always `1` | Archived as `st` |

Spot sends no exchange time on its book, so a spot book record's
`timestampNs` is the recorder's receive time.

A `previousFinalUpdateId` that is not the previous record's `sourceSequence`
means a book message was lost. Nothing acts on that: a lost message costs
nothing here, since the next one is a whole book.

## Aggregate Trades (`@aggTrade`, not subscribed)

The recorder does not subscribe to `@aggTrade`. On USD-M it is served from
`wss://fstream.binance.com/market`, not `/public`, where `@trade` is. It
merges one taker order's fills at one price into a message:

| Field | Spot | USD-M | Meaning |
| --- | --- | --- | --- |
| `e`, `E`, `s`, `p`, `T`, `m` | yes | yes | As on `@trade` |
| `a` | yes | yes | Aggregate trade id |
| `q` | yes | yes | Total quantity |
| `f`, `l` | yes | yes | First and last `@trade` ids merged |
| `nq` | no | yes | `q` without fills against RPI orders (from 2025-12-31) |
| `M` | yes | no | As on `@trade` |
| `st` | no | yes | As on `@trade` |

Over 90 seconds it carried between a third and an eighth as many messages
as `@trade` on USD-M, and a fifth to a sixth on spot. Every aggregate's `q` equalled the sum of its
`@trade` fills, `nq` always equalled `q`, and no `X: NA` trade added to an
aggregate. `@trade` stays the stream to record: it keeps each fill's own
time and an unbroken run of trade ids, and only it carries `X`.
