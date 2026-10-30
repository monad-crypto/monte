# Binance Streams

Every field Binance sends on the streams the Binance recorder
(`crates/market_data/src/binance/`) subscribes to, and what the recorder keeps
of each. A lookup for anyone reading Binance segments or changing its parser.

- **Source of the field lists.** Trade and partial-depth fields are as
  observed on the recorder's own subscriptions; Binance does not document the
  USD-M `@trade` stream, and documents `X` only for options.
- **Connection.** Each market subscribes to two streams on one combined
  connection (`/stream?streams=...`), which wraps every message as
  `{"stream": "<name>", "data": {...}}`. The book stream is the diff-depth
  stream unless `book_stream` is `partial`.
- **"Archived"** below means written to the segment under the named record
  field, from `crates/market_data/schemas/binance_market_event.avsc`. Every
  record also archives `receivedTimestampNs`, the recorder's clock when the
  message arrived, which replay runs on.
- **Nothing is filtered on the way in.** The recorder archives every message
  it can parse and every field except the reconstructible ones marked
  Dropped. Only the normalizer, shared by replay and the live stream, decides
  what reaches a consumer.
- **New fields surface.** A field not in the tables below is reported once
  per category and stream.

| Market | Endpoint | Streams | REST snapshot |
| --- | --- | --- | --- |
| Spot | `wss://stream.binance.com:9443` | `<symbol>@depth@100ms` (or `<symbol>@depth20@100ms`), `<symbol>@trade` | `https://api.binance.com/api/v3/depth` |
| USD-M | `wss://fstream.binance.com/public` | `<symbol>@depth@100ms` (or `<symbol>@depth20@100ms`), `<symbol>@trade` | `https://fapi.binance.com/fapi/v1/depth` |

## Trades (`@trade`)

One message per fill.

| Field | Spot | USD-M | Meaning | Recorder |
| --- | --- | --- | --- | --- |
| `e` | yes | yes | Event type, always `trade` | Dropped: the record's `eventType` says which stream it came from |
| `E` | yes | yes | Event time: when Binance sent the message | Archived as `eventTimestampNs` |
| `T` | yes | yes | Trade time | Archived as `timestampNs` |
| `s` | yes | yes | Symbol | Archived as `symbol` |
| `t` | yes | yes | Trade id, consecutive per symbol | Archived as `sourceSequence` and `tradeId` |
| `p` | yes | yes | Price; `0` on `X: NA` trades | Archived as `price` |
| `q` | yes | yes | Quantity; `0` on `X: NA` trades | Archived as `size` |
| `m` | yes | yes | Whether the buyer was the maker | Archived as `buyerIsMaker`, and as the aggressor `side` (`Sell` when true) |
| `M` | yes | no | Documented as "Ignore"; always `true` | Archived as `ignore` |
| `X` | no | yes | Trade type, `MARKET` or `NA` | Archived as `tradeType`; a trade whose type is not `MARKET` normalizes to no updates |
| `st` | no | yes | Undocumented; always `1` | Archived as `st` |

Trade type (`X`):

- Only an `X: MARKET` trade printed on the order book, so only it reaches a
  consumer (`level_events::is_book_trade_type`, run by both replay and the
  live stream). Any other trade is still archived and still takes a
  `publisher_sequence`; its envelope goes out with no updates, so the feed
  sees no gap.
- `X: NA` trades look like real fills whose price and size Binance
  withholds. Options also document `ADL` and `INSURANCE_FUND`; they would
  normalize to no updates too.
- Recordings from before 2026-10-26 have no `tradeType`; replay drops their
  trades without a positive price and size (`level_events::is_print`).

## Book, diff depth (`@depth@100ms`)

The default. Each message carries the levels that changed in the last 100 ms,
each with its absolute quantity; zero removes the level. A REST depth
snapshot (1,000 levels a side by default) seeds the book. The recorder joins
the two by Binance's "How to manage a local order book correctly"
([spot](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams),
[USD-M](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)),
as `binance::book_sync` implements it:

| | Spot | USD-M |
| --- | --- | --- |
| Diffs the snapshot already holds | `u <= lastUpdateId` | `u < lastUpdateId`, and the one with `u == lastUpdateId` |
| First diff applied | `U <= lastUpdateId + 1` and `u > lastUpdateId` | `U <= lastUpdateId <= u` |
| Each later diff | `U <= previous u + 1` | `pu == previous u` |

A diff that breaks the sequence means one was lost. The recorder then:

- archives and publishes an empty `Snapshot`, so a consumer sees no book
  rather than a wrong one;
- holds the diffs from there on, applying nothing to a book known to be
  wrong;
- fetches a new snapshot, retrying from 0.5 s and backing off to 30 s. A
  snapshot too old to bridge the held diffs is fetched again the same way.

What the archive holds, as `binance::diff_book` writes it:

| Record | Payload | `sourceSequence` | `receivedTimestampNs` |
| --- | --- | --- | --- |
| A REST snapshot that bridged | `Snapshot`, the snapshot's levels | `lastUpdateId` | When it was accepted |
| The diffs held for it that follow it | `L2Update` | `u` | When the snapshot was accepted, so they replay in its packet. Their own `E` and `T` are kept |
| Each diff that continues the book | `L2Update` | `u` | When it arrived |
| A lost diff | `Snapshot`, empty | null | When the diff that showed the loss arrived |
| Every round UTC minute in sync | `Snapshot`, the recorder's whole book | The last `u` it holds | When it was written |

- Diffs the snapshot already holds, and diffs that arrive before the first
  snapshot bridges, are not archived: the archive and live stream carry the
  book only while in sync.
- The minute image lets replay start from the newest one at or before its
  start and a live consumer seed within a minute; it replaces a consumer's
  book with the recorder's.

| Field | Spot | USD-M | Meaning | Recorder |
| --- | --- | --- | --- | --- |
| `e` | yes | yes | Event type, always `depthUpdate` | Dropped |
| `E` | yes | yes | Event time | Archived as `eventTimestampNs`, and as `timestampNs` if `T` is missing |
| `T` | no | yes | Transaction time | Archived as `timestampNs` |
| `s`, `ps` | `s` | both | Symbol, pair | Dropped: the recorder takes the symbol from the stream name |
| `U` | yes | yes | First update id in the diff | Archived as `firstUpdateId` |
| `u` | yes | yes | Final update id in the diff | Archived as `sourceSequence` |
| `pu` | no | yes | The previous diff's `u` | Archived as `previousFinalUpdateId` |
| `b`, `a` | yes | yes | `[price, quantity]` levels that changed | Archived as `payload.changes`, bids then asks |
| `st` | no | yes | Undocumented | Archived as `st` |

## Book, partial depth (`@depth20@100ms`)

Used with `book_stream` `partial`, and in recordings before the diff stream.

- A venue snapshot of the top 20 levels a side, sent up to every 100 ms. Each
  message replays as a whole book (`Snapshot` payload).
- Twenty levels can be a small fraction of a basis point of BTC, and replay
  applies each trade to the book before the next message arrives
  (`trades_lead_the_book`), so a side often empties between messages.

| Field | Spot | USD-M | Meaning | Recorder |
| --- | --- | --- | --- | --- |
| `lastUpdateId` | yes | no | Book update id the snapshot reflects | Archived as `sourceSequence` |
| `bids`, `asks` | yes | no | `[price, quantity]` levels, best first | Archived as `payload.bids`, `payload.asks` |
| `e` | no | yes | Event type, always `depthUpdate` | Dropped: the record's `eventType` says which stream it came from |
| `E` | no | yes | Event time | Archived as `eventTimestampNs`, and as `timestampNs` only if `T` is missing |
| `T` | no | yes | Transaction time | Archived as `timestampNs` |
| `s` | no | yes | Symbol | Dropped: the recorder takes the symbol from the stream name |
| `ps` | no | yes | Pair, always equal to `s` | Dropped |
| `U` | no | yes | First book update id the snapshot covers | Archived as `firstUpdateId`, and as `sourceSequence` only if `u` is missing |
| `u` | no | yes | Last book update id the snapshot covers | Archived as `sourceSequence` |
| `pu` | no | yes | The previous message's `u` | Archived as `previousFinalUpdateId` |
| `b`, `a` | no | yes | `[price, quantity]` levels, best first | Archived as `payload.bids`, `payload.asks` |
| `st` | no | yes | Undocumented; always `1` | Archived as `st` |

- Spot sends no venue time on its book, so a spot book record's
  `timestampNs` is the recorder's receive time.
- A `previousFinalUpdateId` that is not the previous record's
  `sourceSequence` means a book message was lost; nothing acts on it, since
  the next message is a whole book.

## Aggregate Trades (`@aggTrade`, not subscribed)

Not recorded. It merges one taker order's fills at one price into a message.
On USD-M it is served from `wss://fstream.binance.com/market`, not `/public`.

| Field | Spot | USD-M | Meaning |
| --- | --- | --- | --- |
| `e`, `E`, `s`, `p`, `T`, `m` | yes | yes | As on `@trade` |
| `a` | yes | yes | Aggregate trade id |
| `q` | yes | yes | Total quantity |
| `f`, `l` | yes | yes | First and last `@trade` ids merged |
| `nq` | no | yes | `q` without fills against RPI orders (from 2025-12-31) |
| `M` | yes | no | As on `@trade` |
| `st` | no | yes | As on `@trade` |

`@trade` is the stream to record: it keeps each fill's own time and an
unbroken run of trade ids, and only it carries `X`. `X: NA` trades do not add
to an aggregate.
