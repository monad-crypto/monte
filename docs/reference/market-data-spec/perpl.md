# Perpl

How the Perpl recorder reads Perpl's exchange events, what it archives, and
its settings. Read [On-chain Recording Engine](onchain-engine.md) first for
modes, windows, snapshots, and resume, which Perpl shares.

The recorder (`algo-mm-market-data-recorder`) reads Perpl exchange events from
Monad JSON-RPC logs, keeps a derived order-by-order book per market, and
writes an order event feed plus a book snapshot every minute.

## Contents

- [Event Source](#event-source)
- [Avro Files](#avro-files)
- [Order Event Schema](#order-event-schema)
  - [Expiry](#expiry)
  - [Queue Priority](#queue-priority)
- [Snapshot Schema](#snapshot-schema)
- [Seeding](#seeding)
- [Configuration](#configuration)

## Event Source

The recorder fetches logs for the exchange instance address and decodes:

- `OrderRequest` and `OrderRequestV2`
- `OrderPlaced`, `OrderChanged`, `OrderCancelled`, `OrderCancelledByAuthority`
- `MakerOrderFilled` and `MakerOrderFilledV2`
- `TakerOrderFilled` and `TakerOrderFilledV2`
- `ClearingOrder`
- `OrderPostFailed`, `UnableToCancelOrder`, `MakerOrderSettlementFailed`
- `OrderBatchCompleted`, `PositionClosed`

Events apply in chain order (block number, transaction index, log index).
Within a transaction, `OrderRequest` context fills in later order events that
lack the full market or order context.

## Avro Files

```text
data/
  perpl/
    order_events/
      <market_id>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
    orderbook_snapshots/
      <market_id>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
    checkpoint/
      expired_orders.json
```

- **`<market_id>`** is the numeric Perpl market id.
- **`YYYY/MM/DD`** is the segment start in UTC.
- **`expired_orders.json`** holds expired-order metadata; see
  [Seeding](#seeding).
- **Schemas:**
  [perpl_order_event.avsc](../../../crates/market_data/schemas/perpl_order_event.avsc)
  and
  [perpl_snapshot.avsc](../../../crates/market_data/schemas/perpl_snapshot.avsc).
- **OCF metadata** is the [engine's](onchain-engine.md#ocf-metadata):
  `exchange` is `PERPL`, `instrument` such as `PERPL.MONAUSDP`, and `market`
  the numeric market id.

## Order Event Schema

Each row has one `eventType`, common block and log fields, `marketId` and
`symbol`, and one payload.

- **The feed holds lifecycle events as well as book changes.** For book state
  alone, apply `OrderPlaced`, `OrderChanged`, `OrderCancelled`,
  `OrderCancelledByAuthority`, `MakerOrderFilled`, relevant `ClearingOrder`
  rows, `MakerOrderSettlementFailed`, and synthetic `OrderExpired` rows. Treat
  the rest as diagnostics or trade and position context.
- **`ClearingRemainingOrderLockBeyondBalance`** is context, not a depth
  removal.

### Expiry

- **`OrderPlaced` carries a nullable `expiryBlock`.** Legacy placements
  recover it from the preceding `OrderRequest` in the same transaction.
- **Synthetic `OrderExpired` rows** follow all real events in the expiry
  block, including blocks with no market logs, with transaction and log
  indices of `i64::MAX`.
- **An order is executable during its expiry block.** Snapshots before that
  block keep it.
- **Expired orders leave displayed depth**, but their metadata stays in
  `expired_orders.json` so a later change can recover the order's side.
- **Auxiliary events still advance the replay block clock.** Old files without
  expiry rows remove expired depth at the next known block; exact empty-block
  timing needs a rebuild.
- **Every path reports an expiry as `OrderExpired`:** live recording, replay
  of a recorded row, and replay pruning of an old file without one. The label
  does not depend on file vintage or mode. Like other removals it carries
  `order_qty_after` of zero.
- **Deploy consumers first.** `OrderExpired` is a live `source_event_type`
  token, and the live consumer rejects tokens it does not know, so consumers
  must be rebuilt before a recorder that emits it is deployed.

### Queue Priority

Same-price quantity reductions keep FIFO priority; increases and price
changes lose it. Snapshots, replay, the live stream, and simulation all keep
this queue sequence.

## Snapshot Schema

The full order-by-order book once per minute. Each row has
`snapshotTimestampNs`, `marketId`, `symbol`, the last included block and log
position, `bids`, and `asks`.

Each order has `orderId`, `accountId`, `orderType`, raw and display price, raw
and display lot size, optional expiry block, queue sequence, and the last
block and log position that updated it.

## Seeding

There is no checkpoint of the book.

- **By default the recorder walks the contract's order book**
  (`PERPL_SEED_FROM_CHAIN`, on unless `false`): for a bounded backfill at the
  block before `START_BLOCK`, and for a live resume at the block of the
  archive's newest snapshot.
- **If the walk is off or fails**, it seeds from the archive's newest
  snapshot.
- **A bounded backfill with a failed walk and an empty archive** refuses to
  start unless `ALLOW_EMPTY_BOOK_START=true`.
- **Expired-order metadata is the one state the archive cannot rebuild**: a
  later change names an expired order without its side or type. It is written
  to `MARKET_DATA_ROOT/perpl/checkpoint/expired_orders.json` after each window
  is published and loaded into every seeded book.

## Configuration

- **Recorded instruments** list market IDs,
  `{"instruments": [{"market_id": 10}]}`.
- **Resolution:** each is resolved on the exchange (`getPerpetualInfo`, and
  `getExchangeInfo` for the collateral) and named by the rule in
  `crates/venues/src/perpl/definition.rs`: `<BASE><COLLATERAL>P`, without a
  relisting's version (`SOL_v2` is `PERPL.SOLAUSDP`). Every segment's header
  carries the definition under `market_definition`.
- **Paused perpetuals are skipped** with a warning, so a retired listing never
  takes its live one's name and one paused market never stops the others.
- **Older segments** name their market through the market directory's
  `legacy-market.json` sidecar (see
  [market definitions](../../architecture/market-definitions.md#older-segments-sidecars)),
  which replay and the segment catalog read after the header.
- **The exchange** is Perpl's mainnet deployment unless
  `PERPL_INSTANCE_ADDRESS` or `INSTANCE_ADDRESS` overrides it.
- **Data** is stored under `MARKET_DATA_ROOT/perpl`; `MARKET_DATA_ROOT` is
  required. All timestamps are UTC.

| Variable | Effect |
| --- | --- |
| `RPC_URL` / `HTTP_RPC_URL` | HTTP JSON-RPC endpoint override. |
| `RPC_WEBSOCKET_URL` / `WS_RPC_URL` | Websocket endpoint override for live wakeups. |
| `CONFIRMATIONS` | Ignored, and logged as ignored; the recorder follows finalized blocks. |
| `START_BLOCK` | First block for a bounded backfill, required with `END_BLOCK`. Live, only the fallback when nothing is archived. |
| `END_BLOCK` | Final block for a bounded backfill. Omitted, the recorder runs live. |
| `WRITE_START_NS` | Optional inclusive persisted timestamp lower bound. |
| `WRITE_END_NS` | Optional exclusive persisted timestamp upper bound. |
| `SEGMENT_SECONDS` | File rotation interval; default 900. |
| `BATCH_BLOCKS` | Blocks per log request; default 100. |
| `AVRO_CODEC` | Avro OCF codec. |
| `AVRO_ZSTD_LEVEL` | Optional zstandard level, 1 to 22; default 3. |
| `MARKET_DATA_SEGMENT_SPOOL` | Required; `none` to run unregistered on purpose. |
| `MARKET_DATA_RECORDED_INSTRUMENTS` | Required; path of a JSON file, `{"instruments": [...]}`, listing market IDs. |
| `PERPL_SEED_FROM_CHAIN` | `false` seeds from the archive only. |
| `RPC_TIMEOUT_SECS` | HTTP/websocket RPC timeout. |
| `CLICKHOUSE_URL` | Optional historical log source for bounded backfills. |
