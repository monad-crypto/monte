# Aftermath Perps book seed

A book rebuilt from events misses every order posted before it started (see
[Aftermath Perps market data](aftermath-perps.md)). The seed closes that gap:
it reads every order resting in a market as of one Sui checkpoint, straight
from the market's on-chain order book.

The seed reader is implemented, verified against Sui mainnet, and wired into
`aftermath_perps_recorder` (`AFPERPS_SEED_FROM_CHAIN=true` by default).

## Seeding

Seed a book at Sui checkpoint N, then apply the events of checkpoints N+1
onward:

```rust
let reader = ObjectReader::new(MAINNET_GRAPHQL);
let checkpoint = reader.latest_checkpoint().await?;
let seed = read_seed(&reader, market, checkpoint).await?;
let mut book = seed.book();
// Apply the events of checkpoint `seed.checkpoint + 1` and later.
```

A seed includes every transaction up to and including its checkpoint's, and
none after. Take the checkpoint from the GraphQL service
(`latest_checkpoint`), which trails the full node by the time indexing takes;
a checkpoint it has not indexed yet is an error, not an older book.

An order past its expiration time stays on chain until a transaction removes
it, so a seed holds it like any other order.

## Where the orders live

| Object | How it is reached | What it holds |
| --- | --- | --- |
| `clearing_house::ClearingHouse` | The market's object ID | `orderbook: Orderbook { id, counter, best_ask_price, best_bid_price }` as its last field |
| `ordered_map::Map<orderbook::Order>` | Dynamic object field of `orderbook.id`, named `keys::AsksMapKey` or `keys::BidsMapKey` | One side's header: `size`, `root`, `first`, and the tree's fan-out limits |
| `ordered_map::Branch` | Dynamic field of the map, named by a `u64` node ID | `keys: vector<u128>`, `kids: vector<u64>` |
| `ordered_map::Leaf<orderbook::Order>` | Dynamic field of the map, named by a `u64` node ID | `keys_vals: vector<Pair { key: u128, val: Order }>`, `next: u64` |

Each side is a B+ tree keyed by order ID. `kids[i]` of a branch holds the
order IDs up to and including `keys[i]`, and its last kid holds the rest. A
leaf holds orders in ascending ID and names the leaf after it in `next`, which
is 0 at the end. `root` names a leaf while a side fits in one, and `first`
names the leaf with the smallest order ID. An order ID sorts by priority, so a
walk in key order yields a side best first.

An `orderbook::Order` is `{ account_id: u64, size: u64, reduce_only: bool,
expiration_timestamp_ms: Option<u64>, integrator_info:
Option<account::IntegratorInfo { integrator_id: u32, integrator_fee: u32 }>,
client_order_id: Option<u64> }`. Its order ID is the leaf's key.

The `ordered_map` module is in the package
`0xf453864f39b7c6122551f665d4fe961b8625853cf89bcae55be4b3b99e848126`, not the
venue's own. The layouts were read from the published packages on mainnet;
every decoder fails on leftover bytes, so a layout change stops a seed instead
of misreading it.

## One state, not a torn one

A side is several objects. Read at different moments, they stop fitting
together: a leaf read after a later transaction no longer matches the branch
read before it.

Every read therefore names the same checkpoint. The seed goes over Sui's
GraphQL service, whose `object(address:, atCheckpoint:)` and `address(address:,
atCheckpoint:)` resolve an object, and every dynamic field under it, as of
that checkpoint. The gRPC API the events come from cannot do this: it reads a
dynamic field only by exact version or from live state.

Nodes are read by name with `multiGetDynamicFields`, following the tree from
`root`. The service can list an object's dynamic fields only for about its
last hour of checkpoints, while a read by name works for any checkpoint it
retains.

A seed takes one request for the clearing house, one for the two map headers,
and one per tree level per side: six requests for a market whose sides each
need one branch.

The reader then checks what the structure itself promises, and refuses the
seed if any check fails:

- No map or node has a version above the clearing house's. A write to either
  takes the clearing house mutably and gives both the same version.
- Each map yields exactly `size` orders, in strictly ascending order ID, each
  within the bounds its branches state and on the map's side.
- The leaves chain in walk order, from `first` to a `next` of 0.
- The best price on each side equals the order book's `best_ask_price` and
  `best_bid_price`.
- No order ID carries a counter above `Orderbook.counter`, the last one
  issued.

An inconsistent seed is read again, up to three times, and is an error after
that.

## Checking a seed against the chain

`aftermath_perps_seed` seeds each market at checkpoint N, applies the events of
the next `--count` checkpoints, seeds again at the last one, and requires the
two books to hold the same orders: the same IDs, accounts, and sizes.

```sh
cargo run -p monte-market-data --example aftermath_perps_seed -- \
    https://fullnode.mainnet.sui.io:443 --count 300 \
    --market 0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1
```

Give `--market` once per market, and `--from N` to choose the first
checkpoint. A seeded book holds every order, so any event it cannot reconcile
fails the run, as does a taker total that disagrees with the maker fills
before it. The tool only reads; it sends no transaction.

### Mainnet verification

Every run below ended `IDENTICAL` in every market, with zero anomalies and no
taker total that disagreed with its maker fills.

| Window | Markets | Events | Removals that traded nothing |
| --- | --- | --- | --- |
| 353963031..=353964030 (1000 checkpoints) | 7 | 14036 | 0 |
| 353960001..=353962900 (2900 checkpoints) | 6 | 23980 | 34: 29 with the maker as taker, 5 expired orders of other accounts |
| 353968669..=353969068 (400 checkpoints) | 82 | 25321 | 2, both expired orders of other accounts |

## Removals without a `CanceledOrder`

A match removes, without trading them, the resting orders it may not fill. It
reports each one as a `FilledMakerOrders` entry with `filled_size` 0,
`remaining_size` 0, `canceled_size` the whole resting size, and a
`cancelation_reason`, and it emits no `CanceledOrder` for it. The book applies
such an entry like any fill: the order leaves at its remaining size of 0, and
no trade prints.

| Reason | When | Seen on mainnet |
| --- | --- | --- |
| 6 | The resting order belongs to the taker's own account and has not expired | Yes |
| 5 | The resting order's `expiration_timestamp_ms` has passed | Yes |
| 4 | A reduce-only resting order, clipped to the maker's position | Bytecode |
| 7 | A maker fill restored because of bad debt | Bytecode |

The reasons come from `clearing_house::process_fill_maker`, which every match
loop calls once per resting order it visits. It tests expiry before the
account, so an expired order of the taker's own account is reported with
reason 5, not 6: count self-matches by comparing the maker and taker accounts,
not by the reason.

Code: `crates/market_data/src/aftermath_perps/seed.rs` on the pinned object
reader in `crates/sui_chain/src/objects.rs`.
