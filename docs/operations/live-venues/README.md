# Live Venues

Per-venue setup for running a strategy live. Read
[Running Live Strategies](../live-strategies.md) first for the venue-neutral
steps: shadow mode, secrets, wallets, and pre-trade checks.

- How the live process sends orders and handles order events:
  [Prod Strategy Architecture](../../architecture/prod-strategy-architecture.md).
- Each venue page follows the same order: config, funding and account, startup
  checks, orders, fills, failures.

| Venue | Page |
| --- | --- |
| KURU2 | [Kuru2 Live](kuru2.md) |
| Crystal | [Crystal Live](crystal.md) |
| Perpl | [Perpl Live](perpl.md) |
| HelloTrade | [HelloTrade Live](hellotrade.md) |
| Hyperliquid | [Hyperliquid Live](hyperliquid.md) |

## Comparison

|  | Kuru2 | Crystal | Perpl | HelloTrade | Hyperliquid |
| --- | --- | --- | --- | --- | --- |
| Product | Spot | Spot | Perpetual | Perpetual (cross margin) | Perpetual, main dex (cross margin) |
| Order entry | Kuru Relay: signed intents, one `kuru2-relay-<n>` thread per trading key (`order_entry` `direct`: the strategy key sends its own transactions) | On chain, `crystal-oe` thread | On chain, `perpl-oe` thread (as Crystal) | EIP-712 signed, websocket, `hellotrade-oe` thread | Signed L1 actions, websocket, `hyperliquid-oe` thread |
| Secrets | Key + `RPC_URL` (no gas through Relay) | Key + `RPC_URL` | Key + `RPC_URL` | Key only (no gas) | Key only (no gas); an API wallet for `account_address` |
| Funds | AccountCore deposit | Deposits or wallet (`deposited_balances`) | Perpl account collateral | HelloTrade account | Account perp balance |
| Gas limits | Relay pays; direct: packed 420,000 + 100,000 per order, IOC 600,000 | Limit/replace 350,000; cancel 250,000; IOC 600,000 | Place 450,000; change 400,000; cancel 300,000; IOC 1,500,000 | None | None |
| Modify | Post-only Quoter only: one in-place `replaceBySlotPacked` | One `replaceOrder`, same cloid | One `Change`, same order ID | None: rejected at startup | One `batchModify` by cloid, the new order under its own cloid; can name an unanswered modify's new order |
| Maker fills | `KURU2` live stream (must be in `feeds`) | Venue log polling | Venue log polling | Execution reports | `userFills` |
| Taker fills | Receipt, with fee share | Receipt, applied in chain order by polling | One fill per maker, fee split by size | Execution reports | `userFills` |
| Resting orders at startup | Cancelled (own market only) | Cancelled | Cancelled | Cancelled | Cancelled |
| Position at startup | Config | Config | Account | Account | Account |
| `post_only` required | No | Yes | Yes | No | No |
| Shutdown grace | 5 s | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) |

Every venue takes optional `max_order_quantity` and
`max_order_quote_notional` order caps in `venue`. A strategy can trade several
venues at once; see [Several Venues](../live-strategies.md#several-venues).
