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

## Comparison

|  | Kuru2 | Crystal | Perpl | HelloTrade |
| --- | --- | --- | --- | --- |
| Product | Spot | Spot | Perpetual | Perpetual (cross margin) |
| Order entry | Kuru Relay: signed intents, one `kuru2-relay-<n>` thread per trading key (`order_entry` `direct`: the strategy key sends its own transactions) | On chain, `crystal-oe` thread | On chain, `perpl-oe` thread (as Crystal) | EIP-712 signed, websocket, `hellotrade-oe` thread |
| Secrets | Key + `RPC_URL` (no gas through Relay) | Key + `RPC_URL` | Key + `RPC_URL` | Key only (no gas) |
| Funds | AccountCore deposit | Deposits or wallet (`deposited_balances`) | Perpl account collateral | HelloTrade account |
| Gas limits | Relay pays; direct: packed 420,000 + 100,000 per order, IOC 600,000 | Limit/replace 350,000; cancel 250,000; IOC 600,000 | Place 450,000; change 400,000; cancel 300,000; IOC 1,500,000 | None |
| Modify | None: rejected at startup | One `replaceOrder`, same cloid | One `Change`, same order ID | None: rejected at startup |
| Maker fills | `KURU2` live stream (must be in `feeds`) | Venue log polling | Venue log polling | Execution reports |
| Taker fills | Receipt, with fee share | Receipt, applied in chain order by polling | One fill per maker, fee split by size | Execution reports |
| Resting orders at startup | Cancelled (own market only) | Cancelled | Cancelled | Cancelled |
| Position at startup | Config | Config | Account | Account |
| `post_only` required | No | Yes | Yes | No |
| Shutdown grace | 5 s | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (10) |

Kuru2, Crystal, Perpl, and HelloTrade take optional `max_order_quantity` and
`max_order_quote_notional` order caps in `venue`.
