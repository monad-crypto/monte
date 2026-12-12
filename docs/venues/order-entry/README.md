# Order Entry

How each venue's order entry behaves: how orders reach the venue, what it
accepts, where fills come from, and what happens at startup, shutdown, and on
failure. Each page ends with Implementation Notes for whoever changes the
adapter.

- Venue-neutral steps for going live (shadow mode, secrets, wallets, pre-trade
  checks): [Running Live Strategies](../../operations/live-strategies.md).
- How the live process sends orders and handles order events:
  [Prod Strategy Architecture](../../architecture/prod-strategy-architecture.md).
- Each page follows the same order: orders, fills and fees, position and
  margin, startup and shutdown, failures and recovery, configuration, then
  implementation notes.

| Venue | Chain | Type |
| --- | --- | --- |
| [Kuru (KURU2)](kuru2.md) | Monad | Spot |
| [Perpl](perpl.md) | Monad | Perpetual |
| [HelloTrade](hellotrade.md) | Monad | Perpetual |
| [Crystal](crystal.md) | Monad | Spot |
| [Aftermath Perps (AFPERPS)](aftermath-perps.md) | Sui | Perpetual |
| [Travix](travix.md) | Off-chain | Perpetual |
| [Hyperliquid](hyperliquid.md) | Hyperliquid | Perpetual |
| [Lighter](lighter.md) | Lighter | Perpetual |
| [Kraken](kraken.md) | Off-chain | Spot |
| [OKX](okx.md) | Off-chain | Spot, perpetual |
| [Binance](binance.md) | Off-chain | Spot, perpetual |
| [Bybit](bybit.md) | Off-chain | Spot, perpetual |
| [Coinbase](coinbase.md) | Off-chain | Spot |
| [Uniswap v3 (UNIV3)](univ3.md) | Monad | Spot (CLMM) |
| [Uniswap v4 (UNIV4)](univ4.md) | Monad | Spot (CLMM) |

## Comparison

|  | Kuru2 | Perpl | HelloTrade | Crystal | Aftermath Perps | Travix | Hyperliquid | Lighter | Kraken | OKX | Binance | Bybit | Coinbase | Univ3 / Univ4 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Product | Spot | Perpetual | Perpetual (cross margin) | Spot | Perpetual (cross margin) | Perpetual (`cross` or `isolated`) | Perpetual, main dex (cross margin) | Perpetual (the account's margin mode) | Spot | Spot (`cash`) or linear perpetual (`cross`, `net_mode`) | Spot and USD-M perpetual (One-way mode) | Spot (`isLeverage: 0`) and linear perpetual (cross margin, one-way) | Spot | Spot CLMM (IOC swaps + single-sided LP range orders) |
| Order entry | Kuru Relay: signed intents over a websocket, one `kuru2-relay-<n>` thread and socket per trading key (`order_entry` `direct`: the strategy key sends its own transactions) | On chain, `perpl-oe` thread (shares `evm/live.rs` transport code with Crystal); `order_entry` `forwarded`: Perpl's API submits and pays gas | EIP-712 signed, websocket, `hellotrade-oe` thread | On chain, `crystal-oe` thread | On chain (Sui native Move PTBs over gRPC v2, `aftermath-perps-oe` thread; Post-Only, GTC, IOC, FOK live; Market in `calls.rs` only) | EIP-191 wallet-login Bearer JWT over REST + private WS (`v1_orders`, `v1_positions`), `travix-oe` thread | Signed L1 actions, websocket, `hyperliquid-oe` thread | Signed transactions (Schnorr, ECgFp5) over REST, one batch in flight, `lighter-oe` thread | Authenticated WS v2 (`ws-auth.kraken.com/v2`), REST v0 HMAC-SHA512 for token/recovery, `kraken-oe` thread | Private websocket (`batch-orders`, `batch-amend-orders`, `batch-cancel-orders`), `okx-oe` thread | HMAC-SHA256 or Ed25519 signed WebSocket API (+ USD-M listenKey user stream), `binance-oe` thread | Authenticated V5 Trade WS + Private WS (HMAC-SHA256), `bybit-oe` thread | CDP JWT (Ed25519 or ES256) over REST + `user` websocket, `coinbase-oe` thread | On chain via `MonteClmmExecutor`, `univ3-oe` / `univ4-oe` thread (`evm/live.rs`) |
| Secrets | Key + `RPC_URL` + `RECONCILE_RPC_URL` (no gas through Relay) | Key + `RPC_URL`; forwarded: API key + `RPC_URL`, no wallet key | Key only (no gas) | Key + `RPC_URL` | `STRATEGY_PRIVATE_KEY` (or `private_key_env`: Ed25519, ML-DSA-65, or Hybrid multisig via `pq_private_key_env`; both `ADMIN` & `ASSISTANT` caps) + `grpc_url` | EVM wallet private key (`private_key_env`, no gas) | Key only (no gas); an API wallet for `account_address` | API key's private key only (no gas) | API key (`KRAKEN_API_KEY`) + base64 API secret (`STRATEGY_PRIVATE_KEY`), no gas | API key, secret, and passphrase (`OKX_API_KEY`, `OKX_API_SECRET`, `OKX_API_PASSPHRASE`) | `BINANCE_API_KEY` + `BINANCE_API_SECRET` (HMAC or Ed25519 PEM, no gas) | `BYBIT_API_KEY` + `BYBIT_API_SECRET` (no gas) | CDP API key name + private key (no gas) | Key + `RPC_URL` |
| Funds | AccountCore deposit | Perpl account collateral | HelloTrade account | Deposits or wallet (`deposited_balances`) | Shared `Account<USDC>` collateral + SUI address balance for gas (`AddressBalanceGas`) | Account USDC collateral | Account perp balance | Account USDC collateral | Spot account balances | OKX trading account (base/quote for spot, settlement collateral for perp) | Spot wallet or USD-M Futures margin balance | Unified Trading Account (UTA) balances | Portfolio spot balances | Pre-funded `MonteClmmExecutor` contract balances (EOA holds gas MON only) |
| Gas limits | Relay pays; direct: packed 420,000 + 100,000 per order, IOC 600,000 | Place 450,000; change 400,000; cancel 300,000; IOC 1,500,000 | None | Limit/replace 350,000; cancel 250,000; IOC 600,000 | `max_gas_budget_mist` (default 25,000,000 MIST); `gas_price_mist` defaults to `epoch_RGP` | None | None | None | None | None | None | None | None | Swap 350,000; place 450,000; cancel 400,000; replace 650,000; cancelAll 200,000 + 300,000/order |
| Modify | Post-only Quoter only: one in-place `replaceBySlotPacked` | One `Change`, same order ID | None: rejected at startup | One `replaceOrder`, same cloid | Atomic PTB `cancel_orders` + `place_limit_order`; refused replace keeps parent | None: rejected at startup | One `batchModify` by cloid, the new order under its own cloid; supports pipelined modifies (can modify a modify still in flight) | None: rejected at startup | None: rejected at startup | In-place `batch-amend-orders` (`cxlOnFail: false`), same `ordId` and `clOrdId`; refused amend keeps parent | Spot: `order.cancelReplace` (`STOP_ON_FAILURE`); USD-M: `order.modify` (same order ID and cloid) | None: rejected at startup | None: rejected at startup | Atomic `v3ReplaceLimit` / `v4ReplaceLimit` (v4 nets deltas in one `unlock()`); refused replace keeps parent |
| Maker fills | `KURU2` live stream (must be in `feeds`) | Venue log polling | Execution reports | Venue log polling | Finalized Sui `CheckpointFeed` (`AftermathExecutedFeed` streaming coming soon) | `v1_orders` + `GET /api/v1/order/trades` | `userFills` | `account_all_trades` | `executions` channel (`trade`) | `orders` channel | Spot: `executionReport`; USD-M: `ORDER_TRADE_UPDATE` | `execution.<category>` | `user` channel (cumulative order deltas) | Pool `Swap` polling triggers auto-burn on full range crossing; fills reported on burn/collect receipt with LP fee rebate |
| Taker fills | Receipt, with fee share | One fill per maker, fee split by size | Execution reports | Receipt, applied in chain order by polling | Transaction events (`FilledMakerOrders` + `FilledTakerOrder`, pro-rata fee split) | `v1_orders` + `GET /api/v1/order/trades` | `userFills` | `account_all_trades` | `executions` channel (`trade`) | `orders` channel | Spot: `executionReport`; USD-M: `ORDER_TRADE_UPDATE` | `execution.<category>` | `user` channel (cumulative order deltas) | `SwapExecuted` receipt log, pre-fee price + positive `fee_quote` |
| Resting orders at startup | Cancelled (own market only) | Cancelled | Cancelled | Cancelled | Cancelled | Cancelled (own market; other market stops startup) | Cancelled | Cancelled | Cancelled | Cancelled (own instrument; other instrument stops startup) | Cancelled (own symbol only; refuses orders in other symbols) | Cancelled | Cancelled | Cancelled via `v3CancelAll` / `v4CancelAll` |
| Position at startup | Config | Account | Account | Config | Account (`/api/perpetuals/accounts/positions`) | Account (`GET /api/v1/position`) | Account | Account | Config (`target_base_quantity`) | Account (perps) or base balance less `target_base_quantity` (spot) | Spot: base balance less `target_base_quantity`; USD-M: account position | Account (linear) / config `target_base_quantity` (spot) | Config (`target_base_quantity`) | Executor base balance less `target_base_quantity` |
| `post_only` required | No | Yes | No | Yes | No | No | No | No | No | No | No | No | No | Yes |
| Shutdown cancels | A cancel per order (packed) | A cancel per order | One `cancelAll` for the instrument | A cancel per order | Batched `try_cancel_orders` by `u128` venue order ID | Per-order `DELETE /api/v1/order/{id}` + open-orders sweep | A cancel per order (one batch) | One `CancelAllOrders` for the market | A cancel per order by `cl_ord_id` (one batch) | Batched by `clOrdId` (`batch-cancel-orders`, chunks of 20) | Spot: `openOrders.cancelAll`; USD-M: `DELETE /fapi/v1/allOpenOrders` | One REST `cancel-all` for `(category, symbol)` | Batched `batch_cancel` by order ID | One `v3CancelAll` / `v4CancelAll` for the pool |
| Resting orders after a fatal error | Relay: cancelled by the shutdown sweep, after this run's last intent expires; direct: left resting until the next start | Cancelled by the worker; forwarded mode first waits, up to 30 s, for requests in flight to expire | `cancelAll` on the socket, else on a new session | Cancelled by the worker from the account's own transactions | Cancelled by the worker via `try_cancel_orders` (bounded by `order_ttl_ms`) | Per-order `DELETE /api/v1/order/{id}` + open-orders sweep over REST | Cancelled by the worker: `cancel-all` on the socket, then the account's open orders over REST | `CancelAllOrders` by the worker | Cancelled by the worker: `cancel_order` on the socket, then `OpenOrders` sweep over REST | Cancelled by the worker: `batch-cancel-orders` on the socket, then REST pending-orders sweep | REST cancel-all for the symbol by the worker | REST `cancel-all` by the worker | `batch_cancel` of open orders on the product over REST | Cancelled by the worker via `sweep_after_fatal` + `v3CancelAll` / `v4CancelAll` |
| Shutdown grace | 5 s | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (10) | `shutdown_grace_secs` (30) |
| Dead-man switch | None (relies on process liveness + alerting) | None | None | None | None (bounded by per-order `order_ttl_ms` + kill switch) | None | `scheduleCancel` (30 s, refreshed every 15 s) | None | None | `cancel-all-after` (30 s, refreshed every 15 s) | None | None | None | None |

Every venue takes optional `max_order_quantity` and
`max_order_quote_notional` order caps in `venue`. A strategy can trade several
venues at once; see [Several Venues](../../operations/live-strategies.md#several-venues).
