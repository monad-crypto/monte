# Shadow Live Strategies

Shadow live mode runs a strategy on live feed-publisher data without sending
real orders to a venue.

It uses the same runtime config, signal graph, actor logic, post-trade action
records, and `VenueEventLoop::process_live_packet` path as live trading. The
only execution difference is the Kuru client: shadow mode generates local
accepted/cancel-accepted/modify-accepted order events and never talks to Kuru.
It does not invent fills.

## Run

Start the feed publishers with live NATS enabled:

```sh
export MARKET_DATA_NATS_URL=nats://127.0.0.1:4222
```

Then run the bot on the same host:

```sh
target/release/algo_mm_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --prod-strategy-id 0 \
  --shadow-live \
  --nats-url nats://127.0.0.1:4222
```

If no `--subject` is supplied, `algo_mm_bot` derives subjects from
`strategy.feeds`. For the XAUT strategy this subscribes to:

```text
md.binance.xautusdtp.default
md.kuru.xaut0usdc.default
md.okx.xauusdtp.default
```

Pass `--subject` one or more times to override the derived subjects.

Live strategy modes load stopped by default. Pass `--start-running` only when
the strategy should load in `Normal` mode immediately.

## Smoke Test

Use `--max-messages 0` to validate config loading, post-trade sink opening,
strategy assembly, and NATS subject derivation without connecting to NATS:

```sh
target/release/algo_mm_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --shadow-live \
  --max-messages 0
```

For a finite live smoke test, pass a positive `--max-messages`. The process
prints a summary with packet counts, order requests, action records, fills, and
last event timestamps by instrument before exiting.

## Records

Shadow live writes action records to the configured `post_trade.jsonl_path`.
Because it never creates fills, fill records should remain empty unless a later
shadow execution model explicitly adds simulated fills.

## Strategy Log File

Both live modes write a strategy log file: every order action, fill, reject, and
runtime error, the same batches published on `strategy.<id>.log` for the
viewer. The viewer only holds what it saw live, so this file is the durable
copy.

By default it goes beside the post-trade output, one file per run:

```text
<dir of post_trade.jsonl_path>/strategy_log/<session_id>.jsonl
```

The session id is the one the status payload carries and the viewer shows when
it notes a restart, so a file lines up with a run without guesswork. The bot
prints the path at startup. Pass `--strategy-log-dir DIR` to put the files
elsewhere, or `--strategy-log-dir none` to write none.

Each line is one entry, tagged with the sequence of the batch it arrived in:

```json
{"sequence":2,"timestamp_ns":1792269268122029568,"kind":"cancel","client_order_id":"Strategy:test|Quoter:q|buy|1","instrument":"KURU.XAUT0USDC","side":"buy","price":3300.84,"quantity":0.05,"message":null,"transaction_hash":null}
```

A full telemetry queue drops a whole batch, from the file as well as the bus, so
a jump in `sequence` means entries are missing. The file is written by the
status-publisher thread and flushed after each batch, never by the trading loop:
a slow or full disk costs telemetry, not trading. A write that fails is reported
once and the run continues without the file.

## Kuru Live

Real Kuru execution uses the same market-data loop as shadow mode, but swaps in
the on-chain Kuru client. Keep each strategy's runtime config and secrets in a
dedicated host-local directory:

```text
/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/
  strategy.json
  runtime.json
  secrets.env
```

`strategy.json` is the behavior-only strategy definition shared by simulation
and prod. It contains Actors, Signals, feeds, PnL valuation, and PnL monitor
parameters. Its canonical JSON hash is the strategy identity to compare across
simulation and live runs.

`runtime.json` is the non-secret prod wrapper. It contains prod/runtime concerns
such as venue address, post-trade output paths, tick size, and live order
guardrails. It does not embed or point at `strategy.json`; pass the strategy file
to `algo_mm_bot` with `--strategy`.

`secrets.env` is host-local and should be owned by the strategy service user
with restrictive permissions, for example `0600`. It should contain the private
execution settings for that strategy:

```text
KURU_PRIVATE_KEY=...
KURU_RPC_URL=https://...
KURU_CHAIN_ID=...
```

### Kuru transaction sending

Each Kuru transaction is sent with one `eth_sendRawTransactionSync` call, which
returns the receipt. A send that gets no answer is resent once and falls back to
receipt polling; if no receipt arrives within 30 s the transaction is reported
unconfirmed and stops the strategy, so a dead RPC endpoint surfaces instead of
leaving every order pending. Any other send error, including a nonce error,
stops the strategy. Sends run concurrently, up to 256 at once, and a send
refused at that ceiling also stops the strategy; reaching it means sends have
stopped completing. Because sends are concurrent, transactions signed after the
rejected one can still land during shutdown; after such a stop, check the
account's resting orders on the book and cancel any the bot does not know about.

A rejected send leaves its nonce unused while later sends are already live at
higher nonces. The signer reuses that nonce for its next send rather than asking
the node: the node reports the unused nonce as next pending, so refetching would
hand out the live nonces a second time and one transaction of each colliding
pair would be dropped with no event. Only a nonce error, which means the chain
disagrees with the whole sequence, triggers a refetch; that path first waits for
in-flight sends to finish.

`rpc_submit_done_ts` is the receipt time. `chain_block_ts` and
`receipt_poll_start_ts` are set only for polled fallbacks.

When a strategy cycle replaces orders on one side, that side's cancels and
post-only limit orders go out as one `batchUpdate` transaction: the stale quote
is cancelled and its replacement placed atomically, for about 30% less gas than
separate transactions. If the batch reverts, for example because the
replacement would cross, its orders are rejected and that side's old quote stays
live. The strategy retries rolled-back cancels independently and holds new limit
quotes on that side until the old orders are canceled, filled, or expired. Batch
rollbacks do not increment the cancel-rejection shutdown counter; failed
standalone cancels still do. Cancel-only cycles, such as shutdown, are not batched.

On prod on 2026-09-23, at 6 actions per 0.5 s, this cut median action-to-event
latency from 1,910 ms (send, then poll) to 301 ms (measured with
`cargo run --release -p algo-mm-venues --example kuru_tx_latency`).

Run live mode with the strategy secret file explicitly:

```sh
target/release/algo_mm_bot \
  --config /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/runtime.json \
  --strategy /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/strategy.json \
  --secrets-env /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/secrets.env \
  --prod-strategy-id 0 \
  --kuru-live \
  --nats-url nats://127.0.0.1:4222
```

Like shadow mode, Kuru live starts with the strategy stopped unless
`--start-running` is passed.

Use `--max-messages 0` as a no-NATS assembly check. In Kuru live mode this still
loads the secret file, connects to RPC, and fetches Kuru market parameters, so it
is a useful credentials/config smoke test before sending orders.

## Crystal Order Entry

`algo_mm_venues::crystal::CrystalExecutionVenue` implements the existing
`ExecutionVenue` trait. It accepts standard submit, cancel, and modify requests.
It can be passed to `StrategyRunner::new(engine, venue, sink)`. The Kuru-specific
live runner and its JSON venue configuration do not select this adapter.

### Supported orders

- Post-only GTC limit orders through `limitOrder`.
- IOC orders through `marketOrder`, with a price limit and partial fills.
- Cancellation by Crystal client order ID through `cancelOrder`.
- Post-only replacement and size decrease through `replaceOrder`.

Non-post-only GTC orders are rejected. The adapter does not silently convert
them to a different order type. Native-token funding, token approvals, deposits,
forwarders, and gas-bounded orders are outside this interface. Use wrapped MON
for the MON/USDC market. Fund the account and approve the router for wallet
settlement, or fund its deposited balances for deposited-balance settlement.

Prices and quantities are checked before submission. Conversion uses decimal
integer arithmetic. Off-tick prices, excess precision, invalid sizes, and
unrepresentable bid collateral are rejected. Bid collateral is in quote units;
ask collateral is in base units. IOC buys use exact output and IOC sells use
exact input, so the request quantity is always in base units. IOC self-trade
prevention cancels the taker, preserving other resting orders.

### Construction

The RPC transport requires an explicit signing key and gas limits. It sends
EIP-1559 transactions to the router on Monad mainnet, chain ID 143. Construction
checks market parameters, token decimals, pending account transactions, and
existing client-ID orders. It does not submit transactions.

```rust
use algo_mm_core::InstrumentId;
use algo_mm_venues::crystal::{
    CrystalExecutionVenue, CrystalMarketParams, CrystalRpcConfig,
    DEFAULT_ROUTER, MON_USDC_MARKET,
};
use std::time::Duration;

let params = CrystalMarketParams {
    instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
    market_address: MON_USDC_MARKET.to_owned(),
    base_decimals: 18,
    quote_decimals: 6,
    scale_factor: 1_000_000_000_000_000_000_000,
    tick_size: 1,
    max_price: 1_000_000_000_000_000,
    min_size: 5_000_000,
    market_type: 1,
};
let config = CrystalRpcConfig {
    rpc_url: std::env::var("CRYSTAL_RPC_HTTP_URL")?,
    private_key_hex: std::env::var("CRYSTAL_PRIVATE_KEY")?,
    router_address: DEFAULT_ROUTER.to_owned(),
    confirmations: 10,
    gas_limit_cap: 1_000_000,
    max_fee_per_gas: std::env::var("CRYSTAL_MAX_FEE_PER_GAS_WEI")?.parse()?,
    max_priority_fee_per_gas:
        std::env::var("CRYSTAL_PRIORITY_FEE_PER_GAS_WEI")?.parse()?,
    pending_timeout: Duration::from_secs(120),
};
let venue = CrystalExecutionVenue::from_rpc(config, params, false)?;
// Supply this venue to StrategyRunner, or use the ExecutionVenue trait directly.
```

The gas limit is the RPC estimate plus 20%, bounded by `gas_limit_cap`.
`submit`, `modify`, and `cancel` perform blocking RPC calls. Poll the venue
regularly. For latency-sensitive applications, call it from a dedicated worker.

### Order state and fills

Use one transport and one market per dedicated account. Do not share the
account nonce or Crystal client IDs with another process. Startup rejects
existing client-ID orders and pending transactions; it does not restore them.

The adapter allocates Crystal client IDs 1–1023. It reuses an ID only after
confirmation of a terminal state and resolution of pending actions. Engine
client order IDs must remain unique. The venue order ID is the decimal Crystal
client ID. An IOC uses its transaction hash as its venue order ID.

Accepted responses come from confirmed transactions, not broadcast success.
The transport checks order and fill logs in block and transaction order,
including fills caused by other users. It starts after the startup head to
exclude fills from an earlier session. Polling processes up to 32 confirmed
blocks per call.

The decoder checks router, market, owner, event type, order side, price, size,
and remaining collateral. A receipt cannot accept an order based only on an
unrelated event. Reverted calls produce the corresponding rejection event.
An IOC emits acceptance, any aggregate fill, and expiry for an unfilled remainder.
Its reported price includes fees because `Trade` reports total transfers.

Maker fills use the resting order price and collateral consumed. Maker rebates
are negative quote fees; the order manager now accepts finite negative fees.
For bid fills, base-token proceeds above the nominal fill are recorded as a
quote-equivalent rebate at the fill price. This is the engine's quote-fee model;
it is not a wallet-balance ledger. Gas costs are not included in fill fees.

Crystal replacement can cancel the old order without resting a replacement,
for example if the new price crosses. The adapter emits expiry in this case.
It does not report the old order as live. A no-op cancel or replacement is not
reported as success without a matching event or an already confirmed terminal
state.

### Failure and restart

Once broadcast starts, a network error can leave submission uncertain. The
transport retains the locally computed transaction hash and reserves the nonce.
It blocks further submissions until confirmation and never automatically resends
the order at a different nonce. A timeout requires reconciliation.

`check_health` reports malformed events, RPC failures, late receipts, and chain
reorganizations. The strategy runner checks this status. Do not restart with
unresolved orders or transactions: first compare account state and receipts,
then close or otherwise reconcile orders. State recovery and automatic transaction
replacement are not implemented. The adapter is not yet verified for live trading.

### Verification

Unit tests cover decimal scaling, method selectors, option bits, post-only and
IOC encoding, confirmed acceptance, revert handling, maker fills and rebates,
partial IOC expiry, cancellation, replacement, malformed logs, nonce conflicts,
and uncertain broadcasts. RPC tests use a local mock server and a public test
key. No live orders were sent during implementation.

Read-only mainnet calls confirmed the IOC buy, IOC sell, and cancel interfaces.
The IOC calls returned zero input and output on the empty MON/USDC book. A
replacement call from an unregistered test address reverted. These checks do
not validate funded order placement or fills.

```sh
cargo test -p algo-mm-venues -p algo-mm-execution --lib
```

Run these tests in the target build environment before deployment.
Contract reference:
[Crystal-Contracts at 0c0ecd7](https://github.com/CrystalExch/Crystal-Contracts/tree/0c0ecd74f87e479a6b9087e5a434aa59092c38b4).
