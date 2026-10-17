# Crystal Order Entry

`algo_mm_venues::crystal::CrystalExecutionVenue` implements the existing
`ExecutionVenue` trait. It accepts standard submit, cancel, and modify requests.
It can be passed to `StrategyRunner::new(engine, venue, sink)`. The Kuru-specific
live runner and its JSON venue configuration do not select this adapter.

## Supported orders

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

## Construction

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

## Order state and fills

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

## Failure and restart

Once broadcast starts, a network error can leave submission uncertain. The
transport retains the locally computed transaction hash and reserves the nonce.
It blocks further submissions until confirmation and never automatically resends
the order at a different nonce. A timeout requires reconciliation.

`check_health` reports malformed events, RPC failures, late receipts, and chain
reorganizations. The strategy runner checks this status. Do not restart with
unresolved orders or transactions: first compare account state and receipts,
then close or otherwise reconcile orders. State recovery and automatic transaction
replacement are not implemented. The adapter is not yet verified for live trading.

## Verification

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
