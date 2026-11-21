# Kuru Live (retired)

Nothing trades Kuru any more; use [Kuru2 Live](kuru2.md) instead. This page
describes the path as it was, since KURU2 shares most of it. See
[Live Venues](README.md) for the comparison with other venues.

- **Config**: `venue.type` `Kuru1` (older configs say `Kuru`, which still
  reads), trading `KURU1.*` instruments.
- **Optional `secrets.env` tuning**:
  - `KURU_CHAIN_ID`: read from the RPC (`eth_chainId`) when unset.
  - `KURU_GAS_LIMIT`: gas limit for a single submit or cancel (default
    375,000 and 315,000). Batches size their own limit and ignore it.
  - `KURU_RECEIPT_POLL_LIMIT`: most pending receipts polled per round
    (default 256).
- **Startup checks**: connects to the RPC and fetches the market's
  parameters. Does not cancel resting orders; see
  [Orders Resting At Startup](../live-strategies.md#orders-resting-at-startup).
- **Orders, fills, rejects**: the reference path in
  [Order Submission And Order Events](../../architecture/prod-strategy-architecture.md#order-submission-and-order-events).
