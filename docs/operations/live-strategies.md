# Running Live Strategies

- **Run shadow mode first.** It runs the same config, Signals, Actors, and
  live packet path as live mode, but a local client acknowledges every order:
  nothing reaches the venue, and no fills are invented.
- **A strategy loads in `Stopped` by default** and sends nothing until an
  operator sets a mode, unless started with `--initial-strategy-mode normal`.
  Check it in LiveViewer, then set `Normal`.
- **One wallet per strategy.** Startup locks the signer address (KURU2 also
  locks its account), so a second strategy with the same key refuses to
  start.
- **Check before trading:** `--dry-run` builds the strategy offline, and
  `--live --max-messages 0` runs the venue's startup checks without sending an
  order.
- **Startup cleans up and reads the account.** On KURU2, Crystal, Perpl,
  HelloTrade, Hyperliquid, and Lighter it cancels orders left resting in its market,
  then starts from
  the account's position. It refuses to start on a pending transaction, an
  order in another market (KURU2 checks only its own), or a failed position
  read.
- **Every ack, fill, and reject is written to a per-run strategy log file,**
  the durable copy of what LiveViewer shows.

Per-venue setup: [Live Venues](live-venues/README.md). How the live process
works: [Prod Strategy Architecture](../architecture/prod-strategy-architecture.md).

## Contents

- [Modes](#modes)
- [Shadow Mode](#shadow-mode)
  - [Run](#run)
  - [Smoke Test](#smoke-test)
  - [Records](#records)
- [Live Mode](#live-mode)
  - [Strategy Directory](#strategy-directory)
  - [Secrets](#secrets)
  - [One Wallet Per Strategy](#one-wallet-per-strategy)
  - [Several Venues](#several-venues)
  - [Check Before Trading](#check-before-trading)
  - [Orders Resting At Startup](#orders-resting-at-startup)
  - [Position At Startup](#position-at-startup)
- [Proposed Blocks](#proposed-blocks)
- [Venues](#venues)
- [Busy Polling And CPU Pinning](#busy-polling-and-cpu-pinning)
- [Output Files](#output-files)
- [Strategy Log File](#strategy-log-file)

## Modes

| Mode | Flag | Orders |
| --- | --- | --- |
| Shadow | `--shadow-live` | Never sent. A local client acknowledges them. |
| Live | `--live` | Signed and sent to the venue `runtime.json` names: on chain, over HelloTrade's or Hyperliquid's websocket, or over Lighter's REST API. |

- Both modes share the runtime config, signal graph, actor logic, post-trade
  action records, and `VenueEventLoop::process_live_packet` path; only the
  execution client differs.
- Both load in `Stopped` unless `--initial-strategy-mode normal` is passed.
- There is no per-venue flag: `--live` reads each venue's `type` from
  `runtime.json`
  (`Kuru2`, `Crystal`, `Perpl`, `HelloTrade`, `Hyperliquid`, or `Lighter`). A
  config
  for the retired
  KURU1 (`Kuru1`, or the older `Kuru`) is refused.

## Shadow Mode

Runs a strategy on the live stream without sending real orders. Run it before
enabling real execution for a strategy config.

- The client generates local accepted and cancel-accepted events, and
  acknowledges a modify as the old order's cancel and the new order's accept.
- It never talks to the venue and does not invent fills.

### Run

Start the recorders with live NATS enabled
(`MARKET_DATA_NATS_URL=nats://127.0.0.1:4222`), then on the same host:

```sh
target/release/algo_mm_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --prod-strategy-id 0 \
  --shadow-live \
  --nats-url nats://127.0.0.1:4222
```

Subjects are derived from `strategy.feeds`; pass `--subject` one or more times
to override. For example, feeds on `BINANCE.XAUTUSDTP`, `KURU2.XAUT0USDC`, and
`OKX.XAUUSDTP` derive:

```text
md.binance.xautusdtp.default
md.kuru2.xaut0usdc.default
md.okx.xauusdtp.default
```

Overriding subjects must give each feed exactly one channel, matched by
exactly one subject, or the strategy process refuses to start. An on-chain venue publishes
both `default` and `proposed`, so `md.>` or `md.kuru2.*.*` would deliver a
KURU2 feed twice; name the channel instead, as in `md.kuru2.*.default`. NATS
also delivers a message once per subject it matches, so overlapping subjects
such as `md.okx.>` with `md.*.*.default` deliver an OKX feed twice.

### Smoke Test

- `--max-messages 0` validates config loading, post-trade sink opening,
  strategy assembly, and subject derivation without connecting to NATS:

  ```sh
  target/release/algo_mm_bot \
    --config /path/to/runtime.json \
    --strategy /path/to/strategy.json \
    --shadow-live \
    --max-messages 0
  ```

- A positive `--max-messages` runs a finite live test, then prints packet
  counts, order requests, action records, fills, and last event timestamps by
  instrument.

### Records

Action records go to the run's
[output files](#output-files). Fill records stay empty, since shadow mode
creates no fills.

## Live Mode

Every venue runs on one live loop (live stream, control and status, post-trade
records, reject policies, graceful shutdown); see
[Prod Strategy Architecture](../architecture/prod-strategy-architecture.md).
[Live Venues](live-venues/README.md) covers only what differs.

### Strategy Directory

Keep each strategy's files in a dedicated host-local directory:

```text
/data/runtime/kuru2_xaut0usdc/qty_0p002_edge_2bps/
  strategy.json
  runtime.json
  secrets.env
```

- What each file holds:
  [Artifacts](../architecture/prod-strategy-architecture.md#artifacts).
  Compare `strategy.json` hashes across simulation and live runs.
- `runtime.json` does not embed or point at `strategy.json`; pass it with
  `--strategy`.
- `secrets.env` is owned by the service user and `0600`; the configs are
  `0640`, so operators in the service group can review them. Owners, modes,
  and the systemd unit: [Users And Permissions](users-and-permissions.md).
- Version-control `strategy.json` and `runtime.json`, never `secrets.env`, in a
  team repo; see [Tracking Production Strategies](strategy-repo.md).

### Secrets

`--secrets-env` loads `secrets.env` over the process environment. Names are
the same on every venue:

| Variable | Venues | Required | When unset |
| --- | --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | All | Yes, or each venue's `private_key_env` | |
| `RPC_URL` | Kuru2, Crystal, Perpl | Yes | |
| `MAX_FEE_PER_GAS_WEI` | Kuru2, Crystal, Perpl | No | Network gas price |
| `MAX_PRIORITY_FEE_PER_GAS_WEI` | Kuru2, Crystal, Perpl | No | Network gas price |

- An on-chain strategy needs only `STRATEGY_PRIVATE_KEY` and `RPC_URL`; a
  HelloTrade, Hyperliquid, or Lighter strategy only the key (on Lighter, the
  API key's private key).
- Fees: Monad charges `gas_limit * min(max_fee, base_fee + priority_fee)`.
  - Neither set: pay the network gas price (`eth_gasPrice`, refreshed every
    second).
  - `MAX_FEE_PER_GAS_WEI` alone: pay the network price, capped.
  - Both set: fixed fees. Startup rejects a priority fee above the max fee.
- Old venue-prefixed names (`KURU_RPC_URL`, `CRYSTAL_RPC_URL`,
  `KURU_MAX_FEE_PER_GAS_WEI`, `CRYSTAL_MAX_PRIORITY_FEE_PER_GAS_WEI`, and so on)
  are still read, with a warning to rename. Both names set to different values
  is a startup error.
- Optional venue tuning variables are listed per venue below.
- A venue that sets `private_key_env` reads its key from that variable instead
  of `STRATEGY_PRIVATE_KEY`; see [Several Venues](#several-venues) for which
  venues may share a key.

### One Wallet Per Strategy

- Every strategy trades with its own wallet; `STRATEGY_PRIVATE_KEY` has no
  fallback to a shared key.
- Why: two strategies on one wallet race for nonces and net their positions
  into one balance, so neither knows what it holds.
- Live startup takes an exclusive lock on the signer address under
  `/run/lock/algo-mm-wallets` (override with `ALGO_MM_WALLET_LOCK_DIR`). A
  second strategy with the same key, or a startup check run while that
  wallet's strategy is live, refuses to start and names the holder.
- KURU2 trades an AccountCore account that keys other than the signer can be
  granted, so it also locks the account. Through Kuru Relay, a strategy's key
  and its funds are separate; see [Kuru2 Live](live-venues/kuru2.md).
- A strategy trading several venues has one wallet per venue; see
  [Several Venues](#several-venues).

### Several Venues

One strategy can trade several venues, one per instrument its actors trade,
for example a KURU2 Quoter and a Perpl Quoter sharing a
[global position projector](../concepts/actors/global-position.md).
`runtime.json` lists them under `venues` instead of `venue`:

```json
{
  "strategy_id": "Strategy:kuru2_perpl_btc",
  "venues": [
    {"type": "Kuru2", "instrument": "KURU2.CBBTCUSDC", "tick_size": 0.1,
     "market_address": "0x...", "account_id": 12,
     "target_base_quantity": 0.002},
    {"type": "Perpl", "instrument": "PERPL.BTCAUSDP", "tick_size": 0.1,
     "leverage": 10}
  ]
}
```

KURU2 goes through Relay here, so both venues sign with
`STRATEGY_PRIVATE_KEY`: the key is the KURU2 account's trading key and owns
the Perpl account.

- **Venues share a key only where their nonces cannot collide.** A venue
  that sends its own transactions (Perpl, Crystal, KURU2 `direct`) numbers
  them from the key's account nonce, so two such venues on one key would take
  each other's nonces, which stops Perpl. KURU2 through Relay only signs
  intents, on their own nonce, and never moves the account nonce, so it may
  share a key with one of them; two Relay venues on one key would interleave
  intent nonces. HelloTrade, Hyperliquid, and Lighter share their key with
  nothing.
  Validation applies this to `private_key_env` names (unset is
  `STRATEGY_PRIVATE_KEY`), and startup applies it to the keys they hold
  before any venue claims a wallet. Put every key in the strategy's one
  `secrets.env`.
- **Startup goes venue by venue, in list order:** each runs its own checks,
  claims its wallet, cancels what its account rests, and reads its starting
  position before the next starts. The strategy is built from all the
  positions, so a failure partway leaves no orders resting.
- **Every actor's instrument is exactly one venue's,** and every venue is
  traded. Each actor is checked against its own venue's rules (post-only on
  Crystal and Perpl, `modify` support).
- **The strategy is one unit of risk.** A fatal error on either venue, an
  invalid feed, the reject policies, and the drawdown limits stop or pause
  every venue, since they share a position.
- **Shutdown drains every venue it can.** Each venue's cancels go out as their
  own batch. A venue that has already failed is set aside rather than holding
  up the others; the shutdown then fails, naming it
  (`failed_venues=[perpl(...)]`), and its orders stay resting until the next
  start cancels them. Graceful shutdown waits as long as the slowest venue's
  grace.
- **Status carries every wallet** (`wallets`, in list order, each with its
  instrument); `wallet` stays the first venue's for older viewers.
- `--live --max-messages 0` runs every venue's startup, including its startup
  cancels.

### Check Before Trading

1. Offline: builds the strategy, without secrets, network, or output files.

   ```sh
   algo_mm_bot --config runtime.json --strategy strategy.json --dry-run
   ```

   This also rejects any strategy key the config does not take, naming it:
   a misspelt limit such as `max_short_postion` fails here instead of
   trading with no short limit.

2. Against the venue: loads secrets, opens the run's
   [output files](#output-files), takes the wallet lock, and runs the
   venue's startup checks (see [Live Venues](live-venues/README.md)), without sending an order or
   connecting to NATS.

   ```sh
   algo_mm_bot --config runtime.json --strategy strategy.json \
     --secrets-env secrets.env --live --max-messages 0
   ```

3. Run live:

   ```sh
   target/release/algo_mm_bot \
     --config /data/runtime/kuru2_xaut0usdc/qty_0p002_edge_2bps/runtime.json \
     --strategy /data/runtime/kuru2_xaut0usdc/qty_0p002_edge_2bps/strategy.json \
     --secrets-env /data/runtime/kuru2_xaut0usdc/qty_0p002_edge_2bps/secrets.env \
     --prod-strategy-id 0 \
     --live \
     --nats-url nats://127.0.0.1:4222
   ```

4. It loads `Stopped`; check it in LiveViewer, then set `Normal`.

### Orders Resting At Startup

A run that stops without its cancels landing (say, a fatal venue error while
the RPC is down) leaves orders on the book. Before a KURU2, Crystal, Perpl,
HelloTrade, Hyperliquid, or Lighter strategy trades, startup:

- cancels every order its account rests in the strategy's market;
- reads the account again and refuses to start unless it is empty;
- repeats up to three rounds, a second apart, since a cancel can miss an order
  a fill changed meanwhile; orders that keep coming back stop startup;
- logs what it cancelled:

  ```text
  KURU2: cancelling 2 orders resting at startup: [OccupiedSlot { slot: 4, order_id: 700001 }, ...]
  KURU2: no orders rest after 2 startup cancels
  ```

It refuses without cancelling anything, for an operator to look at, when it
finds:

- **an order in another market**: one wallet trades one strategy, so this
  means the wallet is shared or misconfigured. KURU2 reads only its own market,
  so it does not catch this;
- **a pending transaction**: one the earlier run sent can land after the
  cancels have looked, placing an order nothing knows of. Reconcile it first.

A graceful shutdown cancels every open order. Where the venue has a
cancel-all (`cancel_all` in `crates/core/src/venue_capabilities.rs`, today only
HelloTrade), it sends that once per instrument instead of a cancel per order,
so it also takes an order the strategy does not know of. Each order still ends
with its own report.

KURU2 through Relay also sweeps at graceful shutdown, after the strategy's own
cancels: it stops signing, waits until no intent of the run can still land,
and cancels whatever the account rests, so an order whose Relay reply was lost
does not outlive the run (see [Kuru Relay order entry](../architecture/kuru-relay.md)). A lost
reply no longer ends the run by itself: the key waits out the intent's
deadline and reads from the chain whether it ran. Only a reply the chain
cannot settle is fatal.

Kuru (the first protocol) never gained this, and is retired. The policy is in
`crates/venues/src/resting_at_startup.rs`; each venue supplies only how to
read and cancel its resting orders.

### Position At Startup

A strategy counts position from its own fills, so a restart alone would quote
as if flat. Once its resting orders are cancelled, startup reads the account
and starts from it; with nothing resting, no fill can move it between the read
and the first quote. The Quoter's position limits and skew act on it, and PnL
counts it as the starting position.

- Perps (Perpl, HelloTrade, Hyperliquid, Lighter): the account's position in
  the instrument.
- With several venues, each venue's account gives its own instrument's
  position.
- Spot (KURU2, Crystal): the account's base balance minus the venue's
  `target_base_quantity` in `runtime.json`, the base balance it holds when
  flat.
  - A fill moves the base balance by exactly its size, so a restart resumes
    the inventory the last run left. Quote deposits and price moves do not
    move it.
  - A base deposit or withdrawal does: change `target_base_quantity` by the
    same amount in the same change.
  - Required: a spot strategy without it does not start live. To start flat
    on the current balances, set it to the account's base balance.
  - The balance counts funds reserved by resting orders (KURU2) or locked in
    them (Crystal deposits); after the startup cancels there are none.
- The read is the one the dashboard's wallet balances use (HelloTrade's
  `account_summary`, Hyperliquid's `clearinghouseState`, Lighter's `account`,
  Perpl's
  `getPosition`, KURU2 AccountCore balances,
  Crystal deposited or wallet balances). The log shows it:

  ```text
  WETH: base balance 0.046 less target_base_quantity 0.04
  KURU2.WETHUSDC: starting from the account's position 0.006
  ```

- A failed read stops startup.
- The strategy config no longer sets a starting position: `starting_position`
  and `starting_positions` still load at `0`, with a warning to delete them.
- Code: `crates/runtime/src/venue_position.rs`.

## Proposed Blocks

On-chain feeds (KURU2, Crystal, Perpl, Drake) follow finalized blocks unless
`runtime.json` says otherwise:

```json
"onchain_blocks": "proposed"
```

- **Their feeds then subscribe to the proposed channel**, about 0.55 s
  sooner. Off-chain feeds are unaffected. The default is `"finalized"`.
- **The cost is an abandoned proposal**, about once every 2.4 days on
  mainnet: the strategy has already seen its trades, and its book until the
  recorder's resync re-seeds the feed (see
  [Proposed Channel](../reference/market-data-spec/onchain-engine.md#proposed-channel)).
- **Simulation still replays finalized blocks** at their finalized receive
  times, so a strategy on proposed blocks sees data sooner live than it did
  in simulation.
- **It takes a restart** to change, like the rest of `runtime.json`.

## Venues

Each venue differs in order entry, funding, startup checks, modify support,
and how fills arrive. See [Live Venues](live-venues/README.md) for the comparison
table and each venue's setup.

## Busy Polling And CPU Pinning

Off by default. Both modes take two flags that trade a core for latency:

- `--busy-poll`: the loop waits for market data by spinning on the NATS
  socket instead of sleeping in the kernel, so it sees a packet as soon as it
  lands and runs it on a warm cache. It uses a whole core all the time, even
  while the feed is quiet.
- `--pin-cpu N`: pins the loop's thread to CPU `N` once startup is done.
  Threads started before it (the venue's sender and receipt threads, control,
  status, post-trade) keep their CPUs, so they do not compete with the loop.
- Use them together. Busy polling without a pin lets the scheduler move the
  spinning thread; a pin without busy polling still sleeps between packets.
- The core should belong to the loop alone. A pin keeps the loop on its core
  but not other processes off it; for that, keep the rest of the host off the
  core, for example with `isolcpus=N` on the kernel command line, or with
  `systemctl set-property system.slice AllowedCPUs=...` (and the same for
  `user.slice` and `init.scope`) to exclude it without a reboot.
- Every strategy unit already runs at a high CPU weight, which puts it ahead
  of recorders and builds when the host runs short of CPU but does not keep
  them off its core; see
  [CPU weights](deployment.md#cpu-weights).
- Compare with the status line's timings
  ([Envelope Timing](../architecture/prod-strategy-architecture.md#envelope-timing)):
  the `delivery_*` fields show the wake-up, the `envelope_*` fields the
  turnaround.

## Output Files

Shadow and live runs write all their files to one directory, one set per run:

```text
<output dir>/<session_id>-post_trade.jsonl    action and fill records
<output dir>/<session_id>-actions.csv         actions, as CSV
<output dir>/<session_id>-responses.csv       acks, rejects, and fills, as CSV
<output dir>/<session_id>-strategy_log.jsonl  the strategy log, below
```

- The output dir is `--output-dir DIR`, by default
  `/data/post_trade/<strategy name>`. The strategy name is the runtime
  config's `strategy_id` without `Strategy:`, as the viewer's grid shows it:
  `Strategy:kuru2_monusdc` writes to `/data/post_trade/kuru2_monusdc/`.
- The session id is the one in the status payload, which the viewer shows when
  it notes a restart, so the files line up with a run. It reads
  `<strategy name>-<UTC start>-<pid>`, such as
  `kuru2_monusdc-20261123T153012Z-4242`, so a run's files sit together and
  sort by start time. A restart never writes into the last run's files.
- The strategy process prints the output dir and session id at startup. A dry run writes
  nothing.
- The files are readable by the strategy process's user group, and the output dir by its
  group too (group read, plus traverse on the dir), even under a unit's
  private `UMask=0077`, so operators in that group can analyze a run without
  sudo. The strategy process only adds these bits; it never removes any. If it cannot add
  them, it prints a warning and keeps trading.

## Strategy Log File

Both modes write every venue ack, fill, reject, and runtime error to the run's
`<session_id>-strategy_log.jsonl`: the same batches published on
`strategy.<id>.log` for the viewer. The viewer holds only what it saw live, so
this file is the durable copy.

- Each line is one entry, tagged with the sequence of its batch:

  ```json
  {"sequence":2,"timestamp_ns":1792269268122029568,"kind":"cancel_ack","internal_order_id":"Strategy:test|Quoter:q|buy|1","instrument":"KURU2.XAUT0USDC","side":"buy","price":3300.84,"quantity":0.05,"message":null,"transaction_hash":"0x5d0c...e41a"}
  ```

- `kind` is `ack`, `cancel_ack`, `modify_ack`, `fill`, `reject`,
  `cancel_reject`, `modify_reject`, `error`, `warn`, or `info`. Acks are
  logged when the venue answers, with the carrying transaction where there is
  one. A modify logs once, as the new order's `modify_ack` or `modify_reject`.
- A reject (`reject`, `cancel_reject`, `modify_reject`) also carries
  `reject_reason`, a stable code for why, such as `order_already_filled`,
  `replaced_order_gone`, `post_only_would_cross`, or `reverted`
  (`RejectReason::code`). `message` keeps the venue's own text. Other entries
  have no `reject_reason`.
- Every strategy mode change is logged with its cause, as
  `strategy mode <from> -> <to>: <reason>`, and printed to the journal. The
  cause is the startup mode, a control command, invalid or valid again PnL
  marks, a drawdown threshold, the submit reject policy (with its reject
  count, actor, instrument, window, and last reason), or shutdown. A change to
  `Stopped` is an `error`; any other is `info`.
- A full telemetry queue drops a whole batch, from the file as well as the
  bus, so a jump in `sequence` means missing entries.
- The status-publisher thread writes and flushes the file after each batch,
  never the trading loop: a slow or full disk costs telemetry, not trading. A
  failed write is reported once and the run continues without the file.
