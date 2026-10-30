# Quickstart: from a fresh checkout to a trading strategy

A newcomer's walkthrough: set up research locally and recording on a cloud
server, then fit a valuation and run it as a strategy. The example trades
`KURU.MONUSDC` with `COINBASE.MONUSD` as the reference instrument.

## What runs where

| Component | Usual location | Job |
| --- | --- | --- |
| Python research | Your local machine | Build signal sampling specs, orchestrate remote replay, fit models, and produce valuation and strategy JSON. |
| Rust recording | Prod | Record market data to disk. |
| Rust signal sampling and simulation | Prod | Replay recorded data into a sample table for fitting, or through a strategy simulation. |
| Postgres | Managed database | Segment index and hourly market stats. |
| Data Dashboard | Local machine or Vercel | Show coverage and statistics from Postgres. |
| Rust production strategy | Prod | Load JSON, subscribe to live market data, and submit orders. |
| LiveViewer | Prod, via an SSH tunnel | Live ladders, strategy status, and operator controls. |

Only the sample table comes back to your machine, not the archive.
Production runs the exported JSON; Python fitting need not stay running.

## 1. Check out the repo

```sh
git clone git@github.com:monad-exp/algo-trading.git
cd algo-trading
```

- You need Git, Rust 1.95 or newer, and Python 3.12. There is no Python
  lockfile; install:

  ```sh
  python3.12 -m venv .venv
  source .venv/bin/activate
  python -m pip install numpy pandas scipy scikit-learn matplotlib jupyter
  export PYTHONPATH="$PWD/src"
  ```

- The Data Dashboard also needs Node.js with `--env-file` support, and npm.

## 2. Prepare a recording server

- Use Debian/Ubuntu, sized for the instruments you will record, located near
  the data and execution endpoints you need.
- Select your SSH public key when creating the server (create one with
  `ssh-keygen -t ed25519` if needed).
- Add an SSH alias `prod` (server IP, login user, key) to your local SSH config
  and test it:

  ```sh
  ssh prod 'hostname'
  ```

- If you use a separate data volume, mount it persistently at `/data` and
  confirm `/data/market_data` is on it.

## 3. Open the repo in your AI tool

Open the local checkout in your AI coding tool and confirm its terminal can use
the same SSH connection; access from your own terminal alone is not enough.

> Run `ssh prod 'hostname'` to verify access. Read `AGENTS.md` and the deployment
> docs. Set up this repository at `/srv/algo-mm` on prod. Install the required
> Rust toolchain and build dependencies there. Set up local Python research
> dependencies. Use the repo's host deployment helpers where possible.

See [Deployment](operations/deployment.md) for host and service setup.

## 4. Create a Postgres database

- Segments live on the server's disk. Postgres holds the segment index
  (instrument, time range, and storage status of each segment) and the hourly
  market stats; the Data Dashboard reads it.
- Create one database (Neon or any Postgres) for the segment index and the
  dashboard, and copy its connection URL.

## 5. Configure `.env`

```sh
cp -n .env.example .env
```

Set these values, replacing the placeholders:

```dotenv
# Local dashboard:
DATABASE_URL=postgresql://user:password@host/db?sslmode=require

# Segment index and hourly stats services: use the SAME database URL.
MARKET_DATA_SEGMENTS_DATABASE_URL=postgresql://user:password@host/db?sslmode=require
MARKET_STATS_DATABASE_URL=postgresql://user:password@host/db?sslmode=require

# Paths on prod, used when Rust runs there:
MARKET_DATA_ROOT=/data/market_data
SIGNAL_SAMPLING_ROOT=/data/samples

# Required for the on-chain markets in this example:
RPC_URL=https://your-monad-rpc-endpoint
RPC_WEBSOCKET_URL=wss://your-monad-websocket-endpoint
```

- Local `.env` values do not reach remote systemd services: ask your AI to
  install the service values in `/etc/algo-mm/algo-mm.env` on prod.
- `CLICKHOUSE_URL` is needed only for backfills from that historical source.
- Add venue API credentials when a recorded or execution venue requires them.
- Object-storage credentials are needed only if you enable uploads.
- Keep secrets out of Git.

## 6. Record market data

Record both the instrument you want to trade and the model's reference
instruments:

> Set up persistent market-data recording on prod for KURU.MONUSDC and
> COINBASE.MONUSD. Use the venue configs under `crates/market_data/config`.
> Write recordings to `/data/market_data`. Configure the segment spool and the
> Postgres ingestion timer, including the segment index tables. Verify that
> finalized segments appear on disk and that their time ranges appear in
> Postgres. Show me the service names and how to read their logs.

- Start from `deploy/production-services.json.example` and select the
  recorders you need; see [Deployment](operations/deployment.md).
- A running recorder is not enough: verify the segment index advances.
  Coverage appears only after segments are finalized and the ingestion job
  runs; upload to object storage is a separate job.

## 7. Open the Data Dashboard

```sh
cd data-dashboard
npm ci
npm run dev
```

- Open [http://127.0.0.1:8789](http://127.0.0.1:8789); Ctrl-C stops it.
- Select venues, instrument families, and UTC dates, and confirm overlapping
  coverage for every model input.
- For a persistent dashboard, import the repo into Vercel with Root Directory
  `data-dashboard` and the same `DATABASE_URL`, then deploy. See
  [the dashboard setup](../data-dashboard/README.md).

## 8. Fit a model and test on other dates

Once you have a few hours of overlapping coverage, start a first fit. Pick a
reference instrument for the same underlying asset: to trade `KURU.MONUSDC`,
predict `COINBASE.MONUSD`.

> Fit a valuation for a strategy that trades KURU.MONUSDC.
>
> - Choose reasonable training, validation, and test date splits.
> - Use COINBASE.MONUSD as the prediction target.
> - Build reasonable signal sets from these reference instruments:
>   BYBIT.MONUSDT, OKX.MONUSDT, BINANCE.MONUSDTP, and OKX.MONUSDTP.
> - Sample on trades in all of the reference instruments.
> - Use time lookaheads of 1s, 2s, 4s, and 8s, and BBO quantity-change
>   lookaheads of 16, 32, and 64 changes.
> - Fit with NNLS.
> - Run a strategy simulation of KURU.MONUSDC on the test dates with a
>   reasonable quoting configuration: start from a 4 bps baseline edge and
>   choose reasonable values for the other parameters.
> - Report PnL, fills, inventory, and drawdown, and compare against a simple
>   midpoint valuation.

- Select models and parameters on the validation dates; keep the test dates
  out of both.
- A few hours tests the workflow, not model quality; record more for
  separate training, validation, and test dates.
- See [Fitting a Model](core-workflow/fitting-a-model.md) and
  [Build a Strategy](core-workflow/build-a-strategy.md).

## 9. Put the valuation into a production strategy

The fitted valuation becomes the pricing signal for the traded instrument; the
prediction target and the execution instrument can differ.

> Build a strategy JSON that uses this fitted valuation to quote KURU.MONUSDC.
> Carry over the tested quoting and risk parameters. Configure all required
> live feeds and the execution account on prod. Validate the runtime and
> strategy JSON files, then run in shadow mode and inspect the output. Use the
> deployment workflow to enable live execution when I ask to start trading.

- Commands and services: [Running Live Strategies](operations/live-strategies.md)
  and [Deployment](operations/deployment.md).
- Keeping each prod strategy's configs and history in a team repo:
  [Tracking Production Strategies](operations/strategy-repo.md).

## 10. Watch the strategy in LiveViewer

LiveViewer shows live ladders, each strategy's status and logs, and operator
controls. Use it to check the shadow run before enabling live execution.

> Enable the LiveViewer service on prod in the deployment config, install it,
> and confirm its health check passes.

- It binds to `127.0.0.1:8787` on prod. Do not expose that port publicly;
  forward it instead:

  ```sh
  ssh -N -L 8787:127.0.0.1:8787 prod
  ```

- Open [http://127.0.0.1:8787](http://127.0.0.1:8787), add ladders for
  `KURU.MONUSDC` and `COINBASE.MONUSD`, and find your strategy in the strategy
  table. See [LiveViewer](core-workflow/live-viewer.md).
