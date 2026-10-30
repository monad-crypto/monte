# Quickstart: from a fresh checkout to a trading strategy

This guide uses your local machine for Python research and a cloud server for
Rust data recording, replay, and production trading. The example trades
`KURU.MONUSDC` and uses `COINBASE.MONUSD` as a reference market.

## 1. Check out the repo

On your local machine:

```sh
git clone git@github.com:monad-exp/algo-trading.git
cd algo-trading
```

You need repository access, Git, Python, and Rust.
The workspace declares Rust 1.95 as its minimum version in `Cargo.toml`.
Use Python 3.12 for the research examples.
The dashboard also needs Node.js with `--env-file` support and npm.

Create a Python environment from the repository root:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install numpy pandas scipy scikit-learn matplotlib jupyter
export PYTHONPATH="$PWD/src"
```

These packages support the research workflow.
The repository does not provide a pinned Python dependency lockfile.

## 2. Prepare a recording server

Use a server with enough CPU, memory, and disk for the selected feeds.
The host installer targets Debian/Ubuntu.
Choose the location based on latency to the required data and execution endpoints.
Check current provider prices before ordering storage or compute.

Use a separate data volume when archive growth requires it.

Select your SSH public key when creating the server. If you do not have a key,
create one locally with `ssh-keygen -t ed25519`, then add its public key to
the server provider. Keep the private key on your local machine.

Add an SSH alias named `prod` to your local SSH configuration, with the server
IP, login user, and key. Test it:

```sh
ssh prod 'hostname'
```

Mount the data volume at `/data`.
Make the mount persist across restarts.
Confirm that `/data/market_data` uses the intended disk.

## 3. Open the repo in your AI tool

Open the local checkout in your preferred AI coding tool. Make sure its terminal
can use the same SSH connection:

> Run `ssh prod 'hostname'` to verify access. Read `AGENTS.md` and the deployment
> docs. Set up this repository at `/srv/algo-mm` on prod. Install the required
> Rust toolchain and build dependencies there. Set up local Python research
> dependencies. Use the repo's host deployment helpers where possible.

The AI must test SSH from its own terminal; access from your terminal alone is
not enough. See [Deployment](operations/deployment.md) for the host and service
setup.

## 4. Create a Postgres database

Recorded files live on the server's disk. Postgres stores the segment index:
which instrument each file contains, its time range, and its storage status.
The dashboard reads that index.

Create a Postgres database and copy its connection URL.
The dashboard supports a Neon connection through `DATABASE_URL`.
Choose database capacity from the expected index size and query load.

Use the same database for the segment index and dashboard. You can also host
Postgres elsewhere.

## 5. Configure `.env`

Create the local file if it does not already exist:

```sh
cp -n .env.example .env
```

Set the following values. Replace the placeholders with your own endpoints and
connection URL:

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

Ask your AI to install the service values in `/etc/algo-mm/algo-mm.env` on prod.
Local `.env` values do not automatically reach remote systemd services. Use
local output paths when Python writes files on your own machine.

`CLICKHOUSE_URL` is needed only for backfills that use that historical source.
Add exchange-specific API credentials when a selected feed or execution venue
requires them. Object-storage credentials are needed if you enable recording
uploads; the dashboard itself needs only `DATABASE_URL`. Keep secrets out of Git.

## 6. Ask your AI to record market data

Record both the market you want to trade and the markets used by the model:

> Set up persistent market-data recording on prod for KURU.MONUSDC and
> COINBASE.MONUSD. Use the venue configs under `crates/market_data/config`.
> Write recordings to `/data/market_data`. Configure the segment spool and the
> Postgres ingestion timer, including the metadata tables. Verify that finalized
> files appear on disk and that their time ranges appear in Postgres. Show me
> the service names and how to read their logs.

Start from `deploy/production-services.json.example`, and select the recording
services you need. The [deployment guide](operations/deployment.md) explains
service generation and the separate ingestion and upload jobs.

A running recorder alone is not enough: verify that the database index advances.
Coverage appears after files are finalized and the ingestion job runs. Uploads
to object storage are separate from registration of local files in Postgres.

## 7. Open the Data Dashboard

On your local machine, from the repo root:

```sh
cd data-dashboard
npm ci
npm run dev
```

Open [http://127.0.0.1:8789](http://127.0.0.1:8789). Select the exchanges, instrument
families, and UTC dates you want to inspect. Confirm overlapping coverage for
all model inputs. The dashboard queries Postgres directly; local copies of the
recorded files are not needed. Use Ctrl-C to stop the server.

For a persistent dashboard, import the repo into Vercel, set the Root Directory
to `data-dashboard`, and set `DATABASE_URL` to the same database URL. Deploy the
project. See [the dashboard setup](../data-dashboard/README.md) for details.

## 8. Fit a model and test on other dates

After you have a few hours of overlapping coverage, start a first fit. Choose a
reference instrument for the same underlying asset. For example, to trade
`KURU.MONUSDC`, it can be reasonable to predict `COINBASE.MONUSD`. Both represent
MON, but their quote currencies and venue price differences still need to be
handled by the valuation.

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

Use the validation dates for model and parameter selection, and keep the test
dates out of both. Collect more data if the available hours do not cover
separate training, validation, and test dates.
A few hours lets you test the workflow; it does not establish model quality.

See [Fitting a Model](core-workflow/fitting-a-model.md) and
[Build a Strategy](core-workflow/build-a-strategy.md).

## 9. Put the valuation into a production strategy

Use the fitted valuation as the pricing signal for the instrument you want to
trade. The prediction target and execution instrument can be different.

> Build a strategy JSON that uses this fitted valuation to quote KURU.MONUSDC.
> Carry over the tested quoting and risk parameters. Configure all required
> live feeds and the execution account on prod. Validate the runtime and
> strategy JSON files, then run in shadow mode and inspect the output. Use the
> deployment workflow to enable live execution when I ask to start trading.

The Rust production process loads the JSON configuration, subscribes to live
market data, evaluates the valuation, and submits orders to the configured
venue. See [Running Live Strategies](operations/live-strategies.md) and
[Deployment](operations/deployment.md) for the commands and service setup, and
[Tracking Production Strategies](operations/strategy-repo.md) for keeping each
prod strategy's configs and history in a team repo.

## 10. Watch the strategy in LiveViewer

LiveViewer shows live order-book ladders from the recorders and each running
strategy's status, quotes, and logs. It also has the operator controls. Use it
to check the shadow run before you enable live execution.

> Enable the LiveViewer service on prod in the deployment config, install it,
> and confirm its health check passes.

It binds to `127.0.0.1:8787` on prod. Do not expose that port publicly.
Forward it from your local machine:

```sh
ssh -N -L 8787:127.0.0.1:8787 prod
```

Open [http://127.0.0.1:8787](http://127.0.0.1:8787). Add ladders for
`KURU.MONUSDC` and `COINBASE.MONUSD`, and find your strategy in the strategy
table. See [LiveViewer](core-workflow/live-viewer.md).

## What runs where

| Component | Usual location | Job |
| --- | --- | --- |
| Python research | Your local machine | Build signal sampling specs, orchestrate remote replay, fit models, and produce valuation and strategy JSON. |
| Rust recording | Prod | Record market data to disk for replay. |
| Rust signal sampling and simulation | Prod | Replay recorded data with a signal sampling spec to produce a sample table for fitting, or with a strategy config to run a strategy simulation. |
| Postgres | Managed database | Store the segment index and computed hourly market stats. |
| Dashboard | Local machine or Vercel | Read Postgres to show coverage and statistics. |
| Rust production strategy | Prod | Load JSON, subscribe to live feeds, and submit orders. |
| LiveViewer | Prod, opened through an SSH tunnel | Show live ladders and strategy status, and send operator controls. |

The sample table can return to your local machine without copying the full
market-data archive. Production uses the exported signal configuration; it does
not need the Python fitting process to stay running. Python service helpers also
run on prod for tasks such as indexing and scheduled statistics.
