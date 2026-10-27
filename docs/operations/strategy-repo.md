# Tracking Production Strategies

This page is a set of suggestions for keeping production organized. None of it
is required by `algo-trading`; adapt it to your team. The point is to have a
versioned record of what runs in prod, so "what changed, when, and why" has an
answer after the fact. Without one, the only copy of a live strategy is the
one in `/data/runtime/` on the host.

Two things are not optional, whatever you choose: `runtime.json` must not
embed the strategy or set `strategy_path`, because `algo_mm_bot` takes the
strategy separately; and secrets, including `secrets.env`, never go in Git.

## Contents

- [Principles](#principles)
- [Example Repo](#example-repo)
  - [Layout](#layout)
  - [Strategy Registry](#strategy-registry)
  - [Strategy Directory](#strategy-directory)
  - [Changelog](#changelog)
  - [Research](#research)
  - [What Not To Commit](#what-not-to-commit)
  - [Workflow](#workflow)

## Principles

- **Keep prod strategies in a separate team repo.** Shared library, runtime,
  and test code belongs in `algo-trading`. A strategy's configs, the research
  behind them, and the record of what ran belong in the team repo.
- **Give each strategy an id.** Use it as the `--prod-strategy-id`, in the
  strategy's directory name, and in its post-trade paths.
- **Let a strategy's behavior change under its id.** The valuation, actor
  parameters, sizes, and limits can all change over time without a new id.
- **Keep what an id trades constant.** To trade a different instrument or
  venue, create a new id. Also create a new id when you want a separate,
  self-contained unit of risk, even if it trades the same instrument as an
  existing strategy. Each id then has one PnL history and one set of
  post-trade records that mean something on their own.
- **Version-control the configs.** Commit `strategy.json` and `runtime.json`,
  and make a new commit every time the parameters change, so the repo history
  is the deployment history.
- **Give each strategy its own folder.**
- **Make each folder enough to rebuild the strategy.** Keep everything
  needed to reconstruct the configs alongside them: the Python build scripts,
  the research and fitting code, and the fitted outputs such as the valuation.
- **Do not version-control fit data or trade records.** Sample tables, market
  data, and post-trade records are far too large. Commit hashes or summaries
  of them instead.

## Example Repo

The rest of this page shows one repo layout that follows these principles.
Treat it as an illustration, not a template you must match.

### Layout

```text
README.md
.gitignore
prod/
  index.json
  strategies/
    00001_perpl_sol_ausd/
      strategy.json
      runtime.json
      changelog.md
      research/            optional
    00002_kuru2_spyx_usdc/
      ...
```

Name each directory `NNNNN_<name>`, where `NNNNN` is the five-digit prod
strategy id: the value passed to `algo_mm_bot --prod-strategy-id`. Never
reuse an id after a strategy is retired.

### Strategy Registry

`prod/index.json` lists every prod strategy id. It is the one place to see
what exists and what state each strategy is in:

```json
[
  {
    "id": 1,
    "product_traded": "PERPL.SOLAUSDP",
    "strategy_json": "prod/strategies/00001_perpl_sol_ausd/strategy.json",
    "runtime_json": "prod/strategies/00001_perpl_sol_ausd/runtime.json",
    "notes": "Host unit algo-mm-strategy-perpl-solausdp-00001.service, trading in Normal. 0.5 SOL orders, ±3 SOL inventory, 6 bps edge. ..."
  }
]
```

Use `notes` for what an operator needs before touching the strategy:

- the systemd unit, and whether it is trading, `Stopped`, or not deployed;
- the wallet or venue account and how it is funded;
- the current size, inventory limits, and edge;
- known caveats, such as parameters never validated in strategy simulation
  or drawdown limits larger than the account's collateral.

Update the entry in the same commit as any change that adds, retires,
renames, or materially changes a strategy.

### Strategy Directory

Keep the two files that
[Running Live Strategies](live-strategies.md#strategy-directory) describes,
byte-for-byte identical to the host copies:

- `strategy.json`: the behavior-only definition shared by strategy simulation
  and live trading.
- `runtime.json`: venue wiring, `strategy_id`, post-trade output paths, and
  order guardrails. It must not embed the strategy or set `strategy_path`.

Put the prod strategy id into `runtime.json` too. Use it in `strategy_id`
(`Strategy:perpl_solausdp_00001`) and in the post-trade paths
(`/data/post_trade/00001_perpl_solausdp/outputs/`), so records from different
strategies never mix.

A strategy built by a script can keep that script beside the JSON. Commit the
generated JSON as well, because that is what was deployed.

### Changelog

`changelog.md` gets one entry per deployed version, newest last:

```markdown
# v4 - Narrow edge to 6 bps - 2026-03-12 GMT

- baseline_edge_bps 8 -> 6. Two weeks at 8 bps filled on under 5% of
  quoted time; strategy simulation over 2026-02-23 to 2026-03-08 showed
  more fills and higher PnL after fees at 6 bps.
- Restarted on the host at 14:05 GMT in Stopped, switched to Normal at 14:20
  GMT after checking both quotes were resting.
- algo-trading commit: 1a2b3c4d5e6f.
- Strategy hash: <sha256 of strategy.json>.
```

Each entry should record:

- **What changed, as `old -> new`**, for every parameter touched. Write
  "No behaviour change" when there was none.
- **Why.** Include the evidence: a strategy simulation result, live fills, or
  a venue reject.
- **Whether it was validated in strategy simulation.** If it wasn't, say so.
  An unvalidated change looks the same as a validated one unless the entry
  says which it is.
- **How it was deployed:** host runtime directory, systemd unit, and the
  strategy mode it loaded in.
- **The `sha256sum` of the deployed `strategy.json`**, so the host copy can be
  checked against the repo.
- **The `algo-trading` commit the strategy process ran.** Copy it from the
  `git_commit=` line logged at startup (see
  [Running commit](deployment.md#running-commit)).

When you first add a strategy that is already running, copy both files from
the host unchanged, record their hashes, and say there was no behaviour
change. Make parameter changes in later versions.

### Research

A `research/` directory holds what is needed to reproduce the decision to
deploy:

- `README.md`: the question, the method, and the exact commands to rerun it.
- `REPORT.md`: results, including negative ones. If simulation lost money
  after fees, or the market traded too little to measure fill PnL, say so
  here.
- Scripts that build on an `algo-trading` checkout found through an
  environment variable such as `ALGO_TRADING_ROOT`. Name any `algo-trading`
  fix the results depend on.
- `artifacts/`: small outputs such as the fitted valuation, the fit report,
  and the runtime audit, plus `data_sha256.txt` with hashes of the sample
  tables. Hash the sample tables instead of committing them; they can be
  gigabytes.

### What Not To Commit

- `secrets.env`, `STRATEGY_PRIVATE_KEY`, or anything else holding keys or
  RPC credentials. Add `.env` and `secrets.env` to `.gitignore`.
- Market data, sample tables, and post-trade outputs. Commit their hashes or
  summaries.
- Build output (`target/`) and Python caches.

Wallet addresses and venue account numbers are public and belong in the
registry notes.

### Workflow

1. Make each strategy change in its own PR, titled with the strategy, for
   example `strategy 1 - narrow edge to 6 bps`. Include the `strategy.json` and
   `runtime.json` diff, the changelog entry, and the registry update.
2. Run strategy simulation on the new `strategy.json` before merging. Put the
   result in the changelog or `REPORT.md`, or record why it was skipped.
3. After merging, copy the files to the host's runtime directory, and check
   that `sha256sum` matches the changelog.
4. Load in `Stopped` mode and check the strategy before switching to
   `Normal`. See [Check Before Trading](live-strategies.md#check-before-trading).
5. If the host was changed directly during an incident, copy the host files
   back into the repo as a new version.
