# Tracking Production Strategies

Suggestions for keeping a versioned record of what runs in prod, so "what
changed, when, and why" has an answer. Without one, the only copy of a live
strategy is in `/data/runtime/` on the host. None of this is required by
`algo-trading`; adapt it to your team.

Two rules are not optional:

- `runtime.json` must not embed the strategy or set `strategy_path`;
  `algo_mm_bot` takes the strategy separately.
- Secrets, including `secrets.env`, never go in Git.

## Principles

- **Keep prod strategies in a separate team repo.** Library, runtime, and test
  code belongs in `algo-trading`; a strategy's configs, research, and record
  of what ran belong in the team repo.
- **Give each strategy an id.** Use it as `--prod-strategy-id`, in the
  strategy's directory name, and in its `strategy_id`, which names its output
  directory.
- **Behavior may change under an id; what it trades may not.** Valuation,
  actor parameters, sizes, and limits can change over time. A different
  instrument or venue, or a separate self-contained unit of risk (even on the
  same instrument), gets a new id, so each id has one meaningful PnL history
  and set of post-trade records.
- **Version-control the configs.** Commit `strategy.json` and `runtime.json`
  on every parameter change, so repo history is deployment history.
- **One folder per strategy, enough to rebuild it**: the build scripts,
  research and fitting code, and fitted outputs such as the valuation.
- **Do not commit fit data or trade records.** Sample tables, market data, and
  post-trade records are too large; commit hashes or summaries.

## Example Repo

One layout that follows these principles; an illustration, not a template.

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
strategy id (the `--prod-strategy-id` value). Never reuse a retired id.

### Strategy Registry

`prod/index.json` lists every prod strategy id and its state:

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

`notes` holds what an operator needs before touching the strategy:

- the systemd unit, and whether it is trading, `Stopped`, or not deployed;
- the wallet or venue account and how it is funded;
- current size, inventory limits, and edge;
- known caveats, such as parameters never validated in strategy simulation or
  drawdown limits larger than the account's collateral.

Update the entry in the same commit as any change that adds, retires,
renames, or materially changes a strategy.

### Strategy Directory

- `strategy.json` and `runtime.json`, byte-for-byte identical to the host
  copies (see
  [Artifacts](../architecture/prod-strategy-architecture.md#artifacts)).
- Put the prod strategy id into `runtime.json` too, in `strategy_id`
  (`Strategy:perpl_solausdp_00001`). The strategy process writes the strategy's files to
  `/data/post_trade/perpl_solausdp_00001/`, named after it, so records from
  different strategies never mix.
- A strategy built by a script can keep the script beside the JSON. Commit the
  generated JSON too, since that is what was deployed.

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

Each entry records:

- **What changed, as `old -> new`**, for every parameter touched, or "No
  behaviour change".
- **Why**, with evidence: a strategy simulation result, live fills, or a venue
  reject.
- **Whether it was validated in strategy simulation.** Say so if not;
  otherwise an unvalidated change looks the same as a validated one.
- **How it was deployed**: host runtime directory, systemd unit, and the mode
  it loaded in.
- **The `sha256sum` of the deployed `strategy.json`**, to check the host copy
  against the repo.
- **The `algo-trading` commit the process ran**, from the `git_commit=` line
  logged at startup (see [Running commit](deployment.md#running-commit)).

When first adding a strategy that is already running, copy both files from
the host unchanged, record their hashes, and note no behaviour change. Make
parameter changes in later versions.

### Research

`research/` holds what is needed to reproduce the decision to deploy:

- `README.md`: the question, the method, and the exact commands to rerun it.
- `REPORT.md`: results, including negative ones (simulation lost money after
  fees, or the market traded too little to measure fill PnL).
- Scripts that use an `algo-trading` checkout found through an environment
  variable such as `ALGO_TRADING_ROOT`. Name any `algo-trading` fix the
  results depend on.
- `artifacts/`: small outputs such as the fitted valuation, the fit report,
  and the runtime audit, plus `data_sha256.txt` with hashes of the sample
  tables (which can be gigabytes, so are not committed).

### What Not To Commit

- `secrets.env`, `STRATEGY_PRIVATE_KEY`, or anything holding keys or RPC
  credentials. Add `.env` and `secrets.env` to `.gitignore`.
- Market data, sample tables, and post-trade outputs; commit hashes or
  summaries.
- Build output (`target/`) and Python caches.

Wallet addresses and venue account numbers are public and belong in the
registry notes.

### Workflow

1. One PR per strategy change, titled with the strategy (for example
   `strategy 1 - narrow edge to 6 bps`), with the `strategy.json` and
   `runtime.json` diff, the changelog entry, and the registry update.
2. Run strategy simulation on the new `strategy.json` before merging. Put the
   result in the changelog or `REPORT.md`, or record why it was skipped.
3. After merging, copy the files to the host's runtime directory and check
   `sha256sum` against the changelog.
4. Load in `Stopped` and check the strategy before switching to `Normal`; see
   [Check Before Trading](live-strategies.md#check-before-trading).
5. If the host was changed directly during an incident, copy the host files
   back into the repo as a new version.
