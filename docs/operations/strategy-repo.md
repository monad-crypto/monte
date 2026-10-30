# Tracking Production Strategies

Suggestions for keeping a versioned record of what runs in prod, so "what
changed, when, and why" has an answer. Adapt them to your team; two rules are
not optional:

- `runtime.json` must not embed the strategy or set `strategy_path`;
  `algo_mm_bot` takes the strategy separately.
- Secrets, including `secrets.env`, never go in Git.

## Principles

- **Keep prod strategies in a separate team repo**, not in `algo-trading`.
- **Give each strategy an id.** Use it as `--prod-strategy-id`, in the
  strategy's directory name, and in its post-trade paths.
- **Behavior may change under an id; what it trades may not.** A different
  instrument or venue, or a separate unit of risk, gets a new id, so each id
  has one PnL history.
- **Commit `strategy.json` and `runtime.json` on every parameter change**, so
  repo history is deployment history.
- **One folder per strategy, enough to rebuild it**: the build scripts,
  research and fitting code, and fitted outputs such as the valuation.

## Example Repo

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

`notes` holds what an operator needs before touching the strategy: the systemd
unit and its state, the wallet or venue account and its funding, size,
inventory limits, edge, and known caveats. Update the entry in the same commit
as any change that adds, retires, renames, or materially changes a strategy.

### Strategy Directory

- `strategy.json` and `runtime.json`, byte-for-byte identical to the host
  copies (see
  [Artifacts](../architecture/prod-strategy-architecture.md#artifacts)).
- Put the prod strategy id into `runtime.json` too: in `strategy_id`
  (`Strategy:perpl_solausdp_00001`) and the post-trade paths
  (`/data/post_trade/00001_perpl_solausdp/outputs/`), so records from
  different strategies never mix.
- A strategy built by a script keeps the script beside the generated JSON.

### Changelog

`changelog.md` gets one entry per deployed version, newest last:

```markdown
# v4 - Narrow edge to 6 bps - 2026-03-12 GMT

- baseline_edge_bps 8 -> 6. Few fills at 8 bps; strategy simulation over
  2026-02-23 to 2026-03-08 showed higher PnL after fees at 6 bps.
- Restarted at 14:05 GMT in Stopped, Normal at 14:20 GMT.
- algo-trading commit: 1a2b3c4d5e6f.
- Strategy hash: <sha256 of strategy.json>.
```

Each entry records:

- what changed, as `old -> new`, or "No behaviour change";
- why, with evidence, and whether it was validated in strategy simulation;
- how it was deployed: runtime directory, systemd unit, and mode loaded in;
- the `sha256sum` of the deployed `strategy.json`;
- the `algo-trading` commit, from the `git_commit=` startup log line (see
  [Running commit](deployment.md#running-commit)).

To add a strategy that is already running, copy both files from the host
unchanged as the first version.

### Research

`research/` holds what is needed to reproduce the decision to deploy:

- `README.md`: the question, the method, and the exact commands to rerun it.
- `REPORT.md`: results, including negative ones.
- Scripts that find an `algo-trading` checkout through a variable such as
  `ALGO_TRADING_ROOT`.
- `artifacts/`: small outputs such as the fitted valuation and fit report,
  plus `data_sha256.txt` with hashes of the uncommitted sample tables.

### What Not To Commit

- `secrets.env`, `STRATEGY_PRIVATE_KEY`, or anything holding keys or RPC
  credentials. Add `.env` and `secrets.env` to `.gitignore`.
- Market data, sample tables, post-trade outputs, build output, and caches.

Wallet addresses and venue account numbers are public; put them in the
registry notes.

### Workflow

1. One PR per strategy change, with the config diff, changelog entry, and
   registry update.
2. Run strategy simulation on the new `strategy.json` before merging. Put the
   result in the changelog or `REPORT.md`, or record why it was skipped.
3. After merging, copy the files to the host's runtime directory and check
   `sha256sum` against the changelog.
4. Load in `Stopped` and check the strategy before switching to `Normal`; see
   [Check Before Trading](live-strategies.md#check-before-trading).
5. If the host was changed directly during an incident, copy the host files
   back into the repo as a new version.
