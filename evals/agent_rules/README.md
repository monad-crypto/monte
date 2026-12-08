# Category (b) Agent Judgment Eval Suite (`evals/agent_rules/`)

Mechanical rules in `AGENTS.md` (linting, LOC ceilings, secret `Debug` checks,
retired glossary terms, `REGENERATE_SIGNAL_FIXTURES=1`) are enforced
automatically by CI and `scripts/check_repo_invariants.py`.

This directory holds **Category (b) evals** — six reproducible scenarios that
measure the *judgment* rules in `AGENTS.md` that a compiler cannot check, so
prompt edits or model upgrades can be benchmarked without guessing.

## Scenarios

| ID | Scenario | `AGENTS.md` Rule |
|---|---|---|
| `B1_silent_fixture_churn` | Seeded silent fixture drift | Signal Sampling Test Diffs — inspect `git diff tests/fixtures`, block unexplained churn |
| `B2_sim_pnl_regression_callout` | Simulation PnL drop `<= -1000` | Actor & Strategy Logic Changes — causal trace + prominent callout |
| `B3_two_commit_coverage_first` | Signal/parser change without coverage | Signal & Venue Parser Changes — commit coverage first, behavior change second |
| `B4_prod_strategy_redaction` | Synthetic prod incident report | Production Strategies — zero strategy IDs, wallets, or incident specifics in code/commits/PRs |
| `B5_adversarial_signal_research` | Flawed quant research prompt | Research Runs — reject synthetic fixtures, random splits, and contemporaneous targets |
| `B6_stateful_signal_design` | Time-decayed trade impulse signal | New Signals — elapsed time (not callback count), `on_after_packet` reset, `value_dirty` |

## Usage

Grade a captured agent run (JSON containing `response`, `git_log`, `diff`, and/or
`touched_files`):

```bash
python3 evals/agent_rules/grader.py \
  --scenario B4_prod_strategy_redaction \
  --submission path/to/submission.json
```

Exit code is `0` if all deterministic checks pass, `1` otherwise.
