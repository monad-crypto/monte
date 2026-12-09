# Kash launchd templates

These are the `com.stacc.kash.*` agents and `com.stacc.montra.claimer` that were loaded on Jarett's MacBook Pro (mac1, gemlog machine `Jaretts-MacBook-Pro`). They are templates. launchd does not expand `${...}`. Substitute the placeholders, then `launchctl bootstrap`. `superearner.sh install` does that for the four agents it owns (x402 server, arb beacon, keeper-scanner, arb inducer).

The live fabric is [STACC :: LIVE FABRIC](https://kash-dash.jarettrsdunn.workers.dev/). The telemetry hub (`com.stacc.kash.dash-hub`, `ops/telemetry_hub.ts`) is what publishes the board. A second Mac posts fleet, deadzone, keeper, and empire through `POST /m2` (`stacc/kash/ops/m2_push.sh`).

File mtimes were not in the export. An older copy of a subset of these plists lived at `ops/launchd/` in the scratch tree with different cycle arguments (daily cap, hub interval, edge-spawner budget, fee-wall bps). The templates follow the agents that were actually loaded. `ops/dash-index.before-*` HTML backups (receipt-gate `20261208-213124`, cash-first `20261208-215244`, plus cost-isolation, run-reset, and six-decimals) are not in this tree. No `dash-worker.before-*` file was in the export.

The TypeScript entrypoints named below were not in the `dash/` and `ops/` text export. The plist is the record of how each one was invoked.

## Placeholders

| Placeholder | On mac1 |
| --- | --- |
| `KASH_HOME` | `/Users/stacc` |
| `KASH_STACK` | `~/.gemini/antigravity/scratch/kash-longtail-stack` |
| `NODE_BIN` | `~/.nvm/versions/node/v24.11.1/bin/node` |
| `KEYPAIR_331N` | path of the 331n signer keypair (`~/hooked.json` on mac1) |
| `KEYPAIR_12NQK` | path of the 12nqk config-authority keypair (`~/1212.json` on mac1) |
| `HOLOSOL_RPC_URL` | full RPC URL. The loaded keeper-scanner read an API key from a file; this template does not. |
| `KASH_MACHINE` | `Jaretts-MacBook-Pro` |
| `DASH_TOKEN` | bearer token for `/m2`. Not stored here. |
| `ABLIT_KEY` | provider key for `pi_audit.sh`, already in the environment. The script does not read a key file. |

Logs were under `~/Library/Logs/kash-superearner`. At export, `dash-hub`, `pi-auditor`, and `governor` had last exit `-15`. The other labels in the table, including `com.stacc.montra.claimer`, had last exit `0`.

## Label to dashboard id

Strategy ids are the `strategys[].id` values the fabric UI renders. Sub keys are the tile's `sub` entries. Counts and the matrix come from the snapshot the hub publishes. This table is the schema, not a live balance reading. A synthetic frame with fake numbers is `stacc/kash-dash/fixtures/latest.example.json`.

| Launchd label | Entrypoint | Dashboard id | What it feeds |
| --- | --- | --- | --- |
| `com.stacc.kash.arb-inducer` | `ops/live_arb_inducer.ts --daemon` | `arb-inducer` | External-arb count. Sub keys: nudges, txs, tri, spent, tier. |
| `com.stacc.kash.mega-router` | `ops/mega_arb_loops.ts` | `mega-router` | Scan count. Sub keys: ev, net, best, tier. |
| `com.stacc.kash.arb-beacon` | `agents/bridges/beacon/cli.ts` on `127.0.0.1:4030` | none | Local mesh pulse the inducer reads. Health: `http://127.0.0.1:4030/health`. |
| `com.stacc.kash.fee-compounder` | `ops/fee_compounder.ts` | `fee-compounder` | Vault USD. Sub keys: actionable, pools, tier. |
| `com.stacc.kash.fee-wall` | `ops/fee_wall_engine.ts` | `build-wall` | Pools priced. Sub keys: flow, acts. |
| `com.stacc.kash.recycler` | `ops/recycle_loop.sh` | none | Closes dead LP, dumps, mints wrapper supply, reopens. No tile of its own. |
| `com.stacc.kash.replenisher` | `ops/signer_replenisher.ts` | none | Tops up remote signer SOL. No tile of its own. |
| `com.stacc.kash.pump-launcher` | `ops/pump_launcher.ts --kingmake-duo` | `pump-launcher` | Launch count. Sub keys: fees, gate, tier. |
| `com.stacc.kash.launch-matrix` | `ops/launch_matrix.ts` | `build-matrix` | Matrix edge count. Also `counts.matrixEdges` and `counts.inventedEdges`. |
| `com.stacc.kash.edge-spawner` | `ops/edge_spawner.ts` | `build-spawn` | Pools built. Sub keys: queue, spent. |
| `com.stacc.kash.gap-introducer` | `ops/gap_introducer.ts` | `build-gap` | Gaps closed. Sub keys: nudges, hit. Also `counts.gapCloses` and `counts.gapNudges`. |
| `com.stacc.kash.graph-inducer` | `ops/graph_inducer.ts` | `graph` | Fee surface per turn. Sub keys: edges, vert, actions, tier. |
| `com.stacc.kash.payout` | `ops/payout_sweeper.ts` | `payout` | SOL sent. Also `payout.sentSol`, `payout.sends`, `payout.to`. |
| `com.stacc.kash.max-extract` | `ops/max_extract_loop.ts` | `max-extract` | Realized USD. Sub keys: cycles, txs, tier. |
| `com.stacc.kash.pnl` | `ops/pnl.ts` | `pnl-revenue`, `pnl-cost`, `pnl-net`, `pnl-upnl`, `pnl-profit` | `pnl` and `pnlTwa`. Revenue stays unreconciled until receipts verify. |
| `com.stacc.kash.valuation` | `ops/valuation.ts` | `c:C1`–`c:C6` and the liquidity header | `liq` categories (spendable, locked LP, LST backing, passive surface, rent). |
| `com.stacc.kash.governor` | `ops/governor.ts` | `split` | 50/50 proceeds rule. Idle until receipts verify. |
| `com.stacc.kash.pi-auditor` | `ops/pi_audit.sh` | none | Appends `pi-audits.md`. No tile. |
| `com.stacc.kash.x402-server` | `agents/bridges/x402/cli.ts` on `127.0.0.1:4020` | `holosol` | Credits and the `402` sub-count. Health: `http://127.0.0.1:4020/health`. |
| `com.stacc.kash.dash-hub` | `ops/telemetry_hub.ts` | whole frame, plus `link` | Builds the snapshot (local `http://127.0.0.1:4055/snapshot`) and the Mac 2 link tile. |
| `com.stacc.kash.keeper-scanner` | `ops/live_arb_inducer.ts --activate` | none on this Mac | Mac 1 label. It activates the inducer. The `keeper` tile is Mac 2 (`03_keeper_service.ts`), posted via `/m2`. |
| `com.stacc.kash.gemlog` | `ops/gemlog_stream.ts` | none | Log stream. Workstream `goldmine`. |
| `com.stacc.montra.claimer` | `${KASH_HOME}/.local/bin/montra_claim.sh` | `montra` | Unclaimed USD. Sub keys: hype, kntq, bounty. The script lives in `noflowers-swarm`, not this export. |

Mac 2 is not one of these labels. `m2_push.sh` posts `fleet`, `deadzone`, `keeper`, and `empire`. The UI's `link` tile is that machine. Deadzone, fleet, keeper, and empire sources named by the fabric dive panel are on Mac 2 (`~/qwencoin-antigravity/torosol`), not in this export.

Vertical tiles (`v:*`) and horizontal tiles (`h:*`) are rows in the hub's matrix, not separate launchd jobs. `build-matrix` fills `matrix[]`.

## Provenance

- Machine: Jarett's MacBook Pro (mac1). Scratch tree: `~/.gemini/antigravity/scratch/kash-longtail-stack`. Not a git repo.
- Loaded plists: `~/Library/LaunchAgents/com.stacc.kash.*` and `com.stacc.montra.claimer`.
- Fabric: https://kash-dash.jarettrsdunn.workers.dev/
- Kingmake note linked from the fabric dive panel: https://gist.github.com/staccDOTsol/d188f1d24a0265c2ed533347cbcae47a
- Goldmine workstream: https://staccgoldmine.fun
- Account the export's URL list recorded: https://x.com/STACCoverflow
- Holosol plane the x402 tile cites: https://holosol.xyz and https://rpc.holosol.xyz/.well-known/x402.json
- Monolith program the beacon and x402 agents set: `7LHp1cBFPnEMvyLHbbQ9qsXtDby8JdTv1QFrYkcNDPeN`
