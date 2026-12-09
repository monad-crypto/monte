#!/bin/bash
# Continuous auditor: hands the live state to pi, which fixes what it finds.
# Every pass appends to ${KASH_LOG_DIR}/pi-audits.md.
# ABLIT_KEY, if the auditor needs a provider, must already be in the environment.
# This script does not read key files.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KASH_STACK="${KASH_STACK:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
KASH_LOG_DIR="${KASH_LOG_DIR:-${HOME}/Library/Logs/kash-superearner}"
PI_BIN="${PI_BIN:-pi}"
mkdir -p "$KASH_LOG_DIR"
cd "$KASH_STACK" || exit 1
STAMP=$(date -u +%Y-%m-%dT%H:%M:%SZ)
{
  echo ""
  echo "## audit $STAMP"
} >> "$KASH_LOG_DIR/pi-audits.md"
"$PI_BIN" -p "$(cat <<'PROMPT'
Audit what is going on in realtime and fix any bugs, optimise where you can.

Read state, do not guess: ~/Library/Logs/kash-superearner/*.json and the tail of every *.log,
ops/knobs.json, ops/edge_additions.json, ops/money_audit.json, and the live hub at http://127.0.0.1:4055/snapshot.

Check specifically:
1. every com.stacc.kash.* agent: is it running, is its log fresh, does its last line show work or an error
2. 331n balance, tx rate, and whether any spender is draining capital below its floor
3. whether the payout is obeying 50 percent of proceeds (paid vs target in knobs.json)
4. whether fee-wall / gap-introducer / edge-spawner / launch-matrix are actually landing transactions, and why not if not
5. any RPC returning 402 or 429, and whether Holosol credits are exhausted

Then fix what is broken with targeted edits, rerun the affected agent once, and append a SHORT bullet list
of what you changed and what is still wrong to ~/Library/Logs/kash-superearner/pi-audits.md.
Never read a private keyfile. Never broadcast anything that moves funds without a reason from state.
PROMPT
)" --mode text 2>&1 | tail -40 >> "$KASH_LOG_DIR/pi-audits.md"
sleep 1
