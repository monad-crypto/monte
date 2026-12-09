#!/bin/bash
# The three-step recycle: empty dead LP, dump what came back, mint the token side,
# then re-open where our take is highest.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KASH_STACK="${KASH_STACK:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
NODE_BIN="${NODE_BIN:-node}"
export FEE_WRAPPERS_JSON="${FEE_WRAPPERS_JSON:-${KASH_STACK}/ops/fee_wrappers.json}"
cd "$KASH_STACK" || exit 1
echo "=== recycle $(date -u +%FT%TZ) ==="

"$NODE_BIN" ops/position_cycler.ts --apply --max "${MAX_CLOSES:-12}" 2>&1 | tail -4

"$NODE_BIN" ops/token_dump.ts --apply --min-usd "${MIN_DUMP_USD:-0.05}" 2>&1 | tail -2

# a new position needs the token side too; wrappers are ours to mint
WRAPPERS=$("$NODE_BIN" -e 'const d=require(process.env.FEE_WRAPPERS_JSON);for(const w of d.wrappers||[])if(w.wrapperMint)console.log(w.wrapperMint)')
for m in $WRAPPERS; do
  "$NODE_BIN" ops/mint_fee_wrapper.ts --mint-more "$m" --supply 200000000000000 2>&1 | tail -1
done

"$NODE_BIN" ops/position_cycler.ts --open --open-sol "${OPEN_SOL:-0.05}" 2>&1 | grep -E "OPEN|candidates|no candidate" | tail -4
