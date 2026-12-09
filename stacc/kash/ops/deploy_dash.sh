#!/bin/bash
# Deploy gated on the verifier: a mismatch aborts before anything ships.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KASH_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
DASH_DIR="$(cd "${KASH_DIR}/../kash-dash" && pwd)"
echo "--- pre-deploy verify ---"
node "${SCRIPT_DIR}/verify.ts" || { echo "verify failed, not deploying"; exit 1; }
cd "${DASH_DIR}"
npx --yes wrangler@4 deploy 2>&1 | tail -2
sleep 5
echo "--- post-deploy verify ---"
node "${SCRIPT_DIR}/verify.ts"
