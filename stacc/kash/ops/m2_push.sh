#!/bin/bash
# Run this ON the second Mac. It pushes the four Mac 2 engine states
# to the dashboard every time it is invoked, so the board stays live when ssh is blocked.
# DASH_TOKEN comes from the environment. This script does not read a token file.
set -euo pipefail
: "${DASH_TOKEN:?set DASH_TOKEN in the environment}"
DASH_URL="${DASH_URL:-https://kash-dash.jarettrsdunn.workers.dev}"
BUN_BIN="${BUN_BIN:-${HOME}/.bun/bin/bun}"
mkdir -p "${HOME}/Library/Logs/kash-superearner"
cat > "${HOME}/m2_push.mjs" <<'JS'
import fs from 'node:fs';
import os from 'node:os';
const TOKEN = process.env.DASH_TOKEN || '';
const URL = process.env.DASH_URL || 'https://kash-dash.jarettrsdunn.workers.dev';
const ST = os.path.expanduser('~/qwencoin-antigravity/torosol/state');
const g = (n) => { try { return JSON.parse(fs.readFileSync(`${ST}/${n}`, 'utf8')); } catch { return {}; } };
const f = g('fleet_inducer_state.json'), d = g('meteora_deadzone_live_state.json'), k = g('keeper_state.json'), e = g('empire_fee_harvester_v1_state.json');
const out = {
  fleet: { fills: f.fills, feeChanges: f.feeChanges, active: f.activePoolCount, deton: f.detonations, vol: f.inducedVolumeUsd },
  deadzone: { arbs: d.confirmedArbs ?? d.liveOk, net: d.netProfitSol ?? d.netSol },
  keeper: { waves: k.snipedWaves ?? k.waves },
  empire: { liveOk: e.liveOk, failed: e.failed },
};
const r = await fetch(`${URL}/m2`, { method: 'POST', headers: { 'content-type': 'application/json', authorization: `Bearer ${TOKEN}` }, body: JSON.stringify(out) });
console.log(new Date().toISOString(), 'push', r.status);
JS
cat > "${HOME}/Library/LaunchAgents/com.stacc.m2push.plist" <<PL
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>com.stacc.m2push</string>
<key>ProgramArguments</key><array><string>${BUN_BIN}</string><string>run</string><string>${HOME}/m2_push.mjs</string></array>
<key>EnvironmentVariables</key><dict>
<key>DASH_TOKEN</key><string>__TOKEN__</string>
<key>DASH_URL</key><string>${DASH_URL}</string>
<key>PATH</key><string>${HOME}/.bun/bin:/usr/local/bin:/usr/bin:/bin</string>
</dict>
<key>RunAtLoad</key><true/><key>KeepAlive</key><true/>
<key>StandardOutPath</key><string>${HOME}/Library/Logs/kash-superearner/m2push.log</string>
<key>StandardErrorPath</key><string>${HOME}/Library/Logs/kash-superearner/m2push.err.log</string>
</dict></plist>
PL
node -e 'const fs=require("fs"); const p=process.argv[1]; fs.writeFileSync(p, fs.readFileSync(p,"utf8").replaceAll("__TOKEN__", process.env.DASH_TOKEN));' "${HOME}/Library/LaunchAgents/com.stacc.m2push.plist"
launchctl bootout "gui/$(id -u)/com.stacc.m2push" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "${HOME}/Library/LaunchAgents/com.stacc.m2push.plist" || launchctl load -w "${HOME}/Library/LaunchAgents/com.stacc.m2push.plist"
sleep 2
tail -2 "${HOME}/Library/Logs/kash-superearner/m2push.log"
