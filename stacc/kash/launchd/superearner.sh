#!/usr/bin/env bash
set -euo pipefail

# Controller for Kash superearner macOS LaunchAgents (3 read-only + 1 live read+write arb-inducer).
# Monolith Program ID: 7LHp1cBFPnEMvyLHbbQ9qsXtDby8JdTv1QFrYkcNDPeN (0x043F, 6/10 LIVE).
# Plists in this directory are templates. install substitutes the placeholders below
# before bootstrap. launchd does not expand them.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LAUNCH_AGENTS_DIR="${HOME}/Library/LaunchAgents"
LOG_DIR="${HOME}/Library/Logs/kash-superearner"
GUI_DOMAIN="gui/$(id -u)"

LABELS=(
  "com.stacc.kash.x402-server"
  "com.stacc.kash.arb-beacon"
  "com.stacc.kash.keeper-scanner"
  "com.stacc.kash.arb-inducer"
)

PLACEHOLDERS=(
  KASH_HOME
  KASH_STACK
  NODE_BIN
  KEYPAIR_331N
  KEYPAIR_12NQK
  HOLOSOL_RPC_URL
  KASH_MACHINE
)

usage() {
  cat <<'EOF'
Usage: superearner.sh <install|status|logs|restart|uninstall>

Commands:
  install    Substitute plist placeholders, lint, copy to ~/Library/LaunchAgents, and bootstrap
  status     Show launchctl state, live HTTP health probes, and latest scanner log header
  logs       Show recent stdout/stderr logs from ~/Library/Logs/kash-superearner
  restart    Kickstart all 4 LaunchAgents (bootstrapping if not yet loaded)
  uninstall  Bootout all 4 LaunchAgents and remove installed plists from ~/Library/LaunchAgents

install reads KASH_HOME, KASH_STACK, NODE_BIN, KEYPAIR_331N, KEYPAIR_12NQK,
HOLOSOL_RPC_URL, and KASH_MACHINE from the environment when a template uses them.
EOF
}

render_plist() {
  local src="$1" dst="$2"
  local text token v val out
  text="$(cat "$src")"
  for v in "${PLACEHOLDERS[@]}"; do
    token='${'"$v"'}'
    if [[ "$text" != *"$token"* ]]; then
      continue
    fi
    val="${!v:-}"
    if [[ -z "$val" ]]; then
      echo "[error] $(basename "$src") needs ${v}" >&2
      exit 1
    fi
    out=""
    while [[ "$text" == *"$token"* ]]; do
      out+="${text%%"$token"*}${val}"
      text="${text#*"$token"}"
    done
    text="${out}${text}"
  done
  if [[ "$text" == *'${'* ]]; then
    echo "[error] unsubstituted placeholder in $(basename "$src")" >&2
    exit 1
  fi
  printf '%s' "$text" > "$dst"
}

cmd_install() {
  mkdir -p "${LAUNCH_AGENTS_DIR}" "${LOG_DIR}"
  for label in "${LABELS[@]}"; do
    local src="${SCRIPT_DIR}/${label}.plist"
    local dst="${LAUNCH_AGENTS_DIR}/${label}.plist"
    if [[ ! -f "${src}" ]]; then
      echo "[error] missing plist: ${src}" >&2
      exit 1
    fi
    render_plist "${src}" "${dst}"
    plutil -lint "${dst}" >/dev/null
    launchctl bootout "${GUI_DOMAIN}/${label}" 2>/dev/null || true
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      if ! launchctl print "${GUI_DOMAIN}/${label}" >/dev/null 2>&1; then
        break
      fi
      /bin/sleep 0.2
    done
    if ! launchctl bootstrap "${GUI_DOMAIN}" "${dst}" 2>/dev/null; then
      /bin/sleep 0.5
      launchctl bootstrap "${GUI_DOMAIN}" "${dst}"
    fi
    launchctl enable "${GUI_DOMAIN}/${label}" 2>/dev/null || true
    echo "[ok] installed and bootstrapped ${label}"
  done
}

cmd_status() {
  echo "=== launchctl list (com.stacc.kash.*) ==="
  launchctl list | grep "com.stacc.kash" || echo "(none loaded)"
  echo ""
  echo "=== x402 server (http://127.0.0.1:4020/health) ==="
  curl -fsS --max-time 15 "http://127.0.0.1:4020/health" || echo "(unreachable)"
  echo ""
  echo ""
  echo "=== arb beacon (http://127.0.0.1:4030/health) ==="
  curl -fsS --max-time 5 "http://127.0.0.1:4030/health" || echo "(unreachable)"
  echo ""
  echo ""
  echo "=== x402 monolith 6-module tx catalog (http://127.0.0.1:4020/v1/tx/monolith) ==="
  curl -fsS --max-time 5 "http://127.0.0.1:4020/v1/tx/monolith" | head -c 280 || echo "(unreachable)"
  echo ""
  echo ""
  echo "=== keeper-scanner latest log (${LOG_DIR}/keeper-scanner.log) ==="
  if [[ -f "${LOG_DIR}/keeper-scanner.log" ]]; then
    tail -n 20 "${LOG_DIR}/keeper-scanner.log"
  else
    echo "(log not yet created)"
  fi
  echo ""
  echo "=== arb-inducer live state (${LOG_DIR}/arb-inducer-state.json) ==="
  if [[ -f "${LOG_DIR}/arb-inducer-state.json" ]]; then
    head -n 30 "${LOG_DIR}/arb-inducer-state.json"
  else
    echo "(state not yet created)"
  fi
}

cmd_logs() {
  for f in \
    "${LOG_DIR}/x402-server.log" \
    "${LOG_DIR}/x402-server.err.log" \
    "${LOG_DIR}/arb-beacon.log" \
    "${LOG_DIR}/arb-beacon.err.log" \
    "${LOG_DIR}/keeper-scanner.log" \
    "${LOG_DIR}/keeper-scanner.err.log" \
    "${LOG_DIR}/arb-inducer.log" \
    "${LOG_DIR}/arb-inducer.err.log"; do
    echo "=== ${f} ==="
    if [[ -f "${f}" ]]; then
      tail -n 25 "${f}"
    else
      echo "(missing)"
    fi
    echo ""
  done
}

cmd_restart() {
  for label in "${LABELS[@]}"; do
    local dst="${LAUNCH_AGENTS_DIR}/${label}.plist"
    if launchctl print "${GUI_DOMAIN}/${label}" >/dev/null 2>&1; then
      launchctl kickstart -k "${GUI_DOMAIN}/${label}"
      echo "[ok] restarted ${label}"
    elif [[ -f "${dst}" ]]; then
      launchctl bootstrap "${GUI_DOMAIN}" "${dst}"
      echo "[ok] bootstrapped ${label}"
    else
      echo "[warn] ${label} not installed; run install first" >&2
    fi
  done
}

cmd_uninstall() {
  for label in "${LABELS[@]}"; do
    local dst="${LAUNCH_AGENTS_DIR}/${label}.plist"
    launchctl bootout "${GUI_DOMAIN}/${label}" 2>/dev/null || true
    rm -f "${dst}"
    echo "[ok] unloaded and removed ${label}"
  done
}

case "${1:-}" in
  install)   cmd_install ;;
  status)    cmd_status ;;
  logs)      cmd_logs ;;
  restart)   cmd_restart ;;
  uninstall) cmd_uninstall ;;
  *)
    usage
    exit 1
    ;;
esac
