pub(crate) const INDEX_HTML: &str = concat!(
    r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Market Data Viewer</title>
<style>
:root {
  color-scheme: light;
  --bg: #f7f8fb;
  --panel: #ffffff;
  --line: #d9dee8;
  --soft-line: #edf0f5;
  --text: #1f2937;
  --muted: #697386;
  --bid: #2563eb;
  --bid-soft: rgba(37, 99, 235, 0.14);
  --ask: #b42318;
  --ask-soft: rgba(180, 35, 24, 0.14);
  --accent: #315c96;
  --accent-soft: #e8f0fb;
  --good: #0f766e;
  --warn: #a16207;
  --button-bg: #ffffff;
  --row-bg: #ffffff;
  --nav-bg: #f4f7fb;
  --shadow: rgba(17, 24, 39, 0.08);
  --level-height: 23px;
}
:root[data-theme="dark"] {
  color-scheme: dark;
  --bg: #0f172a;
  --panel: #111827;
  --line: #334155;
  --soft-line: #243247;
  --text: #e5e7eb;
  --muted: #94a3b8;
  --bid: #93c5fd;
  --bid-soft: rgba(147, 197, 253, 0.16);
  --ask: #fca5a5;
  --ask-soft: rgba(252, 165, 165, 0.16);
  --accent: #93c5fd;
  --accent-soft: #1e3a5f;
  --good: #5eead4;
  --warn: #fbbf24;
  --button-bg: #172033;
  --row-bg: #111827;
  --nav-bg: #172033;
  --shadow: rgba(0, 0, 0, 0.28);
}
* { box-sizing: border-box; }
body {
  margin: 0;
  background: var(--bg);
  color: var(--text);
  font: 13px/1.4 ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
}
header {
  align-items: center;
  background: var(--panel);
  border-bottom: 1px solid var(--line);
  display: grid;
  gap: 12px;
  grid-template-columns: minmax(160px, 1fr) auto auto auto;
  padding: 10px 14px;
  position: sticky;
  top: 0;
  z-index: 4;
}
h1 {
  font-size: 15px;
  font-weight: 650;
  margin: 0;
}
button, input, select {
  font: inherit;
}
button {
  align-items: center;
  background: var(--button-bg);
  border: 1px solid var(--line);
  border-radius: 6px;
  color: var(--text);
  cursor: pointer;
  display: inline-flex;
  height: 32px;
  justify-content: center;
  min-width: 34px;
  padding: 0 10px;
}
button:hover { background: var(--accent-soft); border-color: var(--accent); }
input {
  background: var(--button-bg);
  border: 1px solid var(--line);
  border-radius: 6px;
  color: var(--text);
  height: 32px;
  min-width: 18ch;
  padding: 0 9px;
}
select {
  background: var(--button-bg);
  border: 1px solid var(--line);
  border-radius: 6px;
  color: var(--text);
  height: 32px;
  padding: 0 8px;
}
.levels-control {
  align-items: center;
  color: var(--muted);
  display: flex;
  gap: 7px;
  white-space: nowrap;
}
.levels-input {
  min-width: 0;
  text-align: right;
  width: 74px;
}
.add-form {
  align-items: center;
  display: flex;
  gap: 7px;
}
.status {
  align-items: center;
  color: var(--muted);
  display: flex;
  gap: 8px;
  justify-content: flex-end;
  min-width: 0;
}
.status-dot {
  background: var(--warn);
  border-radius: 999px;
  height: 8px;
  width: 8px;
}
.status-dot.connected { background: var(--good); }
.theme-toggle {
  font-size: 16px;
  font-weight: 700;
  width: 34px;
}
main {
  padding: 12px;
}
.available {
  display: grid;
  gap: 6px;
  margin-bottom: 12px;
}
.strategy-panel {
  display: grid;
  gap: 6px;
  margin-bottom: 12px;
}
.strategy-card {
  background: var(--panel);
  border: 1px solid var(--line);
  border-radius: 8px;
  box-shadow: 0 1px 2px var(--shadow);
  display: grid;
  gap: 6px;
  padding: 8px;
}
.strategy-header {
  align-items: center;
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  justify-content: space-between;
}
.strategy-identity {
  align-items: center;
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  min-width: 0;
}
.strategy-title {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-weight: 750;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.mode-badge {
  background: var(--accent-soft);
  border: 1px solid var(--line);
  border-radius: 999px;
  color: var(--text);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
  font-weight: 750;
  padding: 3px 8px;
}
.telemetry-badge {
  border: 1px solid var(--line);
  border-radius: 999px;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
  font-weight: 750;
  padding: 3px 8px;
}
.telemetry-live {
  background: rgba(15, 118, 110, 0.12);
  color: var(--good);
}
.telemetry-stale {
  background: rgba(161, 98, 7, 0.12);
  color: var(--warn);
}
.telemetry-offline {
  background: var(--ask-soft);
  color: var(--ask);
}
.telemetry-unknown {
  background: var(--nav-bg);
  color: var(--muted);
}
.strategy-metrics {
  display: grid;
  gap: 4px 8px;
  grid-template-columns: repeat(auto-fit, minmax(92px, 1fr));
}
.metric {
  display: grid;
  gap: 2px;
  min-width: 0;
}
.metric-label {
  color: var(--muted);
  font-size: 11px;
}
.metric-value {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 12px;
  font-weight: 700;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.strategy-controls {
  align-items: end;
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}
.strategy-control {
  display: grid;
  gap: 4px;
}
.strategy-control label {
  color: var(--muted);
  font-size: 11px;
}
.strategy-control input {
  min-width: 12ch;
  width: 14ch;
}
.strategy-mode-control {
  flex: 0 0 auto;
}
.strategy-details {
  border-top: 1px solid var(--soft-line);
  padding-top: 4px;
}
.strategy-details summary {
  color: var(--muted);
  cursor: pointer;
  font-size: 11px;
  font-weight: 650;
}
.strategy-details-body {
  display: grid;
  gap: 8px;
  padding-top: 8px;
}
.strategy-secondary-metrics {
  border-top: 0;
}
.strategy-risk-controls {
  align-items: end;
}
.actor-table {
  border-collapse: separate;
  border-spacing: 0;
  table-layout: fixed;
  width: 100%;
}
.actor-table th,
.actor-table td {
  border-bottom: 1px solid var(--soft-line);
  font-size: 12px;
  overflow: hidden;
  padding: 4px 6px;
  text-align: right;
  white-space: nowrap;
}
.actor-table th {
  color: var(--muted);
  font-weight: 650;
}
.actor-table td {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}
.actor-table th:first-child,
.actor-table td:first-child {
  text-align: left;
}
.asset-selector, .feed-selector {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.asset-chip {
  background: var(--button-bg);
  border: 1px solid var(--line);
  border-radius: 6px;
  color: var(--text);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 12px;
  font-weight: 750;
  height: 28px;
  min-width: 58px;
}
.asset-chip.selected {
  background: var(--accent-soft);
  border-color: var(--accent);
}
.feed-chip {
  background: var(--nav-bg);
  border: 1px solid var(--line);
  border-radius: 999px;
  color: var(--text);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
  height: 25px;
  padding: 0 9px;
}
.ladders {
  align-items: start;
  display: grid;
  gap: 12px;
  grid-template-columns: repeat(auto-fill, minmax(300px, 300px));
  overflow-x: auto;
}
.empty {
  align-items: center;
  border: 1px dashed var(--line);
  border-radius: 8px;
  color: var(--muted);
  display: flex;
  height: 120px;
  justify-content: center;
  max-width: 420px;
}
.ladder {
  background: var(--panel);
  border: 1px solid var(--line);
  border-radius: 8px;
  box-shadow: 0 1px 2px var(--shadow);
  min-width: 0;
  overflow: hidden;
  width: 100%;
}
.ladder-header {
  align-items: center;
  border-bottom: 1px solid var(--line);
  display: grid;
  gap: 8px;
  grid-template-columns: 1fr auto;
  padding: 9px 10px;
}
.instrument {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 13px;
  font-weight: 750;
  overflow-wrap: anywhere;
}
.ladder-meta {
  color: var(--muted);
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  grid-column: 1 / -1;
}
.remove {
  height: 26px;
  min-width: 28px;
  padding: 0;
}
.book-scroll { overflow-x: auto; }
.book-table {
  border-collapse: separate;
  border-spacing: 0;
  table-layout: auto;
  width: 100%;
}
.book-table th {
  background: var(--nav-bg);
  color: var(--muted);
  font-size: 11px;
  font-weight: 650;
  height: 25px;
}
.book-table th, .book-table td {
  border-bottom: 1px solid var(--soft-line);
  font-variant-numeric: tabular-nums;
  overflow: hidden;
  padding: 2px 7px;
  text-align: right;
  white-space: nowrap;
}
.book-table td {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  height: var(--level-height);
}
.qty { width: 27.2%; }
.price { width: 27.2%; }
.depth { position: relative; width: 45.6%; }
.orders { color: var(--text); width: 20%; }
.book-table.has-orders .qty { width: 24%; }
.book-table.has-orders .price { width: 24%; }
.book-table.has-orders .depth { width: 32%; }
.order-stack {
  align-items: flex-end;
  display: inline-grid;
  gap: 1px;
  justify-items: end;
  max-width: 100%;
}
.order-entry {
  align-items: center;
  display: inline-flex;
  gap: 3px;
  justify-content: flex-end;
  max-width: 100%;
}
.order-live {
  color: var(--text);
  font-weight: 750;
}
.order-submitted,
.order-pending-cancel {
  color: var(--text);
  opacity: 0.42;
}
.order-cancel-box {
  align-items: center;
  border: 1px solid currentColor;
  border-radius: 3px;
  display: inline-flex;
  font-size: 9px;
  font-weight: 850;
  height: 13px;
  justify-content: center;
  line-height: 1;
  min-width: 12px;
}
.number {
  display: inline-grid;
  grid-template-columns: max-content;
  justify-content: end;
  width: max-content;
}
.number-decimal {
  grid-template-columns: max-content 1.25ch var(--fraction-ch);
}
.number-int {
  text-align: right;
}
.number-dot,
.number-frac {
  text-align: left;
}
.number-placeholder {
  visibility: hidden;
}
.bar {
  bottom: 4px;
  opacity: 0.88;
  position: absolute;
  right: 7px;
  top: 4px;
}
.ask-row .bar { background: var(--ask-soft); }
.bid-row .bar { background: var(--bid-soft); }
.ask-row .price { color: var(--ask); }
.bid-row .price { color: var(--bid); }
.mid-row td {
  background: var(--nav-bg);
  color: var(--muted);
  font-family: ui-sans-serif, system-ui, sans-serif;
  font-size: 11px;
  height: 28px;
  text-align: center;
}
.waiting {
  color: var(--muted);
  padding: 24px 10px;
  text-align: center;
}
@media (max-width: 720px) {
  header {
    grid-template-columns: 1fr auto;
  }
  .add-form, .levels-control, .status {
    grid-column: 1 / -1;
    justify-content: flex-start;
  }
  .ladders {
    grid-template-columns: minmax(0, 1fr);
  }
  .ladder {
    width: 100%;
  }
}
"#,
    include_str!("../../../apps/market-data-viewer/market-filters.css"),
    r#"
</style>
</head>
<body>
<header>
  <h1>Market Data Viewer</h1>
  <form class="add-form" id="add-form">
    <input id="instrument-input" list="feed-options" autocomplete="off" placeholder="KURU.MONUSDC">
    <datalist id="feed-options"></datalist>
    <button type="submit" title="Add ladder" aria-label="Add ladder">+</button>
  </form>
  <label class="levels-control" title="Max book levels">
    Levels
    <input class="levels-input" id="levels-input" type="number" min="1" max="200" step="1" inputmode="numeric" aria-label="Max book levels">
  </label>
  <div class="status">
    <span class="status-dot" id="status-dot"></span>
    <span id="status-text">starting</span>
    <button class="theme-toggle" id="theme-toggle" title="Toggle dark mode" aria-label="Toggle dark mode">◐</button>
  </div>
</header>
<main>
  <section class="strategy-panel" id="strategy-panel"></section>
  <div class="available" id="available"></div>
  <div class="ladders" id="ladders"></div>
</main>
<script>
"#,
    include_str!("../../../apps/market-data-viewer/market-filters.js"),
    r#"

const URL_PARAM_LEVELS = "levels";
const URL_PARAM_MARKETS = "markets";
const books = new Map();
const feeds = new Map();
const strategies = new Map();
const strategyControlDrafts = new Map();
const strategyControlBusy = new Set();
const strategyDetailsOpen = new Map();
const ladders = new Set(initialMarkets());
const MIN_LEVELS = 1;
const MAX_LEVELS = 200;
const DEFAULT_LEVELS = 15;
const STRATEGY_STALE_MS = 3000;
const STRATEGY_OFFLINE_MS = 10000;
let latestStatus = { connection: "starting", message: "starting" };
let serverBookDepth = 50;
let maxLevels = initialMaxLevels();
let maxLevelsIsUserSet = urlHasParam(URL_PARAM_LEVELS);
let viewerClockOffsetMs = 0;
let renderedDatalistKey = "";
let pendingAvailableRender = false;
let emptyLaddersRendered = false;
let strategyPanelRenderDeferred = false;
let strategyPanelInteractionUntil = 0;

const els = {
  form: document.getElementById("add-form"),
  input: document.getElementById("instrument-input"),
  options: document.getElementById("feed-options"),
  levelsInput: document.getElementById("levels-input"),
  strategyPanel: document.getElementById("strategy-panel"),
  available: document.getElementById("available"),
  ladders: document.getElementById("ladders"),
  statusText: document.getElementById("status-text"),
  statusDot: document.getElementById("status-dot"),
  themeToggle: document.getElementById("theme-toggle"),
};

const marketFilters = new window.MarketFilters(els.available);

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
}

els.themeToggle.addEventListener("click", () => {
  const current = document.documentElement.dataset.theme === "dark" ? "dark" : "light";
  applyTheme(current === "dark" ? "light" : "dark");
});
applyTheme("light");

window.setInterval(() => {
  if (strategies.size > 0) {
    renderStrategyPanel();
  }
}, 1000);

els.levelsInput.value = String(maxLevels);

els.levelsInput.addEventListener("input", () => {
  maxLevels = parseMaxLevels(els.levelsInput.value) || MIN_LEVELS;
  maxLevelsIsUserSet = true;
  els.levelsInput.value = String(maxLevels);
  syncUrlParams();
  renderLadders();
});

els.form.addEventListener("submit", event => {
  event.preventDefault();
  const instrument = canonicalInstrument(els.input.value);
  if (!instrument) return;
  ladders.add(instrument);
  els.input.value = "";
  syncUrlParams();
  renderLadders();
});

els.input.addEventListener("blur", () => {
  if (pendingAvailableRender) {
    renderAvailable();
  }
});

els.available.addEventListener("click", event => {
  const button = event.target.closest("button[data-feed]");
  if (!button) return;
  ladders.add(button.dataset.feed);
  syncUrlParams();
  renderLadders();
});

els.strategyPanel.addEventListener("input", event => {
  const control = event.target.closest("[data-strategy-control]");
  if (!control) return;
  updateStrategyDraftField(control.dataset.strategyId, control.dataset.strategyControl, event.target.value);
});

els.strategyPanel.addEventListener("change", event => {
  const control = event.target.closest("[data-strategy-control]");
  if (!control) return;
  const strategyId = control.dataset.strategyId;
  const field = control.dataset.strategyControl;
  updateStrategyDraftField(strategyId, field, event.target.value);
  if (field === "mode") {
    markStrategyPanelInteraction();
    sendStrategyControl(strategyId, { command: "set_mode", mode: event.target.value });
  }
});

els.strategyPanel.addEventListener("pointerdown", event => {
  if (event.target.closest("[data-strategy-control], button[data-strategy-action], .strategy-details summary")) {
    markStrategyPanelInteraction();
  }
});

els.strategyPanel.addEventListener("toggle", event => {
  const details = event.target.closest(".strategy-details");
  if (!details) return;
  strategyDetailsOpen.set(details.dataset.strategyId, details.open);
  markStrategyPanelInteraction();
}, true);

els.strategyPanel.addEventListener("click", event => {
  const button = event.target.closest("button[data-strategy-action]");
  if (!button) return;
  markStrategyPanelInteraction();
  const strategyId = button.dataset.strategyId;
  const action = button.dataset.strategyAction;
  const draft = draftForStrategy(strategyId);
  if (action === "set-drawdown") {
    sendStrategyControl(strategyId, {
      command: "set_drawdown_params",
      drawdown_reduce: Number(draft.drawdown_reduce),
      drawdown_shutdown: Number(draft.drawdown_shutdown),
    });
  } else if (action === "reset-hwm") {
    sendStrategyControl(strategyId, { command: "reset_high_water_mark" });
  }
});

els.strategyPanel.addEventListener("focusout", () => {
  window.setTimeout(() => {
    if (strategyPanelRenderDeferred && !strategyPanelHasActiveControl()) {
      renderStrategyPanel();
    }
  }, 0);
});

els.ladders.addEventListener("pointerdown", event => {
  if (event.button !== 0) return;
  removeLadderFromEvent(event);
});

els.ladders.addEventListener("click", event => {
  removeLadderFromEvent(event);
});

function canonicalInstrument(value) {
  return String(value || "").trim().toUpperCase();
}

function applySnapshot(snapshot) {
  if (snapshot.now_unix_ms != null && Number.isFinite(Number(snapshot.now_unix_ms))) {
    viewerClockOffsetMs = Date.now() - Number(snapshot.now_unix_ms);
  }
  serverBookDepth = parseMaxLevels(snapshot.book_depth) || serverBookDepth;
  if (!maxLevelsIsUserSet) {
    maxLevels = Math.min(DEFAULT_LEVELS, serverBookDepth);
    els.levelsInput.value = String(maxLevels);
    if (ladders.size > 0 && !urlHasParam(URL_PARAM_LEVELS)) {
      syncUrlParams();
    }
  }
  latestStatus = snapshot.status || latestStatus;
  for (const feed of snapshot.feeds || []) {
    feeds.set(feed.instrument, feed);
  }
  for (const book of snapshot.books || []) {
    books.set(book.instrument, book);
    if (!feeds.has(book.instrument)) {
      feeds.set(book.instrument, { instrument: book.instrument, feed_id: book.instrument, channel: "default" });
    }
  }
  for (const strategy of snapshot.strategies || []) {
    if (shouldApplyStrategyStatus(strategies.get(strategy.strategy_id), strategy)) {
      strategies.set(strategy.strategy_id, strategy);
      syncStrategyDraft(strategy);
    }
  }
  render();
}

function shouldApplyStrategyStatus(existing, incoming) {
  if (!existing) return true;
  if (existing.session_id !== incoming.session_id) return true;
  return Number(incoming.sequence ?? 0) >= Number(existing.sequence ?? 0);
}

function render() {
  renderStatus();
  renderStrategyPanel();
  renderAvailable();
  renderLadders();
}

function renderStrategyPanel() {
  if (strategyPanelHasActiveControl()) {
    strategyPanelRenderDeferred = true;
    return;
  }
  strategyPanelRenderDeferred = false;
  const items = Array.from(strategies.values()).sort((a, b) => a.strategy_id.localeCompare(b.strategy_id));
  els.strategyPanel.innerHTML = items.map(renderStrategyCard).join("");
}

function strategyPanelHasActiveControl() {
  const active = document.activeElement;
  return Boolean(active && els.strategyPanel.contains(active) && active.closest("[data-strategy-control]"))
    || Date.now() < strategyPanelInteractionUntil;
}

function markStrategyPanelInteraction() {
  strategyPanelInteractionUntil = Date.now() + 1000;
}

function renderStrategyCard(strategy) {
  const draft = draftForStrategy(strategy.strategy_id);
  const telemetry = strategyTelemetryStatus(strategy);
  const pnlValid = strategy.pnl_valuation_valid ? "valid" : "invalid";
  const openOrders = (strategy.active_orders || []).length;
  const submitActionsSent = strategy.submit_actions_sent ?? 0;
  const cancelActionsSent = strategy.cancel_actions_sent ?? 0;
  const detailsOpen = strategyDetailsOpen.get(strategy.strategy_id) ? " open" : "";
  const actors = (strategy.actors || []).map(actor => `<tr>
    <td>${escapeHtml(actor.actor_id)}</td>
    <td>${escapeHtml(actor.instrument)}</td>
    <td>${escapeHtml(actor.valuation)}</td>
    <td>${actor.fair_value_is_valid ? formatMaybeNumber(actor.fair_value_number) : "invalid"}</td>
  </tr>`).join("");
  return `<section class="strategy-card">
    <div class="strategy-header">
      <div class="strategy-identity">
        <span class="strategy-title">${escapeHtml(strategy.strategy_id)}</span>
        <span class="mode-badge">${escapeHtml(strategy.mode)}</span>
        <span class="telemetry-badge ${telemetry.className}" title="${escapeHtml(telemetry.title)}">${escapeHtml(telemetry.label)}</span>
      </div>
      <div class="strategy-control strategy-mode-control">
        <select data-strategy-id="${escapeHtml(strategy.strategy_id)}" data-strategy-control="mode"${strategyControlBusy.has(strategy.strategy_id) ? " disabled" : ""}>
          ${["Normal", "ReducePosition", "Stopped"].map(mode => `<option value="${mode}"${draft.mode === mode ? " selected" : ""}>${mode}</option>`).join("")}
        </select>
      </div>
    </div>
    <div class="strategy-metrics">
      ${metric("PnL", formatMaybeNumber(strategy.pnl))}
      ${metric("Position", formatMaybeNumber(strategy.position))}
      ${metric("Fair Value", `${pnlValid} ${formatMaybeNumber(strategy.fair_value)}`)}
      ${metric("Open Orders", String(openOrders))}
      ${metric("Submits", formatInteger(submitActionsSent))}
      ${metric("Cancels", formatInteger(cancelActionsSent))}
    </div>
    <details class="strategy-details" data-strategy-id="${escapeHtml(strategy.strategy_id)}"${detailsOpen}>
      <summary>Risk and details</summary>
      <div class="strategy-details-body">
        <div class="strategy-metrics strategy-secondary-metrics">
          ${metric("Seq", formatInteger(strategy.sequence))}
          ${metric("Last Seen", telemetry.ageLabel)}
          ${metric("High Water", formatMaybeNumber(strategy.high_water_mark))}
          ${metric("Drawdown", formatMaybeNumber(strategy.drawdown))}
        </div>
        <div class="strategy-controls strategy-risk-controls">
          <div class="strategy-control">
            <label>Drawdown Reduce</label>
            <input type="number" step="any" inputmode="decimal" value="${escapeHtml(draft.drawdown_reduce)}" data-strategy-id="${escapeHtml(strategy.strategy_id)}" data-strategy-control="drawdown_reduce">
          </div>
          <div class="strategy-control">
            <label>Drawdown Shutdown</label>
            <input type="number" step="any" inputmode="decimal" value="${escapeHtml(draft.drawdown_shutdown)}" data-strategy-id="${escapeHtml(strategy.strategy_id)}" data-strategy-control="drawdown_shutdown">
          </div>
          <button type="button" data-strategy-id="${escapeHtml(strategy.strategy_id)}" data-strategy-action="set-drawdown"${strategyControlBusy.has(strategy.strategy_id) ? " disabled" : ""}>Apply</button>
          <button type="button" data-strategy-id="${escapeHtml(strategy.strategy_id)}" data-strategy-action="reset-hwm"${strategyControlBusy.has(strategy.strategy_id) ? " disabled" : ""}>Reset HWM</button>
        </div>
        ${actors ? `<table class="actor-table">
          <thead><tr><th>Actor</th><th>Instrument</th><th>Valuation</th><th>Fair Value</th></tr></thead>
          <tbody>${actors}</tbody>
        </table>` : ""}
      </div>
    </details>
  </section>`;
}

function metric(label, value) {
  return `<div class="metric"><div class="metric-label">${escapeHtml(label)}</div><div class="metric-value">${escapeHtml(value)}</div></div>`;
}

function strategyTelemetryStatus(strategy) {
  const received = Number(strategy.received_unix_ms ?? 0);
  if (!Number.isFinite(received) || received <= 0) {
    return {
      label: "Unknown",
      className: "telemetry-unknown",
      ageLabel: "unknown",
      title: "No strategy telemetry receive time",
    };
  }
  const ageMs = Math.max(0, currentViewerUnixMs() - received);
  const ageLabel = `${formatDuration(ageMs)} ago`;
  if (ageMs <= STRATEGY_STALE_MS) {
    return {
      label: "Live",
      className: "telemetry-live",
      ageLabel,
      title: `Strategy telemetry received ${ageLabel}`,
    };
  }
  if (ageMs <= STRATEGY_OFFLINE_MS) {
    return {
      label: "Stale",
      className: "telemetry-stale",
      ageLabel,
      title: `Strategy telemetry received ${ageLabel}`,
    };
  }
  return {
    label: "Offline",
    className: "telemetry-offline",
    ageLabel,
    title: `Strategy telemetry received ${ageLabel}`,
  };
}

function currentViewerUnixMs() {
  return Date.now() - viewerClockOffsetMs;
}

function updateStrategyDraftField(strategyId, field, value) {
  const draft = draftForStrategy(strategyId);
  draft[field] = value;
  draft.dirty = { ...(draft.dirty || {}), [field]: true };
  strategyControlDrafts.set(strategyId, draft);
}

function syncStrategyDraft(strategy) {
  const fresh = draftFromStrategyStatus(strategy);
  const existing = strategyControlDrafts.get(strategy.strategy_id);
  if (!existing) {
    strategyControlDrafts.set(strategy.strategy_id, fresh);
    return;
  }
  const dirty = existing.dirty || {};
  strategyControlDrafts.set(strategy.strategy_id, {
    mode: dirty.mode ? existing.mode : fresh.mode,
    drawdown_reduce: dirty.drawdown_reduce ? existing.drawdown_reduce : fresh.drawdown_reduce,
    drawdown_shutdown: dirty.drawdown_shutdown ? existing.drawdown_shutdown : fresh.drawdown_shutdown,
    dirty,
  });
}

function draftFromStrategyStatus(strategy) {
  return {
    mode: settableMode(strategy.mode),
    drawdown_reduce: String(strategy.drawdown_reduce ?? ""),
    drawdown_shutdown: String(strategy.drawdown_shutdown ?? ""),
    dirty: {},
  };
}

function draftForStrategy(strategyId) {
  const strategy = strategies.get(strategyId) || {};
  if (!strategyControlDrafts.has(strategyId)) {
    syncStrategyDraft(strategy);
  }
  return strategyControlDrafts.get(strategyId) || draftFromStrategyStatus(strategy);
}

function settableMode(mode) {
  if (mode === "ReducePosition" || mode === "ReducePositionPaused") return "ReducePosition";
  if (mode === "Stopped") return "Stopped";
  return "Normal";
}

async function sendStrategyControl(strategyId, payload) {
  if (strategyControlBusy.has(strategyId)) return;
  strategyControlBusy.add(strategyId);
  renderStrategyPanel();
  const appliedFields = strategyControlFieldsForPayload(payload);
  try {
    const response = await fetch("/strategy-control", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ strategy_id: strategyId, ...payload }),
    });
    const body = await parseControlResponse(response);
    if (body.status) {
      body.status.received_unix_ms = currentViewerUnixMs();
      strategies.set(body.status.strategy_id, body.status);
    }
    if (!response.ok || !body.accepted) {
      window.alert(body.message || "strategy control rejected");
    } else {
      clearStrategyDraftDirtyFields(strategyId, appliedFields);
      if (body.status) {
        syncStrategyDraft(body.status);
      }
    }
  } catch (error) {
    window.alert(String(error));
  } finally {
    strategyControlBusy.delete(strategyId);
    render();
  }
}

async function parseControlResponse(response) {
  const text = await response.text();
  if (!text.trim()) {
    return { accepted: response.ok, message: response.statusText || `HTTP ${response.status}` };
  }
  try {
    return JSON.parse(text);
  } catch (_) {
    return { accepted: false, message: text.trim() || response.statusText || `HTTP ${response.status}` };
  }
}

function strategyControlFieldsForPayload(payload) {
  if (payload.command === "set_mode") return ["mode"];
  if (payload.command === "set_drawdown_params") return ["drawdown_reduce", "drawdown_shutdown"];
  return [];
}

function clearStrategyDraftDirtyFields(strategyId, fields) {
  const draft = strategyControlDrafts.get(strategyId);
  if (!draft || fields.length === 0) return;
  const dirty = { ...(draft.dirty || {}) };
  for (const field of fields) {
    delete dirty[field];
  }
  draft.dirty = dirty;
  strategyControlDrafts.set(strategyId, draft);
}

function renderStatus() {
  const label = latestStatus.connection || "unknown";
  els.statusText.textContent = `${label}: ${latestStatus.message || ""}`;
  els.statusDot.classList.toggle("connected", label === "connected");
}

function renderAvailable() {
  const instruments = Array.from(feeds.keys()).sort();
  const feedListKey = instruments.join("\n");
  if (feedListKey !== renderedDatalistKey && document.activeElement === els.input) {
    pendingAvailableRender = true;
  } else if (feedListKey !== renderedDatalistKey) {
    els.options.innerHTML = instruments.map(instrument => `<option value="${escapeHtml(instrument)}"></option>`).join("");
    renderedDatalistKey = feedListKey;
    pendingAvailableRender = false;
  }

  marketFilters.update(instruments);
}

function renderLadders() {
  const instruments = Array.from(ladders);
  if (instruments.length === 0) {
    if (!emptyLaddersRendered) {
      els.ladders.innerHTML = `<div class="empty">0 ladders</div>`;
      emptyLaddersRendered = true;
    }
    return;
  }
  emptyLaddersRendered = false;
  els.ladders.innerHTML = instruments.map(renderLadder).join("");
}

function removeLadderFromEvent(event) {
  const button = event.target.closest("button.remove[data-instrument]");
  if (!button) return;
  event.preventDefault();
  event.stopPropagation();
  ladders.delete(button.dataset.instrument);
  syncUrlParams();
  renderLadders();
}

function renderLadder(instrument) {
  const book = books.get(instrument);
  const feed = feeds.get(instrument) || {};
  const channel = (feed.channel || "").trim();
  const meta = [
    channel && channel.toLowerCase() !== "default" ? channel : null,
    book?.publisher_sequence != null ? `seq ${book.publisher_sequence}` : null,
    book?.spread_bps != null ? `${formatNumber(book.spread_bps, 2)} bps` : null,
    book?.mid != null ? `mid ${formatPrice(book.mid)}` : null,
  ].filter(Boolean).join(" · ");
  const body = book ? renderBookRows(book) : `<div class="waiting">waiting for data</div>`;
  return `<section class="ladder">
    <div class="ladder-header">
      <div class="instrument">${escapeHtml(instrument)}</div>
      <button class="remove" type="button" data-instrument="${escapeHtml(instrument)}" title="Remove ladder" aria-label="Remove ladder">×</button>
      <div class="ladder-meta">${escapeHtml(meta || feed.feed_id || "")}</div>
    </div>
    ${body}
  </section>`;
}

function renderBookRows(book) {
  const depth = maxLevels || serverBookDepth;
  const asks = (book.asks || []).slice(0, depth).reverse();
  const bids = (book.bids || []).slice(0, depth);
  const levels = [...asks, ...bids];
  const orderLevels = orderLevelsForInstrument(book.instrument);
  const hasOrders = orderLevels.size > 0;
  const qtyFractionDigits = maxFractionDigits(levels, level => formatQuantity(level.quantity));
  const priceFractionDigits = maxFractionDigits(levels, level => formatPrice(level.price));
  const orderFractionDigits = maxFractionDigits(orderLevelQuantities(orderLevels), value => formatQuantity(value));
  const maxQty = Math.max(1, ...asks.map(l => l.quantity || 0), ...bids.map(l => l.quantity || 0));
  return `<div class="book-scroll"><table class="book-table${hasOrders ? " has-orders" : ""}">
    <thead><tr><th class="qty">Qty</th><th class="price">Price</th>${hasOrders ? `<th class="orders">Orders</th>` : ""}<th class="depth">Depth</th></tr></thead>
    <tbody>
      ${asks.map(level => renderLevel(level, maxQty, "ask-row", "sell", qtyFractionDigits, priceFractionDigits, orderFractionDigits, orderLevels, hasOrders)).join("")}
      <tr class="mid-row"><td colspan="${hasOrders ? 4 : 3}">${midLabel(book)}</td></tr>
      ${bids.map(level => renderLevel(level, maxQty, "bid-row", "buy", qtyFractionDigits, priceFractionDigits, orderFractionDigits, orderLevels, hasOrders)).join("")}
    </tbody>
  </table></div>`;
}

function renderLevel(level, maxQty, cls, side, qtyFractionDigits, priceFractionDigits, orderFractionDigits, orderLevels, hasOrders) {
  const width = Math.max(2, Math.min(100, (Number(level.quantity || 0) / maxQty) * 100));
  const order = orderLevels.get(orderKey(side, level.price));
  return `<tr class="${cls}">
    <td class="qty">${renderAlignedNumber(formatQuantity(level.quantity), qtyFractionDigits)}</td>
    <td class="price">${renderAlignedNumber(formatPrice(level.price), priceFractionDigits)}</td>
    ${hasOrders ? `<td class="orders">${order ? renderOrderLevel(order, orderFractionDigits) : ""}</td>` : ""}
    <td class="depth"><span class="bar" style="width:${width}%"></span></td>
  </tr>`;
}

const ORDER_STATE_ORDER = ["submitted", "live", "pending_cancel"];

function orderLevelsForInstrument(instrument) {
  const levels = new Map();
  for (const strategy of strategies.values()) {
    for (const order of strategy.active_orders || []) {
      if (canonicalInstrument(order.instrument) !== canonicalInstrument(instrument)) continue;
      const remaining = Number(order.remaining_quantity ?? order.quantity ?? 0);
      if (!Number.isFinite(remaining) || remaining <= 0) continue;
      const side = String(order.side || "").toLowerCase();
      const key = orderKey(side, order.price);
      const current = levels.get(key) || emptyOrderLevel();
      const state = orderDisplayState(order.status);
      current.quantity += remaining;
      current.count += 1;
      current.states[state].quantity += remaining;
      current.states[state].count += 1;
      levels.set(key, current);
    }
  }
  return levels;
}

function emptyOrderLevel() {
  return {
    quantity: 0,
    count: 0,
    states: {
      submitted: { quantity: 0, count: 0 },
      live: { quantity: 0, count: 0 },
      pending_cancel: { quantity: 0, count: 0 },
    },
  };
}

function orderDisplayState(status) {
  const normalized = String(status || "").toLowerCase();
  if (normalized === "pending_submit" || normalized === "submitted") return "submitted";
  if (normalized === "pending_cancel" || normalized === "pending-cancel") return "pending_cancel";
  return "live";
}

function orderLevelQuantities(orderLevels) {
  const quantities = [];
  for (const level of orderLevels.values()) {
    for (const state of ORDER_STATE_ORDER) {
      const quantity = level.states[state].quantity;
      if (quantity > 0) quantities.push(quantity);
    }
  }
  return quantities;
}

function renderOrderLevel(order, fractionDigits) {
  const entries = ORDER_STATE_ORDER
    .map(state => renderOrderState(state, order.states[state], fractionDigits))
    .filter(Boolean)
    .join("");
  return entries ? `<span class="order-stack">${entries}</span>` : "";
}

function renderOrderState(state, bucket, fractionDigits) {
  if (!bucket || bucket.quantity <= 0) return "";
  const quantity = renderAlignedNumber(formatQuantity(bucket.quantity), fractionDigits);
  const label = orderStateLabel(state);
  const cancelMark = state === "pending_cancel"
    ? `<span class="order-cancel-box" aria-label="Pending cancel">C</span>`
    : "";
  return `<span class="order-entry order-${state.replace("_", "-")}" title="${escapeHtml(label)}">${cancelMark}<span class="order-qty">${quantity}</span></span>`;
}

function orderStateLabel(state) {
  if (state === "submitted") return "Submitted, waiting for acknowledgement";
  if (state === "pending_cancel") return "Pending cancel acknowledgement";
  return "Submit acknowledged";
}

function orderKey(side, price) {
  return `${side}|${formatPrice(price)}`;
}

function midLabel(book) {
  const parts = [];
  if (book.spread_bps != null) parts.push(`${formatNumber(book.spread_bps, 2)} bps`);
  if (book.mid != null) parts.push(`mid ${formatPrice(book.mid)}`);
  return escapeHtml(parts.join(" · ") || "spread");
}

function formatPrice(value) {
  return formatNumber(value, priceDecimals(value));
}

function formatQuantity(value) {
  return formatNumber(value, quantityDecimals(value));
}

function formatMaybeNumber(value) {
  if (value == null || !Number.isFinite(Number(value))) return "";
  return formatNumber(value, quantityDecimals(value));
}

function formatInteger(value) {
  if (value == null || !Number.isFinite(Number(value))) return "";
  return String(Math.trunc(Number(value)));
}

function formatDuration(ms) {
  const seconds = Math.max(0, Math.floor(Number(ms) / 1000));
  if (seconds <= 0) return "now";
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  return `${hours}h`;
}

function formatNumber(value, decimals) {
  if (!Number.isFinite(Number(value))) return "";
  return Number(value).toFixed(decimals).replace(/[.]?0+$/, "");
}

function maxFractionDigits(values, formatter) {
  return values.reduce((max, value) => {
    const formatted = formatter(value);
    const decimalIndex = formatted.indexOf(".");
    return Math.max(max, decimalIndex === -1 ? 0 : formatted.length - decimalIndex - 1);
  }, 0);
}

function renderAlignedNumber(formatted, fractionDigits) {
  if (!formatted) return "";
  const [integer, fraction = ""] = formatted.split(".");
  if (fractionDigits <= 0) {
    return `<span class="number"><span class="number-int">${escapeHtml(integer)}</span></span>`;
  }
  const dotClass = fraction ? "number-dot" : "number-dot number-placeholder";
  return `<span class="number number-decimal" style="--fraction-ch:${fractionDigits}ch"><span class="number-int">${escapeHtml(integer)}</span><span class="${dotClass}">.</span><span class="number-frac">${escapeHtml(fraction)}</span></span>`;
}

function priceDecimals(value) {
  const abs = Math.abs(Number(value));
  if (abs >= 1000) return 2;
  if (abs >= 1) return 5;
  return 8;
}

function quantityDecimals(value) {
  const abs = Math.abs(Number(value));
  if (abs >= 1000) return 1;
  if (abs >= 1) return 4;
  return 6;
}

function initialMaxLevels() {
  return parseMaxLevels(new URLSearchParams(window.location.search).get(URL_PARAM_LEVELS)) || DEFAULT_LEVELS;
}

function initialMarkets() {
  const params = new URLSearchParams(window.location.search);
  const rawMarkets = [
    params.get(URL_PARAM_MARKETS) || "",
    ...params.getAll("market"),
  ];
  return rawMarkets
    .flatMap(value => String(value).split(","))
    .map(canonicalInstrument)
    .filter(Boolean);
}

function parseMaxLevels(value) {
  const parsed = Number.parseInt(String(value ?? ""), 10);
  if (!Number.isFinite(parsed)) return null;
  return Math.max(MIN_LEVELS, Math.min(MAX_LEVELS, parsed));
}

function syncUrlParams() {
  const url = new URL(window.location.href);
  const levels = maxLevels || serverBookDepth;
  if (levels) {
    url.searchParams.set(URL_PARAM_LEVELS, String(levels));
  }
  const markets = Array.from(ladders);
  if (markets.length > 0) {
    url.searchParams.set(URL_PARAM_MARKETS, markets.join(","));
  } else {
    url.searchParams.delete(URL_PARAM_MARKETS);
  }
  url.searchParams.delete("market");
  if (url.href !== window.location.href) {
    window.history.replaceState(null, "", url);
  }
}

function urlHasParam(name) {
  return new URLSearchParams(window.location.search).has(name);
}

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, ch => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    "\"": "&quot;",
    "'": "&#39;",
  }[ch]));
}

const events = new EventSource("/events");
events.addEventListener("snapshot", event => applySnapshot(JSON.parse(event.data)));
events.addEventListener("books", event => applySnapshot(JSON.parse(event.data)));
events.addEventListener("status", event => applySnapshot(JSON.parse(event.data)));
events.addEventListener("strategies", event => applySnapshot(JSON.parse(event.data)));
events.onerror = () => {
  latestStatus = { connection: "disconnected", message: "event stream reconnecting" };
  renderStatus();
};
</script>
</body>
</html>
"#
);
