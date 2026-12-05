from __future__ import annotations

import html

from ._assets import _asset_text

def _viewer_html(title: str) -> str:
    title_html = html.escape(title)
    order_book_js = _asset_text("order_book.js")
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title_html}</title>
<style>
:root {{
  color-scheme: light;
  --bg: #f7f8fb;
  --panel: #ffffff;
  --line: #d9dee8;
  --text: #1f2937;
  --muted: #697386;
  --bid: #2563eb;
  --ask: #b42318;
  --accent: #315c96;
  --accent-soft: #e8f0fb;
  --action-submit: #7c3aed;
  --action-cancel: #b45309;
  --action-ioc-submit: #0e7490;
  --fill: #9333ea;
  --event-bid: #2563eb;
  --event-bid-soft: rgba(37, 99, 235, 0.12);
  --event-bid-muted: rgba(37, 99, 235, 0.56);
  --event-bid-muted-soft: rgba(37, 99, 235, 0.07);
  --event-ask: #dc2626;
  --event-ask-soft: rgba(220, 38, 38, 0.12);
  --event-ask-muted: rgba(220, 38, 38, 0.56);
  --event-ask-muted-soft: rgba(220, 38, 38, 0.07);
  --event-fill-buy: #16a34a;
  --event-fill-buy-soft: rgba(22, 163, 74, 0.12);
  --event-fill-sell: #9333ea;
  --event-fill-sell-soft: rgba(147, 51, 234, 0.12);
  --button-bg: #ffffff;
  --chart-bg: #ffffff;
  --changed-bg: #e8f0fb;
  --grid: #c7d0df;
  --nav-bg: #f4f7fb;
  --nav-line: #d7deea;
  --nav-shadow: rgba(17, 24, 39, 0.08);
  --row-bg: #ffffff;
  --soft-line: #edf0f5;
  --signal-key-bg: #f8fafc;
  --signal-key-line: #dbe2ee;
  --selected-update-bg: #fff9df;
  --selected-update-line: #d7b85b;
  --selected-update-shadow: rgba(215, 184, 91, 0.16);
  --updating-bg: #fffdf0;
  --updating-line: #d6b84f;
  --updating-shadow: rgba(214, 184, 79, 0.24);
  --both-level-bg: #fff7ed;
  --both-level-line: #f59e0b;
  --both-level-text: #92400e;
  --book-header-height: 28px;
  --book-level-height: 24px;
  --book-visible-levels: 30;
  --book-viewport-height: 748px;
}}
:root[data-theme="dark"] {{
  color-scheme: dark;
  --bg: #0f172a;
  --panel: #111827;
  --line: #334155;
  --text: #e5e7eb;
  --muted: #94a3b8;
  --bid: #93c5fd;
  --ask: #fca5a5;
  --accent: #93c5fd;
  --accent-soft: #1e3a5f;
  --action-submit: #c4b5fd;
  --action-cancel: #fbbf24;
  --action-ioc-submit: #67e8f9;
  --fill: #c084fc;
  --event-bid: #60a5fa;
  --event-bid-soft: rgba(96, 165, 250, 0.16);
  --event-bid-muted: rgba(96, 165, 250, 0.58);
  --event-bid-muted-soft: rgba(96, 165, 250, 0.09);
  --event-ask: #f87171;
  --event-ask-soft: rgba(248, 113, 113, 0.16);
  --event-ask-muted: rgba(248, 113, 113, 0.58);
  --event-ask-muted-soft: rgba(248, 113, 113, 0.09);
  --event-fill-buy: #4ade80;
  --event-fill-buy-soft: rgba(74, 222, 128, 0.14);
  --event-fill-sell: #c084fc;
  --event-fill-sell-soft: rgba(192, 132, 252, 0.15);
  --button-bg: #172033;
  --chart-bg: #0f172a;
  --changed-bg: #1e3a5f;
  --grid: #64748b;
  --nav-bg: #172033;
  --nav-line: #334155;
  --nav-shadow: rgba(0, 0, 0, 0.28);
  --row-bg: #111827;
  --soft-line: #243247;
  --signal-key-bg: #0f172a;
  --signal-key-line: #334155;
  --selected-update-bg: #2f2a1a;
  --selected-update-line: #a98b2e;
  --selected-update-shadow: rgba(169, 139, 46, 0.16);
  --updating-bg: #3b3112;
  --updating-line: #a88722;
  --updating-shadow: rgba(168, 135, 34, 0.24);
  --both-level-bg: rgba(251, 191, 36, 0.14);
  --both-level-line: #fbbf24;
  --both-level-text: #fcd34d;
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0;
  background: var(--bg);
  color: var(--text);
  display: flex;
  flex-direction: column;
  font: 13px/1.4 ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
  height: 100vh;
  overflow: hidden;
}}
header {{
  flex: 0 0 auto;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 10px 14px;
  border-bottom: 1px solid var(--line);
  background: var(--panel);
  position: sticky;
  top: 0;
  z-index: 2;
}}
button {{
  width: 34px;
  height: 30px;
  border: 1px solid var(--line);
  background: var(--button-bg);
  color: var(--text);
  border-radius: 6px;
  font-size: 16px;
  cursor: pointer;
}}
button:hover {{ border-color: var(--accent); background: var(--accent-soft); }}
button:disabled {{ opacity: 0.35; cursor: default; }}
.toolbar {{
  display: grid;
  grid-template-columns: auto auto auto;
  align-items: center;
  gap: 10px;
}}
.packet-navigator {{
  background: var(--nav-bg);
  border: 1px solid var(--nav-line);
  border-radius: 8px;
  box-shadow: 0 1px 2px var(--nav-shadow);
  padding: 8px 10px;
}}
.packet-navigator button {{
  border-color: var(--grid);
  font-size: 20px;
  font-weight: 750;
  height: 38px;
  width: 46px;
}}
.packet-navigator .update-step {{
  font-size: 18px;
  height: 30px;
  width: 38px;
}}
.nav-stack {{
  display: grid;
  gap: 4px;
}}
.status {{ color: var(--muted); white-space: nowrap; }}
.header-actions {{
  align-items: center;
  display: flex;
  gap: 10px;
  justify-content: flex-end;
}}
.theme-toggle {{
  align-items: center;
  background: var(--nav-bg);
  border: 1px solid var(--nav-line);
  border-radius: 6px;
  color: var(--muted);
  display: inline-flex;
  cursor: pointer;
  height: 30px;
  justify-content: center;
  padding: 0;
  position: relative;
  width: 34px;
}}
.theme-toggle:hover {{ border-color: var(--accent); background: var(--accent-soft); }}
.theme-toggle input {{
  cursor: pointer;
  inset: 0;
  margin: 0;
  opacity: 0;
  position: absolute;
}}
.moon-icon {{
  background: var(--muted);
  border-radius: 999px;
  display: inline-block;
  height: 14px;
  position: relative;
  width: 14px;
}}
.moon-icon::after {{
  background: var(--nav-bg);
  border-radius: 999px;
  content: "";
  height: 13px;
  left: 5px;
  position: absolute;
  top: -1px;
  width: 13px;
}}
.theme-toggle input:checked + .moon-icon {{ background: var(--accent); }}
.theme-toggle input:focus-visible + .moon-icon {{ outline: 2px solid var(--accent); outline-offset: 3px; }}
.frame-meta {{
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-top: 6px;
}}
.frame-timestamp {{
  background: var(--signal-key-bg);
  border: 1px solid var(--signal-key-line);
  border-radius: 6px;
  color: var(--text);
  display: inline-flex;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 16px;
  font-weight: 650;
  line-height: 1.25;
  max-width: 100%;
  overflow-wrap: anywhere;
  padding: 5px 8px;
  white-space: normal;
}}
main {{
  flex: 1 1 auto;
  display: grid;
  grid-template-columns: minmax(320px, max-content) minmax(520px, 1fr);
  gap: 12px;
  min-height: 0;
  overflow: hidden;
  padding: 12px;
  align-items: stretch;
}}
section {{
  background: var(--panel);
  border: 1px solid var(--line);
  border-radius: 8px;
  min-width: 0;
}}
section[hidden] {{ display: none; }}
.order-book-layout {{
  display: grid;
  grid-template-columns: max-content max-content;
  gap: 12px;
  align-items: flex-start;
  justify-content: start;
  min-height: 0;
  overflow: auto;
  width: max-content;
  max-width: min(64vw, calc(100vw - 24px));
  padding-bottom: 2px;
}}
.order-book-group {{
  display: grid;
  gap: 7px;
  min-width: 0;
}}
.book-group-body {{
  display: grid;
  gap: 12px;
}}
.traded-book-group .book-group-body {{
  grid-auto-columns: max-content;
  grid-auto-flow: column;
}}
.reference-book-group .book-group-body {{
  display: grid;
  gap: 12px;
  grid-auto-columns: max-content;
  grid-auto-flow: column;
  grid-template-rows: repeat(var(--reference-book-row-count, 1), max-content);
  max-height: calc(100vh - 154px);
  width: max-content;
  max-width: calc(100vw - 24px);
  overflow: auto;
}}
.reference-book-group .order-book-panel {{
  display: block;
  margin: 0;
}}
.book-group-body.aligned-books .book-scroll.shared-scroll-follower {{
  overflow: hidden;
  scrollbar-width: none;
}}
.book-group-body.aligned-books .book-scroll.shared-scroll-follower::-webkit-scrollbar {{
  display: none;
}}
.order-book-panel {{
  width: calc(var(--book-panel-width, 40ch) + 46px);
  overflow: hidden;
  transition: background 120ms ease, border-color 120ms ease, box-shadow 120ms ease;
}}
.order-book-panel.updating {{
  background: var(--updating-bg);
  border-color: var(--updating-line);
  box-shadow: 0 0 0 2px var(--updating-shadow) inset;
}}
.order-book-panel.updating th {{ background: var(--updating-bg); }}
.book-instrument {{ overflow-wrap: anywhere; }}
.strategy-position {{
  background: var(--signal-key-bg);
  border: 1px solid var(--signal-key-line);
  border-radius: 999px;
  color: var(--text);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
  font-weight: 700;
  margin-left: auto;
  padding: 2px 7px;
  white-space: nowrap;
}}
.strategy-position[hidden] {{ display: none; }}
.section-title {{
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 9px 10px;
  border-bottom: 1px solid var(--line);
  font-weight: 650;
}}
.collapse-toggle {{
  border-radius: 4px;
  pointer-events: none;
  font-size: 13px;
  height: 22px;
  line-height: 1;
  width: 24px;
}}
.collapsible-panel > .section-title {{
  cursor: pointer;
}}
.collapsible-panel.collapsed .content {{
  display: none;
}}
.collapsible-panel.collapsed .section-title {{
  border-bottom: 0;
}}
.content {{ padding: 10px; }}
.label {{ color: var(--muted); font-size: 11px; }}
.value {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; overflow-wrap: anywhere; }}
.progress {{
  display: grid;
  gap: 1px;
  color: var(--text);
  font-weight: 650;
  min-width: 148px;
  text-align: center;
}}
.book-controls {{
  display: flex;
  align-items: center;
  gap: 8px;
  color: var(--muted);
  font-size: 12px;
  font-weight: 500;
}}
.global-book-controls {{ margin-top: 4px; }}
.toggle {{
  display: inline-flex;
  align-items: center;
  gap: 5px;
  white-space: nowrap;
}}
.toggle input {{
  margin: 0;
}}
.book-scroll {{
  height: var(--book-viewport-height);
  max-height: var(--book-viewport-height);
  overflow: auto;
  padding: 0 10px 10px;
  position: relative;
}}
.book-marker-layer {{
  position: absolute;
  left: 10px;
  right: 10px;
  top: 0;
  pointer-events: none;
  z-index: 2;
}}
.signal-marker {{
  position: absolute;
  left: 0;
  right: 0;
  border-top: 2px solid var(--signal-color);
}}
.action-marker {{
  position: absolute;
  left: 0;
  right: 0;
  border-top: 2px dashed var(--action-color);
}}
.action-marker-label {{
  background: var(--panel);
  border: 1px solid var(--line);
  border-radius: 4px;
  color: var(--text);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 10px;
  line-height: 1.2;
  max-width: calc(100% - 8px);
  overflow: hidden;
  padding: 1px 4px;
  position: absolute;
  right: 4px;
  text-overflow: ellipsis;
  top: 0;
  transform: translateY(-50%);
  white-space: nowrap;
}}
table {{
  width: max-content;
  min-width: 100%;
  border-collapse: separate;
  border-spacing: 0;
  table-layout: auto;
}}
.book-col-qty {{ width: var(--book-qty-width, 12ch); }}
.book-col-price {{ width: var(--book-price-width, 10ch); }}
.book-col-orders {{ width: var(--book-order-width, 10ch); }}
th, td {{
  border-bottom: 1px solid var(--soft-line);
  height: var(--book-level-height);
  line-height: 16px;
  padding: 3px 4px;
  text-align: right;
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}}
td {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }}
.orders-cell {{
  min-width: var(--book-order-width, 10ch);
  text-align: center;
  vertical-align: middle;
}}
.order-entry {{
  align-items: center;
  display: inline-flex;
  gap: 3px;
}}
.order-stack {{
  align-items: center;
  display: inline-flex;
  gap: 2px;
}}
.order-id-box,
.order-submit-box,
.order-cancel-box,
.order-size-box,
.order-fill-box {{
  border: 1px solid var(--order-color);
  border-radius: 4px;
  color: var(--order-color);
  display: inline-block;
  font-size: 10px;
  font-weight: 700;
  line-height: 1.15;
  min-width: 32px;
  padding: 1px 4px;
  text-align: center;
}}
.order-id-box {{
  background: color-mix(in srgb, var(--order-color) 6%, transparent);
  font-size: 9px;
  min-width: 18px;
  padding-inline: 3px;
}}
.order-cancel-box {{
  background: color-mix(in srgb, var(--order-color) 8%, transparent);
  min-width: 16px;
  padding-inline: 3px;
}}
.order-submit-box {{
  background: color-mix(in srgb, var(--order-color) 8%, transparent);
  min-width: 16px;
  opacity: 0.5;
  padding-inline: 3px;
}}
.order-fill-box {{
  background: color-mix(in srgb, var(--order-color) 12%, transparent);
}}
.order-entry.pending-submit .order-id-box,
.order-entry.pending-submit .order-submit-box,
.order-entry.pending-submit .order-size-box,
.order-entry.pending-submit .order-fill-box {{
  opacity: 0.5;
}}
.order-entry.pending-cancel .order-id-box,
.order-entry.pending-cancel .order-submit-box,
.order-entry.pending-cancel .order-size-box,
.order-entry.pending-cancel .order-fill-box {{
  opacity: 0.35;
}}
.order-entry.pending-cancel .order-cancel-box {{
  opacity: 0.75;
}}
.quantity-value {{
  display: inline-grid;
  grid-template-columns:
    var(--book-qty-int-width, auto)
    var(--book-qty-dot-width, 0ch)
    var(--book-qty-frac-width, 0ch);
  justify-content: end;
  width: var(--book-qty-width, auto);
}}
.quantity-int {{ text-align: right; }}
.quantity-dot {{ text-align: center; }}
.quantity-dot.empty {{ visibility: hidden; }}
.quantity-frac {{ text-align: left; }}
thead tr {{ height: var(--book-header-height); }}
tbody tr {{ height: var(--book-level-height); }}
th {{
  color: var(--muted);
  font-weight: 600;
  height: var(--book-header-height);
  position: sticky;
  top: 0;
  z-index: 4;
  background: var(--panel);
  box-shadow: 0 1px 0 var(--soft-line);
}}
.bid {{ color: var(--bid); }}
.ask {{ color: var(--ask); }}
.book-bid-start td {{ border-top: 1px solid var(--line); }}
.book-both-sided td {{
  box-shadow: inset 0 1px 0 var(--both-level-line), inset 0 -1px 0 var(--both-level-line);
}}
.book-both-price {{
  background: var(--both-level-bg);
  color: var(--text);
  font-weight: 800;
  position: relative;
}}
.book-both-price::before,
.book-both-price::after {{
  border-radius: 999px;
  bottom: 4px;
  content: "";
  pointer-events: none;
  position: absolute;
  top: 4px;
  width: 2px;
}}
.book-both-price::before {{
  background: var(--bid);
  left: 0;
}}
.book-both-price::after {{
  background: var(--ask);
  right: 0;
}}
.book-both-quantity {{
  background: color-mix(in srgb, var(--both-level-bg) 55%, transparent);
}}
.update-grid {{
  display: grid;
  grid-template-columns: minmax(130px, 0.34fr) minmax(0, 1fr);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}}
.update-key,
.update-value {{
  border-bottom: 1px solid var(--soft-line);
  padding: 5px 6px;
  text-align: left;
  overflow-wrap: anywhere;
}}
.update-key {{ color: var(--muted); }}
.market-update-list {{
  display: grid;
  gap: 8px;
}}
.market-update-row {{
  background: var(--row-bg);
  border: 1px solid var(--soft-line);
  border-radius: 6px;
  color: var(--text);
  cursor: pointer;
  display: grid;
  font-size: 11px;
  gap: 4px;
  height: auto;
  padding: 6px;
  text-align: left;
  width: 100%;
}}
.market-update-row:hover {{
  border-color: var(--accent);
  background: var(--accent-soft);
}}
.market-update-row.selected {{
  background: var(--selected-update-bg);
  border-color: var(--selected-update-line);
  box-shadow: 0 0 0 2px var(--selected-update-shadow) inset;
}}
.market-update-row-header {{
  align-items: center;
  display: flex;
  gap: 7px;
  min-width: 0;
}}
.market-update-row-title {{
  font-weight: 650;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}}
.market-update-detail {{
  background: color-mix(in srgb, var(--panel) 78%, transparent);
  border-top: 1px solid var(--soft-line);
  padding-top: 4px;
}}
.market-update-detail .update-grid {{
  font-size: 10px;
  line-height: 1.3;
}}
.market-update-empty {{
  color: var(--muted);
  padding: 8px 0;
}}
.signals {{
  display: grid;
  gap: 8px;
}}
.timeline-panel .content {{
  padding: 6px 0;
}}
.timeline-stack {{
  display: grid;
  gap: 10px;
}}
.timeline-chart + .timeline-chart {{
  border-top: 1px solid var(--soft-line);
  padding-top: 8px;
}}
.timeline-legend {{
  align-items: center;
  color: var(--muted);
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  font-size: 12px;
  margin-bottom: 6px;
  padding: 0 6px;
}}
.timeline-instrument {{
  color: var(--text);
  font-weight: 650;
}}
.timeline-legend-item {{
  align-items: center;
  display: inline-flex;
  gap: 5px;
}}
.timeline-swatch {{
  border-radius: 999px;
  display: inline-block;
  height: 3px;
  width: 18px;
}}
.timeline-svg {{
  background: var(--chart-bg);
  border: 1px solid var(--soft-line);
  border-radius: 6px;
  cursor: crosshair;
  display: block;
  height: 238px;
  touch-action: none;
  width: 100%;
}}
.timeline-overview-bg {{ cursor: pointer; }}
.timeline-overview-window {{ cursor: grab; }}
.timeline-overview-handle {{ cursor: ew-resize; }}
.timeline-empty {{
  color: var(--muted);
  padding: 10px 0;
}}
.action-list {{
  display: grid;
  gap: 6px;
}}
.action-row {{
  align-items: center;
  background: var(--row-bg);
  border: 1px solid var(--soft-line);
  border-radius: 6px;
  display: grid;
  gap: 8px;
  grid-template-columns: auto minmax(0, 1fr) auto;
  padding: 6px 8px;
}}
.action-badge {{
  background: var(--panel);
  border: 1px solid var(--line);
  border-radius: 999px;
  font-size: 11px;
  font-weight: 700;
  padding: 2px 7px;
  text-transform: uppercase;
}}
.action-badge.submit {{ color: var(--action-submit); }}
.action-badge.cancel {{ color: var(--action-cancel); }}
.action-badge.ioc_submit {{ color: var(--action-ioc-submit); }}
.action-badge.ack {{ color: var(--action-submit); }}
.action-badge.cancel-ack {{ color: var(--action-cancel); }}
.action-badge.fill {{ color: var(--fill); }}
.action-badge.bid.submit,
.action-badge.bid.ioc_submit,
.action-badge.bid.ack {{
  background: var(--event-bid-soft);
  border-color: var(--event-bid);
  color: var(--event-bid);
}}
.action-badge.bid.cancel,
.action-badge.bid.cancel-ack {{
  background: var(--event-bid-muted-soft);
  border-color: var(--event-bid-muted);
  color: var(--event-bid-muted);
}}
.action-badge.ask.submit,
.action-badge.ask.ioc_submit,
.action-badge.ask.ack {{
  background: var(--event-ask-soft);
  border-color: var(--event-ask);
  color: var(--event-ask);
}}
.action-badge.ask.cancel,
.action-badge.ask.cancel-ack {{
  background: var(--event-ask-muted-soft);
  border-color: var(--event-ask-muted);
  color: var(--event-ask-muted);
}}
.action-badge.buy.fill {{
  background: var(--event-fill-buy-soft);
  border-color: var(--event-fill-buy);
  color: var(--event-fill-buy);
}}
.action-badge.sell.fill {{
  background: var(--event-fill-sell-soft);
  border-color: var(--event-fill-sell);
  color: var(--event-fill-sell);
}}
.action-main {{
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}}
.action-meta {{
  color: var(--muted);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
  white-space: nowrap;
}}
.signal-tree {{
  display: grid;
  gap: 5px;
}}
.signal-node {{
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto;
  align-items: center;
  gap: 8px;
  border: 1px solid var(--line);
  border-radius: 6px;
  padding: 5px 8px 5px calc(8px + var(--signal-depth, 0) * 16px);
  background: var(--row-bg);
}}
.signal-node.top-level {{
  border-left: 4px solid var(--signal-color);
}}
.signal-node.child {{
  border-left: 2px solid var(--signal-key-line);
}}
.signal-node.changed {{
  border-color: var(--accent);
  background: var(--changed-bg);
}}
.signal-label {{
  flex: 1 1 auto;
  font-weight: 650;
  line-height: 1.25;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}}
.signal-line {{
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
}}
.signal-toggle {{
  align-items: center;
  background: transparent;
  border: 0;
  border-radius: 4px;
  color: var(--muted);
  display: inline-flex;
  flex: 0 0 auto;
  font-size: 12px;
  font-weight: 700;
  height: 18px;
  justify-content: center;
  padding: 0;
  width: 18px;
}}
.signal-toggle:hover {{
  background: var(--accent-soft);
  border-color: transparent;
}}
.signal-toggle-placeholder {{
  flex: 0 0 18px;
  height: 18px;
  width: 18px;
}}
.signal-role {{
  border: 1px solid var(--signal-key-line);
  border-radius: 4px;
  color: var(--muted);
  flex: 0 0 auto;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
  font-weight: 600;
  padding: 0 4px;
}}
.signal-id {{
  background: var(--signal-key-bg);
  border: 1px solid var(--signal-key-line);
  border-radius: 4px;
  color: var(--muted);
  flex: 0 1 auto;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
  line-height: 1.2;
  margin-left: auto;
  max-width: 42%;
  overflow: hidden;
  padding: 1px 4px;
  text-align: right;
  text-overflow: ellipsis;
  white-space: nowrap;
}}
.signal-note {{
  align-items: center;
  color: var(--muted);
  display: flex;
  font-size: 12px;
  gap: 7px;
  margin-top: 9px;
}}
.changed-swatch {{
  background: var(--changed-bg);
  border: 1px solid var(--accent);
  border-radius: 3px;
  display: inline-block;
  height: 12px;
  width: 18px;
}}
.everything-pane {{
  display: grid;
  gap: 12px;
  grid-template-rows: auto minmax(0, 1fr);
  min-height: 0;
  min-width: 0;
}}
.everything-else-1 {{
  display: grid;
  gap: 12px;
  grid-template-columns: minmax(260px, 1fr) minmax(380px, 2fr);
  min-height: 0;
  min-width: 0;
}}
.everything-else-2 {{
  display: grid;
  gap: 12px;
  grid-template-rows: auto minmax(0, 1fr);
  min-height: 0;
  min-width: 0;
  overflow-y: auto;
  padding-right: 2px;
}}
.timeline-panel,
.update-panel,
.actions-panel,
.signals-panel {{
  min-height: 0;
}}
.update-panel {{
  display: flex;
  flex-direction: column;
  overflow: hidden;
}}
.update-panel > .content {{
  flex: 1 1 auto;
  min-height: 0;
  overflow-y: auto;
}}
.signals-panel .content {{
  min-height: 76px;
}}
.section-heading {{
  align-items: center;
  display: inline-flex;
  flex-wrap: wrap;
  gap: 8px;
  min-width: 0;
}}
.section-meta {{
  color: var(--muted);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
  font-weight: 500;
  overflow-wrap: anywhere;
}}
.pill {{
  border: 1px solid var(--line);
  border-radius: 999px;
  padding: 2px 7px;
  color: var(--muted);
  font-size: 11px;
}}
.page-footer {{
  color: var(--muted);
  flex: 0 0 auto;
  font-size: 12px;
  padding: 0 24px 18px;
  text-align: center;
}}
.run-range {{
  margin-top: 6px;
  overflow-wrap: anywhere;
  white-space: normal;
}}
pre {{
  margin: 0;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  font: 12px/1.4 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}}
@media (max-width: 1180px) {{
  body {{ height: auto; overflow: auto; }}
  header {{ align-items: flex-start; flex-direction: column; }}
  main {{ grid-template-columns: 1fr; overflow: visible; }}
  .order-book-layout {{ grid-template-columns: 1fr; max-width: calc(100vw - 24px); overflow: auto; width: auto; }}
  .traded-book-group .book-group-body {{ grid-auto-flow: row; }}
  .reference-book-group .book-group-body {{ grid-auto-flow: row; grid-template-rows: none; max-height: none; width: auto; }}
  .everything-pane,
  .everything-else-1,
  .everything-else-2 {{ grid-template-columns: 1fr; max-height: none; overflow: visible; padding-right: 0; }}
  .header-actions {{ justify-content: flex-end; width: 100%; }}
  .progress {{ text-align: left; }}
  .update-grid {{ grid-template-columns: minmax(100px, 0.42fr) minmax(0, 1fr); }}
}}
</style>
</head>
<body>
<header>
  <div>
    <div class="status frame-meta"><span class="frame-timestamp" id="frame-title"></span><span class="pill" id="frame-kind"></span></div>
    <div class="book-controls global-book-controls">
      <label class="toggle"><input id="hide-empty-levels" type="checkbox" checked>Compact view</label>
    </div>
  </div>
  <div class="header-actions">
    <div class="packet-navigator" aria-label="Packet navigation">
      <div class="toolbar">
        <div class="nav-stack">
          <button class="packet-jump" id="prev-eop" title="Previous packet">&laquo;</button>
          <button class="update-step" id="prev-update" title="Previous MarketUpdate in packet">&uarr;</button>
        </div>
        <span class="status progress" id="position"></span>
        <div class="nav-stack">
          <button class="packet-jump" id="next-eop" title="Next packet">&raquo;</button>
          <button class="update-step" id="next-update" title="Next MarketUpdate in packet">&darr;</button>
        </div>
      </div>
    </div>
    <label class="theme-toggle" title="Toggle dark mode"><input id="dark-mode-toggle" type="checkbox" aria-label="Toggle dark mode"><span class="moon-icon" aria-hidden="true"></span></label>
  </div>
</header>
<main>
  <div class="order-book-layout" id="order-books"></div>
  <div class="everything-pane">
    <section class="timeline-panel collapsible-panel" data-panel="timeline">
      <div class="section-title" onclick="togglePanel('timeline')"><span>Timeline</span><button class="collapse-toggle" type="button" aria-expanded="true" title="Collapse Timeline">-</button></div>
      <div class="content"><div id="timeline"></div></div>
    </section>
    <div class="everything-else-1">
      <section class="update-panel collapsible-panel" data-panel="update">
        <div class="section-title" onclick="togglePanel('update')"><span class="section-heading"><span>MarketUpdates</span><span class="section-meta" id="market-updates-timestamp"></span></span><button class="collapse-toggle" type="button" aria-expanded="true" title="Collapse MarketUpdates">-</button></div>
        <div class="content"><div id="update"></div></div>
      </section>
      <div class="everything-else-2">
        <section class="actions-panel collapsible-panel" data-panel="actions" hidden>
          <div class="section-title" onclick="togglePanel('actions')"><span>Simulation Events</span><button class="collapse-toggle" type="button" aria-expanded="true" title="Collapse Actions">-</button></div>
          <div class="content"><div id="actions"></div></div>
        </section>
        <section class="signals-panel collapsible-panel" data-panel="signals">
          <div class="section-title" onclick="togglePanel('signals')"><span>Signals</span><button class="collapse-toggle" type="button" aria-expanded="true" title="Collapse Signals">-</button></div>
          <div class="content">
            <div class="signals" id="signals"></div>
            <div class="signal-note"><span class="changed-swatch"></span>Blue signal rows changed on this packet.</div>
          </div>
        </section>
      </div>
    </div>
  </div>
</main>
<footer class="page-footer">
  <div class="keyboard-hint">Use left/right arrows to move between packets; up/down arrows move within the current packet.</div>
  <div class="status run-range" id="range"></div>
</footer>
<script>
let trace = null;
let index = 0;
let packetOrdinalByIndex = new Map();
let traceUsesLazyFrames = false;
const loadedPacketOrdinals = new Set();
const packetLoadPromises = new Map();
let hideEmptyLevels = true;
const expandedSignalIds = new Set();
let timelineModels = new Map();
let timelineViews = new Map();
let timelineHoverIndexes = new Map();
let activeTimelineInstrument = "";
let timelineModel = null;
let timelineView = null;
let timelineHoverIndex = null;
let timelineDrag = null;
let timelineSuppressClick = false;
let timelineResizeTimer = null;
let timelineResizeObserver = null;
let timelineSvgWidths = new Map();
let timelineSvgWidth = 720;
const TIMELINE_WIDTH_FALLBACK = 720;
const TIMELINE_MIN_WIDTH = 320;
const TIMELINE_HEIGHT = 238;
const TIMELINE_PAD = {{ left: 8, right: 8, top: 10, bottom: 44 }};
const TIMELINE_OVERVIEW_TOP = 202;
const TIMELINE_OVERVIEW_HEIGHT = 28;
const TIMELINE_OVERVIEW_HANDLE_WIDTH = 8;
const TIMELINE_DRAG_THRESHOLD_PX = 3;
const TIMELINE_MIN_SPAN = 8;
const TIMELINE_ZOOM_IN_FACTOR = 0.9;
const TIMELINE_ZOOM_OUT_FACTOR = 1.12;
const TIMELINE_BID_COLOR = "#2563eb";
const TIMELINE_ASK_COLOR = "#b42318";
const TIMELINE_VALUATION_COLOR = "#0f766e";
const TIMELINE_ACTION_SUBMIT_COLOR = "#7c3aed";
const TIMELINE_ACTION_CANCEL_COLOR = "#b45309";
const TIMELINE_ACTION_IOC_SUBMIT_COLOR = "#0e7490";
const TIMELINE_FILL_COLOR = "#9333ea";
const TIMELINE_BUY_FILL_COLOR = "#16a34a";
const signalPalette = ["#315c96", "#b42318", "#0f766e", "#7c3aed", "#b45309", "#0e7490", "#be185d", "#4d7c0f"];

const $ = (id) => document.getElementById(id);

{order_book_js}
function applyTheme(theme) {{
  const next = theme === "dark" ? "dark" : "light";
  document.documentElement.dataset.theme = next;
  const toggle = $("dark-mode-toggle");
  if (toggle) toggle.checked = next === "dark";
}}

function setupThemeToggle() {{
  applyTheme("light");
  const toggle = $("dark-mode-toggle");
  if (!toggle) return;
  toggle.onchange = event => {{
    const theme = event.target.checked ? "dark" : "light";
    applyTheme(theme);
  }};
}}

async function loadTrace() {{
  let manifestResponse = null;
  try {{
    manifestResponse = await fetch("./trace-manifest.json");
  }} catch (_error) {{
    manifestResponse = null;
  }}
  if (manifestResponse?.ok) {{
    const manifest = await manifestResponse.json();
    traceUsesLazyFrames = Boolean(manifest.lazy_frames);
    return manifest;
  }}

  const response = await fetch("./trace.json");
  if (!response.ok) {{
    throw new Error(`failed to load trace: HTTP ${{response.status}}`);
  }}
  traceUsesLazyFrames = false;
  return response.json();
}}

function isPacketLoaded(packetOrdinal) {{
  return !traceUsesLazyFrames || loadedPacketOrdinals.has(packetOrdinal);
}}

async function ensurePacketLoadedForFrameIndex(frameIndex) {{
  if (!traceUsesLazyFrames) return;
  const frame = trace.frames[frameIndex];
  if (!frame) return;
  const packetOrdinal = packetPosition(frame);
  if (isPacketLoaded(packetOrdinal)) return;

  let promise = packetLoadPromises.get(packetOrdinal);
  if (!promise) {{
    promise = fetch(`./packets/${{packetOrdinal}}.json`)
      .then(response => {{
        if (!response.ok) {{
          throw new Error(`failed to load packet ${{packetOrdinal}}: HTTP ${{response.status}}`);
        }}
        return response.json();
      }})
      .then(packet => {{
        for (const loadedFrame of packet.frames || []) {{
          let targetIndex = Number.isInteger(loadedFrame.index) ? loadedFrame.index : -1;
          if (
            targetIndex < 0 ||
            targetIndex >= trace.frames.length ||
            trace.frames[targetIndex]?.index !== loadedFrame.index
          ) {{
            targetIndex = trace.frames.findIndex(existing => existing.index === loadedFrame.index);
          }}
          if (targetIndex >= 0) trace.frames[targetIndex] = loadedFrame;
        }}
        loadedPacketOrdinals.add(packetOrdinal);
        bookDisplayMeta = inferBookDisplayMeta(trace.frames);
        packetLoadPromises.delete(packetOrdinal);
      }})
      .catch(error => {{
        packetLoadPromises.delete(packetOrdinal);
        throw error;
      }});
    packetLoadPromises.set(packetOrdinal, promise);
  }}
  await promise;
}}

function renderLoadingFrame(frame) {{
  const packetOrdinal = packetPosition(frame);
  $("range").textContent = `${{viewerInstruments().join(", ")}} | ${{trace.start}} -> ${{trace.end}}`;
  $("position").innerHTML = `<span>packet ${{packetOrdinal}} of ${{lastPacketPosition()}}</span><span>loading packet data</span>`;
  $("frame-title").textContent = frameTimestamp(frame);
  $("frame-kind").textContent = "loading";
}}

function prefetchPacketForFrameIndex(frameIndex) {{
  void ensurePacketLoadedForFrameIndex(frameIndex).catch(error => {{
    console.warn("failed to prefetch signal viewer packet", error);
  }});
}}

function prefetchAdjacentPackets(frameIndex) {{
  if (!traceUsesLazyFrames) return;
  const frame = trace.frames[frameIndex];
  if (!frame) return;
  const packetOrdinal = packetPosition(frame);
  for (const offset of [-1, 1]) {{
    const nextPacketOrdinal = packetOrdinal + offset;
    if (nextPacketOrdinal < 0 || nextPacketOrdinal > lastPacketPosition()) continue;
    prefetchPacketForFrameIndex(packetFrameIndex(nextPacketOrdinal));
  }}
}}

async function renderCurrentFrame() {{
  const requestedIndex = index;
  const frame = trace.frames[index];
  if (!frame) return;
  const packetOrdinal = packetPosition(frame);
  if (traceUsesLazyFrames && !isPacketLoaded(packetOrdinal)) {{
    renderLoadingFrame(frame);
  }}
  await ensurePacketLoadedForFrameIndex(requestedIndex);
  if (index !== requestedIndex) {{
    await ensurePacketLoadedForFrameIndex(index);
  }}
  render();
  prefetchAdjacentPackets(index);
}}

function defaultFrameIndex() {{
  const found = trace.frames.findIndex(frame => (
    packetPosition(frame) === 0 && frame.kind === "end_of_packet"
  ));
  return found >= 0 ? found : 0;
}}

function packetFrameIndex(packetOrdinal) {{
  const eop = trace.frames.findIndex(frame => (
    packetPosition(frame) === packetOrdinal && frame.kind === "end_of_packet"
  ));
  if (eop >= 0) return eop;
  const firstInPacket = trace.frames.findIndex(frame => packetPosition(frame) === packetOrdinal);
  return firstInPacket >= 0 ? firstInPacket : index;
}}

function marketUpdateFrameEntriesInPacket(packetIndex) {{
  return trace.frames
    .map((frame, frameIndex) => ({{ frame, frameIndex }}))
    .filter(entry => entry.frame.packet_index === packetIndex && (
      entry.frame.kind === "market_update" || entry.frame.kind === "end_of_packet"
    ));
}}

function marketUpdateFrameInCurrentPacket(dir) {{
  const packetIndex = trace.frames[index].packet_index;
  const entries = marketUpdateFrameEntriesInPacket(packetIndex);
  if (!entries.length) return index;
  const currentPosition = entries.findIndex(entry => entry.frameIndex === index);
  const nextPosition = currentPosition >= 0
    ? currentPosition + dir
    : dir < 0 ? entries.length - 1 : 0;
  if (nextPosition < 0 || nextPosition >= entries.length) return index;
  return entries[nextPosition].frameIndex;
}}

function hasUpdateInCurrentPacket(dir) {{
  const packetIndex = trace.frames[index].packet_index;
  const entries = marketUpdateFrameEntriesInPacket(packetIndex);
  if (!entries.length) return false;
  const currentPosition = entries.findIndex(entry => entry.frameIndex === index);
  if (currentPosition < 0) return true;
  const nextPosition = currentPosition + dir;
  return nextPosition >= 0 && nextPosition < entries.length;
}}

function hasPacket(dir) {{
  const target = packetPosition(trace.frames[index]) + dir;
  return target >= 0 && target <= lastPacketPosition();
}}

async function moveUpdateInPacket(dir) {{
  index = marketUpdateFrameInCurrentPacket(dir);
  await renderCurrentFrame();
}}

async function movePacket(dir) {{
  if (!hasPacket(dir)) return;
  index = packetFrameIndex(packetPosition(trace.frames[index]) + dir);
  await renderCurrentFrame();
}}

function buildPacketOrdinals() {{
  packetOrdinalByIndex = new Map();
  for (const frame of trace.frames) {{
    if (!packetOrdinalByIndex.has(frame.packet_index)) {{
      packetOrdinalByIndex.set(frame.packet_index, packetOrdinalByIndex.size);
    }}
  }}
}}

function packetPosition(frame) {{
  return packetOrdinalForPacketIndex(frame.packet_index) ?? frame.packet_index;
}}

function packetOrdinalForPacketIndex(packetIndex) {{
  const direct = packetOrdinalByIndex.get(packetIndex);
  if (direct !== undefined) return direct;
  const numericPacketIndex = finiteNumber(packetIndex);
  if (numericPacketIndex === null) return null;
  return packetOrdinalByIndex.get(numericPacketIndex) ?? numericPacketIndex;
}}

function lastPacketPosition() {{
  return Math.max(0, packetOrdinalByIndex.size - 1);
}}

function signalColor(index) {{
  return signalPalette[index % signalPalette.length];
}}

function updatePosition(frame) {{
  if (frame.kind === "market_update" && frame.packet_update_index !== null && frame.packet_update_index !== undefined) {{
    return frame.packet_update_index;
  }}
  return frame.packet_update_count || 0;
}}

function frameIndexForTimestamp(timestampNs) {{
  if (!Number.isFinite(timestampNs)) return defaultFrameIndex();
  let bestIndex = -1;
  let bestDistance = Infinity;
  for (let frameIndex = 0; frameIndex < trace.frames.length; frameIndex++) {{
    const frame = trace.frames[frameIndex];
    if (frame.timestamp_ns === null || frame.timestamp_ns === undefined) continue;
    const distance = Math.abs(Number(frame.timestamp_ns) - timestampNs);
    if (distance < bestDistance || (
      distance === bestDistance &&
      frame.kind === "end_of_packet" &&
      trace.frames[bestIndex]?.timestamp_ns === frame.timestamp_ns
    )) {{
      bestDistance = distance;
      bestIndex = frameIndex;
    }}
  }}
  return bestIndex >= 0 ? bestIndex : defaultFrameIndex();
}}

function frameIndexFromUrl() {{
  const params = new URLSearchParams(window.location.search);
  if (params.has("ts")) {{
    const timestampNs = Number(params.get("ts"));
    if (Number.isFinite(timestampNs)) return frameIndexForTimestamp(timestampNs);
  }}
  if (!params.has("packet") || !params.has("update")) return defaultFrameIndex();
  const packet = Number(params.get("packet"));
  const update = Number(params.get("update"));
  if (!Number.isInteger(packet) || !Number.isInteger(update)) return defaultFrameIndex();
  const found = trace.frames.findIndex(frame => (
    packetPosition(frame) === packet && updatePosition(frame) === update
  ));
  return found >= 0 ? found : defaultFrameIndex();
}}

function updateUrl(frame) {{
  const url = new URL(window.location.href);
  url.searchParams.set("packet", String(packetPosition(frame)));
  url.searchParams.set("update", String(updatePosition(frame)));
  url.searchParams.delete("ts");
  window.history.replaceState(null, "", url);
}}

function frameTimestamp(frame) {{
  if (frame.timestamp_ns === null || frame.timestamp_ns === undefined) return frame.timestamp;
  return `${{frame.timestamp_ns}} [${{frame.timestamp}}]`;
}}

function finiteNumber(value) {{
  if (value === null || value === undefined || value === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}}

function signalPriceValue(snapshot) {{
  if (!snapshot || !snapshot.is_valid) return null;
  return finiteNumber(snapshot.value);
}}

function topLevelSignals() {{
  if (Array.isArray(trace.top_level_signals) && trace.top_level_signals.length) {{
    return trace.top_level_signals;
  }}
  return trace.signals;
}}

function signalTree() {{
  if (Array.isArray(trace.signal_tree) && trace.signal_tree.length) return trace.signal_tree;
  return topLevelSignals().map(signal => ({{ id: signal.id, children: [] }}));
}}

function signalInfoById() {{
  return new Map(trace.signals.map(signal => [signal.id, signal]));
}}

function signalInfo(signalId, byId = signalInfoById()) {{
  return byId.get(signalId) || {{ id: signalId, label: signalId }};
}}

function initializeExpandedSignalIds() {{
  expandedSignalIds.clear();
}}

function signalValueText(frame, signalId) {{
  const snapshot = frame.signals[signalId] || {{ is_valid: false, formatted: "" }};
  return snapshot.is_valid ? snapshot.formatted : "invalid";
}}

function simulationActions() {{
  return Array.isArray(trace?.simulation_actions) ? trace.simulation_actions : [];
}}

function simulationResponses() {{
  return Array.isArray(trace?.simulation_responses) ? trace.simulation_responses : [];
}}

function simulationFills() {{
  return Array.isArray(trace?.simulation_fills) ? trace.simulation_fills : [];
}}

function simulationHasEvents() {{
  return simulationActions().length > 0 || simulationResponses().length > 0 || simulationFills().length > 0;
}}

function simulationHasOrdersForInstrument(instrument) {{
  if (!instrument) return false;
  return simulationActions().some(action => action.instrument === instrument)
    || simulationResponses().some(response => response.instrument === instrument)
    || simulationFills().some(fill => fill.instrument === instrument);
}}

function actionTypeClass(action) {{
  return String(action?.action_type || "action").replace(/[^a-z0-9_-]/gi, "-");
}}

function actionSideClass(action) {{
  const side = String(action?.side || "").toLowerCase();
  if (side === "buy" || side === "bid") return "bid";
  if (side === "sell" || side === "ask") return "ask";
  return "";
}}

function fillSideClass(fill) {{
  const side = String(fill?.side || "").toLowerCase();
  if (side === "buy" || side === "bid") return "buy";
  if (side === "sell" || side === "ask") return "sell";
  return "";
}}

function responseSideClass(response) {{
  return actionSideClass(response);
}}

function responseTypeClass(response) {{
  const responseType = String(response?.response_type || "");
  if (responseType === "accepted") return "ack";
  if (responseType === "cancel_accepted") return "cancel-ack";
  return responseType.replace(/[^a-z0-9_-]/gi, "-");
}}

function actionBadgeClass(action) {{
  return ["action-badge", actionTypeClass(action), actionSideClass(action)].filter(Boolean).join(" ");
}}

function responseBadgeClass(response) {{
  return ["action-badge", responseTypeClass(response), responseSideClass(response)].filter(Boolean).join(" ");
}}

function fillBadgeClass(fill) {{
  return ["action-badge", "fill", fillSideClass(fill)].filter(Boolean).join(" ");
}}

function displayActionType(action) {{
  return String(action?.action_type || "action").replaceAll("_", " ");
}}

function displayResponseType(response) {{
  const responseType = String(response?.response_type || "");
  if (responseType === "accepted") return "Ack";
  if (responseType === "cancel_accepted") return "Cancel Ack";
  return responseType ? responseType.replaceAll("_", " ") : "Response";
}}

function actionColor(action) {{
  const actionType = String(action?.action_type || "");
  if (actionType === "cancel") return TIMELINE_ACTION_CANCEL_COLOR;
  if (actionType === "ioc_submit") return TIMELINE_ACTION_IOC_SUBMIT_COLOR;
  return TIMELINE_ACTION_SUBMIT_COLOR;
}}

function sideColor(side) {{
  return String(side || "").toLowerCase() === "sell" ? TIMELINE_ASK_COLOR : TIMELINE_BID_COLOR;
}}

function fillColor(fill) {{
  return String(fill?.side || "").toLowerCase() === "buy" ? TIMELINE_BUY_FILL_COLOR : TIMELINE_FILL_COLOR;
}}

function actionsForPacketIndex(packetIndex) {{
  return simulationActions().filter(action => action.packet_index === packetIndex);
}}

function actionsForFrame(frame) {{
  const packetActions = actionsForPacketIndex(frame.packet_index);
  if (packetActions.length) return packetActions;
  return simulationActions().filter(action => action.frame_index === frame.index);
}}

function responsesForPacketIndex(packetIndex) {{
  return simulationResponses().filter(response => response.packet_index === packetIndex);
}}

function responsesForFrame(frame) {{
  const packetResponses = responsesForPacketIndex(frame.packet_index);
  if (packetResponses.length) return packetResponses;
  return simulationResponses().filter(response => response.frame_index === frame.index);
}}

function fillsForPacketIndex(packetIndex) {{
  return simulationFills().filter(fill => fill.packet_index === packetIndex);
}}

function fillsForFrame(frame) {{
  const packetFills = fillsForPacketIndex(frame.packet_index);
  if (packetFills.length) return packetFills;
  return simulationFills().filter(fill => fill.frame_index === frame.index);
}}

function formatActionNumber(value) {{
  const number = finiteNumber(value);
  return number === null ? "" : formatTimelineValue(number);
}}

function actionMainText(action) {{
  const pieces = [];
  if (action.instrument) pieces.push(String(action.instrument));
  const orderStyle = actionOrderStyle(action);
  if (orderStyle) pieces.push(orderStyle);
  if (action.side) pieces.push(String(action.side));
  const quantity = formatActionNumber(action.quantity);
  const price = formatActionNumber(action.price);
  if (quantity) pieces.push(`qty ${{quantity}}`);
  if (price) pieces.push(`@ ${{price}}`);
  return pieces.join(" ");
}}

function actionOrderStyle(action) {{
  const actionType = String(action?.action_type || "").toLowerCase();
  const timeInForce = String(action?.time_in_force || "").toLowerCase();
  if (actionType === "ioc_submit" || timeInForce === "ioc") return "IOC";
  return action?.order_type ? String(action.order_type).toUpperCase() : "";
}}

function actionMetaText(action) {{
  const pieces = [];
  const internalOrderId = internalOrderText(action);
  const fairValue = formatActionNumber(action.fair_value);
  if (internalOrderId) pieces.push(internalOrderId);
  if (fairValue) pieces.push(`fv ${{fairValue}}`);
  return pieces.join(" | ");
}}

function actionSummary(action) {{
  return `${{displayActionType(action)}} ${{actionMainText(action)}}`.trim();
}}

function responseMainText(response) {{
  const pieces = [];
  if (response.instrument) pieces.push(String(response.instrument));
  if (response.side) pieces.push(String(response.side));
  const quantity = formatActionNumber(response.quantity);
  const price = formatActionNumber(response.price);
  if (quantity) pieces.push(`qty ${{quantity}}`);
  if (price) pieces.push(`@ ${{price}}`);
  return pieces.join(" ");
}}

function responseMetaText(response) {{
  const pieces = [];
  const internalOrderId = internalOrderText(response);
  const remaining = formatActionNumber(response.remaining_quantity);
  const fairValue = formatActionNumber(response.fair_value);
  if (internalOrderId) pieces.push(internalOrderId);
  if (remaining) pieces.push(`rem ${{remaining}}`);
  if (fairValue) pieces.push(`fv ${{fairValue}}`);
  return pieces.join(" | ");
}}

function responseSummary(response) {{
  return `${{displayResponseType(response)}} ${{responseMainText(response)}}`.trim();
}}

function fillMainText(fill) {{
  const pieces = [];
  if (fill.instrument) pieces.push(String(fill.instrument));
  const liquidity = fillLiquidityText(fill);
  if (liquidity) pieces.push(liquidity);
  if (fill.side) pieces.push(String(fill.side));
  const quantity = formatActionNumber(fill.quantity);
  const price = formatActionNumber(fill.price);
  if (quantity) pieces.push(`qty ${{quantity}}`);
  if (price) pieces.push(`@ ${{price}}`);
  return pieces.join(" ");
}}

function fillSummary(fill) {{
  return `fill ${{fillMainText(fill)}}`.trim();
}}

function fillLiquidityText(fill) {{
  return String(fill?.actor_type || "").toLowerCase() === "aggressor" ? "AGGR" : "PASS";
}}

function fillMetaText(fill) {{
  const pieces = [];
  const internalOrderId = internalOrderText(fill);
  const orderPrice = formatActionNumber(originalOrderPrice(fill));
  const edge = formatActionNumber(fill.fill_edge_bps);
  if (internalOrderId) pieces.push(internalOrderId);
  if (orderPrice) pieces.push(`order @ ${{orderPrice}}`);
  if (edge) pieces.push(`edge ${{edge}} bps`);
  return pieces.join(" | ");
}}

function internalOrderText(record) {{
  const internalOrderId = record?.internal_order_id;
  return internalOrderId === null || internalOrderId === undefined || internalOrderId === ""
    ? ""
    : String(internalOrderId);
}}

function originalOrderForFill(fill) {{
  const internalOrderId = internalOrderText(fill);
  if (!internalOrderId) return null;
  const fillTimestamp = finiteNumber(fill.timestamp_ns);
  return simulationActions()
    .filter(action => (
      internalOrderText(action) === internalOrderId
      && (!fill.instrument || action.instrument === fill.instrument)
      && ["submit", "ioc_submit"].includes(String(action.action_type || ""))
      && (
        fillTimestamp === null
        || finiteNumber(action.timestamp_ns) === null
        || finiteNumber(action.timestamp_ns) <= fillTimestamp
      )
    ))
    .sort((left, right) => (
      (finiteNumber(right.timestamp_ns) ?? 0) - (finiteNumber(left.timestamp_ns) ?? 0)
      || (finiteNumber(right.record_index) ?? 0) - (finiteNumber(left.record_index) ?? 0)
    ))[0] || null;
}}

function originalOrderPrice(fill) {{
  return finiteNumber(originalOrderForFill(fill)?.price);
}}

function renderSimulationEventRow(event) {{
  if (event.kind === "response") return renderResponseRow(event.record);
  if (event.kind === "fill") return renderFillRow(event.record);
  return renderActionRow(event.record);
}}

function renderActionRow(action) {{
  const mainText = actionMainText(action);
  const metaText = actionMetaText(action);
  return `<div class="action-row"><span class="${{escapeHtml(actionBadgeClass(action))}}">${{escapeHtml(displayActionType(action))}}</span><div class="action-main" title="${{escapeHtml(mainText)}}">${{escapeHtml(mainText)}}</div><div class="action-meta" title="${{escapeHtml(metaText)}}">${{escapeHtml(metaText)}}</div></div>`;
}}

function renderResponseRow(response) {{
  const mainText = responseMainText(response);
  const metaText = responseMetaText(response);
  return `<div class="action-row"><span class="${{escapeHtml(responseBadgeClass(response))}}">${{escapeHtml(displayResponseType(response))}}</span><div class="action-main" title="${{escapeHtml(mainText)}}">${{escapeHtml(mainText)}}</div><div class="action-meta" title="${{escapeHtml(metaText)}}">${{escapeHtml(metaText)}}</div></div>`;
}}

function renderFillRow(fill) {{
  const mainText = fillMainText(fill);
  const metaText = fillMetaText(fill);
  return `<div class="action-row"><span class="${{escapeHtml(fillBadgeClass(fill))}}">fill</span><div class="action-main" title="${{escapeHtml(mainText)}}">${{escapeHtml(mainText)}}</div><div class="action-meta" title="${{escapeHtml(metaText)}}">${{escapeHtml(metaText)}}</div></div>`;
}}

function simulationEventRank(event) {{
  if (event.kind === "response") {{
    const responseType = String(event.record?.response_type || "");
    if (responseType === "accepted") return 1;
    if (responseType === "cancel_accepted") return 4;
    return 1;
  }}
  if (event.kind === "fill") return 2;
  const actionType = String(event.record?.action_type || "");
  if (actionType === "cancel") return 3;
  return 0;
}}

function simulationEventTimestamp(event) {{
  return finiteNumber(event.record?.timestamp_ns) ?? 0;
}}

function simulationEventRecordIndex(event) {{
  return finiteNumber(event.record?.record_index) ?? 0;
}}

function compareSimulationEvents(left, right) {{
  return (
    simulationEventTimestamp(left) - simulationEventTimestamp(right)
    || simulationEventRank(left) - simulationEventRank(right)
    || simulationEventRecordIndex(left) - simulationEventRecordIndex(right)
  );
}}

function currentSimulationEvents(frame) {{
  return [
    ...actionsForFrame(frame).map(record => ({{ kind: "action", record }})),
    ...responsesForFrame(frame).map(record => ({{ kind: "response", record }})),
    ...fillsForFrame(frame).map(record => ({{ kind: "fill", record }})),
  ].sort(compareSimulationEvents);
}}

function renderActions(frame) {{
  const panel = document.querySelector(`[data-panel="actions"]`);
  if (!panel) return;
  panel.hidden = !simulationHasEvents();
  if (!simulationHasEvents()) return;
  const events = currentSimulationEvents(frame);
  $("actions").innerHTML = events.length
    ? `<div class="action-list">${{events.map(renderSimulationEventRow).join("")}}</div>`
    : `<div class="timeline-empty">No simulation events for this packet</div>`;
}}

function allSimulationEvents() {{
  return [
    ...simulationActions().map(record => ({{ kind: "action", record }})),
    ...simulationResponses().map(record => ({{ kind: "response", record }})),
    ...simulationFills().map(record => ({{ kind: "fill", record }})),
  ];
}}

function simulationEventOccursAtOrBeforeFrame(event, frame) {{
  const record = event.record || {{}};
  const eventFrameIndex = finiteNumber(record.frame_index);
  const currentFrameIndex = finiteNumber(frame?.index);
  if (eventFrameIndex !== null && currentFrameIndex !== null) {{
    return eventFrameIndex <= currentFrameIndex;
  }}

  const eventTimestamp = finiteNumber(record.timestamp_ns);
  const currentTimestamp = finiteNumber(frame?.timestamp_ns);
  if (eventTimestamp !== null && currentTimestamp !== null) {{
    return eventTimestamp <= currentTimestamp;
  }}

  const eventPacket = packetOrdinalForPacketIndex(record.packet_index);
  const currentPacket = frame ? packetPosition(frame) : null;
  return eventPacket !== null && currentPacket !== null && eventPacket <= currentPacket;
}}

function simulationEventsThroughFrame(frame) {{
  return allSimulationEvents().filter(event => {{
    return simulationEventOccursAtOrBeforeFrame(event, frame);
  }}).sort(compareSimulationEvents);
}}

function simulationPositionValue(event) {{
  const record = event.record || {{}};
  if (event.kind === "fill") {{
    return finiteNumber(record.position_instr_after_fill);
  }}
  return finiteNumber(record.position_instr);
}}

function simulationPositionsThroughFrame(frame) {{
  const positions = new Map();
  for (const event of simulationEventsThroughFrame(frame)) {{
    const instrument = event.record?.instrument;
    const position = simulationPositionValue(event);
    if (instrument && position !== null) positions.set(instrument, position);
  }}
  return positions;
}}

function orderFromAction(action) {{
  const internalOrderId = action.internal_order_id || null;
  const price = finiteNumber(action.price);
  const quantity = finiteNumber(action.quantity);
  if (!internalOrderId || price === null || quantity === null || quantity <= 0) return null;
  return {{
    actor_id: action.actor_id || null,
    actor_type: action.actor_type || null,
    internal_order_id: internalOrderId,
    instrument: action.instrument || null,
    order_type: action.order_type || null,
    price,
    quantity,
    remaining_quantity: quantity,
    acknowledged: false,
    pending_cancel: false,
    side: action.side || null,
    status: "pending_submit",
    submitted_packet_index: action.packet_index,
    time_in_force: action.time_in_force || null,
  }};
}}

function orderFromResponse(response, acknowledged = true) {{
  const internalOrderId = response.internal_order_id || null;
  const price = finiteNumber(response.price);
  const quantity = finiteNumber(response.quantity ?? response.remaining_quantity);
  if (!internalOrderId || price === null || quantity === null || quantity <= 0) return null;
  return {{
    actor_id: response.actor_id || null,
    actor_type: response.actor_type || null,
    internal_order_id: internalOrderId,
    instrument: response.instrument || null,
    order_type: response.order_type || null,
    price,
    quantity,
    remaining_quantity: finiteNumber(response.remaining_quantity) ?? quantity,
    acknowledged,
    pending_cancel: false,
    side: response.side || null,
    status: acknowledged ? "resting" : "pending_submit",
    submitted_packet_index: null,
    time_in_force: response.time_in_force || null,
  }};
}}

function applyOrderRecord(order, record) {{
  const price = finiteNumber(record.price);
  const quantity = finiteNumber(record.quantity);
  const remaining = finiteNumber(record.remaining_quantity);
  if (price !== null) order.price = price;
  if (quantity !== null && quantity > 0) order.quantity = quantity;
  if (remaining !== null) order.remaining_quantity = remaining;
  if (!order.instrument && record.instrument) order.instrument = record.instrument;
  if (!order.side && record.side) order.side = record.side;
  if (!order.actor_id && record.actor_id) order.actor_id = record.actor_id;
  if (!order.actor_type && record.actor_type) order.actor_type = record.actor_type;
}}

function applyAcceptedToOrder(activeOrders, response) {{
  const internalOrderId = internalOrderText(response);
  if (!internalOrderId) return;
  let order = activeOrders.get(internalOrderId);
  if (!order) {{
    order = orderFromResponse(response, true);
    if (!order) return;
    activeOrders.set(internalOrderId, order);
  }} else {{
    applyOrderRecord(order, response);
  }}
  order.acknowledged = true;
  order.status = order.pending_cancel ? "pending_cancel" : "resting";
}}

function markOrderPendingCancel(activeOrders, action) {{
  const internalOrderId = internalOrderText(action);
  if (!internalOrderId) return;
  let order = activeOrders.get(internalOrderId);
  if (!order) {{
    order = orderFromAction(action);
    if (!order) return;
    activeOrders.set(internalOrderId, order);
  }} else {{
    applyOrderRecord(order, action);
  }}
  order.pending_cancel = true;
  order.status = "pending_cancel";
}}

function applyFillToOrder(order, fill) {{
  const remaining = finiteNumber(fill.remaining_quantity);
  if (remaining !== null) {{
    order.remaining_quantity = remaining;
    return;
  }}
  const quantity = finiteNumber(fill.quantity);
  if (quantity !== null) {{
    order.remaining_quantity = Math.max(0, (finiteNumber(order.remaining_quantity) ?? 0) - quantity);
  }}
}}

function simulationOrderState(frame) {{
  const activeOrders = new Map();
  const packetFills = [];
  const packetSubmits = new Set();
  for (const event of simulationEventsThroughFrame(frame)) {{
    const record = event.record;
    const isCurrentPacket = record.packet_index === frame.packet_index;
    if (event.kind === "response") {{
      const responseType = String(record.response_type || "");
      if (responseType === "accepted") {{
        applyAcceptedToOrder(activeOrders, record);
      }} else if (responseType === "cancel_accepted") {{
        const internalOrderId = internalOrderText(record);
        if (internalOrderId) activeOrders.delete(internalOrderId);
      }}
      continue;
    }}

    if (event.kind === "fill") {{
      if (isCurrentPacket) packetFills.push(record);
      const internalOrderId = internalOrderText(record);
      const order = internalOrderId ? activeOrders.get(internalOrderId) : null;
      if (order) {{
        applyFillToOrder(order, record);
        if ((finiteNumber(order.remaining_quantity) ?? 0) <= 0) {{
          activeOrders.delete(internalOrderId);
        }}
      }}
      continue;
    }}

    const actionType = String(record.action_type || "");
    if (actionType === "submit" || actionType === "ioc_submit") {{
      const internalOrderId = internalOrderText(record);
      if (isCurrentPacket && internalOrderId) packetSubmits.add(internalOrderId);
      const order = orderFromAction(record);
      if (order && actionType !== "ioc_submit" && record.time_in_force !== "ioc") {{
        activeOrders.set(order.internal_order_id, order);
      }}
      continue;
    }}
    if (actionType === "cancel") {{
      markOrderPendingCancel(activeOrders, record);
    }}
  }}

  return {{
    activeOrders: Array.from(activeOrders.values()),
    fills: packetFills,
    submittedOrderIds: packetSubmits,
  }};
}}

function orderCellEntryFromOrder(order, frame = null) {{
  const price = finiteNumber(order.price);
  const remainingQuantity = finiteNumber(order.remaining_quantity ?? order.quantity);
  if (price === null || remainingQuantity === null) return null;
  const submittedPacketIndex = finiteNumber(order.submitted_packet_index);
  const framePacketIndex = frame ? finiteNumber(frame.packet_index) : null;
  return {{
    acknowledged: Boolean(order.acknowledged),
    internal_order_id: internalOrderText(order),
    fillQuantity: 0,
    pendingCancel: Boolean(order.pending_cancel),
    price,
    remainingQuantity: Math.max(0, remainingQuantity),
    side: order.side || null,
    status: order.status || "",
    submittedThisPacket: submittedPacketIndex !== null
      && framePacketIndex !== null
      && submittedPacketIndex === framePacketIndex,
  }};
}}

function addOrderEntry(entriesByPrice, entry) {{
  const priceKey = priceInt(entry.price);
  if (priceKey === null) return;
  if (!entriesByPrice.has(priceKey)) entriesByPrice.set(priceKey, []);
  entriesByPrice.get(priceKey).push(entry);
}}

function bookOrderCellsByPrice(frame, instrument) {{
  if (!instrument) return null;
  const state = simulationOrderState(frame);
  const entriesByOrder = new Map();
  for (const order of state.activeOrders) {{
    if (order.instrument !== instrument) continue;
    const entry = orderCellEntryFromOrder(order, frame);
    if (!entry) continue;
    entriesByOrder.set(entry.internal_order_id, entry);
  }}
  for (const fill of state.fills) {{
    if (fill.instrument !== instrument) continue;
    const internalOrderId = internalOrderText(fill);
    if (!internalOrderId) continue;
    const fillQuantity = finiteNumber(fill.quantity) ?? 0;
    const fillPrice = finiteNumber(fill.price);
    const fillRemaining = finiteNumber(fill.remaining_quantity);
    let entry = entriesByOrder.get(internalOrderId);
    if (!entry) {{
      if (fillPrice === null) continue;
      entry = {{
        acknowledged: true,
        internal_order_id: internalOrderId,
        fillQuantity: 0,
        pendingCancel: false,
        price: fillPrice,
        remainingQuantity: fillRemaining ?? 0,
        side: fill.side || null,
        status: "filled",
        submittedThisPacket: state.submittedOrderIds.has(internalOrderId),
      }};
      entriesByOrder.set(internalOrderId, entry);
    }} else {{
      if (fillPrice !== null) entry.price = fillPrice;
      if (fillRemaining !== null) entry.remainingQuantity = Math.max(0, fillRemaining);
      if (!entry.side && fill.side) entry.side = fill.side;
      entry.submittedThisPacket = entry.submittedThisPacket || state.submittedOrderIds.has(internalOrderId);
    }}
    entry.fillQuantity += Math.max(0, fillQuantity);
  }}

  const entriesByPrice = new Map();
  for (const entry of entriesByOrder.values()) {{
    if (entry.remainingQuantity <= 0 && entry.fillQuantity <= 0) continue;
    addOrderEntry(entriesByPrice, entry);
  }}
  return entriesByPrice;
}}

function renderBookOrderEntry(entry) {{
  const color = sideColor(entry.side);
  const remainingQuantity = finiteNumber(entry.remainingQuantity) ?? 0;
  const fillQuantity = finiteNumber(entry.fillQuantity) ?? 0;
  const showSize = remainingQuantity > 0 || fillQuantity <= 0;
  const sizeText = showSize ? formatActionNumber(remainingQuantity) : "";
  const fillText = fillQuantity > 0 ? formatActionNumber(fillQuantity) : "";
  const stateText = entry.pendingCancel
    ? "pending cancel"
    : entry.acknowledged
      ? "resting"
      : "pending submit";
  const title = [entry.internal_order_id ? `order ${{entry.internal_order_id}}` : "", stateText].filter(Boolean).join(" | ");
  const classes = [
    "order-entry",
    entry.acknowledged ? "" : "pending-submit",
    entry.pendingCancel ? "pending-cancel" : "",
  ].filter(Boolean).join(" ");
  const orderIdHtml = entry.internal_order_id ? `<span class="order-id-box">#${{escapeHtml(entry.internal_order_id)}}</span>` : "";
  const submitHtml = entry.submittedThisPacket ? `<span class="order-submit-box">S</span>` : "";
  const cancelHtml = entry.pendingCancel ? `<span class="order-cancel-box">C</span>` : "";
  const sizeHtml = sizeText ? `<span class="order-size-box">${{escapeHtml(sizeText)}}</span>` : "";
  const fillHtml = fillText ? `<span class="order-fill-box">F ${{escapeHtml(fillText)}}</span>` : "";
  return `<span class="${{classes}}" style="--order-color:${{color}}" title="${{escapeHtml(title)}}">${{cancelHtml}}<span class="order-stack">${{submitHtml}}${{sizeHtml}}${{fillHtml}}${{orderIdHtml}}</span></span>`;
}}

function orderBookCell(priceKey, orderCellsByPrice) {{
  if (!orderCellsByPrice) return "";
  const entries = priceKey === null ? [] : (orderCellsByPrice.get(priceKey) || []);
  return `<td class="orders-cell">${{entries.map(renderBookOrderEntry).join("")}}</td>`;
}}

function togglePanel(panelName) {{
  const panel = document.querySelector(`[data-panel="${{panelName}}"]`);
  if (!panel) return;
  const collapsed = !panel.classList.contains("collapsed");
  panel.classList.toggle("collapsed", collapsed);
  const button = panel.querySelector(".collapse-toggle");
  if (button) {{
    button.textContent = collapsed ? "+" : "-";
    button.setAttribute("aria-expanded", String(!collapsed));
    button.title = `${{collapsed ? "Expand" : "Collapse"}} ${{panelName[0].toUpperCase() + panelName.slice(1)}}`;
  }}
}}

function timelinePrice(book, side) {{
  const level = side === "bid" ? book?.best_bid : book?.best_ask;
  if (!level) return null;
  const price = Number(level.price);
  return Number.isFinite(price) ? price : null;
}}

function timelineSourceInstruments() {{
  const traded = tracedTradedInstrumentSet();
  const tradedViewers = viewerInstruments().filter(instrument => traded.has(instrument));
  if (tradedViewers.length) return tradedViewers;
  const viewers = viewerInstruments();
  return viewers.length ? [viewers[0]] : [];
}}

function setActiveTimelineInstrument(instrument) {{
  activeTimelineInstrument = instrument || "";
  timelineModel = timelineModels.get(activeTimelineInstrument) || null;
  timelineView = timelineViews.get(activeTimelineInstrument) || null;
  timelineHoverIndex = timelineHoverIndexes.has(activeTimelineInstrument)
    ? timelineHoverIndexes.get(activeTimelineInstrument)
    : null;
  timelineSvgWidth = timelineSvgWidths.get(activeTimelineInstrument) || TIMELINE_WIDTH_FALLBACK;
}}

function saveActiveTimelineState() {{
  if (!activeTimelineInstrument) return;
  for (const instrument of timelineModels.keys()) {{
    timelineViews.set(instrument, timelineView);
  }}
  timelineHoverIndexes.set(activeTimelineInstrument, timelineHoverIndex);
  timelineSvgWidths.set(activeTimelineInstrument, timelineSvgWidth);
}}

function timelineInstrumentFromEvent(event) {{
  return event?.currentTarget?.dataset?.timelineInstrument
    || event?.target?.closest?.(".timeline-chart")?.dataset?.timelineInstrument
    || timelineDrag?.instrument
    || activeTimelineInstrument;
}}

function activateTimelineFromEvent(event) {{
  setActiveTimelineInstrument(timelineInstrumentFromEvent(event));
}}

function timelineSvgForActiveInstrument() {{
  const svgs = document.querySelectorAll(".timeline-svg");
  for (const svg of svgs) {{
    if ((svg.dataset.timelineInstrument || "") === activeTimelineInstrument) return svg;
  }}
  return svgs[0] || null;
}}

function frameBookForInstrument(frame, instrument) {{
  return frameBooks(frame).find(book => (book.instrument || "") === instrument) || null;
}}

function fullTimelineView(sampleCount) {{
  return {{ start: 0, end: Math.max(0, sampleCount - 1) }};
}}

function timelineMaxSpan() {{
  return Math.max(1, (timelineModel?.samples?.length || 1) - 1);
}}

function timelineMinSpan() {{
  return Math.min(TIMELINE_MIN_SPAN, timelineMaxSpan());
}}

function normalizedTimelineView(view) {{
  const maxSpan = timelineMaxSpan();
  const minSpan = timelineMinSpan();
  let start = Number.isFinite(view?.start) ? view.start : 0;
  let end = Number.isFinite(view?.end) ? view.end : maxSpan;
  let span = Math.max(minSpan, Math.min(maxSpan, end - start));
  if (span >= maxSpan) return {{ start: 0, end: maxSpan }};
  start = Math.max(0, Math.min(maxSpan - span, start));
  end = start + span;
  return {{ start, end }};
}}

function currentTimelineView() {{
  if (!timelineModel?.samples?.length) return {{ start: 0, end: 0 }};
  timelineView = normalizedTimelineView(timelineView || fullTimelineView(timelineModel.samples.length));
  saveActiveTimelineState();
  return timelineView;
}}

function measureTimelineWidth() {{
  const timeline = $("timeline");
  const content = timeline?.closest(".content") || timeline;
  const measured = Math.floor(content?.getBoundingClientRect().width || timeline?.getBoundingClientRect().width || TIMELINE_WIDTH_FALLBACK);
  return Math.max(TIMELINE_MIN_WIDTH, measured);
}}

function timelineX(sampleIndex) {{
  const view = currentTimelineView();
  const width = timelineSvgWidth - TIMELINE_PAD.left - TIMELINE_PAD.right;
  if (view.end <= view.start) return TIMELINE_PAD.left + width / 2;
  return TIMELINE_PAD.left + ((sampleIndex - view.start) / (view.end - view.start)) * width;
}}

function timelineY(value, minValue, maxValue) {{
  const height = TIMELINE_HEIGHT - TIMELINE_PAD.top - TIMELINE_PAD.bottom;
  return TIMELINE_PAD.top + ((maxValue - value) / (maxValue - minValue)) * height;
}}

function timelinePlotBottom() {{
  return TIMELINE_HEIGHT - TIMELINE_PAD.bottom;
}}

function timelinePlotWidth() {{
  return timelineSvgWidth - TIMELINE_PAD.left - TIMELINE_PAD.right;
}}

function timelineOverviewBottom() {{
  return TIMELINE_OVERVIEW_TOP + TIMELINE_OVERVIEW_HEIGHT;
}}

function timelineOverviewX(sampleIndex) {{
  const maxSpan = timelineMaxSpan();
  const width = timelinePlotWidth();
  if (maxSpan <= 0) return TIMELINE_PAD.left + width / 2;
  return TIMELINE_PAD.left + (sampleIndex / maxSpan) * width;
}}

function timelineOverviewY(value) {{
  if (!Number.isFinite(value)) return TIMELINE_OVERVIEW_TOP + TIMELINE_OVERVIEW_HEIGHT / 2;
  const minValue = timelineModel?.minValue ?? 0;
  const maxValue = timelineModel?.maxValue ?? 1;
  if (maxValue <= minValue) return TIMELINE_OVERVIEW_TOP + TIMELINE_OVERVIEW_HEIGHT / 2;
  return TIMELINE_OVERVIEW_TOP + 3 + ((maxValue - value) / (maxValue - minValue)) * (TIMELINE_OVERVIEW_HEIGHT - 6);
}}

function timelineOverviewSelection() {{
  const view = currentTimelineView();
  return {{
    startX: timelineOverviewX(view.start),
    endX: timelineOverviewX(view.end),
  }};
}}

function timelineSvgPoint(event) {{
  const svg = event.currentTarget?.classList?.contains("timeline-svg")
    ? event.currentTarget
    : timelineSvgForActiveInstrument();
  if (!svg) return {{ x: 0, y: 0 }};
  const rect = svg.getBoundingClientRect();
  return {{
    x: ((event.clientX - rect.left) / Math.max(rect.width, 1)) * timelineSvgWidth,
    y: ((event.clientY - rect.top) / Math.max(rect.height, 1)) * TIMELINE_HEIGHT,
  }};
}}

function timelineOverviewSampleForPoint(point) {{
  const ratio = Math.max(0, Math.min(1, (point.x - TIMELINE_PAD.left) / timelinePlotWidth()));
  return ratio * timelineMaxSpan();
}}

function timelineVisibleValueRange() {{
  if (!timelineModel?.samples?.length) return {{ minValue: 0, maxValue: 1 }};
  const view = currentTimelineView();
  const firstSample = Math.max(0, Math.floor(view.start) - 1);
  const lastSample = Math.min(timelineModel.samples.length - 1, Math.ceil(view.end) + 1);
  const values = [];
  for (let sampleIndex = firstSample; sampleIndex <= lastSample; sampleIndex++) {{
    const sample = timelineModel.samples[sampleIndex];
    values.push(sample.bid, sample.ask, sample.valuation);
  }}
  for (const item of timelineModel.fillSamples || []) {{
    if (item.sampleIndex < firstSample || item.sampleIndex > lastSample) continue;
    const price = finiteNumber(item.fill.price);
    if (price !== null) values.push(price);
  }}
  for (const item of timelineModel.actionSamples || []) {{
    if (item.sampleIndex < firstSample || item.sampleIndex > lastSample) continue;
    const price = finiteNumber(item.action.price);
    if (price !== null) values.push(price);
  }}
  const finiteValues = values.filter(value => Number.isFinite(value));
  if (!finiteValues.length) return {{ minValue: timelineModel.minValue, maxValue: timelineModel.maxValue }};
  let minValue = Math.min(...finiteValues);
  let maxValue = Math.max(...finiteValues);
  if (minValue === maxValue) {{
    const bump = timelineBasePriceTickSize();
    minValue -= bump;
    maxValue += bump;
  }}
  return {{ minValue, maxValue }};
}}

function timelinePriceDecimals() {{
  return Math.max(0, Math.min(8, timelineModel?.priceDecimals ?? 8));
}}

function timelineBasePriceTickSize() {{
  return Math.pow(10, -timelinePriceDecimals());
}}

function niceTimelineTickMultiple(rawMultiple) {{
  if (rawMultiple <= 1) return 1;
  const exponent = Math.floor(Math.log10(rawMultiple));
  const base = Math.pow(10, exponent);
  const normalized = rawMultiple / base;
  if (normalized <= 1) return base;
  if (normalized <= 2) return 2 * base;
  if (normalized <= 5) return 5 * base;
  return 10 * base;
}}

function timelineYTickStep(range) {{
  const base = timelineBasePriceTickSize();
  const span = Math.max(base, range.maxValue - range.minValue);
  const rawMultiple = Math.ceil(span / (base * 10));
  return base * niceTimelineTickMultiple(rawMultiple);
}}

function timelineYTicks(range) {{
  const step = timelineYTickStep(range);
  const decimals = Math.max(timelinePriceDecimals(), decimalPlaces(step));
  const fuzz = step / 1000;
  const start = Math.ceil((range.minValue - fuzz) / step) * step;
  const end = Math.floor((range.maxValue + fuzz) / step) * step;
  const ticks = [];
  for (let value = start; value <= end + fuzz; value += step) {{
    ticks.push(Number(value.toFixed(decimals)));
  }}
  return ticks;
}}

function formatTimelineYTick(value) {{
  return Number.isFinite(value) ? value.toFixed(timelinePriceDecimals()) : "";
}}

function timelineYGrid(range) {{
  return timelineYTicks(range).map(value => {{
    const y = timelineY(value, range.minValue, range.maxValue).toFixed(2);
    const labelY = Math.max(TIMELINE_PAD.top + 10, Math.min(timelinePlotBottom() - 3, Number(y) - 3));
    const right = timelineSvgWidth - TIMELINE_PAD.right;
    const label = escapeHtml(formatTimelineYTick(value));
    return `<line x1="${{TIMELINE_PAD.left}}" y1="${{y}}" x2="${{right}}" y2="${{y}}" stroke="var(--grid)" stroke-width="1.1" stroke-dasharray="3 4"></line><line x1="${{TIMELINE_PAD.left}}" y1="${{y}}" x2="${{TIMELINE_PAD.left + 5}}" y2="${{y}}" stroke="var(--muted)" stroke-width="1.2"></line><text x="${{TIMELINE_PAD.left + 7}}" y="${{labelY.toFixed(2)}}" text-anchor="start" fill="var(--muted)" stroke="var(--chart-bg)" stroke-width="3" paint-order="stroke" font-size="10">${{label}}</text>`;
  }}).join("");
}}

function timelinePath(samples, key, minValue, maxValue) {{
  const pieces = [];
  const view = currentTimelineView();
  const firstSample = Math.max(0, Math.floor(view.start) - 1);
  const lastSample = Math.min(samples.length - 1, Math.ceil(view.end) + 1);
  let previous = null;
  for (let sampleIndex = firstSample; sampleIndex <= lastSample; sampleIndex++) {{
    const value = samples[sampleIndex][key];
    if (!Number.isFinite(value)) continue;
    const x = timelineX(sampleIndex).toFixed(2);
    const y = timelineY(value, minValue, maxValue).toFixed(2);
    if (!previous) {{
      pieces.push(`M${{x}} ${{y}}`);
    }} else {{
      pieces.push(`H${{x}}V${{y}}`);
    }}
    previous = {{ x, y }};
  }}
  return pieces.join(" ");
}}

function formatTimelineValue(value) {{
  if (!Number.isFinite(value)) return "";
  const decimals = Math.abs(value) >= 1 ? 4 : 8;
  return value.toFixed(decimals).replace(/0+$/, "").replace(/\\.$/, "");
}}

function timelineEventSampleIndex(record, samples, sampleIndexByFrame) {{
  const frameIndex = finiteNumber(record.frame_index);
  if (frameIndex !== null && sampleIndexByFrame.has(frameIndex)) {{
    return sampleIndexByFrame.get(frameIndex);
  }}
  const packetIndex = finiteNumber(record.packet_index);
  if (packetIndex !== null) {{
    const sampleIndex = samples.findIndex(sample => sample.packetIndex === packetIndex);
    if (sampleIndex >= 0) return sampleIndex;
  }}
  return null;
}}

function buildTimelineActionSamples(samples, instrument) {{
  const sampleIndexByFrame = new Map(samples.map((sample, sampleIndex) => [sample.frameIndex, sampleIndex]));
  return simulationActions().filter(action => (action.instrument || "") === instrument).map((action, actionIndex) => {{
    const sampleIndex = timelineEventSampleIndex(action, samples, sampleIndexByFrame);
    if (!Number.isFinite(sampleIndex)) return null;
    return {{ action, actionIndex, sampleIndex }};
  }}).filter(Boolean);
}}

function buildTimelineFillSamples(samples, instrument) {{
  const sampleIndexByFrame = new Map(samples.map((sample, sampleIndex) => [sample.frameIndex, sampleIndex]));
  return simulationFills().filter(fill => (fill.instrument || "") === instrument).map((fill, fillIndex) => {{
    const sampleIndex = timelineEventSampleIndex(fill, samples, sampleIndexByFrame);
    if (!Number.isFinite(sampleIndex)) return null;
    return {{ fill, fillIndex, sampleIndex }};
  }}).filter(Boolean);
}}

function buildTimelineModel(instrument) {{
  const valuationSignal = topLevelSignals()[0] || null;
  const samples = [];
  let priceDecimals = 0;
  trace.frames.forEach((frame, frameIndex) => {{
    if (frame.kind !== "end_of_packet") return;
    const book = frameBookForInstrument(frame, instrument);
    if (book) priceDecimals = Math.max(priceDecimals, bookMeta(book).priceDecimals || 0);
    const valuation = valuationSignal
      ? signalPriceValue(frame.signals[valuationSignal.id])
      : null;
    samples.push({{
      frameIndex,
      packetOrdinal: packetPosition(frame),
      packetIndex: frame.packet_index,
      timestampNs: frame.timestamp_ns,
      timestamp: frame.timestamp,
      bid: timelinePrice(book, "bid"),
      ask: timelinePrice(book, "ask"),
      valuation,
    }});
  }});
  const values = samples.flatMap(sample => [sample.bid, sample.ask, sample.valuation])
    .filter(value => Number.isFinite(value));
  if (!samples.length || !values.length) return {{ samples: [] }};
  let minValue = Math.min(...values);
  let maxValue = Math.max(...values);
  if (minValue === maxValue) {{
    const bump = Math.max(Math.abs(minValue) * 0.001, 0.000001);
    minValue -= bump;
    maxValue += bump;
  }}
  return {{
    samples,
    minValue,
    maxValue,
    priceDecimals,
    valuationLabel: valuationSignal?.label || valuationSignal?.id || "Valuation",
    actionSamples: buildTimelineActionSamples(samples, instrument),
    fillSamples: buildTimelineFillSamples(samples, instrument),
  }};
}}

function buildTimelineModels() {{
  const models = new Map();
  for (const instrument of timelineSourceInstruments()) {{
    models.set(instrument, buildTimelineModel(instrument));
  }}
  return models;
}}

function selectedTimelineIndex(frame) {{
  if (!timelineModel?.samples?.length) return -1;
  const exact = timelineModel.samples.findIndex(sample => sample.frameIndex === index);
  if (exact >= 0) return exact;
  const packetOrdinal = packetPosition(frame);
  return timelineModel.samples.findIndex(sample => sample.packetOrdinal === packetOrdinal);
}}

function validTimelineHoverIndex() {{
  if (!timelineModel?.samples?.length) return -1;
  if (!Number.isInteger(timelineHoverIndex)) return -1;
  if (timelineHoverIndex < 0 || timelineHoverIndex >= timelineModel.samples.length) return -1;
  return timelineHoverIndex;
}}

function timelineIndexInView(sampleIndex) {{
  const view = currentTimelineView();
  return sampleIndex >= view.start && sampleIndex <= view.end;
}}

function keepTimelineIndexInView(sampleIndex) {{
  if (!timelineModel?.samples?.length || !Number.isFinite(sampleIndex) || sampleIndex < 0) return;
  const view = currentTimelineView();
  if (sampleIndex >= view.start && sampleIndex <= view.end) return;
  const span = view.end - view.start;
  if (sampleIndex < view.start) {{
    timelineView = normalizedTimelineView({{ start: sampleIndex, end: sampleIndex + span }});
  }} else {{
    timelineView = normalizedTimelineView({{ start: sampleIndex - span, end: sampleIndex }});
  }}
  saveActiveTimelineState();
}}

function timelinePointCircles(sample, sampleIndex, range, radius = 3.5) {{
  if (!sample || !timelineIndexInView(sampleIndex)) return "";
  const x = timelineX(sampleIndex).toFixed(2);
  return [
    ["bid", TIMELINE_BID_COLOR],
    ["ask", TIMELINE_ASK_COLOR],
    ["valuation", TIMELINE_VALUATION_COLOR],
  ].map(([key, color]) => {{
    const value = sample[key];
    if (!Number.isFinite(value)) return "";
    const y = timelineY(value, range.minValue, range.maxValue).toFixed(2);
    return `<circle cx="${{x}}" cy="${{y}}" r="${{radius}}" fill="${{color}}" stroke="var(--chart-bg)" stroke-width="1.5"></circle>`;
  }}).join("");
}}

function readableTimelineTimestamp(sample) {{
  const raw = String(sample?.timestamp || "");
  if (!raw) return "";
  const normalized = raw.replace(/\\.(\\d{{3}})\\d+Z$/, ".$1Z");
  const parsed = new Date(normalized);
  if (!Number.isNaN(parsed.getTime())) {{
    return parsed.toISOString().replace("T", " ").replace(".000Z", " UTC");
  }}
  return raw.replace("T", " ").replace("Z", " UTC");
}}

function timelineTargetText(sample) {{
  if (!sample) return "Hover timeline to preview click target";
  const actionCount = (timelineModel?.actionSamples || []).filter(item => item.sampleIndex === timelineHoverIndex).length;
  const fillCount = (timelineModel?.fillSamples || []).filter(item => item.sampleIndex === timelineHoverIndex).length;
  const actionText = actionCount ? ` | actions ${{actionCount}}` : "";
  const fillText = fillCount ? ` | fills ${{fillCount}}` : "";
  return `target packet ${{sample.packetOrdinal}} | valuation ${{formatTimelineValue(sample.valuation)}}${{actionText}}${{fillText}} | ${{readableTimelineTimestamp(sample)}}`;
}}

function timelineIndicator(sample, sampleIndex, color, range, dash = "") {{
  if (!sample || !timelineIndexInView(sampleIndex)) return "";
  const x = timelineX(sampleIndex).toFixed(2);
  const dashAttr = dash ? ` stroke-dasharray="${{dash}}"` : "";
  const radius = dash ? 3.5 : 4.5;
  return `<line x1="${{x}}" y1="${{TIMELINE_PAD.top}}" x2="${{x}}" y2="${{timelinePlotBottom()}}" stroke="${{color}}" stroke-width="1.2"${{dashAttr}}></line>${{timelinePointCircles(sample, sampleIndex, range, radius)}}`;
}}

function timelineCurrentPacketMarker(sample, sampleIndex) {{
  if (!sample || !timelineIndexInView(sampleIndex)) return "";
  const x = timelineX(sampleIndex).toFixed(2);
  const title = escapeHtml(`current packet ${{sample.packetOrdinal}} | ${{readableTimelineTimestamp(sample)}}`);
  return `<g class="timeline-current-packet"><title>${{title}}</title><line x1="${{x}}" y1="${{TIMELINE_PAD.top}}" x2="${{x}}" y2="${{timelinePlotBottom()}}" stroke="var(--muted)" stroke-width="1.6" stroke-dasharray="1 4" stroke-linecap="round" opacity="0.95"></line></g>`;
}}

function timelineTrianglePath(x, y, direction, size) {{
  if (direction === "down") {{
    return `M${{x}} ${{y + size}} L${{x - size}} ${{y - size}} L${{x + size}} ${{y - size}} Z`;
  }}
  return `M${{x}} ${{y - size}} L${{x - size}} ${{y + size}} L${{x + size}} ${{y + size}} Z`;
}}

function timelineOrderLane(action) {{
  const side = String(action.side || "").toLowerCase();
  return side === "sell"
    ? {{ y: TIMELINE_PAD.top + 9, direction: "down" }}
    : {{ y: timelinePlotBottom() - 9, direction: "up" }};
}}

function timelineActionMarkers(range) {{
  const items = (timelineModel?.actionSamples || []).filter(item => timelineIndexInView(item.sampleIndex));
  if (!items.length) return "";
  return items.map((item, visibleIndex) => {{
    const action = item.action;
    const lane = timelineOrderLane(action);
    const price = finiteNumber(action.price);
    const y = price === null ? lane.y : timelineY(price, range.minValue, range.maxValue);
    const offset = ((visibleIndex % 3) - 1) * 4;
    const x = timelineX(item.sampleIndex) + offset;
    const color = sideColor(action.side);
    const title = escapeHtml(actionSummary(action));
    if (String(action.action_type || "") === "cancel") {{
      const size = 8;
      return `<g><title>${{title}}</title><rect x="${{(x - size / 2).toFixed(2)}}" y="${{(y - size / 2).toFixed(2)}}" width="${{size}}" height="${{size}}" fill="${{color}}" stroke="var(--chart-bg)" stroke-width="1.2" opacity="0.82"></rect></g>`;
    }}
    const path = timelineTrianglePath(x, y, lane.direction, 6);
    return `<g><title>${{title}}</title><path d="${{path}}" fill="${{color}}" stroke="var(--chart-bg)" stroke-width="1.2"></path></g>`;
  }}).join("");
}}

function timelineFillMarkers(range) {{
  const items = (timelineModel?.fillSamples || []).filter(item => timelineIndexInView(item.sampleIndex));
  if (!items.length) return "";
  return items.map((item, visibleIndex) => {{
    const fill = item.fill;
    const price = finiteNumber(fill.price);
    if (price === null) return "";
    const x = timelineX(item.sampleIndex) + ((visibleIndex % 3) - 1) * 4;
    const y = timelineY(price, range.minValue, range.maxValue);
    const direction = String(fill.side || "").toLowerCase() === "sell" ? "down" : "up";
    const title = escapeHtml(fillSummary(fill));
    const path = timelineTrianglePath(x, y, direction, 6);
    return `<g><title>${{title}}</title><path d="${{path}}" fill="${{fillColor(fill)}}" stroke="var(--chart-bg)" stroke-width="1.2"></path></g>`;
  }}).join("");
}}

function timelineValuationLabel(sample, sampleIndex, range) {{
  if (!sample || !timelineIndexInView(sampleIndex) || !Number.isFinite(sample.valuation)) return "";
  const text = formatTimelineValue(sample.valuation);
  if (!text) return "";
  const x = timelineX(sampleIndex);
  const y = timelineY(sample.valuation, range.minValue, range.maxValue);
  const width = text.length * 6;
  const placeLeft = x + width + 12 > timelineSvgWidth - TIMELINE_PAD.right;
  const labelX = placeLeft ? x - width - 8 : x + 8;
  const textY = Math.max(TIMELINE_PAD.top + 10, Math.min(timelinePlotBottom() - 3, y - 6));
  return `<text x="${{labelX.toFixed(2)}}" y="${{textY.toFixed(2)}}" fill="${{TIMELINE_VALUATION_COLOR}}" stroke="var(--chart-bg)" stroke-width="3" paint-order="stroke" font-size="10" font-weight="600">${{escapeHtml(text)}}</text>`;
}}

function timelineOverviewPath(samples, key) {{
  const pieces = [];
  for (let sampleIndex = 0; sampleIndex < samples.length; sampleIndex++) {{
    const value = samples[sampleIndex][key];
    if (!Number.isFinite(value)) continue;
    const x = timelineOverviewX(sampleIndex).toFixed(2);
    const y = timelineOverviewY(value).toFixed(2);
    pieces.push(`${{pieces.length ? "L" : "M"}}${{x}} ${{y}}`);
  }}
  return pieces.join(" ");
}}

function timelineOverviewGrid() {{
  if (!timelineModel?.samples?.length) return "";
  const ticks = 4;
  const lines = [];
  for (let i = 1; i < ticks; i++) {{
    const x = TIMELINE_PAD.left + (timelinePlotWidth() * i) / ticks;
    lines.push(`<line x1="${{x.toFixed(2)}}" y1="${{TIMELINE_OVERVIEW_TOP}}" x2="${{x.toFixed(2)}}" y2="${{timelineOverviewBottom()}}" stroke="var(--soft-line)" stroke-width="1"></line>`);
  }}
  return lines.join("");
}}

function timelineZoomPane() {{
  if (!timelineModel?.samples?.length || timelineModel.samples.length < 2) return "";
  const {{ startX, endX }} = timelineOverviewSelection();
  const left = TIMELINE_PAD.left;
  const right = timelineSvgWidth - TIMELINE_PAD.right;
  const top = TIMELINE_OVERVIEW_TOP;
  const bottom = timelineOverviewBottom();
  const width = Math.max(1, endX - startX);
  const zoomRatio = (currentTimelineView().end - currentTimelineView().start) / timelineMaxSpan();
  const label = `${{Math.max(1, Math.round(100 / Math.max(zoomRatio, 0.000001)))}}x`;
  const handleY = top + 3;
  const handleHeight = TIMELINE_OVERVIEW_HEIGHT - 6;
  const leftHandleX = startX - TIMELINE_OVERVIEW_HANDLE_WIDTH / 2;
  const rightHandleX = endX - TIMELINE_OVERVIEW_HANDLE_WIDTH / 2;
  return `<g class="timeline-overview" aria-label="Timeline overview zoom pane">
    <title>Timeline overview. Drag the highlighted window or its handles to pan or resize the visible range.</title>
    <rect class="timeline-overview-bg" x="${{left}}" y="${{top}}" width="${{right - left}}" height="${{TIMELINE_OVERVIEW_HEIGHT}}" rx="3" fill="var(--panel)" stroke="var(--line)" stroke-width="1"></rect>
    ${{timelineOverviewGrid()}}
    <path d="${{timelineOverviewPath(timelineModel.samples, "bid")}}" fill="none" stroke="${{TIMELINE_BID_COLOR}}" stroke-width="1" opacity="0.65"></path>
    <path d="${{timelineOverviewPath(timelineModel.samples, "ask")}}" fill="none" stroke="${{TIMELINE_ASK_COLOR}}" stroke-width="1" opacity="0.55"></path>
    <path d="${{timelineOverviewPath(timelineModel.samples, "valuation")}}" fill="none" stroke="${{TIMELINE_VALUATION_COLOR}}" stroke-width="1.2" opacity="0.72"></path>
    <rect x="${{left}}" y="${{top}}" width="${{Math.max(0, startX - left).toFixed(2)}}" height="${{TIMELINE_OVERVIEW_HEIGHT}}" fill="var(--text)" opacity="0.08"></rect>
    <rect x="${{endX.toFixed(2)}}" y="${{top}}" width="${{Math.max(0, right - endX).toFixed(2)}}" height="${{TIMELINE_OVERVIEW_HEIGHT}}" fill="var(--text)" opacity="0.08"></rect>
    <rect class="timeline-overview-window" x="${{startX.toFixed(2)}}" y="${{top}}" width="${{width.toFixed(2)}}" height="${{TIMELINE_OVERVIEW_HEIGHT}}" fill="var(--accent-soft)" opacity="0.48" stroke="var(--accent)" stroke-width="1.4"></rect>
    <rect class="timeline-overview-handle" x="${{leftHandleX.toFixed(2)}}" y="${{handleY}}" width="${{TIMELINE_OVERVIEW_HANDLE_WIDTH}}" height="${{handleHeight}}" rx="2" fill="var(--panel)" stroke="var(--accent)" stroke-width="1.2"></rect>
    <rect class="timeline-overview-handle" x="${{rightHandleX.toFixed(2)}}" y="${{handleY}}" width="${{TIMELINE_OVERVIEW_HANDLE_WIDTH}}" height="${{handleHeight}}" rx="2" fill="var(--panel)" stroke="var(--accent)" stroke-width="1.2"></rect>
    <text x="${{(startX + width / 2).toFixed(2)}}" y="${{bottom - 3}}" text-anchor="middle" fill="var(--muted)" font-size="10">|||</text>
    <text x="${{right}}" y="${{top - 4}}" text-anchor="end" fill="var(--muted)" font-size="10">${{label}}</text>
  </g>`;
}}

function renderTimelineChart(frame, instrument) {{
  setActiveTimelineInstrument(instrument);
  if (!timelineModel || !timelineModel.samples.length) return "";
  timelineSvgWidth = measureTimelineWidth();
  saveActiveTimelineState();
  const selectedIndex = selectedTimelineIndex(frame);
  keepTimelineIndexInView(selectedIndex);
  const yRange = timelineVisibleValueRange();
  const selectedSample = selectedIndex >= 0 ? timelineModel.samples[selectedIndex] : null;
  const targetIndex = validTimelineHoverIndex();
  const targetSample = targetIndex >= 0 ? timelineModel.samples[targetIndex] : null;
  const labelIndex = targetSample ? targetIndex : selectedIndex;
  const labelSample = targetSample || selectedSample;
  const targetText = timelineTargetText(targetSample);
  return `
    <div class="timeline-chart" data-timeline-instrument="${{escapeHtml(instrument)}}">
    <div class="timeline-legend">
      <span class="timeline-instrument">${{escapeHtml(instrument)}}</span>
      <span class="timeline-legend-item"><span class="timeline-swatch" style="background:${{TIMELINE_BID_COLOR}}"></span>Best bid</span>
      <span class="timeline-legend-item"><span class="timeline-swatch" style="background:${{TIMELINE_ASK_COLOR}}"></span>Best ask</span>
      <span class="timeline-legend-item"><span class="timeline-swatch" style="background:${{TIMELINE_VALUATION_COLOR}}"></span>Valuation</span>
      <span class="status">${{escapeHtml(targetText)}}</span>
    </div>
    <svg class="timeline-svg" data-timeline-instrument="${{escapeHtml(instrument)}}" viewBox="0 0 ${{timelineSvgWidth}} ${{TIMELINE_HEIGHT}}" role="img" aria-label="Best bid, best ask, valuation, current packet, and zoom overview over end-of-packet frames for ${{escapeHtml(instrument)}}" onclick="timelineClick(event)" onmousedown="timelineMouseDown(event)" onmousemove="timelineHover(event)" onmouseleave="timelineHoverLeave(event)">
      ${{timelineYGrid(yRange)}}
      <path d="${{timelinePath(timelineModel.samples, "bid", yRange.minValue, yRange.maxValue)}}" fill="none" stroke="${{TIMELINE_BID_COLOR}}" stroke-width="1.8"></path>
      <path d="${{timelinePath(timelineModel.samples, "ask", yRange.minValue, yRange.maxValue)}}" fill="none" stroke="${{TIMELINE_ASK_COLOR}}" stroke-width="1.8"></path>
      <path d="${{timelinePath(timelineModel.samples, "valuation", yRange.minValue, yRange.maxValue)}}" fill="none" stroke="${{TIMELINE_VALUATION_COLOR}}" stroke-width="1.8"></path>
      ${{timelineActionMarkers(yRange)}}
      ${{timelineFillMarkers(yRange)}}
      ${{timelineCurrentPacketMarker(selectedSample, selectedIndex)}}
      ${{timelineIndicator(targetSample, targetIndex, "var(--text)", yRange)}}
      ${{timelineValuationLabel(labelSample, labelIndex, yRange)}}
      ${{timelineZoomPane()}}
    </svg>
    </div>`;
}}

function renderTimeline(frame) {{
  const charts = Array.from(timelineModels.keys())
    .map(instrument => renderTimelineChart(frame, instrument))
    .filter(Boolean);
  if (!charts.length) {{
    $("timeline").innerHTML = `<div class="timeline-empty">No end-of-packet timeline data</div>`;
    return;
  }}
  $("timeline").innerHTML = `<div class="timeline-stack">${{charts.join("")}}</div>`;
  setupTimelineWheel();
}}

function timelineSampleIndexForEvent(event) {{
  activateTimelineFromEvent(event);
  const point = timelineSvgPoint(event);
  const svgX = point.x;
  const left = TIMELINE_PAD.left;
  const width = timelineSvgWidth - TIMELINE_PAD.left - TIMELINE_PAD.right;
  const ratio = Math.max(0, Math.min(1, (svgX - left) / width));
  const view = currentTimelineView();
  return view.start + ratio * (view.end - view.start);
}}

function timelineOverviewDragMode(point) {{
  const {{ startX, endX }} = timelineOverviewSelection();
  if (Math.abs(point.x - startX) <= TIMELINE_OVERVIEW_HANDLE_WIDTH) return "resize-start";
  if (Math.abs(point.x - endX) <= TIMELINE_OVERVIEW_HANDLE_WIDTH) return "resize-end";
  if (point.x >= startX && point.x <= endX) return "overview-pan";
  return "overview-recenter";
}}

function centeredTimelineView(center, span) {{
  return normalizedTimelineView({{ start: center - span / 2, end: center + span / 2 }});
}}

function timelineMouseDown(event) {{
  activateTimelineFromEvent(event);
  if (!timelineModel?.samples?.length || timelineModel.samples.length < 2 || event.button !== 0) return;
  const point = timelineSvgPoint(event);
  const view = currentTimelineView();
  const span = view.end - view.start;
  if (span <= 0) return;
  const inOverview = point.y >= TIMELINE_OVERVIEW_TOP && point.y <= timelineOverviewBottom();
  const inMainPlot = point.y >= TIMELINE_PAD.top && point.y <= timelinePlotBottom();
  if (!inOverview && !inMainPlot) return;

  let mode = inOverview ? timelineOverviewDragMode(point) : "chart-pan";
  let startView = view;
  if (mode === "overview-recenter") {{
    startView = centeredTimelineView(timelineOverviewSampleForPoint(point), span);
    timelineView = startView;
    saveActiveTimelineState();
    mode = "overview-pan";
    timelineSuppressClick = true;
    renderTimeline(trace.frames[index]);
  }}

  timelineDrag = {{
    instrument: activeTimelineInstrument,
    mode,
    startX: point.x,
    startClientX: event.clientX,
    startView,
    moved: false,
  }};
  event.preventDefault();
}}

function updateTimelineDrag(event) {{
  if (timelineDrag?.instrument) setActiveTimelineInstrument(timelineDrag.instrument);
  if (!timelineDrag || !timelineModel?.samples?.length) return false;
  const point = timelineSvgPoint(event);
  const dx = point.x - timelineDrag.startX;
  const clientDx = event.clientX - timelineDrag.startClientX;
  if (Math.abs(clientDx) >= TIMELINE_DRAG_THRESHOLD_PX) timelineDrag.moved = true;

  const start = timelineDrag.startView.start;
  const end = timelineDrag.startView.end;
  const span = end - start;
  const maxSpan = timelineMaxSpan();
  const minSpan = timelineMinSpan();
  const fullDelta = (dx / Math.max(timelinePlotWidth(), 1)) * maxSpan;
  if (timelineDrag.mode === "resize-start") {{
    const nextStart = Math.max(0, Math.min(end - minSpan, start + fullDelta));
    timelineView = normalizedTimelineView({{ start: nextStart, end }});
  }} else if (timelineDrag.mode === "resize-end") {{
    const nextEnd = Math.min(maxSpan, Math.max(start + minSpan, end + fullDelta));
    timelineView = normalizedTimelineView({{ start, end: nextEnd }});
  }} else if (timelineDrag.mode === "overview-pan") {{
    timelineView = normalizedTimelineView({{ start: start + fullDelta, end: end + fullDelta }});
  }} else {{
    const viewDelta = (dx / Math.max(timelinePlotWidth(), 1)) * span;
    timelineView = normalizedTimelineView({{ start: start - viewDelta, end: end - viewDelta }});
  }}
  saveActiveTimelineState();

  if (timelineDrag.moved) timelineSuppressClick = true;
  renderTimeline(trace.frames[index]);
  event.preventDefault();
  event.stopPropagation();
  return true;
}}

function timelineMouseUp() {{
  if (!timelineDrag) return;
  if (timelineDrag.moved) timelineSuppressClick = true;
  timelineDrag = null;
}}

async function timelineClick(event) {{
  activateTimelineFromEvent(event);
  if (!timelineModel?.samples?.length) return;
  if (timelineSuppressClick) {{
    timelineSuppressClick = false;
    return;
  }}
  const point = timelineSvgPoint(event);
  if (point.y > timelinePlotBottom()) return;
  const hovered = validTimelineHoverIndex();
  const sampleIndex = hovered >= 0 ? hovered : Math.max(0, Math.min(
    timelineModel.samples.length - 1,
    Math.round(timelineSampleIndexForEvent(event)),
  ));
  const sample = timelineModel.samples[sampleIndex];
  if (!sample) return;
  index = sample.frameIndex;
  await renderCurrentFrame();
}}

function timelineHover(event) {{
  activateTimelineFromEvent(event);
  if (updateTimelineDrag(event)) return;
  if (!timelineModel?.samples?.length) return;
  const point = timelineSvgPoint(event);
  if (point.y > timelinePlotBottom()) {{
    if (timelineHoverIndex !== null) {{
      timelineHoverIndex = null;
      saveActiveTimelineState();
      renderTimeline(trace.frames[index]);
    }}
    return;
  }}
  const nextIndex = Math.max(0, Math.min(
    timelineModel.samples.length - 1,
    Math.round(timelineSampleIndexForEvent(event)),
  ));
  if (timelineHoverIndex === nextIndex) return;
  timelineHoverIndex = nextIndex;
  saveActiveTimelineState();
  renderTimeline(trace.frames[index]);
}}

function timelineHoverLeave(event) {{
  activateTimelineFromEvent(event);
  if (timelineDrag) return;
  if (timelineHoverIndex === null) return;
  timelineHoverIndex = null;
  saveActiveTimelineState();
  renderTimeline(trace.frames[index]);
}}

function timelineWheel(event) {{
  activateTimelineFromEvent(event);
  if (!timelineModel?.samples?.length || timelineModel.samples.length < 2) return;
  event.preventDefault();
  const view = currentTimelineView();
  const span = view.end - view.start;
  if (span <= 0) return;
  if (Math.abs(event.deltaX) > Math.abs(event.deltaY)) {{
    const rect = event.currentTarget.getBoundingClientRect();
    const pan = (event.deltaX / Math.max(rect.width, 1)) * span;
    timelineView = normalizedTimelineView({{ start: view.start + pan, end: view.end + pan }});
    saveActiveTimelineState();
    renderTimeline(trace.frames[index]);
    return;
  }}
  const anchor = timelineSampleIndexForEvent(event);
  const ratio = (anchor - view.start) / span;
  const zoom = event.deltaY > 0 ? TIMELINE_ZOOM_OUT_FACTOR : TIMELINE_ZOOM_IN_FACTOR;
  const nextSpan = span * zoom;
  timelineView = normalizedTimelineView({{
    start: anchor - ratio * nextSpan,
    end: anchor + (1 - ratio) * nextSpan,
  }});
  saveActiveTimelineState();
  renderTimeline(trace.frames[index]);
}}

function setupTimelineWheel() {{
  for (const svg of document.querySelectorAll(".timeline-svg")) {{
    svg.addEventListener("wheel", timelineWheel, {{ passive: false }});
  }}
}}

function setupTimelineDragEvents() {{
  window.addEventListener("mousemove", event => updateTimelineDrag(event));
  window.addEventListener("mouseup", timelineMouseUp);
  window.addEventListener("blur", () => {{
    timelineDrag = null;
  }});
}}

function scheduleTimelineResizeRender() {{
  if (timelineResizeTimer !== null) window.clearTimeout(timelineResizeTimer);
  timelineResizeTimer = window.setTimeout(() => {{
    timelineResizeTimer = null;
    if (trace?.frames?.length) renderTimeline(trace.frames[index]);
  }}, 150);
}}

function setupTimelineResize() {{
  window.addEventListener("resize", scheduleTimelineResizeRender);
  const timeline = $("timeline");
  const target = timeline?.closest(".content") || timeline;
  if (window.ResizeObserver && target && !timelineResizeObserver) {{
    timelineResizeObserver = new ResizeObserver(scheduleTimelineResizeRender);
    timelineResizeObserver.observe(target);
  }}
}}

function updatePayload(frame) {{
  if (frame.update) return frame.update;
  return {{ kind: frame.kind, notifications: frame.notifications || [] }};
}}

function formatUpdateValue(value) {{
  if (value === null || value === undefined) return "";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}}

function packetMarketUpdateEntries(frame) {{
  return marketUpdateFrameEntriesInPacket(frame.packet_index);
}}

function updateTitle(frame) {{
  const update = updatePayload(frame);
  const kind = update.update_type || update.kind || frame.kind;
  return String(kind);
}}

function updateFieldRows(frame) {{
  const rows = Object.entries(updatePayload(frame)).filter(([, value]) => value !== null && value !== undefined);
  if (!rows.length) return `<div class="market-update-empty">No update payload</div>`;
  return `<div class="update-grid">${{rows.map(([key, value]) => (
    `<div class="update-key">${{escapeHtml(key)}}</div><div class="update-value">${{escapeHtml(formatUpdateValue(value))}}</div>`
  )).join("")}}</div>`;
}}

function selectedMarketUpdateFrameIndex(frame, entries) {{
  if (entries.some(entry => entry.frameIndex === index)) return index;
  if (!entries.length) return null;
  return entries[entries.length - 1].frameIndex;
}}

function updateOrdinalLabel(frame) {{
  return frame.kind === "end_of_packet" ? "EOP" : `#${{updatePosition(frame)}}`;
}}

function renderMarketUpdateRow(entry, selectedFrameIndex = index) {{
  const frame = entry.frame;
  const selected = entry.frameIndex === selectedFrameIndex ? " selected" : "";
  const title = updateTitle(frame);
  return `<button type="button" class="market-update-row${{selected}}" data-frame-index="${{entry.frameIndex}}" onclick="selectMarketUpdate(${{entry.frameIndex}})">
    <div class="market-update-row-header">
      <span class="pill">${{updateOrdinalLabel(frame)}}</span>
      <span class="market-update-row-title">${{escapeHtml(title)}}</span>
    </div>
    <div class="market-update-detail">${{updateFieldRows(frame)}}</div>
  </button>`;
}}

function renderMarketUpdatesTimestamp(frame, updates) {{
  const target = $("market-updates-timestamp");
  if (!target) return;
  const timestampFrame = updates.length ? updates[0].frame : frame;
  target.textContent = frameTimestamp(timestampFrame);
}}

function syncSelectedMarketUpdate() {{
  const selected = document.querySelector(".market-update-row.selected");
  if (selected) selected.scrollIntoView({{ block: "nearest" }});
}}

async function selectMarketUpdate(frameIndex) {{
  const nextFrame = trace.frames[frameIndex];
  if (!nextFrame || (nextFrame.kind !== "market_update" && nextFrame.kind !== "end_of_packet")) return;
  index = frameIndex;
  await renderCurrentFrame();
}}

function renderUpdate(frame) {{
  const updates = packetMarketUpdateEntries(frame);
  renderMarketUpdatesTimestamp(frame, updates);
  if (!updates.length) {{
    $("update").innerHTML = updateFieldRows(frame);
    return;
  }}
  const selectedFrameIndex = selectedMarketUpdateFrameIndex(frame, updates);
  $("update").innerHTML = `<div class="market-update-list">${{updates.map(entry => renderMarketUpdateRow(entry, selectedFrameIndex)).join("")}}</div>`;
  syncSelectedMarketUpdate();
}}

function renderSignals(frame) {{
  const changed = new Set((frame.notifications || []).map(n => n.id));
  const byId = signalInfoById();
  $("signals").innerHTML = `<div class="signal-tree">${{signalTree().map((node, signalIndex) => (
    renderSignalNode(node, frame, changed, byId, 0, signalIndex)
  )).join("")}}</div>`;
}}

function renderSignalNode(node, frame, changed, byId, depth, signalIndex) {{
  const info = signalInfo(node.id, byId);
  const label = node.label || info.readable_label || info.label || info.id;
  const role = node.role ? `<span class="signal-role">${{escapeHtml(String(node.role))}}</span>` : "";
  const value = signalValueText(frame, node.id);
  const children = Array.isArray(node.children) ? node.children : [];
  const hasChildren = children.length > 0;
  const isExpanded = hasChildren && expandedSignalIds.has(node.id);
  const toggle = hasChildren
    ? `<button class="signal-toggle" type="button" data-signal-id="${{escapeHtml(node.id)}}" aria-expanded="${{isExpanded ? "true" : "false"}}" title="${{isExpanded ? "Collapse" : "Expand"}} signal">${{isExpanded ? "-" : "+"}}</button>`
    : `<span class="signal-toggle-placeholder" aria-hidden="true"></span>`;
  const classes = [
    "signal-node",
    depth === 0 ? "top-level" : "child",
    changed.has(node.id) ? "changed" : "",
  ].filter(Boolean).join(" ");
  const childHtml = isExpanded
    ? children.map(child => renderSignalNode(child, frame, changed, byId, depth + 1, signalIndex)).join("")
    : "";
  return `<div class="${{classes}}" style="--signal-color:${{signalColor(signalIndex)}}; --signal-depth:${{depth}}"><div class="signal-line">${{toggle}}${{role}}<span class="signal-label" title="${{escapeHtml(String(label))}}">${{escapeHtml(String(label))}}</span><span class="signal-id" title="${{escapeHtml(info.id)}}">${{escapeHtml(info.id)}}</span></div><div class="value">${{escapeHtml(value)}}</div></div>${{childHtml}}`;
}}

function render() {{
  const frame = trace.frames[index];
  const packetOrdinal = packetPosition(frame);
  $("range").textContent = `${{viewerInstruments().join(", ")}} | ${{trace.start}} -> ${{trace.end}}`;
  $("position").innerHTML = `<span>packet ${{packetOrdinal}} of ${{lastPacketPosition()}}</span><span>update ${{updatePosition(frame)}} of ${{frame.packet_update_count}}</span>`;
  $("frame-title").textContent = frameTimestamp(frame);
  $("frame-kind").textContent = frame.kind.replaceAll("_", " ");
  updateUrl(frame);
  renderOrderBooks(frame);
  renderTimeline(frame);
  renderActions(frame);
  renderSignals(frame);
  renderUpdate(frame);
  $("prev-update").disabled = !hasUpdateInCurrentPacket(-1);
  $("next-update").disabled = !hasUpdateInCurrentPacket(1);
  $("prev-eop").disabled = !hasPacket(-1);
  $("next-eop").disabled = !hasPacket(1);
}}

function escapeHtml(value) {{
  return value.replace(/[&<>"']/g, char => ({{"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}}[char]));
}}

async function boot() {{
  setupThemeToggle();
  trace = await loadTrace();
  if (!trace.frames.length) throw new Error("trace has no frames");
  bookDisplayMeta = inferBookDisplayMeta(trace.frames);
  buildPacketOrdinals();
  initializeExpandedSignalIds();
  timelineModels = buildTimelineModels();
  timelineViews = new Map();
  timelineHoverIndexes = new Map();
  timelineSvgWidths = new Map();
  for (const [instrument, model] of timelineModels) {{
    timelineViews.set(instrument, model?.samples?.length ? fullTimelineView(model.samples.length) : null);
    timelineHoverIndexes.set(instrument, null);
    timelineSvgWidths.set(instrument, TIMELINE_WIDTH_FALLBACK);
  }}
  activeTimelineInstrument = timelineModels.keys().next().value || "";
  setActiveTimelineInstrument(activeTimelineInstrument);
  setupTimelineResize();
  setupTimelineDragEvents();
  index = frameIndexFromUrl();
  $("prev-update").onclick = () => void moveUpdateInPacket(-1);
  $("next-update").onclick = () => void moveUpdateInPacket(1);
  $("prev-eop").onclick = () => void movePacket(-1);
  $("next-eop").onclick = () => void movePacket(1);
  $("signals").onclick = event => {{
    const toggle = event.target.closest(".signal-toggle");
    if (!toggle) return;
    const signalId = toggle.dataset.signalId;
    if (!signalId) return;
    if (expandedSignalIds.has(signalId)) {{
      expandedSignalIds.delete(signalId);
    }} else {{
      expandedSignalIds.add(signalId);
    }}
    renderSignals(trace.frames[index]);
  }};
  $("hide-empty-levels").onchange = event => {{
    hideEmptyLevels = event.target.checked;
    void renderCurrentFrame();
    if (hideEmptyLevels) {{
      scrollBookToTop();
    }}
  }};
  window.addEventListener("keydown", event => {{
    if (!["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown"].includes(event.key)) return;
    event.preventDefault();
    if (event.key === "ArrowLeft") void movePacket(-1);
    if (event.key === "ArrowRight") void movePacket(1);
    if (event.key === "ArrowUp") void moveUpdateInPacket(-1);
    if (event.key === "ArrowDown") void moveUpdateInPacket(1);
  }});
  await renderCurrentFrame();
}}

boot().catch(error => {{
  document.body.innerHTML = `<pre>${{escapeHtml(error.stack || String(error))}}</pre>`;
}});
</script>
</body>
</html>
"""
