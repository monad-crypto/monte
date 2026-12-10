// Opens a section of the strategy page and brings it into view: the tabs sit
// below the books, so switching the tab alone would change nothing visible.

import { holdHeight } from "../../ds/index.ts";
import { setPref, type StrategyTab } from "../../lib/store.ts";

export function openSection(tab: StrategyTab) {
  holdHeight(document.getElementById("strategy-section"));
  setPref("strategyTab", tab);
  requestAnimationFrame(() => {
    const panel = document.getElementById("strategy-section");
    if (!panel) return;
    const reduce = window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
    panel.scrollIntoView?.({ behavior: reduce ? "auto" : "smooth", block: "start" });
    panel.focus({ preventScroll: true });
  });
}
