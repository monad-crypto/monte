"use strict";

// Light/dark toggle shared by the dashboard pages. The choice is kept in
// localStorage; the inline script in each page's <head> applies it before
// first paint, so a dark page never flashes light.
(() => {
  const KEY = "data-dashboard-theme";
  const button = document.getElementById("themeToggle");
  if (!button) return;

  function current() {
    return document.documentElement.dataset.theme === "dark" ? "dark" : "light";
  }

  function label() {
    const next = current() === "dark" ? "light" : "dark";
    button.title = `Switch to ${next} mode`;
    button.setAttribute("aria-label", `Switch to ${next} mode`);
    button.setAttribute("aria-pressed", String(current() === "dark"));
  }

  button.addEventListener("click", () => {
    const next = current() === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try {
      localStorage.setItem(KEY, next);
    } catch (_) { /* Storage can be unavailable in private browsing. */ }
    label();
    document.dispatchEvent(new CustomEvent("dashboard-theme-change", { detail: { theme: next } }));
  });
  label();
})();
