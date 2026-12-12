import { defineConfig, type ProxyOptions } from "vite";
import react from "@vitejs/plugin-react";

// The console and the LiveViewer backend share one origin: the API paths are
// forwarded to the backend, so the browser never needs CORS or credentials.
const backend = process.env.MONTE_BACKEND || "http://127.0.0.1:8787";
const port = Number(process.env.MONTE_PORT || 8790);
const API_PATHS = ["/events", "/state.json", "/strategy-log", "/strategy-history", "/strategy-control", "/healthz", "/simulations"];
// A backend started with a fixed control token refuses every control without
// it in X-Control-Token, and never puts it in its page. The proxy adds it, only
// to a control this console's own page sends: the browser never holds it, and
// a request from any other page or program goes on without it.
const controlToken = (process.env.MONTE_CONTROL_TOKEN || "").trim();
if (/[^\x20-\x7e]/.test(controlToken)) throw new Error("MONTE_CONTROL_TOKEN must be printable ASCII");
const ownOrigins = new Set([`http://127.0.0.1:${port}`, `http://localhost:${port}`]);
const withControlToken: ProxyOptions["configure"] = server => {
  server.on("proxyReq", (proxyReq, req) => {
    proxyReq.removeHeader("x-control-token");
    if (controlToken && ownOrigins.has(req.headers.origin ?? "")) proxyReq.setHeader("X-Control-Token", controlToken);
  });
};
// The Host header is passed through unchanged: the backend accepts a request
// whose Origin matches its Host, so a control sent from this page (Origin
// 127.0.0.1:8790) is let through, and one from any other site is still refused.
const proxy: Record<string, ProxyOptions> = Object.fromEntries(API_PATHS.map(path => [path, {
  target: backend,
  changeOrigin: false,
  ...(path === "/strategy-control" ? { configure: withControlToken } : {}),
}]));

export default defineConfig({
  plugins: [react()],
  define: {
    __MONTE__: JSON.stringify({
      controlsEnabled: process.env.MONTE_CONTROLS === "1",
      // Placing orders needs a runtime that takes them; off until it does.
      clickTrading: process.env.MONTE_CLICK_TRADING === "1",
      backendLabel: new URL(backend).host,
      backendUrl: process.env.MONTE_BACKEND_URL || "",
    }),
  },
  // The font faces come from the LiveViewer crate, outside this app.
  server: { host: "127.0.0.1", port, strictPort: true, proxy, fs: { allow: [".", "../../crates/live_viewer/src/ui"] } },
  preview: { host: "127.0.0.1", port, strictPort: true, proxy },
});
