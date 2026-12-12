import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// The console and the LiveViewer backend share one origin: the API paths are
// forwarded to the backend, so the browser never needs CORS or credentials.
const backend = process.env.MONTE_BACKEND || "http://127.0.0.1:8787";
const port = Number(process.env.MONTE_PORT || 8790);
const API_PATHS = ["/events", "/state.json", "/strategy-log", "/strategy-history", "/strategy-control", "/healthz", "/simulations"];
// The Host header is passed through unchanged: the backend accepts a request
// whose Origin matches its Host, so a control sent from this page (Origin
// 127.0.0.1:8790) is let through, and one from any other site is still refused.
const proxy = Object.fromEntries(API_PATHS.map(path => [path, { target: backend, changeOrigin: false }]));

export default defineConfig({
  plugins: [react()],
  define: {
    __MONTE__: JSON.stringify({
      controlsEnabled: process.env.MONTE_CONTROLS === "1",
      backendLabel: new URL(backend).host,
      backendUrl: process.env.MONTE_BACKEND_URL || "",
    }),
  },
  // The font faces come from the LiveViewer crate, outside this app.
  server: { host: "127.0.0.1", port, strictPort: true, proxy, fs: { allow: [".", "../../crates/live_viewer/src/ui"] } },
  preview: { host: "127.0.0.1", port, strictPort: true, proxy },
});
