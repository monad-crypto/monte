import { writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const here = dirname(fileURLToPath(import.meta.url));
const appRoot = dirname(here);

function booleanEnv(name, fallback) {
  const value = process.env[name];
  if (value == null || value === "") return fallback;
  return !["0", "false", "no", "off"].includes(value.toLowerCase());
}

const config = {
  backendUrl:
    process.env.MARKET_DATA_BACKEND_URL ||
    process.env.VITE_MARKET_DATA_BACKEND_URL ||
    "",
  withCredentials: booleanEnv("MARKET_DATA_WITH_CREDENTIALS", true)
};

writeFileSync(
  join(appRoot, "config.js"),
  `window.LIVE_VIEWER_CONFIG = ${JSON.stringify(config, null, 2)};\n`
);
