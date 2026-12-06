import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const appRoot = path.resolve(__dirname, "..");
const repoRoot = path.resolve(appRoot, "../..");
const docsSrc = path.join(repoRoot, "docs");
const demoSrc = path.join(repoRoot, "demo");
const contentDir = path.join(appRoot, "content");
const publicDemoDir = path.join(contentDir, "public", "demo");

fs.rmSync(contentDir, { recursive: true, force: true });
fs.cpSync(docsSrc, contentDir, { recursive: true });
fs.mkdirSync(publicDemoDir, { recursive: true });

for (const filename of ["index.html", "trace.json"]) {
  const src = path.join(demoSrc, filename);
  const dest = path.join(publicDemoDir, filename);
  if (!fs.existsSync(src)) {
    throw new Error(`Missing demo asset: ${src}. Run \`python3 scripts/build_demo.py\` first.`);
  }
  fs.copyFileSync(src, dest);
}

console.log(`Synced docs/ -> ${contentDir} and demo/ -> ${publicDemoDir}`);
