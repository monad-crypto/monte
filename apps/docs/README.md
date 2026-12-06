# Algo Trading Docs & Interactive Demo Site

VitePress site built directly from `docs/` and bundling the static Signal Viewer replay from `demo/` at `/demo/`.

## Local Development

```sh
cd apps/docs
npm install
npm run build
npm run preview
```

## Deploying on Vercel

Create a Vercel project linked to `monad-crypto/algo-trading` with:

- **Root Directory:** `apps/docs`
- **Build Command:** `npm run build`
- **Output Directory:** `dist`
- **Install Command:** `npm ci`
- Ensure *"Include source files outside of the Root Directory in the Build Step"* is enabled (Vercel default) so VitePress can read `../../docs` and copy `../../demo`.
