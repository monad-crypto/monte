# Market Data Viewer Frontend

Viewer web app for the Market Data Viewer, deployed as a static Vercel site.

Set this Vercel environment variable; `npm run build` writes it to `config.js`:

```sh
MARKET_DATA_BACKEND_URL=https://md-api.example.com
```

The viewer server (`crates/market_data_viewer`) should stay on Hetzner behind
Cloudflare Access/Tunnel and should allow the web app's origin with
`MARKET_DATA_VIEWER_ALLOWED_ORIGINS`.

Local static testing:

Run from `apps/market-data-viewer`:

```sh
npm test
npm run build
python3 -m http.server 8788
```
