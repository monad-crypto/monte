# Market Data Viewer Frontend

Static Vercel frontend for the realtime market data viewer.

Set this Vercel environment variable:

```sh
MARKET_DATA_BACKEND_URL=https://md-api.example.com
```

The backend should stay on Hetzner behind Cloudflare Access/Tunnel and should
allow the frontend origin with `MARKET_DATA_VIEWER_ALLOWED_ORIGINS`.

Local static testing:

Run from `apps/market-data-viewer`:

```sh
npm test
npm run build
python3 -m http.server 8788
```
