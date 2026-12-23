# Dashboard

A read-only view of finished dynamic-load runs: load, replicas, energy, latency and SLO results for one run,
or up to four runs side by side. It never talks to the cluster. It reads one JSON snapshot, and the only thing
it writes is the aliases, tags and saved comparisons you edit in the browser.

Built with Next.js 16 and React 19; needs Node.js 22.18 or newer.

## Try it without a cluster

```bash
npm ci
npm run sample                 # writes sample/dynamic.json
cp .env.example .env.local     # set ENERGYOPS_DYNAMIC_DATA_FILE to the absolute path of that file
npm run dev                    # http://localhost:3504
```

The sample is generated from invented numbers so that every chart has something to draw. It says nothing about
how the strategies compare.

## Show your own runs

The exporter reads finished rounds and writes the snapshot. With `--watch` it keeps running and updates the
file whenever a round changes; the page picks that up by itself.

```bash
python3 scripts/energyops-export-dynamic-dashboard.py \
  --root /path/to/experiments --output /path/to/dynamic.json --all-formal --include-power-priority --watch
```

## Run in production

```bash
npm ci
npm run build
npm start                      # 127.0.0.1:3504
```

`npm start` listens on localhost only, like `npm run dev`. To serve other machines, put a reverse proxy with TLS in front and set
`DASHBOARD_PASSWORD`; the password protects every page and API route with HTTP Basic Auth. Forward the original
`Host` header, because edits are accepted only from the page's own origin.

[`.env.example`](.env.example) lists every setting.

## Develop

```bash
npm run typecheck
npm test
npm run build
```

Interface text lives in `locales/en-US.json` and `locales/zh-CN.json`. The page follows the language button, or
the browser's language until that is used.
