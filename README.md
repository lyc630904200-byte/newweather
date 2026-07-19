# Polymarket Weather Paper Monitor

Paper-only monitor for Polymarket daily highest-temperature markets. It discovers
the current local-day event, subscribes to NO-token CLOB prices, queries the
market-specified weather source when the NO best ask crosses the configured
high-water thresholds, and simulates a marketable (FAK-style) paper fill.

This project never signs or submits a live Polymarket order. Unknown or
unparseable resolution sources fail closed.

## Quick start

Use the bundled Python runtime if it is available in Codex, or a regular Python
3.11+ installation:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[test]"
Copy-Item config.example.yaml config.yaml
weatherbot discover --config config.yaml
weatherbot run --config config.yaml
```

The options may also be placed before the command (`weatherbot --config
config.yaml discover`). `run` is intentionally paper-only and stays active
until cancelled.

The default configuration is paper-only and writes JSONL records under
`data/records.jsonl`.

## Safety and source rules

The process only performs public, read-only Gamma/CLOB market-data requests and
the public market WebSocket subscription. There is no wallet, private key,
signature, `POST /order`, cancel, heartbeat, or authenticated trading client in
this repository. `PaperExecutor` walks the refreshed NO ask book as an FAK
simulation and records every level, fee, cap, and idempotency key.

The weather adapter uses the exact `resolutionSource` and station in the
market's description. It never substitutes a nearby station, forecast app, or
third-party weather page. Unknown, stale, date-mismatched, station-mismatched,
or ambiguous data is invalid and therefore cannot produce a paper fill. In
particular, Wunderground's current history page is often JavaScript-rendered;
if the requested daily-history value is not present in the returned page, the
adapter records the raw response and fails closed instead of reading a forecast
JSON field. This is intentional and avoids a false settlement signal. Use an
authorized, stable Wunderground adapter/API only when the market terms permit
it; do not bypass access controls.

## Replay format

`replay` accepts newline-delimited WebSocket JSON frames. Pass a recorded Gamma
event with `--event-json` to keep replay fully offline:

```powershell
weatherbot replay --config config.yaml --event-json event.json `
  --frames frames.jsonl --weather-snapshots data/snapshots
```

Replay never fetches live weather or CLOB depth: weather reads only the supplied
snapshot files and the paper book is reconstructed from the recorded frames.
If a matching weather snapshot or ask book is absent, the replay fails closed.

Weather snapshots are written beneath `storage.snapshots_dir`; audit events and
paper fills are appended to `storage.records_path`, while raw market-channel
frames are appended to `storage.frames_path`. Prices are parsed as
`Decimal`. The locked bucket uses a 4¢ absolute-movement recheck below 90¢,
then a non-resetting high-water mark from 90¢ upward (whole cents from 90–99¢,
0.1¢ steps from 99¢), plus a five-minute guard recheck and a two-minute source
recheck at 99.9¢ or higher. The next two higher buckets recheck on 5¢ and 6¢
absolute moves. Entries are checked for a positive fee-adjusted 99.9¢ exit and open
paper positions simulate a take-profit exit only into fresh ≥99.9¢ bids. The
audit stream records entries, profitability skips and exits, allowing a restart
to restore unclosed paper positions. See [HANDOFF.md](HANDOFF.md) for the
current operational strategy.

## Frontend dashboard

The dependency-free dashboard is in `frontend/`. It opens directly in a browser
and starts in a disconnected, empty state. It never invents market, weather or
profit values when the CLI has no HTTP server running:

```powershell
python -m weatherbot.dashboard --config config.yaml --port 5174
```

Then open `http://127.0.0.1:5174`. The page shows the active city, local date,
NO best-ask/high-water state, official weather evidence, audit activity and
paper fills once the read-only adapter exposes `GET /api/state?city=...` with
the shape documented in `frontend/app.js`. Until then it shows “未连接” and
empty values. The browser uses the public CLOB market WebSocket only for
low-latency quote display; it never has authenticated, wallet, or order-writing
capability, and it never fetches Gamma or weather sources directly.

The city list includes local add/delete controls. They validate and atomically
update `config.yaml`; restart the monitor process after a city change so its
active subscriptions match the updated configuration.
