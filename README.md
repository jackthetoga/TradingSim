# TradingSim

A browser-based replay simulator for practising small-cap momentum trading against real historical
market microstructure. It replays Databento L2 depth (MBP-10), the trade tape, OHLCV bars and
optional news catalysts for one symbol and session at a time, at the timestamps they actually
occurred, so you can rehearse entries and exits with realistic quotes, queues and costs.

The design goal is that **nothing on screen is information you could not have had at that moment**.
Lookahead bias is treated as a correctness bug, not a nicety.

## Where data lives

All data lives outside the checkout, in `~/Documents/TradingData/TradingSim/` (override the root
with the `TRADING_DATA_DIR` environment variable; `datapaths.py` is the single source of truth, and
RCTrader's `rcbot/paths.py` mirrors it). Everywhere this README and the script docstrings say
`databento_out/`, `botruns/`, `practicesessions/`, `databento_test/`, `vendor_ohlcv_backup/`,
`Data/float.csv`, `Data/downloaded_pairs.*.csv` or `Data/ross_*`, read it as relative to that
folder. The `Data/*.py` scripts stay in the repo. API keys (`.env`, `Data/.databento_key`) stay in
the checkout and are git-ignored.

## Layout

| Path | Purpose |
| --- | --- |
| `Simulator/Simulator.py` | FastAPI replay server; the entire frontend is an inlined HTML/JS document |
| `Simulator/DataCatalog.py` | Scans the data directory for available symbol/day sessions |
| `Simulator/Commands.py` | Command-palette definitions |
| `Data/download_day_databento.py` | Downloads one session (MBP-10, trades, OHLCV) to parquet |
| `Data/scan_momentum.py` | Screens a daily-bar universe for momentum candidates |
| `Data/run_pipeline.py` | Scan → float filter → download, end to end |
| `Data/fetch_float.py` | Fetches share float from Yahoo into `Data/float.csv` |
| `Data/download_news.py` | Fetches session news (Polygon / Benzinga / synthetic) to parquet |
| `Data/record_ibkr.py` | Records live IBKR data in the same on-disk format |
| `Configs/` | Persisted layout, hotkeys, commands and simulator settings |
| `botruns/` | Backtests exported from rcbot, drawn on the chart by the Bot window |
| `Data/ross_lta/` | Ross Cameron labeled setup examples and skip decisions from the Live Trading Archive, exported from RCTrader (see its README) |
| `Data/ross_replays/` | The Ross drill's trades (`ross_replays.json`, built by `tools/build_ross_replays.py`) and `ross_video_trades.json`: his trades on downloaded days checked frame by frame in his videos (entry second, size, each sale and why, his notes, exit rationale), with the frames under `frames/` |

## Install

```bash
pip install -r requirements.txt
```

`pyarrow>=8` is a hard requirement: `Data/download_day_databento.py` relies on row-level predicate
pushdown in `pq.read_table(filters=...)`, and older versions silently ignore the filter and
interleave every symbol in the file.

For the frontend lint/test harness (optional, Node 18+):

```bash
npm install
```

The charting engine (TradingView Lightweight Charts) is vendored at a pinned version in
`Simulator/static/` and served from the app, so the simulator works offline and its behaviour does
not change without a code change. It was previously pulled from an unversioned CDN URL, which meant
the library could jump major version underneath a running install — v5 removed
`addCandlestickSeries()` and `setMarkers()` — and, because a cross-origin script's exceptions are
reported to `window.onerror` as a bare `"Script error."`, every chart failure was unreadable. To
upgrade, replace the file and re-check the version shims in `tvInit`.

## Run

```bash
python Simulator/Simulator.py                      # http://127.0.0.1:8000
HOST=0.0.0.0 PORT=9000 python Simulator/Simulator.py
```

The server reads sessions from `~/Documents/TradingData/TradingSim/databento_out` by default. Point it elsewhere with the `data_dir`
query parameter; paths are validated and confined, so it will refuse to escape the project root.

### React UI (`web/`)

A rebuilt frontend in React lives in `web/` and talks to the same API. Build it once and the server
serves it at `/app` (the original UI stays at `/`):

```bash
cd web && npm install && npm run build     # then open http://127.0.0.1:8000/app
npm run dev                                # hot-reload dev server on :5173, proxies /api to :8000
npm test                                   # engine unit tests
```

The replay and execution engine is ported module by module into `web/src/engine/` and kept out of
React state (components subscribe to named topics), so the stream's hot path never allocates a React
update per event. Settings, hotkeys and DAS commands are read from and saved to the same
`Configs/` files as the legacy UI. Popout windows and the free-form window layout editor are not
ported; the React UI uses a fixed, resizable three-column workspace instead.

## Getting data

Use `market_files.resolve` for a daily file and `market_files.discover` for a catalog.
New files use `PROVIDER.PRODUCT.YYYY-MM-DD.KIND.parquet`. Legacy `EQUS.MINI`
and `XNAS.ITCH` prefixes are compatibility names, not evidence of the publisher.
The resolver reads both layouts and counts symlink aliases once. Do not copy
aliases as separate files. `market_files.py` is the standalone copy of
RCTrader's `rcbot/market_files.py`; run `python -m tools.sync_market_files`
from RCTrader to check that they match.

API keys are read from the environment or a key file (`Data/.databento_key`, `Data/.polygon_key`,
`Data/.benzinga_key`) — all gitignored. **Never paste a key into a tracked file.**

Download a single session:

```bash
export DATABENTO_API_KEY=...
python Data/download_day_databento.py --day 2026-01-13 --symbols IOTR \
    --start-time 07:00:00 --end-time 20:00:00 --out-dir ~/Documents/TradingData/TradingSim/databento_out
```

Screen for candidates and download the winners in one pass:

```bash
python Data/run_pipeline.py --day 2026-01-13 \
    --min-change-pct 20 --min-rel-vol 5 --max-price 20 \
    --max-float 20000000 --float-csv ~/Documents/TradingData/TradingSim/Data/float.csv \
    --top-n 5 --download
```

Add the catalyst headlines (`--provider sample` needs no API key and is good for trying the UI):

```bash
python Data/download_news.py --day 2026-01-13 --symbols IOTR --provider sample
```

Re-running a download is incremental: symbols already in the file are skipped. If an existing file
covers a *narrower* session window than you just asked for, the downloader warns rather than
silently leaving a truncated day — pass `--overwrite` to refetch. For news, `--overwrite` replaces
only the symbols you fetched, keeping other tickers' headlines in the same day file.

## Simulated execution

Fills are simulated against the visible book and the actual tape, not against a mid-price
abstraction. Configurable in `Configs/settings.json`:

- **Latency** — orders reach the market after a delay (default 150 ms), so you cannot react to a
  print instantaneously.
- **Depth-limited fills** — a market order sweeps real MBP-10 levels and pays what is there;
  size beyond the visible book is not filled at a fantasy price.
- **Passive queue** — resting limit orders fill only when prints trade at or through the limit.
- **Costs** — commission of **$0.0006/share** on both sides, plus sell-side SEC Section 31 fee and
  FINRA TAF. These are on by default because without them a one-cent scalp on 1,000 shares reads
  as +$10 when it is really break-even, which systematically promotes strategies that lose money
  live.
- **Risk gates** — buying power and shorting permission are re-checked at fill time, not just at
  order entry, so a resting order cannot bypass a limit that has since been breached.
- **Daily max loss lockout** — optional. Once realized P&L hits the cap, only orders that reduce
  an existing position are accepted: you can always flatten, never add risk.
- **Hide P&L** — optional chart-reading drill: masks the dollar P&L columns in Positions and
  History while a position is worked; the practice summary still shows the real numbers.

## Practice sessions

The **Practice Session** window turns a sitting into a measured drill:

- **Start/End Session** — every fill, day load and tag is journaled server-side to
  `practicesessions/<id>/events.jsonl` (survives refreshes and crashes). Ending the session
  computes combined stats across every ticker traded: win rate, profit factor, avg win/loss,
  fees, an equity curve, and per-symbol and per-tag breakdowns.
- **Discipline metrics** — revenge trades (re-entry within 90 s of a losing exit), average hold
  of winners vs losers, and worst losing streak. These measure the trader, not the trades.
- **Tag last trade** — one click attributes the most recent trade to a setup (`micro-pb`,
  `hod-break`, custom text…), so per-setup expectancy accumulates over time.
- **Coach** — the summary compares your entries against rcbot's emitted candidates for the same
  sessions: setups taken vs missed, average entry delay after the trigger, and off-script entries.
- Your own fills draw as blue/amber arrows on the charts (toggleable), alongside any bot overlay.

## Blind days (anti-memorization)

**Blind Day** in the top bar loads a random session with the identity hidden. The server picks a
day (weighted toward days you previously lost on, then never-played days), hands the browser an
alias symbol like `SIM-K4Q7` plus a fake calendar day, and keeps the real mapping to itself:

- **The page never receives the real ticker or date.** Every data endpoint resolves the alias
  server-side and shifts all timestamps by a whole number of weeks (DST-checked, weekday and
  time-of-day preserved exactly), so charts, tape, clock and URL all show the fake day.
- **Start-time jitter** — the session begins 0–10 min after the first bar, so even a memorized
  opening print cannot anchor the day.
- **News is suppressed** (headlines name the company) and error messages are redacted.
- **The clock is one-way**: Symbol/Day/Time are locked and Load/Skip-to-End disabled, so a bad
  entry cannot be rewound and untaken. Play, Pause and Next Setup are the only controls.
- The identity is revealed when the practice session ends (or via **Exit Blind**).

## Next Setup

**Next Setup** in the top bar jumps the replay to ~90 s before the next candidate detected by the
newest exported bot run covering the session (`/api/next_setup`), so dead tape between setups is
skipped without seeing the future. It works during blind days too — the response speaks the blind
clock and names only the detector.

## Replaying a bot backtest

The **Bot** window overlays a backtest from the sibling `RCTrader` repo onto the replay, so
a decision can be watched rather than read off a P&L table.

In RCTrader, `python -m rcbot export` writes `botruns/<run_id>/<day>.<symbol>.json`, one
file per session plus an `index.json`. Here, load any session, open **Bot**, and pick the
run:

- **entries & exits** — arrows on the candles at each fill, coloured by side, with the
  bailout exits distinguished from stop-outs.
- **rejected setups** — a grey dot for every structure the detectors found and the gates
  refused, labelled with the gates that blocked it. Off by default; a session has around a
  hundred of them.
- **clicking a row** rewinds the replay to a minute before that structure, so it can be
  watched forming at any speed.
- **run-wide review** — Previous/Next walks every taken trade across the run, automatically
  switching symbol and day. Before loads one minute before the setup; After loads beyond the
  exit. Notes save to `botruns/<run_id>/reviews.jsonl` and survive re-export.
- **near misses** — a separate queue contains untaken candidates blocked by only one or two
  actual factors, including detector gates and later regime/risk/governor refusals.

Both toggles govern the chart and the table together. `/api/botruns` lists exported runs and
`/api/botrun?run=&symbol=&day=` returns one session; the run id is validated against a
character allow-list before it reaches the filesystem. `/api/botreviews?run=` returns the
run-wide queues and the same-origin `POST /api/botreviews` atomically upserts review notes.
Runs exported before schema version 2 should be re-exported to expose complete post-detector
near-miss reasons.

## Tests

```bash
python -m pytest tests/ -q   # bar building, lookahead, API validation, practice/blind sessions, Data/ pipeline
npm run check                # ESLint + frontend tests (positions, orders, costs, risk rails, markers)
```

The frontend is one large inlined JavaScript string inside `Simulator/Simulator.py`, so
`tools/extract_frontend.mjs` extracts it to `build/frontend.js` for linting, and the Node tests pull
individual functions out of that live source and run them sandboxed. Python tests do the same via
`ast` parsing in `tests/conftest.py`. Both approaches test the shipping code rather than a copy that
can drift, and `build/` is generated and gitignored.

## Notes on correctness

Behaviours that are load-bearing and covered by tests:

- **Bars are only served once closed.** An OHLCV row is stamped at its bucket *open*, but its
  high/low/close summarize the whole interval. Serving the bar whose open equals the playhead would
  leak up to a full timeframe of future price action, so a bar becomes visible only at
  `open + timeframe <= playhead` — on every timeframe, on both the snapshot and stream paths.
- **Timestamps stay integer nanoseconds** end to end. Converting through float seconds perturbs the
  low-order digits, which is enough to reorder a headline against the market events it caused.
- **Higher-timeframe bars are built positionally** from sorted 1s data rather than with a
  `pyarrow.Table.join`, which does not preserve row order on multi-row-group inputs and silently
  mismatched OHLC fields across symbols on larger files.
- **Writes are atomic.** Data files and config saves are written to a temp file and renamed, so an
  interrupted run cannot leave a truncated parquet where already-paid-for data used to be.
- **On-disk rows are ascending by (symbol, timestamp).** Incremental downloads merge by
  concatenation, so a day file rebuilt over several runs held one sorted run per run. Nothing
  detected this: every consumer binary-searches those arrays, and a bisect over concatenated runs
  returns a plausible-looking wrong answer — the wrong window, more bars than were requested, and a
  descending timestamp that makes Lightweight Charts throw from inside its paint pass. The merge now
  sorts on write and the simulator re-sorts on load, so pre-existing files are repaired in place.
- **Every series on a chart is built from the same bar list.** Series share one time scale, so a
  timestamp present in the volume or indicator series but missing from the candlestick series forces
  a whitespace point into the candlestick series, which the library's bar colorer then dereferences.
