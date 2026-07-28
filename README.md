# TradingSim

A browser-based replay simulator for practising small-cap momentum trading against real historical
market microstructure. It replays Databento L2 depth (MBP-10), the trade tape, OHLCV bars and
optional news catalysts for one symbol and session at a time, at the timestamps they actually
occurred, so you can rehearse entries and exits with realistic quotes, queues and costs.

The design goal is that **nothing on screen is information you could not have had at that moment**.
Lookahead bias is treated as a correctness bug, not a nicety.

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

## Run

```bash
python Simulator/Simulator.py                      # http://127.0.0.1:8000
HOST=0.0.0.0 PORT=9000 python Simulator/Simulator.py
```

The server reads sessions from `./databento_out` by default. Point it elsewhere with the `data_dir`
query parameter; paths are validated and confined, so it will refuse to escape the project root.

## Getting data

API keys are read from the environment or a key file (`Data/.databento_key`, `Data/.polygon_key`,
`Data/.benzinga_key`) — all gitignored. **Never paste a key into a tracked file.**

Download a single session:

```bash
export DATABENTO_API_KEY=...
python Data/download_day_databento.py --day 2026-01-13 --symbols IOTR \
    --start-time 07:00:00 --end-time 20:00:00 --out-dir ./databento_out
```

Screen for candidates and download the winners in one pass:

```bash
python Data/run_pipeline.py --day 2026-01-13 \
    --min-change-pct 20 --min-rel-vol 5 --max-price 20 \
    --max-float 20000000 --float-csv Data/float.csv \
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

## Tests

```bash
python -m pytest tests/ -q   # 93 tests: bar building, lookahead, API validation, Data/ pipeline
npm run check                # ESLint + 33 frontend tests (positions, orders, costs)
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
