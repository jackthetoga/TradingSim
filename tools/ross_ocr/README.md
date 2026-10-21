# Ross entry timing by OCR

Reads Ross's screen in the archive videos (his positions panel plus the screen clock, his
Lightspeed order log, or the Positions window in recap replays), matches each position change
to a labeled entry in `Data/ross_lta/ross_lta_setup_examples.jsonl`, snaps it to its print on
our tape when the burst is unambiguous, and writes `Data/ross_replays/ross_entry_seconds.json`.
`tools/build_ross_replays.py` picks that file up through `--seconds`.

Everything it reads or writes besides the code is course content or derived from it: the OCR
caches live in `Data/ross_ocr_cache/` (all `Data/ross_*` and `databento_out/` paths here are under `~/Documents/TradingData/TradingSim/`) and the output in `Data/ross_replays/`, and both are
gitignored. Keep it that way.

## Requirements

- macOS with Xcode command line tools (`swiftc`, Apple Vision), `ffmpeg` and `ffprobe` on PATH
- The archive at `../RCTrader/data/ross_archive/Ross Cameron Live Trading Archive`
  (`video/<id>.mp4`, `data/transcripts/<id>.json`), or pass `--archive`
- `Data/ross_lta/ross_lta_setup_examples.jsonl` and the trades parquet files in `databento_out/`

## Rebuild ross_entry_seconds.json

```bash
PY=/opt/anaconda3/envs/TradingProject/bin/python

# 1. compile the Vision OCR tools into Data/ross_ocr_cache/bin
$PY tools/ross_ocr/ross_ocr.py build-tools
#    (same as: swiftc -O tools/ross_ocr/ocr.swift    -o Data/ross_ocr_cache/bin/ocr
#              swiftc -O tools/ross_ocr/ocrroi.swift -o Data/ross_ocr_cache/bin/ocrroi)

# 2. labeled long entries, located in each transcript -> Data/ross_ocr_cache/targets.json
$PY tools/ross_ocr/ross_ocr.py targets

# 3. OCR every video in videos.json -> Data/ross_ocr_cache/{reads,ev}/ (slow: hours for all 122)
$PY tools/ross_ocr/ross_ocr.py extract --jobs 2

# 4. match, snap, validate -> Data/ross_replays/ross_entry_seconds.json
$PY tools/ross_ocr/ross_ocr.py match

# then rebuild the drill replays
$PY tools/build_ross_replays.py
```

`ross_ocr.py all` runs steps 1-4. `extract VID ...` and `match VID ... --out other.json`
work on a subset; frame reads are cached per video, regions and scale, so re-runs are cheap.

## videos.json

The crop regions for each video, normalized `[x, y, w, h]` with a top-left origin, and the
upscale applied before OCR:

- `pos`: `[Sterling positions panel, big clock]`, plus an optional third region over the eSignal
  countdown strip for videos where the big clock's seconds are cut off (seconds = -countdown mod 60)
- `exec`: the Lightspeed "Executed or Cancelled Orders" / "Messages" log
- `recap`: `[inner Positions window, title-bar clock, order log]` of a media-player recap

To add a video, run `ross_ocr.py detect VID`. It samples 12 frames and prints a proposed
entry. Check the regions against a frame before adding them, because several of the current
entries were placed by hand.

## Notes

- Keyframe times come from the container's packet timestamps (`ffprobe ... packet=pts_time,flags`).
  They are paired one-to-one with the decoded keyframes, and the pair counts are checked. Window
  passes decode at a fixed rate from `-ss t0`, so frame k sits at `t0 + (k-1)/fps`.
- The Sterling big clock runs about 3 s slow. Entries keep his screen time unless one print burst
  at his price and size sits inside the snap window. Before July 2024 our tape is Nasdaq-only, so
  a missing print doesn't prove a misread.
- `on_our_tape: false` marks entries whose time our download doesn't cover. `build_ross_replays.py`
  skips them.
